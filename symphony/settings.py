"""Assemble task platforms from a repository workflow or a multi-repository service manifest."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib.metadata
import json
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, urlsplit

from symphony.domain import Attempt, Observation, Phase, Policy, SourceRef, Task, TaskRef, digest
from symphony.execution_adapter import ExecutionBinding
from symphony.execution import WorkerExecution, render_work_prompt, work_template
from symphony.journal import Journal
from symphony.notifications import channels
from symphony.runtime import Runtime
from symphony.tracker.files import LocalFilePlatform
from symphony.tracker.forges import GitHubPlatform, GitLabPlatform
from symphony.tracker.repository import NativeAPI, RepositoryPlatform
from symphony.workflow import WorkflowLoader


def build_info():
    dist = importlib.metadata.distribution("symphony")
    h = hashlib.sha256()
    for path in sorted(Path(__file__).resolve().parent.rglob("*")):
        if path.is_file() and path.suffix in {".py", ".html"}:
            h.update(path.relative_to(Path(__file__).parent).as_posix().encode() + b"\x00" + path.read_bytes())
    stamp = Path(__file__).with_name("_build.json")
    provenance = json.loads(stamp.read_text()) if stamp.is_file() else {}
    return {"version": dist.version, "source_sha256": h.hexdigest(), "source_commit": provenance.get("commit"),
            "source_dirty": provenance.get("dirty"),
            "executable": str(Path(sys.argv[0]).resolve()),
            "executable_sha256": hashlib.sha256(Path(sys.argv[0]).read_bytes()).hexdigest() if Path(sys.argv[0]).is_file() else None,
            "capabilities": {"task_lifecycle": 1, "task_workflow": 2,
                             "journal": 1, "review_marker": 1, "review_journal": 4,
                             "delegated_authority": 1, "coordination": 1, "issue_checkout": 1,
                             "adapter_wait": 1, "contract_amend": 1, "checkout_wait": 1}}


def expand(value, env):
    if isinstance(value, str) and re.fullmatch(r"\$[A-Za-z_]\w*", value):
        return env.get(value[1:], "")
    if isinstance(value, dict):
        return {k: expand(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [expand(v, env) for v in value]
    return value


def gitlab_publisher(host, slug):
    path = Path.home() / ".config" / "agent-gitlab" / "identities.json"
    try:
        bindings = json.loads(path.read_text())["repositories"]
    except FileNotFoundError:
        return ""
    ids = [row.get("expected_user_id") for row in bindings
           if row.get("host") == host and row.get("path") == slug]
    if not ids:
        return ""
    if len(ids) != 1 or type(ids[0]) is not int or ids[0] <= 0:
        raise ValueError("Invalid GitLab repository identity for Issue delivery")
    # Protected glab verifies this exact repository binding on each native request.
    return str(ids[0])


def python_script(command) -> int | None:
    if (not isinstance(command, list) or not command or not all(isinstance(arg, str) for arg in command)
            or not re.fullmatch(r"python(?:3(?:\.\d+)?)?", Path(command[0]).name)):
        return None
    index = 1
    while index < len(command):
        arg = command[index]
        if arg == "--":
            return index + 1 if index + 1 < len(command) else None
        if not arg.startswith("-"):
            return index
        if arg in {"-X", "-W", "--check-hash-based-pycs"}:
            index += 2
        elif re.fullmatch(r"-[BbEdiIOPqRsSuvx]+|-[XW].+", arg):
            index += 1
        else:
            return None
    return None


def review_policy_inputs(review: dict, instructions: list[str]) -> tuple[list, set[str]]:
    command = review.get("result_command")
    pins = review.get("previous_result_commands", [])
    if not isinstance(pins, list):
        raise ValueError("previous_result_commands must be a list")
    if "previous_result_command" in review:
        pins = [*pins, review["previous_result_command"]]
    index = python_script(command)
    if index is None or not Path(command[index]).is_absolute():
        if pins:
            raise ValueError("previous_result_command requires an absolute Python script command")
        return [instructions, command], set()
    script = Path(command[index])
    if not script.is_file():
        raise ValueError("Review result_command script missing, cannot verify sha256")
    sha = hashlib.sha256(script.read_bytes()).hexdigest()
    identity = [*command[:index], {"script_sha256": sha}, *command[index + 1:]]
    history = set()
    for pin in pins:
        if (not isinstance(pin, dict) or set(pin) != {"command", "sha256"}
                or not re.fullmatch(r"[1-9][0-9]*", str(review.get("publisher_id")))):
            raise ValueError("previous_result_command requires command, sha256 and a Review publisher")
        previous = pin["command"]
        if (python_script(previous) != index or previous[:index] != command[:index]
                or previous[index + 1:] != command[index + 1:] or previous[index] == command[index]):
            raise ValueError("previous_result_command may only change the script path")
        old = Path(previous[index])
        if (pin["sha256"] != sha or not old.is_absolute() or not old.is_file()
                or hashlib.sha256(old.read_bytes()).hexdigest() != sha):
            raise ValueError("previous_result_command requires both absolute script paths to match sha256")
        history.add(digest([instructions, previous]))
    return [instructions, identity], history


@dataclass
class Repository:
    name: str
    path: Path
    raw: dict
    prompt: str
    environment: dict
    platform: object
    instructions: str = ""


class Service:
    def __init__(self, manifest: Path, state: Path | None = None, *, binding=None):
        self.path = manifest.resolve(strict=True)
        self.raw = WorkflowLoader(self.path).load().config
        self.state = (state or Path(self.raw.get("state_dir") or self.path.parent / ".symphony")).expanduser().resolve()
        self.channels = channels(self.raw.get("notifications", {}))
        allowed = self.raw.get("claim_urls", {})
        if not isinstance(allowed, dict) or any(
            kind not in ("work", "review") or not isinstance(urls, list)
            or any(not isinstance(url, str) or not url.strip() for url in urls)
            for kind, urls in allowed.items()
        ):
            raise ValueError("claim_urls must map work or review to a list of task URLs")
        self.claim_urls = {kind: frozenset(urls) for kind, urls in allowed.items()}
        self.repositories: list[Repository] = []
        self.binding = binding

    def workflows(self):
        definitions = self.raw.get("repositories")
        if definitions is None:
            definitions = [{"id": self.raw.get("id") or self.path.parent.name, "workflow": str(self.path)}]
        if not isinstance(definitions, list) or not definitions:
            raise ValueError("A service must contain at least one repository")
        for entry in definitions:
            name = entry["id"]
            if not isinstance(name, str) or not re.fullmatch(r"[\w.-]+", name) or name in {".", ".."}:
                raise ValueError("Invalid repository name")
            path = (self.path.parent / entry["workflow"]).resolve(strict=True)
            wf = WorkflowLoader(path).load()
            env = expand(entry.get("environment") or {}, os.environ)
            yield name, path, wf, env, expand(wf.config, {**os.environ, **env})

    async def load(self):
        if self.binding is None:
            self.binding = ExecutionBinding.load(os.environ.get("SYMPHONY_EXECUTION_CONFIG"))
        from symphony.platform import Registry
        registry = Registry()
        projects: dict[tuple[str, str], dict[str, RepositoryPlatform]] = {}
        try:
            for name, path, wf, env, raw in self.workflows():
                if name in registry.platforms:
                    raise ValueError("Invalid or duplicate repository name")
                platform, instructions = await self._platform(name, raw, env, path)
                self.repositories.append(Repository(name, path, raw, wf.prompt_template, env, platform, instructions))
                if platform.policy.issue_enabled:
                    work_template(wf.prompt_template, name)
                registry.register_platform(platform)
                if isinstance(platform, RepositoryPlatform):
                    site = projects.setdefault((platform.provider, platform.host), {})
                    if platform.slug in site:
                        raise ValueError(f"Duplicate repository path on this site: {platform.host}/{platform.slug}")
                    site[platform.slug] = platform
                    platform.projects = site
        except BaseException:
            await self.close()
            raise
        self.topology = digest([[r.name, str(r.path), list(r.platform.native_scope)] for r in self.repositories])
        return self

    async def close(self):
        await asyncio.gather(*(r.platform.close() for r in self.repositories))

    async def _platform(self, name, raw, env, workflow):
        tracker = raw.get("tracker") or {}
        kind = tracker.get("kind", "gitlab")
        provider = dict(tracker.get("provider") or {})
        review = provider.get("review_lane") or {}
        agent = raw.get("agent") or {}
        slots = agent.get("max_concurrent_agents", 10)
        if type(slots) is not int or slots < 0:
            raise ValueError("Worker capacity must be a nonnegative integer")
        ws = raw.get("workspace") or {}
        if "issue_capacity_command" in ws and (
                not isinstance(ws["issue_capacity_command"], str) or not ws["issue_capacity_command"].strip()
                or not ws.get("issue_checkout_command") or not ws.get("issue_cleanup_command")):
            raise ValueError("issue_capacity_command requires a command and paired checkout and cleanup hooks")
        worker = raw.get("worker") or {}
        hosts = worker.get("ssh_hosts") or []
        if ((worker.get("host") or "local") != "local"
                or not isinstance(hosts, list) or any(host != "local" for host in hosts)):
            raise ValueError("Worker host must be local")
        interval = (raw.get("polling") or {}).get("interval_ms", 30000)
        if provider.get("task_workflow", True) is not True:
            raise ValueError("Only versioned task workflows are supported")
        policy = Policy(assignee=str(tracker.get("assignee") or ""),
                        managed_delivery=provider.get("finalize_issue") is True,
                        issue_enabled=tracker.get("disabled") is not True, review_enabled=review.get("enabled") is True
                        and review.get("disabled") is not True, publish_results=review.get("publish_results") is not False,
                        budget_ms=agent.get("run_budget_ms") or 21600000, backend=self.binding.identity,
                        host_slots=worker.get("max_concurrent_agents_per_host"),
                        issue_cleanup=bool(ws.get("issue_cleanup_command") or ws.get("release_on_close")),
                        finalization_retries=agent.get("finalization_retries", 1),
                        review_notice_retries=agent.get("review_notice_retries", 3))
        if "backend" in agent:
            raise ValueError("Move agent.backend to the deployment execution configuration")
        self.binding.adapter.validate(["local"], bool(agent.get("goal_mode")), raw.get("hooks") or {})
        if kind == "local":
            directory = workflow.parent / tracker["directory"]
            return LocalFilePlatform(name, directory, policy, principal=policy.assignee or os.environ.get("USER", ""),
                                     uid=tracker.get("uid"), interval_ms=interval), ""
        if kind not in {"gitlab", "github"}:
            raise ValueError(f"{name}: unsupported tracker kind {kind!r}")
        lab = kind == "gitlab"
        slug = provider.get("project_path" if lab else "repo") or tracker.get("project_slug")
        if not isinstance(slug, str) or not re.fullmatch(r"[\w.-]+(?:/[\w.-]+)+", slug):
            raise ValueError(f"{name}: missing native repository path")
        endpoint = provider.get("api_url") or tracker.get("endpoint") or ("https://gitlab.com" if lab else "https://api.github.com")
        url = urlsplit(endpoint)
        if url.scheme not in {"https", "http"} or not url.hostname or url.username or url.password:
            raise ValueError("Invalid native endpoint")
        native_host = url.netloc if lab or url.netloc != "api.github.com" else "github.com"
        api_root = "projects/" + quote(slug, safe="") if lab else "repos/" + slug
        cli = str(Path.home() / ".local" / "bin" / "glab") if lab else "gh"
        if lab and not os.access(cli, os.X_OK):
            raise ValueError("Protected GitLab CLI is unavailable")
        api_env = dict(env)
        if not lab and provider.get("token"):
            api_env["GH_TOKEN" if native_host == "github.com" else "GH_ENTERPRISE_TOKEN"] = provider["token"]
        api = NativeAPI(cli, native_host, api_root, api_env, protected=lab)
        binding = (review.get("projects") or {}).get(slug, {})
        project_id = provider.get("repository_id") or binding.get("id")
        if not project_id:
            info = await api.request()
            if (info.get("path_with_namespace") if lab else info.get("full_name")) != slug:
                raise ValueError("Configured repository identity differs from native API")
            project_id = info["id"]
        provider["routing_labels"] = tracker.get("required_labels", ["symphony:ready"])
        if provider.get("delegated_authority"):
            delegation = provider["delegated_authority"]
            principal = delegation.get("principal")
            if (set(delegation) != {"principal", "publisher", "public_key"} or type(principal) not in {str, int}
                    or not principal or type(principal) is int and principal < 1 or policy.assignee != str(principal)
                    or type(delegation["publisher"]) is not int or delegation["publisher"] <= 0
                    or len(base64.b64decode(delegation["public_key"], validate=True)) != 32):
                raise ValueError("Invalid delegated authority policy")
        if lab and policy.issue_enabled and policy.versioned and not provider.get("delivery_publisher"):
            provider["delivery_publisher"] = gitlab_publisher(native_host, slug)
        if policy.issue_enabled and policy.managed_delivery:
            publisher = str((provider.get("delegated_authority") or {}).get("publisher") or provider.get("delivery_publisher"))
            if not re.fullmatch(r"[1-9][0-9]*", publisher) or not re.fullmatch(r"[1-9][0-9]*", policy.assignee):
                raise ValueError(f"{name}: managed delivery requires numeric publisher and owner account IDs")
            if not policy.review_enabled or not policy.publish_results or str(review.get("publisher_id")) != publisher:
                raise ValueError(f"{name}: enable automatic Review publication under the delivery identity")
        if policy.review_enabled and not str(review.get("reviewer_id", "")).isdigit():
            raise ValueError("Review requires a native reviewer ID")
        if provider.get("event_driven") and not provider.get("webhook_secret") and not review.get("webhook_secret"):
            raise ValueError(f"{name}: webhook secret is missing")
        provider["webhook_secret"] = provider.get("webhook_secret") or review.get("webhook_secret")
        inputs = [Path(f).expanduser().read_text() for f in review.get("instruction_files", [])]
        policy_inputs, history = review_policy_inputs(review, inputs)
        provider["review_policy_inputs"] = policy_inputs
        provider["previous_feedback_policies"] = history
        provider["previous_review_policy"] = digest([*policy_inputs, review.get("model_settings")])
        instructions = "\n\n".join(inputs)
        cls = GitLabPlatform if lab else GitHubPlatform
        platform = cls(name, str(project_id), policy, host=native_host, slug=slug, api=api, provider=provider,
                       interval_ms=interval, web_base=f"{url.scheme}://{native_host}/{slug}",
                       instructions=digest(policy_inputs))
        return platform, instructions

    async def verify_publishers(self):
        for repo in self.repositories:
            p = repo.platform
            if isinstance(p, RepositoryPlatform) and p.policy.managed_delivery and p.policy.review_enabled:
                if await p.api.current_user() != p.review_publisher:
                    raise ValueError(f"{repo.name}: run the scheduler as the configured publisher")

    def make_runtime(self, *, shadow=False):
        if not self.binding:
            raise ValueError("Execution configuration required for a scheduler")
        runtime = Runtime(Journal(self.state / "tasks.sqlite3"), shadow=shadow, channels=self.channels)
        runtime.claim_urls = self.claim_urls
        runtime.condition_reader = getattr(self.binding.adapter, "ready_conditions", None)
        for repo in self.repositories:
            worker = WorkerExecution(runtime, repo.platform, repo.raw, repo.prompt, self.state / "runs" / repo.name,
                                     repo.environment, self.binding, repo.instructions)
            slots = (repo.raw.get("agent") or {}).get("max_concurrent_agents", 10)
            if worker.capacity_command:
                runtime.checkout_probes[repo.name] = worker.checkout_capacity
            runtime.register_platform(repo.platform, slots, worker,
                                      state_slots=(repo.raw.get("agent") or {}).get("max_concurrent_agents_by_state"))
        return runtime

    async def preflight(self, issue=None):
        if issue is not None and len(self.repositories) != 1:
            raise ValueError("--issue requires a single repository workflow")
        rows = []
        for repo in self.repositories:
            p = repo.platform
            row = {"id": repo.name, "source": p.native_scope, "scope": p.scope, "workflow": str(repo.path),
                   "issue": p.policy.issue_enabled, "review": p.policy.review_enabled, "versioned": p.policy.versioned,
                   "backend": p.policy.backend, "goal_mode": bool(repo.raw.get("agent", {}).get("goal_mode")),
                   "listener": "webhook" if getattr(p, "event_driven", False) else "poll/watch",
                   "workflow_sha256": hashlib.sha256(repo.path.read_bytes()).hexdigest()}
            ref = SourceRef(platform_id=p.platform_id, scope=p.scope, kind="issue", key=str(issue or "1"))
            obs = Observation(source=ref, title="Preflight", description="Workflow prompt preflight")
            if issue is not None:
                obs = await p.read(ref)
                row["native"] = {"source": ref.model_dump(), "url": obs.url, "state": obs.native_state,
                                 "routed": obs.routed, "agreement": obs.agreement.ref if obs.agreement else None}
            if p.policy.issue_enabled:
                attempt = Attempt(id="preflight", owner="preflight", generation=1, input_version=digest(obs),
                                  role="work", backend=p.policy.backend, host="local")
                task = Task(ref=TaskRef(source=ref), phase=Phase.RUNNING, started=True, generation=1, attempt=attempt,
                            observation=obs, agreement=obs.agreement, budget_ms=p.policy.budget_ms)
                render_work_prompt(repo.prompt, task)
                row["prompt_rendered"] = True
            rows.append(row)
        return {"build": build_info(), "repositories": rows, "notifications": list(self.channels)}
