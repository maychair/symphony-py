"""Assemble task platforms from a repository workflow or a multi-repository service manifest."""
from __future__ import annotations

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

from symphony.domain import Policy, digest
from symphony.execution import WorkerExecution
from symphony.journal import Journal
from symphony.runtime import Runtime
from symphony.tracker.files import LocalFilePlatform
from symphony.tracker.forges import GitHubPlatform, GitLabPlatform
from symphony.tracker.repository import NativeAPI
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
            "capabilities": {"task_lifecycle": 1, "task_workflow": 2, "plan_schemas": [1, 2],
                             "journal": 1, "review_marker": 1, "review_journal": 4,
                             "delegated_authority": 1}}


def expand(value, env):
    if isinstance(value, str) and re.fullmatch(r"\$[A-Za-z_]\w*", value):
        return env.get(value[1:], "")
    if isinstance(value, dict):
        return {k: expand(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [expand(v, env) for v in value]
    return value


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
    def __init__(self, manifest: Path, state: Path | None = None):
        self.path = manifest.resolve(strict=True)
        self.definition = WorkflowLoader(self.path).load()
        self.raw = self.definition.config
        self.state = (state or Path(self.raw.get("state_dir") or self.path.parent / ".symphony")).expanduser().resolve()
        self.repositories: list[Repository] = []
        self.build = build_info()
        self.topology = ""

    async def load(self):
        definitions = self.raw.get("repositories")
        if definitions is None:
            tracker = self.raw.get("tracker") or {}
            name = self.raw.get("id") or self.path.parent.name
            definitions = [{"id": name, "workflow": str(self.path)}]
        if not isinstance(definitions, list) or not definitions:
            raise ValueError("A service must contain at least one repository")
        scopes = set()
        names = set()
        from symphony.platform import Registry
        registry = Registry()
        for entry in definitions:
            name = entry["id"]
            if not isinstance(name, str) or not re.fullmatch(r"[\w.-]+", name) or name in {".", ".."} or name in names:
                raise ValueError("Invalid or duplicate repository name")
            path = (self.path.parent / entry["workflow"]).resolve(strict=True)
            wf = WorkflowLoader(path).load()
            env = expand(entry.get("environment") or {}, os.environ)
            raw = expand(wf.config, {**os.environ, **env})
            platform, instructions = await self._platform(name, raw, env, path)
            registry.register_platform(platform)
            if platform.native_scope in scopes:
                raise ValueError(f"Duplicate native source: {name}")
            names.add(name)
            scopes.add(platform.native_scope)
            self.repositories.append(Repository(name, path, raw, wf.prompt_template, env, platform, instructions))
        self.topology = digest([[r.name, str(r.path), list(r.platform.native_scope)] for r in self.repositories])
        return self

    async def _platform(self, name, raw, env, workflow):
        tracker = raw.get("tracker") or {}
        kind = tracker.get("kind", "gitlab")
        provider = dict(tracker.get("provider") or {})
        review = provider.get("review_lane") or {}
        agent = raw.get("agent") or {}
        ws = raw.get("workspace") or {}
        worker = raw.get("worker") or {}
        hosts = worker.get("ssh_hosts") or []
        if not isinstance(hosts, list) or not all(isinstance(h, str) and re.fullmatch(r"[\w.@:-]+", h) for h in hosts):
            raise ValueError("Invalid SSH worker hosts")
        host = worker.get("host") or (hosts[0] if hosts else "local")
        interval = (raw.get("polling") or {}).get("interval_ms", 30000)
        policy = Policy(assignee=str(tracker.get("assignee") or ""), versioned=provider.get("task_workflow", kind == "local"),
                        issue_enabled=tracker.get("disabled") is not True, review_enabled=review.get("enabled") is True
                        and review.get("disabled") is not True, publish_results=review.get("publish_results") is not False,
                        budget_ms=agent.get("run_budget_ms") or 21600000, backend=agent.get("backend", "codex"),
                        host=host, hosts=hosts or [host], host_slots=worker.get("max_concurrent_agents_per_host"),
                        issue_cleanup=bool(ws.get("issue_cleanup_command") or ws.get("release_on_close")))
        if policy.backend not in {"codex", "omp"} or policy.backend == "omp" and (agent.get("goal_mode") or host != "local"):
            raise ValueError(f"{name}: unsupported execution mode")
        if kind == "local":
            directory = workflow.parent / tracker["directory"]
            return LocalFilePlatform(name, directory, policy, principal=policy.assignee or os.environ.get("USER", ""),
                                     uid=tracker.get("uid"), interval_ms=interval), ""
        if kind not in {"gitlab", "github"}:
            from symphony.tracker.services import service_platform
            return service_platform(name, kind, raw, policy, interval), ""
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
        if lab and not tracker.get("provider"):
            provider["active_states"] = tracker.get("active_states", ["Todo", "In Progress"])
            provider["terminal_states"] = tracker.get("terminal_states", ["Done", "Closed", "Cancelled"])
        if "merge_cleanup_command" in ws:
            provider["merge_cleanup"] = True
        if provider.get("delegated_authority"):
            delegation = provider["delegated_authority"]
            if (set(delegation) != {"principal", "publisher", "public_key"} or policy.assignee != delegation["principal"]
                    or type(delegation["publisher"]) is not int or delegation["publisher"] <= 0
                    or len(base64.b64decode(delegation["public_key"], validate=True)) != 32):
                raise ValueError("Invalid delegated authority policy")
        if policy.review_enabled and not str(review.get("reviewer_id", "")).isdigit():
            raise ValueError("Review requires a native reviewer ID")
        if provider.get("event_driven") and not provider.get("webhook_secret") and not review.get("webhook_secret"):
            raise ValueError(f"{name}: webhook secret is missing")
        provider["webhook_secret"] = provider.get("webhook_secret") or review.get("webhook_secret")
        inputs = [Path(f).expanduser().read_text() for f in review.get("instruction_files", [])]
        instructions = "\n\n".join(inputs)
        cls = GitLabPlatform if lab else GitHubPlatform
        platform = cls(name, str(project_id), policy, host=native_host, slug=slug, api=api, provider=provider,
                       interval_ms=interval, web_base=f"{url.scheme}://{native_host}/{slug}",
                       instructions=digest([inputs, review.get("result_command"), review.get("model_settings")]))
        return platform, instructions

    def make_runtime(self, *, shadow=False):
        runtime = Runtime(Journal(self.state / "tasks.sqlite3"), shadow=shadow)
        runtime.repositories = self.repositories
        runtime.build = self.build
        for repo in self.repositories:
            worker = WorkerExecution(runtime, repo.platform, repo.raw, repo.prompt, self.state / "runs" / repo.name,
                                     repo.environment, repo.instructions)
            slots = (repo.raw.get("agent") or {}).get("max_concurrent_agents", 10)
            runtime.register_platform(repo.platform, slots, worker)
        from symphony.plan_native import NativePlans
        runtime.plans = NativePlans(runtime, self.repositories)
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
            row["native_tools"] = [s["name"] for s in getattr(p, "agent_tools", [])]
            if issue is not None:
                from symphony.domain import SourceRef
                ref = SourceRef(platform_id=p.platform_id, scope=p.scope, kind="issue", key=str(issue))
                obs = await p.read(ref)
                row["native"] = {"source": ref.model_dump(), "url": obs.url, "state": obs.native_state,
                                 "routed": obs.routed, "agreement": obs.agreement.ref if obs.agreement else None}
            rows.append(row)
        return {"build": self.build, "repositories": rows}
