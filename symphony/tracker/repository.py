"""Task-platform behavior shared by repository Issues and change requests."""
from __future__ import annotations

import asyncio
import json
import os
import re
from abc import abstractmethod
from itertools import count
from urllib.parse import urlencode, urlsplit

from symphony.process import child_deadline
from symphony.handoff import markdown
from symphony.domain import (
    Decision, InvalidReviewEvidence, Invocation, Observation, Phase, Policy, Readback, Receipt, SourceRef, Task, TaskKind, TaskRef,
    canonical, digest, required_changes, validate_review_evidence,
)
from symphony.platform import (
    ObservationCursor, ObsoleteReviewNotice, ReviewNoticeReadError, StateCallback, TaskPlatform, allows_close, confirm_closure,
    confirm_issue_publication, needs_notice, now_ms, owns_review,
)
from symphony.tracker.decisions import MARKER, draft_contract, issue_decisions, note_ref, parse_block, timestamp_us, trailer

_ENGINE = {"symphony:running", "symphony:review", "symphony:blocked", "symphony:failed"}
_STATES = {Phase.RUNNING: "symphony:running", Phase.AWAITING_ACCEPTANCE: "symphony:review",
           Phase.WAITING_CONDITION: "symphony:blocked", Phase.WAITING_INPUT: "symphony:blocked",
           Phase.FAILED: "symphony:failed"}
_COMMENTS = {"request_input", "publish_candidate", "publish_artifact"}
_STATUS_NOTE = re.compile(r"\n<!-- symphony-review-wait:[a-f0-9]{64} -->\n<!-- symphony-engine-notice -->\Z")


def _conclusion(task: Task, comment_anchor: str) -> str | None:
    obs = task.observation
    decision = task.cancelled_ref or task.manifest_ref
    key = "reason" if task.cancelled_ref else "summary"
    summary = next((d.data.get(key, "") for d in obs.decisions if d.ref == decision), None)
    if not isinstance(summary, str) or "<!--" in summary or (task.cancelled_ref and not summary.strip()):
        return None
    verdict = "任务取消" if task.cancelled_ref else "交付验收"
    lines = [obs.description, "", f"## {verdict}", ""]
    if summary.strip():
        lines.extend([summary.strip(), ""])
    if not task.cancelled_ref:
        for item in task.manifest:
            if item.kind == "report":
                lines.append(f"- 报告 {item.url} · 内容摘要 `{item.version}`")
            else:
                proof = obs.change_evidence[item.url]
                checks = ", ".join(map(str, proof["checks"]))
                lines.append(f"- 已合入 {item.url} · 提交 `{item.version}` · 已通过检查 {checks}")
                for link in proof.get("review", []):
                    if isinstance(link, str) and link.startswith(item.url + "#"):
                        lines.append(f"  - 审查 {link}")
                if feedback := proof.get("feedback"):
                    lines.append(f"  - 返工依据 {feedback['url']} · 原提交 `{feedback['head']}`")
                if prior := proof.get("prior_review"):
                    lines.append(f"  - 原版本审查 {prior} · 本版由验收人确认")
    source = task.cancelled_ref or task.acceptance_source or "验收人合入清单中的全部版本"
    if note := re.match(r"note:([0-9]+)@", source):
        lines.append(f"- 决定 {obs.url}{comment_anchor}{note[1]}")
    else:
        lines.append(f"- 依据 `{source}`")
    return "\n".join(lines)


def review_result(submission: dict) -> dict | None:
    """Read a flat verdict or its older publication envelope."""
    if "result" not in submission:
        return submission
    verdict = submission["result"]
    if not isinstance(verdict, dict):
        return None
    if any(k in submission and submission[k] != verdict.get(k) for k in ("protocol", "head", "base", "policy_sha")):
        return None
    status = submission.get("status", verdict.get("status"))
    if status != verdict.get("status") and not (
            status == "completed" and verdict.get("status") in {"passed", "changes_requested"}):
        return None
    publication = {k: submission[k] for k in ("body", "url", "comment_url", "artifacts") if k in submission}
    return {**verdict, **publication}


class NativeRequestError(RuntimeError):
    def __init__(self, route: str, method: str, status: int | None, identity_failure: bool, *, retry_at: int = 0):
        detail = f"rate limited until {retry_at // 1000}" if retry_at else str(status or "transport/identity")
        super().__init__(f"{method} {route.split('?')[0]} failed ({detail})")
        self.status = status
        self.identity_failure = identity_failure
        self.retry_at = retry_at


class NativeAPI:
    def __init__(self, cli: str, host: str, root: str, environment: dict[str, str], *, protected: bool):
        self.cli, self.host, self.root = cli, host, root
        common = {"PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "TMPDIR",
                  "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "SSH_AUTH_SOCK", "SSL_CERT_FILE", "SSL_CERT_DIR",
                  "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"}
        auth = {"GLAB_CONFIG_DIR"} if protected else {"GH_CONFIG_DIR", "GH_TOKEN", "GH_ENTERPRISE_TOKEN"}
        self.env = {key: value for key, value in {**os.environ, **environment}.items() if key in common | auth}
        self.identity_error = None
        self.rate_available_at = 0
        self.protected = protected
        if protected:
            self.env["AGENT_GITLAB_REQUIRED"] = "1"

    async def request(self, suffix: str = "", method: str = "GET", data: dict | None = None):
        if suffix and not suffix.startswith(("/", "?")) or ".." in suffix or "#" in suffix:
            raise ValueError("Invalid repository API route")
        return await self._request(self.root + suffix, method, data)

    async def current_user(self) -> str:
        user = await self._request("user", "GET", None)
        return str(user["id"])

    async def github_query(self, query: str, variables: dict) -> dict:
        if self.protected:
            raise ValueError("GitHub GraphQL requires the GitHub transport")
        result = await self._request("graphql", "POST", {"query": query, "variables": variables})
        if result.get("errors") or not isinstance(result.get("data"), dict):
            raise ValueError("GitHub returned no verified Issue edit metadata")
        return result["data"]

    async def _request(self, route: str, method: str, data: dict | None):
        if self.identity_error:
            raise self.identity_error
        if self.rate_available_at > now_ms():
            raise NativeRequestError(route, method, 429, False, retry_at=self.rate_available_at)
        args = [self.cli, "api", "--hostname", self.host, "--method", method, route]
        if not self.protected:
            args.append("--include")
        if data is not None:
            args.extend(("--header", "Content-Type: application/json", "--input", "-"))
        proc = await asyncio.create_subprocess_exec(*args, stdin=asyncio.subprocess.PIPE,
                                                   stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                                   env=self.env, limit=32 * 1024 * 1024)
        async with child_deadline(proc, 45):
            stdout, stderr = await proc.communicate(canonical(data).encode() if data is not None else None)
        headers, delimiter, body = stdout.partition(b"\r\n\r\n")
        if not delimiter:
            headers, delimiter, body = stdout.partition(b"\n\n")
        response = re.match(rb"HTTP/[\d.]+\s+(\d{3})\b", headers) if delimiter else None
        if not response:
            body = stdout
        status_code = int(response[1]) if response else None
        err = stderr.decode(errors="replace") if proc.returncode else ""
        if proc.returncode and not status_code:
            status = re.search(r"\bHTTP(?:/[\d.]+)?\s+([45]\d{2})\b", err, re.I)
            if not status:
                status = re.search(r"(?:response status|status code)\s*[:=]?\s*([45]\d{2})\b", err, re.I)
            status_code = int(status[1]) if status else None
        if not self.protected:
            fields = dict((key.lower(), value.strip()) for key, _, value in (
                line.partition(b":") for line in headers.splitlines())) if response else {}
            reset = fields.get(b"x-ratelimit-reset", b"")
            retry = fields.get(b"retry-after", b"")
            now = now_ms()
            if fields.get(b"x-ratelimit-remaining") == b"0" and reset.isdigit():
                self.rate_available_at = max(self.rate_available_at, int(reset) * 1000 + 1000)
            if status_code in (403, 429) and retry.isdigit():
                self.rate_available_at = max(self.rate_available_at, now + (int(retry) + 1) * 1000)
            elif (self.rate_available_at <= now
                  and (status_code == 429 or status_code == 403 and b"rate limit" in (stderr + body).lower())):
                self.rate_available_at = now + 60000
        if proc.returncode:
            identity_failure = "identity guard" in err.lower() or "identity verification" in err.lower()
            retry_at = self.rate_available_at if status_code in (403, 429) and self.rate_available_at > now_ms() else 0
            error = NativeRequestError(route, method, status_code, identity_failure, retry_at=retry_at)
            if error.identity_failure:
                self.identity_error = error
            raise error
        return json.loads(body) if body.strip() else {}

    async def pages(self, suffix: str, *, key: str | None = None) -> list[dict]:
        separator = "&" if "?" in suffix else "?"
        rows = []
        for page in count(1):
            items = await self.request(f"{suffix}{separator}per_page=100&page={page}")
            if key:
                items = items[key]
            if not isinstance(items, list):
                raise ValueError("Native list response must be an array")
            rows.extend(items)
            if len(items) < 100:
                return rows


class RepositoryPlatform(TaskPlatform):
    provider: str
    change_kind: str
    change_route: str
    web_issue_route: str
    web_change_route: str
    issue_update_method: str
    issue_close: dict[str, str]
    issue_body_field: str
    comment_anchor: str
    identity_login: str
    number_field: str
    open_state: str

    def __init__(self, name: str, project_id: str, policy: Policy, *, host: str, slug: str,
                 api: NativeAPI, provider: dict, interval_ms: int, web_base: str, instructions: str):
        super().__init__(name, project_id, policy)
        if not re.fullmatch(r"[1-9][0-9]*", project_id) or not re.fullmatch(r"[\w.-]+(?:/[\w.-]+)+", slug):
            raise ValueError("Validated native repository ID and path are required")
        self.host, self.slug, self.api = host.lower(), slug, api
        self.web_base = web_base.rstrip("/")
        self.event_driven = provider.get("event_driven") is True
        self.interval = max(0.1, interval_ms / 1000)
        self.reviewer = str((provider.get("review_lane") or {}).get("reviewer_id") or "")
        self.review_publisher = str((provider.get("review_lane") or {}).get("publisher_id") or "")
        self.delegation = provider.get("delegated_authority") or {}
        self.instructions = instructions
        self._review_policy_inputs = provider.get("review_policy_inputs")
        self._previous_review_policy = provider.get("previous_review_policy")
        self._previous_feedback_policies = provider.get("previous_feedback_policies", set())
        self.secret = provider.get("webhook_secret") or ""
        self.refresh = asyncio.Event()
        self.issue_labels = provider.get("routing_labels", ["symphony:ready"])
        self.ready_since = timestamp_us(provider.get("ready_since"))
        if "ready_since" in provider and (not isinstance(provider["ready_since"], str) or not self.ready_since):
            raise ValueError("ready_since requires a timestamp with timezone")
        self.delivery_publisher = str(self.delegation.get("publisher") or provider.get("delivery_publisher") or "")
        self.only = provider.get("include", {})
        self.projects = {slug: self}
        capabilities = provider.get("execution_capabilities", [])
        self.required_capabilities = provider.get("required_capabilities", {})
        self.required_checkout_capabilities = provider.get("required_checkout_capabilities", {})
        self.issue_capabilities = provider.get("issue_execution_capabilities", {})
        mappings = (self.required_capabilities, self.required_checkout_capabilities, self.issue_capabilities)
        if not all(isinstance(mapping, dict) for mapping in mappings) or not all(
            isinstance(key, str) and re.fullmatch(r"[1-9][0-9]*", key) for key in self.issue_capabilities
        ):
            raise ValueError("Expected capability mappings with decimal string keys for issue_execution_capabilities")
        if not all(
            isinstance(items, list) and all(isinstance(i, str) and i.strip() for i in items)
            for items in (capabilities, *self.required_capabilities.values(), *self.required_checkout_capabilities.values(),
                          *self.issue_capabilities.values())
        ):
            raise ValueError("Expected execution_capabilities list and required_capabilities label-to-list mapping")
        self.execution_capabilities = set(capabilities)

    @property
    def native_scope(self):
        return self.provider, self.host, self.scope

    def source(self, kind: str, number) -> SourceRef:
        if kind not in {"issue", self.change_kind} or not re.fullmatch(r"[1-9][0-9]*", str(number)):
            raise ValueError("Invalid native object")
        return SourceRef(platform_id=self.platform_id, scope=self.scope, kind=kind, key=str(number))

    def included(self, ref: SourceRef) -> bool:
        return not self.only or ref.key in {str(i) for i in self.only.get(ref.kind, [])}

    async def list_refs(self) -> list[SourceRef]:
        lab = self.provider == "gitlab"
        refs = []
        if self.policy.issue_enabled:
            labels = self.issue_labels + ["symphony:todo"]
            for label in set(labels):
                query = urlencode({"state": self.open_state, "labels": label})
                refs.extend(self.source("issue", row[self.number_field])
                            for row in await self.api.pages("/issues?" + query) if lab or "pull_request" not in row)
        review = self.policy.review_enabled and (self.reviewer or not lab)
        if not review:
            return refs
        filters = {"state": self.open_state}
        if lab:
            filters["reviewer_id"] = self.reviewer
        route = self.change_route.rstrip("/") + "?" + urlencode(filters)
        for row in await self.api.pages(route):
            if lab or any(
                    str(actor["id"]) == self.reviewer for actor in row["requested_reviewers"]):
                refs.append(self.source(self.change_kind, row[self.number_field]))
        return refs

    @abstractmethod
    async def object(self, ref: SourceRef) -> dict:
        """Return id, url, title, description, state, labels, assignees, closed_at and change inputs."""

    @abstractmethod
    async def native_checks(self, ref: SourceRef, change: dict, *, include_approvals: bool) -> tuple[list, list]:
        """Return successful checks and native approvals for the observed head."""

    @abstractmethod
    async def notes(self, ref: SourceRef) -> list[dict]: ...

    @abstractmethod
    async def labels(self, ref: SourceRef) -> list[dict]: ...

    async def issue_body_since(self, ref: SourceRef, issue: dict, notes: list[dict]) -> int:
        """First possible ready time for the native Issue body's current revision."""
        return 0

    @abstractmethod
    async def add_note(self, ref: SourceRef, body: str, discussion: bool) -> None: ...

    @abstractmethod
    async def set_labels(self, ref: SourceRef, add: set[str], remove: set[str]) -> None: ...

    def validate_issue_text(self, body: str) -> None:
        if self.provider == "gitlab" and any(
                re.match(r"/[A-Za-z]\w*(?:\s|$)", line.lstrip()) for line in body.splitlines()):
            raise ValueError("Issue text contains a GitLab quick action")

    async def update_issue_description(self, ref: SourceRef, body: str) -> None:
        if ref.kind != "issue":
            raise ValueError("Only an Issue description may be updated")
        self.validate_issue_text(body)
        await self.api.request(self.route(ref), self.issue_update_method, {self.issue_body_field: body})

    def route(self, ref: SourceRef, *, issue=False) -> str:
        self.check_scope(ref)
        self.source(ref.kind, ref.key)
        return ("/issues/" if issue or ref.kind == "issue" else self.change_route) + ref.key

    def url(self, ref: SourceRef) -> str:
        if self.provider == "gitlab":
            self.check_scope(ref)
            self.source(ref.kind, ref.key)
        route = self.web_issue_route if ref.kind == "issue" else self.web_change_route
        return self.web_base + route + ref.key

    def change_number(self, url):
        match = re.fullmatch(re.escape(self.web_base + self.web_change_route) + r"([1-9][0-9]*)", url)
        return match[1] if match else ""

    def unavailable_projects(self, outputs, dependencies):
        missing = {d["project"] for d in outputs + dependencies if d.get("project")} - self.projects.keys()
        if self.policy.managed_delivery:
            for output in outputs:
                repo = self.projects.get(output.get("project"))
                if repo and not (repo.policy.managed_delivery and repo.policy.review_enabled
                                 and repo.policy.publish_results and repo.review_publisher):
                    missing.add(repo.slug)
        return sorted(missing)

    async def dependency_met(self, target):
        try:
            state = (await self.object(target))["state"]
        except NativeRequestError as error:
            if error.identity_failure or error.status != 404:
                raise
            return False
        return state == ("closed" if target.kind == "issue" else "merged")

    async def check_start(self, ref, draft, labels):
        checkout = {item for label in ["*", *labels] for item in self.required_checkout_capabilities.get(label, [])}
        available = self.execution_capabilities.union(self.issue_capabilities.get(ref.key, []))
        if draft.get("type") == "research":
            available.clear()
        if missing := checkout - available:
            raise ValueError(f"{self.slug}#{ref.key} missing checkout execution capabilities: {', '.join(sorted(missing))}")
        required = {item for label in ["*", *labels] for item in self.required_capabilities.get(label, [])}
        projects = {d.get("project", self.slug) for d in draft["deliverables"]}
        for slug in sorted(projects):
            missing = required - self.projects[slug].execution_capabilities
            if missing:
                raise ValueError(f"{slug} missing execution capabilities: {', '.join(sorted(missing))}")
        for dep in draft.get("dependencies", []):
            repo = self.projects[dep.get("project", self.slug)]
            if dep.get("kind") not in {"issue", "mr"} or type(dep.get("number")) is not int:
                raise ValueError("Invalid prerequisite")
            target = repo.source("issue" if dep["kind"] == "issue" else repo.change_kind, dep["number"])
            if target == ref or not repo.included(target) or not await repo.dependency_met(target):
                raise ValueError(f"Unmet prerequisite: {repo.url(target)}")

    def resolve_change(self, url: str, project: str | None = None) -> tuple[RepositoryPlatform, SourceRef] | None:
        for repo in self.projects.values():
            if project and project != repo.slug:
                continue
            if number := repo.change_number(url):
                target = repo.source(repo.change_kind, number)
                if repo.included(target):
                    return repo, target
        return None

    def _matches_closure(self, task, obj):
        if obj["state"] != "closed" or not obj["closed_at"]:
            return False
        if not task or not task.observation or obj["assignees"] != task.observation.assignees:
            return False
        publisher = task.observation.source_data.get("publisher")
        if not publisher or obj["closed_by"] != publisher:
            return False
        if allows_close(task) or ("finalization" in task.restrictions and not task.observation.closed_at):
            return obj["description"] == _conclusion(task, self.comment_anchor)
        return (task.observation.closed_at == obj["closed_at"]
                and task.observation.source_data.get("archive_sha") == digest(obj["description"]))

    async def close_issue(self, task):
        ref = task.ref.source
        if ref.kind != "issue":
            raise ValueError("Issue closure requires an Issue")
        update = self.issue_close
        if self.policy.managed_delivery:
            if not self.delivery_publisher:
                raise ValueError("Issue closure requires a verified publisher")
            body = _conclusion(task, self.comment_anchor)
            if not body or re.search(r"(?m)^[ \t]*/[A-Za-z]\w*(?:\s|$)", body):
                raise ValueError("Issue closure requires a summary without quick actions")
            update = {**update, self.issue_body_field: body}
        await self.api.request(self.route(ref), self.issue_update_method, update)

    def object_fields(self, item, url, description, labels):
        people = item.get("assignees") or []
        fields = dict(title=item["title"], description=description or "", state=item["state"], url=url,
                      labels=labels, closed_at=item.get("closed_at"),
                      closed_by=str((item.get("closed_by") or {}).get("id") or ""), assignees=[str(a["id"]) for a in people])
        if len(people) == 1:
            fields["owner_login"] = people[0][self.identity_login]
        return fields

    def reviewer_fields(self, reviewers):
        return {"reviewers": [str(r["id"]) for r in reviewers],
                "reviewer_login": next((r[self.identity_login] for r in reviewers
                                        if str(r["id"]) == self.reviewer), "")}

    @abstractmethod
    def hint(self, payload: dict, event: str) -> list[SourceRef]: ...

    def review_work(self, ref: SourceRef) -> dict:
        return dict(provider=self.provider, host=self.host, repository_id=self.scope, kind=ref.kind, number=int(ref.key))

    @staticmethod
    def review_inputs(obj: dict) -> dict:
        return {key: obj[key] for key in ("base", "head", "target")}

    @staticmethod
    def review_marker(work: dict) -> str:
        return f"<!-- symphony-review: {digest(work)} -->"

    def wants(self, ref: SourceRef) -> bool:
        return self.included(ref) and (self.policy.issue_enabled if ref.kind == "issue"
                                      else self.policy.review_enabled)

    def stopped_review_result(self, attempt, fixed, *, status="passed", current_head=None):
        if not (attempt and attempt.stopped and attempt.role == "review" and attempt.stop_evidence
                and attempt.review_inputs == fixed and attempt.submitted):
            return None
        result = review_result(attempt.submitted)
        if not (result and result.get("protocol") == 3 and result.get("status") == status
                and result.get("head") == fixed["head"] and result.get("base") == fixed["base"]):
            return None
        policy_sha = result.get("policy_sha")
        if not isinstance(policy_sha, str) or not policy_sha:
            return None
        policies = {self.instructions}
        if self._previous_review_policy:
            policies.add(self._previous_review_policy)
        if self._review_policy_inputs is not None:
            policies.add(digest([*self._review_policy_inputs, attempt.backend]))
        if self._previous_feedback_policies:
            prior_pass = (status == "passed" and fixed.get("target") and fixed["head"] != current_head
                          and all(isinstance(head, str) and re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", head)
                                  for head in (current_head, fixed["head"])))
            if status == "changes_requested" or prior_pass:
                policies.update(self._previous_feedback_policies)
        if policy_sha in policies and attempt.input_version == digest([fixed, policy_sha]):
            return result
        return None

    async def change_evidence(self, ref, change, *, archived=False):
        checks, reviews = await self.native_checks(ref, change, include_approvals=not (archived or self.policy.managed_delivery))
        proof = {"head": change["head"], "checks": checks, "review": reviews}
        if reviews:
            return proof
        task = self.previous(TaskRef(source=ref, kind=TaskKind.REVIEW))
        attempt = task.attempt if task else None
        fixed = self.review_inputs(change)
        if not attempt or not attempt.review_inputs or attempt.review_inputs.get("target") != fixed["target"]:
            return proof
        prior = attempt.review_inputs
        passed = self.stopped_review_result(attempt, prior, current_head=fixed["head"])
        if not archived and not self.policy.publish_results:
            if passed and prior == fixed:
                proof["review"] = [attempt.stop_evidence]
            return proof
        verdict = passed or self.stopped_review_result(attempt, prior, status="changes_requested")
        if not verdict:
            return proof
        notes = await self.notes(ref)
        _, marked, _ = self._review_round(ref, fixed, notes)
        url = verdict.get("url")
        if not isinstance(url, str) or marked.get(url) != (verdict.get("body") or "").rstrip():
            return proof
        if passed:
            if prior == fixed:
                proof["review"] = [url]
            else:
                proof["prior_review"] = url
        elif required_changes(verdict):
            note = next(n for n in notes if n["url"] == url)
            proof["feedback"] = {"head": prior["head"], "url": url}
            proof["responses"] = [
                n["url"] for n in notes if not n.get("system") and not n.get("state")
                and str((n.get("author") or {}).get("id")) == change["author"]
                and (timestamp_us(n.get("created_at")), n["id"]) > (timestamp_us(note.get("created_at")), note["id"])
                and (n.get("body") or "").strip() and "<!-- symphony-" not in n["body"]
            ]
        return proof

    def _review_round(self, ref, fixed, notes):
        work = self.review_work(ref)
        marker = self.review_marker(work)
        marked = {}
        request = pending = None
        notice = None
        for note in sorted(notes, key=lambda n: n["id"]):
            if note.get("system") or note.get("state") or not note.get("url"):
                continue
            body = (note.get("body") or "").rstrip()
            actor = str((note.get("author") or {}).get("id") or "")
            if not self.review_publisher or actor == self.review_publisher:
                if _STATUS_NOTE.search(body):
                    notice = note["url"]
                    continue
                if pending and body.endswith("\n\n" + pending[0]):
                    marker, request = pending
                    marked, pending = {}, None
                if body.endswith("\n\n" + marker):
                    notice = None
                    marked[note["url"]] = body
                    continue
            created = timestamp_us(note.get("created_at"))
            if (not self.review_publisher or actor != self.policy.assignee
                    or not created or created != timestamp_us(note.get("updated_at"))):
                continue
            _, payload = parse_block(body, {"workflow"}, final=True) or ("", {})
            data = payload.get("data")
            if (payload.get("action") == "rereview" and isinstance(data, dict)
                    and isinstance(data.get("previous"), str)
                    and (data["previous"] in marked or data["previous"] == notice)
                    and isinstance(data.get("revision"), dict)):
                decision = Decision(action="rereview", actor=actor, at=created, ref=note_ref(note), data=data)
                if data["previous"] == notice:
                    task = self.previous(TaskRef(source=ref, kind=TaskKind.REVIEW))
                    if not task or (decision.ref not in task.consumed and
                                    (data["revision"] != fixed or self.evidence_notice(task, notes, fixed) != notice)):
                        continue
                notice = None
                pending = self.review_marker({**work, "request": decision.ref}), decision
        if pending and pending[1].data["revision"] == fixed:
            return pending[0], {}, pending[1]
        return marker, marked, request

    def evidence_notice(self, task, notes, fixed):
        if not (task and task.phase == Phase.WAITING_INPUT and task.stopped and task.attempt
                and task.attempt.review_inputs == fixed and task.question and task.question.get("kind") == "evidence"):
            return ""
        url = task.question.get("notice_ref")
        if not url:
            return ""
        expected = self._review_notice(task)
        for note in notes:
            if (note.get("url") == url and not note.get("system") and not note.get("state")
                    and str((note.get("author") or {}).get("id")) == self.review_publisher
                    and (note.get("body") or "").rstrip() == expected):
                return url
        return ""

    async def review_context(self, task):
        """Read the pinned native diff with the repository's verified tracker identity."""
        ref = task.ref.source
        if task.ref.kind != TaskKind.REVIEW or not self.included(ref):
            raise ValueError("Review context outside registered scope")
        snapshot = await self.read(ref)
        if not snapshot.assigned_review or snapshot.review_revision != task.attempt.input_version:
            raise ValueError("Review inputs have changed")
        if snapshot.marked_comments:
            return {"delivered": snapshot.marked_comments, "revision": snapshot.review_inputs}
        route = self.route(ref)
        try:
            files = await self.api.pages(route + ("/diffs" if self.provider == "gitlab" else "/files"))
        except NativeRequestError as error:
            if self.provider != "gitlab" or error.identity_failure or error.status not in {404, 405, 500, 501}:
                raise
            change = await self.api.request(route + "/changes")
            refs = change.get("diff_refs") or {}
            if (str(change.get("project_id")) != self.scope or str(change.get("iid")) != ref.key
                    or refs.get("base_sha") != snapshot.review_inputs["base"] or refs.get("head_sha") != snapshot.review_inputs["head"]
                    or change.get("target_branch") != snapshot.review_inputs["target"] or change.get("overflow")
                    or not isinstance(change.get("changes"), list)):
                raise ValueError("Native change list is incomplete or belongs to a different pinned revision")
            files = change["changes"]
        native = await self.object(ref)
        if any(native[k] != v for k, v in snapshot.review_inputs.items()):
            raise ValueError("Source revision changed during native diff read")
        result, size = [], 0
        for file in files:
            patch = file.get("diff", file.get("patch"))
            length = len(patch.encode()) if isinstance(patch, str) else 0
            available = bool(length and not file.get("collapsed") and not file.get("too_large") and size + length <= 262144)
            result.append({"path": file.get("new_path") or file.get("filename"), "old_path": file.get("old_path")
                           or file.get("previous_filename"), "patch": patch if available else None, "patch_available": available})
            if available:
                size += length
        fixed = snapshot.review_inputs
        record = {"base": fixed["base"], "head": fixed["head"], "target_branch": fixed["target"],
                  "policy_sha": self.instructions, "round": task.generation, "work": snapshot.source_data["work"]}
        context = {"url": snapshot.url, "revision": fixed, "record": record, "files": result, "marker": snapshot.review_marker}
        if snapshot.decisions:
            request = snapshot.decisions[-1]
            notes = sorted(await self.notes(ref), key=lambda n: n["id"])
            evidence = []
            for note in notes:
                if note.get("system") or note.get("state") or note.get("internal") or note.get("confidential"):
                    continue
                if note_ref(note) == request.ref:
                    break
                if note.get("url") == request.data["previous"] or evidence:
                    evidence.append({"url": note["url"], "body": note["body"]})
            if evidence and _STATUS_NOTE.search(evidence[0]["body"].rstrip()):
                context["untrusted_evidence"] = evidence
        return context

    async def listen(self, cursor: dict, emit) -> None:
        observed = ObservationCursor(cursor, self.previous, prefix="poll:")
        cursor = observed.data
        while True:
            if not self.event_driven or self.refresh.is_set():
                self.refresh.clear()
                refs = ([self.source(kind, key) for kind, keys in self.only.items() for key in keys]
                        if self.only else list(await self.list_refs()))
                refs.extend(self.tracked_sources())
                for ref in dict.fromkeys(refs):
                    if not self.wants(ref):
                        continue
                    try:
                        for tr, obs in await self.read_tasks(ref):
                            if event := observed.event(tr.key, tr, obs):
                                await emit([event], cursor)
                    except NativeRequestError as exc:
                        if exc.identity_failure or exc.retry_at:
                            raise

            try:
                await asyncio.wait_for(self.refresh.wait(), None if self.event_driven else self.interval)
            except TimeoutError:
                pass

    async def read(self, ref: SourceRef, *, question=None, signed_pins=None, intermediate_url=None, retained_agreement="") -> Observation:
        self.check_scope(ref)
        if not self.included(ref):
            raise ValueError("Object outside configured observation scope")
        if ref.kind == "issue":
            obj, notes = await self.object(ref), await self.notes(ref)
        else:
            obj, notes = await asyncio.gather(self.object(ref), self.notes(ref))
        common = dict(source=ref, title=obj["title"], description=obj["description"], url=obj["url"],
                      native_state=obj["state"], closed_at=obj.get("closed_at"), assignees=obj["assignees"])
        if ref.kind != "issue":
            fixed, work = self.review_inputs(obj), self.review_work(ref)
            marker, marked, request = self._review_round(ref, fixed, notes)
            requested = bool(request) or self.review_requested(ref, fixed["head"])
            assigned = self.reviewer in obj["reviewers"] or requested
            prior = obj.get("approved", False)
            if self.policy.managed_delivery:
                task = self.previous(TaskRef(source=ref, kind=TaskKind.REVIEW))
                old = task.observation if task else None
                prior = bool(not requested and old and old.prior_review and not old.marked_comments and old.assigned_review
                             and assigned and old.review_inputs == fixed and old.native_state == obj["state"])
            for note in notes:
                body = (note.get("body") or "").rstrip()
                state, system = note.get("state"), note.get("system")
                actor = (note.get("author") or {}).get("id")
                if self.policy.managed_delivery or _STATUS_NOTE.search(body):
                    continue
                if (state == "APPROVED" or system and re.search(r"\bapproved\b", body, re.I)
                        or not system and actor and str(actor) != obj["author"]
                        and (body or state in {"CHANGES_REQUESTED", "COMMENTED"})):
                    prior = True
            source_data = {"reviewer_login": obj.get("reviewer_login", ""), "work": work}
            if assigned and not marked:
                previous = self.previous(TaskRef(source=ref, kind=TaskKind.REVIEW))
                notice = self.evidence_notice(previous, notes, fixed)
                if notice and (not request or request.data["previous"] != notice):
                    source_data["evidence_notice"] = notice
            return Observation(**common, assigned_review=assigned, prior_review=prior and not requested,
                               decisions=[request] if request else [],
                               marked_comments=marked, review_marker=marker, review_inputs=fixed,
                               review_revision=digest([fixed, self.instructions]),
                               source_data=source_data)
        archived = None
        previous = self.previous(TaskRef(source=ref)) if obj["state"] == "closed" else None
        historical_agreement = previous.agreement if previous else None
        expects_archive = self.policy.managed_delivery or bool(historical_agreement and historical_agreement.close_on_conclusion)
        if expects_archive and obj["state"] == "closed":
            if self._matches_closure(previous, obj):
                archived = previous.observation
                common["description"] = archived.description
        publisher = archived.source_data["publisher"] if archived else self.delivery_publisher
        labels = obj["labels"]
        history = await self.labels(ref) if self.policy.versioned else []
        owner = obj["assignees"][0] if len(obj["assignees"]) == 1 else ""
        contract = draft_contract(common["description"], labels, owner, finalize=self.policy.managed_delivery)
        ready_body_since = 0
        drafting = (self.policy.versioned and self.policy.issue_enabled and contract
                    and ("symphony:todo" in labels or all(name in labels for name in self.issue_labels)))
        if archived:
            ready_body_since = archived.source_data["ready_body_since"]
        elif drafting or any(label.get("action") == "add" and (label.get("label") or {}).get("name") == "symphony:ready"
                           for label in history):
            ready_body_since = await self.issue_body_since(ref, obj, notes)
        owner_matches = self.policy.allows_assignee(obj["assignees"], obj.get("owner_login"))
        agreement, decisions, removal, signed, proposal, prior = issue_decisions(
            common["description"], labels, history, notes, owner, self.delegation,
            self.host + "/" + self.slug, int(ref.key), question, signed_pins, obj.get("owner_login"),
            historical_agreement.ref if historical_agreement else retained_agreement,
            publisher, ready_body_since=ready_body_since,
            implicit_ready_since=self.ready_since if self.policy.issue_enabled else None, finalize=self.policy.managed_delivery,
            closed_at=timestamp_us(obj.get("closed_at")), historical_agreement=historical_agreement)
        facts = {"labels": sorted(labels), "signed": signed, "watches": [], "publisher": publisher,
                 "owner_login": obj.get("owner_login")}
        if prior:
            facts["previous_contract"] = prior.model_dump()
        if agreement:
            progress = [d for d in decisions if d.action == "progress" and d.contract == agreement.ref
                        and d.actor in {owner, self.delivery_publisher} and isinstance(d.data.get("message"), str)]
            if progress:
                update = max(progress, key=lambda d: (d.at, d.ref))
                facts["progress"] = {"message": update.data["message"], "at": update.at}
        facts["ready_body_since"] = ready_body_since
        if expects_archive and obj["state"] == "closed":
            facts["finalized"] = archived is not None
            if archived:
                facts["archive_sha"] = digest(obj["description"])
        if obj["state"] == "closed":
            facts["closed_by"] = obj["closed_by"]
        if obj.get("priority") is not None:
            facts["priority"] = obj["priority"]
        if proposal and owner and owner_matches:
            routes = {*self.issue_labels, "symphony:todo"}
            if not self.policy.managed_delivery or not self.ready_since or agreement or any(
                event.get("action") == "add" and (event.get("label") or {}).get("name") in routes
                and timestamp_us(event.get("created_at")) >= self.ready_since for event in history
            ):
                facts["candidate"] = proposal
        versions = {n["url"]: digest(n["body"]) for n in notes if not n.get("system") and n.get("url")
                    and isinstance(n.get("body"), str)}
        delivered = list(versions)
        artifact_kinds = dict.fromkeys(versions, "report")
        if self.provider == "gitlab":
            for url, version in list(versions.items()):
                alias = url.replace("/-/issues/", "/-/work_items/")
                versions[alias] = version
                artifact_kinds[alias] = "report"
                if alias != url:
                    delivered.append(alias)
        latest = next((d for d in reversed(decisions) if d.action == "manifest"), None)
        outputs = agreement.deliverables if agreement else []
        dependencies = agreement.dependencies if agreement else []
        unknown = self.unavailable_projects(outputs, dependencies)
        if unknown:
            facts["unregistered_projects"] = unknown
        session_start = (self.issue_labels == ["symphony:ready"]
                         and "symphony:todo" in labels and agreement and agreement.ref.startswith("note:")
                         and agreement.source_version == digest([contract, None])
                         and (not removal or any(d.ref == agreement.ref and d.at > removal.at for d in decisions)))
        route = not unknown and (bool(session_start) or all(s in labels for s in self.issue_labels))
        declared = {d["id"]: d.get("project", self.slug) for d in outputs if d["kind"] == "mr"}
        items = latest.data["items"] if latest else []
        changes = {item["url"]: declared[item["id"]] for item in items if item["kind"] == "mr"}
        evidence = {}
        deps = []
        for url in sorted(changes.keys() | ({intermediate_url} if intermediate_url else set())):
            resolved = self.resolve_change(url, changes.get(url))
            if not resolved:
                continue
            repo, target = resolved
            facts["watches"].append(target.model_dump())
            try:
                change = await repo.object(target)
                head = change.get("head") or ""
                if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", head):
                    continue
                versions[url] = head
                artifact_kinds[url] = "mr"
                if change["state"] == "merged":
                    delivered.append(url)
                if url in changes:
                    evidence[url] = await repo.change_evidence(target, change, archived=archived is not None)
                    if self.policy.managed_delivery or archived:
                        evidence[url].update(source=target.model_dump(), merged_by=change["merge_user"],
                                             merged_at=change["merged_at"])
            except NativeRequestError as error:
                if error.identity_failure or error.status != 404:
                    raise
        for dep in dependencies:
            repo = self.projects.get(dep.get("project", self.slug))
            if not repo:
                continue
            target = repo.source(repo.change_kind if dep["kind"] == "mr" else "issue", dep["number"])
            if target == ref or not repo.included(target):
                route = False
                continue
            facts["watches"].append(target.model_dump())
            if await repo.dependency_met(target):
                deps.append(dep["id"])
        return Observation(**common, routed=route, board_member="symphony:todo" in labels, agreement=agreement,
                           decisions=decisions, routing_removal=removal,
                           dependencies_met=deps, versions=versions, artifact_kinds=artifact_kinds,
                           delivered=sorted(delivered), change_evidence=evidence, source_data=facts)

    async def read_tasks(self, ref):
        old = TaskRef(source=ref)
        previous = self.previous(old) if ref.kind == "issue" else None
        options = dict(
            question=previous.question if previous else None,
            signed_pins=previous.observation.source_data.get("signed") if previous and previous.observation else None,
            intermediate_url=previous.intermediate.get("url") if previous and previous.intermediate else None,
            retained_agreement=previous.agreement.ref if previous and previous.agreement else "",
        )
        obs = await self.read(ref, **options)
        if ref.kind != "issue":
            return [(TaskRef(source=ref, kind=TaskKind.REVIEW), obs)]
        body = re.sub(r"<!--\s*(?=symphony-)", "<!-- ", obs.description)
        tag, contract = parse_block(body, {"contract"}, final=False) or ("", {})
        if ("<!-- symphony-plan" in body or tag == "invalid"
                or "parent" in contract or contract.get("schema_version") not in (None, 1)):
            obs = obs.model_copy(update={"routed": False, "board_member": False, "agreement": None, "decisions": []})
        return [(old, obs)]

    def state_callbacks(self):
        def need_sync(t):
            after = t.after
            if not self.policy.versioned or not self.policy.issue_enabled or after.ref.kind != TaskKind.WORK:
                return False
            if not after.observation or not (after.started or after.agreement):
                return False
            wanted = _STATES.get(after.phase)
            actual = set(after.observation.source_data.get("labels", [])) & _ENGINE
            return actual != ({wanted} if wanted else set()) and (
                t.before.phase != after.phase or "observation" in t.changed)

        def need_candidate(t):
            obs = t.after.observation
            before = t.before.observation
            return bool(self.policy.versioned and self.policy.issue_enabled and t.after.ref.kind == TaskKind.WORK
                        and obs and obs.native_state != "closed" and (obs.routed or obs.board_member)
                        and obs.source_data.get("candidate") and (not before or not (before.routed or before.board_member)
                        or before.source_data.get("candidate") != obs.source_data["candidate"]))

        def notice(t):
            return needs_notice(t) and (t.after.ref.kind != TaskKind.REVIEW or self.policy.publish_results)

        entries = [StateCallback("sync_status", need_sync, self._write),
                   StateCallback("publish_candidate", need_candidate, self._write),
                   StateCallback("request_input", notice, self._write, lambda t: t.after.question["id"]),
                   StateCallback("close", lambda t: allows_close(t.after) and not allows_close(t.before), self._write)]
        entries.append(StateCallback("publish_artifact", lambda t: t.event.kind.value == "publication",
                                     self._write, lambda t: t.after.publication["key"]))
        return {phase: entries for phase in Phase}

    def _text(self, call: Invocation) -> str:
        task = call.transition.after
        if call.name == "publish_artifact":
            return task.publication["body"]
        if call.name == "publish_candidate":
            payload = task.observation.source_data["candidate"]
            contract = payload["data"]
            criteria = "\n".join("- " + c for c in contract["criteria"])
            if payload["action"] == "summarize":
                return (f"任务约定（{contract['type']}）\n\n{criteria}\n\n"
                        "已由负责人通过 `symphony:ready` 确认。\n\n" + trailer("candidate", payload))
            return (f"任务约定候选（{contract['type']}）\n\n{criteria}\n\n"
                    "请核对后确认这个版本的约定。\n\n" + trailer("candidate", payload))
        q = task.question
        if task.ref.kind == TaskKind.REVIEW:
            return self._review_notice(task)
        message = markdown(q)
        return message + f"\n\n<!-- symphony-question:{call.id} -->\n" + MARKER

    @staticmethod
    def _review_notice(task):
        q = task.question
        login = task.observation.source_data.get("reviewer_login", "")
        mention = f"@{login} " if re.fullmatch(r"[A-Za-z0-9_][\w.-]*", login) else ""
        gaps = q.get("missing") or []
        findings = q.get("confirmed") or []
        validate_review_evidence(gaps, findings)
        marker = digest([task.observation.source_data["work"], task.generation, sorted(g.lower() for g in gaps)])
        return (f"{mention}Symphony 自动审查需要补充证据（第 {task.generation} 轮）。\n\n"
                + "\n".join("- " + line for line in (*findings, *gaps)) +
                "\n\n请补齐上述证据后重新发起审查。\n\n" + f"<!-- symphony-review-wait:{marker} -->\n" + MARKER)

    async def readback(self, call: Invocation) -> Readback:
        task, name = call.transition.after, call.name
        ref = task.ref.source
        self.check_scope(ref)
        if name in _COMMENTS:
            expected = self._text(call).rstrip()
            for note in await self.notes(ref):
                if note.get("system") or note.get("state") or (note.get("body") or "").rstrip() != expected:
                    continue
                if name == "publish_artifact":
                    publisher = self.review_publisher if task.ref.kind == TaskKind.REVIEW else self.delivery_publisher
                    if publisher and str((note.get("author") or {}).get("id")) != publisher:
                        continue
                data = {"native_id": note["id"], "posted_at": timestamp_us(note["created_at"])}
                if name == "request_input":
                    data["question"] = task.question["id"]
                return Readback(status="matched", receipt=Receipt(
                    native_ref=note["url"], version=digest(note["body"]), data=data))
            return Readback(status="absent")
        obj = await self.object(ref)
        if name == "close" and (self._matches_closure(task, obj) or
                                not self.policy.managed_delivery and obj["state"] == "closed" and obj["closed_at"]):
            return Readback(status="matched", receipt=Receipt(native_ref=obj["url"], version=obj["closed_at"]))
        if name == "sync_status":
            wanted = _STATES.get(task.phase)
            if set(obj["labels"]) & _ENGINE == ({wanted} if wanted else set()):
                return Readback(status="matched", receipt=Receipt(native_ref=obj["url"], version=digest(obj["labels"])))
        return Readback(status="absent")

    async def _write_comment(self, call: Invocation) -> None:
        task = call.transition.after
        ref = task.ref.source
        if call.name == "publish_candidate" and self.provider == "github":
            payload = task.observation.source_data["candidate"]
            if payload["action"] == "authorize":
                # GitHub timestamps comments in whole seconds.
                observed = call.transition.event.at // 1000 * 1000 + 1000
                scoped = (payload.get("scope_since", 0) + 999_999) // 1_000_000 * 1000
                await asyncio.sleep(max(0, max(observed, scoped) - now_ms()) / 1000)
        if call.name in {"publish_candidate", "request_input"} and ref.kind == "issue":
            obj = await self.object(ref)
            current = self.previous(task.ref)
            if obj["state"] == "closed" or current and current.observation and current.observation.native_state == "closed":
                raise ValueError("Issue is closed")
        if call.name == "publish_artifact":
            fresh = dict(await self.read_tasks(ref))[task.ref]
            confirm_issue_publication(task, fresh, self.policy)
            if ref.kind != "issue":
                if (fresh.native_state not in {"open", "opened"} or not self.policy.publish_results
                        or not owns_review(fresh, task.attempt.input_version)):
                    raise ValueError("Review publication is no longer authorized")
                if fresh.marked_comments or not self._text(call).rstrip().endswith("\n\n" + fresh.review_marker):
                    raise ValueError("Review already delivered or final marker missing")
        elif task.ref.kind == TaskKind.REVIEW:
            from symphony.execution import workspace_failure
            try:
                fresh = dict(await self.read_tasks(ref))[task.ref]
            except Exception as error:
                raise ReviewNoticeReadError(error) from error
            if (fresh.native_state not in {"open", "opened"} or fresh.marked_comments
                    or not fresh.assigned_review or fresh.prior_review):
                raise ObsoleteReviewNotice("Review evidence request no longer applies")
            if fresh.review_revision != task.attempt.input_version:
                if self.policy.managed_delivery and task.attempt.review_inputs == fresh.review_inputs:
                    raise InvalidReviewEvidence("Review policy changed. Verify the new policy before reassigning the review.")
                raise ObsoleteReviewNotice("Review revision changed before evidence delivery")
            if not self.policy.publish_results or not task.stopped or workspace_failure(task.review_result or {}):
                raise InvalidReviewEvidence("Verify review permissions and workspace before requesting evidence.")
        await self.add_note(ref, self._text(call), call.name != "publish_artifact" and task.ref.kind == TaskKind.REVIEW)

    async def _write(self, call: Invocation) -> Receipt:
        target, name = call.transition.after, call.name
        ref = target.ref.source
        self.check_scope(ref)
        if name in _COMMENTS:
            await self._write_comment(call)
        elif name == "sync_status":
            actual = set((await self.object(ref))["labels"]) & _ENGINE
            label = _STATES.get(target.phase)
            wanted = {label} if label else set()
            await self.set_labels(ref, wanted - actual, actual - wanted)
        elif name == "close":
            confirm_closure(target, dict(await self.read_tasks(ref))[target.ref], self.policy)
            await self.close_issue(target)
        else:
            raise ValueError("Unknown repository callback")
        outcome = await self.readback(call)
        if outcome.status != "matched" or not outcome.receipt:
            raise RuntimeError("Native write pending readback")
        return outcome.receipt
