"""Task-platform behavior shared by repository Issues and change requests."""
from __future__ import annotations

import asyncio
import json
import os
import re
from abc import abstractmethod
from itertools import count
from urllib.parse import urlencode, urlsplit, unquote

from symphony.process import child_deadline
from symphony.domain import (
    Invocation, Observation, Phase, Policy, Readback, Receipt, SourceRef, TaskKind, TaskRef,
    canonical, digest,
)
from symphony.platform import ObservationCursor, StateCallback, TaskPlatform, allows_close, confirm_closure, confirm_issue_publication, needs_notice, now_ms, owns_review
from symphony.tracker.decisions import MARKER, PAUSE, RESUME, draft_contract, issue_decisions, parse_block, timestamp_us, trailer

_ENGINE = {"symphony:running", "symphony:review", "symphony:blocked", "symphony:failed"}
_STATES = {Phase.RUNNING: "symphony:running", Phase.AWAITING_ACCEPTANCE: "symphony:review",
           Phase.WAITING_CONDITION: "symphony:blocked", Phase.WAITING_INPUT: "symphony:blocked",
           Phase.FAILED: "symphony:failed"}
_PLAN_EFFECTS = {"publish_manifest", "close_plan", "reopen_member"}
_COMMENTS = {"request_input", "publish_candidate", "publish_artifact"}
_STATUS_NOTE = re.compile(r"\n<!-- symphony-review-wait:[a-f0-9]{64} -->\n<!-- symphony-engine-notice -->\Z")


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


async def native_pages(request, route, key=None, *, error="Native list response must be an array"):
    separator = "&" if "?" in route else "?"
    for page in count(1):
        items = await request(f"{route}{separator}per_page=100&page={page}")
        if key:
            items = items[key]
        if not isinstance(items, list):
            raise ValueError(error)
        yield items
        if len(items) < 100:
            return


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

    async def request(self, suffix: str = "", method: str = "GET", data: dict | None = None, *, include_status=False):
        if suffix and not suffix.startswith(("/", "?")) or ".." in suffix or "#" in suffix:
            raise ValueError("Invalid repository API route")
        return await self._request(self.root + suffix, method, data, include_status=include_status)

    async def github_query(self, query: str, variables: dict) -> dict:
        if self.protected:
            raise ValueError("GitHub GraphQL requires the GitHub transport")
        result = await self._request("graphql", "POST", {"query": query, "variables": variables})
        if result.get("errors") or not isinstance(result.get("data"), dict):
            raise ValueError("GitHub returned no verified Issue edit metadata")
        return result["data"]

    async def _request(self, route: str, method: str, data: dict | None, *, include_status=False):
        if self.identity_error:
            raise self.identity_error
        if self.rate_available_at > now_ms():
            raise NativeRequestError(route, method, 429, False, retry_at=self.rate_available_at)
        args = [self.cli, "api", "--hostname", self.host, "--method", method, route]
        if include_status or not self.protected:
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
        if not include_status:
            return json.loads(body) if body.strip() else {}
        if not response:
            raise ValueError("Unrecognized native REST response")
        return {"status": status_code, "body": json.loads(body) if body.strip() else None}

    async def pages(self, suffix: str, *, key: str | None = None) -> list[dict]:
        return [item async for page in native_pages(self.request, suffix, key) for item in page]


class RepositoryPlatform(TaskPlatform):
    provider: str
    change_kind: str
    change_route: str
    web_issue_route: str
    web_change_route: str
    issue_update_method: str
    issue_states: tuple[dict[str, str], dict[str, str]]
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
        self.delegation = provider.get("delegated_authority") or {}
        self.instructions = instructions
        self.legacy_review_policy = provider.get("legacy_review_policy", "")
        self._review_policy_inputs = provider.get("review_policy_inputs")
        self._previous_review_policy = provider.get("previous_review_policy")
        self.secret = provider.get("webhook_secret") or ""
        self.refresh = asyncio.Event()
        self.issue_labels = provider.get("routing_labels", ["symphony:ready"])
        self.ready_since = timestamp_us(provider.get("ready_since"))
        if "ready_since" in provider and (not isinstance(provider["ready_since"], str) or not self.ready_since):
            raise ValueError("ready_since requires a timestamp with timezone")
        self.delivery_publisher = str(self.delegation.get("publisher") or provider.get("delivery_publisher") or "")
        self.health = {}
        self.judge_mode = ""
        self.legacy_states = provider.get("active_states", [])
        self.legacy_terminal = set(provider.get("terminal_states", []))
        self.only = provider.get("include", {})
        self.enable_merge_cleanup = provider.get("merge_cleanup") is True
        self.merge_cleanup_since = 0
        if "merge_cleanup_since" in provider:
            value = provider["merge_cleanup_since"]
            if (not self.enable_merge_cleanup or self.event_driven or not isinstance(value, str)
                    or not 0 < timestamp_us(value) <= now_ms() * 1000):
                raise ValueError("merge_cleanup_since requires polling, merge cleanup, and a past timestamp with timezone")
            self.merge_cleanup_since = timestamp_us(value)

    @property
    def native_scope(self):
        return self.provider, self.host, self.scope

    @property
    def tool_name(self):
        return self.provider + "_api"

    @property
    def agent_tools(self):
        methods = ["GET", "POST", "PUT", "DELETE"]
        if self.provider == "github":
            methods.append("PATCH")
        query_key = "query" if self.provider == "gitlab" else "params"
        return [{"name": self.tool_name, "description": "Call the registered repository's native REST API.",
                 "inputSchema": {"type": "object", "additionalProperties": False, "required": ["method", "path"],
                                 "properties": {"method": {"enum": methods}, "path": {"type": "string"},
                                                query_key: {"type": ["object", "null"]}, "body": {}}}}]

    async def native_tool(self, args):
        schema = self.agent_tools[0]["inputSchema"]["properties"]
        method = args.get("method", "")
        method = method.strip().upper() if isinstance(method, str) else ""
        path = args.get("path")
        query = args.get("query" if self.provider == "gitlab" else "params")
        data = args.get("body")
        if (not set(args) <= set(schema) or method not in schema["method"]["enum"] or not isinstance(path, str)
                or not path.startswith("/") or re.search(r"[:?#\\\s\x00-\x1f\x7f]", path)
                or query is not None and not isinstance(query, dict)
                or data is not None and not isinstance(data, dict)):
            raise ValueError("Invalid native REST request")
        paths = ["/" + self.api.root]
        if self.provider == "gitlab":
            paths.append("/projects/" + self.scope)
        root = next((r for r in paths if path == r or path.startswith(r + "/")), "")
        suffix = path[len(root):]
        decoded = unquote(suffix)
        if (not root or re.search(r"[%:?#\\\s\x00-\x1f\x7f]", decoded)
                or "//" in decoded or method != "GET" and re.search(r"%2f", suffix, re.I)
                or any(part in {".", ".."} for part in decoded.split("/"))):
            raise ValueError("Native REST request must stay in the registered repository")
        if method == "POST" and decoded.rstrip("/") == "/issues":
            raise ValueError("Issue creation requires explicit authorization through the repository CLI")
        if method != "GET":
            self._guard_native_write(decoded, method, query or {}, data or {})
        if query:
            if any(not isinstance(k, str) or not isinstance(v, (str, int, float, bool, list))
                   for k, v in query.items()):
                raise ValueError("Invalid REST query")
            suffix += "?" + urlencode(query, doseq=True)
        try:
            return await self.api.request(suffix, method, data, include_status=True)
        except NativeRequestError as exc:
            if not exc.status or exc.identity_failure:
                raise
            return {"status": exc.status, "body": {"message": str(exc)}}

    def _guard_native_write(self, path, method, query, body):
        if re.match(r"^/(?:hooks|members|access_tokens|deploy_(?:keys|tokens)|keys|invitations|collaborators)(?:/|$)", path):
            raise ValueError("Repository access and delivery settings require operator authorization")
        if not self.policy.versioned or not path.startswith("/issues/"):
            return
        if method != "POST" or not re.fullmatch(r"/issues/[1-9][0-9]*/(?:notes|discussions|comments)", path):
            raise ValueError("Issue state and authority belong to the assignee")
        field = "body"
        if (set(query) - {field} or set(body) - {field} or field in query and field in body
                or not isinstance(text := body.get(field, query.get(field)), str)
                or PAUSE.fullmatch(text.strip()) or RESUME.fullmatch(text.strip())
                or re.search(r"(?m)^\s*/[A-Za-z]\w*(?:\s|$)", text)):
            raise ValueError("Worker comments cannot change Issue state or authority")
        if "<!-- symphony-" in text:
            block = parse_block(text, {"workflow"}, final=True)
            if (not block or block[1].get("action") != "manifest" or "authority" in block[1]
                    or text.count("<!-- symphony-") != 1):
                raise ValueError("Human control decisions cannot be authored by a worker")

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
            labels = self.issue_labels + (self.legacy_states if lab else []) + ["symphony:todo"]
            for label in set(labels):
                query = urlencode({"state": self.open_state, "labels": label})
                refs.extend(self.source("issue", row[self.number_field])
                            for row in await self.api.pages("/issues?" + query) if lab or "pull_request" not in row)
        watch_merges = self.enable_merge_cleanup and not self.event_driven
        review = self.policy.review_enabled and (self.reviewer or not lab)
        if not (watch_merges or review):
            return refs
        filters = {"state": self.open_state}
        if lab and not watch_merges:
            filters["reviewer_id"] = self.reviewer
        route = self.change_route.rstrip("/") + "?" + urlencode(filters)
        for row in await self.api.pages(route):
            if lab or watch_merges or any(
                    str(actor["id"]) == self.reviewer for actor in row["requested_reviewers"]):
                refs.append(self.source(self.change_kind, row[self.number_field]))
        return refs

    @abstractmethod
    async def object(self, ref: SourceRef) -> dict:
        """Return id, url, title, description, state, labels, assignees, closed_at and change inputs."""

    @abstractmethod
    async def change_evidence(self, ref: SourceRef, change: dict) -> dict:
        """Read the checks and technical approvals for this exact native head."""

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

    async def close_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Issue closure requires an Issue")
        await self.api.request(self.route(ref), self.issue_update_method, self.issue_states[0])

    async def reopen_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Reopen requires an Issue")
        await self.api.request(self.route(ref), self.issue_update_method, self.issue_states[1])

    def object_fields(self, item, url, description, labels):
        people = item.get("assignees") or []
        fields = dict(title=item["title"], description=description or "", state=item["state"], url=url,
                      labels=labels, closed_at=item.get("closed_at"), assignees=[str(a["id"]) for a in people])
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
                                      else (self.policy.review_enabled or self.enable_merge_cleanup))

    def stopped_review_result(self, attempt, fixed):
        if not (attempt and attempt.stopped and attempt.role == "review" and attempt.stop_evidence
                and attempt.review_inputs == fixed and attempt.submitted):
            return None
        result = review_result(attempt.submitted)
        if not (result and result.get("protocol") == 3 and result.get("status") == "passed"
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
        if attempt.legacy:
            # Imported Elixir evidence retains its rules digest and is also bound
            # to the Python Review policy that admitted it to the journal.
            if self._review_policy_inputs is not None:
                policies.add(digest([*self._review_policy_inputs, self.policy.backend]))
            if policy_sha == self.legacy_review_policy and any(
                    attempt.input_version == digest([fixed, policy]) for policy in policies):
                return result
        elif policy_sha in policies and attempt.input_version == digest([fixed, policy_sha]):
            return result
        return None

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
        return {"url": snapshot.url, "revision": fixed, "record": record, "files": result, "marker": snapshot.review_marker}

    @abstractmethod
    async def merged_refs(self, since: int) -> list[SourceRef]:
        """Find native changes updated within the polling watermark."""

    async def listen(self, cursor: dict, emit) -> None:
        observed = ObservationCursor(cursor, self.previous, prefix="poll:")
        cursor = observed.data
        scan_merges = self.enable_merge_cleanup and not self.event_driven
        if scan_merges and "merge_poll_start" not in cursor:
            start = self.merge_cleanup_since or now_ms() // 1000 * 1_000_000
            cursor.update(merge_poll_start=start, merge_poll_cursor=start)
            await emit([], cursor)
        while True:
            if not self.event_driven or self.refresh.is_set():
                self.refresh.clear()
                watermark = now_ms() * 1000
                since, recent = 0, set()
                if scan_merges:
                    since = max(cursor["merge_poll_start"], cursor["merge_poll_cursor"] - 2_000_000)
                    recent = set(await self.merged_refs(since))
                refs = ([self.source(kind, key) for kind, keys in self.only.items() for key in keys]
                        if self.only else list(await self.list_refs()))
                refs.extend(self.tracked_sources())
                refs.extend(sorted(recent, key=lambda ref: int(ref.key)))
                merge_reads_complete = True
                for ref in dict.fromkeys(refs):
                    if not self.wants(ref):
                        continue
                    try:
                        for tr, obs in await self.read_tasks(ref):
                            prior = None
                            if scan_merges and obs.native_state == "merged":
                                prev = self.previous(tr)
                                prior = prev.observation if prev else None
                                merged_at = obs.source_data.get("merged_at", 0)
                                scan_confirmed = ref in recent and since <= merged_at
                                if scan_confirmed or prior and prior.source_data.get("merge_cleanup_scan") is True:
                                    obs.source_data["merge_cleanup_scan"] = True
                            if event := observed.event(tr.key, tr, obs, prior):
                                await emit([event], cursor)
                    except NativeRequestError as exc:
                        if exc.identity_failure or exc.retry_at:
                            raise
                        if ref in recent:
                            merge_reads_complete = False
                        self.health[ref.key] = str(exc)
                if scan_merges and merge_reads_complete:
                    cursor["merge_poll_cursor"] = max(cursor["merge_poll_cursor"], watermark)
                    await emit([], cursor)
            try:
                await asyncio.wait_for(self.refresh.wait(), None if self.event_driven else self.interval)
            except TimeoutError:
                pass

    async def read(self, ref: SourceRef, *, question=None, signed_pins=None, intermediate_url=None, retained_agreement="") -> Observation:
        observation, _ = await self._read(ref, question, signed_pins, intermediate_url, retained_agreement)
        return observation

    async def _read(self, ref, question, signed_pins, intermediate_url, retained_agreement):
        self.check_scope(ref)
        if not self.included(ref):
            raise ValueError("Object outside configured observation scope")
        if ref.kind == "issue":
            obj, notes = await self.object(ref), await self.notes(ref)
        else:
            obj, notes = await asyncio.gather(self.object(ref), self.notes(ref))
        native = (obj, notes)
        common = dict(source=ref, title=obj["title"], description=obj["description"], url=obj["url"],
                      native_state=obj["state"], closed_at=obj.get("closed_at"), assignees=obj["assignees"])
        if ref.kind != "issue":
            fixed, work = self.review_inputs(obj), self.review_work(ref)
            marker = self.review_marker(work)
            marked = {}
            prior = obj.get("approved", False)
            for note in notes:
                body = (note.get("body") or "").rstrip()
                state, system = note.get("state"), note.get("system")
                if not system and note.get("url") and body.endswith("\n\n" + marker):
                    marked[note["url"]] = body
                if _STATUS_NOTE.search(body):
                    continue
                actor = (note.get("author") or {}).get("id")
                if (state == "APPROVED" or system and re.search(r"\bapproved\b", body, re.I)
                        or not system and actor and str(actor) != obj["author"]
                        and (body or state in {"CHANGES_REQUESTED", "COMMENTED"})):
                    prior = True
            return Observation(**common, assigned_review=self.reviewer in obj["reviewers"], prior_review=prior,
                               marked_comments=marked, review_marker=marker, review_inputs=fixed,
                               review_revision=digest([fixed, self.instructions]),
                               source_data={"reviewer_login": obj.get("reviewer_login", ""), "work": work,
                                            "merged_version": obj.get("merged_version", ""),
                                            "merged_at": timestamp_us(obj.get("merged_at")),
                                            "merge_cleanup_enabled": self.enable_merge_cleanup}), native
        labels = obj["labels"]
        history = await self.labels(ref) if self.policy.versioned else []
        owner = obj["assignees"][0] if len(obj["assignees"]) == 1 else ""
        contract = draft_contract(common["description"], labels, owner)
        ready_body_since = 0
        drafting = (self.policy.versioned and self.policy.issue_enabled and contract
                    and ("symphony:todo" in labels or all(name in labels for name in self.issue_labels)))
        if drafting or any(label.get("action") == "add" and (label.get("label") or {}).get("name") == "symphony:ready"
                           for label in history):
            ready_body_since = await self.issue_body_since(ref, obj, notes)
        legacy_notice = None
        matching_legacy_notice = (question and question.get("legacy_notice_digest")
                                  and not question.get("legacy_notice_retry") and not question.get("legacy_notice_replaced"))
        if matching_legacy_notice:
            cutoff = question.get("legacy_notice_before", 0)
            matches = []
            for note in notes:
                if note.get("system") or type(note.get("id")) is not int or not note.get("url"):
                    continue
                body, at = note.get("body"), timestamp_us(note.get("created_at"))
                if not isinstance(body, str) or not at:
                    continue
                if (digest(body) != question["legacy_notice_digest"]
                        and digest(body.replace("\r\n", "\n").rstrip()) != question.get("legacy_notice_normalized")):
                    continue
                # The original posting identity may differ from the current publisher.
                # Allow small timestamp skew only for a note from the known publisher.
                known = self.delivery_publisher and str((note.get("author") or {}).get("id")) == self.delivery_publisher
                if at <= cutoff or (known and at <= cutoff + 5_000_000):
                    matches.append(note)
            if len(matches) == 1 and (at := timestamp_us(matches[0].get("created_at"))):
                note = matches[0]
                legacy_notice = {"id": question["id"], "notice_ref": note["url"], "at": at, "native_id": note["id"]}
                question = {**question, **legacy_notice}
            else:
                question = {**question, "notice_ref": ""}
        owner_matches = self.policy.allows_assignee(obj["assignees"], obj.get("owner_login"))
        judge_mode = (self.judge_mode if owner_matches and self.policy.versioned and self.policy.issue_enabled
                      and common["native_state"] != "closed" and not common["closed_at"] else "")
        agreement, decisions, removal, signed, proposal, judge_comments = issue_decisions(
            common["description"], labels, history, notes, owner, self.delegation,
            self.host + "/" + self.slug, int(ref.key), question, signed_pins, obj.get("owner_login"), retained_agreement,
            self.delivery_publisher, ready_body_since=ready_body_since,
            implicit_ready_since=self.ready_since if self.policy.issue_enabled else None, judge_mode=judge_mode)
        facts = {"labels": sorted(labels), "signed": signed, "watches": [], "publisher": self.delivery_publisher,
                 "owner_login": obj.get("owner_login")}
        if matching_legacy_notice:
            facts["legacy_notice"] = legacy_notice
        if judge_comments:
            facts["judge_mode"] = judge_mode
            facts["judge_comments"] = [comment.model_dump(mode="json") for comment in judge_comments]
        if obj.get("priority") is not None:
            facts["priority"] = obj["priority"]
        if proposal and owner and owner_matches:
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
        change_urls = {item["url"] for item in latest.data["items"] if item["kind"] == "mr"} if latest else set()
        evidence = {}
        deps = []
        for url in sorted(change_urls | ({intermediate_url} if intermediate_url else set())):
            number = self.change_number(url)
            if not number:
                continue
            target = self.source(self.change_kind, number)
            facts["watches"].append([target.kind, target.key])
            try:
                change = await self.object(target)
                head = change.get("head") or ""
                if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", head):
                    continue
                versions[url] = head
                artifact_kinds[url] = "mr"
                if change["state"] == "merged":
                    delivered.append(url)
                if url in change_urls:
                    evidence[url] = await self.change_evidence(target, change)
            except NativeRequestError as error:
                if error.identity_failure or error.status != 404:
                    raise
        for dep in agreement.dependencies if agreement else []:
            target = self.source(self.change_kind if dep["kind"] == "mr" else "issue", dep["number"])
            if target == ref:
                continue
            facts["watches"].append([target.kind, target.key])
            state = (await self.object(target))["state"]
            if state == ("merged" if target.kind != "issue" else "closed"):
                deps.append(dep["id"])
        route = all(s in labels for s in self.issue_labels) if self.issue_labels else True
        if self.legacy_states and not self.policy.versioned:
            route = bool(set(self.legacy_states) & set(labels))
            if self.legacy_terminal & set(labels):
                common["native_state"] = "closed"
                route = False
        return Observation(**common, routed=route, board_member="symphony:todo" in labels, agreement=agreement,
                           decisions=decisions, routing_removal=removal,
                           dependencies_met=deps, versions=versions, artifact_kinds=artifact_kinds,
                           delivered=sorted(delivered), change_evidence=evidence, source_data=facts), native

    async def read_tasks(self, ref):
        old = TaskRef(source=ref)
        previous = self.previous(old) if ref.kind == "issue" else None
        options = dict(
            question=previous.question if previous else None,
            signed_pins=previous.observation.source_data.get("signed") if previous and previous.observation else None,
            intermediate_url=previous.intermediate["url"] if previous and previous.intermediate else None,
            retained_agreement=previous.agreement.ref if previous and previous.agreement else "",
        )
        read = self.read
        if getattr(read, "__func__", None) is RepositoryPlatform.read:
            obs, native = await self._read(ref, **options)
        else:
            obs, native = await read(ref, **options), None
        if ref.kind != "issue":
            if manager := getattr(self, "plans", None):
                owners = await manager.candidate_owners(self, ref, obs.review_inputs["head"])
                if owners:
                    obs.source_data["plan_owners"] = owners
            return [(TaskRef(source=ref, kind=TaskKind.REVIEW), obs)]
        from symphony.plan import PlanGap, block
        root = None
        kind = TaskKind.WORK
        try:
            contract = block(obs.description, "contract") or {}
            proposal = block(obs.description, "plan")
            if proposal is not None:
                kind, root = TaskKind.PLAN, proposal.get("parent")
            elif "parent" in contract or contract.get("schema_version") not in (None, 1):
                kind, root = TaskKind.MEMBER, contract.get("parent")
        except PlanGap:
            kind = TaskKind.PLAN if "<!-- symphony-plan" in obs.description else TaskKind.MEMBER
        if kind != TaskKind.WORK:
            obs.source_data.pop("judge_mode", None)
            obs.source_data.pop("judge_comments", None)
            if manager := getattr(self, "plans", None):
                obs = await manager.project(self, obs, kind, root, native)
            else:
                obs = obs.model_copy(update={"routed": False, "agreement": None,
                    "source_data": {**obs.source_data, "plan": {"gap": "Native plan root is not registered"}}})
        tasks = [(TaskRef(source=ref, kind=kind), obs)]
        if kind != TaskKind.WORK and previous:
            tasks.append((old, obs.model_copy(update={"agreement": None, "routed": False})))
        return tasks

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
                        and obs and not obs.closed_at and (obs.routed or obs.board_member)
                        and obs.source_data.get("candidate") and (not before or not (before.routed or before.board_member)
                        or before.source_data.get("candidate") != obs.source_data["candidate"]))

        def notice(t):
            return needs_notice(t) and (t.after.ref.kind != TaskKind.REVIEW
                                        or self.provider == "gitlab" and self.policy.publish_results)

        entries = [StateCallback("sync_status", need_sync, self._write),
                   StateCallback("publish_candidate", need_candidate, self._write),
                   StateCallback("request_input", notice, self._write, lambda t: t.after.question["id"]),
                   StateCallback("close", lambda t: allows_close(t.after) and not allows_close(t.before), self._write)]
        entries.append(StateCallback("publish_artifact", lambda t: t.event.kind.value == "publication",
                                     self._write, lambda t: t.after.publication["key"]))
        def changed(t, name):
            if not t.after.observation or t.after.ref.kind not in {TaskKind.MEMBER, TaskKind.PLAN}:
                return False
            current = t.after.observation.source_data.get("plan") or {}
            old = (t.before.observation.source_data.get("plan") or {}) if t.before.observation else {}
            if name == "publish_manifest":
                return bool(current.get("manifest") and not current.get("published") and not current.get("holds")
                            and current["manifest"] != old.get("manifest"))
            if name == "reopen_member":
                return bool(current.get("reopen") and t.after.stopped and t.after.used_ms < t.after.budget_ms
                            and t.after.phase == Phase.FINALIZING and not current.get("holds")
                            and (not old.get("reopen") or old.get("epoch") != current["epoch"]
                                 or not t.before.stopped or t.before.phase != Phase.FINALIZING))
            return bool(t.after.stopped and t.after.phase == Phase.FINALIZING and not t.after.observation.closed_at
                        and (current.get("closeable") or current.get("accepted"))
                        and (not t.before.stopped or t.before.phase != Phase.FINALIZING))
        for action in ("publish_manifest", "close_plan", "reopen_member"):
            entries.append(StateCallback(action, lambda t, n=action: changed(t, n), self._write))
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
            login = task.observation.source_data.get("reviewer_login", "")
            if not re.fullmatch(r"[A-Za-z0-9_][\w.-]*", login):
                raise ValueError("Missing verified reviewer name")
            gaps = q.get("missing") or []
            findings = q.get("confirmed") or []
            if not gaps or any(not isinstance(g, str) or re.search(r"https?://|file://|[/~]home/|/tmp/|[<>@]", g)
                               for g in (*gaps, *findings)):
                raise ValueError("Missing public evidence details")
            marker = digest([task.observation.source_data["work"], task.generation, sorted(g.lower() for g in gaps)])
            return (f"@{login} Symphony 自动审查需要补充证据（第 {task.generation} 轮）。\n\n"
                    + "\n".join("- " + line for line in (*findings, *gaps)) +
                    "\n\n请补齐上述证据后重新发起审查。\n\n" + f"<!-- symphony-review-wait:{marker} -->\n" + MARKER)
        message = q["message"]
        if q.get("legacy_notice_retry"):
            action = "请按任务约定确认是否继续。" if q.get("kind") == "review" else "请任务负责人直接回复此 Issue。"
            message = f"Symphony 已恢复此任务，仍需要你的答复。\n\n{message.replace('<', '&lt;')}\n\n{action}"
        return message + f"\n\n<!-- symphony-question:{call.id} -->\n" + MARKER

    async def readback(self, call: Invocation) -> Readback:
        task, name = call.transition.after, call.name
        ref = task.ref.source
        self.check_scope(ref)
        if name in _PLAN_EFFECTS:
            return await self.plans.effect(self, call, write=False)
        if name in _COMMENTS:
            expected = self._text(call).rstrip()
            for note in await self.notes(ref):
                if note.get("system") or (note.get("body") or "").rstrip() != expected:
                    continue
                if name == "publish_artifact":
                    if (task.ref.kind == TaskKind.WORK and self.delivery_publisher
                            and str((note.get("author") or {}).get("id")) != self.delivery_publisher):
                        continue
                    if task.ref.kind == TaskKind.MEMBER:
                        from symphony.plan_native import native_fact
                        if not native_fact(note, task.observation.source_data["plan"]["policy"]["engine_actor"]):
                            return Readback(status="unknown")
                data = {"native_id": note["id"], "posted_at": timestamp_us(note["created_at"])}
                if name == "request_input":
                    data["question"] = task.question["id"]
                return Readback(status="matched", receipt=Receipt(
                    native_ref=note["url"], version=digest(note["body"]), data=data))
            return Readback(status="absent")
        obj = await self.object(ref)
        if name == "close" and obj["state"] == "closed" and obj["closed_at"]:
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
        if call.name == "publish_artifact":
            fresh = dict(await self.read_tasks(ref))[task.ref]
            confirm_issue_publication(task, fresh, self.policy)
            if ref.kind != "issue":
                if (fresh.native_state not in {"open", "opened"} or not self.policy.publish_results
                        or not owns_review(fresh, task.attempt.input_version)):
                    raise ValueError("Review publication is no longer authorized")
                if fresh.marked_comments or not self._text(call).rstrip().endswith("\n\n" + fresh.review_marker):
                    raise ValueError("Review already delivered or final marker missing")
            if task.ref.kind == TaskKind.MEMBER:
                plan = fresh.source_data.get("plan", {})
                if plan.get("binding_sha") != task.attempt.input_version or plan.get("holds") or plan.get("gap"):
                    raise ValueError("Member publication lost its execution binding")
        elif task.ref.kind == TaskKind.REVIEW:
            from symphony.execution import workspace_failure
            fresh = dict(await self.read_tasks(ref))[task.ref]
            if (not task.stopped or workspace_failure(task.review_result or {}) or fresh.marked_comments
                    or not owns_review(fresh, task.attempt.input_version)):
                raise ValueError("Review evidence request no longer applies")
        await self.add_note(ref, self._text(call), call.name != "publish_artifact" and task.ref.kind == TaskKind.REVIEW)

    async def _write(self, call: Invocation) -> Receipt:
        target, name = call.transition.after, call.name
        ref = target.ref.source
        self.check_scope(ref)
        if name in _PLAN_EFFECTS:
            outcome = await self.plans.effect(self, call, write=True)
            if not outcome.receipt:
                raise RuntimeError("Native plan operation awaiting confirmation")
            return outcome.receipt
        if name in _COMMENTS:
            await self._write_comment(call)
        elif name == "sync_status":
            actual = set((await self.object(ref))["labels"]) & _ENGINE
            label = _STATES.get(target.phase)
            wanted = {label} if label else set()
            await self.set_labels(ref, wanted - actual, actual - wanted)
        elif name == "close":
            confirm_closure(target, dict(await self.read_tasks(ref))[target.ref], self.policy)
            await self.close_issue(ref)
        else:
            raise ValueError("Unknown repository callback")
        outcome = await self.readback(call)
        if outcome.status != "matched" or not outcome.receipt:
            raise RuntimeError("Native write pending readback")
        return outcome.receipt
