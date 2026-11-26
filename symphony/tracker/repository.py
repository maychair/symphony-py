"""Task-platform behavior shared by repository Issues and change requests."""
from __future__ import annotations

import asyncio
import json
import os
import re
from abc import abstractmethod
from urllib.parse import urlsplit

from symphony.domain import (
    Invocation, Observation, Phase, Policy, Readback, Receipt, SourceRef, TaskKind, TaskRef,
    canonical, digest,
)
from symphony.platform import StateCallback, TaskPlatform, allows_close, confirm_closure, needs_notice, observation_event
from symphony.tracker.decisions import MARKER, draft_contract, issue_decisions, timestamp_us, trailer

_ENGINE = {"symphony:running", "symphony:review", "symphony:blocked", "symphony:failed"}
_STATES = {Phase.RUNNING: "symphony:running", Phase.AWAITING_ACCEPTANCE: "symphony:review",
           Phase.WAITING_CONDITION: "symphony:blocked", Phase.WAITING_INPUT: "symphony:blocked",
           Phase.FAILED: "symphony:failed"}
_STATUS_NOTE = re.compile(r"\n<!-- symphony-review-wait:[a-f0-9]{64} -->\n<!-- symphony-engine-notice -->\Z")


class NativeRequestError(RuntimeError):
    def __init__(self, route: str, method: str, status: int | None, identity_failure: bool):
        super().__init__(f"{method} {route.split('?')[0]} failed ({status or 'transport/identity'})")
        self.status = status
        self.identity_failure = identity_failure


class NativeAPI:
    def __init__(self, cli: str, host: str, root: str, environment: dict[str, str], *, protected: bool):
        self.cli, self.host, self.root = cli, host, root
        common = {"PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "TMPDIR",
                  "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "SSH_AUTH_SOCK", "SSL_CERT_FILE", "SSL_CERT_DIR",
                  "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"}
        auth = {"GLAB_CONFIG_DIR"} if protected else {"GH_CONFIG_DIR", "GH_TOKEN", "GH_ENTERPRISE_TOKEN"}
        self.env = {key: value for key, value in {**os.environ, **environment}.items() if key in common | auth}
        self.identity_error = None
        self.protected = protected
        if protected:
            self.env["AGENT_GITLAB_REQUIRED"] = "1"

    async def request(self, suffix: str = "", method: str = "GET", data: dict | None = None):
        if suffix and not suffix.startswith(("/", "?")) or ".." in suffix or "#" in suffix:
            raise ValueError("Invalid repository API route")
        route = self.root + suffix
        if self.identity_error:
            raise self.identity_error
        args = [self.cli, "api", "--hostname", self.host, "--method", method, route]
        if data is not None:
            args.extend(("--header", "Content-Type: application/json", "--input", "-"))
        proc = await asyncio.create_subprocess_exec(*args, stdin=asyncio.subprocess.PIPE,
                                                   stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                                   env=self.env, limit=32 * 1024 * 1024)
        try:
            async with asyncio.timeout(45):
                stdout, stderr = await proc.communicate(canonical(data).encode() if data is not None else None)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if proc.returncode:
            err = stderr.decode(errors="replace")
            status = re.search(r"\b(4[0-9]{2}|5[0-9]{2})\b", err)
            error = NativeRequestError(route, method, int(status[1]) if status else None,
                                       "identity guard" in err.lower() or "identity verification" in err.lower())
            if error.identity_failure:
                self.identity_error = error
            raise error
        return json.loads(stdout) if stdout.strip() else {}

    async def pages(self, suffix: str) -> list[dict]:
        result = []
        sep = "&" if "?" in suffix else "?"
        page = 1
        while True:
            items = await self.request(f"{suffix}{sep}per_page=100&page={page}")
            if not isinstance(items, list):
                raise ValueError("Native list response must be an array")
            result.extend(items)
            if len(items) < 100:
                return result
            page += 1


class RepositoryPlatform(TaskPlatform):
    provider: str
    change_kind: str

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
        self.journal = None
        self.secret = provider.get("webhook_secret") or ""
        self.refresh = asyncio.Event()
        self.issue_labels = provider.get("routing_labels", ["symphony:ready"])
        self.delivery_publisher = str(self.delegation.get("publisher") or provider.get("delivery_publisher") or "")
        self.health = {}
        self.legacy_states = provider.get("active_states", [])
        self.legacy_terminal = set(provider.get("terminal_states", []))
        self.only = provider.get("include", {})
        self.enable_merge_cleanup = provider.get("merge_cleanup") is True

    @property
    def native_scope(self):
        return self.provider, self.host, self.scope

    def source(self, kind: str, number) -> SourceRef:
        if kind not in {"issue", self.change_kind} or not re.fullmatch(r"[1-9][0-9]*", str(number)):
            raise ValueError("Invalid native object")
        return SourceRef(platform_id=self.platform_id, scope=self.scope, kind=kind, key=str(number))

    def included(self, ref: SourceRef) -> bool:
        return not self.only or ref.key in {str(i) for i in self.only.get(ref.kind, [])}

    @abstractmethod
    async def list_refs(self) -> list[SourceRef]: ...

    @abstractmethod
    async def object(self, ref: SourceRef) -> dict:
        """Return id, url, title, description, state, labels, assignees, closed_at and change inputs."""

    @abstractmethod
    async def notes(self, ref: SourceRef) -> list[dict]: ...

    @abstractmethod
    async def labels(self, ref: SourceRef) -> list[dict]: ...

    @abstractmethod
    async def add_note(self, ref: SourceRef, body: str, discussion: bool) -> None: ...

    @abstractmethod
    async def set_labels(self, ref: SourceRef, add: set[str], remove: set[str]) -> None: ...

    @abstractmethod
    async def close_issue(self, ref: SourceRef) -> None: ...

    @abstractmethod
    def change_number(self, url: str) -> str: ...

    @abstractmethod
    def hint(self, payload: dict, event: str) -> list[SourceRef]: ...

    def wants(self, ref: SourceRef) -> bool:
        return self.included(ref) and (self.policy.issue_enabled if ref.kind == "issue"
                                      else (self.policy.review_enabled or self.enable_merge_cleanup))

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

    async def listen(self, cursor: dict, emit) -> None:
        versions = dict(cursor.get("versions", {}))
        serial = int(cursor.get("sequence", 0))
        while True:
            if not self.event_driven or self.refresh.is_set():
                self.refresh.clear()
                refs = ([self.source(kind, key) for kind, keys in self.only.items() for key in keys]
                        if self.only else list(await self.list_refs()))
                if self.journal:
                    refs.extend(t.ref.source for t in self.journal.list_tasks(self.platform_id))
                for ref in dict.fromkeys(refs):
                    if not self.wants(ref):
                        continue
                    try:
                        for tr, obs in await self.read_tasks(ref):
                            revision = digest(obs)
                            if versions.get(tr.key) == revision:
                                continue
                            serial += 1
                            prev = self.journal.get(tr) if self.journal else None
                            event = observation_event(tr, obs, prev.observation if prev else None, f"poll:{serial}")
                            versions[tr.key] = revision
                            await emit([event], {"versions": versions, "sequence": serial})
                    except NativeRequestError as exc:
                        if exc.identity_failure:
                            raise
                        self.health[ref.key] = str(exc)
            try:
                await asyncio.wait_for(self.refresh.wait(), None if self.event_driven else self.interval)
            except TimeoutError:
                pass

    async def read(self, ref: SourceRef) -> Observation:
        self.check_scope(ref)
        if not self.included(ref):
            raise ValueError("Object outside configured observation scope")
        obj, notes = await asyncio.gather(self.object(ref), self.notes(ref))
        common = dict(source=ref, title=obj["title"], description=obj["description"], url=obj["url"],
                      native_state=obj["state"], closed_at=obj.get("closed_at"), assignees=obj["assignees"])
        if ref.kind != "issue":
            fixed = {k: obj[k] for k in ("base", "head", "target")}
            work = dict(provider=self.provider, host=self.host, repository_id=self.scope, kind=ref.kind, number=int(ref.key))
            marker = f"<!-- symphony-review: {digest(work)} -->"
            marked = {n["url"]: n["body"].rstrip() for n in notes if not n.get("system") and n.get("url")
                      and (n.get("body") or "").rstrip().endswith("\n\n" + marker)}
            prior = obj.get("approved", False)
            for n in notes:
                body = (n.get("body") or "").rstrip()
                if _STATUS_NOTE.search(body):
                    continue
                if (n.get("system") and re.search(r"\bapproved\b", body, re.I)) or n.get("state") == "APPROVED":
                    prior = True
                actor = (n.get("author") or {}).get("id")
                if (not n.get("system") and actor and str(actor) != obj["author"]
                        and (body or n.get("state") in {"CHANGES_REQUESTED", "COMMENTED"})):
                    prior = True
            return Observation(**common, assigned_review=self.reviewer in obj["reviewers"], prior_review=prior,
                               marked_comments=marked, review_marker=marker, review_inputs=fixed,
                               review_revision=digest([fixed, self.instructions]),
                               source_data={"reviewer_login": obj.get("reviewer_login", ""), "work": work,
                                            "merged_version": obj.get("merged_version", "")})
        labels = obj["labels"]
        prev = self.journal.get(TaskRef(source=ref)) if self.journal else None
        old = prev.observation if prev else None
        history = await self.labels(ref) if self.policy.versioned else []
        owner = obj["assignees"][0] if len(obj["assignees"]) == 1 else ""
        pins = old.source_data.get("signed", {}) if old else {}
        agreement, decisions, removal, signed = issue_decisions(
            common["description"], labels, history, notes, owner, self.delegation,
            self.host + "/" + self.slug, int(ref.key), prev.question if prev else None, pins)
        facts = {"labels": sorted(labels), "signed": signed, "watches": [], "publisher": self.delivery_publisher,
                 "owner_login": obj.get("owner_login")}
        contract = draft_contract(common["description"], labels, owner)
        if contract and owner and (not self.policy.assignee or self.policy.assignee in (owner, obj.get("owner_login"))):
            candidate = {"action": "authorize", "data": contract}
            wanted = trailer("candidate", candidate)
            if not any((n.get("body") or "").rstrip().endswith(wanted) for n in notes):
                facts["candidate"] = candidate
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
        change_urls = set()
        for decision in decisions:
            if decision.action == "manifest" and agreement and decision.contract == agreement.ref:
                items = decision.data.get("items")
                if isinstance(items, list):
                    change_urls.update(item["url"] for item in items if isinstance(item, dict)
                                       and item.get("kind") == "mr" and isinstance(item.get("url"), str))
        if prev and prev.intermediate:
            change_urls.add(prev.intermediate["url"])
        deps = []
        for url in sorted(change_urls):
            number = self.change_number(url)
            if not number:
                continue
            target = self.source(self.change_kind, number)
            facts["watches"].append([target.kind, target.key])
            change = await self.object(target)
            versions[url] = change["head"]
            artifact_kinds[url] = "mr"
            if change["state"] == "merged":
                delivered.append(url)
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
                           decisions=decisions, routing_removal=removal, dependencies_met=deps, versions=versions, artifact_kinds=artifact_kinds,
                           delivered=sorted(delivered), source_data=facts)

    async def read_tasks(self, ref):
        obs = await self.read(ref)
        if ref.kind != "issue":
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
            if manager := getattr(self, "plans", None):
                obs = await manager.project(self, obs, kind, root)
            else:
                obs = obs.model_copy(update={"routed": False, "agreement": None,
                    "source_data": {**obs.source_data, "plan": {"gap": "Native plan root is not registered"}}})
        tasks = [(TaskRef(source=ref, kind=kind), obs)]
        old = TaskRef(source=ref)
        if kind != TaskKind.WORK and self.journal and self.journal.get(old):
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
                            and not current.get("holds") and (not old.get("reopen") or old.get("epoch") != current["epoch"]))
            return bool(t.after.stopped and t.after.phase == Phase.FINALIZING and not t.after.observation.closed_at
                        and (current.get("closeable") or current.get("accepted"))
                        and (not t.before.stopped or t.before.phase != Phase.FINALIZING))
        for action in ("publish_manifest", "close_plan", "reopen_member"):
            entries.append(StateCallback(action, lambda t, n=action: changed(t, n), self._write))
        return {phase: entries for phase in Phase}

    def _text(self, call: Invocation) -> str:
        task = call.transition.after
        if call.name == "publish_candidate":
            payload = task.observation.source_data["candidate"]
            contract = payload["data"]
            criteria = "\n".join("- " + c for c in contract["criteria"])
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
        return q["message"] + f"\n\n<!-- symphony-question:{call.id} -->\n" + MARKER

    async def readback(self, call: Invocation) -> Readback:
        task, name = call.transition.after, call.name
        ref = task.ref.source
        self.check_scope(ref)
        if name in {"publish_manifest", "close_plan", "reopen_member"}:
            return await self.plans.effect(self, call, write=False)
        if name in ("request_input", "publish_candidate", "publish_artifact"):
            expected = task.publication["body"] if name == "publish_artifact" else self._text(call)
            for note in await self.notes(ref):
                if not note.get("system") and (note.get("body") or "").rstrip() == expected.rstrip():
                    if task.ref.kind == TaskKind.MEMBER and name == "publish_artifact":
                        from symphony.plan_native import native_fact
                        if not native_fact(note, task.observation.source_data["plan"]["policy"]["engine_actor"]):
                            return Readback(status="unknown")
                    data = {"native_id": note["id"], "posted_at": timestamp_us(note["created_at"])}
                    if name == "request_input":
                        data["question"] = task.question["id"]
                    return Readback(status="matched", receipt=Receipt(native_ref=note["url"],
                                    version=digest(note["body"]), data=data))
            return Readback(status="absent")
        obj = await self.object(ref)
        if name == "close" and obj["state"] == "closed" and obj["closed_at"]:
            return Readback(status="matched", receipt=Receipt(native_ref=obj["url"], version=obj["closed_at"]))
        if name == "sync_status":
            wanted = _STATES.get(task.phase)
            if set(obj["labels"]) & _ENGINE == ({wanted} if wanted else set()):
                return Readback(status="matched", receipt=Receipt(native_ref=obj["url"], version=digest(obj["labels"])))
        return Readback(status="absent")

    async def _write(self, call: Invocation) -> Receipt:
        target = call.transition.after
        ref = target.ref.source
        self.check_scope(ref)
        if call.name in {"publish_manifest", "close_plan", "reopen_member"}:
            result = await self.plans.effect(self, call, write=True)
            if not result.receipt:
                raise RuntimeError("Native plan operation awaiting confirmation")
            return result.receipt
        if call.name == "publish_artifact":
            obs = await self.read(ref)
            body = target.publication["body"]
            if ref.kind != "issue":
                if not self.policy.publish_results or not obs.assigned_review or obs.review_revision != target.attempt.input_version:
                    raise ValueError("Review publication is no longer authorized")
                if obs.marked_comments or not body.rstrip().endswith("\n\n" + obs.review_marker):
                    raise ValueError("Review already delivered or final marker missing")
            if target.ref.kind == TaskKind.MEMBER:
                projected = (await self.read_tasks(ref))[0][1].source_data.get("plan", {})
                if projected.get("binding_sha") != target.attempt.input_version or projected.get("holds") or projected.get("gap"):
                    raise ValueError("Member publication lost its execution binding")
            await self.add_note(ref, body, False)
        elif call.name in {"request_input", "publish_candidate"}:
            if target.ref.kind == TaskKind.REVIEW:
                from symphony.execution import workspace_failure
                snapshot = await self.read(ref)
                if (not target.stopped or workspace_failure(target.review_result or {}) or not snapshot.assigned_review
                        or snapshot.marked_comments or snapshot.review_revision != target.attempt.input_version):
                    raise ValueError("Review evidence request no longer applies")
            await self.add_note(ref, self._text(call), target.ref.kind == TaskKind.REVIEW)
        elif call.name == "sync_status":
            obj = await self.object(ref)
            actual = set(obj["labels"]) & _ENGINE
            label = _STATES.get(target.phase)
            wanted = {label} if label else set()
            await self.set_labels(ref, wanted - actual, actual - wanted)
        elif call.name == "close":
            fresh = await self.read(ref)
            confirm_closure(target, fresh, self.policy)
            await self.close_issue(ref)
        else:
            raise ValueError("Unknown repository callback")
        outcome = await self.readback(call)
        if outcome.status != "matched" or not outcome.receipt:
            raise RuntimeError("Native write pending readback")
        return outcome.receipt
