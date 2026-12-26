"""Durable workspace ownership, role-specific worker sessions and verified resource return."""
from __future__ import annotations

import asyncio
import fcntl
import json
import os
import re
import signal
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from uuid import uuid4

import jinja2

from symphony.process import child_deadline, signal_group, wait_group
from symphony.execution_adapter import ExecutionBinding, SessionRequest, ProtocolError
from symphony.handoff import card
from symphony.domain import (
    FINAL_REVIEW_STATUSES, EventKind, Invocation, Phase, Readback, Receipt, Task, TaskEvent, TaskKind,
    canonical, digest, required_changes, validate_review_evidence,
)
from symphony.logging_ import get_logger
from symphony.platform import invocation, now_ms, observation_event, owns_review
from symphony.tracker.decisions import trailer
from symphony.tracker.files import write_atomic
from symphony.tracker.repository import RepositoryPlatform

log = get_logger(__name__)
_GAP = re.compile(r"no available slot for project |no (?:clean )?available [\w.-]+ (?:worktree|pool) slot\b|"
                  r"no (?:available|free|clean) worktree slots?\b|缺少可(?:领取|用)的干净(?:审查)?槽位|"
                  r"worktree\s+名额已用满|slot-\d+ 有受保护的未提交改动，无法检出固定版本", re.I)

class AgreementChanged(ValueError):
    pass


class CheckoutUnavailable(Exception):
    pass


def capacity_reason(result):
    if isinstance(result, dict) and set(result) == {"wait_for_capacity"}:
        reason = result["wait_for_capacity"]
        if isinstance(reason, str) and reason.strip() and len(reason) <= 512:
            return reason
    return ""


class ValidatorStopUnconfirmed(ProtocolError):
    pass


async def validator_output(command, cwd, env, timeout):
    starting = asyncio.create_task(asyncio.create_subprocess_exec(
        *command, cwd=cwd, env=env, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE, start_new_session=True))
    try:
        proc = await asyncio.shield(starting)
        async with asyncio.timeout(timeout):
            stdout, _ = await proc.communicate()
    finally:
        proc = await starting
        try:
            signal_group(proc, signal.SIGKILL)
            async with asyncio.timeout(5):
                await proc.wait()
                await wait_group(proc, interval=0.05)
        except (OSError, TimeoutError) as exc:
            raise ValidatorStopUnconfirmed("Review validator process group did not confirm shutdown") from exc
    if proc.returncode:
        raise ValueError(f"Review result validator exited {proc.returncode}")
    return stdout


def workspace_failure(result):
    if result.get("failure_kind") == "worktree_acquire":
        return str(result.get("reason") or "No clean workspace available")
    if result.get("status") == "needs_input":
        lines = [result.get("reason")]
        for axis in (result.get("axes") or {}).values():
            if isinstance(axis, dict) and isinstance(axis.get("gaps"), list):
                lines.extend(axis["gaps"])
        return next((s for s in lines if isinstance(s, str) and _GAP.search(s)), None)
    return None


def read_record(path):
    return json.loads(path.read_text()) if path.exists() else {}


@contextmanager
def file_lock(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield


def prompt_issue(task):
    obs = task.observation
    return {"identifier": f"{task.ref.source.platform_id}#{obs.source.key}", "id": task.ref.key,
                 "iid": obs.source.key, "title": obs.title, "description": obs.description, "url": obs.url,
                 "state": obs.native_state, "labels": obs.source_data.get("labels", []), "assignees": obs.assignees,
                 "priority": obs.source_data.get("priority")}


def work_template(prompt, repository):
    try:
        return jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).from_string(prompt)
    except jinja2.TemplateError as error:
        raise ValueError(f"Invalid workflow prompt for {repository}: {error}") from error


def render_work_prompt(prompt, task):
    template = work_template(prompt, task.ref.source.platform_id)
    try:
        return template.render(issue=prompt_issue(task), task=task.model_dump(mode="json"), attempt=task.generation,
                               repository_id=task.ref.source.platform_id)
    except jinja2.TemplateError as error:
        raise ValueError(f"Invalid workflow prompt for {task.ref.source.platform_id}: {error}") from error


class WorkspacePool:
    def __init__(self, root, limit):
        self.root = Path(root).expanduser().resolve()
        self.limit = limit
        self.ledger = self.root / ".symphony-ownership"

    def lease_path(self, task):
        return self.ledger / (task.ref.key + ".json")

    def acquire(self, task, previous, *, external=False):
        with file_lock(self.ledger / "lock"):
            path = self.lease_path(task)
            row = read_record(path)
            if row and row.get("task") != task.ref.key:
                raise ValueError("Workspace owner record mismatch")
            if row and not row.get("returned") and row["owner"] != task.attempt.owner:
                if not previous or not previous.get("stop") or previous["owner"] != row["owner"]:
                    raise ValueError("Workspace is reserved by an unconfirmed execution")
            if self.limit is not None and (not row or row.get("returned")):
                occupied = sum(not read_record(p).get("returned") for p in self.ledger.glob("*.json"))
                if occupied >= self.limit:
                    raise ValueError("No free clean workspace slot")
            if external:
                if not row or row.get("returned"):
                    row = {"task": task.ref.key, "acquisition": task.attempt.id, "checkout": {}}
                if "acquisition" not in row:
                    raise ValueError("Existing local workspace cannot become a managed checkout")
                write_atomic(path, {**row, "owner": task.attempt.owner, "generation": task.generation, "returned": False})
                return self.root
            if row.get("acquisition") and not row.get("returned"):
                raise ValueError("Existing managed checkout must be returned before changing workspace mode")
            name = task.ref.kind.value + "-" + task.ref.key
            if task.ref.kind == TaskKind.REVIEW:
                name += f"-{task.generation}"
            directory = self.root / name
            if directory.is_symlink() or directory.exists() and (not directory.is_dir() or not row and any(directory.iterdir())):
                raise ValueError("Cannot acquire a clean task directory")
            prepared = directory.is_dir() and row.get("path") == str(directory) and (
                row.get("prepared", bool(previous and previous.get("thread"))))
            directory.mkdir(parents=True, exist_ok=True)
            write_atomic(path, {"task": task.ref.key, "owner": task.attempt.owner, "path": str(directory),
                                "generation": task.generation, "returned": False, "prepared": prepared})
            return directory

    def set_prepared(self, task, prepared, *, checkout=None):
        with file_lock(self.ledger / "lock"):
            path = self.lease_path(task)
            lease = read_record(path)
            if lease.get("owner") != task.attempt.owner or lease.get("returned"):
                raise ValueError("Workspace owner changed during preparation")
            if checkout is not None:
                lease.update(path=checkout["path"], checkout=checkout)
            write_atomic(path, {**lease, "prepared": prepared})

    def release(self, task, closure):
        with file_lock(self.ledger / "lock"):
            path = self.lease_path(task)
            row = read_record(path)
            if not row and (not task.attempt or not task.attempt.workspace):
                return
            if not row or not task.attempt or row["owner"] != task.attempt.owner or row["task"] != task.ref.key:
                raise ValueError("Cannot return another task's workspace")
            write_atomic(path, {**row, "returned": True, "closure": closure})


class WorkerExecution:
    def __init__(self, runtime, platform, raw, prompt, directory, environment, binding: ExecutionBinding, instructions=""):
        self.runtime, self.platform, self.raw = runtime, platform, raw
        self.prompt, self.directory = prompt, Path(directory)
        self.binding = binding
        self.instructions = instructions
        workspace = raw.get("workspace") or {}
        self.pool = WorkspacePool(workspace.get("root", self.directory / "workspaces"), workspace.get("max_workspaces"))
        self.checkout_command = workspace.get("issue_checkout_command")
        self.capacity_command = workspace.get("issue_capacity_command")
        self.cleanup_command = workspace.get("issue_cleanup_command")
        if self.checkout_command and (not self.cleanup_command or (raw.get("hooks") or {}).get("after_create")):
            raise ValueError("issue_checkout_command requires issue_cleanup_command and replaces after_create")
        self._running: dict[str, tuple[asyncio.Event, asyncio.Task]] = {}
        self.cleanup_lock = asyncio.Lock()
        self.environment = dict(environment)
        self.tick_timeout = (raw.get("hooks") or {}).get("timeout_ms", 60000) / 1000

    async def _workspace_hook(self, task, lease, command, name, operation):
        obs = task.observation
        hint = {"provider": getattr(self.platform, "provider", "local"),
                "project": getattr(self.platform, "slug", self.platform.scope),
                "iid": task.ref.source.key, "url": obs.url, "closed_at": obs.closed_at}
        if lease.get("acquisition"):
            outputs = task.agreement.deliverables if task.agreement else []
            projects = [item.get("project", hint["project"]) for item in outputs if item["kind"] == "mr"]
            hint.update(acquisition=lease["acquisition"], checkout=lease["checkout"], projects=projects)
        env = {**self._env(), **self.environment, "SYMPHONY_OPERATION_ID": operation,
               "WORKSPACE_TASK_OWNER": task.attempt.owner if task.attempt else ""}
        proc = await asyncio.create_subprocess_exec("bash", "-c", command, name, canonical(hint),
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=env, start_new_session=True)
        try:
            async with asyncio.timeout(self.tick_timeout):
                stdout, stderr = await proc.communicate()
        finally:
            if proc.returncode is None:
                signal_group(proc, signal.SIGKILL)
                await proc.wait()
        if proc.returncode:
            raise RuntimeError(f"{name} exited {proc.returncode}: {os.fsdecode(stderr[-512:]).strip()}")
        return stdout

    async def checkout_capacity(self, task, operation):
        lease = read_record(self.pool.lease_path(task))
        if not isinstance(lease, dict) or lease and lease.get("task") != task.ref.key:
            raise ValueError("Workspace owner record mismatch")
        if not lease or lease.get("returned"):
            lease = {"acquisition": operation, "checkout": {}}
        elif (not lease.get("acquisition") or not isinstance(lease.get("checkout"), dict)
              or not task.attempt or not lease.get("owner")):
            raise ValueError("Cannot probe an unrelated or unmanaged checkout")
        elif lease["owner"] != task.attempt.owner and not self._previous(task).get("stop"):
            raise ValueError("Checkout is reserved by an unconfirmed execution")
        raw = await self._workspace_hook(task, lease, self.capacity_command, "issue_capacity_command", operation)
        result = json.loads(raw)
        if isinstance(result, dict) and set(result) == {"available"} and result["available"] is True:
            return ""
        reason = capacity_reason(result)
        if not reason:
            raise ValueError("Expected available=true or a checkout capacity reason")
        return reason

    async def _checkout(self, task):
        lease = read_record(self.pool.lease_path(task))
        result = await self._workspace_hook(task, lease, self.checkout_command, "issue_checkout_command", task.attempt.id)
        checkout = json.loads(result)
        if self.capacity_command and (reason := capacity_reason(checkout)):
            raise CheckoutUnavailable(reason)
        if not isinstance(checkout, dict) or not isinstance(checkout.get("path"), str):
            raise ValueError("Checkout hook must return a JSON object with a path")
        cwd = Path(checkout["path"])
        previous = lease["checkout"]
        if previous and previous["path"] != str(cwd):
            raise ValueError("Checkout path changed during resume")
        if not cwd.is_absolute() or cwd.resolve() != cwd or not await self._valid_checkout(cwd):
            raise ValueError("Checkout hook must return a physical Git root")
        self.pool.set_prepared(task, True, checkout=checkout)
        return cwd, checkout

    async def _prepare_checkout(self, cwd):
        script = (self.raw.get("hooks") or {}).get("after_create")
        if not script:
            return
        log.info("hook.started", hook="after_create", cwd=str(cwd))
        proc = await asyncio.create_subprocess_exec(
            "bash", "-lc", script, cwd=cwd, env=self._env(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        async with child_deadline(proc, self.tick_timeout):
            stdout, stderr = await proc.communicate()
        if stdout or stderr:
            log.debug("hook.output", hook="after_create", stdout=stdout[:4096].decode(errors="replace"),
                      stderr=stderr[:4096].decode(errors="replace"))
        if proc.returncode:
            raise ProtocolError(f"after_create workspace hook exited {proc.returncode}")

    def _record(self, task):
        return self.directory / task.ref.key / (task.attempt.id + ".json")

    def _previous(self, task):
        records = (read_record(path) for path in self._record(task).parent.glob("*.json"))
        lease = read_record(self.pool.lease_path(task))
        if lease and not lease.get("returned") and lease["owner"] != task.attempt.owner:
            records = (r for r in records if r.get("owner") == lease["owner"])
        return max((r for r in records if r.get("generation", 0) < task.generation),
                   key=lambda r: r.get("generation", 0), default={})

    def _save(self, task, **fields):
        path = self._record(task)
        record = read_record(path)
        if record and record.get("owner") != task.attempt.owner:
            raise ValueError("Execution journal owner mismatch")
        record.update(fields, owner=task.attempt.owner, repository=task.ref.source.platform_id,
                      key=task.ref.source.key, role=task.attempt.role, generation=task.generation,
                      host=task.attempt.host, backend=task.attempt.backend,
                      agreement_version=task.attempt.agreement_version)
        write_atomic(path, record)

    def event(self, task, kind, data=None, evidence="", ident=""):
        self.runtime.internal(TaskEvent(task=task.ref, kind=kind, at=now_ms(), id=ident or uuid4().hex,
                              evidence=evidence, owner=task.attempt.owner, attempt_id=task.attempt.id, data=data or {}))
        self.runtime.reduce()

    def actions(self, change):
        task, before = change.after, change.before
        actions = {}
        if change.event.kind == EventKind.CLAIM and task.attempt and task.phase == Phase.RUNNING:
            actions["start"] = task.attempt.id
        closed = (task.ref.kind == TaskKind.WORK and task.observation and task.observation.native_state == "closed"
                  and before.observation and before.observation.native_state != "closed")
        if not task.stopped and (closed or before.phase == Phase.RUNNING and task.phase != Phase.RUNNING
                                 or task.restrictions != before.restrictions and task.started):
            actions["stop"] = task.attempt.id
        if task.cleanup_due and task.cleanup_due != before.cleanup_due:
            actions["release_workspace"] = task.cleanup_due
        if task.ref.kind == TaskKind.REVIEW and not before.stopped and task.stopped and task.attempt.workspace:
            actions["return_execution_workspace"] = task.attempt.owner
        return [invocation(change, "@execution", name, target) for name, target in actions.items()]

    def _receipt_path(self, call):
        return self.directory / "receipts" / (call.id + ".json")

    async def readback(self, call):
        saved = read_record(self._receipt_path(call))
        if saved:
            return Readback(status="matched", receipt=Receipt.model_validate(saved))
        task = call.transition.after
        if call.name == "start" and read_record(path := self._record(task)):
            return Readback(status="matched", receipt=Receipt(native_ref=path.as_uri(), version=task.attempt.id))
        return Readback(status="absent")

    async def run(self, call):
        task = call.transition.after
        current = self.runtime.journal.get(task.ref)
        receipt = None
        if call.name == "start":
            if self.runtime.draining or current.stopped or current.attempt.owner != task.attempt.owner or current.phase != Phase.RUNNING:
                if not current.stopped and current.attempt.owner == task.attempt.owner:
                    self.event(task, EventKind.STOPPED, {"scheduled_stop": True}, evidence="unallocated:" + call.id)
                return Receipt(native_ref="unallocated:" + call.id, version=str(current.version))
            if task.attempt.backend != self.binding.identity:
                self.event(task, EventKind.UNCERTAIN, {"reason": "Execution adapter changed before dispatch"})
                return Receipt(native_ref="adapter-changed:" + call.id, version=str(current.version))
            self._save(task, stage="scheduled", op=call.id)
            self._spawn(task)
        elif call.name == "stop":
            if (running := self._running.get(task.attempt.id)) and not running[1].done():
                stop, _ = running
                stop.set()
            elif not current.stopped and current.attempt.owner == task.attempt.owner:
                await self.recover(current)
        elif call.name == "release_workspace":
            receipt = await self._cleanup(call)
        elif call.name == "return_execution_workspace":
            if not task.stopped or not task.attempt.stop_evidence:
                raise ValueError("Workspace return lacks a native stop")
            lease = read_record(self.pool.lease_path(task))
            if lease.get("owner") == task.attempt.owner:
                self.pool.release(task, task.attempt.stop_evidence)
            elif not current.attempt or current.attempt.generation <= task.attempt.generation:
                raise ValueError("Workspace ownership changed before return")
        else:
            raise ValueError("Unknown execution operation")
        receipt = receipt or Receipt(native_ref=self._record(task).as_uri(), version=task.attempt.id)
        write_atomic(self._receipt_path(call), receipt.model_dump())
        return receipt

    def _spawn(self, task):
        ident = task.attempt.id
        if ident not in self._running:
            stop = asyncio.Event()
            job = asyncio.create_task(self._work(task, stop))
            self._running[ident] = (stop, job)
            job.add_done_callback(lambda _: self._running.pop(ident, None))

    def _env(self):
        allowed = {"PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "USER", "LOGNAME", "SHELL",
                   "SSH_AUTH_SOCK", "XDG_CONFIG_HOME", "XDG_CACHE_HOME"}
        env = {k: v for k, v in os.environ.items() if k in allowed}
        env["AGENT_GITLAB_REQUIRED"] = "1"
        return env

    def _transport(self, task, cwd, previous):
        worker = self.raw.get("worker") or {}
        if self.checkout_command and task.ref.kind == TaskKind.WORK:
            worker = {**worker, "checkout": read_record(self.pool.lease_path(task)).get("checkout")}
        return self.binding.session(SessionRequest(task, cwd, self._env(), previous,
                                                   self._record(task).parent, self.pool.root,
                                                   worker, instructions=self.instructions,
                                                   host_tool=lambda name, args: self._tool(task, name, args)))

    async def _valid_checkout(self, cwd):
        proc = await asyncio.create_subprocess_exec(
            "git", "rev-parse", "--show-toplevel", cwd=cwd, env=self._env(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        async with child_deadline(proc, self.tick_timeout):
            stdout, _ = await proc.communicate()
        return proc.returncode == 0 and Path(os.fsdecode(stdout).rstrip("\n")).resolve() == cwd

    def _prompt(self, task):
        obs = task.observation
        issue = prompt_issue(task)
        if task.ref.kind == TaskKind.REVIEW:
            return (self.instructions + "\n\nReview only this native change request. Fixed input:\n" +
                    canonical(dict(issue=issue, revision=obs.review_inputs, marker=obs.review_marker,
                                   publish_results=self.platform.policy.publish_results,
                                   result_command=self.raw["tracker"]["provider"]["review_lane"].get("result_command"))) +
                    "\nRead review_context for the pinned files and diff. Submit one review with review_finish. "
                    "With a validator supply only axes. Otherwise supply status (passed, changes_requested, "
                    "needs_input or failed), plain body, findings and any evidence gaps in axes. "
                    "For needs_input use plain evidence gaps and findings without links, local paths, "
                    "angle brackets or mentions. Correct rejected evidence before resubmitting. "
                    "Required findings need location, evidence and impact. The host binds the revision, "
                    "publishes the result and submits it. Do not modify the change or post directly.")
        rendered = render_work_prompt(self.prompt, task)
        return (rendered + "\n\nTask and current agreement:\n" + canonical(issue) + "\n" + canonical(task.agreement) +
                "\nExecution generation and latest authorized answer:\n" +
                canonical({"generation": task.generation, "reply": task.last_reply,
                           "restrictions": {k: v.model_dump() for k, v in task.restrictions.items()},
                           "progress": obs.source_data.get("progress"), "review_requests": task.rework_requests}) +
                "\nUse task_handoff(kind=progress) for material milestones without stopping. "
                "Use decision for a blocking owner choice or blocked for a missing external prerequisite "
                "after finishing independent work. Decisions require decision_point, why_escalated, 2-3 options "
                "(label, impact, recommended; recommend exactly one), and acceptance_impact "
                "(changes_acceptance, detail). Never recommend weakening acceptance. Blockers require "
                "missing_condition, verified_so_far and resume_trigger. Use publish_evidence for a report "
                "and workflow_submit with items and a self-contained summary for the complete delivery. "
                "For each review request fix it or explain contrary evidence on the PR or MR. Include the exact reply "
                "URL on its own line in the new summary. Human control decisions belong to the assignee.")

    async def _finish_review(self, task, args):
        context = await self.platform.review_context(task)
        if context.get("delivered"):
            raise ValueError("The pinned Review already has a published result")
        validator = self.raw["tracker"]["provider"]["review_lane"].get("result_command")
        if validator:
            if set(args) != {"axes"} or not isinstance(args["axes"], dict):
                raise ValueError("Review must supply axes to the configured validator")
            lease = read_record(self.pool.lease_path(task))
            if lease.get("owner") != task.attempt.owner or lease.get("returned"):
                raise ValueError("Review validator requires the owned workspace")
            cwd = Path(lease["path"])
            path = cwd / "review-assessment.json"
            write_atomic(path, {"record": context["record"], "axes": args["axes"]})
            stdout = await validator_output([*validator, "--input", str(path)], cwd, self._env(), self.tick_timeout)
            args = json.loads(stdout)
            if not isinstance(args, dict) or any(args.get(key) != context["record"][key]
                                                  for key in ("base", "head", "policy_sha")):
                raise ValueError("Validated Review result does not match the pinned record")
        else:
            fixed = context["record"]
            args = {**args, "protocol": 3, "base": fixed["base"], "head": fixed["head"], "policy_sha": fixed["policy_sha"]}
        status = args.get("status")
        if self.platform.policy.managed_delivery and status in FINAL_REVIEW_STATUSES:
            if status == "completed" or args.get("protocol") != 3:
                raise ValueError("Managed Review requires a versioned verdict")
            if status == "changes_requested" and not required_changes(args):
                raise ValueError("Required changes need a location, evidence and impact")
        if status in {"passed", "completed"} and (not context["files"] or any(
                not file["patch_available"] for file in context["files"])):
            raise ValueError("Cannot pass a Review with unavailable patches")
        if status in FINAL_REVIEW_STATUSES and self.platform.policy.publish_results:
            body = args.get("body")
            if not isinstance(body, str) or not body.strip() or re.search(r"^\s*/[A-Za-z]", body, re.MULTILINE):
                raise ValueError("Invalid Review comment body")
            body = body.rstrip() + "\n\n" + context["marker"]
            receipt = await self._tool(task, "publish_evidence", {"body": body})
            args = {**args, "body": body, "url": receipt["url"]}
        return await self._tool(task, "workflow_submit", args)

    async def _artifact(self, task, kind, body, **extra):
        if not isinstance(body, str) or not body.strip():
            raise ValueError("Publication requires a body")
        key = digest([task.attempt.id, kind, body])
        event_id = "publish:" + key
        self.event(task, EventKind.PUBLICATION, {"key": key, "kind": kind, "body": body, **extra}, ident=event_id)
        async with asyncio.timeout(60):
            while True:
                if task.ref.kind == TaskKind.WORK:
                    self._check_agreement(task, self.runtime.journal.get(task.ref))
                if row := self.runtime.journal.callback_for_target(task.ref, key):
                    if row["status"] == "done":
                        receipt = Receipt.model_validate_json(row["receipt"])
                        return {"url": receipt.native_ref, "version": receipt.version}
                    if row["status"] in {"uncertain", "obsolete"}:
                        raise ValueError("Publication awaiting native verification: " + row["id"])
                await asyncio.sleep(0.1)

    def _check_agreement(self, task, current):
        if (current.attempt is None or current.attempt.id != task.attempt.id
                or not task.attempt.owns_agreement(current.agreement, current.observation.agreement)):
            raise AgreementChanged("The execution's authorized agreement changed")

    async def _issue_manifest(self, task, agreement, items, summary=""):
        error = "Manifest does not cover the authorized deliverables and criteria"
        if not isinstance(items, list):
            raise ValueError(error)
        reports = {}
        normalized = []
        for item in items:
            if isinstance(item, dict) and item.get("kind") == "report" and "body" in item:
                ident, body = item.get("id"), item["body"]
                if (set(item) != {"id", "kind", "body", "criteria"} or not isinstance(ident, str)
                        or not isinstance(body, str) or not body.strip()
                        or re.search(r"^\s*/[A-Za-z]|<!--\s*symphony-", body, re.MULTILINE | re.IGNORECASE)):
                    raise ValueError("Report requires its declared ID, criteria and a plain report body")
                reports[ident] = body.rstrip()
                item = {key: value for key, value in item.items() if key != "body"}
                item.update(url="pending:" + ident, version=digest(reports[ident]))
            normalized.append(item)
        manifest = {"contract": agreement.ref, "items": normalized}
        if not agreement.manifest_items(manifest):
            raise ValueError(error)
        if isinstance(self.platform, RepositoryPlatform):
            projects = {d["id"]: d.get("project", self.platform.slug) for d in agreement.deliverables}
            for item in normalized:
                if item["kind"] != "mr":
                    continue
                url = item["url"]
                resolved = self.platform.resolve_change(url, projects[item["id"]])
                if not resolved:
                    raise ValueError("PR/MR is outside the authorized delivery project")
                repo, target = resolved
                native = await repo.object(target)
                if (not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", item["version"])
                        or native["head"] != item["version"] or native["state"] not in {repo.open_state, "merged"}):
                    raise ValueError("Expected an open or merged PR/MR at the submitted revision")
                if url in task.rework_requests:
                    proof = await repo.change_evidence(target, native)
                    if not any(reply in summary.split() for reply in proof.get("responses", [])) and not proof.get("review"):
                        raise ValueError("Include the exact author's PR/MR response URL on its own line in the summary")
        for index, item in enumerate(normalized):
            if item["id"] in reports:
                receipt = await self._artifact(task, "report", reports[item["id"]])
                if not receipt["url"] or receipt["version"] != item["version"]:
                    raise ValueError("Published report does not match its submitted body")
                normalized[index] = {**item, "url": receipt["url"]}
        return manifest

    async def _observe(self, task, baseline, serial, *, submitting=False):
        fresh = dict(await self.platform.read_tasks(task.ref.source))[task.ref]
        if not submitting:
            self.runtime.notify(task.ref.source.platform_id, [task.ref.source])
        current = self.runtime.journal.get(task.ref)
        if current.observation != fresh:
            if current.observation == baseline:
                self.runtime.internal(observation_event(task.ref, fresh, baseline, serial))
                self.runtime.reduce()
                current = self.runtime.journal.get(task.ref)
            elif submitting:
                if task.ref.kind != TaskKind.WORK:
                    raise ValueError("Task observation changed during submission")
                if fresh.agreement != current.agreement:
                    raise AgreementChanged("The execution's authorized agreement changed")
        return current, fresh

    async def _tool(self, task, name, args):
        current = self.runtime.journal.get(task.ref)
        observed = None
        if name in {"adapter_wait", "adapter_admit", "task_handoff", "publish_evidence", "workflow_submit", "review_finish",
                    "task_candidate", "task_verification"}:
            current, observed = await self._observe(task, current.observation, "submit:" + uuid4().hex, submitting=True)
            if observed.closed_at or observed.native_state in {"closed", "merged"}:
                raise ValueError("The execution no longer owns a running task")
            if task.ref.kind == TaskKind.WORK and self.platform.policy.versioned:
                self._check_agreement(task, current)
        if (current.stopped or current.attempt.owner != task.attempt.owner or current.attempt.id != task.attempt.id
                or current.phase != Phase.RUNNING
                or current.observation.closed_at or current.observation.native_state in {"closed", "merged"}):
            raise ValueError("The execution no longer owns a running task")
        review = task.ref.kind == TaskKind.REVIEW
        if name in {"adapter_wait", "adapter_admit"} and not review and current.agreement:
            if name == "adapter_admit":
                return {"contract": current.agreement.ref}
            ticket = args.get("ticket")
            if not isinstance(ticket, str) or not ticket or len(ticket) > 256:
                raise ValueError("Missing or invalid wait ticket")
            ident = digest([current.attempt.id, ticket])
            self.event(task, EventKind.HANDOFF, {"id": ident, "kind": "adapter",
                       "ticket": ticket, "contract": current.agreement.ref})
            return {"waiting": ident}
        if name == "review_context" and review:
            context = await self.platform.review_context(current)
            validator = self.raw["tracker"]["provider"]["review_lane"].get("result_command")
            return {**context, "validate_axes": bool(validator)}
        if name == "review_finish" and review:
            if current.attempt.submitted:
                raise ValueError("This execution already submitted its result")
            return await self._finish_review(current, args)
        if name == "task_handoff" and not review:
            kind, message = args.get("kind"), args.get("message") or args.get("reason")
            if kind == "progress" and current.agreement:
                if not isinstance(message, str) or not message.strip() or "<!--" in message:
                    raise ValueError("A plain milestone is required")
                update = {"action": "progress", "contract": current.agreement.ref, "data": {"message": message}}
                return await self._artifact(task, "progress", message + "\n\n" + trailer("workflow", update))
            if kind in ("decision", "blocked"):
                data = card(args)
                data["id"] = digest([task.attempt.id, data])
            elif kind == "review" and isinstance(message, str) and message.strip():
                data = {"id": digest([task.attempt.id, kind, message]), "kind": kind, "message": message}
            else:
                raise ValueError("A concrete handoff kind and question are required")
            if args.get("continue_after") == "merged":
                url, sha = args.get("url", ""), args.get("version", "")
                resolved = self.platform.resolve_change(url) if hasattr(self.platform, "resolve_change") else None
                if not resolved or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
                    raise ValueError("Intermediate delivery requires a scoped change request and fixed revision")
                platform, target = resolved
                native = await platform.object(target)
                if native["head"] != sha:
                    raise ValueError("Intermediate delivery revision changed")
                data.update(continue_after="merged", url=url, version=sha)
            self.event(task, EventKind.HANDOFF, data)
            return {"handoff": data["id"]}
        if name == "publish_evidence":
            if review and not self.platform.policy.publish_results:
                raise ValueError("This Review permits local results only")
            if review:
                body = args.get("body")
                if (not isinstance(body, str) or not owns_review(observed, task.attempt.input_version)
                        or not body.rstrip().endswith("\n\n" + observed.review_marker)):
                    raise ValueError("A final Review must bind the current revision and end with the exact native marker")
                if observed.marked_comments:
                    url, saved = next(iter(observed.marked_comments.items()))
                    return {"url": url, "body": saved, "already_published": True}
            if not review and not current.agreement:
                raise ValueError("Publishing an Issue delivery requires its current agreement")
            return await self._artifact(task, "review" if review else "report", args.get("body"))
        if name != "workflow_submit":
            raise ValueError("Unknown task tool")
        if not review and set(args) == {"result"} and isinstance(args["result"], dict):
            args = args["result"]
        if current.attempt.submitted:
            raise ValueError("This execution already submitted its result")
        if review:
            from symphony.tracker.repository import review_result

            args = review_result(args)
            if args is None:
                raise ValueError("Contradictory Review verdict")
            reason = workspace_failure(args)
            status = args.get("status")
            if not reason and status != "failed" and not owns_review(observed, task.attempt.input_version):
                raise ValueError("Review ownership or fixed revision changed")
            if reason or status == "failed":
                self._error(task, reason or str(args.get("reason") or "Review failed"))
                args = None
            elif status == "needs_input":
                axes, findings = args.get("axes"), args.get("findings", [])
                if not isinstance(axes, dict) or not isinstance(findings, list):
                    raise ValueError("Review evidence requires axes and a list of findings")
                groups = [axis.get("gaps", []) for axis in axes.values() if isinstance(axis, dict)]
                if any(not isinstance(group, list) for group in groups):
                    raise ValueError("Review evidence gaps must be lists")
                missing = [g for group in groups for g in group if isinstance(g, str) and g.strip()]
                if not missing:
                    raise ValueError("needs_input requires specific project evidence gaps")
                confirmed = [f.get("criterion") if isinstance(f, dict) else f for f in findings]
                if self.platform.policy.publish_results:
                    validate_review_evidence(missing, confirmed)
                args = {**args, "missing": sorted(set(missing)), "confirmed": confirmed}
            elif status in FINAL_REVIEW_STATUSES:
                if self.platform.policy.publish_results:
                    if not isinstance(args.get("body"), str) or not isinstance(args.get("artifacts", []), list):
                        raise ValueError("Published Review requires a comment body and valid native references")
                    body = args["body"].rstrip()
                    urls = [args.get("url"), *(a.get("url") for a in args.get("artifacts", []) if isinstance(a, dict))]
                    url = next((u for u in urls if isinstance(u, str) and observed.marked_comments.get(u) == body), None)
                    if not url:
                        raise ValueError("Submitted Review does not match the final native comment and marker")
                    args = {**args, "url": url, "body": body}
            else:
                raise ValueError("Unsupported Review status")
        elif current.agreement:
            summary = args.get("summary", "")
            if (not isinstance(summary, str) or "<!--" in summary
                    or re.search(r"^\s*/[a-zA-Z]", summary, re.MULTILINE)
                    or (current.agreement.close_on_conclusion and self.platform.policy.managed_delivery
                        and not summary.strip())):
                raise ValueError("A plain, self-contained delivery summary with verification results is required")
            manifest = await self._issue_manifest(current, current.agreement, args.get("items"), summary)
            if summary:
                manifest["summary"] = summary.strip()
            note = {"action": "manifest", "contract": current.agreement.ref, "data": manifest}
            items = "\n".join("- " + x["url"] for x in manifest["items"])
            action = "合并已审查的交付。" if current.agreement.acceptance_mode == "merge" else "核对交付后添加 symphony:accept，或说明需要返工的验收项。"
            body = "\n\n".join(filter(None, ("交付清单", items, summary.strip(), action, trailer("workflow", note))))
            result = await self._artifact(task, "manifest", body, manifest=manifest)
            args = {"manifest": result}
        return self.finish_submission(task, args)

    def finish_submission(self, task, data):
        if data is not None:
            self.event(task, EventKind.SUBMITTED, data)
        stop, _ = self._running[task.attempt.id]
        stop.set()
        return {"recorded": True}

    def _error(self, task, reason):
        self._save(task, error=reason)
        log.error("execution.local_error", repository=task.ref.source.platform_id, kind=task.ref.source.kind,
                  key=task.ref.source.key, round=task.generation, owner=task.attempt.owner, reason=reason)
        self.event(task, EventKind.ERROR, {"reason": reason})

    def _stopped(self, task, outcome=None, *, receipt=None):
        if receipt is not None:
            fields = {"stop_outcome": outcome} if outcome is not None else {}
            self._save(task, stage="stopped", stop=receipt, **fields)
        self.event(task, EventKind.STOPPED, outcome, evidence=self._record(task).as_uri())

    def _uncertain(self, task, reason, *, persist=False):
        if persist:
            self._save(task, stage="uncertain", reason=reason)
        self.event(task, EventKind.UNCERTAIN, {"reason": reason})

    async def _work(self, task, stop_signal):
        native = cwd = None
        transient = False
        jobs = []
        ident = task.attempt.id
        if task.attempt.host != "local":
            self._uncertain(task, "Cannot start a recorded nonlocal execution")
            return
        try:
            previous = self._previous(task)
            current, fresh = await self._observe(task, task.observation, "admission:" + ident)
            if (task.ref.kind == TaskKind.WORK and self.platform.policy.versioned
                    and not task.attempt.owns_agreement(current.agreement, fresh.agreement)):
                raise AgreementChanged("The execution's authorized agreement changed")
            if self.runtime.draining or current.phase != Phase.RUNNING or stop_signal.is_set():
                stop_signal.set()
                return
            runs_hooks = task.ref.kind == TaskKind.WORK
            needs_checkout = runs_hooks and (not task.agreement or task.agreement.type != "research")
            external = bool(self.checkout_command and needs_checkout)
            cwd = self.pool.acquire(task, previous, external=external)
            checkout = None
            jobs.append(asyncio.create_task(stop_signal.wait()))
            if external:
                allocation = asyncio.create_task(self._checkout(current))
                jobs.append(allocation)
                await asyncio.wait(jobs, return_when=asyncio.FIRST_COMPLETED)
                if stop_signal.is_set():
                    return
                cwd, checkout = allocation.result()
                jobs.remove(allocation)
                current, fresh = await self._observe(task, current.observation, "checkout:" + ident)
                if current.phase != Phase.RUNNING or current.observation != fresh or stop_signal.is_set():
                    stop_signal.set()
                    return
                self._check_agreement(task, current)
            stop = previous.get("stop") or {}
            reusable = bool(stop and previous.get("thread") and task.ref.kind == TaskKind.WORK
                            and previous.get("host") == task.attempt.host and previous.get("backend") == task.attempt.backend
                            and previous.get("agreement_version", "") == task.attempt.agreement_version
                            and self.binding.adapter.can_resume(previous, cwd))
            native = self._transport(task, cwd, previous if reusable else {})
            goal = bool(runs_hooks and self.raw.get("agent", {}).get("goal_mode"))
            self._save(task, stage="workspace", workspace=str(cwd), goal=goal)
            self.event(task, EventKind.ALLOCATING, {"workspace": native.native_cwd, "goal": goal})
            if runs_hooks and not self.checkout_command:
                prepared = read_record(self.pool.lease_path(task)).get("prepared")
                if prepared and needs_checkout and not await self._valid_checkout(cwd):
                    prepared = False
                    self.pool.set_prepared(task, False)
                if not prepared:
                    try:
                        await self._prepare_checkout(cwd)
                    except OSError as exc:
                        raise ProtocolError(str(exc)) from exc
                    if needs_checkout and not await self._valid_checkout(cwd):
                        raise ProtocolError("Development requires a valid Git checkout prepared by the project hook")
                    self.pool.set_prepared(task, True)
            if stop_signal.is_set():
                return
            if task.ref.kind == TaskKind.REVIEW:
                native.tools.append({"name": "review_context", "description": "Read the native fixed revision and changed files.",
                                     "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}})
            await native.connect()
            self._save(task, stage="allocation_intent", pid=native.pid)
            await native.bind(previous.get("thread", "") if reusable else "")
            if native.thread and native.can_halt:
                self._save(task, stage="thread", thread=native.thread, model=native.model, effort=native.effort)
                self.event(task, EventKind.SESSION, {"thread": native.thread, "model": native.model, "effort": native.effort})
            if stop_signal.is_set():
                return
            prompt = self._prompt(current)
            if checkout:
                prompt += "\nUse the registered checkouts below for this Issue. Resume in place by task URL.\n" + canonical(checkout)
            await native.launch(prompt, goal)
            if native.pid is not None:
                self._save(task, pid=native.pid)

            def record(data):
                if "rate_limits" in data:
                    return
                if "command" in data:
                    path = self._record(task).with_suffix(".events.jsonl")
                    with path.open("a", encoding="utf8") as f:
                        f.write(canonical({**data, "thread": native.thread, "turn": native.turn}) + "\n")
                    return
                if delta := data.pop("delta_tokens", None):
                    data["attempt_token_counts"] = True
                    old = self.runtime.journal.get(task.ref).attempt.tokens
                    data["tokens"] = {k: old.get(k, 0) + v for k, v in delta.items()}
                self._save(task, thread=native.thread, turn=native.turn, **{k: v for k, v in data.items() if k != "turn"})
                self.event(task, EventKind.SESSION, {"thread": native.thread, "turn": native.turn, **data})
            record({})
            command = asyncio.create_task(native.consume(partial(self._tool, task), record))
            jobs.append(command)
            timeout_ms = self.binding.turn_timeout_ms
            if task.ref.kind == TaskKind.REVIEW:
                timeout_ms = min(timeout_ms, task.budget_ms - task.used_ms)
            done, _ = await asyncio.wait(jobs, timeout=max(0, timeout_ms) / 1000, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                if task.ref.kind == TaskKind.REVIEW:
                    raise TimeoutError("Execution exceeded its remaining budget")
                raise TimeoutError("Execution exceeded its turn timeout")
            if command in done:
                await command
        except CheckoutUnavailable as busy:
            stop_signal.set()
            self.event(task, EventKind.HANDOFF, {"id": ident, "kind": "checkout",
                       "message": str(busy), "contract": task.agreement.ref})
        except AgreementChanged:
            stop_signal.set()
        except Exception as exc:
            transient = isinstance(exc, (ProtocolError, TimeoutError, ConnectionError))
            self._error(task, str(exc) or type(exc).__name__)
        finally:
            for job in jobs:
                job.cancel()
            outcomes = await asyncio.gather(*jobs, return_exceptions=True)
            try:
                if native and native.can_halt:
                    stopped = await native.halt()
                elif native and native.allocated:
                    raise ProtocolError("Allocation was requested without a confirmed native identity")
                else:
                    stopped = {"native_state": "unallocated"}
                for outcome in outcomes:
                    if isinstance(outcome, ValidatorStopUnconfirmed):
                        raise outcome
                if not isinstance(stopped, dict) or not stopped:
                    raise ProtocolError("Execution adapter returned no stop evidence")
                outcome = {"transient": transient, "scheduled_stop": stop_signal.is_set()}
                self._stopped(task, outcome, receipt=stopped)
            except (TimeoutError, OSError, RuntimeError, ValueError) as exc:
                self._uncertain(task, str(exc), persist=True)
            finally:
                if native:
                    await native.end()
                self.runtime.notify(task.ref.source.platform_id, [task.ref.source])

    async def recover(self, task):
        record = read_record(self._record(task))
        if not record:
            return
        if record["owner"] != task.attempt.owner:
            raise ValueError("Persisted execution owner mismatch")
        stage, stop = record.get("stage"), record.get("stop")
        unknown = "Unconfirmed native ownership requires reconciliation"
        missing_stop = "Execution adapter returned no stop evidence"
        if isinstance(stop, dict) and stop:
            if record.get("error") and not task.attempt.error:
                self.event(task, EventKind.ERROR, {"reason": record["error"]})
            self._stopped(task, record.get("stop_outcome"))
            if task.ref.kind == TaskKind.REVIEW:
                self.runtime.notify(task.ref.source.platform_id, [task.ref.source])
            return
        if task.attempt.host != "local":
            reason = "Cannot verify a remote execution stop locally"
        elif stage == "stopped" or "stop" in record:
            reason = missing_stop
        elif stage == "uncertain":
            reason = record.get("reason") or unknown
        elif task.attempt.backend != self.binding.identity or record.get("backend") != self.binding.identity:
            reason = "Recorded execution adapter differs from deployment"
        elif stage in {"scheduled", "workspace"}:
            self._spawn(task)
            return
        elif record.get("thread") and record.get("workspace") and task.ref.kind != TaskKind.REVIEW and self.binding.adapter.recover_by_thread:
            native = self._transport(task, Path(record["workspace"]), {})
            try:
                await native.connect()
                native.thread = record["thread"]
                fallback_goal = bool(self.raw.get("agent", {}).get("goal_mode") and task.ref.kind == TaskKind.WORK)
                goal = task.attempt.goal
                native.goal = record.get("goal", fallback_goal if goal is None else goal)
                stopped = await native.halt()
                if isinstance(stopped, dict) and stopped:
                    self._stopped(task, receipt=stopped)
                else:
                    self._uncertain(task, missing_stop, persist=True)
            except (ValueError, OSError, RuntimeError, TimeoutError) as exc:
                self._uncertain(task, str(exc))
            finally:
                await native.end()
            return
        else:
            reason = unknown
        self._uncertain(task, reason)

    async def _cleanup(self, call):
        task = call.transition.after
        async with self.cleanup_lock:
            baseline = self.runtime.journal.get(task.ref).observation
            current, fresh = await self._observe(task, baseline, "cleanup:" + call.id)
            if (not current.stopped or not current.attempt or current.attempt.owner != task.attempt.owner
                    or current.cleanup_due != call.target or fresh.closed_at != call.target
                    or fresh != current.observation or current.phase not in {Phase.COMPLETED, Phase.CANCELLED}):
                raise ValueError("Current closure, owner or source evidence changed")
            lease = read_record(self.pool.lease_path(current))
            if lease and (lease["owner"] != current.attempt.owner or lease["task"] != current.ref.key):
                raise ValueError("Cannot return another task's workspace")
            if lease.get("acquisition") and not self.checkout_command:
                raise ValueError("Restoring the project checkout hook is required to return this lease")
            if not lease.get("returned"):
                if self.cleanup_command and (not self.checkout_command or lease.get("acquisition")):
                    await self._workspace_hook(current, lease, self.cleanup_command, call.name, call.id)
                self.pool.release(current, call.target)
            return Receipt(native_ref=fresh.url, version=call.target, data={"closure": call.target})

    async def shutdown(self):
        for stop, _ in self._running.values():
            stop.set()
        await asyncio.gather(*(job for _, job in self._running.values()), return_exceptions=True)
