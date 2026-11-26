"""Read existing Issue and schema-4 Review records without rewriting their owner files."""
from __future__ import annotations

import fcntl
import json
import os
import re
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

from symphony.domain import FINAL_REVIEW_STATUSES, Attempt, Delivery, Phase, Restriction, RetainedAcceptance, Task, TaskKind, TaskRef, digest
from symphony.execution import workspace_failure
from symphony.platform import now_ms
from symphony.tracker.decisions import timestamp_us


def read(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Unsafe legacy record: {path}")
    payload = json.loads(path.read_text())
    if not isinstance(payload, dict):
        raise ValueError("Legacy journal must contain an object")
    return payload


def import_task(journal, task, source, version, payload):
    key = task.ref.key
    with journal.transaction() as db:
        db.execute("INSERT OR IGNORE INTO legacy(task,source,version,body) VALUES(?,?,?,?)",
                   (key, str(source), version, json.dumps(payload, ensure_ascii=False)))
        if db.execute("SELECT 1 FROM tasks WHERE key=?", (key,)).fetchone():
            return
        task.version = 1
        body = task.model_dump_json()
        db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?)",
                   (key, task.ref.source.platform_id, task.phase, int(not task.stopped), 1, body))
        db.execute("INSERT INTO history VALUES(?,?,?,?,?)", (key, 1, "legacy:" + version, now_ms(), body))


def _attempt(record, role, ident, owner, generation, stop, version=""):
    return Attempt(id=str(ident), owner=str(owner), generation=generation, input_version=version,
                   role=role, backend=record.get("backend") or "codex", host=record.get("worker_host") or "local",
                   workspace=record.get("workspace") or "", thread=record.get("thread_id") or "",
                   turn=record.get("turn_id") or "", allocation_intent=record.get("thread_allocation_intent") is True,
                   stopped=bool(stop), stop_evidence=stop or "", legacy=True)


def _local_predecessor_stopped(process):
    if not isinstance(process, dict) or set(process) != {"machine", "boot", "namespace", "pid", "start"}:
        return False
    pid, start = process["pid"], process["start"]
    if not all(isinstance(v, str) and v.isascii() and v.isdecimal() and int(v) > 0 for v in (pid, start)):
        return False
    try:
        if (process["machine"] != Path("/etc/machine-id").read_text().strip()
                or process["boot"] != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
                or process["namespace"] != os.readlink("/proc/self/ns/pid")):
            return False
    except OSError:
        return False
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text().rsplit(") ", 1)[1].split()
        return stat[19] != start or stat[0] == "Z"
    except FileNotFoundError:
        return True
    except (OSError, IndexError):
        return False


@contextmanager
def own_review_history(directory):
    """Share the former listener's kernel fence for the entire service lifetime."""
    if not directory.exists():
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError(f"Invalid legacy Review journal directory: {directory}")
    lock = directory / "review-journal.lock"
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+b") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError(f"Legacy Review listener still holds {lock}") from exc
        owner_path = directory / "review-journal-owner.json"
        if owner_path.exists() or owner_path.is_symlink():
            owner = read(owner_path)
            if (owner.get("schema_version") != 1 or type(owner.get("released")) is not bool
                    or not (owner["released"] or _local_predecessor_stopped(owner.get("process")))):
                raise ValueError(f"Legacy Review ownership is unconfirmed: {directory}")
        elif (directory / "review-lane.json").exists():
            if read(directory / "review-lane.json").get("schema_version") == 4:
                raise ValueError(f"Legacy Review journal has no owner receipt: {directory}")
        yield


def review_directory(repo):
    lane = ((repo.raw.get("tracker") or {}).get("provider") or {}).get("review_lane") or {}
    return Path(lane["state_dir"]).expanduser() if lane.get("state_dir") else None


def _unallocated(record):
    return not any(record.get(key) for key in (
        "thread_allocation_intent", "turn_allocation_intent", "thread_id", "turn_id"))


def _issue_stopped(record, lock):
    checks = record.get("check_runs", {})
    checks_stopped = isinstance(checks, dict) and all(
        isinstance(entry, dict) and (entry.get("status") == "prepared" or (
            entry.get("status") == "completed"
            and (entry.get("receipt") or {}).get("native_stop_confirmed") is True))
        for entry in checks.values())
    return checks_stopped and not (lock.exists() or lock.is_symlink()) and (
        record.get("native_stop_confirmed") is True or _unallocated(record))


def _accepted_closure(record, flow):
    manifest = flow.get("manifest") or {}
    acceptance = flow.get("acceptance") or {}
    if (record.get("phase") != "completed" or flow.get("schema_version") != 1
            or flow.get("state") != "ended" or flow.get("closed_seen") is not True
            or flow.get("delivery_ready") is not True or not acceptance
            or acceptance != record.get("closure_confirmed") or flow.get("cancellation")
            or not manifest.get("ref") or acceptance.get("manifest") != manifest["ref"]
            or manifest.get("contract") != (flow.get("contract") or {}).get("ref")):
        return None
    try:
        return RetainedAcceptance(contract=manifest["contract"], manifest=manifest["ref"],
                                  acceptance=acceptance["ref"],
                                  items=[Delivery.model_validate(item) for item in manifest["items"]])
    except (KeyError, TypeError, ValueError):
        return None


def _handoff(task, record, flow, platform):
    handoff, notice = record.get("handoff"), record.get("handoff_notice")
    if (not task.stopped or not isinstance(handoff, dict) or not isinstance(notice, str)
            or not isinstance(handoff.get("reason"), str) or not handoff["reason"].strip()):
        return False
    kind = handoff.get("kind")
    before = timestamp_us(record.get("updated_at"))
    if kind not in {"blocked", "review"} or not before:
        return False
    intermediate = flow.get("intermediate")
    if intermediate is not None and not (
            isinstance(intermediate, dict) and isinstance(intermediate.get("url"), str)
            and platform.change_number(intermediate["url"]) and isinstance(intermediate.get("version"), str)
            and intermediate["version"]):
        return False
    if not platform.policy.versioned:
        # The former unversioned worker removed ready when it handed off.
        # The native routing label remains the source of permission to resume.
        return intermediate is None
    task.question = {"id": digest([task.ref.key, record.get("attempt_id"), notice]),
                     "kind": "review" if kind == "review" else "decision",
                     "message": handoff["reason"], "legacy_notice_digest": digest(notice),
                     "legacy_notice_normalized": digest(notice.replace("\r\n", "\n").rstrip()),
                     "legacy_notice_before": before}
    if intermediate:
        task.intermediate = {"url": intermediate["url"], "version": intermediate["version"], "continue_after": "merged"}
    return True


def read_issues(runtime, repo, root):
    p = repo.platform
    if not root.is_dir() or not hasattr(p, "source"):
        return
    for path in sorted(root.glob("*/run.json")):
        r = read(path)
        try:
            ref = p.source("issue", r["issue_id"])
        except (KeyError, ValueError):
            continue
        if not p.included(ref):
            continue
        if r.get("issue_url") not in (p.url(ref), p.url(ref).replace("/-/issues/", "/-/work_items/")):
            continue
        flow = r.get("workflow") or {}
        lock = path.parent / "executor.lock"
        handoff = r.get("handoff") or r.get("handoff_pending")
        stopped = _issue_stopped(r, lock)
        task = Task(ref=TaskRef(source=ref), phase=Phase.WAITING_INPUT, started=bool(flow.get("started") or r.get("thread_id")),
                    generation=max(0, int(r.get("attempt_count") or 0)), failures=int(flow.get("failure_count") or 0),
                    used_ms=max(0, int(flow.get("used_ms") or 0)), budget_ms=flow.get("budget_ms") or p.policy.budget_ms,
                    clock_at=int(flow.get("clock_at") or now_ms()), charging=flow.get("charging") is True,
                    cleanup_done=r.get("issue_cleanup_confirmed") or "",
                    retained_label_observations=flow.get("observed_label_refs") or [])
        if r.get("attempt_id") and r.get("owner"):
            task.attempt = _attempt(r, "work", r["attempt_id"], r["owner"], task.generation, str(path) if stopped else "")
        elif not stopped:
            task.attempt = _attempt(r, "work", r.get("attempt_id") or digest(r), r.get("owner") or str(path),
                                    task.generation, "")
        if stopped:
            task.retained_acceptance = _accepted_closure(r, flow)
        effects_to_replay = {"manifest_submitted", "accepted_version", "cancelled", "cancellation_recorded"}
        task.consumed = [ref for ref, result in (flow.get("events") or {}).items()
                         if isinstance(result, str) and result not in effects_to_replay]
        if not stopped or task.attempt is None and task.started:
            task.incident = f"legacy_owner_unconfirmed@{now_ms()}"
        closed_conclusion = (flow.get("state") == "ended" and flow.get("closed_seen")
                             and (flow.get("acceptance") or flow.get("cancellation")
                                  or flow.get("manifest") and (flow.get("contract") or {}).get("acceptance_mode") == "merge"))
        recovered_handoff = handoff and not closed_conclusion and _handoff(task, r, flow, p)
        restrictions = flow.get("restrictions") or {}
        if (not stopped or r.get("handoff_pending") or handoff and not (closed_conclusion or recovered_handoff)
                or any(not isinstance(block, dict) for block in restrictions.values())):
            task.restrictions["legacy"] = Restriction(kind="decision", at=now_ms() * 1000, source=digest(r),
                    message="Verify retained handoff, restrictions and native execution ownership")
        for key, block in restrictions.items():
            if key == "handoff" and recovered_handoff and not p.policy.versioned:
                continue
            if isinstance(block, dict):
                task.restrictions[key] = Restriction(kind=block.get("kind") or "decision", source=str(block.get("source") or path),
                                at=timestamp_us(block.get("at")), criteria=block["scope"] if isinstance(block.get("scope"), list) else [])
        payload = {"phase": r.get("phase"), "execution_mode": r.get("execution_mode"), "thread": r.get("thread_id"),
                   "turn": r.get("turn_id"), "handoff": bool(handoff), "locked": lock.exists(), "stop": stopped,
                   "workflow_version": flow.get("schema_version"), "old_state": flow.get("state"),
                   "stage_results": r.get("stage_results"), "handoff_record": r.get("handoff"),
                   "authorization": (flow.get("contract") or {}).get("ref"),
                   "sources": flow.get("source_versions") or {}, "host": r.get("worker_host") or r.get("host")}
        import_task(runtime.journal, task, path, digest(r), payload)
        runtime.journal.notify(p.platform_id, [ref], "legacy:" + digest(r))


def read_reviews(runtime, repo, directory):
    path = directory / "review-lane.json"
    if not path.exists():
        return
    lane = read(path)
    if lane.get("schema_version") != 4:
        runtime.health[repo.name]["legacy_review"] = {"schema": lane.get("schema_version"), "mode": "audit-only",
                                                    "count": len(lane.get("records") or {})}
        return
    p = repo.platform
    scope = lane.get("scope") or {}
    if lane.get("hints") and (scope.get("provider"), scope.get("host"),
                             str(((scope.get("projects") or {}).get(p.slug) or {}).get("id"))) == p.native_scope:
        for hint in lane["hints"].values():
            if hint.get("project") != p.slug:
                continue
            ref = p.source(p.change_kind, hint["iid"])
            if p.wants(ref):
                runtime.notify(p.platform_id, [ref], "legacy-review-hint:" + digest([str(path), hint]))
    records = {}
    history = []
    for r in (lane.get("records") or {}).values():
        w = r.get("work") or {}
        if (w.get("provider"), w.get("host"), w.get("repository_id")) != p.native_scope:
            continue
        ref = p.source(w["kind"], w["number"])
        if not p.included(ref):
            continue
        result = r.get("workflow_result") or {}
        error = workspace_failure(result)
        history.append((TaskRef(source=ref, kind=TaskKind.REVIEW).key, str(path), digest(r), json.dumps({
            "round": r["round"], "head": r.get("head"), "conclusion": "failed" if error else result.get("status"),
            "phase": r.get("phase"), "local_error": error, "wait_notice": (r.get("wait_notice") or {}).get("state"),
        })))
        prior = records.get(ref)
        if not prior or (r.get("round", 0), r.get("updated_at") or "") > (prior.get("round", 0), prior.get("updated_at") or ""):
            records[ref] = r
    for ref, r in records.items():
        result = r.get("workflow_result") or {}
        local_error = workspace_failure(result)
        raw_stop = r.get("native_stop_receipt") or {}
        confirmed = r.get("native_stop_confirmed")
        stopped = (confirmed is True and (_unallocated(r) or (
            raw_stop.get("thread_id") and raw_stop["thread_id"] == r.get("thread_id")))
            or confirmed is None and r.get("phase") not in {"running", "failed", "fenced"} and _unallocated(r))
        fixed = {"base": r.get("base") or "", "head": r.get("head") or "", "target": r.get("target_branch") or ""}
        policy_sha = r.get("policy_sha") or ""
        # Convert the execution binding to the receiving runtime revision. The
        # original Elixir policy is also checked against the retained verdict.
        input_version = digest([fixed, p.instructions])
        owner = (r.get("execution_owner") or {}).get("token") or r["id"]
        att = _attempt(r, "review", r["id"], owner, r["round"], str(path) if stopped else "", input_version)
        att.review_inputs = fixed
        task = Task(ref=TaskRef(source=ref, kind=TaskKind.REVIEW), phase=Phase.WAITING_INPUT, started=True, attempt=att,
                    generation=r["round"], budget_ms=p.policy.budget_ms, clock_at=now_ms())
        if local_error:
            task.phase, task.last_error, task.incident = Phase.FAILED, local_error, "execution_failed@0"
            from symphony.logging_ import get_logger
            get_logger(__name__).error("review.legacy_workspace_error", repository=repo.name, key=ref.key,
                                      round=r["round"], reason=local_error)
        elif not stopped:
            task.incident = f"legacy_owner_unconfirmed@{now_ms()}"
        elif result.get("status") in FINAL_REVIEW_STATUSES:
            artifacts = result.get("artifacts")
            urls = [artifact["url"] for artifact in artifacts
                    if isinstance(artifact, dict) and isinstance(artifact.get("url"), str)] if isinstance(artifacts, list) else []
            anchors = r"note_" if p.provider == "gitlab" else r"(?:issuecomment-|pullrequestreview-)"
            report = re.compile(re.escape(p.url(ref)) + "#" + anchors + r"[1-9][0-9]*")
            report_url = next((url for url in urls if report.fullmatch(url)), "")
            task.review_result = {**result, "url": report_url}
            if p.legacy_review_policy and policy_sha == p.legacy_review_policy:
                att.submitted = task.review_result
            task.phase = Phase.COMPLETED
        elif result:
            task.last_error = "Retained Review result requires native reconciliation"
            task.incident = "retained_review@0"
        import_task(runtime.journal, task, path, digest(r), {"round": r["round"], "phase": r["phase"],
                    "stop": stopped, "local_error": local_error, "wait_notice": (r.get("wait_notice") or {}).get("state")})
        runtime.journal.notify(p.platform_id, [ref], "legacy:" + digest(r))
    # Previous rounds are audit facts only. They must never register execution or callbacks.
    with runtime.journal.transaction() as db:
        db.executemany("INSERT INTO legacy(task,source,version,body) VALUES(?,?,?,?) "
                       "ON CONFLICT(task,source,version) DO UPDATE SET body=json_patch(legacy.body,excluded.body)", history)


def read_gitlab_hints(runtime, repo, root):
    p = repo.platform
    if getattr(p, "provider", "") != "gitlab" or not p.event_driven:
        return
    tracker = repo.raw["tracker"]
    config = tracker.get("provider") or {}
    origin = p.web_base.removesuffix("/" + p.slug)
    endpoint = (config.get("api_url") or tracker.get("endpoint") or origin + "/api/v4").rstrip("/")
    if endpoint == origin:
        endpoint += "/api/v4"
    scope = sha256((endpoint + "\0" + p.slug).encode()).hexdigest()
    for folder, kind in ((".gitlab-issues", "issue"), (".gitlab-merges", "mr")):
        for path in sorted((root / folder / scope).glob("*.event")):
            if path.is_symlink() or not path.is_file():
                raise ValueError(f"Unsafe legacy GitLab event: {path}")
            with path.open() as fd:
                body = fd.read()
                stamp = os.fstat(fd.fileno())
            if kind == "issue":
                key = body
            else:
                record = json.loads(body)
                if (not isinstance(record, dict)
                        or (record.get("provider"), record.get("project"), str(record.get("project_id")))
                        != ("gitlab", p.slug, p.scope) or type(record.get("iid")) is not int):
                    raise ValueError(f"Legacy GitLab merge scope differs: {path}")
                key = str(record["iid"])
            ref = p.source(kind, key)
            if path.stem != sha256(ref.key.encode()).hexdigest():
                raise ValueError(f"Invalid legacy GitLab event filename: {path}")
            if p.wants(ref) and (kind == "issue" or p.enable_merge_cleanup):
                # Elixir replaces the file when it accepts a fresh event for the same object.
                version = digest([str(path), stamp.st_ino, stamp.st_mtime_ns, body])
                runtime.notify(p.platform_id, [ref], "legacy-gitlab-hint:" + version, merged=kind == "mr")


def load_legacy(runtime, repositories):
    for repo in repositories:
        raw = repo.raw
        root = (raw.get("agent") or {}).get("run_journal_dir")
        review_dir = review_directory(repo)
        if review_dir:
            read_reviews(runtime, repo, review_dir)
        if root:
            read_issues(runtime, repo, Path(root).expanduser())
            read_gitlab_hints(runtime, repo, Path(root).expanduser())
