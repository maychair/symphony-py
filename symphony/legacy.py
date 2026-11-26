"""Read existing Issue and schema-4 Review records without rewriting their owner files."""
from __future__ import annotations

import json
from pathlib import Path

from symphony.domain import FINAL_REVIEW_STATUSES, Attempt, Phase, Restriction, Task, TaskKind, TaskRef, digest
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
                   stopped=bool(stop), stop_evidence=stop or "")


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
        stopped = r.get("native_stop_confirmed") is True and not lock.exists()
        task = Task(ref=TaskRef(source=ref), phase=Phase.WAITING_INPUT, started=bool(flow.get("started") or r.get("thread_id")),
                    generation=max(0, int(r.get("attempt_count") or 0)), failures=int(flow.get("failure_count") or 0),
                    used_ms=max(0, int(flow.get("used_ms") or 0)), budget_ms=flow.get("budget_ms") or p.policy.budget_ms,
                    clock_at=int(flow.get("clock_at") or now_ms()), charging=flow.get("charging") is True,
                    cleanup_done=r.get("issue_cleanup_confirmed") or "")
        if r.get("attempt_id") and r.get("owner"):
            task.attempt = _attempt(r, "work", r["attempt_id"], r["owner"], task.generation, str(path) if stopped else "")
        effects_to_replay = {"manifest_submitted", "accepted_version", "cancelled", "cancellation_recorded"}
        task.consumed = [ref for ref, result in (flow.get("events") or {}).items()
                         if isinstance(result, str) and result not in effects_to_replay]
        if not stopped or task.attempt is None and task.started:
            task.incident = f"legacy_owner_unconfirmed@{now_ms()}"
        closed_conclusion = (flow.get("state") == "ended" and flow.get("closed_seen")
                             and (flow.get("acceptance") or flow.get("cancellation")
                                  or flow.get("manifest") and (flow.get("contract") or {}).get("acceptance_mode") == "merge"))
        restrictions = flow.get("restrictions") or {}
        if (not stopped or r.get("handoff_pending") or handoff and not closed_conclusion
                or any(not isinstance(block, dict) for block in restrictions.values())):
            task.restrictions["legacy"] = Restriction(kind="decision", at=now_ms() * 1000, source=digest(r),
                    message="Verify retained handoff, restrictions and native execution ownership")
        for key, block in restrictions.items():
            if isinstance(block, dict):
                task.restrictions[key] = Restriction(kind=block.get("kind") or "decision", source=str(block.get("source") or path),
                                at=int(block.get("at") or 0), criteria=block["scope"] if isinstance(block.get("scope"), list) else [])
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
    owner_path = directory / "review-journal-owner.json"
    if owner_path.exists() and read(owner_path).get("released") is not True and not runtime.shadow:
        raise ValueError(f"{repo.name}: legacy Review listener still owns {directory}")
    if lane.get("schema_version") != 4:
        runtime.health[repo.name]["legacy_review"] = {"schema": lane.get("schema_version"), "mode": "audit-only",
                                                    "count": len(lane.get("records") or {})}
        return
    p = repo.platform
    records = {}
    for r in (lane.get("records") or {}).values():
        w = r.get("work") or {}
        if (w.get("provider"), w.get("host"), w.get("repository_id")) != p.native_scope:
            continue
        ref = p.source(w["kind"], w["number"])
        if not p.included(ref):
            continue
        prior = records.get(ref)
        if not prior or (r.get("round", 0), r.get("updated_at") or "") > (prior.get("round", 0), prior.get("updated_at") or ""):
            records[ref] = r
    for ref, r in records.items():
        result = r.get("workflow_result") or {}
        local_error = workspace_failure(result)
        raw_stop = r.get("native_stop_receipt") or {}
        stopped = r.get("native_stop_confirmed") is True and (
            not r.get("thread_allocation_intent") and not r.get("thread_id") or
            raw_stop.get("thread_id") and raw_stop["thread_id"] == r.get("thread_id"))
        fixed = {"base": r.get("base") or "", "head": r.get("head") or "", "target": r.get("target_branch") or ""}
        input_version = digest([fixed, p.instructions])
        owner = (r.get("execution_owner") or {}).get("token") or r["id"]
        att = _attempt(r, "review", r["id"], owner, r["round"], str(path) if stopped else "", input_version)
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
            task.review_result = {**result, "url": next((a["url"] for a in result.get("artifacts", []) if a.get("url")), "")}
            task.phase = Phase.COMPLETED
        elif result:
            task.last_error = "Retained Review result requires native reconciliation"
            task.incident = "retained_review@0"
        import_task(runtime.journal, task, path, digest(r), {"round": r["round"], "phase": r["phase"],
                    "stop": stopped, "local_error": local_error, "wait_notice": (r.get("wait_notice") or {}).get("state")})
        runtime.journal.notify(p.platform_id, [ref], "legacy:" + digest(r))


def load_legacy(runtime, repositories):
    for repo in repositories:
        raw = repo.raw
        root = (raw.get("agent") or {}).get("run_journal_dir")
        review_dir = ((raw.get("tracker") or {}).get("provider") or {}).get("review_lane", {}).get("state_dir")
        if review_dir:
            read_reviews(runtime, repo, Path(review_dir).expanduser())
        if root:
            read_issues(runtime, repo, Path(root).expanduser())
