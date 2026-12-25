import asyncio
import json
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from symphony.domain import Agreement, EventKind, Observation, Phase, Policy, SourceRef, Task, TaskEvent, TaskRef, digest
from symphony.execution import AgreementChanged, WorkerExecution, render_work_prompt, validator_output
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.platform import observation_event
from symphony.tracker.files import LocalFilePlatform


def agreement(revision):
    return Agreement(
        ref=revision, source_version=revision, authorizer="owner", acceptor="owner",
        type="research", criteria=["criterion"], deliverables=[{"id": "report", "kind": "report"}],
    )


def running_task():
    ref = TaskRef(source=SourceRef(platform_id="example", scope="example", kind="issue", key="survey"))
    policy = Policy(backend="worker")
    obs = Observation(source=ref.source, agreement=agreement("A"), routed=True, assignees=["owner"])
    ready = advance(Task(ref=ref), observation_event(ref, obs, None, "initial"), policy).after
    claim = TaskEvent(task=ref, kind=EventKind.CLAIM, id="claim", at=2, source_version=digest(obs),
                      owner="owner", attempt_id="attempt", data={"version": ready.version})
    return advance(ready, claim, policy).after, policy


def test_session_metadata_survives_journal_reopen(tmp_path):
    task, policy = running_task()
    journal = Journal(tmp_path / "tasks.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, task, "seed", 1)
    updates = [
        ({"model": None, "effort": None}, ("", "")),
        ({"model": "worker", "effort": "low"}, ("worker", "low")),
        ({"effort": None}, ("worker", "low")),
    ]
    for index, (fields, expected) in enumerate(updates):
        event = TaskEvent(task=task.ref, kind=EventKind.SESSION, at=3 + index, id=f"session-{index}",
                          owner="owner", attempt_id="attempt", data={"thread": "bound", **fields})
        journal.ingest(task.ref.source.platform_id, [event])
        assert journal.reduce_one(lambda before, incoming: advance(before, incoming, policy), lambda _: [], lambda _: 1)
        journal = Journal(journal.path)
        stored = json.loads(journal.lookup("SELECT body FROM tasks WHERE key=?", (task.ref.key,))[0]["body"])["attempt"]
        assert (stored["model"], stored["effort"]) == expected
        attempt = journal.get(task.ref).attempt
        assert (attempt.thread, attempt.model, attempt.effort) == ("bound", *expected)


def test_preexisting_null_session_snapshot_can_be_read(tmp_path):
    task, _ = running_task()
    journal = Journal(tmp_path / "tasks.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, task, "seed", 1)
    with journal.transaction() as db:
        db.execute("UPDATE tasks SET body=json_set(body, '$.attempt.model', NULL, '$.attempt.effort', NULL) WHERE key=?",
                   (task.ref.key,))
    attempt = Journal(journal.path).get(task.ref).attempt
    assert (attempt.model, attempt.effort) == ("", "")


@pytest.mark.asyncio
async def test_forced_agreement_read_fences_old_worker_before_publication(tmp_path):
    claimed, policy = running_task()
    ref = claimed.ref
    assert claimed.attempt.bound_to(agreement("A"))
    revised = claimed.observation.model_copy(update={"agreement": agreement("B")})
    current = claimed

    def accept(event):
        nonlocal current
        current = advance(current, event, policy).after

    runtime = SimpleNamespace(journal=SimpleNamespace(get=lambda _: current), internal=accept, reduce=lambda: None)
    platform = SimpleNamespace(policy=policy, read_tasks=AsyncMock(return_value=[(ref, revised)]))
    worker = WorkerExecution(runtime, platform, {}, "", tmp_path, {}, SimpleNamespace())
    worker._artifact = AsyncMock()
    with pytest.raises(AgreementChanged, match="agreement changed"):
        await worker._tool(claimed, "publish_evidence", {"body": "Work from A"})
    worker._artifact.assert_not_awaited()
    assert current.phase == Phase.FINALIZING
    assert current.attempt.bound_to(agreement("A"))
    late = TaskEvent(task=ref, kind=EventKind.PUBLICATION, id="late", at=current.clock_at + 1,
                     owner="owner", attempt_id="attempt", data={"key": "late", "body": "Work from A"})
    assert advance(current, late, policy) is None


@pytest.mark.asyncio
async def test_queued_issue_publication_rechecks_native_agreement(tmp_path):
    claimed, policy = running_task()
    platform = LocalFilePlatform("example", tmp_path, policy, principal="owner")
    revised = claimed.observation.model_copy(update={"agreement": agreement("B")})
    before = claimed.model_copy(deep=True)
    claimed.publication = {"key": "key", "kind": "report", "body": "Work from A"}
    platform.read = AsyncMock(return_value=revised)
    call = SimpleNamespace(id="publish", name="publish_artifact",
                           transition=SimpleNamespace(before=before, after=claimed))
    with pytest.raises(ValueError, match="lost its authorized agreement"):
        await platform._write(call)
    assert not platform.output.exists()


def test_legacy_template_can_read_missing_and_native_priority():
    task, _ = running_task()
    assert render_work_prompt("{{ issue.priority }}", task) == "None"
    task.observation.source_data["priority"] = 7
    assert render_work_prompt("{{ issue.priority }}", task) == "7"


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_validator_timeout_and_cancellation_stop_the_process_group(tmp_path, cancel):
    script = tmp_path / "validator.py"
    script.write_text(
        "import os, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
        "open('group', 'w').write(str(os.getpgrp()))\n"
        "child.wait()\n"
    )
    run = asyncio.create_task(validator_output([sys.executable, script], tmp_path, os.environ, 1))
    async with asyncio.timeout(0.8):
        while not (tmp_path / "group").exists():
            await asyncio.sleep(0.01)
    group = int((tmp_path / "group").read_text())
    if cancel:
        run.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else TimeoutError):
        await run
    with pytest.raises(ProcessLookupError):
        os.killpg(group, 0)


@pytest.mark.asyncio
async def test_empty_stop_record_cannot_confirm_recovery(tmp_path):
    task, _ = running_task()
    worker = WorkerExecution(None, None, {}, "", tmp_path, {}, SimpleNamespace(identity=task.attempt.backend))
    worker._save(task, stage="stopped", stop={})
    worker.event = Mock()
    await worker.recover(task)
    assert worker.event.call_args.args[1] == EventKind.UNCERTAIN
    assert "no stop evidence" in worker.event.call_args.args[2]["reason"]


@pytest.mark.asyncio
async def test_late_native_result_cannot_restore_an_old_agreement(tmp_path):
    task, policy = running_task()
    revised = task.observation.model_copy(update={"agreement": agreement("B")})
    state = {"current": task}

    async def read_tasks(_):
        state["current"] = advance(task, observation_event(task.ref, revised, task.observation, "newer"), policy).after
        return [(task.ref, task.observation)]

    runtime = SimpleNamespace(journal=SimpleNamespace(get=lambda _: state["current"]), internal=Mock())
    worker = WorkerExecution(runtime, SimpleNamespace(policy=policy, read_tasks=read_tasks), {}, "",
                             tmp_path, {}, SimpleNamespace())
    with pytest.raises(AgreementChanged, match="agreement changed"):
        await worker._tool(task, "workflow_submit", {"items": []})
    runtime.internal.assert_not_called()
    assert state["current"].agreement.ref == "B"


@pytest.mark.asyncio
async def test_mixed_scope_validates_all_items_before_publishing_report(tmp_path):
    task, _ = running_task()
    worker = WorkerExecution(None, None, {}, "", tmp_path, {}, SimpleNamespace())
    scope = Agreement(
        ref="mixed", source_version="mixed", authorizer="owner", acceptor="owner",
        type="mixed", criteria=["explain", "change"],
        deliverables=[{"id": "report", "kind": "report", "criteria": ["explain"]},
                      {"id": "change", "kind": "mr", "criteria": ["change"]}],
    )
    report = {"id": "report", "kind": "report", "body": "Evidence.", "criteria": ["explain"]}
    mr = {"id": "change", "kind": "mr", "url": "https://example.test/merge_requests/1",
          "version": "a" * 40, "criteria": ["change"]}
    worker._artifact = AsyncMock(return_value={"url": "https://example.test/issues/1#note_2",
                                               "version": digest(report["body"])})
    with pytest.raises(ValueError, match="authorized deliverables"):
        await worker._issue_manifest(task, scope, [report, {**mr, "criteria": ["explain"]}])
    worker._artifact.assert_not_awaited()
    manifest = await worker._issue_manifest(task, scope, [report, mr])
    worker._artifact.assert_awaited_once_with(task, "report", report["body"])
    assert manifest["items"][0]["url"].endswith("#note_2")
    assert manifest["items"][1] == mr
    assert manifest["contract"] == "mixed"


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["adapter_admit", "adapter_wait", "workflow_submit", "publish_evidence", "task_handoff"])
async def test_late_work_submission_is_rejected_after_native_close(tmp_path, name):
    claimed, policy = running_task()
    ref = claimed.ref
    closed = claimed.observation.model_copy(update={"native_state": "closed", "closed_at": "now"})
    current = claimed

    def accept(event):
        nonlocal current
        current = advance(current, event, policy).after

    runtime = SimpleNamespace(journal=SimpleNamespace(get=lambda _: current), internal=accept, reduce=lambda: None)
    platform = SimpleNamespace(policy=policy, read_tasks=AsyncMock(return_value=[(ref, closed)]))
    worker = WorkerExecution(runtime, platform, {}, "", tmp_path, {}, SimpleNamespace())
    worker._artifact = AsyncMock()
    with pytest.raises(ValueError, match="no longer owns a running task"):
        await worker._tool(claimed, name, {"body": "Too late"})
    worker._artifact.assert_not_awaited()
    assert current.observation.closed_at == "now"
    assert current.attempt.submitted is None
    assert current.question is None


@pytest.mark.asyncio
async def test_unconfirmed_remote_record_never_recovers_locally(tmp_path):
    task, _ = running_task()
    task.attempt.host = "retired.example"
    worker = WorkerExecution(None, None, {}, "", tmp_path, {}, SimpleNamespace(identity=task.attempt.backend))
    worker._save(task, stage="thread", thread="remote-thread", workspace="/remote")
    worker.event = Mock()

    await worker.recover(task)

    assert worker.event.call_args.args[1] == EventKind.UNCERTAIN
    assert "remote execution" in worker.event.call_args.args[2]["reason"]
    assert worker._running == {}


CHOICES = [dict(label="Keep", impact="Wait", recommended=True),
           dict(label="Replace", impact="Migrate", recommended=False)]
DECISION = dict(kind="decision", decision_point="Which route?", why_escalated="Architecture boundary",
                options=CHOICES, acceptance_impact=dict(changes_acceptance=True, detail="New target"))
BLOCKED = dict(kind="blocked", missing_condition="Missing access", verified_so_far="Local tests",
               resume_trigger="Permission granted")


@pytest.mark.parametrize("fields", [DECISION, BLOCKED])
@pytest.mark.asyncio
async def test_question_roundtrip(tmp_path, fields):
    from symphony.notifications import notice
    from symphony.tracker.repository import RepositoryPlatform

    claimed, policy = running_task()
    current = claimed

    def accept(event):
        nonlocal current
        current = advance(current, event, policy).after

    runtime = SimpleNamespace(journal=SimpleNamespace(get=lambda _: current), internal=accept, reduce=lambda: None)
    platform = SimpleNamespace(policy=policy, read_tasks=AsyncMock(return_value=[(claimed.ref, claimed.observation)]))
    worker = WorkerExecution(runtime, platform, {}, "", tmp_path, {}, SimpleNamespace())
    for key in fields.keys() - {"kind"}:
        with pytest.raises(ValueError):
            await worker._tool(claimed, "task_handoff", {k: v for k, v in fields.items() if k != key})
        assert current.question is None
    result = await worker._tool(claimed, "task_handoff", fields)
    worker.event(claimed, EventKind.STOPPED, evidence="stopped")
    saved = Task.model_validate_json(current.model_dump_json())
    assert saved.question["id"] == result["handoff"]
    event = notice(saved)
    assert event["event"] == fields["kind"]
    assert event["question"] == (fields.get("decision_point") or fields["missing_condition"])
    for key in fields.keys() - {"kind"}:
        assert event[key] == saved.question[key] == fields[key]
    call = SimpleNamespace(name="request_input", transition=SimpleNamespace(after=saved), id="receipt")
    body = RepositoryPlatform._text(platform, call)
    assert "<!-- symphony-question:receipt -->" in body
    if fields["kind"] == "decision":
        assert "⚠" in body and "New target" in body and "Migrate" in body and "推荐" in body
    else:
        assert all(fields[k] in body for k in ("missing_condition", "verified_so_far", "resume_trigger"))
    saved.question = dict(kind=fields["kind"], id="old", message="Legacy")
    assert notice(saved)["question"] == "Legacy"
    assert RepositoryPlatform._text(platform, call).startswith("Legacy\n")


@pytest.mark.parametrize("patch", [
    dict(decision_point="  "), dict(decision_point="one\ntwo"), dict(why_escalated="<!--hidden-->"),
    dict(options=[]), dict(options=CHOICES[:1]), dict(options=CHOICES * 2),
    dict(options=[CHOICES[0]] * 2), dict(options=[CHOICES[1]] * 2),
    dict(options=[CHOICES[0], dict(CHOICES[1], recommended=0)]),
    dict(options=[CHOICES[0], dict(CHOICES[1], label="")]),
    dict(options=[CHOICES[0], dict(CHOICES[1], impact="<!--")]),
    dict(acceptance_impact=dict(changes_acceptance=True, detail=" ")),
    dict(acceptance_impact=dict(changes_acceptance="false", detail="unchanged")),
])
def test_invalid_decision(patch):
    from symphony.handoff import card
    with pytest.raises(ValueError):
        card({**DECISION, **patch})


def test_handoff_schema_and_blocked_validation():
    from symphony.handoff import card
    from symphony.transports import SPECS
    schema = SPECS[0]["inputSchema"]
    for fields in (DECISION, BLOCKED):
        rule = next(r for r in schema["allOf"] if r["if"]["properties"]["kind"]["const"] == fields["kind"])
        assert set(rule["then"]["required"]) == fields.keys() - {"kind"}
    for key in BLOCKED.keys() - {"kind"}:
        for bad in (" ", None, "<!--"):
            with pytest.raises(ValueError):
                card({**BLOCKED, key: bad})
    assert card(dict(DECISION, acceptance_impact=dict(changes_acceptance=False, detail="")))["message"]


def adapter_parked():
    task, policy = running_task()
    def event(kind, data, at):
        return TaskEvent(task=task.ref, kind=kind, id=str(at), at=at, attempt_id="attempt",
                         owner="owner", data=data, evidence="confirmed")
    handoff = event(EventKind.HANDOFF, dict(kind="adapter", id="w1", ticket="q1", contract="A"), 3)
    waiting = advance(task, handoff, policy).after
    assert waiting.phase == Phase.WAITING_CONDITION and not waiting.question
    ready = event(EventKind.RECEIPT, dict(action="condition", id="w1"), 6)
    assert advance(waiting, ready, policy) is None
    parked = advance(waiting, event(EventKind.STOPPED, {}, 4), policy).after
    assert parked.stopped and not parked.charging and not parked.incident
    return parked, ready, policy


def test_adapter_wait_ignores_stale_and_duplicate_receipts():
    task, ready, policy = adapter_parked()
    for change in (dict(owner="stale"), dict(attempt_id="old"), dict(data={"action":"condition","id":"old"})):
        assert advance(task, ready.model_copy(update=change), policy) is None
    resumed = advance(task, ready, policy).after
    assert resumed.phase == Phase.READY and not resumed.intermediate
    assert advance(resumed, ready, policy) is None
    blocked = advance(task, ready.model_copy(update={"data":dict(ready.data, error="status unavailable")}), policy).after
    assert blocked.phase == Phase.WAITING_INPUT and blocked.question["kind"] == "blocked"


def test_changed_agreement_invalidates_wait_and_paused_work_stays_paused():
    task, ready, policy = adapter_parked()
    other = task.observation.model_copy(update={"agreement": agreement("B")})
    changed = advance(task, observation_event(task.ref, other, task.observation, "change"), policy).after
    assert not changed.intermediate and advance(changed, ready, policy) is None
    paused = task.model_copy(update={"phase": Phase.WAITING_INPUT})
    assert advance(paused, ready, policy) is None


@pytest.mark.asyncio
async def test_adapter_wakes_only_parked_work_after_restart(tmp_path):
    from symphony.runtime import Runtime
    task, _, _ = adapter_parked()
    journal = Journal(tmp_path / "journal.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, task, "seed", 1)
    runtime = Runtime(Journal(journal.path))
    runtime.health["example"] = {}
    runtime.internal = Mock()
    runtime.condition_reader = AsyncMock(return_value={"w1": ""})
    runtime.draining = True
    await runtime._check_conditions()
    runtime.condition_reader.assert_not_called()
    runtime.draining = False
    await runtime._check_conditions()
    runtime.internal.assert_called_once()
    assert runtime.internal.call_args.args[0].data["id"] == "w1"


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["ready", "unavailable", "invalid"])
async def test_park_stop_receipt_restart_and_wake_through_journal(tmp_path, outcome):
    from symphony.platform import now_ms
    from symphony.runtime import Runtime

    task, policy = running_task()
    task.clock_at = now_ms()
    journal = Journal(tmp_path / "host.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, task, "seed", task.clock_at)

    def restart():
        runtime = Runtime(Journal(journal.path))
        platform = SimpleNamespace(platform_id="example", native_scope=("example",), policy=policy,
                                   check_scope=Mock(), required_callbacks=lambda: [], state_callbacks=lambda: {},
                                   read_tasks=AsyncMock(return_value=[(task.ref, task.observation)]))
        worker = WorkerExecution(runtime, platform, {}, "", tmp_path, {}, SimpleNamespace())
        runtime.register_platform(platform, 1, worker)
        return runtime, worker

    runtime, worker = restart()
    assert await worker._tool(task, "adapter_admit", {}) == {"contract": "A"}
    waiting = await worker._tool(task, "adapter_wait", {"ticket": "experiment-1"})
    current = journal.get(task.ref)
    assert current.intermediate["id"] == waiting["waiting"] and not current.stopped
    assert journal.next_call(now_ms())[0].name == "stop"
    with pytest.raises(ValueError, match="no longer owns"):
        await worker._tool(task, "adapter_admit", {})
    worker.event(task, EventKind.STOPPED, {"scheduled_stop": True}, evidence="native-stop")
    assert not journal.get(task.ref).charging
    runtime, _ = restart()
    reader = AsyncMock(return_value={waiting["waiting"]: ""})
    if outcome == "unavailable":
        reader.side_effect = OSError("offline")
    elif outcome == "invalid":
        reader.return_value = None
    runtime.condition_reader = reader
    await runtime._check_conditions()
    runtime.reduce()
    after = journal.get(task.ref)
    assert after.stopped and not after.intermediate
    if outcome == "ready":
        assert [t.ref for t in journal.ready_tasks("example")] == [task.ref]
    else:
        assert after.phase == Phase.WAITING_INPUT and "experiment-1" in after.question["message"]
    await runtime._check_conditions()
    reader.assert_awaited_once()
