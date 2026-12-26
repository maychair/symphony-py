import asyncio
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from symphony.coordination import decide, status
from symphony.domain import EventKind, Phase, Policy, Readback, Task, TaskEvent, TaskRef, digest
from symphony.execution import WorkerExecution
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.platform import Registry
from symphony.runtime import Runtime
from symphony.tracker.decisions import timestamp_us, trailer
from symphony.tracker.forges import GitLabPlatform


def at(second):
    return f"2026-12-01T00:00:{second:02}Z"


@pytest.fixture
def issue():
    api = SimpleNamespace()
    repo = GitLabPlatform("p", "1", Policy(assignee="10", managed_delivery=True), host="gitlab.test",
                          slug="team/project", api=api, provider={"delivery_publisher": 11},
                          interval_ms=1000, web_base="https://gitlab.test/team/project", instructions="")
    ref = repo.source("issue", 3)
    native = {"web_url": repo.url(ref), "project_id": 1, "iid": 3, "title": "调研",
              "description": "验证夜间流程\n\n- [ ] 说明结果", "created_at": at(0),
              "state": "opened", "labels": ["symphony:ready", "type:research"],
              "assignees": [{"id": 10, "username": "owner"}]}
    labels = [{"action": "add", "label": {"name": label}, "user": {"id": 10}, "created_at": at(i), "id": i}
              for i, label in [(2, "symphony:ready"), (5, "symphony:accept")]]
    schema = {"acceptor": "10", "type": "research", "criteria": ["说明结果"], "close_on_conclusion": True,
              "deliverables": [{"id": "report", "kind": "report"}]}
    auth = {**schema, "contract_sha": digest(schema), "issue_version": digest(native["description"])}
    contract = "label:2@10@" + at(2)
    report_url = repo.url(ref) + "#note_3"
    manifest = {"contract": contract, "items": [{"id": "report", "kind": "report", "criteria": ["说明结果"],
                "url": report_url, "version": digest("报告正文")}], "summary": "固定版本验证通过。"}

    def note(i, text):
        return {"id": i, "body": text, "author": {"id": 11}, "created_at": at(i), "updated_at": at(i)}

    notes = [note(1, trailer("candidate", {"action": "authorize", "data": auth})), note(3, "报告正文"),
             note(4, trailer("workflow", {"action": "manifest", "contract": contract, "data": manifest}))]
    writes = []

    async def request(route, method="GET", data=None):
        assert route == "/issues/3"
        if method == "PUT":
            writes.append(data)
            native.update(description=data["description"], state="closed", closed_at=at(7), closed_by={"id": 11})
            notes.append({**note(7, "changed the description"), "system": True})
            raise TimeoutError("response lost")
        assert method == "GET"
        return native.copy()

    async def pages(route):
        assert route in {"/issues/3/resource_label_events", "/issues/3/notes?order_by=created_at&sort=asc"}
        return labels if route.endswith("events") else notes

    api.request, api.pages = request, pages
    return repo, ref, native, notes, writes


async def pending_closure(repo, ref):
    initial = Task(ref=TaskRef(source=ref))
    event, = await repo.read_events(ref, "initial")
    change = advance(initial, event, repo.policy)
    assert change.after.phase == Phase.FINALIZING
    registry = Registry()
    registry.register_platform(repo)
    call, = registry.actions(change, only="close")
    repo.previous = lambda _: change.after
    return call, registry.callback(call).run


@pytest.mark.asyncio
async def test_lost_close_response_recovers_only_exact_verified_conclusion(issue):
    repo, ref, native, notes, writes = issue
    original = native["description"]
    call, run = await pending_closure(repo, ref)
    with pytest.raises(TimeoutError):
        await run(call)
    assert len(writes) == 1 and writes[0]["state_event"] == "close"
    archived = native["description"]
    assert archived.startswith(original) and "固定版本验证通过。" in archived
    assert "https://gitlab.test/team/project/-/issues/3#note_3" in archived and digest("报告正文") in archived
    assert (await repo.readback(call)).status == "matched"

    task = call.transition.after
    event, = await repo.read_events(ref, "recovery")
    closed = advance(task, event, repo.policy).after
    assert closed.phase == Phase.COMPLETED and closed.agreement == task.agreement
    repo.previous = lambda _: Task.model_validate_json(closed.model_dump_json())
    repo.ready_since = timestamp_us(at(9))
    reread = await repo.read(ref)
    assert reread.source_data["finalized"] and reread.agreement == task.agreement
    assert closed.acceptance_source == task.acceptance_source
    repo.policy.managed_delivery = False
    event, = await repo.read_events(ref, "unmanaged-recovery")
    recovered = advance(closed, event, repo.policy)
    current = recovered.after if recovered else closed
    assert current.phase == Phase.COMPLETED and current.observation.source_data["finalized"]
    assert current.acceptance_source == task.acceptance_source and current.manifest == task.manifest
    repo.previous = lambda _: current
    repo.policy.managed_delivery = True
    assert (await repo.read(ref)).source_data["finalized"]
    native["closed_by"] = {"id": 9}
    assert (await repo.readback(call)).status != "matched"
    assert not (await repo.read(ref)).source_data["finalized"]
    native["closed_by"] = {"id": 11}
    native["description"] = archived + "\n新的约定"
    assert (await repo.readback(call)).status != "matched"
    assert not (await repo.read(ref)).agreement
    native.update(state="opened", closed_at=None, description=archived)
    assert not (await repo.read(ref)).agreement


@pytest.mark.asyncio
async def test_manual_close_or_changed_acceptance_does_not_write_or_prove_archive(issue):
    repo, ref, native, notes, writes = issue
    call, run = await pending_closure(repo, ref)
    notes[-1]["author"] = {"id": 99}
    with pytest.raises(ValueError):
        await run(call)
    assert not writes
    native.update(state="closed", closed_by={"id": 11}, closed_at=at(7))
    assert (await repo.readback(call)).status != "matched"
    assert not (await repo.read(ref)).source_data["finalized"]


@pytest.mark.asyncio
async def test_older_report_without_summary_still_requires_acceptance_then_archives_evidence(issue):
    repo, ref, native, notes, writes = issue
    notes[-1]["body"] = notes[-1]["body"].replace(',"summary":"固定版本验证通过。"', '')
    assert "summary" not in notes[-1]["body"]
    labels = await repo.labels(ref)
    acceptance = labels.pop()
    event, = await repo.read_events(ref, "pending")
    task = advance(Task(ref=TaskRef(source=ref)), event, repo.policy).after
    assert task.phase == Phase.AWAITING_ACCEPTANCE
    service = SimpleNamespace(workflows=lambda: [("p", None, None, None, {})])
    assert status([task], "", service)["tasks"][0]["needs_decision"]
    labels.append(acceptance)
    call, close = await pending_closure(repo, ref)
    with pytest.raises(TimeoutError):
        await close(call)
    assert digest("报告正文") in native["description"] and (await repo.readback(call)).status == "matched"


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["停止开发。", "停止开发。\n/assign @unintended"])
async def test_cancellation_uses_the_confirmed_reason_without_executing_commands(issue, reason):
    repo, ref, native, notes, writes = issue
    cancel = {"action": "cancel", "contract": "label:2@10@" + at(2), "data": {"reason": reason}}
    notes[-1].update(body=trailer("workflow", cancel), author={"id": 10})
    call, run = await pending_closure(repo, ref)
    if "/assign" in reason:
        with pytest.raises(ValueError):
            await run(call)
        assert not writes
    else:
        with pytest.raises(TimeoutError):
            await run(call)
        assert reason in native["description"] and "报告正文" not in native["description"]
        assert (await repo.readback(call)).status == "matched"


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, 1])
async def test_closure_stops_after_budget_and_reconciles_late_success(issue, tmp_path, limit):
    repo, ref, native, notes, writes = issue
    runtime = Runtime(Journal(tmp_path / "tasks.db"))
    repo.policy.finalization_retries = limit
    runtime.register_platform(repo, 1, SimpleNamespace(actions=lambda change: []))
    initial = await repo.read_events(ref, "initial")
    await runtime.accept(repo, initial, None)
    runtime.reduce()
    request = repo.api.request
    tries = []

    async def unavailable(path, method="GET", data=None):
        if method == "PUT":
            tries.append(data)
            raise TimeoutError("No response")
        return await request(path, method, data)

    repo.api.request = unavailable
    for _ in range(limit + 1):
        call, uncertain = runtime.journal.next_call(10**15)
        assert call.name == "close"
        await runtime.dispatch(call, uncertain)
        runtime.reduce()
    task = runtime.journal.get(TaskRef(source=ref))
    assert task.phase == Phase.WAITING_INPUT and "finalization" in task.restrictions
    assert len(tries) == limit + 1 and not writes
    assert not runtime.journal.lookup("SELECT 1 FROM outbox WHERE status IN ('pending','uncertain') "
                                      "AND json_extract(body,'$.name')='close'")
    with pytest.raises(TimeoutError):
        await request("/issues/3", "PUT", tries[-1])
    await runtime.accept(repo, await repo.read_events(ref, "late"), None)
    runtime.reduce()
    assert runtime.journal.get(task.ref).phase == Phase.COMPLETED


@pytest.mark.asyncio
@pytest.mark.parametrize("managed_after_takeover", [True, False])
async def test_direct_close_retains_implicit_agreement_after_takeover(issue, tmp_path, managed_after_takeover):
    repo, source, native, notes, writes = issue
    (await repo.labels(source)).pop()
    notes.pop(0)
    ref = TaskRef(source=source)
    path = tmp_path / "tasks.db"
    service = SimpleNamespace(workflows=lambda: [("p", None, None, None, {})])
    native["labels"].append("symphony:review")

    def open_runtime(*, shadow=False):
        runtime = Runtime(Journal(path), shadow=shadow)
        runtime.register_platform(repo, 1, SimpleNamespace(actions=lambda change: []))
        return runtime

    async def observe(runtime, serial):
        await runtime.accept(repo, await repo.read_events(source, serial), None)
        runtime.reduce()
        return runtime.journal.get(ref)

    runtime = open_runtime(shadow=True)
    before = await observe(runtime, "open")
    assert before.phase == Phase.AWAITING_ACCEPTANCE
    assert status([before], "", service)["tasks"][0]["needs_decision"]
    native.update(state="closed", closed_by={"id": 10}, closed_at=at(7))
    runtime = open_runtime()
    closed = await observe(runtime, "closed")
    assert closed.phase == Phase.CANCELLED and closed.stopped
    call, _ = runtime.journal.next_call(10**15)
    assert call.name == "sync_status"
    native["labels"].remove("symphony:review")
    runtime.journal.defer_call(call, "status label write response lost", 0, uncertain=True)
    tasks, actions, _ = Journal.status_snapshot(path)
    row, = status(tasks, "", service, actions=actions)["tasks"]
    assert not row["needs_decision"]
    assert row["pending_actions"] == [{"name": "sync_status", "state": "uncertain"}]
    await runtime.dispatch(*runtime.journal.next_call(10**15))
    runtime.reduce()
    repo.ready_since = timestamp_us(at(9))
    repo.policy.managed_delivery = managed_after_takeover
    runtime = open_runtime()
    recovered = await observe(runtime, "takeover")
    assert recovered.observation.agreement == recovered.agreement == before.agreement
    assert recovered.manifest == before.manifest and recovered.manifest_ref == before.manifest_ref
    assert not recovered.restrictions and not recovered.accepted_ref
    row, = status([recovered], repo.url(source), service)["tasks"]
    assert row["closed_at"] == at(7) and row["closed_by"] == "10"
    assert row["accepted"] is row["cancelled"] is None and not row["needs_decision"]
    assert row["delivery"][0]["version"] == row["delivery"][0]["current"] == digest("报告正文")
    assert await observe(runtime, "repeat") == recovered
    assert runtime.journal.next_call(10**15) is None and not writes

    notes[0]["body"] = "改过的报告"
    native["description"] += "\n新的范围"
    changed = await observe(runtime, "edited")
    assert changed.agreement == before.agreement and changed.manifest == before.manifest
    assert not changed.observation.agreement and not changed.delivery_ready and not changed.acceptance_source
    assert changed.phase == Phase.CANCELLED and status([changed], "", service)["tasks"] == []
    native.update(state="opened", closed_at=None, description=before.observation.description)
    reopened = await observe(runtime, "reopen")
    assert not reopened.observation.agreement and reopened.phase != Phase.READY
    assert "reopen" in reopened.restrictions
    assert not runtime.journal.ready_tasks("p")


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_failure", [False, True])
async def test_direct_close_queues_stop_before_release_and_exposes_uncertain_action(issue, tmp_path, monkeypatch, cleanup_failure):
    repo, source, native, notes, writes = issue
    (await repo.labels(source)).pop()
    notes.clear()
    repo.policy.issue_cleanup = True
    repo.policy.finalization_retries = 1
    ref = TaskRef(source=source)
    path = tmp_path / "tasks.db"
    service = SimpleNamespace(workflows=lambda: [("p", None, None, None, {})])
    runtime = Runtime(Journal(path), shadow=True)
    worker = WorkerExecution(runtime, repo, {}, "", tmp_path / "runs", {}, SimpleNamespace())
    runtime.register_platform(repo, 1, worker)

    async def observe(serial):
        await runtime.accept(repo, await repo.read_events(source, serial), None)
        runtime.reduce()
        return runtime.journal.get(ref)

    ready = await observe("ready")
    assert ready.phase == Phase.READY
    runtime.internal(TaskEvent(task=ref, kind=EventKind.CLAIM, at=ready.clock_at, id="claim",
                               owner="worker", attempt_id="worker", data={"version": ready.version}))
    runtime.reduce()
    active = runtime.journal.get(ref)
    assert active.phase == Phase.RUNNING
    worker.pool.acquire(active, {})
    runtime.shadow = False

    native.update(state="closed", closed_by={"id": 10}, closed_at=at(7))
    stopping = await observe("closed")
    assert stopping.phase == Phase.FINALIZING and not stopping.stopped and not stopping.cleanup_due
    assert not runtime.journal.ready_tasks("p")
    call, _ = runtime.journal.next_call(10**15)
    assert call.name == "stop"
    signal = asyncio.Event()
    running = asyncio.create_task(signal.wait())
    worker._running[active.attempt.id] = (signal, running)
    try:
        await runtime.dispatch(call, False)
        assert await asyncio.wait_for(running, 2)
    finally:
        running.cancel()
    lease = worker.pool.lease_path(active)
    assert not json.loads(lease.read_text())["returned"]
    worker.event(active, EventKind.UNCERTAIN, {"reason": "Native stop has not been confirmed"})
    worker.event(active, EventKind.STOPPED)
    assert not runtime.journal.get(ref).stopped and runtime.journal.next_call(10**15) is None
    assert status(Journal.snapshots(path), "", service)["tasks"][0]["active"]

    worker.event(active, EventKind.STOPPED, evidence="native-stop-receipt")
    release, _ = runtime.journal.next_call(10**15)
    assert release.name == "release_workspace"
    runtime.journal.defer_call(release, "result unknown", 0, uncertain=True)
    tasks, actions, _ = Journal.status_snapshot(path)
    row, = status(tasks, "", service, actions=actions)["tasks"]
    assert row["release_pending"] and row["pending_actions"] == [{"name": "release_workspace", "state": "uncertain"}]
    pending, uncertain = runtime.journal.next_call(10**15)
    assert pending.id == release.id and uncertain
    if cleanup_failure:
        cleanup = worker._cleanup

        async def fail(_call):
            raise ValueError("Workspace is still in use")

        monkeypatch.setattr(worker, "_cleanup", fail)
    await runtime.dispatch(pending, uncertain)
    runtime.reduce()
    settled = await observe("settled")
    if cleanup_failure:
        row, = status([settled], "", service)["tasks"]
        assert settled.phase == Phase.WAITING_INPUT and row["needs_decision"]
        failure = row["restrictions"]["finalization"]
        assert failure["failure"] == {
            "action": "release_workspace", "target": at(7), "reason": "Workspace is still in use",
        }
        assert not json.loads(lease.read_text())["returned"]
        call, uncertain = runtime.journal.next_call(10**15)
        assert call.name == "sync_status"
        native["labels"].append("symphony:blocked")
        await runtime.dispatch(call, uncertain)
        assert runtime.journal.next_call(10**15) is None
        monkeypatch.setattr(worker, "_cleanup", cleanup)
        native["labels"].remove("symphony:ready")
        settled = await observe("routing-withdrawn")

        async def owner():
            return "10"

        async def add_note(_ref, body, _discussion):
            stamp = (datetime.now(UTC) + timedelta(seconds=1)).isoformat()
            notes.append({"id": 9, "body": body, "author": {"id": 10}, "created_at": stamp, "updated_at": stamp})

        monkeypatch.setattr(repo.api, "current_user", owner, raising=False)
        monkeypatch.setattr(repo, "add_note", add_note)
        service.repositories = [SimpleNamespace(platform=repo)]
        data = {"restrictions": ["finalization"]}
        snapshot, = Journal.snapshots(path)
        restriction = snapshot.restrictions["finalization"]
        assert restriction.failure.model_dump() == failure["failure"]
        wrong_action = snapshot.model_copy(deep=True)
        wrong_action.restrictions["finalization"].failure.action = "close"
        assert wrong_action.restrictions["finalization"].message == restriction.message
        with pytest.raises(ValueError, match="An open Issue"):
            await decide(service, [wrong_action], repo.url(source), "resume", data, None)
        previews = []
        for message in ("工作区仍被占用", ""):
            restriction.message = message
            reread = Task.model_validate_json(snapshot.model_dump_json())
            previews.append(await decide(service, [reread], repo.url(source), "resume", data, None))
        assert previews[0] == previews[1]
        applied = await decide(service, [snapshot], repo.url(source), "resume", data, previews[1]["fingerprint"])
        assert applied["recorded"].startswith("note:")
        settled = await observe("resumed")
        call, uncertain = runtime.journal.next_call(10**15)
        assert call.name == "sync_status"
        native["labels"].remove("symphony:blocked")
        await runtime.dispatch(call, uncertain)
        call, uncertain = runtime.journal.next_call(10**15)
        assert call.name == "release_workspace"
        await runtime.dispatch(call, uncertain)
        runtime.reduce()
        settled = await observe("released")
    assert settled.phase == Phase.CANCELLED and settled.cleanup_done == at(7)
    assert json.loads(lease.read_text())["returned"]
    assert await observe("repeat") == settled
    assert runtime.journal.next_call(10**15) is None and not writes
    native.update(state="opened", closed_at=None)
    runtime.shadow = True
    await observe("reopen")
    runtime.shadow = False
    native.update(state="closed", closed_at=at(8))
    reclosed = await observe("reclosed")
    assert reclosed.cleanup_done == at(7) and not reclosed.cleanup_due
    assert runtime.journal.next_call(10**15) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("observed", [False, True])
async def test_candidate_readback_cannot_publish_after_close(issue, tmp_path, monkeypatch, observed):
    repo, source, native, notes, writes = issue
    (await repo.labels(source)).pop()
    notes.pop(0)
    runtime = Runtime(Journal(tmp_path / "tasks.db"), shadow=True)
    runtime.register_platform(repo, 1, SimpleNamespace(actions=lambda change: []))
    event, = await repo.read_events(source, "open")
    change = advance(Task(ref=event.task), event, repo.policy)
    call, = runtime.registry.actions(change, only="publish_candidate")
    await runtime.accept(repo, [event], None)
    runtime.reduce()

    started, finish = asyncio.Event(), asyncio.Event()

    async def readback(_call):
        started.set()
        await finish.wait()
        return Readback(status="absent")

    async def add_note(_ref, body, _discussion):
        writes.append(body)

    monkeypatch.setattr(repo, "readback", readback)
    monkeypatch.setattr(repo, "add_note", add_note)
    dispatch = asyncio.create_task(runtime.dispatch(call, False))
    try:
        await asyncio.wait_for(started.wait(), 2)
        native.update(state="closed", closed_by={"id": 10}, closed_at=at(7))
        if observed:
            await runtime.accept(repo, await repo.read_events(source, "closed"), None)
            runtime.reduce()
            assert runtime.journal.get(event.task).phase == Phase.CANCELLED
    finally:
        finish.set()
        await dispatch
    assert not writes
