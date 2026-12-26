from types import SimpleNamespace

import pytest

from symphony.coordination import status
from symphony.domain import Agreement, Attempt, EventKind, Observation, Phase, Policy, Restriction, SourceRef, Task, TaskEvent, TaskRef, digest
from symphony.execution import WorkerExecution
from symphony.journal import Journal
from symphony.platform import invocation
from symphony.runtime import Runtime
from symphony.tracker.files import LocalFilePlatform


def scheduler(tmp_path):
    runtime = Runtime(Journal(tmp_path / "clock.sqlite3"))
    platform = LocalFilePlatform("repo", tmp_path, Policy(), principal="owner")
    worker = WorkerExecution(runtime, platform, {}, "", tmp_path, {}, SimpleNamespace())
    runtime.register_platform(platform, 0, worker)
    return runtime


def seed(runtime, key="1", *, budget=60_000, deadline=None, retry=0, phase=Phase.RUNNING):
    ref = TaskRef(source=SourceRef(platform_id="repo", scope="repo", kind="issue", key=key))
    agreement = Agreement(ref="A", source_version="1", authorizer="owner", acceptor="owner", type="research",
                          criteria=["check"], deliverables=[{"id": "report", "kind": "report"}], deadline=deadline)
    attempt = Attempt(id="run", owner="owner", generation=1, input_version="input", agreement_version=digest(agreement),
                      role="work", backend="test", host="local", stopped=phase != Phase.RUNNING)
    obs = Observation(source=ref.source, routed=True, native_state="open", url=key, agreement=agreement)
    task = Task(ref=ref, observation=obs, agreement=agreement,
                phase=phase, attempt=attempt, started=True, clock_at=1000, charging=not attempt.stopped or bool(retry),
                version=1, used_ms=10, budget_ms=budget, deadline_ms=deadline, retry_at=retry)
    with runtime.journal.transaction() as db:
        runtime.journal.save_snapshot(db, task, "seed", task.clock_at)
    return ref


def history(runtime, ref):
    return [Task.model_validate_json(row[0]) for row in runtime.journal.lookup(
        "SELECT body FROM history WHERE task=? ORDER BY version", (ref.key,))]


def test_elapsed_time_is_durable_without_a_version_per_tick(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    initial = runtime.journal.get(ref)
    for at in range(2001, 12_002, 1000):
        runtime.schedule(at)
    reopened = scheduler(tmp_path)
    tasks, actions, _ = Journal.status_snapshot(reopened.journal.path)
    assert not actions and not reopened.journal.lookup("SELECT 1 FROM inbox")
    assert history(reopened, ref) == [initial]
    assert tasks == [initial.model_copy(update={"used_ms": 11_011, "clock_at": 12_001})]
    service = SimpleNamespace(workflows=lambda: [("repo", None, None, None, {})])
    row, = status(tasks, "", service)["tasks"]
    assert (row["version"], row["task_updated_at_ms"], row["active"]) == (1, 12_001, True)
    reopened.schedule(12_412)
    reopened.schedule(12_400)
    before, rollback = history(reopened, ref)
    assert before == initial and "clock" in rollback.restrictions
    assert (rollback.version, rollback.used_ms, rollback.clock_at) == (2, 11_422, 12_412)


@pytest.mark.parametrize("ticks", [(2000, 3000), (2000, 2000, 3000, 3000)])
def test_return_to_an_earlier_checkpoint_requests_stop_without_double_charging(tmp_path, ticks):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    for at in ticks:
        runtime.schedule(at)
        current = runtime.journal.get(ref)
        assert (current.clock_at, current.used_ms, current.version) == (at, at - 1000 + 10, 1)
        assert current.phase == Phase.RUNNING
    assert not runtime.journal.lookup("SELECT 1 FROM inbox")
    runtime.schedule(2000)
    _, rollback = history(runtime, ref)
    assert (rollback.clock_at, rollback.used_ms, rollback.version) == (3000, 2010, 2)
    assert rollback.phase == Phase.WAITING_INPUT and "clock" in rollback.restrictions
    _, actions, _ = Journal.status_snapshot(runtime.journal.path)
    assert [a["name"] for a in actions[ref.key]].count("stop") == 1


def test_first_tick_at_deadline_records_transition_and_stop(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime, deadline=2000)
    runtime.schedule(1999)
    runtime = scheduler(tmp_path)
    runtime.schedule(2000)
    original, limited = history(runtime, ref)
    assert limited.version == original.version + 1 and limited.used_ms == 1010
    assert "deadline" in limited.restrictions
    assert limited.phase == Phase.WAITING_INPUT and limited == runtime.journal.get(ref)
    _, actions, _ = Journal.status_snapshot(runtime.journal.path)
    assert {a["name"] for a in actions[ref.key]} == {"stop", "sync_status"}


def test_retry_charges_only_until_due_and_preserves_ready_order(tmp_path):
    runtime = scheduler(tmp_path)
    older = seed(runtime, "2", phase=Phase.READY, deadline=9000)
    retry = seed(runtime, phase=Phase.WAITING_CONDITION, retry=2111)
    runtime.schedule(1800)
    runtime.schedule(2500)
    assert not runtime.journal.lookup("SELECT 1 FROM inbox WHERE task=?", (older.key,))
    initial, ready = history(runtime, retry)
    assert ready.used_ms == initial.used_ms + 1111 and not ready.charging
    assert [t.ref for t in runtime.journal.ready_tasks("repo")] == [older, retry]


def test_pending_stop_precedes_tick_even_with_an_earlier_timestamp(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    runtime.internal(TaskEvent(task=ref, at=1486, id="stop", kind=EventKind.STOPPED, owner="owner",
                               attempt_id="run", evidence="verified", data={"scheduled_stop": True}))
    runtime.schedule(2300)
    _, stopped = history(runtime, ref)
    assert stopped.stopped and (stopped.used_ms, stopped.clock_at) == (496, 1486)


def test_stale_timer_cannot_rewind_a_newer_checkpoint(tmp_path, monkeypatch):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    stale = runtime.journal.get(ref)
    runtime.schedule(1250)
    monkeypatch.setattr(runtime.journal, "list_tasks", lambda: [stale])
    runtime.schedule(1200)
    current = runtime.journal.get(ref)
    assert "clock" in current.restrictions and (current.clock_at, current.used_ms) == (1250, 260)


def test_stale_timer_cannot_charge_a_stopped_task_at_the_same_clock(tmp_path, monkeypatch):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    stale = runtime.journal.get(ref)
    runtime.internal(TaskEvent(task=ref, at=stale.clock_at, id="stop", kind=EventKind.STOPPED, owner="owner",
                               attempt_id="run", evidence="verified", data={"scheduled_stop": True}))
    runtime.reduce()
    stopped = runtime.journal.get(ref)
    monkeypatch.setattr(runtime.journal, "list_tasks", lambda: [stale])
    runtime.schedule(1234)
    assert stopped.stopped and runtime.journal.get(ref) == stopped


def test_legacy_clock_history_survives_checkpoint_and_restart(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    runtime.internal(TaskEvent(task=ref, at=1180, id="clock:1180", kind=EventKind.CLOCK))
    runtime.reduce()
    original = history(runtime, ref)
    runtime.schedule(1250)
    runtime = scheduler(tmp_path)
    runtime.internal(TaskEvent(task=ref, at=7000, id="session", kind=EventKind.SESSION, owner="owner",
                               attempt_id="run", data={"thread": "attached"}))
    runtime.reduce()
    current = runtime.journal.get(ref)
    assert (current.version, current.clock_at, current.used_ms) == (3, 7000, 6010)
    assert current.attempt.thread == "attached" and history(runtime, ref) == [*original, current]


def test_metered_callback_keeps_its_version_and_receipt_target(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime)
    runtime.executors["repo"].actions = lambda change: [invocation(change, "@execution", "meter", "elapsed")]
    runtime.schedule(1500)
    _, tick = history(runtime, ref)
    assert (tick.version, tick.used_ms) == (2, 510)
    assert runtime.journal.callback_for_target(ref, "elapsed", "meter")["status"] == "pending"

@pytest.mark.parametrize("other", ["", "pause", "adapter"])
def test_restart_releases_only_legacy_budget_hold(tmp_path, other):
    runtime = scheduler(tmp_path)
    ref = seed(runtime, phase=Phase.WAITING_INPUT, budget=10)
    t = runtime.journal.get(ref)
    t.restrictions["budget"] = Restriction(kind="budget", source="budget", at=1)
    if other == "pause":
        t.restrictions["manual"] = Restriction(kind="pause", source="owner", at=1)
    if other == "adapter":
        t.intermediate = dict(id="wait", continue_after="adapter", ticket="sim", contract="A")
    with runtime.journal.transaction() as db:
        t.version += 1
        runtime.journal.save_snapshot(db, t, "legacy", t.clock_at)
    runtime = scheduler(tmp_path)
    runtime.schedule(2000)
    current = runtime.journal.get(ref)
    assert current.phase == {"": Phase.READY, "pause": Phase.WAITING_INPUT, "adapter": Phase.WAITING_CONDITION}[other]
    assert set(current.restrictions) == ({"manual"} if other == "pause" else set())
    assert current.used_ms == t.used_ms and current.intermediate == t.intermediate
    assert current.attempt == t.attempt and current.agreement == t.agreement
    runtime.schedule(3000)
    assert runtime.journal.get(ref) == current


def test_ready_work_can_be_claimed_after_threshold(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime, budget=5, phase=Phase.READY)
    runtime.capacity["repo"] = 1
    runtime.internal(TaskEvent(task=ref, kind=EventKind.CLAIM, at=2000, id="claim", owner="next",
                               attempt_id="next", data={"version": 1}))
    runtime.reduce()
    current = runtime.journal.get(ref)
    assert current.phase == Phase.RUNNING and current.attempt.owner == "next"
    assert current.used_ms == 10 and current.budget_ms == 5
    service = SimpleNamespace(workflows=lambda: [("repo", None, None, None, {})])
    row, = status([current], "", service)["tasks"]
    assert row["budget_warned"] and not row["needs_decision"] and row["active"]


def test_overdue_work_keeps_a_manual_pause_named_budget(tmp_path):
    runtime = scheduler(tmp_path)
    ref = seed(runtime, phase=Phase.WAITING_INPUT, budget=10)
    t = runtime.journal.get(ref)
    t.restrictions["budget"] = Restriction(kind="pause", source="owner", at=1)
    t.deadline_ms = 5000
    with runtime.journal.transaction() as db:
        t.version += 1
        runtime.journal.save_snapshot(db, t, "manual", t.clock_at)
    runtime.schedule(2000)
    assert runtime.journal.get(ref) == t
