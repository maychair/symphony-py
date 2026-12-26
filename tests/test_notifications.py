import asyncio
from contextlib import suppress
import json
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.cli import parse_args, run
from symphony.codex_notification import deliver
from symphony.coordination import status
from symphony.domain import Attempt, Delivery, EventKind, Observation, Phase, Policy, SourceRef, Task, TaskEvent, TaskRef
from symphony.journal import Journal
from symphony.notifications import Channel, channels, notice
from symphony.platform import invocation
from symphony.runtime import Runtime


def task(kind="work", key="1"):
    source = SourceRef(platform_id="repo", scope="p", kind="issue" if kind == "work" else "mr", key=key)
    obs = Observation(source=source, routed=True, assigned_review=True, review_revision="head",
                      url=f"https://example.test/{kind}/{key}")
    attempt = Attempt(id="a", owner="owner", generation=1, input_version="head",
                      role=kind, backend="test", host="local")
    return Task(ref=TaskRef(source=source, kind=kind), observation=obs, attempt=attempt,
                started=True, phase=Phase.RUNNING, generation=1)


def scheduler(tmp_path, *tasks, shadow=False, retries=1):
    path = tmp_path / "tasks.sqlite3"
    channel = Channel(command=[sys.executable, "-c",
        "import json,sys; items=json.load(sys.stdin); print(json.dumps({e['id']:e['url'] for e in items}))"],
        work=["decision", "acceptance", "failure", "blocked", "completed"], retries=retries)
    runtime = Runtime(Journal(path), channels={"center": channel, "mr": channel.model_copy(
        update={"work": [], "review": ["evidence", "completed", "failure"]})}, shadow=shadow)
    platform = SimpleNamespace(platform_id="repo", native_scope=("test", "p"), state_callbacks=lambda: {},
                               required_callbacks=set, check_scope=lambda ref: None,
                               policy=Policy(versioned=False, review_enabled=True))
    runtime.register_platform(platform, 2, SimpleNamespace(actions=lambda change: []))
    with runtime.journal.transaction() as db:
        for t in tasks:
            runtime.journal.save_snapshot(db, t, "seed", 1)
    return runtime


def submit(runtime, t, kind, data=None, seq=1):
    runtime.internal(TaskEvent(task=t.ref, kind=kind, id=f"{kind}:{seq}", at=100+seq, owner="owner",
                               attempt_id="a", evidence="proof", data=data or {}))
    runtime.reduce()


def handoff(runtime, t):
    submit(runtime, t, EventKind.HANDOFF, dict(id="q", kind="decision", message="approve?"))
    submit(runtime, t, EventKind.STOPPED, seq=2)


@pytest.mark.asyncio
async def test_transaction_wakes_idle_channel_and_returns_one_receipt(tmp_path):
    t = task()
    rt = scheduler(tmp_path, t)
    j = rt.journal
    worker = asyncio.create_task(rt.notifications.serve("center", rt.stop))
    try:
        await asyncio.sleep(0)
        handoff(rt, t)
        submit(rt, t, EventKind.RECEIPT, dict(action="request_input", question="q", posted_at=200), seq=3)
        async with asyncio.timeout(5):
            while j.notification_status(j.path)[0]["status"] != "done":
                await asyncio.sleep(0.01)
        row, = j.notification_status(j.path)
        assert row["receipt"] == t.observation.url and row["tries"] == 1
        assert j.next_call(10**15) is None
        assert j.get(t.ref).phase == Phase.WAITING_INPUT
        assert not j.lookup("SELECT 1 FROM inbox WHERE consumed=0")
    finally:
        worker.cancel()
        with suppress(asyncio.CancelledError):
            await worker


def test_rollback_and_shadow_do_not_send(tmp_path):
    t = task()
    rt = scheduler(tmp_path, t)
    submit(rt, t, EventKind.HANDOFF, dict(id="q", kind="blocked", message="offline"))
    j = rt.journal
    with j.transaction() as db:
        db.execute("CREATE TRIGGER fail BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'full'); END")
    with pytest.raises(sqlite3.IntegrityError):
        submit(rt, t, EventKind.STOPPED, seq=2)
    assert not j.get(t.ref).stopped and not j.notification_status(j.path)
    assert not rt.notifications.ready["center"].is_set()
    with j.transaction() as db:
        db.execute("DROP TRIGGER fail")
    rt.reduce()
    assert j.get(t.ref).stopped and len(j.notification_status(j.path)) == 1
    shadow = scheduler(tmp_path / "shadow", t, shadow=True)
    handoff(shadow, t)
    assert not shadow.journal.notification_status(shadow.journal.path)


@pytest.mark.asyncio
async def test_crash_recovery_and_bounded_retries_do_not_block_work(tmp_path, monkeypatch):
    t = task()
    rt = scheduler(tmp_path, t)
    handoff(rt, t)
    j = rt.journal
    calls, _ = j.notification_batch("center", 0)
    call, = calls
    normal = invocation(call.transition, "repo", "sync_status", "test")
    with j.transaction() as db:
        db.execute("INSERT INTO outbox(id,task,version,body) VALUES(?,?,?,?)",
                   (normal.id, t.ref.key, 1, normal.model_dump_json()))
    assert j.next_call(0)[0] == normal
    restarted = scheduler(tmp_path)
    restarted.journal.recover()
    again, _ = restarted.journal.notification_batch("center", 1)
    assert again == calls
    monkeypatch.setattr(Channel, "send", AsyncMock(side_effect=TimeoutError()))
    await restarted.notifications.dispatch("center", again)
    row, = j.notification_status(j.path)
    assert row["status"] == "blocked" and row["tries"] == 2
    assert j.notification_batch("center", 10**15) == ([], None)


@pytest.mark.asyncio
async def test_superseded_question_is_not_delivered(tmp_path, monkeypatch):
    t = task()
    rt = scheduler(tmp_path, t)
    handoff(rt, t)
    calls, _ = rt.journal.notification_batch("center", 0)
    changed = rt.journal.get(t.ref)
    changed.question = None
    changed.phase = Phase.READY
    changed.version += 1
    with rt.journal.transaction() as db:
        rt.journal.save_snapshot(db, changed, "reply", 103)
    sender = AsyncMock()
    monkeypatch.setattr(Channel, "send", sender)
    await rt.notifications.dispatch("center", calls)
    sender.assert_not_awaited()
    assert rt.journal.notification_status(rt.journal.path)[0]["status"] == "obsolete"


@pytest.mark.parametrize("managed", [True, False])
def test_review_evidence_follows_manifest_ownership(tmp_path, managed):
    t = task("review")
    issue = task()
    if managed:
        issue.manifest = [Delivery(id="m", kind="mr", version="head", url=t.observation.url, criteria=[])]
    rt = scheduler(tmp_path, t, issue)
    submit(rt, t, EventKind.SUBMITTED, {"status":"needs_input", "missing":["logs"]})
    submit(rt, t, EventKind.STOPPED, seq=2)
    row, = rt.journal.notification_status(rt.journal.path)
    assert row["id"].startswith("notify:center:" if managed else "notify:mr:")
    assert rt.notifications.resolve(rt.journal.get(t.ref))["event"] == ("blocked" if managed else "evidence")


def test_approval_uses_current_proof_and_waits_for_cleanup():
    t = task()
    t.attempt.stopped = True
    t.phase = Phase.WAITING_CONDITION
    t.manifest_ref = "manifest"
    url = "https://example.test/mr"
    t.manifest = [Delivery(id="m", kind="mr", version="head", url=url, criteria=[])]
    assert notice(t) is None
    t.phase = Phase.AWAITING_ACCEPTANCE
    t.observation.change_evidence[url] = {"head":"old", "checks":["stale"]}
    first = notice(t)
    assert first["event"] == "acceptance" and "checks" not in first["delivery"][0]
    t.observation.change_evidence[url] = {"head":"head", "checks":["ok"]}
    assert notice(t)["delivery"][0]["checks"] == ["ok"]
    t.manifest_ref = "replacement"
    assert notice(t)["id"] != first["id"]
    t.phase = Phase.COMPLETED
    t.cleanup_due = "close"
    assert notice(t) is None
    t.cleanup_due = ""
    assert notice(t)["event"] == "completed"


@pytest.mark.asyncio
async def test_channel_configuration_and_service_failure(tmp_path, monkeypatch, capsys):
    for invalid in [{"bad*": {"command":["cmd"]}}, {"a":{"command":[]}},
                    {"a":{"command":["cmd"],"review":["acceptance"]}}, {"a":{"command":["cmd"],"retries":-1}}]:
        with pytest.raises(ValueError):
            channels(invalid)
    path = tmp_path / "SERVICE.md"
    path.write_text("---\nnotifications:\n  a:\n    command: [test]\n    service: [failure]\n---")
    async def send(self, batch):
        return {batch[0]["id"]: batch[0]["event"]}
    monkeypatch.setattr(Channel,"send",send)
    monkeypatch.setenv("SERVICE_RESULT","success")
    await run(parse_args([str(path), "--notify-service-failure"]))
    assert not capsys.readouterr().out
    monkeypatch.setenv("SERVICE_RESULT","timeout")
    monkeypatch.setenv("INVOCATION_ID","invocation")
    await run(parse_args([str(path), "--notify-service-failure"]))
    assert json.loads(capsys.readouterr().out)["receipt"] == "failure"


@pytest.mark.asyncio
async def test_codex_reconnect_does_not_duplicate_desktop_turn(tmp_path, monkeypatch):
    client = SimpleNamespace(rpc=AsyncMock())
    old = dict(id="turn", status="interrupted", items=[dict(type="userMessage",clientId="symphony:x")])
    done = dict(old, status="completed", items=old["items"]+[dict(type="agentMessage", text="delivered")])
    identity = {"thread":{"id":"t","cwd":str(tmp_path)}}
    client.rpc.side_effect = [identity, {"data":[]}, {"data":[old]}, identity, {"data":[]}, {"data":[done]}]
    monkeypatch.setattr(asyncio,"sleep",AsyncMock())
    assert await deliver(client, "t", [{"id":"x"}],tmp_path,"notify") == {"x":"turn"}
    assert all(c.args[0] != "thread/queue/add" for c in client.rpc.call_args_list)


@pytest.mark.asyncio
async def test_work_warning_crosses_once_while_running_and_survives_restart(tmp_path):
    t = task()
    t.clock_at, t.charging, t.budget_ms = 10, True, 100
    runtime = scheduler(tmp_path, t)
    runtime.notifications.routes["center"].work.append("budget_warning")
    runtime.schedule(109)
    assert not Journal.notification_status(runtime.journal.path)
    runtime.schedule(110)
    reopened = scheduler(tmp_path)
    channel = reopened.notifications.routes["center"]
    channel.work.append("budget_warning")
    reopened.schedule(120)
    current = reopened.journal.get(t.ref)
    assert current.phase == Phase.RUNNING and current.used_ms == 110 and not current.restrictions
    calls, _ = reopened.journal.notification_batch("center", 130)
    call, = calls
    item = reopened.notifications.current_or_skip(channel, call)
    assert item["event"] == "budget_warning" and item["url"] == t.observation.url
    assert (item["used_ms"], item["budget_ms"]) == (100, 100)
    await reopened.notifications.dispatch("center", calls)
    reopened.schedule(200)
    entry, = Journal.notification_status(runtime.journal.path)
    assert entry["status"] == "done" and entry["tries"] == 1
    assert reopened.journal.get(t.ref).version == current.version
    raised = reopened.journal.get(t.ref)
    raised.budget_ms = 300
    raised.version += 1
    with reopened.journal.transaction() as db:
        reopened.journal.save_snapshot(db, raised, "threshold-raised", raised.clock_at)
    tasks, actions, warned = Journal.status_snapshot(reopened.journal.path)
    service = SimpleNamespace(workflows=lambda: [("repo", None, None, None, {})])
    row, = status(tasks, "", service, actions=actions, warned=warned)["tasks"]
    assert row["budget_warned"] and row["used_ms"] < row["budget_ms"]
    reopened.schedule(320)
    assert Journal.notification_status(runtime.journal.path) == [entry]


@pytest.mark.asyncio
async def test_warning_and_failure_can_share_a_transition(tmp_path):
    t = task()
    t.clock_at, t.charging, t.budget_ms = 100, True, 2
    runtime = scheduler(tmp_path, t)
    channel = runtime.notifications.routes["center"]
    channel.work.append("budget_warning")
    submit(runtime, t, EventKind.ERROR, {"reason": "unrelated failure"})
    submit(runtime, t, EventKind.STOPPED, seq=2)
    calls, _ = runtime.journal.notification_batch("center", 130)
    events = [runtime.notifications.current_or_skip(channel, call)["event"] for call in calls]
    assert sorted(events) == ["budget_warning", "failure"]
    assert runtime.journal.get(t.ref).phase == Phase.FAILED
