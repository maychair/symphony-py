"""Codex desktop work may outlive the reason for notifying the user."""
import asyncio
import json

import pytest

from symphony.codex_notification import deliver
from symphony.domain import Phase
from symphony.notifications import notice
from test_notifications import scheduler, task


def stopped(key, phase=Phase.FAILED):
    t = task(key=key)
    t.attempt.stopped = True
    t.phase = phase
    if phase == Phase.WAITING_INPUT:
        t.question = {"kind": "decision", "message": "which version?", "id": "q1"}
    else:
        t.last_error = "checkout failed"
    return t


def change(journal, t, phase):
    t.version += 1
    t.phase = phase
    t.question = None
    t.attempt.stopped = phase != Phase.RUNNING
    t.generation += 1
    with journal.transaction() as db:
        journal.save_snapshot(db, t, "change", 101)


class Desktop:
    def __init__(self, cwd, status="completed"):
        self.cwd = cwd
        self.turns = [dict(status=status, items=[], completedAt=None)]
        self.queue = []
        self.added = []
        self.deleted = []

    async def rpc(self, method, params):
        assert params["threadId"] == "center"
        if method == "thread/read":
            return {"thread": {"id": "center", "cwd": str(self.cwd), "status": {"type": "notLoaded"}}}
        if method == "thread/queue/list":
            return {"data": self.queue.copy()}
        if method == "thread/turns/list":
            return {"data": self.turns.copy()}
        if method == "thread/queue/add":
            row = dict(params, id=f"submission-{len(self.added)}")
            self.added.append(row)
            self.queue.append(row)
            return {"queuedSubmission": row}
        if method == "thread/queue/delete":
            self.deleted.append(params["queuedSubmissionId"])
            self.queue = [x for x in self.queue if x["id"] != params["queuedSubmissionId"]]
            return {"deleted": True}
        pytest.fail(f"unexpected {method}")

    def complete(self):
        self.turns[0]["status"] = "completed"
        for entry in self.queue:
            self.turns.insert(0, dict(id="reply", status="completed", items=[
                dict(type="userMessage", clientId=entry["clientUserMessageId"]),
                dict(type="agentMessage", text="received")]))
        self.queue.clear()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["inProgress", "interrupted"])
@pytest.mark.parametrize("phase", [Phase.FAILED, Phase.WAITING_INPUT])
async def test_busy_desktop_does_not_queue_superseded_work(tmp_path, monkeypatch, status, phase):
    t = stopped("14", phase)
    rt = scheduler(tmp_path, t)
    desktop = Desktop(tmp_path, status)
    event = notice(t)

    async def resume(_):
        assert not desktop.added, "obsolete alert escaped into the busy desktop queue"
        change(rt.journal, t, Phase.RUNNING)
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", resume)
    assert await deliver(desktop, "center", [event], tmp_path, "rules", state_dir=tmp_path) == {}
    assert not desktop.added


@pytest.mark.asyncio
async def test_mixed_batch_keeps_actual_receipts_on_last_try(tmp_path, monkeypatch):
    from symphony.notifications import Channel
    from test_notifications import handoff

    original, valid, missing = (task(key=k) for k in ("14", "221", "234"))
    rt = scheduler(tmp_path, original, valid, missing, retries=0)
    for t in (original, valid, missing):
        handoff(rt, t)
    calls, _ = rt.journal.notification_batch("center", 0)

    async def send(self, items, **kwargs):
        change(rt.journal, rt.journal.get(original.ref), Phase.RUNNING)
        return {item["id"]: "real-delivery" for item in items if item["url"] == valid.observation.url}

    monkeypatch.setattr(Channel, "send", send)
    await rt.notifications.dispatch("center", calls)
    states = {row["url"]: (row["status"], row["receipt"]) for row in
              rt.journal.notification_status(rt.journal.path)}
    assert states == {original.observation.url: ("obsolete", None),
                      valid.observation.url: ("done", "real-delivery"),
                      missing.observation.url: ("blocked", None)}


@pytest.mark.asyncio
async def test_real_transient_channel_can_report_only_actual_receipts():
    import sys
    from symphony.notifications import Channel

    channel = Channel(command=[sys.executable, "-c", """print('{"new":"receipt"}')"""])
    assert await channel.send([{"id": "old"}, {"id": "new"}]) == {"new": "receipt"}


@pytest.mark.asyncio
async def test_expired_queued_batch_preserves_user_and_rebuilds_live(tmp_path, monkeypatch):
    former, valid = stopped("14"), stopped("221")
    rt = scheduler(tmp_path, former, valid)
    events = [notice(former), notice(valid)]
    desktop = Desktop(tmp_path)
    marker = "symphony:" + ",".join(e["id"] for e in events)
    desktop.queue = [{"id": "mixed", "clientUserMessageId": marker},
                     {"id": "user", "clientUserMessageId": "user-message"}]
    change(rt.journal, former, Phase.RUNNING)

    async def consume(_):
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", consume)
    outcome = await deliver(desktop, "center", events, tmp_path, "rules", state_dir=tmp_path)
    assert desktop.deleted == ["mixed"]
    assert [r["clientUserMessageId"] for r in desktop.added] == ["symphony:" + events[1]["id"]]
    assert outcome == {events[1]["id"]: "reply"}


@pytest.mark.asyncio
async def test_active_replacement_failure_only(tmp_path, monkeypatch):
    t = stopped("14")
    rt = scheduler(tmp_path, t)
    original = notice(t)
    change(rt.journal, t, Phase.RUNNING)
    change(rt.journal, t, Phase.FAILED)
    new = notice(t)
    assert original["id"] != new["id"]
    desktop = Desktop(tmp_path, "interrupted")

    async def consume(_):
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", consume)
    outcome = await deliver(desktop, "center", [original, new], tmp_path, "rules", state_dir=tmp_path)
    assert [r["clientUserMessageId"] for r in desktop.added] == ["symphony:" + new["id"]]
    assert outcome == {new["id"]: "reply"}


@pytest.mark.asyncio
async def test_channel_busy_does_not_spend_failure_retries(tmp_path, monkeypatch):
    from symphony.notifications import Channel, ChannelBusy
    from test_notifications import handoff

    t = task()
    rt = scheduler(tmp_path, t, retries=0)
    handoff(rt, t)
    calls, _ = rt.journal.notification_batch("center", 0)
    attempts = []

    async def occupied(self, items, **kwargs):
        attempts.append(items[0]["id"])
        if len(attempts) == 1:
            raise ChannelBusy
        return {items[0]["id"]: "real-turn"}

    async def tick(_):
        pass

    monkeypatch.setattr(Channel, "send", occupied)
    monkeypatch.setattr(asyncio, "sleep", tick)
    await rt.notifications.dispatch("center", calls)
    row, = rt.journal.notification_status(rt.journal.path)
    assert (row["status"], row["receipt"], row["tries"]) == ("done", "real-turn", 1)


@pytest.mark.asyncio
async def test_desktop_busy_is_bounded(tmp_path, monkeypatch):
    from symphony.notifications import ChannelBusy
    t = stopped("14")
    scheduler(tmp_path, t)
    desktop = Desktop(tmp_path, "interrupted")

    async def tick(_):
        pass

    monkeypatch.setattr(asyncio, "sleep", tick)
    with pytest.raises(ChannelBusy):
        await deliver(desktop, "center", [notice(t)], tmp_path, "rules", state_dir=tmp_path)
    assert not desktop.added


@pytest.mark.asyncio
async def test_managed_review_evidence_reaches_work_channel(tmp_path, monkeypatch):
    from symphony.domain import Delivery, EventKind
    from test_notifications import submit

    t = task("review")
    issue = task()
    issue.manifest = [Delivery(id="m", kind="mr", version="head", url=t.observation.url, criteria=[])]
    rt = scheduler(tmp_path, t, issue)
    submit(rt, t, EventKind.SUBMITTED, {"status": "needs_input", "missing": ["logs"]})
    submit(rt, t, EventKind.STOPPED, seq=2)
    event = rt.notifications.resolve(rt.journal.get(t.ref))
    desktop = Desktop(tmp_path)

    async def tick(_):
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", tick)
    assert event["kind"] == "work" and event["event"] == "blocked"
    assert await deliver(desktop, "center", [event], tmp_path, "rules", state_dir=tmp_path) == {
        event["id"]: "reply"}


@pytest.mark.asyncio
async def test_idle_desktop_reconnect_removes_already_obsolete_sibling(tmp_path, monkeypatch):
    from test_notifications import handoff
    a, b = task(key="14"), task(key="221")
    rt = scheduler(tmp_path, a, b)
    for t in (a, b):
        handoff(rt, t)
    first, second = rt.journal.notification_batch("center", 0)[0]
    change(rt.journal, rt.journal.get(a.ref), Phase.RUNNING)
    rt.journal.skip_call(first, "superseded")
    desktop = Desktop(tmp_path)
    marker = "symphony:" + first.target + "," + second.target
    desktop.queue.append({"id": "previous", "clientUserMessageId": marker})

    async def consume(_):
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", consume)
    event = notice(rt.journal.get(b.ref))
    result = await deliver(desktop, "center", [event], tmp_path, "rules", state_dir=tmp_path, channel="center")
    assert desktop.deleted == ["previous"]
    assert result == {second.target: "reply"}
    assert [r["clientUserMessageId"] for r in desktop.added] == ["symphony:" + second.target]


@pytest.mark.asyncio
async def test_unclaimed_alert_is_retracted_before_retry(tmp_path, monkeypatch):
    from symphony.notifications import ChannelBusy
    t = stopped("14")
    scheduler(tmp_path, t)
    desktop = Desktop(tmp_path)

    async def occupied(_):
        desktop.turns[0].update(status="inProgress")

    monkeypatch.setattr(asyncio, "sleep", occupied)
    with pytest.raises(ChannelBusy):
        await deliver(desktop, "center", [notice(t)], tmp_path, "rules", state_dir=tmp_path)
    assert desktop.deleted == ["submission-0"]
    assert not desktop.queue


@pytest.mark.asyncio
async def test_nontransient_service_event_needs_no_journal(tmp_path, monkeypatch):
    event = dict(id="system", kind="service", event="failure")
    desktop = Desktop(tmp_path, "inProgress")
    desktop.queue.append({"id": "other", "clientUserMessageId": "symphony:previous"})

    async def consume(_):
        assert len(desktop.added) == 1
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", consume)
    assert await deliver(desktop, "center", [event], tmp_path, "rules", state_dir=tmp_path) == {
        "system": "reply"}
    assert not desktop.deleted


@pytest.mark.asyncio
async def test_busy_budget_and_revalidation(tmp_path, monkeypatch):
    from symphony.notifications import Channel, ChannelBusy
    from test_notifications import handoff

    a, b = task(key="14"), task(key="221")
    rt = scheduler(tmp_path, a, b)
    for t in (a, b):
        handoff(rt, t)
    calls, _ = rt.journal.notification_batch("center", 0)
    route = rt.notifications.routes["center"]
    rt.notifications.routes["center"] = route.model_copy(update={"busy_retries": 1})
    batches = []

    async def occupied(self, items, **kwargs):
        batches.append([item["id"] for item in items])
        raise ChannelBusy

    async def tick(_):
        change(rt.journal, rt.journal.get(a.ref), Phase.RUNNING)

    monkeypatch.setattr(Channel, "send", occupied)
    monkeypatch.setattr(asyncio, "sleep", tick)
    await rt.notifications.dispatch("center", calls)
    assert batches == [[c.target for c in calls], [calls[1].target]]
    latest = {r["url"]: r["status"] for r in rt.journal.notification_status(rt.journal.path)}
    assert latest == {a.observation.url:"obsolete", b.observation.url:"blocked"}


@pytest.mark.asyncio
async def test_busy_reconnect_accounts_for_seen_and_prequeued(tmp_path, monkeypatch):
    from symphony.notifications import ChannelBusy

    done, late = stopped("14"), stopped("221")
    scheduler(tmp_path, done, late)
    events = [notice(done), notice(late)]
    desktop = Desktop(tmp_path, "inProgress")
    desktop.turns.append(dict(id="ack", status="completed", items=[
        dict(type="userMessage", clientId="symphony:" + events[0]["id"]),
        dict(type="agentMessage", text="confirmed")]))
    desktop.queue = [{"id":"before-restart", "clientUserMessageId":"symphony:" + events[1]["id"]},
                     {"id":"draft", "clientUserMessageId":"from-user"}]

    async def tick(_):
        pass

    monkeypatch.setattr(asyncio, "sleep", tick)
    with pytest.raises(ChannelBusy) as exc:
        await deliver(desktop, "center", events, tmp_path, "rules", state_dir=tmp_path)
    assert exc.value.receipts == {events[0]["id"]: "ack"}
    assert desktop.deleted == ["before-restart"]
    assert not desktop.added


@pytest.mark.asyncio
async def test_busy_parent_keeps_prior_receipts(tmp_path, monkeypatch):
    from symphony.notifications import Channel, ChannelBusy
    from test_notifications import handoff

    a, b = task(key="14"), task(key="221")
    rt = scheduler(tmp_path, a, b, retries=0)
    for t in (a, b):
        handoff(rt, t)
    calls, _ = rt.journal.notification_batch("center", 0)
    batches = []

    async def occupied(self, items, **kwargs):
        batches.append([item["id"] for item in items])
        if len(batches) == 1:
            raise ChannelBusy({calls[0].target: "early"})
        return {calls[1].target: "late"}

    async def tick(_):
        pass

    monkeypatch.setattr(Channel, "send", occupied)
    monkeypatch.setattr(asyncio, "sleep", tick)
    await rt.notifications.dispatch("center", calls)
    assert batches == [[c.target for c in calls], [calls[1].target]]
    rows = rt.journal.notification_status(rt.journal.path)
    assert {r["receipt"] for r in rows} == {"early", "late"}


@pytest.mark.asyncio
async def test_rebuilt_queue_keeps_cards_and_legacy_questions(tmp_path, monkeypatch):
    from symphony.handoff import card

    decision = dict(kind="decision", decision_point="Which route?", why_escalated="Scope",
                    options=[dict(label="Keep", impact="Wait", recommended=True),
                             dict(label="Replace", impact="Migrate", recommended=False)],
                    acceptance_impact=dict(changes_acceptance=True, detail="Different target"))
    blocked = dict(kind="blocked", missing_condition="Access", verified_so_far="Built",
                   resume_trigger="Permission granted")
    first, second, legacy = [stopped(str(i), Phase.WAITING_INPUT) for i in range(1, 4)]
    expired = notice(first)
    first.question = dict(card(decision), id="new")
    second.question = dict(card(blocked), id="blocked")
    rt = scheduler(tmp_path, first, second, legacy)
    live = [notice(t) for t in (first, second, legacy)]
    desktop = Desktop(tmp_path)
    events = [expired, *live]
    desktop.queue = [dict(id="mixed", clientUserMessageId="symphony:" + ",".join(e["id"] for e in events))]

    async def consume(_):
        desktop.complete()

    monkeypatch.setattr(asyncio, "sleep", consume)
    receipts = await deliver(desktop, "center", events, tmp_path, "rules", state_dir=tmp_path)
    assert desktop.deleted == ["mixed"]
    assert receipts == {e["id"]: "reply" for e in live}
    submission, = desktop.added
    payload = json.loads(submission["input"][0]["text"].split("本批任务数据\n\n", 1)[1])
    assert payload == [{k: v for k, v in e.items() if k != "id"} for e in live]
    for item, fields in zip(payload[:2], (decision, blocked), strict=True):
        assert item["event"] == fields["kind"]
        for key in fields.keys() - {"kind"}:
            assert item[key] == fields[key]
    assert payload[2]["question"] == "which version?" and "options" not in payload[2]
