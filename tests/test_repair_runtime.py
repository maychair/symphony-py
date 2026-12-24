import json
from types import SimpleNamespace

import httpx
import pytest

from symphony.domain import (
    Agreement, Attempt, EventKind, Observation, Phase, Policy, SourceRef, Task, TaskEvent, TaskKind, TaskRef, Transition, digest,
)
from symphony.journal import Journal
from symphony.platform import StateCallback, TaskPlatform, invocation, now_ms
from symphony.runtime import Runtime
from symphony.tracker.forges import GitLabPlatform
from symphony.webhooks import webhook_app


class Platform(TaskPlatform):
    def __init__(self):
        super().__init__("repo", "20", Policy(versioned=False))
        self.records = {}

    @property
    def native_scope(self):
        return "fixture", self.scope

    async def listen(self, cursor, emit):
        raise AssertionError("The fixture receives targeted reads")

    async def read(self, ref):
        self.check_scope(ref)
        return self.records[ref.key]

    def state_callbacks(self):
        return {}

    async def readback(self, call):
        raise AssertionError("Unexpected effect readback")

    event_driven = True
    provider = "gitlab"
    secret = "fixture-secret"

    def hint(self, payload, event):
        assert event == "Issue Hook"
        return [source("1")] if self.records else []


def source(key):
    return SourceRef(platform_id="repo", scope="20", kind="issue", key=key)


def scheduler(tmp_path, **registration):
    platform = Platform()
    runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"))
    runtime.register_platform(platform, 4, SimpleNamespace(actions=lambda change: []), **registration)
    return runtime, platform


def issue(platform, *, key, state="todo", labels=(), routed=True):
    obs = Observation(source=source(key), title="Issue " + key, native_state=state,
                      routed=routed, board_member=True,
                      assignees=["owner"], source_data={"labels": ["symphony:todo", *labels],
                                                       "native_state": state, "blocked": False})
    platform.records[key] = obs
    return obs


def attempt(ident, *, backend="fixture", host="local", stopped=False, thread="", tokens=None):
    return Attempt(id=ident, owner=ident, generation=1, input_version="input", role="work",
                   backend=backend, host=host, stopped=stopped, thread=thread, tokens=tokens or {},
                   stop_evidence="verified" if stopped else "")


def seed(runtime, obs, *, previous=None, phase=Phase.READY):
    task = Task(ref=TaskRef(source=obs.source), observation=obs, phase=phase, attempt=previous,
                started=bool(previous), generation=previous.generation if previous else 0)
    with runtime.journal.transaction() as db:
        runtime.journal.save_snapshot(db, task, "seed", 1)
    return task.ref


@pytest.mark.asyncio
async def test_direct_webhook_authenticates_and_deduplicates(tmp_path):
    runtime, platform = scheduler(tmp_path)
    transport = httpx.ASGITransport(app=webhook_app(runtime))
    headers = {"X-Gitlab-Event": "Issue Hook", "X-Gitlab-Event-UUID": "same"}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        route = "/api/v1/webhooks/gitlab"
        body = {"project": {"id": 20}, "object_kind": "issue"}
        response = await client.post(route, json=body, headers=headers)
        assert (response.status_code, response.json()) == (403, {"error": {"code": "event_authentication_failed", "message": "event authentication failed"}})
        headers["X-Gitlab-Token"] = platform.secret
        response = await client.post(route, json=body, headers=headers)
        assert (response.status_code, response.json()) == (202, {"accepted": False, "ignored": True})
        issue(platform, key="1")
        for _ in range(2):
            response = await client.post(route, json=body, headers=headers)
            assert response.status_code == 202
            assert response.json()["targets"] == [source("1").model_dump()]

    hint, = runtime.journal.pending_hints(platform.platform_id, 10**15)
    assert hint["generation"] == 1
    delivery, = runtime.journal.lookup("SELECT id FROM deliveries")
    assert delivery["id"] == "same"


@pytest.mark.asyncio
async def test_admission_checks_the_fresh_state_against_its_limit(tmp_path):
    runtime, platform = scheduler(tmp_path, state_slots={"TOdO": 1})
    active_obs = issue(platform, key="1", state="todo")
    stale_obs = issue(platform, key="2", state="progress")
    other_obs = issue(platform, key="3", state="other")
    seed(runtime, active_obs, previous=attempt("existing"), phase=Phase.RUNNING)
    saturated = seed(runtime, stale_obs)
    allowed = seed(runtime, other_obs)
    issue(platform, key="2", state="todo")

    await runtime._admit(platform.platform_id)

    assert runtime.journal.get(saturated).attempt is None
    assert runtime.journal.get(saturated).observation == platform.records["2"]
    assert runtime.journal.get(allowed).attempt is not None


def test_legacy_omp_counters_stay_bound_to_attempt_after_resave(tmp_path):
    runtime, platform = scheduler(tmp_path)
    ref = seed(runtime, issue(platform, key="1"))
    task = runtime.journal.get(ref)

    def entry(ident, backend, count, marker):
        att = attempt(ident, backend=backend, thread="reused-session", tokens={"inputTokens": count}).model_dump()
        if marker is None:
            att.pop("attempt_token_counts")
        else:
            att["attempt_token_counts"] = marker
        return att

    old = entry("first", "omp", 5, None)
    assert Attempt.model_validate(old).model_dump()["attempt_token_counts"] is True
    with runtime.journal.transaction() as db:
        for version, att in enumerate((old, entry("first", "omp", 7, False),
                                       entry("second", "omp", 11, True),
                                       entry("first", "codex", 3, False),
                                       entry("second", "codex", 4, False)), 2):
            body = json.dumps({**task.model_dump(mode="json"), "attempt": att})
            db.execute("INSERT INTO history VALUES(?,?,?,?,?)", (ref.key, version, str(version), version, body))

    saved = Journal(runtime.journal.path).lookup("SELECT body FROM history WHERE version >= 2 ORDER BY version")
    attempts = [Task.model_validate_json(row[0]).attempt for row in saved]
    assert [a.tokens["inputTokens"] for a in attempts] == [5, 7, 11, 3, 4]
    assert [a.attempt_token_counts for a in attempts] == [True, True, True, False, False]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", [TaskKind.WORK, TaskKind.REVIEW])
async def test_native_publication_recovers_without_reposting_after_lost_receipt(tmp_path, kind):
    platform = GitLabPlatform(
        "repo", "20", Policy(versioned=False, review_enabled=True),
        host="example.test", slug="group/repo", api=None,
        provider={"review_lane": {"reviewer_id": 7}, "delivery_publisher": 7},
        interval_ms=100, web_base="https://example.test/group/repo", instructions="checks",
    )
    ref = platform.source("mr" if kind == TaskKind.REVIEW else "issue", "1")
    task_ref = TaskRef(source=ref, kind=kind)
    marker = "<!-- pinned review -->"
    body = "An artifact" + ("\n\n" + marker if kind == TaskKind.REVIEW else "")
    observation = Observation(source=ref, assigned_review=True, review_marker=marker, review_revision="input")
    task = Task(ref=task_ref, observation=observation, phase=Phase.RUNNING, attempt=attempt("owner"),
                publication={"key": "artifact", "kind": "report", "body": body}, started=True, version=1)
    notes = []
    url = platform.url(ref) + "#note_1"

    async def read_tasks(source):
        assert source == ref
        return [(task_ref, observation)]

    async def read_notes(source):
        assert source == ref
        return notes

    async def write_note(source, text, discussion):
        assert source == ref and not discussion
        assert not notes
        at = "2026-12-01T12:00:00Z"
        notes.append({"id": 1, "url": url, "body": text, "author": {"id": 7}, "created_at": at, "updated_at": at})
        raise OSError("connection lost after native write")

    platform.read_tasks, platform.notes, platform.add_note = read_tasks, read_notes, write_note
    path = tmp_path / "tasks.sqlite3"
    runtime = Runtime(Journal(path))
    executor = SimpleNamespace(actions=lambda change: [])
    runtime.register_platform(platform, 1, executor)
    with runtime.journal.transaction() as db:
        runtime.journal.save_snapshot(db, task, "seed", 1)
    change = Transition(
        before=task.model_copy(update={"publication": None}), after=task, changed=["publication"],
        event=TaskEvent(task=task_ref, kind=EventKind.PUBLICATION, id="publish", at=1),
    )
    call = invocation(change, "repo", "publish_artifact", "artifact")
    with runtime.journal.transaction() as db:
        db.execute("INSERT INTO outbox(id,task,version,body) VALUES(?,?,?,?)",
                   (call.id, task_ref.key, task.version, call.model_dump_json()))
    await runtime.dispatch(*runtime.journal.next_call(0))
    assert runtime.journal.lookup("SELECT status FROM outbox")[0][0] == "uncertain"

    restarted = Runtime(Journal(path))
    restarted.register_platform(platform, 1, executor)
    await restarted.dispatch(*restarted.journal.next_call(10**15))
    row, = restarted.journal.lookup("SELECT status,receipt FROM outbox")
    assert row["status"] == "done"
    assert json.loads(row["receipt"])["native_ref"] == url
    assert [note["body"] for note in notes] == [body]


def test_current_and_retained_observations_decode_the_same_atomic_read():
    from symphony.domain import Decision, digest
    from symphony.platform import observation_event

    ref = TaskRef(source=source("1"))
    before = Observation(source=ref.source, title="Before")
    after = before.model_copy(update={
        "title": "After",
        "routed": True,
        "decisions": [Decision(ref="reply", action="reply", at=1, actor="owner")],
    })
    event = observation_event(ref, after, before, "scan:1")
    assert event.kind == EventKind.REPLY_RECORDED and event.actor == "owner" and event.evidence == "reply"

    retained_data = after.model_dump(mode="json")
    retained = event.model_copy(update={
        "baseline_revision": digest(before),
        "changes": {group: {field: retained_data.pop(field)} for group, field in (
            ("readiness", "routed"), ("attributes", "title"), ("replies", "decisions"),
        )},
        "data": retained_data,
    })
    for encoded in (event, retained):
        decoded = TaskEvent.model_validate_json(encoded.model_dump_json())
        assert decoded.native_observation() == after
        assert decoded.native_observation(before) == after


@pytest.mark.asyncio
async def test_targeted_observation_enqueues_external_readiness_callback(tmp_path):
    async def watch_readiness(call):
        raise AssertionError("The callback should only be enqueued by reduction")

    class Observer(Platform):
        def state_callbacks(self):
            callback = StateCallback("watch_readiness", lambda t: "readiness" in t.event.changes, watch_readiness)
            return {phase: [callback] for phase in Phase}

    platform = Observer()
    runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"))
    runtime.register_platform(platform, 1, SimpleNamespace(actions=lambda change: []))
    before = issue(platform, key="1", state="opened", routed=False)
    ref = seed(runtime, before, phase=Phase.PENDING)
    after = issue(platform, key="1", state="todo")

    await runtime.accept(platform, await platform.read_events(ref.source, "scan:1"), None)
    runtime.reduce()

    assert runtime.journal.get(ref).observation == after
    scheduled = runtime.journal.next_call(10**15)
    assert scheduled is not None
    call, _ = scheduled
    assert call.name == "watch_readiness"
    assert call.transition.event.kind == EventKind.READINESS_CHANGED
    assert call.transition.event.changes == {"readiness": {"routed": True}, "attributes": {
        "native_state": "todo", "source_data": after.source_data,
    }}


@pytest.mark.asyncio
async def test_retired_comment_classifier_work_does_not_block_journal(tmp_path):
    runtime, platform = scheduler(tmp_path)
    ref = seed(runtime, issue(platform, key="1"))
    task = runtime.journal.get(ref)
    old_event = TaskEvent(task=ref, kind="comment_judged", id="old-result", at=1)
    call = invocation(Transition(before=task, after=task, event=old_event, changed=[]), "@judge", "judge_comment", "note")
    with runtime.journal.transaction() as db:
        db.execute("INSERT INTO outbox(id,task,version,body,status) VALUES(?,?,?,?,'sending')",
                   (call.id, ref.key, task.version, call.model_dump_json()))
    runtime.journal.ingest(platform.platform_id, [old_event])
    runtime.journal.recover()
    runtime.reduce()
    await runtime.dispatch(*runtime.journal.next_call(10**15))

    assert runtime.journal.get(ref) == task
    assert runtime.journal.lookup("SELECT status FROM outbox")[0]["status"] == "obsolete"


@pytest.mark.asyncio
@pytest.mark.parametrize("prebound", [False, True], ids=["unbound", "bound"])
async def test_reopened_waiting_question_notifies_once(tmp_path, monkeypatch, prebound):
    platform = GitLabPlatform(
        "repo", "20", Policy(versioned=True), host="gitlab.test", slug="team/repo", api=None,
        provider={}, interval_ms=100, web_base="https://gitlab.test/team/repo", instructions="",
    )
    source_ref = platform.source("issue", "42")
    ref = TaskRef(source=source_ref)
    url = platform.url(source_ref)
    agreement = Agreement(ref="fixed", source_version="old", authorizer="7", acceptor="7", type="research",
                          criteria=["A"], deliverables=[{"id": "r", "kind": "report", "criteria": ["A"]}])
    observation = Observation(source=source_ref, agreement=agreement, native_state="opened", routed=True,
                              assignees=["7"], source_data={"labels": ["symphony:blocked"]})
    notes = []

    async def read(target, **_):
        assert target == source_ref
        return observation

    async def list_notes(_):
        return notes

    async def post(target, body, discussion):
        assert target == source_ref and not discussion
        notes.append({"id": 1, "body": body, "url": url + "#note_1", "author": {"id": 7},
                      "created_at": "2026-01-01T00:00:00Z"})

    async def native_object(target):
        assert target == source_ref
        return {"state": observation.native_state}

    monkeypatch.setattr(platform, "read", read)
    monkeypatch.setattr(platform, "object", native_object)
    monkeypatch.setattr(platform, "notes", list_notes)
    monkeypatch.setattr(platform, "add_note", post)

    def open_runtime(*, shadow=False):
        runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"), shadow=shadow)
        runtime.register_platform(platform, 1, SimpleNamespace(actions=lambda _: []))
        runtime.journal.recover()
        return runtime

    async def observe(runtime, serial):
        await runtime.accept(platform, await platform.read_events(source_ref, serial), None)
        runtime.reduce()

    def record(runtime, kind, data, evidence=""):
        runtime.internal(TaskEvent(task=ref, kind=kind, id=kind.value, at=now_ms(), data=data, evidence=evidence,
                                   owner="owner", attempt_id="work", source_version=digest(observation)))
        runtime.reduce()

    # Create the persisted state through the normal event path with effects disabled.
    runtime = open_runtime(shadow=True)
    await observe(runtime, "initial")
    task = runtime.journal.get(ref)
    assert task.phase == Phase.READY
    record(runtime, EventKind.CLAIM, {"version": task.version, "host": "local"})
    record(runtime, EventKind.HANDOFF, {"id": "old-question", "kind": "decision", "message": "Which option?"})
    record(runtime, EventKind.STOPPED, {}, "idle")
    if prebound:
        record(runtime, EventKind.RECEIPT, {"action": "request_input", "question": "old-question", "posted_at": 1},
               url + "#note_0")
    waiting = runtime.journal.get(ref)
    assert waiting.stopped and waiting.phase == Phase.WAITING_INPUT

    runtime = open_runtime()
    await observe(runtime, "first")
    assert runtime.journal.get(ref) == waiting
    queued = runtime.journal.next_call(10**15)
    if prebound:
        assert queued is None
    else:
        assert queued is not None and queued[0].name == "request_input"
        observation = observation.model_copy(update={"title": "While sending"})
        await observe(runtime, "while-sending")
        await runtime.dispatch(*queued)
        assert [note["url"] for note in notes] == [url + "#note_1"]
        stored = runtime.journal.callback_for_target(ref, "old-question", "request_input")
        assert stored["status"] == "done" and json.loads(stored["receipt"])["native_ref"] == url + "#note_1"

    for serial in ("repeat", "reopened"):
        if serial == "reopened":
            runtime = open_runtime()
        observation = observation.model_copy(update={"title": serial})
        await observe(runtime, serial)
        assert runtime.journal.next_call(10**15) is None
        task = runtime.journal.get(ref)
        assert task.question["notice_ref"] == url + ("#note_0" if prebound else "#note_1")
        assert len(notes) == (0 if prebound else 1)
    rows = runtime.journal.lookup("SELECT status FROM outbox WHERE json_extract(body,'$.name')='request_input'")
    assert [row["status"] for row in rows] == ([] if prebound else ["done"])
