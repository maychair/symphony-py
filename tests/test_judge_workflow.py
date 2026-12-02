import json
from types import SimpleNamespace

import pytest

from symphony.domain import EventKind, Phase, Policy, Receipt, TaskEvent, TaskRef
from symphony.journal import Journal
from symphony.judge import JudgeError
from symphony.platform import now_ms
from symphony.runtime import Runtime
from symphony.tracker.decisions import draft_contract, trailer
from symphony.tracker.forges import GitHubPlatform


def note(number, text, at, *, actor=20, updated=None):
    return {"id": number, "body": text, "author": {"id": actor}, "created_at": at,
            "updated_at": at if updated is None else updated,
            "url": f"https://github.com/example/fixture/issues/1#issuecomment-{number}"}


class Issue(GitHubPlatform):
    def __init__(self, mode):
        super().__init__("repo", "1", Policy(assignee="owner"), host="github.com", slug="example/fixture",
                         api=None, provider={"routing_labels": []}, interval_ms=1000,
                         web_base="https://github.com/example/fixture", instructions="")
        self.judge_mode = mode
        self.ref = self.source("issue", "1")
        self.description = "Original criteria"
        self.state = "open"
        self.owner = "20"
        self.comments = []
        self.authorize(1, 100)

    def authorize(self, number, at):
        contract = draft_contract(self.description, [], self.owner)
        self.comments.append(note(number, trailer("workflow", {"action": "authorize", "data": contract}),
                                  at, actor=int(self.owner)))

    async def object(self, ref):
        return {"title": "Synthetic Issue", "description": self.description, "state": self.state,
                "url": self.url(ref), "assignees": [self.owner], "owner_login": "owner", "labels": []}

    async def notes(self, ref):
        return self.comments[:]

    async def issue_body_since(self, ref, issue, notes):
        return 1

    async def labels(self, ref):
        return []


class Classifier:
    def __init__(self, mode, verdict):
        self.config = SimpleNamespace(model="fixture", mode=mode)
        self.verdict = verdict
        self.calls = []
        self.during_request = None

    async def classify(self, comment, question):
        self.calls.append((comment, question))
        if self.during_request:
            self.during_request()
        if isinstance(self.verdict, Exception):
            raise self.verdict
        return self.verdict


def setup(tmp_path, mode="active", verdict="pause"):
    source = Issue(mode)
    judge = Classifier(mode, verdict)
    runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"), judge=judge if mode else None)
    runtime.register_platform(source, 1, SimpleNamespace(actions=lambda _: []))
    return runtime, source, TaskRef(source=source.ref), judge


async def observe(runtime, issue, serial):
    await runtime.accept(issue, await issue.read_events(issue.ref, serial), None)
    runtime.reduce()


def next_judge(runtime):
    # Other platform callbacks are outside the fixture's scope.
    while call := runtime.journal.next_call(now_ms()):
        if call[0].name == "judge_comment":
            return call
        runtime.journal.finish_call(call[0], Receipt(native_ref="fixture", version="1"))
    return None


async def judge_next(runtime):
    call = next_judge(runtime)
    assert call
    await runtime.dispatch(*call)
    runtime.reduce()
    row, = runtime.journal.lookup("SELECT receipt FROM outbox WHERE id=?", (call[0].id,))
    return json.loads(row["receipt"])["data"]


def open_question(runtime, ref, question="question-a", message="Which direction?"):
    task = runtime.journal.get(ref)
    if not task.attempt:
        runtime.internal(TaskEvent(task=ref, kind=EventKind.CLAIM, id="claim", at=now_ms(),
                                   owner="runner", attempt_id="attempt", data={"version": task.version}))
        runtime.reduce()
    runtime.internal(TaskEvent(task=ref, kind=EventKind.HANDOFF, id=f"handoff:{question}", at=now_ms(),
                               owner="runner", attempt_id="attempt",
                               data={"id": question, "kind": "input", "message": message}))
    runtime.internal(TaskEvent(task=ref, kind=EventKind.RECEIPT, id=f"notice:{question}", at=now_ms(),
                               evidence=f"notice:{question}", data={"action": "request_input",
                                                                  "question": question, "posted_at": 150}))
    runtime.reduce()


@pytest.mark.asyncio
async def test_judge_pauses_and_resumes_once_per_comment(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path)
    issue.comments.extend([note(2, "Could we wait until this settles? Put it aside for now.", 200),
                           note(3, "Please cancel.", 201, actor=99),
                           note(4, "Old edited comment.", 202, updated=203),
                           note(5, "Before authorization.", 99),
                           note(6, "Engine-generated.\n<!-- symphony-engine-notice -->", 205)])
    await observe(runtime, issue, "first")
    assert runtime.journal.get(ref).phase == Phase.READY
    receipt = await judge_next(runtime)
    assert (receipt["intent"], receipt["outcome"]) == ("pause", "queued")
    assert runtime.journal.get(ref).restrictions[receipt["comment_version"]].kind == "pause"
    assert next_judge(runtime) is None

    pause = issue.comments.pop(1)
    await observe(runtime, issue, "absent")
    issue.comments.append(pause)
    await observe(runtime, issue, "duplicate")
    assert next_judge(runtime) is None
    assert judge.calls == [(pause["body"], None)]

    judge.verdict = "resume"
    issue.comments.append(note(7, "The issue is sorted. Pick this back up.", 250))
    await observe(runtime, issue, "resume")
    assert (await judge_next(runtime))["intent"] == "resume"
    assert runtime.journal.get(ref).phase == Phase.READY
    assert not runtime.journal.get(ref).restrictions


@pytest.mark.asyncio
async def test_reply_requires_judge_and_current_posted_question_in_active_mode(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path, verdict="reply")
    await observe(runtime, issue, "initial")
    open_question(runtime, ref)
    issue.comments.append(note(2, "Go with the north entrance.", 210))
    await observe(runtime, issue, "answer")
    assert runtime.journal.get(ref).question["id"] == "question-a"
    receipt = await judge_next(runtime)
    assert receipt["question"] == "question-a"
    assert receipt["question_version"]
    assert judge.calls == [("Go with the north entrance.", "Which direction?")]
    done = runtime.journal.get(ref)
    assert done.question is None
    assert done.last_reply["answer"] == "Go with the north entrance."


@pytest.mark.parametrize("change", ["close", "edit", "delete", "agreement", "assignee", "explicit_resume"])
@pytest.mark.asyncio
async def test_judge_rejects_stale_native_context_without_waiting_for_webhook(tmp_path, change):
    runtime, issue, ref, judge = setup(tmp_path)
    issue.comments.append(note(2, "Put this one aside for now.", 200))
    await observe(runtime, issue, "first")

    def mutate():
        if change == "close":
            issue.state = "closed"
        elif change == "edit":
            issue.comments[1] = note(2, "Never mind.", 200, updated=201)
        elif change == "delete":
            issue.comments.pop()
        elif change == "agreement":
            issue.description = "New criteria"
            issue.authorize(3, 220)
        elif change == "assignee":
            issue.owner = "21"
        else:
            issue.comments.append(note(3, "Resume this task", 250))

    judge.during_request = mutate
    assert (await judge_next(runtime))["outcome"] == "stale"
    assert judge.calls == [("Put this one aside for now.", None)]
    assert not runtime.journal.get(ref).restrictions


@pytest.mark.asyncio
async def test_judge_result_cannot_answer_a_replaced_question(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path, verdict="reply")
    await observe(runtime, issue, "initial")
    open_question(runtime, ref)
    issue.comments.append(note(2, "Use the north entrance.", 210))
    await observe(runtime, issue, "answer")
    judge.during_request = lambda: open_question(runtime, ref, "question-b", "Which color?")
    assert (await judge_next(runtime))["outcome"] == "stale"
    assert runtime.journal.get(ref).question["id"] == "question-b"
    assert runtime.journal.get(ref).last_reply is None


@pytest.mark.parametrize(("verdict", "outcome"), [(JudgeError("failure"), "unavailable"), ("abstain", "abstained")])
@pytest.mark.asyncio
async def test_judge_failure_or_abstention_does_not_consume_answer_or_retry(tmp_path, verdict, outcome):
    runtime, issue, ref, judge = setup(tmp_path, verdict=verdict)
    await observe(runtime, issue, "initial")
    open_question(runtime, ref)
    issue.comments.append(note(2, "Maybe the north entrance could work?", 210))
    await observe(runtime, issue, "answer")
    assert (await judge_next(runtime))["outcome"] == outcome
    await observe(runtime, issue, "poll")
    assert next_judge(runtime) is None
    assert len(judge.calls) == 1
    assert runtime.journal.get(ref).question["id"] == "question-a"


@pytest.mark.asyncio
async def test_interrupted_request_is_not_repeated_after_recovery(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path)
    issue.comments.append(note(2, "Hold off for a bit.", 200))
    await observe(runtime, issue, "first")
    assert next_judge(runtime)
    runtime.journal.recover()
    assert (await judge_next(runtime))["outcome"] == "interrupted"
    assert judge.calls == []
    assert runtime.journal.get(ref).phase == Phase.READY


@pytest.mark.asyncio
async def test_explicit_controls_skip_model_and_shadow_keeps_legacy_reply(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path, mode="shadow", verdict="pause")
    issue.comments.extend([note(2, "Pause this task", 120), note(3, "Resume this task", 130)])
    await observe(runtime, issue, "explicit")
    assert next_judge(runtime) is None
    assert runtime.journal.get(ref).phase == Phase.READY
    open_question(runtime, ref)
    issue.comments.append(note(4, "The north entrance.", 200))
    await observe(runtime, issue, "answer")
    assert runtime.journal.get(ref).last_reply["answer"] == "The north entrance."
    assert (await judge_next(runtime))["outcome"] == "shadow"
    assert judge.calls == [("The north entrance.", "Which direction?")]
    assert not runtime.journal.get(ref).restrictions


@pytest.mark.asyncio
async def test_reducer_rejects_judgment_after_queued_native_change(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path)
    issue.comments.append(note(2, "Hold off for a bit.", 200))
    await observe(runtime, issue, "first")
    read_tasks = issue.read_tasks

    async def concurrent_readback(source):
        checked = await read_tasks(source)
        issue.state = "closed"
        issue.read_tasks = read_tasks
        changed = await issue.read_events(source, "concurrent-closure")
        await runtime.accept(issue, changed, None)
        return checked

    issue.read_tasks = concurrent_readback
    assert (await judge_next(runtime))["outcome"] == "queued"
    task = runtime.journal.get(ref)
    assert task.observation.native_state == "closed"
    assert not task.restrictions
    assert judge.calls == [("Hold off for a bit.", None)]


@pytest.mark.asyncio
async def test_changing_mode_does_not_apply_queued_shadow_work(tmp_path):
    runtime, issue, ref, judge = setup(tmp_path, mode="shadow")
    issue.comments.append(note(2, "Hold off for a bit.", 200))
    await observe(runtime, issue, "shadow")
    issue.judge_mode = judge.config.mode = "active"
    await observe(runtime, issue, "active")
    assert (await judge_next(runtime))["outcome"] == "shadow"
    assert runtime.journal.get(ref).phase == Phase.READY
    assert next_judge(runtime) is None
