"""Exercise review evidence submission, delivery and recovery against a native note store."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.domain import Attempt, EventKind, Observation, Phase, Policy, Task, TaskKind, TaskRef
from symphony.execution import WorkerExecution
from symphony.journal import Journal
from symphony.platform import observation_event
from symphony.runtime import Runtime
from symphony.tracker.forges import GitLabPlatform


@pytest.fixture
def reviews(tmp_path):
    platform = GitLabPlatform(
        "repo", "20", Policy(review_enabled=True),
        host="example.test", slug="group/repo", api=None,
        provider={"review_lane": {"reviewer_id": 7}}, interval_ms=100,
        web_base="https://example.test/group/repo", instructions="checks",
    )
    notes = []

    def restart():
        runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"))
        runtime.register_platform(platform, 1, SimpleNamespace(actions=lambda _: []))
        runtime.journal.recover()
        return runtime

    runtime = restart()

    async def post(ref, body, discussion):
        assert discussion
        notes.append({"id": 1, "body": body, "url": platform.url(ref) + "#note_1",
                      "created_at": "2026-03-01T00:00:00Z"})

    platform.notes = AsyncMock(return_value=notes)
    platform.add_note = AsyncMock(side_effect=post)
    platform.review_context = AsyncMock(return_value={"record": {"base": "b", "head": "h", "policy_sha": "p"}})
    worker = WorkerExecution(runtime, platform, {"tracker": {"provider": {"review_lane": {}}}},
                             "", tmp_path, {}, SimpleNamespace())

    def start(key="1"):
        source = platform.source("mr", key)
        ref = TaskRef(source=source, kind=TaskKind.REVIEW)
        obs = Observation(source=source, native_state="opened", assigned_review=True,
                          review_revision="review", source_data={"work": key}, url=platform.url(source))
        task = Task(ref=ref, observation=obs, phase=Phase.RUNNING, started=True, generation=1,
                    attempt=Attempt(id=key, owner=key, generation=1, role="review", host="local",
                                    backend="local", input_version="review"))
        with runtime.journal.transaction() as db:
            runtime.journal.save_snapshot(db, task, "seed", 1)
        platform.read_tasks = AsyncMock(return_value=[(ref, obs)])
        worker._running[key] = (asyncio.Event(), None)
        return task

    def waiting(gap, key="1"):
        task = start(key)
        worker.event(task, EventKind.SUBMITTED, {"status": "needs_input", "missing": [gap]})
        worker.event(task, EventKind.STOPPED, evidence="exit")
        return runtime.journal.get(task.ref)

    return SimpleNamespace(runtime=runtime, restart=restart, start=start, waiting=waiting,
                           worker=worker, platform=platform, notes=notes)


async def dispatch(runtime):
    call, uncertain = runtime.journal.next_call(10**15)
    assert call.name == "request_input"
    await runtime.dispatch(call, uncertain)
    runtime.reduce()
    return runtime.journal.get(call.transition.after.ref)


@pytest.mark.asyncio
@pytest.mark.parametrize("merged,tries", [(True, 25000), (False, 0), (False, 25000)])
async def test_legacy_invalid_evidence_stops_without_blocking_other_reviews(reviews, merged, tries):
    rt = reviews.runtime
    task = reviews.waiting("Compare with https://example.test/private")
    if merged:
        obs = task.observation.model_copy(update={"native_state": "merged"})
        rt.internal(observation_event(task.ref, obs, task.observation, "merged"))
        rt.reduce()
    with rt.journal.transaction() as db:
        db.execute("UPDATE outbox SET tries=?", (tries,))
    other = reviews.waiting("Provide the missing baseline", "2")
    saved = await dispatch(reviews.restart())
    assert saved.phase == (Phase.CANCELLED if merged else Phase.FAILED)
    if not merged:
        assert "evidence" in saved.last_error and "https://" not in saved.last_error
    assert not reviews.notes
    row = rt.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == ("obsolete" if merged else "blocked")
    after = await dispatch(reviews.restart())
    assert after.ref == other.ref and after.question["notice_ref"] == reviews.notes[0]["url"]
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
async def test_bad_evidence_is_correctable_in_same_review_and_sent_once(reviews):
    task = reviews.start()
    worker = reviews.worker
    good = {"status": "needs_input", "axes": {"proof": {"gaps": ["Provide the baseline"]}}}
    for bad in ({"findings": ["See /tmp/private"]}, {"axes": {"proof": {"gaps": ["Ask @author"]}}},
                {"axes": {"proof": {"gaps": "https://example.test/private"}}}, {"findings": "file://private"}):
        with pytest.raises(ValueError, match="evidence"):
            await worker._tool(task, "review_finish", {**good, **bad})
        assert not reviews.runtime.journal.get(task.ref).attempt.submitted
        assert not worker._running[task.attempt.id][0].is_set()
    await worker._tool(task, "review_finish", good)
    worker.event(task, EventKind.STOPPED, evidence="exit")
    saved = await dispatch(reviews.restart())
    assert saved.question["notice_ref"] == reviews.notes[0]["url"]
    assert len(reviews.notes) == 1 and "Provide the baseline" in reviews.notes[0]["body"]
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("retries", [0, 2])
async def test_failed_readback_retries_are_bounded_across_restarts(reviews, retries):
    reviews.platform.policy = reviews.platform.policy.model_copy(update={"review_notice_retries": retries})
    task = reviews.waiting("Provide the test result")
    reviews.platform.notes.side_effect = OSError("unavailable")
    for _ in range(retries + 1):
        saved = await dispatch(reviews.restart())
    assert saved.phase == Phase.FAILED and "evidence" in saved.last_error
    assert reviews.restart().journal.next_call(10**15) is None
    row = reviews.runtime.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == "blocked" and not reviews.notes


@pytest.mark.asyncio
async def test_lost_write_receipt_recovers_by_readback_without_reposting(reviews):
    reviews.waiting("Provide the test result")
    post = reviews.platform.add_note.side_effect

    async def lost(*args):
        await post(*args)
        raise OSError("connection lost")

    reviews.platform.add_note.side_effect = lost
    await dispatch(reviews.runtime)
    saved = await dispatch(reviews.restart())
    assert saved.question["notice_ref"] == reviews.notes[0]["url"]
    assert len(reviews.notes) == 1
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "sending", "uncertain"])
async def test_legacy_exhausted_notice_never_posts_again(reviews, status):
    session = reviews.runtime
    reviews.waiting("Provide a trace")
    with session.journal.transaction() as db:
        db.execute("UPDATE outbox SET tries=25000, status=?", (status,))
    saved = await dispatch(reviews.restart())
    assert saved.phase == Phase.FAILED
    assert reviews.restart().journal.next_call(10**15) is None
    assert not reviews.notes


@pytest.mark.asyncio
async def test_merge_during_delivery_retires_notice_and_refreshes_source(reviews):
    task = reviews.waiting("Provide a trace")
    merged = task.observation.model_copy(update={"native_state": "merged"})
    reviews.platform.read_tasks.return_value = [(task.ref, merged)]
    journal = reviews.runtime.journal
    hint, = journal.pending_hints("repo", 10**15)
    journal.consume_hint(hint["key"], hint["generation"], [])
    await dispatch(reviews.runtime)
    assert journal.pending_hints("repo", 10**15)
    row = reviews.runtime.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == "obsolete" and not reviews.notes
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
async def test_unconfirmed_write_only_reads_back_until_the_limit(reviews):
    reviews.waiting("Provide the test result")
    reviews.platform.add_note.side_effect = OSError("ambiguous response")
    for _ in range(reviews.platform.policy.review_notice_retries + 1):
        saved = await dispatch(reviews.restart())
    assert saved.phase == Phase.FAILED
    assert reviews.platform.add_note.await_count == 1
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
async def test_transient_review_read_before_write_retries_only_until_confirmed(reviews):
    task = reviews.waiting("Provide the test result")
    read = reviews.platform.read_tasks
    read.side_effect = [OSError("temporary outage"), read.return_value]
    await dispatch(reviews.runtime)
    row = reviews.runtime.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == "pending" and not reviews.notes
    saved = await dispatch(reviews.restart())
    assert read.await_count == 2 and len(reviews.notes) == 1
    assert saved.question["notice_ref"] == reviews.notes[0]["url"]
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
async def test_policy_change_before_notice_reports_failure_on_same_assignment(reviews):
    reviews.platform.policy = reviews.platform.policy.model_copy(update={"managed_delivery": True})
    task = reviews.waiting("Provide the test result")
    changed = task.observation.model_copy(update={"review_revision": "new-policy"})
    reviews.platform.read_tasks.return_value = [(task.ref, changed)]
    rt = reviews.runtime
    await dispatch(rt)
    rt.internal(observation_event(task.ref, changed, task.observation, "refreshed"))
    rt.reduce()
    saved = rt.journal.get(task.ref)
    assert saved.phase == Phase.FAILED and "policy" in saved.last_error and not saved.question
    row = rt.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == "blocked" and not reviews.notes
    assert reviews.restart().journal.next_call(10**15) is None


@pytest.mark.asyncio
async def test_new_revision_supersedes_notice_and_allows_review_of_new_code(reviews):
    reviews.platform.policy = reviews.platform.policy.model_copy(update={"managed_delivery": True})
    task = reviews.waiting("Provide the test result")
    changed = task.observation.model_copy(update={"review_revision": "new-head", "review_inputs": {"head": "new"}})
    reviews.platform.read_tasks.return_value = [(task.ref, changed)]
    rt = reviews.runtime
    await dispatch(rt)
    rt.internal(observation_event(task.ref, changed, task.observation, "refreshed"))
    rt.reduce()
    saved = rt.journal.get(task.ref)
    assert saved.phase == Phase.READY and not saved.last_error and not saved.question
    row = rt.journal.callback_for_target(task.ref, task.question["id"])
    assert row["status"] == "obsolete" and not reviews.notes
