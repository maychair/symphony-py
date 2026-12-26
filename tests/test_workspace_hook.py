import asyncio
import json
import os
import shlex
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from symphony.domain import Agreement, Attempt, Observation, Phase, Policy, SourceRef, Task, TaskRef, digest
from symphony.execution import WorkerExecution


@pytest.fixture
def managed(tmp_path):
    checkout = tmp_path / "registered checkout"
    subprocess.run(["git", "init", "-q", checkout], check=True)
    marker = tmp_path / "checkout.json"
    marker.write_text(json.dumps({"path": str(checkout), "members": {"group/lib": {"instance": "id"}}}))
    requests = tmp_path / "hooks"
    log = f'printf "%s\\n" "$1" >> {shlex.quote(str(requests))}'
    config = {"workspace": {"issue_checkout_command": f"{log} && cat {shlex.quote(str(marker))}",
                            "issue_cleanup_command": log}}
    source = SourceRef(platform_id="example", scope="1", kind="issue", key="9")
    agreement = Agreement(ref="approved", source_version="v", authorizer="1", acceptor="1", type="development",
                          criteria=["works"], deliverables=[{"id": "lib", "kind": "mr", "project": "group/lib"}])
    attempt = Attempt(id="first", owner="one", generation=1, host="local", input_version="1", role="work",
                      backend="test", agreement_version=digest(agreement))
    obs = Observation(source=source, url="https://example/group/main/-/issues/9", assignees=["1"], agreement=agreement)
    task = Task(ref=TaskRef(source=source), generation=1, phase=Phase.RUNNING, observation=obs, attempt=attempt,
                agreement=agreement, budget_ms=3000)
    platform = SimpleNamespace(provider="gitlab", slug="group/main", scope="1", policy=Policy(),
                               read_tasks=AsyncMock(return_value=[(task.ref, obs)]))
    binding = Mock(turn_timeout_ms=3000)
    binding.session.side_effect = lambda req: SimpleNamespace(
        native_cwd=str(req.cwd), thread="thread", turn="one", goal=False, model="fixture", effort=None, pid=None,
        can_halt=True, connect=AsyncMock(), bind=AsyncMock(), launch=AsyncMock(), consume=AsyncMock(),
        halt=AsyncMock(return_value={"idle": True}), end=AsyncMock())
    runtime = Mock(draining=False)
    runtime.journal.get.return_value = task
    worker = WorkerExecution(runtime, platform, config, "", tmp_path / "runs", {}, binding)
    return worker, task, marker, requests


@pytest.mark.asyncio
async def test_managed_checkout_is_revalidated_on_resume_and_released_only_after_verified_close(managed):
    worker, task, marker, requests = managed
    await worker._work(task, asyncio.Event())
    checkout = json.loads(marker.read_text())
    request = worker.binding.session.call_args.args[0]
    assert str(request.cwd) == checkout["path"]
    assert request.worker["checkout"] == checkout
    task.generation = 2
    task.attempt = task.attempt.model_copy(update={"owner": "two", "id": "second", "generation": 2})
    worker.runtime.draining = True
    await worker._work(task, asyncio.Event())
    worker.runtime.draining = False
    worker.capacity_command = 'echo \'{"available":true}\''
    assert await worker.checkout_capacity(task, "probe") == ""
    task.generation = 3
    task.attempt = task.attempt.model_copy(update={"owner": "three", "id": "third", "generation": 3})
    await worker._work(task, asyncio.Event())
    assert worker.binding.session.call_count == 2
    assert worker.binding.session.call_args.args[0].previous["thread"] == "thread"
    first, second = map(json.loads, requests.read_text().splitlines())
    assert first["checkout"] == {} and second["checkout"] == checkout
    assert first["projects"] == ["group/lib"] and first["acquisition"] == second["acquisition"]
    task.attempt.stopped = True
    task.attempt.stop_evidence = "receipt"
    task.cleanup_due = task.observation.closed_at = "closed"
    task.observation.native_state = "closed"
    call = SimpleNamespace(name="release_workspace", target="closed", id="call", transition=SimpleNamespace(after=task))
    with pytest.raises(ValueError):
        await worker._cleanup(call)
    task.phase = Phase.COMPLETED
    changed = task.observation.model_copy(update={"assignees": ["someone-else"]})
    worker.platform.read_tasks.return_value = [(task.ref, changed)]
    with pytest.raises(ValueError):
        await worker._cleanup(call)
    worker.platform.read_tasks.return_value = [(task.ref, task.observation)]
    await worker._cleanup(call)
    await worker._cleanup(call)
    _, _, released = map(json.loads, requests.read_text().splitlines())
    assert released["closed_at"] == "closed" and released["checkout"] == checkout


@pytest.mark.asyncio
async def test_unusable_checkout_never_starts_worker(managed, tmp_path):
    worker, task, marker, requests = managed
    marker.write_text(json.dumps({"path": str(tmp_path)}))
    await worker._work(task, asyncio.Event())
    assert requests.is_file()
    worker.binding.session.assert_not_called()


@pytest.mark.asyncio
async def test_research_does_not_acquire_development_tree(managed):
    worker, task, _, requests = managed
    task.agreement = task.observation.agreement = Agreement(
        ref="research", source_version="v", authorizer="1", acceptor="1", type="research",
        criteria=["report"], deliverables=[{"id": "report", "kind": "report"}])
    task.attempt.agreement_version = digest(task.agreement)
    await worker._work(task, asyncio.Event())
    assert not requests.exists()
    assert worker.binding.session.call_args.args[0].worker["checkout"] is None


@pytest.mark.asyncio
async def test_stop_interrupts_checkout_before_a_session_exists(managed, tmp_path):
    worker, task, _, _ = managed
    pid = tmp_path / "pid"
    worker.checkout_command = f"echo $$ > {shlex.quote(str(pid))}; exec sleep 60"
    stop = asyncio.Event()
    running = asyncio.create_task(worker._work(task, stop))
    try:
        async with asyncio.timeout(5):
            while not pid.exists() or not pid.read_text():
                await asyncio.sleep(0.01)
            stop.set()
            await running
        with pytest.raises(ProcessLookupError):
            os.kill(int(pid.read_text()), 0)
        worker.binding.session.assert_not_called()
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_work_over_budget_still_obeys_independent_turn_timeout(managed, timeout):
    worker, task, marker, _ = managed
    task.used_ms = task.budget_ms + 1
    session = worker.binding.session.side_effect(SimpleNamespace(cwd=marker.parent))
    worker.binding.session.side_effect = None
    worker.binding.session.return_value = session
    worker.binding.turn_timeout_ms = 50 if timeout else 3000

    async def consume(*args):
        await asyncio.sleep(10 if timeout else 0.01)

    session.consume.side_effect = consume
    await worker._work(task, asyncio.Event())
    record = json.loads(worker._record(task).read_text())
    if timeout:
        assert "turn timeout" in record["error"]
    else:
        assert not record.get("error")
    session.consume.assert_awaited_once()
