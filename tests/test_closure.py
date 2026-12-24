from types import SimpleNamespace

import pytest

from symphony.coordination import status
from symphony.domain import Phase, Policy, Task, TaskRef, digest
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.platform import Registry
from symphony.runtime import Runtime
from symphony.tracker.decisions import trailer
from symphony.tracker.forges import GitLabPlatform


def at(second):
    return f"2026-12-01T00:00:{second:02}Z"


@pytest.fixture
def issue():
    api = SimpleNamespace()
    repo = GitLabPlatform("p", "1", Policy(assignee="10"), host="gitlab.test",
                          slug="team/project", api=api, provider={"delivery_publisher": 11, "finalize_issue": True},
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
