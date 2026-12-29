import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from symphony.coordination import decide
from symphony.domain import EventKind, Phase, TaskEvent, TaskKind, TaskRef
from symphony.tracker.decisions import trailer
from symphony.settings import Service
from symphony.lifecycle import advance


@pytest_asyncio.fixture
async def github(tmp_path):
    workflows = []
    for i, name in enumerate(("main", "lib"), 1):
        provider = {"repo": f"org/{name}", "repository_id": i, "delivery_publisher": 42, "finalize_issue": True,
                    "review_lane": {"enabled": True, "reviewer_id": 42, "publisher_id": 42}}
        config = {"tracker": {"kind": "github", "assignee": 42, "provider": provider}}
        (tmp_path / name).write_text("---\n" + json.dumps(config) + "\n---\nRun {{ issue.title }}.")
        workflows.append({"id": name, "workflow": name})
    path = tmp_path / "SERVICE.md"
    path.write_text("---\n" + json.dumps({"repositories": workflows}) + "\n---")
    binding = SimpleNamespace(identity="test", adapter=SimpleNamespace(validate=lambda *_: None))
    service = await Service(path, binding=binding).load()
    main, lib = [r.platform for r in service.repositories]
    issue, pr = main.source("issue", 8), lib.source("pr", 9)
    owner = {"login": "owner", "id": 42}
    obj = {"html_url": main.url(issue), "number": 8, "title": "Build", "state": "open", "assignees": [owner],
           "labels": [], "body": "## 交付仓库\n- `org/lib`\n\n## 验收条件\n- [ ] Build"}
    change = {"html_url": lib.url(pr), "number": 9, "title": "Build", "state": "open", "user": owner,
              "base": {"repo": {"id": 2}, "ref": "main", "sha": "a" * 40}, "head": {"sha": "b" * 40},
              "requested_reviewers": []}
    comments = {"/issues/8/comments": [], "/issues/9/comments": []}

    async def request(route, method="GET", data=None):
        if route == "/issues/8/labels":
            assert method == "POST"
            obj["labels"].extend({"name": label} for label in data["labels"])
        elif route in comments:
            assert method == "POST"
            rows = comments[route]
            ident = len(rows) + 1
            when = f"2026-12-01T00:01:{ident:02}Z"
            url = change["html_url"] if route == "/issues/9/comments" else obj["html_url"]
            rows.append(dict(id=ident, user=owner, created_at=when, updated_at=when, body=data["body"],
                             html_url=f"{url}#issuecomment-{ident}"))
        elif route == "/issues/8":
            if method == "PATCH":
                obj.update(data)
                if data.get("state") == "closed":
                    obj.update(closed_by=owner, closed_at="2026-12-01T00:05:00Z")
                else:
                    assert set(data) == {"body"}
            return obj
        else:
            assert route == "/pulls/9" and method == "GET"
            return change

    async def pages(route, **kwargs):
        if route in comments:
            return comments[route]
        if route.endswith("check-runs?filter=latest"):
            return [dict(id=5, head_sha=change["head"]["sha"], status="completed", conclusion="success")]
        if route == "/pulls/9/files":
            return [{"filename": "app.py", "patch": "+result = 42"}]
        if route == "/pulls/9/reviews":
            return [dict(id=3, user={"id": 10}, body="", state="APPROVED", commit_id=change["head"]["sha"],
                         html_url=lib.url(pr) + "#pullrequestreview-3", submitted_at="2026-12-01T00:02:00Z")]
        assert route == "/issues/8/events" or route.endswith("/statuses")
        return []

    async def metadata(query, variables):
        return {"repository": {"databaseId": 1, "issue": {"number": 8, "url": obj["html_url"], "body": obj["body"],
                                                         "createdAt": "2026-12-01T00:00:00Z"}}}

    main.api = lib.api = SimpleNamespace(current_user=AsyncMock(return_value="42"), request=request, pages=pages,
                                         github_query=metadata)
    return service, main, lib, issue, pr, obj, change, comments


@pytest.mark.asyncio
async def test_github_amend_updates_only_issue_body_and_renews_the_note_route(github):
    service, main, _, issue, _, obj, _, comments = github
    url = main.url(issue)
    start = await decide(service, [], url, "start", {}, None)
    await decide(service, [], url, "start", {}, start["fingerprint"])
    runtime = service.make_runtime()
    await runtime.accept(main, await main.read_events(issue, "start"), None)
    runtime.reduce()
    task = runtime.journal.get(TaskRef(source=issue))
    obj["labels"] = [{"name": "symphony:blocked"}]
    data = {"description": obj["body"] + "\n- [ ] Verify"}
    preview = await decide(service, [task], url, "amend", data, None)
    assert preview["add_labels"] == ["symphony:todo"] and len(comments["/issues/8/comments"]) == 1
    result = await decide(service, [task], url, "amend", data, preview["fingerprint"])
    current = await main.read(issue)
    assert current.routed and current.agreement.ref == result["recorded"] != task.agreement.ref
    assert current.agreement.criteria == ["Build", "Verify"] and current.description == data["description"]
    assert obj["state"] == "open" and not current.closed_at and len(comments["/issues/8/comments"]) == 2


@pytest.mark.asyncio
async def test_github_session_decision_and_versioned_closure(github):
    service, main, lib, issue, pr, obj, change, comments = github
    runtime = service.make_runtime()
    url = main.url(issue)
    lib.policy.issue_enabled = lib.policy.review_enabled = False
    with pytest.raises(ValueError, match="org/lib"):
        await decide(service, [], url, "start", {}, None)
    lib.policy.review_enabled = True
    preview = await decide(service, [], url, "start", {}, None)
    assert not comments["/issues/8/comments"] and not obj["labels"]
    assert preview["data"]["acceptance_mode"] == "merge"
    await decide(service, [], url, "start", {}, preview["fingerprint"])
    await runtime.accept(main, await main.read_events(issue, "start"), None)
    runtime.reduce()
    task = runtime.journal.get(TaskRef(source=issue))
    assert task.phase == Phase.READY
    assert [label["name"] for label in obj["labels"]] == ["symphony:todo"]
    for action, data in (("pause", {}), ("resume", {})):
        if action == "resume":
            data["restrictions"] = list(task.restrictions)
        check = await decide(service, [task], url, action, data, None)
        await decide(service, [task], url, action, data, check["fingerprint"])
        await runtime.accept(main, await main.read_events(issue, action), None)
        runtime.reduce()
        task = runtime.journal.get(task.ref)
        assert bool(task.restrictions) == (action == "pause")

    worker = runtime.executors["main"]
    item = {"kind": "mr", "id": "code-1", "url": lib.url(pr), "version": change["head"]["sha"], "criteria": ["Build"]}
    with pytest.raises(ValueError, match="submitted revision"):
        await worker._issue_manifest(task, task.agreement, [{**item, "version": "c" * 40}])
    manifest = await worker._issue_manifest(task, task.agreement, [item])
    manifest["summary"] = "Build verified"
    await main.add_note(issue, trailer("workflow", {"action": "manifest", "contract": task.agreement.ref,
                                                    "data": manifest}), False)
    await runtime.accept(main, await main.read_events(issue, "delivery"), None)
    runtime.reduce()
    task = runtime.journal.get(task.ref)
    assert task.phase == Phase.WAITING_CONDITION
    assert not task.observation.change_evidence[lib.url(pr)]["review"]

    hint, = runtime.journal.pending_hints("lib", 10**15)
    assert json.loads(hint["ref"]) == pr.model_dump()
    runtime.journal.consume_hint(hint["key"], hint["generation"], await lib.read_events(pr, "delivery"))
    runtime.reduce()
    review = runtime.journal.get(TaskRef(source=pr, kind=TaskKind.REVIEW))
    assert review.phase == Phase.READY
    runtime = service.make_runtime()
    runtime.journal.recover()
    assert (await lib.read(pr)).assigned_review
    change["requested_reviewers"] = [{"login": "owner", "id": 42}]
    await runtime.accept(lib, await lib.read_events(pr, "manual"), None)
    runtime.reduce()
    review, = runtime.journal.list_tasks("lib")
    assert review.phase == Phase.READY and review.generation == 0
    runtime.internal(TaskEvent(task=review.ref, kind=EventKind.CLAIM, id="claim", owner="reviewer", attempt_id="one",
                               source_version=review.observation.review_revision, data={"version": review.version}, at=1))
    runtime.reduce()
    review = runtime.journal.get(review.ref)
    reviewer = runtime.executors["lib"]
    reviewer._running["one"] = (asyncio.Event(), asyncio.current_task())

    async def publish(task, kind, body):
        reviewer.event(task, EventKind.PUBLICATION, {"key": "verdict", "kind": kind, "body": body})
        await lib.add_note(pr, body, False)
        return {"url": comments["/issues/9/comments"][-1]["html_url"]}

    reviewer._artifact = publish
    await reviewer._tool(review, "review_finish", {"status": "passed", "body": "Verified"})
    reviewer.event(review, EventKind.STOPPED, evidence="exit")
    note = comments["/issues/9/comments"][-1]["html_url"]
    assert runtime.journal.get(review.ref).phase == Phase.COMPLETED
    await runtime.accept(main, await main.read_events(issue, "reviewed"), None)
    runtime.reduce()
    task = runtime.journal.get(task.ref)
    assert task.phase == Phase.AWAITING_ACCEPTANCE
    assert task.observation.change_evidence[lib.url(pr)]["review"] == [note]
    change.update(merged=True, merged_by={"id": 42}, merged_at="2026-12-01T00:04:00Z", state="closed")
    event, = await main.read_events(issue, "merged")
    transition = advance(task, event, main.policy)
    assert transition.after.phase == Phase.FINALIZING
    call, = runtime.registry.actions(transition, only="close")
    await runtime.accept(main, [event], None)
    runtime.reduce()
    await runtime.registry.callback(call).run(call)
    assert obj["state"] == "closed"
    assert "Build verified" in obj["body"] and note in obj["body"] and item["version"] in obj["body"]
    assert (await main.readback(call)).status == "matched"
    await runtime.accept(main, await main.read_events(issue, "closed"), None)
    runtime.reduce()
    assert runtime.journal.get(task.ref).phase == Phase.COMPLETED
    obj["closed_by"] = {"id": 23}
    assert (await main.readback(call)).status == "absent"


@pytest.mark.asyncio
async def test_only_owner_can_request_another_review_at_a_fixed_version(github):
    service, _, lib, _, pr, _, change, comments = github
    runtime = service.make_runtime()
    ref = TaskRef(source=pr, kind=TaskKind.REVIEW)
    change["requested_reviewers"] = [{"id": 42, "login": "owner"}]

    async def read(serial):
        await runtime.accept(lib, await lib.read_events(pr, serial), None)
        runtime.reduce()
        return runtime.journal.get(ref)

    first = await read("assigned")
    await lib.add_note(pr, "Passed\n\n" + first.observation.review_marker, False)
    previous = await read("published")
    assert previous.phase == Phase.COMPLETED
    change["head"]["sha"] = "c" * 40
    assert (await read("push")).phase == Phase.COMPLETED
    notes = comments["/issues/9/comments"]
    original = notes.pop()
    assert (await read("deleted")).phase == Phase.WAITING_INPUT
    notes.append(original)
    change["requested_reviewers"] = []
    previous = await read("restored")
    assert previous.phase == Phase.COMPLETED
    args = (service, [previous], lib.url(pr), "rereview", {})
    lib.api.current_user.return_value = "10"
    with pytest.raises(ValueError, match="owner"):
        await decide(*args, None)
    lib.api.current_user.return_value = "42"
    preview = await decide(*args, None)
    change["head"]["sha"] = "d" * 40
    with pytest.raises(ValueError, match="Stale"):
        await decide(*args, preview["fingerprint"])
    preview = await decide(*args, None)
    assert len(notes) == 1
    await lib.add_note(pr, trailer("workflow", {"action": "rereview", "data": preview["data"]}), False)
    notes[-1]["user"] = {"id": 10, "login": "other"}
    assert (await lib.read(pr)).marked_comments == previous.observation.marked_comments
    await decide(*args, preview["fingerprint"])
    change["head"]["sha"] = "e" * 40
    assert (await read("stale request")).phase == Phase.COMPLETED
    preview = await decide(*args, None)
    await decide(*args, preview["fingerprint"])
    requested = await read("owner")
    assert requested.phase == Phase.READY
    assert requested.observation.review_marker != first.observation.review_marker
    with pytest.raises(ValueError):
        await decide(*args, preview["fingerprint"])
    await lib.add_note(pr, "Passed\n\n" + requested.observation.review_marker, False)
    done = await read("second")
    assert done.phase == Phase.COMPLETED and done.review_url == notes[-1]["html_url"]
    assert len(runtime.journal.list_tasks("lib")) == 1


@pytest.mark.asyncio
async def test_owner_retries_current_evidence_notice_once(github):
    service, _, lib, _, pr, _, change, comments = github
    runtime = service.make_runtime()
    ref = TaskRef(source=pr, kind=TaskKind.REVIEW)
    change["requested_reviewers"] = [{"id": 42, "login": "owner"}]

    async def read(serial):
        await runtime.accept(lib, await lib.read_events(pr, serial), None)
        runtime.reduce()
        return runtime.journal.get(ref)

    ready = await read("assigned")
    runtime.internal(TaskEvent(task=ref, kind=EventKind.CLAIM, id="claim", owner="reviewer", attempt_id="one",
                               source_version=ready.observation.review_revision, data={"version": ready.version}, at=1))
    runtime.reduce()
    task = runtime.journal.get(ref)
    worker = runtime.executors["lib"]
    worker.event(task, EventKind.SUBMITTED, {"status": "needs_input", "missing": ["Check parent"]})
    worker.event(task, EventKind.STOPPED, evidence="exit")
    waiting = runtime.journal.get(ref)
    notice = SimpleNamespace(transition=SimpleNamespace(after=waiting), name="request_input")
    await lib.add_note(pr, lib._text(notice), False)
    notes = comments["/issues/9/comments"]
    url = notes[-1]["html_url"]
    worker.event(waiting, EventKind.RECEIPT, {"action": "request_input", "question": "one",
                                               "posted_at": 2, "native_id": 1}, evidence=url)
    waiting = runtime.journal.get(ref)
    await lib.add_note(pr, "Evidence provided", False)
    assert (await read("ordinary")).phase == Phase.WAITING_INPUT
    args = (service, [waiting], lib.url(pr), "rereview", {})
    preview = await decide(*args, None)
    assert preview["data"]["previous"] == url
    notes[0]["user"] = {"id": 10}
    with pytest.raises(ValueError):
        await decide(*args, preview["fingerprint"])
    notes[0]["user"] = {"id": 42}
    change["head"]["sha"] = "d" * 40
    with pytest.raises(ValueError):
        await decide(*args, preview["fingerprint"])
    change["head"]["sha"] = "b" * 40
    await lib.add_note(pr, trailer("workflow", {"action": "rereview", "data": preview["data"]}), False)
    notes[-1]["user"] = {"id": 10}
    assert (await read("unauthorized")).phase == Phase.WAITING_INPUT
    notes.pop()
    await decide(*args, preview["fingerprint"])
    with pytest.raises(ValueError):
        await decide(*args, preview["fingerprint"])
    retry = await read("retry")
    assert retry.phase == Phase.READY and not retry.question
    assert retry.observation.review_marker != ready.observation.review_marker
    context = await lib.review_context(retry)
    assert [n["body"] for n in context["untrusted_evidence"]] == [notes[0]["body"], "Evidence provided"]
    await lib.add_note(pr, "Passed\n\n" + retry.observation.review_marker, False)
    assert (await read("result")).phase == Phase.COMPLETED
