import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.cli import parse_args, run
from symphony.coordination import decide, status
from symphony.settings import Service
from symphony.domain import Attempt, EventKind, Observation, Phase, Policy, Restriction, Task, TaskEvent, TaskKind, TaskRef, digest
from symphony.execution import WorkspacePool
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.platform import observation_event
from symphony.tracker.decisions import draft_contract, trailer
from symphony.tracker.forges import GitLabPlatform
from symphony.tracker.repository import NativeRequestError


@pytest.fixture
def project():
    async def current_user():
        return "42"
    platform = GitLabPlatform("a", "1", Policy(assignee="42", issue_cleanup=True, managed_delivery=True), host="gitlab.test",
                              slug="org/a", api=SimpleNamespace(current_user=current_user), provider={"delivery_publisher": 2,
                              "review_lane": {"publisher_id": 2},
                              "delivery_checks": {"tests": 4}}, interval_ms=100,
                              web_base="https://gitlab.test/org/a", instructions="owner-policy")
    issue = platform.source("issue", 7)
    obj = {"iid": 7, "project_id": 1, "state": "opened", "title": "Check",
           "description": "## 验收条件\n- [ ] runs", "labels": [], "created_at": "2026-01-01T00:00:00Z",
           "web_url": platform.url(issue), "assignees": [{"id": 42, "username": "me"}]}
    notes = []

    async def request(path, method="GET", data=None):
        if path == "/issues/7/notes" and method == "POST":
            index = len(notes) + 1
            stamp = f"2026-01-02T00:00:{index:02}Z"
            notes.append({**data, "id": index, "author": {"id": 42}, "created_at": stamp, "updated_at": stamp})
            return
        assert path == "/issues/7"
        if method == "PUT":
            if "description" in data:
                assert set(data) == {"description"}
                obj["description"] = data["description"]
            else:
                obj["labels"].extend(data["add_labels"].split(","))
        return obj

    async def pages(path):
        return notes if "/notes?" in path else []

    platform.api.request, platform.api.pages = request, pages
    return platform, issue, obj, notes


def test_multi_repository_contract_cannot_collapse_to_one_mr():
    body = "## 交付仓库\n- `org/a`\n- `org/b`\n\n## 验收条件\n- [ ] deployed"
    spec = draft_contract(body, [], "42", finalize=True)
    assert [x["project"] for x in spec["deliverables"]] == ["org/a", "org/b"]
    assert spec["criteria"] == ["deployed"] and spec["acceptance_mode"] == "merge"
    assert draft_contract(body.replace("`org/b`", "oops"), [], "42") is None
    assert draft_contract(body, ["type:research"], "42") is None


@pytest.mark.asyncio
async def test_session_decision_uses_live_owner_and_contract_and_never_merges(project, tmp_path, capsys):
    p, issue, obj, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    url = p.url(issue)
    preview = await decide(service, [], url, "start", {}, None)
    assert not notes and not obj["labels"]
    p.api.current_user = AsyncMock(return_value="23")
    with pytest.raises(ValueError, match="owner"):
        await decide(service, [], url, "start", {}, preview["fingerprint"])
    p.api.current_user.return_value = "42"
    original = obj["description"]
    obj["description"] += "\n\n## 交付仓库\n- `org/unknown`"
    with pytest.raises(ValueError, match="Unregistered"):
        await decide(service, [], url, "start", {}, None)
    obj["description"] = original
    obj["assignees"][0]["id"] = 31
    with pytest.raises(ValueError):
        await decide(service, [], url, "start", {}, preview["fingerprint"])
    obj["assignees"][0]["id"] = 42
    obj["description"] += " locally"
    with pytest.raises(ValueError, match="Stale"):
        await decide(service, [], url, "start", {}, preview["fingerprint"])
    preview = await decide(service, [], url, "start", {}, None)
    started = await decide(service, [], url, "start", {}, preview["fingerprint"])
    task = Task(ref=TaskRef(source=issue))

    async def observe(t):
        return advance(t, observation_event(t.ref, await p.read(issue), t.observation, "read"), p.policy).after

    task = await observe(task)
    assert task.phase == Phase.READY and task.agreement.ref == started["recorded"]
    assert len(notes) == 1 and not task.accepted_ref
    with pytest.raises(ValueError):
        await decide(service, [task], url, "start", {}, preview["fingerprint"])
    for action, data in [("pause", {}), ("resume", {"restrictions": []})]:
        if action == "resume":
            data["restrictions"] = list(task.restrictions)
        check = await decide(service, [task], url, action, data, None)
        await decide(service, [task], url, action, data, check["fingerprint"])
        task = await observe(task)
        assert bool(task.restrictions) == (action == "pause")

    (tmp_path / "SERVICE.md").write_text("---\nid: a\n---\n")
    journal = Journal(tmp_path / "tasks.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, task, "test", 1)
    await run(parse_args([str(tmp_path / "SERVICE.md"), "--state-dir", str(tmp_path), "--status", url]))
    snapshot = json.loads(capsys.readouterr().out)
    assert snapshot["tasks"][0]["phase"] == "ready" and snapshot["configured"]["a"]["work"]

    task.phase = Phase.WAITING_INPUT
    task.question = {"id": "architecture", "kind": "decision", "message": "Use v2?", "notice_ref": "note", "at": 1}
    task.restrictions["question"] = Restriction(kind="decision", source="architecture", at=1)
    lookup = Service(tmp_path / "SERVICE.md")
    assert status([task], "", lookup)["tasks"][0]["needs_decision"]
    with pytest.raises(ValueError):
        await decide(service, [task], url, "resume", {"restrictions": ["question"]}, None)
    data = {"body": "Keep v1"}
    check = await decide(service, [task], url, "reply", data, None)
    await decide(service, [task], url, "reply", data, check["fingerprint"])
    task = await observe(task)
    assert task.last_reply["answer"] == "Keep v1" and not task.question and task.phase == Phase.READY
    p.ready_since = 2000000000000000
    assert not (await p.read(issue)).routed


@pytest.mark.asyncio
async def test_budget_addition_requires_a_current_owner_preview_and_applies_once(project):
    p, issue, _, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    url = p.url(issue)
    start = await decide(service, [], url, "start", {}, None)
    await decide(service, [], url, "start", {}, start["fingerprint"])
    ref = TaskRef(source=issue)
    initial = Task(ref=ref, started=True, used_ms=p.policy.budget_ms)
    task = advance(initial, observation_event(ref, await p.read(issue), None, "read"), p.policy).after
    assert task.phase == Phase.READY and "budget" not in task.restrictions

    args = parse_args(["--issue", url, "--decide", "budget"])
    request = service, [task], args.issue, args.decide
    for invalid in [{}, {"add_ms": 10, "deadline": 20}, *({"add_ms": x} for x in [0, -1, True, 1.5, "1", None])]:
        with pytest.raises(ValueError, match="add_ms"):
            await decide(*request, invalid, None)
    data = {"add_ms": 3_600_000}
    preview = await decide(*request, data, None)
    assert preview["contract"] == task.agreement.ref and preview["data"] == data
    with pytest.raises(ValueError, match="Stale"):
        await decide(*request, {"add_ms": 1}, preview["fingerprint"])
    p.api.current_user = AsyncMock(return_value="23")
    with pytest.raises(ValueError, match="owner"):
        await decide(*request, data, preview["fingerprint"])
    p.api.current_user.return_value = "42"
    assert len(notes) == 1
    result = await decide(*request, data, preview["fingerprint"])
    observed = await p.read(issue)
    updated = advance(task, observation_event(ref, observed, task.observation, "budget"), p.policy).after
    assert result["recorded"] in updated.consumed
    assert updated.budget_ms == task.budget_ms + data["add_ms"]
    assert "budget" not in updated.restrictions and updated.phase == Phase.READY
    with pytest.raises(ValueError, match="Stale"):
        await decide(*request, data, preview["fingerprint"])
    assert len(notes) == 2


@pytest.mark.asyncio
async def test_cutover_does_not_publish_proposals_for_old_labels(project):
    p, issue, obj, notes = project
    obj["labels"] = ["symphony:todo"]
    p.ready_since = 1767225600000000
    change = {"action": "add", "label": {"name": "symphony:todo"}, "id": 1, "user": {"id": 42},
              "created_at": "2025-12-31T23:59:59Z"}
    p.api.pages = AsyncMock(side_effect=lambda path: notes if "/notes?" in path else [change])
    assert "candidate" not in (await p.read(issue)).source_data
    change["created_at"] = "2026-01-02T00:00:00Z"
    assert (await p.read(issue)).source_data["candidate"]["action"] == "authorize"


@pytest.mark.asyncio
async def test_managed_review_survives_other_comments_and_approvals(project):
    p, _, _, _ = project
    p.policy.review_enabled = True
    p.reviewer = "42"
    mr = p.source("mr", 7)
    obj = {"project_id": 1, "iid": 7, "title": "Fix", "state": "opened", "web_url": p.url(mr),
           "author": {"id": 2}, "reviewers": [{"id": 42, "username": "owner"}], "approved": True,
           "sha": "c" * 40, "target_branch": "main", "diff_refs": {"base_sha": "b" * 40}}
    p.api.request = AsyncMock(return_value=obj)
    p.api.pages = AsyncMock(return_value=[{"notes": [{"id": 7, "body": "Question", "author": {"id": 8}}]}])
    task = Task(ref=TaskRef(source=mr, kind=TaskKind.REVIEW))
    event = observation_event(task.ref, await p.read(mr), None, "initial")
    assert advance(task, event, p.policy).after.phase == Phase.READY
    assert not (await p.change_evidence(mr, await p.object(mr)))["review"]

    p.policy.managed_delivery = False
    task.observation = await p.read(mr)
    p.previous = lambda key: task if key == task.ref else None
    p.policy.managed_delivery = True
    p.instructions = "new-policy"
    old = task.observation
    observed = await p.read(mr)
    assert advance(task, observation_event(task.ref, observed, old, "upgrade"), p.policy).after.phase == Phase.PENDING
    obj["sha"] = "d" * 40
    assert not (await p.read(mr)).prior_review


def test_policy_upgrade_preserves_waiting_review_until_new_input(project):
    p, _, _, _ = project
    p.policy.review_enabled = True
    mr = p.source("mr", 7)
    old = Observation(source=mr, assigned_review=True, review_inputs={"head": "a" * 40}, review_revision="old")
    attempt = Attempt(id="r", owner="o", generation=1, role="review", host="local", backend="test",
                      input_version=old.review_revision, review_inputs=old.review_inputs, stopped=True, stop_evidence="exit")
    task = Task(ref=TaskRef(source=mr, kind=TaskKind.REVIEW), attempt=attempt, observation=old,
                started=True, phase=Phase.WAITING_INPUT, question={"kind": "evidence", "id": "r", "notice_ref": "note"})
    updated = old.model_copy(update={"review_revision": "new"})
    held = advance(task, observation_event(task.ref, updated, old, "upgrade"), p.policy).after
    assert held.phase == Phase.WAITING_INPUT and held.question == task.question
    assigned = updated.model_copy(update={"source_data": {"reviewer_login": "owner"}})
    resumed = advance(held, observation_event(task.ref, assigned, updated, "assign"), p.policy).after
    assert resumed.phase == Phase.READY and not resumed.question
    pushed = updated.model_copy(update={"review_revision": "push", "review_inputs": {"head": "b" * 40}})
    changed = advance(held, observation_event(task.ref, pushed, updated, "push"), p.policy).after
    assert changed.phase == Phase.READY and not changed.question


@pytest.mark.asyncio
async def test_one_evidenced_return_requires_response_and_current_checks(project):
    p, issue, obj, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    start = await decide(service, [], p.url(issue), "start", {}, None)
    await decide(service, [], p.url(issue), "start", {}, start["fingerprint"])
    initial = await p.read(issue)
    mr = p.source("mr", 7)
    url, head, base = p.url(mr), "c" * 40, "b" * 40
    fixed = dict(head=head, base=base, target="main")
    body = "Broken call\n\n" + p.review_marker(p.review_work(mr))
    attempt = Attempt(id="a", owner="o", generation=1, role="review", host="local", backend="test",
                      input_version=digest([fixed, p.instructions]), review_inputs=fixed, stopped=True, stop_evidence="exit",
                      submitted=dict(protocol=3, status="changes_requested", head=head, base=base, policy_sha=p.instructions,
                                     body=body, url=url + "#note_12", findings=[dict(required=True, evidence="trace",
                                                                                   location="x:1", impact="broken")]))
    review = Task(ref=TaskRef(source=mr, kind=TaskKind.REVIEW), attempt=attempt)
    p.previous = lambda ref: review if ref == review.ref else None
    replies = [dict(id=12, author={"id": 2}, body=body, created_at=1)]
    old_pages = p.api.pages
    successful = False

    async def pages(path):
        if path.endswith("/discussions"):
            return [{"notes": replies}]
        if "statuses?" in path and successful:
            return [{"name": "tests", "id": 8, "sha": head, "status": "success", "author": {"id": 4}}]
        return await old_pages(path)

    p.api.pages = pages
    old_request = p.api.request
    merged = False

    async def request(path, *args):
        if path.endswith("/approvals"):
            return {}
        if path == "/merge_requests/7":
            return {"web_url": url, "project_id": 1, "iid": 7, "title": "Fix", "sha": head, "target_branch": "main",
                    "diff_refs": {"base_sha": base}, "author": {"id": 42}, "state": "merged" if merged else "opened",
                    "merge_user": {"id": 42}, "merged_at": "2026-01-04T00:00:00Z"}
        return await old_request(path, *args)
    p.api.request = request
    task = Task(ref=TaskRef(source=issue), started=True)
    for version in (head, "d" * 40):
        head = version
        contract = initial.agreement.ref
        manifest = {"contract": contract, "items": [{"id": "code", "kind": "mr", "url": url, "version": head,
                     "criteria": ["runs"]}], "summary": "Repaired " + url + "#note_13"}
        await p.add_note(issue, trailer("workflow", dict(action="manifest", contract=contract, data=manifest)), False)
        obs = await p.read(issue)
        task = advance(task, observation_event(task.ref, obs, task.observation, "delivery"), p.policy).after
        assert task.rework_requests == {url: url + "#note_12"}
        if version == fixed["head"]:
            assert task.phase == Phase.READY and not task.manifest
        else:
            assert task.phase == Phase.WAITING_CONDITION and task.manifest
    merged = True
    for response, success, ready in [(False, True, False), (True, False, False), (True, True, True)]:
        if response and len(replies) == 1:
            replies.append(dict(id=13, author={"id": 42}, body="Fixed in d", created_at=2))
        successful = success
        obs = await p.read(issue)
        task = advance(task, observation_event(task.ref, obs, task.observation, "accept"), p.policy).after
        assert task.delivery_ready is ready
        assert not obs.change_evidence[url]["review"]
    assert task.phase == Phase.FINALIZING
    first_delivery = Task(ref=task.ref, started=True)
    latest = obs.model_copy(update={"decisions": [d for d in obs.decisions
                                                  if d.action != "manifest" or d.ref == task.manifest_ref]})
    submitted = advance(first_delivery, observation_event(task.ref, latest, None, "manual-first"), p.policy).after
    assert submitted.delivery_ready and submitted.phase == Phase.FINALIZING
    event = TaskEvent(task=task.ref, kind=EventKind.FINALIZATION_FAILED, id="timeout", at=task.clock_at,
                      data={"target": task.ref.key, "manifest": task.manifest_ref, "action": "close", "reason": "stale"})
    failed = advance(task, event, p.policy).after
    assert failed.phase == Phase.WAITING_INPUT
    assert failed.restrictions["finalization"].failure.model_dump() == {
        "action": "close", "target": task.ref.key, "reason": "stale",
    }

    replies[0]["author"] = {"id": 9}
    assert not (await p.read(issue)).change_evidence[url].get("feedback")
    replies[0]["author"] = {"id": 2}
    attempt.submitted.update(status="passed", findings=[])
    merged = False
    head = "e" * 40
    obs = await p.read(issue)
    changed = advance(task, observation_event(task.ref, obs, task.observation, "updated"), p.policy).after
    assert changed.phase == Phase.WAITING_INPUT and not changed.delivery_ready
    assert not obs.change_evidence[url]["review"] and obs.change_evidence[url]["prior_review"] == url + "#note_12"
    data = {"criteria": ["runs"], "reason": "Document the updated version"}
    check = await decide(service, [changed], p.url(issue), "rework", data, None)
    await decide(service, [changed], p.url(issue), "rework", data, check["fingerprint"])
    reopened = advance(changed, observation_event(task.ref, await p.read(issue), obs, "rework"), p.policy).after
    assert reopened.phase == Phase.READY and reopened.last_reply["answer"] == data["reason"]


@pytest.mark.asyncio
async def test_start_capabilities_and_live_prerequisite(project):
    p, issue, obj, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    url = p.url(issue)
    p.required_capabilities = {"compute": ["accelerator"]}
    obj["labels"].append("compute")
    with pytest.raises(ValueError, match="org/a missing execution capabilities: accelerator"):
        await decide(service, [], url, "start", {}, None)
    p.execution_capabilities.add("accelerator")
    obj["description"] += "\n## 前置工单\n- `org/a#8`"
    original = p.object
    state = "opened"

    async def read(ref):
        if ref.key == "8":
            return {"state": state}
        return await original(ref)

    p.object = read
    with pytest.raises(ValueError, match="Unmet prerequisite.*8"):
        await decide(service, [], url, "start", {}, None)
    state = "closed"
    preview = await decide(service, [], url, "start", {}, None)
    assert preview["data"]["dependencies"][0]["number"] == 8
    state = "opened"
    with pytest.raises(ValueError, match="Unmet prerequisite"):
        await decide(service, [], url, "start", {}, preview["fingerprint"])
    assert not notes and obj["labels"] == ["compute"]


@pytest.mark.parametrize("block", ["", "- bad", "- `org/a#0`", "- `org/a#8`\n- `org/a#8`"])
def test_invalid_prerequisites(block):
    assert draft_contract("Build\n## 前置工单\n" + block, [], "42") is None


async def started_issue(project):
    platform, ref, _, _ = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=platform)])
    url = platform.url(ref)
    preview = await decide(service, [], url, "start", {}, None)
    await decide(service, [], url, "start", {}, preview["fingerprint"])
    tr = TaskRef(source=ref)
    event = observation_event(tr, await platform.read(ref), None, "start")
    task = advance(Task(ref=tr), event, platform.policy).after
    task.started = True
    task.used_ms = 2345
    task.budget_ms += 1000
    task.attempt = Attempt(id="session", owner="lease-holder", generation=1, role="work", host="local",
                           backend="test", input_version="first", agreement_version=digest(task.agreement),
                           workspace="/checkout", stopped=True, stop_evidence="confirmed")
    platform.previous = lambda key: task if key == tr else None
    return service, task, url


async def reread(platform, before):
    ref, obs = (await platform.read_tasks(before.ref.source))[0]
    return advance(before, observation_event(ref, obs, before.observation, "read"), platform.policy).after


@pytest.mark.asyncio
@pytest.mark.parametrize("edit_body", [True, False])
async def test_amend_restores_withdrawn_route_and_preserves_independent_holds_and_lease(project, tmp_path, edit_body):
    p, issue, obj, notes = project
    service, task, url = await started_issue(project)
    args = parse_args(["--issue", url, "--decide", "amend"])
    pool = WorkspacePool(tmp_path, 1)
    pool.acquire(task, {}, external=True)
    pool.set_prepared(task, True, checkout={"path": "/checkout", "members": {"org/a": {"instance": "slot"}}})
    lease = pool.lease_path(task).read_bytes()
    task.used_ms = task.budget_ms + 1
    pause = await decide(service, [task], url, "pause", {}, None)
    recorded = await decide(service, [task], url, "pause", {}, pause["fingerprint"])
    paused = await reread(p, task)
    obj["labels"] = ["symphony:blocked"]
    if edit_body:
        obj["description"] += "\n- [ ] validated"
    history = [dict(id=12, action="remove", label={"name": "symphony:ready"}, user={"id": 3},
                    created_at="2026-01-02T00:00:02.500Z")]
    p.api.pages = AsyncMock(side_effect=lambda path: notes if "/notes?" in path else history)
    held = await reread(p, paused)
    assert not held.observation.routed and "external_routing" in held.restrictions
    assert ("agreement" in held.restrictions) == edit_body
    request = service, [held], args.issue, args.decide, {}
    preview = await decide(*request, None)
    assert not preview["description_changed"] and preview["previous_contract"]["ref"] == task.agreement.ref
    assert preview["data"]["issue_version"] == digest(obj["description"])
    assert obj["labels"] == ["symphony:blocked"] and len(notes) == 2
    result = await decide(*request, preview["fingerprint"])
    after = await reread(p, held)
    assert after.observation.routed and after.observation.agreement == after.agreement
    assert after.agreement.ref == result["recorded"] != task.agreement.ref
    assert after.started and after.attempt == task.attempt and after.phase == Phase.WAITING_INPUT
    assert (after.used_ms, after.budget_ms) == (task.used_ms, task.budget_ms)
    assert set(after.restrictions) == {recorded["recorded"]}
    assert after.restrictions == paused.restrictions and pool.lease_path(after).read_bytes() == lease
    assert len(notes) == 3
    with pytest.raises(ValueError, match="already authorized"):
        await decide(service, [after], url, "amend", {}, None)
    history.append({**history[0], "id": 13, "created_at": "2026-01-02T00:00:04Z"})
    withdrawn = await reread(p, after)
    assert not withdrawn.observation.routed and "external_routing" in withdrawn.restrictions
    obj["labels"].append("symphony:ready")
    rerouted = await reread(p, withdrawn)
    assert rerouted.observation.routed and "external_routing" in rerouted.restrictions


@pytest.mark.asyncio
async def test_amend_body_checks_owner_payload_and_live_revision_before_any_mutation(project):
    p, ref, obj, notes = project
    service, task, url = await started_issue(project)
    request = service, [task], url, "amend"
    original = obj["description"]
    data = {"description": "Revised\n- [ ] portable", "reason": "Owner approved"}
    for invalid in (None, [], {"description": " "}, {"description": False}, {"reason": []},
                    {"reason": "<!-- marker -->"}, {"description": "x<!-- y -->"}, {"title": "New"},
                    {"description": "test\n/close"}, {"description": "text\r/close"},
                    {"description": "text\0more"}, {**data, "reason": "/unassign"}):
        with pytest.raises(ValueError):
            await decide(*request, invalid, None)
    with pytest.raises(ValueError, match="already authorized"):
        await decide(*request, {"description": original}, None)
    preview = await decide(*request, data, None)
    assert preview["description_changed"] and preview["data"]["criteria"] == ["portable"]
    assert preview["previous_contract"]["criteria"] == ["runs"] and obj["description"] == original
    with pytest.raises(ValueError, match="Stale"):
        await decide(*request, {**data, "reason": "Other reason"}, preview["fingerprint"])
    obj["state"] = "closed"
    with pytest.raises(ValueError, match="open Issue"):
        await decide(*request, data, preview["fingerprint"])
    obj["state"] = "opened"
    p.api.current_user = AsyncMock(return_value="23")
    with pytest.raises(ValueError, match="owner"):
        await decide(*request, data, preview["fingerprint"])
    p.api.current_user.return_value = "42"
    obj["description"] = "concurrent edit A"
    pending = await decide(*request, data, None)
    obj["description"] = "concurrent edit B"
    with pytest.raises(ValueError, match="Stale"):
        await decide(*request, data, pending["fingerprint"])
    assert obj["description"] == "concurrent edit B" and len(notes) == 1
    preview = await decide(*request, data, None)
    result = await decide(*request, data, preview["fingerprint"])
    assert obj["description"] == data["description"] and "Owner approved" in notes[-1]["body"]
    assert len(notes) == 2 and result["recorded"] == (await p.read(ref)).agreement.ref
    updated = await reread(p, task)
    assert updated.phase == Phase.READY and updated.agreement.criteria == ["portable"]
    assert updated.attempt == task.attempt and updated.started and updated.used_ms == task.used_ms
    assert updated.budget_ms == task.budget_ms
    assert advance(updated, observation_event(updated.ref, updated.observation, updated.observation, "dup"), p.policy) is None


@pytest.mark.asyncio
async def test_amend_requires_prior_work_and_full_start_preflight(project):
    p, ref, obj, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    first = await reread(p, Task(ref=TaskRef(source=ref)))
    assert "agreement" in first.restrictions
    for tasks in ([], [first]):
        with pytest.raises(ValueError, match="Use start"):
            await decide(service, tasks, p.url(ref), "amend", {}, None)
    service, task, url = await started_issue(project)
    request = service, [task], url, "amend"
    original = obj["description"]
    with pytest.raises(ValueError, match="Unregistered"):
        await decide(*request, {"description": "## 交付仓库\n- `org/unknown`"}, None)
    obj["labels"].append("compute")
    data = {"description": "Check\n## 前置工单\n- `org/a#8`"}
    p.required_checkout_capabilities = {"compute": ["remote"]}
    with pytest.raises(ValueError, match="checkout execution capabilities"):
        await decide(*request, data, None)
    p.issue_capabilities = {"7": ["remote"]}
    p.required_capabilities = {"compute": ["builder"]}
    with pytest.raises(ValueError, match="execution capabilities: builder"):
        await decide(*request, data, None)
    p.execution_capabilities.add("builder")
    p.dependency_met = AsyncMock(side_effect=[False, True, False])
    with pytest.raises(ValueError, match="Unmet prerequisite"):
        await decide(*request, data, None)
    preview = await decide(*request, data, None)
    with pytest.raises(ValueError, match="Unmet prerequisite"):
        await decide(*request, data, preview["fingerprint"])
    assert p.dependency_met.await_count == 3 and len(notes) == 1 and obj["description"] == original


@pytest.mark.asyncio
async def test_amend_verifies_each_remote_write(project):
    p, _, obj, notes = project
    service, task, url = await started_issue(project)
    request = service, [task], url, "amend", {"description": "Another task"}
    obj["labels"] = ["symphony:blocked"]
    preview = await decide(*request, None)
    native = p.update_issue_description
    p.update_issue_description = AsyncMock()
    with pytest.raises(ValueError, match="update not confirmed"):
        await decide(*request, preview["fingerprint"])
    assert obj["labels"] == ["symphony:blocked"] and len(notes) == 1
    p.update_issue_description = native
    p.set_labels = AsyncMock()
    with pytest.raises(ValueError, match="not confirmed"):
        await decide(*request, preview["fingerprint"])
    assert not (await p.read(task.ref.source)).routed and len(notes) == 1


@pytest.mark.asyncio
async def test_amend_never_posts_after_explicit_rejection_or_preflight_race(project):
    p, _, obj, notes = project
    service, task, url = await started_issue(project)
    request = service, [task], url, "amend", {"description": "One-step update"}
    preview = await decide(*request, None)
    denied = NativeRequestError("/issues/7", "PUT", 403, False)
    p.update_issue_description = AsyncMock(side_effect=denied)
    with pytest.raises(NativeRequestError, match="403"):
        await decide(*request, preview["fingerprint"])
    p.update_issue_description.assert_awaited_once()
    p.update_issue_description.reset_mock()

    async def concurrent_edit(*args):
        obj["description"] = "Another editor changed the Issue during prerequisite checks"

    p.check_start = concurrent_edit
    with pytest.raises(ValueError, match="not confirmed"):
        await decide(*request, preview["fingerprint"])
    p.update_issue_description.assert_not_awaited()
    assert len(notes) == 1 and obj["description"].startswith("Another editor")


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["body", "route", "owner", "close"])
async def test_amend_requires_live_body_route_and_owner_after_comment(project, change):
    p, _, obj, notes = project
    service, task, url = await started_issue(project)
    obj["description"] = "Edited in the browser"
    request = service, [task], url, "amend", {}
    preview = await decide(*request, None)
    native = p.add_note

    async def race(*args):
        await native(*args)
        if change == "route":
            obj["labels"] = ["symphony:blocked"]
        elif change == "body":
            obj["description"] += " again"
        elif change == "owner":
            obj["assignees"][0]["id"] = 7
        else:
            obj.update(state="closed", closed_at="2026-01-02T00:00:04Z")

    p.add_note = race
    with pytest.raises(ValueError, match="not confirmed"):
        await decide(*request, preview["fingerprint"])
    assert len(notes) == 2


@pytest.mark.asyncio
async def test_amend_lost_replies_are_read_back_without_duplicate_writes(project):
    p, _, obj, notes = project
    service, task, url = await started_issue(project)
    obj["labels"] = ["symphony:blocked"]
    request = service, [task], url, "amend", {"description": "New scope"}
    preview = await decide(*request, None)
    native = p.api.request
    writes = []

    async def lose_response(path, method="GET", data=None):
        result = await native(path, method, data)
        if method != "GET":
            writes.append((method, list(data)))
            raise TimeoutError
        return result

    p.api.request = lose_response
    result = await decide(*request, preview["fingerprint"])
    assert writes == [("PUT", ["description"]), ("PUT", ["add_labels"]), ("POST", ["body"])]
    assert result["recorded"] == (await p.read(task.ref.source)).agreement.ref and len(notes) == 2


@pytest.mark.asyncio
async def test_amend_does_not_confirm_a_missing_or_foreign_note(project):
    p, _, obj, notes = project
    service, task, url = await started_issue(project)
    obj["description"] = "Changed"
    request = service, [task], url, "amend", {}
    preview = await decide(*request, None)
    native = p.add_note
    p.add_note = AsyncMock(side_effect=TimeoutError)
    with pytest.raises(ValueError, match="not confirmed"):
        await decide(*request, preview["fingerprint"])
    assert len(notes) == 1

    async def foreign(*args):
        await native(*args)
        notes[-1]["author"]["id"] = 33

    p.add_note = foreign
    with pytest.raises(ValueError, match="not confirmed"):
        await decide(*request, preview["fingerprint"])
    assert not (await p.read(task.ref.source)).agreement


@pytest.mark.asyncio
async def test_amend_custom_required_labels_and_stale_owner(project):
    p, _, obj, _ = project
    service, task, url = await started_issue(project)
    p.issue_labels = ["team:queue", "enabled"]
    obj["labels"] = ["team:queue", "symphony:blocked"]
    request = service, [task], url, "amend", {}
    preview = await decide(*request, None)
    assert preview["add_labels"] == ["enabled"]
    obj["assignees"][0]["id"] = 11
    with pytest.raises(ValueError, match="owner"):
        await decide(*request, preview["fingerprint"])
    obj["assignees"][0]["id"] = 42
    p.required_checkout_capabilities = {"enabled": ["runner"]}
    with pytest.raises(ValueError, match="runner"):
        await decide(*request, preview["fingerprint"])
    p.execution_capabilities.add("runner")
    await decide(*request, preview["fingerprint"])
    assert (await reread(p, task)).phase == Phase.READY


@pytest.mark.asyncio
@pytest.mark.parametrize("plain", [False, True])
async def test_amend_keeps_owner_controls_between_scheduler_polls(project, plain):
    p, ref, _, notes = project
    service, task, url = await started_issue(project)

    async def apply(action, data):
        preview = await decide(service, [task], url, action, data, None)
        return await decide(service, [task], url, action, data, preview["fingerprint"])

    await apply("budget", {"add_ms": 6000})
    if plain:
        await p.add_note(ref, "暂停任务", False)
    else:
        await apply("pause", {})
    await apply("amend", {"description": "New scope"})
    # A late command for the old contract must not be applied under the new one.
    await p.add_note(ref, trailer("workflow", {"contract": task.agreement.ref, "action": "budget",
                                              "data": {"add_ms": 100000}}), False)
    assert len(notes) == 5
    renewed = await reread(p, task)
    assert renewed.budget_ms == task.budget_ms + 6000
    assert [r.kind for r in renewed.restrictions.values()] == ["pause"]
    assert renewed.phase == Phase.WAITING_INPUT
    assert advance(renewed, observation_event(renewed.ref, renewed.observation, renewed.observation, "again"),
                   p.policy) is None


@pytest.mark.asyncio
async def test_amend_recognizes_only_verified_history_before_first_snapshot(project):
    p, issue, obj, notes = project
    service = SimpleNamespace(repositories=[SimpleNamespace(platform=p)])
    url = p.url(issue)
    start = await decide(service, [], url, "start", {}, None)
    first = await decide(service, [], url, "start", {}, start["fingerprint"])
    obj["description"] = "Edited before the scheduler's first read"
    original = notes[0]["body"]
    notes[0]["author"]["id"] = 8
    with pytest.raises(ValueError, match="Use start"):
        await decide(service, [], url, "amend", {}, None)
    notes[0]["author"]["id"] = 42
    notes[0]["body"] = original.replace("runs", "unverified")
    with pytest.raises(ValueError, match="Use start"):
        await decide(service, [], url, "amend", {}, None)
    notes[0]["body"] = original
    obs = await p.read(issue)
    assert obs.agreement is None and not obs.routed
    with pytest.raises(ValueError, match="amend"):
        await decide(service, [], url, "start", {}, None)
    preview = await decide(service, [], url, "amend", {}, None)
    assert preview["previous_contract"]["ref"] == first["recorded"]
    result = await decide(service, [], url, "amend", {}, preview["fingerprint"])
    renewed = await p.read(issue)
    assert result["recorded"] == renewed.agreement.ref and renewed.routed
    assert renewed.authorization.contract == first["recorded"]
    assert "previous_contract" not in renewed.source_data


@pytest.mark.asyncio
async def test_amend_preserves_adapter_ticket_but_only_a_fresh_receipt_can_resume(project, tmp_path, monkeypatch):
    from symphony.runtime import Runtime
    from symphony.tracker.decisions import timestamp_us
    # Observe withdrawal between the first and second native notes.
    monkeypatch.setattr("symphony.platform.now_ms", lambda: timestamp_us("2026-01-02T00:00:01.500Z") // 1000)
    p, _, obj, _ = project
    service, task, url = await started_issue(project)
    task.used_ms = task.budget_ms + 1
    task.intermediate = dict(id="wait", ticket="remote-id", contract=task.agreement.ref, since=10, continue_after="adapter")
    task.phase = Phase.WAITING_CONDITION
    obj["description"] = "Revised contract"
    held = await reread(p, task)
    request = service, [held], url, "amend", {}
    preview = await decide(*request, None)
    await decide(*request, preview["fingerprint"])
    # The native grant has landed, but the journal still contains both old holds.
    with pytest.raises(ValueError, match="already authorized"):
        await decide(*request, None)
    changed = await reread(p, held)
    assert changed.phase == Phase.WAITING_CONDITION and not changed.charging
    assert changed.intermediate == {**task.intermediate, "resume_contract": changed.agreement.ref}
    assert changed.attempt == task.attempt and not changed.attempt.bound_to(changed.agreement)
    stale = TaskEvent(task=task.ref, kind=EventKind.RECEIPT, at=changed.clock_at, id="old",
                      attempt_id=task.attempt.id, owner=task.attempt.owner, data=dict(action="condition", id="wait"))
    assert advance(changed, stale, p.policy) is None
    journal = Journal(tmp_path / "tasks.sqlite3")
    with journal.transaction() as db:
        journal.save_snapshot(db, changed, "seed", changed.clock_at)
    runtime = Runtime(Journal(journal.path))
    runtime.register_platform(p, 1, SimpleNamespace(actions=lambda _: []))
    runtime.condition_reader = AsyncMock(return_value={"wait": ""})
    await runtime._check_conditions()
    runtime.condition_reader.assert_awaited_once()
    runtime.reduce()
    resumed = journal.get(task.ref)
    assert resumed.phase == Phase.READY and not resumed.intermediate and resumed.used_ms == task.used_ms


@pytest.mark.asyncio
async def test_budget_named_pause_is_an_owner_decision(project):
    platform, issue, _, _ = project
    _, task, _ = await started_issue(project)
    task.used_ms = task.budget_ms + 1
    await platform.add_note(issue, trailer("workflow", dict(action="pause", contract=task.agreement.ref,
                                                           data={"restriction": "budget"})), False)
    paused = await reread(platform, task)
    assert paused.phase == Phase.WAITING_INPUT and paused.restrictions["budget"].kind == "pause"
