import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.cli import parse_args, run
from symphony.coordination import decide, status
from symphony.settings import Service
from symphony.domain import Attempt, EventKind, Observation, Phase, Policy, Restriction, Task, TaskEvent, TaskKind, TaskRef, digest
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.platform import observation_event
from symphony.tracker.decisions import draft_contract, trailer
from symphony.tracker.forges import GitLabPlatform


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
            obj["labels"].append(data["add_labels"])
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
    assert "budget" in task.restrictions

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
