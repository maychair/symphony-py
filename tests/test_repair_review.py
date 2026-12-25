import asyncio
import hashlib
import shutil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.domain import Attempt, EventKind, Phase, TaskEvent, TaskKind, TaskRef, digest
from symphony.execution import WorkerExecution
from symphony.journal import Journal
from symphony.platform import now_ms, observation_event
from symphony.runtime import Runtime
from symphony.settings import Service
from symphony.tracker.decisions import trailer


BASE = "a" * 40
HEAD = "b" * 40
FIXED = {"base": BASE, "head": HEAD, "target": "main"}
TIME = "2026-03-01T00:00:"


@pytest.fixture
def isolated_gitlab_cli(tmp_path, monkeypatch):
    test_home = tmp_path / "home"
    cli = test_home / ".local" / "bin" / "glab"
    cli.parent.mkdir(parents=True)
    cli.write_text("#!/bin/sh\necho 'Unexpected glab call in simulated GitLab test' >&2\nexit 1\n")
    cli.chmod(0o700)
    monkeypatch.setenv("HOME", str(test_home))


async def configured_platform(tmp_path, backend, *, command=None, publish=True, rules="Fixed review instructions", **options):
    rules_file = tmp_path / "review-rules"
    rules_file.write_text(rules)
    service = object.__new__(Service)
    service.binding = SimpleNamespace(identity=backend, adapter=SimpleNamespace(validate=lambda *_: None))
    lane = {"enabled": True, "reviewer_id": 21, "publish_results": publish, "instruction_files": [str(rules_file)],
            "result_command": command, "model_settings": {"effort": "low"}, **options}
    raw = {"tracker": {"kind": "gitlab", "assignee": 22, "provider": {
        "project_path": "team/project", "repository_id": 1, "api_url": "https://gitlab.test",
        "delivery_publisher": 22, "task_workflow": True, "review_lane": lane, "delivery_checks": {"tests": 25},
    }}}
    platform, _ = await service._platform("example", raw, {}, tmp_path / "WORKFLOW.md")
    return platform, raw, service.binding


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
async def test_review_policy_is_independent_of_execution_and_reads_verifiable_old_receipts(tmp_path):
    first, _, _ = await configured_platform(tmp_path, "old-deployment", publish=False)
    platform, _, _ = await configured_platform(tmp_path, "new-deployment", publish=False)
    changed, _, _ = await configured_platform(tmp_path, "new-deployment", publish=False, command=["changed"])
    assert first.instructions == platform.instructions
    assert first.instructions != changed.instructions
    policies = [
        first.instructions,
        digest([["Fixed review instructions"], None, "old-deployment"]),
        digest([["Fixed review instructions"], None, {"effort": "low"}]),
    ]
    for policy_sha in policies:
        verdict = {"protocol": 3, "status": "passed", "head": HEAD, "base": BASE, "policy_sha": policy_sha}
        attempt = Attempt(id="a", owner="o", generation=1, role="review", host="local", backend="old-deployment",
                          input_version=digest([FIXED, policy_sha]), review_inputs=FIXED, stopped=True,
                          stop_evidence="confirmed stop", submitted={"status": "completed", "result": verdict})
        assert platform.stopped_review_result(attempt, FIXED) == verdict
        assert changed.stopped_review_result(attempt, FIXED) is None
        assert platform.stopped_review_result(attempt, {**FIXED, "target": "next"}) is None
        assert platform.stopped_review_result(attempt.model_copy(update={"stop_evidence": ""}), FIXED) is None
        bad = {"status": "failed", "result": verdict}
        assert platform.stopped_review_result(attempt.model_copy(update={"submitted": bad}), FIXED) is None


@pytest.fixture
def relocated_helper(tmp_path):
    source = b"print('review')\n"
    for name in ("old", "new"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "review.py").write_bytes(source)
    old = ["python3", str(tmp_path / "old/review.py")]
    current = ["python3", str(tmp_path / "new/review.py")]
    return current, {"command": old, "sha256": hashlib.sha256(source).hexdigest()}


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
@pytest.mark.parametrize("status", ["changes_requested", "passed"])
async def test_relocated_validator_recovers_only_published_history(tmp_path, relocated_helper, status):
    command, pin = relocated_helper
    old, _, _ = await configured_platform(tmp_path, "old", command=pin["command"])
    current, _, _ = await configured_platform(tmp_path, "new", command=command)
    options = dict(command=command, publisher_id=21, previous_result_command=pin)
    platform, _, _ = await configured_platform(tmp_path, "new", **options)
    changed, _, _ = await configured_platform(tmp_path, "new", **options, rules="New policy")
    assert old.instructions == current.instructions == platform.instructions
    legacy = digest([["Fixed review instructions"], pin["command"]])
    mr = platform.source("mr", 7)
    url = platform.url(mr)
    body = status + "\n\n" + platform.review_marker(platform.review_work(mr))
    finding = dict(required=True, location="x:1", evidence="trace", impact="broken")
    verdict = dict(protocol=3, status=status, head=HEAD, base=BASE, policy_sha=legacy,
                   body=body, url=url + "#note_3", findings=[finding] if status == "changes_requested" else [])
    attempt = Attempt(id="a", owner="o", generation=1, role="review", host="local", backend="old",
                      input_version=digest([FIXED, legacy]), review_inputs=FIXED, stopped=True,
                      stop_evidence="confirmed stop", submitted=verdict)
    submitted = {**verdict, "policy_sha": current.instructions}
    existing = attempt.model_copy(update={"input_version": digest([FIXED, current.instructions]),
                                          "submitted": submitted})
    assert platform.stopped_review_result(existing, FIXED, status=status) == submitted
    notes = [
        dict(id=3, author={"id": 21}, body=body, created_at=TIME + "01Z", url=verdict["url"]),
        dict(id=4, author={"id": 22}, body="Other", created_at=TIME + "02Z", url=url + "#note_4"),
        dict(id=5, author={"id": 20}, body="Fixed", created_at=TIME + "03Z", url=url + "#note_5"),
    ]
    review = SimpleNamespace(attempt=attempt)
    for repo in (old, current, changed, platform):
        repo.native_checks = AsyncMock(return_value=([], []))
        repo.notes = AsyncMock(return_value=notes)
        repo.previous = lambda ref: review
    change = {**FIXED, "head": "c" * 40, "author": "20"}
    empty = dict(head=change["head"], checks=[], review=[])
    assert await current.change_evidence(mr, change) == empty
    assert await changed.change_evidence(mr, change) == empty
    if status == "passed":
        expected = {**empty, "prior_review": verdict["url"]}
        assert platform.stopped_review_result(attempt, FIXED) is None
        for revision in (FIXED, {**FIXED, "base": "d" * 40}, {**FIXED, "head": ""}, {**FIXED, "head": "unknown"}):
            assert await platform.change_evidence(mr, revision) == {**empty, "head": revision["head"]}
        review.attempt = existing
        assert await platform.change_evidence(mr, FIXED) == {**empty, "head": HEAD, "review": [verdict["url"]]}
        review.attempt = attempt
    else:
        expected = {**empty, "feedback": {"head": HEAD, "url": verdict["url"]}, "responses": [url + "#note_5"]}
        review.attempt = attempt.model_copy(update={"submitted": {**verdict, "findings": []}})
        assert await platform.change_evidence(mr, change) == empty
        review.attempt = attempt
    assert await old.change_evidence(mr, change) == empty
    assert await platform.change_evidence(mr, change) == expected
    assert await platform.change_evidence(platform.source("mr", 8), change) == empty
    assert attempt.submitted == verdict and attempt.input_version == digest([FIXED, legacy])
    assert await platform.change_evidence(mr, {**change, "target": "other"}) == empty
    for invalid in ({"input_version": digest([FIXED, current.instructions])}, {"stop_evidence": ""}, {"stopped": False},
                    {"submitted": {**verdict, "status": "completed"}}, {"submitted": {**verdict, "head": change["head"]}}):
        review.attempt = attempt.model_copy(update=invalid)
        assert await platform.change_evidence(mr, change) == empty
    review.attempt = attempt
    for invalid in ({"author": {"id": 22}}, {"body": "edited\n\n" + platform.review_marker(platform.review_work(mr))},
                    {"url": url + "#note_6"}):
        platform.notes.return_value = [{**notes[0], **invalid}, *notes[1:]]
        assert await platform.change_evidence(mr, change) == empty


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
@pytest.mark.parametrize("modified", ["old", "new", "both"])
async def test_relocated_validator_checks_both_files_against_the_pin(tmp_path, relocated_helper, modified):
    current, pin = relocated_helper
    for name in ("old", "new"):
        if modified in (name, "both"):
            (tmp_path / name / "review.py").write_bytes(b"print('modified')\n")
    with pytest.raises(ValueError, match="sha256"):
        await configured_platform(tmp_path, "new", command=current, publisher_id=21, previous_result_command=pin)


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
async def test_relocated_validator_rejects_other_command_changes(tmp_path, relocated_helper):
    current, pin = relocated_helper
    old = pin["command"]
    for command in (["python", old[1]], [*old, "--other"], ["python3", "old/review.py"],
                    ["python3", str(tmp_path / "missing.py")], current, "python3", []):
        with pytest.raises(ValueError, match="previous_result_command"):
            await configured_platform(tmp_path, "new", command=current, publisher_id=21,
                                      previous_result_command={**pin, "command": command})
    with pytest.raises(ValueError, match="publisher"):
        await configured_platform(tmp_path, "new", command=current, previous_result_command=pin)


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
async def test_validated_review_submission_unblocks_native_issue_acceptance(tmp_path):
    validator = tmp_path / "validate.py"
    validator.write_text(
        "import json,sys\n"
        "with open(sys.argv[2]) as source: doc = json.load(source)\n"
        "record = doc['record']\n"
        "print(json.dumps({**{k: record[k] for k in ('base', 'head', 'policy_sha')},"
        "'protocol': 3, 'status': 'passed', 'body': 'Verified.'}))\n"
    )
    platform, raw, binding = await configured_platform(tmp_path, "deployment", command=[shutil.which("python3"), str(validator)])
    issue, change = platform.source("issue", 4), platform.source("mr", 7)
    issue_url, change_url = platform.url(issue), platform.url(change)
    change_state = "opened"
    review_notes, issue_notes = [], []
    labels = [{"id": 1, "action": "add", "label": {"name": "symphony:ready"},
               "created_at": TIME + "01Z", "user": {"id": 22}}]

    async def request(path):
        if path == "/issues/4":
            return {"project_id": 1, "iid": 4, "web_url": issue_url, "title": "Issue", "description": "Repair.",
                    "state": "opened", "labels": ["symphony:ready"], "created_at": TIME + "00Z",
                    "assignees": [{"id": 22, "username": "owner"}]}
        if path == "/merge_requests/7/approvals":
            return {"approved_by": []}
        assert path == "/merge_requests/7"
        return {"project_id": 1, "iid": 7, "web_url": change_url, "title": "Change", "state": change_state,
                "sha": HEAD, "diff_refs": {"base_sha": BASE}, "target_branch": "main",
                "author": {"id": 20}, "reviewers": [{"id": 21, "username": "reviewer"}]}

    async def pages(path):
        if path == "/issues/4/resource_label_events":
            return labels
        if path == "/issues/4/notes?order_by=created_at&sort=asc":
            return issue_notes
        if path == "/merge_requests/7/versions":
            return []
        if path == f"/repository/commits/{HEAD}/statuses?all=true":
            return [{"id": 2, "name": "tests", "author": {"id": 25}, "sha": HEAD, "status": "success"}]
        if path.endswith("/discussions"):
            return [{"notes": review_notes}]
        assert path.endswith("/diffs")
        return [{"new_path": "file.py", "diff": "+show fixed behavior"}]

    platform.api = SimpleNamespace(request=request, pages=pages)
    runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"), shadow=True)
    worker = WorkerExecution(runtime, platform, raw, "", tmp_path / "runs", {}, binding)
    runtime.register_platform(platform, 1, worker)
    review_ref, obs = (await platform.read_tasks(change))[0]
    runtime.internal(observation_event(review_ref, obs, None, "review-in"))
    runtime.reduce()
    ready = runtime.journal.get(review_ref)
    runtime.internal(TaskEvent(task=review_ref, kind=EventKind.CLAIM, at=now_ms(), id="claim",
                               owner="owner", attempt_id="attempt", source_version=obs.review_revision,
                               data={"version": ready.version}))
    runtime.reduce()
    task = runtime.journal.get(review_ref)
    assert task.phase == Phase.RUNNING
    worker._running[task.attempt.id] = (asyncio.Event(), asyncio.current_task())

    async def publish(task, kind, body):
        assert kind == "review"
        worker.event(task, EventKind.PUBLICATION, {"key": "verified", "kind": kind, "body": body})
        review_notes.append({"id": 3, "body": body, "created_at": TIME + "02Z", "author": {"id": 21}})
        return {"url": change_url + "#note_3"}
    worker._artifact = publish

    worker.pool.acquire(task, {})
    await worker._tool(task, "review_finish", {"axes": {}})
    persisted = runtime.journal.get(review_ref)
    assert persisted.attempt.submitted["protocol"] == 3
    assert persisted.attempt.submitted["url"] == change_url + "#note_3"

    change_state = "merged"
    issue_ref = TaskRef(source=issue, kind=TaskKind.WORK)
    agreement = (await platform.read(issue)).agreement
    manifest = {"contract": agreement.ref, "items": [{"id": "code", "kind": "mr", "version": HEAD,
                                                      "url": change_url, "criteria": ["Repair."]}]}
    issue_notes.append({"id": 10, "author": {"id": 22}, "created_at": TIME + "03Z", "updated_at": TIME + "03Z",
                        "body": trailer("workflow", {"action": "manifest", "contract": agreement.ref, "data": manifest})})
    labels.append({"id": 2, "action": "add", "label": {"name": "symphony:accept"},
                   "created_at": TIME + "04Z", "user": {"id": 22}})

    before = await platform.read(issue)
    assert before.change_evidence[change_url] == {"head": HEAD, "checks": [2], "review": []}
    runtime.internal(observation_event(issue_ref, before, None, "before-stop"))
    runtime.reduce()
    assert not runtime.journal.get(issue_ref).delivery_ready
    worker.event(task, EventKind.STOPPED, evidence="verified worker exit")

    after = await platform.read(issue)
    assert after.change_evidence[change_url] == {"head": HEAD, "checks": [2], "review": [change_url + "#note_3"]}
    runtime.internal(observation_event(issue_ref, after, before, "after-stop"))
    runtime.reduce()
    issue_task = runtime.journal.get(issue_ref)
    assert issue_task.delivery_ready
    assert issue_task.accepted_ref == issue_task.manifest_ref and issue_task.phase == Phase.FINALIZING

    review_notes[0]["body"] = "Edited result"
    assert not (await platform.read(issue)).change_evidence[change_url]["review"]


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ("gitlab", "github"))
async def test_forge_discovery_keeps_native_issue_and_review_scope(provider):
    from symphony.domain import Policy
    from symphony.tracker.forges import GitHubPlatform, GitLabPlatform

    lab = provider == "gitlab"
    key = "iid" if lab else "number"
    calls = []

    async def pages(route):
        calls.append(route)
        if route.startswith("/issues?"):
            return [{key: 10}] if lab else [
                {"number": 10}, {"number": 11, "pull_request": {}},
            ]
        if lab:
            return [{key: 12}]
        return [
            {"number": 12, "requested_reviewers": [{"id": 21}]},
            {"number": 13, "requested_reviewers": [{"id": 22}]},
        ]

    cls = GitLabPlatform if lab else GitHubPlatform
    platform = cls("repo", "1", Policy(review_enabled=True), host=f"{provider}.test", slug="team/repo",
                   api=SimpleNamespace(pages=pages), provider={"review_lane": {"reviewer_id": 21}}, interval_ms=100, web_base=f"https://{provider}.test/team/repo",
                   instructions="checks")
    found = {(ref.kind, ref.key) for ref in await platform.list_refs()}
    expected = {("issue", "10"), (platform.change_kind, "12")}
    if lab:
        assert calls[-1] == "/merge_requests?state=opened&reviewer_id=21"
    else:
        assert calls[-1] == "/pulls?state=open"
    assert found == expected


@pytest.mark.asyncio
async def test_targeted_repository_read_uses_custom_read():
    from symphony.domain import Policy
    from symphony.tracker.forges import GitHubPlatform

    class NormalizingPlatform(GitHubPlatform):
        async def read(self, ref, **options):
            obs = await super().read(ref, **options)
            return obs.model_copy(update={"title": "normalized"})

        async def object(self, ref):
            return {"title": "native", "description": "", "url": self.url(ref), "state": "open",
                    "assignees": [], "reviewers": [], "author": "12", **FIXED}

        async def notes(self, ref):
            return []

    platform = NormalizingPlatform("repo", "1", Policy(), host="github.test", slug="team/repo", api=None,
                                   provider={}, interval_ms=100, web_base="https://github.test/team/repo",
                                   instructions="checks")
    ref = platform.source("pr", "1")
    direct = await platform.read(ref)
    event, = await platform.read_events(ref, "scan:1")
    assert direct.title == "normalized"
    assert event.native_observation() == direct


@pytest.mark.asyncio
@pytest.mark.parametrize("description", [
    '<!--symphony-plan\n{}\n-->',
    '<!--  symphony-contract\n{"parent": {}}\n-->',
    '<!-- symphony-contract malformed -->',
])
async def test_retired_or_malformed_plan_cannot_become_an_issue_task(description, monkeypatch):
    from symphony.domain import Observation, Policy
    from symphony.tracker.forges import GitHubPlatform

    platform = GitHubPlatform("repo", "1", Policy(), host="example.test", slug="team/repo", api=None,
                              provider={}, interval_ms=100, web_base="https://example.test/team/repo",
                              instructions="")
    ref = platform.source("issue", 1)

    async def read(source, **_):
        return Observation(source=source, description=description, routed=True, board_member=True)

    monkeypatch.setattr(platform, "read", read)
    (_, observation), = await platform.read_tasks(ref)
    assert not observation.routed and not observation.board_member and observation.agreement is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
async def test_script_policy_binds_content_interpreter_and_arguments(tmp_path, relocated_helper):
    current, pin = relocated_helper

    async def policy(command):
        platform, _, _ = await configured_platform(tmp_path, "backend", command=command)
        return platform.instructions

    command = ["python3", "-I", current[1], "--strict"]
    expected = await policy(command)
    assert await policy(["python3", "-I", pin["command"][1], "--strict"]) == expected
    for other in (["python", *command[1:]], [*current, "--strict"], [*command, "extra"]):
        assert await policy(other) != expected
    for other in (["python3", "-m", "module"], ["python3", "-c", "pass"], ["other", current[1]]):
        assert await policy(other) == digest([["Fixed review instructions"], other])
    (tmp_path / "new/review.py").write_text("changed")
    assert await policy(command) != expected
    (tmp_path / "new/review.py").unlink()
    with pytest.raises(ValueError, match="sha256"):
        await policy(command)


@pytest.mark.asyncio
@pytest.mark.usefixtures("isolated_gitlab_cli")
async def test_multiple_legacy_commands_require_every_pin_and_never_approve_current_head(tmp_path, relocated_helper):
    command, first = relocated_helper
    other = tmp_path / "other.py"
    shutil.copyfile(command[1], other)
    second = {**first, "command": ["python3", str(other)]}

    async def load(pins):
        platform, _, _ = await configured_platform(tmp_path, "new", command=command, publisher_id=21,
                                                   previous_result_commands=pins)
        return platform

    platform = await load([first, second])
    for pin in (first, second):
        sha = digest([["Fixed review instructions"], pin["command"]])
        verdict = dict(protocol=3, status="passed", head=HEAD, base=BASE, policy_sha=sha)
        attempt = Attempt(id="a", owner="o", generation=1, role="review", host="local", backend="old",
                          input_version=digest([FIXED, sha]), review_inputs=FIXED, stopped=True,
                          stop_evidence="confirmed stop", submitted=verdict)
        assert platform.stopped_review_result(attempt, FIXED, current_head=HEAD) is None
        assert platform.stopped_review_result(attempt, FIXED, current_head="c" * 40) == verdict
        attempt.submitted["status"] = "changes_requested"
        assert platform.stopped_review_result(attempt, FIXED, status="changes_requested")
    for malformed in (first, None, [first, None], [first, {**second, "sha256": "0" * 64}]):
        with pytest.raises(ValueError, match="previous_result_command"):
            await load(malformed)
    other.write_text("changed")
    with pytest.raises(ValueError, match="sha256"):
        await load([first, second])
