import asyncio
import shutil
from types import SimpleNamespace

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


async def configured_platform(tmp_path, backend, *, command=None, publish=True, rules="Fixed review instructions"):
    rules_file = tmp_path / "review-rules"
    rules_file.write_text(rules)
    service = object.__new__(Service)
    service.binding = SimpleNamespace(identity=backend, adapter=SimpleNamespace(validate=lambda *_: None))
    lane = {"enabled": True, "reviewer_id": 21, "publish_results": publish, "instruction_files": [str(rules_file)],
            "result_command": command, "model_settings": {"effort": "low"}}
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
        (first.instructions, first.instructions, False),
        (digest([["Fixed review instructions"], None, "old-deployment"]),
         digest([["Fixed review instructions"], None, "old-deployment"]), False),
        (digest([["Fixed review instructions"], None, {"effort": "low"}]),
         digest([["Fixed review instructions"], None, {"effort": "low"}]), False),
        (digest(["Fixed review instructions"]), first.instructions, True),
    ]
    for policy_sha, pinned, legacy in policies:
        verdict = {"protocol": 3, "status": "passed", "head": HEAD, "base": BASE, "policy_sha": policy_sha}
        attempt = Attempt(id="a", owner="o", generation=1, role="review", host="local", backend="old-deployment",
                          input_version=digest([FIXED, pinned]), review_inputs=FIXED, stopped=True,
                          stop_evidence="confirmed stop", submitted={"status": "completed", "result": verdict}, legacy=legacy)
        assert platform.stopped_review_result(attempt, FIXED) == verdict
        assert changed.stopped_review_result(attempt, FIXED) is None
        assert platform.stopped_review_result(attempt, {**FIXED, "target": "next"}) is None
        assert platform.stopped_review_result(attempt.model_copy(update={"stop_evidence": ""}), FIXED) is None
        bad = {"status": "failed", "result": verdict}
        assert platform.stopped_review_result(attempt.model_copy(update={"submitted": bad}), FIXED) is None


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
@pytest.mark.parametrize("cleanup", (False, True))
async def test_forge_discovery_keeps_native_issue_and_review_scope(provider, cleanup):
    from symphony.domain import Policy
    from symphony.tracker.forges import GitHubPlatform, GitLabPlatform

    lab = provider == "gitlab"
    key = "iid" if lab else "number"
    calls = []

    async def pages(route):
        calls.append(route)
        if route.startswith("/issues?"):
            return [{key: 10 + int("legacy" in route)}] if lab else [
                {"number": 10}, {"number": 11, "pull_request": {}},
            ]
        if lab:
            return [{key: 12}] + ([{key: 13}] if cleanup else [])
        return [
            {"number": 12, "requested_reviewers": [{"id": 21}]},
            {"number": 13, "requested_reviewers": [{"id": 22}]},
        ]

    cls = GitLabPlatform if lab else GitHubPlatform
    platform = cls("repo", "1", Policy(review_enabled=True), host=f"{provider}.test", slug="team/repo",
                   api=SimpleNamespace(pages=pages), provider={"active_states": ["legacy"], "merge_cleanup": cleanup,
                   "review_lane": {"reviewer_id": 21}}, interval_ms=100, web_base=f"https://{provider}.test/team/repo",
                   instructions="checks")
    found = {(ref.kind, ref.key) for ref in await platform.list_refs()}
    expected = {("issue", "10"), (platform.change_kind, "12")}
    if lab:
        expected.add(("issue", "11"))
        assert calls[-1] == "/merge_requests?state=opened" + ("" if cleanup else "&reviewer_id=21")
    else:
        assert calls[-1] == "/pulls?state=open"
        assert not any("legacy" in route for route in calls)
    if cleanup:
        expected.add((platform.change_kind, "13"))
    assert found == expected


@pytest.mark.asyncio
async def test_partial_merge_poll_does_not_advance_watermark():
    from symphony.domain import Observation, Policy, TaskKind
    from symphony.tracker.forges import GitLabPlatform
    from symphony.tracker.repository import NativeRequestError

    platform = GitLabPlatform("repo", "1", Policy(), host="gitlab.test", slug="team/repo", api=None,
                              provider={"merge_cleanup": True}, interval_ms=100,
                              web_base="https://gitlab.test/team/repo", instructions="checks")
    merged, failed = (platform.source("mr", value) for value in (1, 2))
    cursor = {"merge_poll_start": 100, "merge_poll_cursor": 200}
    emitted = []

    class ScanFinished(Exception):
        pass

    async def recent(since):
        assert since == 100
        if emitted:
            raise ScanFinished
        return [merged, failed]

    async def list_refs():
        return []

    async def read_tasks(ref):
        if ref == failed:
            raise NativeRequestError("/merge_requests/2", "GET", 500, False)
        obs = Observation(source=ref, native_state="merged", source_data={"merged_at": 2000})
        return [(TaskRef(source=ref, kind=TaskKind.REVIEW), obs)]

    async def emit(events, storage):
        emitted.append((events, dict(storage)))

    platform.merged_refs, platform.list_refs, platform.read_tasks = recent, list_refs, read_tasks
    with pytest.raises(ScanFinished):
        await platform.listen(cursor, emit)
    (events, saved), = emitted
    assert [event.task.source for event in events] == [merged]
    assert events[0].native_observation().source_data["merge_cleanup_scan"] is True
    assert saved["merge_poll_cursor"] == cursor["merge_poll_cursor"]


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
