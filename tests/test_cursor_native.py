import asyncio
import json
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

from symphony.cursor_native import CursorNative
from symphony.domain import EventKind, Observation, Phase, Policy, TaskKind, TaskRef
from symphony.execution import WorkerExecution
from symphony.execution_adapter import ExecutionBinding
from symphony.journal import Journal
from symphony.platform import now_ms, observation_event
from symphony.runtime import Runtime
from symphony.tracker.forges import GitLabPlatform
from symphony.transports import ProtocolError


FAKE_CLI = """
import json
import os
import sys
import time

session = sys.argv[sys.argv.index('--resume') + 1] if '--resume' in sys.argv else 'first-session'

def emit(**event):
    print(json.dumps(dict(event, session_id=session)), flush=True)

emit(type='system', subtype='init', cwd=os.getcwd(), model='Auto')
if 'LONG_RUNNING' in sys.argv[-1]:
    time.sleep(60)
if 'MISSING_GOAL_RECEIPT' not in sys.argv[-1]:
    emit(type='tool_call', subtype='completed', tool_call={
        'updateGoalToolCall': {'result': {'success': {'status': 'GOAL_STATUS_COMPLETE'}}},
    })
submission = json.dumps({'tool': 'workflow_submit', 'arguments': {'items': []}})
emit(type='assistant', message={'content': [{'type': 'text', 'text': submission}]})
emit(type='result', subtype='success', result='Progress followed by ' + submission, request_id='turn-1')
"""


def execution_config(directory, cli=None):
    config = directory / "execution.json"
    options = {"command": f"{sys.executable} {cli}"} if cli else {"command": sys.executable}
    config.write_text(json.dumps({"adapter": "symphony.cursor_native:CursorAdapter", "options": options}))
    return ExecutionBinding.load(config)


def test_can_resume_requires_receipt_and_matching_workspace(tmp_path):
    adapter = execution_config(tmp_path).adapter
    previous = {"stop": {"native_state": "stopped"}, "workspace": str(tmp_path)}
    assert adapter.can_resume(previous, tmp_path) is False
    previous["stop"]["resumable"] = False
    assert adapter.can_resume(previous, tmp_path) is False
    previous["stop"]["resumable"] = True
    assert adapter.can_resume(previous, tmp_path) is True
    assert adapter.can_resume(previous, tmp_path / "other") is False


@pytest.fixture
def native(tmp_path):
    (tmp_path / '.git').mkdir()
    cli = tmp_path / 'fake_cli.py'
    cli.write_text(FAKE_CLI)
    return CursorNative({'command': f'{sys.executable} {cli}'}, tmp_path, {})


@pytest.mark.asyncio
async def test_resumes_bound_session_and_submits_after_stop(native):
    received = []

    async def submit(name, args):
        assert native.proc.returncode == 0
        received.append((name, args))

    await native.connect()
    await native.bind('saved-session')
    await native.launch('Develop the declared change', True)
    try:
        await native.consume(submit, lambda _: None)
        assert received == [('workflow_submit', {'items': []})]
        assert await native.halt() == {
            'native_state': 'stopped', 'thread': 'saved-session', 'turn': 'turn-1',
            'backend': 'cursor', 'resumable': True,
        }
    finally:
        await native.end()


@pytest.mark.asyncio
async def test_rejects_success_without_goal_receipt(native):
    async def submit(*_):
        pytest.fail('Incomplete Goal reached submission')

    await native.connect()
    await native.launch('MISSING_GOAL_RECEIPT', True)
    try:
        with pytest.raises(ProtocolError, match='Goal completion'):
            await native.consume(submit, lambda _: None)
        assert (await native.halt())['resumable'] is False
    finally:
        await native.end()


@pytest.mark.asyncio
async def test_interruption_stops_process_and_does_not_resume_unfinished_goal(native):
    received = asyncio.Event()

    async def submit(*_):
        pytest.fail('Interrupted Goal reached submission')

    await native.connect()
    await native.launch('LONG_RUNNING', True)
    command = asyncio.create_task(native.consume(submit, lambda _: received.set()))
    try:
        await asyncio.wait_for(received.wait(), 5)
        command.cancel()
        await asyncio.gather(command, return_exceptions=True)
        receipt = await native.halt()
        assert native.proc.returncode is not None
        assert receipt['thread'] == 'first-session'
        assert receipt['resumable'] is False
    finally:
        await native.end()


@pytest.mark.asyncio
async def test_cursor_review_publishes_only_through_host(tmp_path):
    platform = SimpleNamespace(policy=SimpleNamespace(publish_results=True))
    raw = {'tracker': {'provider': {'review_lane': {}}}}
    worker = WorkerExecution(None, platform, raw, '', tmp_path, {}, execution_config(tmp_path))
    context = {'files': [{'patch_available': True}], 'marker': '<!-- fixed review -->'}
    platform.review_context = AsyncMock(return_value=context)
    worker._tool = AsyncMock(side_effect=[{'url': 'https://gitlab.test/mr/1#note_2'}, {'recorded': True}])
    task = object()
    result = await worker._finish_review(task, {'status': 'passed', 'body': 'Checked fixed diff'})
    assert result == {'recorded': True}
    body = 'Checked fixed diff\n\n<!-- fixed review -->'
    assert worker._tool.await_args_list == [
        call(task, 'publish_evidence', {'body': body}),
        call(task, 'workflow_submit', {'status': 'passed', 'body': body, 'url': 'https://gitlab.test/mr/1#note_2'}),
    ]
    context['files'][0]['patch_available'] = False
    worker._tool.reset_mock()
    with pytest.raises(ValueError, match='unavailable patches'):
        await worker._finish_review(task, {'status': 'passed', 'body': 'Incomplete'})
    worker._tool.assert_not_awaited()


@pytest.mark.asyncio
async def test_gitlab_review_claim_runs_cursor_and_reads_back_comment(tmp_path):
    url = 'https://gitlab.test/team/project/-/merge_requests/7'
    notes = []

    async def request(path, method='GET', data=None):
        if method == 'POST':
            assert path == '/merge_requests/7/notes'
            notes.append({'id': 1, 'body': data['body'], 'created_at': '2026-12-01T12:00:00Z',
                          'author': {'id': 21}})
            return notes[0]
        assert path == '/merge_requests/7'
        return {'project_id': 1, 'iid': 7, 'web_url': url, 'title': 'Change total', 'state': 'opened',
                'sha': 'b' * 40, 'diff_refs': {'base_sha': 'a' * 40}, 'target_branch': 'main',
                'author': {'id': 20}, 'reviewers': [{'id': 21, 'username': 'reviewer'}]}

    async def pages(path):
        if path.endswith('/discussions'):
            return [{'notes': notes}]
        assert path.endswith('/diffs')
        return [{'new_path': 'total.py', 'diff': '+return a - b'}]

    lane = {'reviewer_id': 21}
    platform = GitLabPlatform('example', '1', Policy(backend='cursor', review_enabled=True),
                              host='gitlab.test', slug='team/project', api=SimpleNamespace(request=request, pages=pages),
                              provider={'review_lane': lane}, interval_ms=100, web_base='https://gitlab.test/team/project',
                              instructions='c' * 64)
    cli = tmp_path / 'review_cli.py'
    cli.write_text(FAKE_CLI.replace("{'items': []}", "{'status': 'changes_requested', 'body': 'Use addition.'}"))
    runtime = Runtime(Journal(tmp_path / 'tasks.sqlite3'))
    binding = execution_config(tmp_path, cli)
    platform.policy.backend = binding.identity
    worker = WorkerExecution(runtime, platform, {'tracker': {'provider': {'review_lane': lane}}}, '', tmp_path / 'run', {}, binding)
    runtime.register_platform(platform, 1, worker)
    ref, obs = (await platform.read_tasks(platform.source('mr', 7)))[0]
    runtime.internal(observation_event(ref, obs, None, 'first-read'))
    runtime.reduce()
    runtime.schedule(now_ms())
    effects = asyncio.create_task(runtime._effects())
    try:
        async with asyncio.timeout(5):
            while True:
                runtime.reduce()
                task = runtime.journal.get(ref)
                if task and task.stopped and task.review_result and notes:
                    _, fresh = (await platform.read_tasks(ref.source))[0]
                    runtime.internal(observation_event(ref, fresh, obs, 'native-comment-readback'))
                    runtime.reduce()
                    task = runtime.journal.get(ref)
                    break
                await asyncio.sleep(0.05)
        assert task.ref.kind == TaskKind.REVIEW
        assert task.attempt.backend == binding.identity
        assert task.phase == Phase.COMPLETED
        assert task.review_url == url + '#note_1'
        assert [note['body'] for note in notes] == ['Use addition.\n\n' + obs.review_marker]
    finally:
        runtime.stop.set()
        await effects
        await worker.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('ready_actor,repair_checkout', [(21, False), (22, False), (21, True)])
async def test_gitlab_ready_issue_runs_cursor_and_registers_pinned_mr(tmp_path, ready_actor, repair_checkout):
    root = 'https://gitlab.test/team/project'
    head = 'b' * 40
    notes = []
    labels = ['symphony:ready']

    async def request(path, method='GET', data=None):
        if path == '/issues/8/notes' and method == 'POST':
            notes.append({'id': 1, 'body': data['body'], 'created_at': '2026-12-01T12:02:00Z',
                          'updated_at': '2026-12-01T12:02:00Z', 'author': {'id': 22}})
            return notes[-1]
        if path == '/issues/8' and method == 'PUT':
            labels[:] = sorted((set(labels) | set(data.get('add_labels', '').split(',')))
                               - set(data.get('remove_labels', '').split(',')) - {''})
            return {}
        if path == '/issues/8':
            return {'project_id': 1, 'iid': 8, 'web_url': root + '/-/issues/8', 'title': 'Change total',
                    'description': '- [ ] restore addition', 'state': 'opened', 'labels': labels,
                    'created_at': '2026-12-01T12:00:00Z', 'assignees': [{'id': 21, 'username': 'owner'}]}
        if path == '/merge_requests/7':
            return {'project_id': 1, 'iid': 7, 'web_url': root + '/-/merge_requests/7', 'title': 'Change total',
                    'state': 'opened', 'sha': head, 'diff_refs': {'base_sha': 'a' * 40}, 'target_branch': 'main',
                    'author': {'id': 22}}
        assert path == '/merge_requests/7/approvals'
        return {}

    async def pages(path):
        if path.startswith('/issues/8/notes'):
            return notes
        if path == '/issues/8/resource_label_events':
            return [{'id': 1, 'action': 'add', 'label': {'name': 'symphony:ready'}, 'user': {'id': ready_actor},
                     'created_at': '2026-12-01T12:01:00Z'}]
        assert path in {'/merge_requests/7/discussions', '/merge_requests/7/versions'}
        return []

    platform = GitLabPlatform('example', '1', Policy(backend='cursor', versioned=True, assignee='21', retry_backoff_ms=5),
                              host='gitlab.test', slug='team/project', api=SimpleNamespace(request=request, pages=pages),
                              provider={'delivery_publisher': 22}, interval_ms=100, web_base=root, instructions='c' * 64)
    item = {'id': 'code', 'kind': 'mr', 'url': root + '/-/merge_requests/7', 'version': head,
            'criteria': ['restore addition']}
    cli = tmp_path / 'dev_cli.py'
    cli.write_text(FAKE_CLI.replace("{'items': []}", repr({'items': [item]})))
    runtime = Runtime(Journal(tmp_path / 'tasks.sqlite3'))
    after_create = 'git init -q'
    if repair_checkout:
        after_create = 'if test -f .git; then rm .git && git init -q; else touch .git; fi'
    raw = {'agent': {'goal_mode': True}, 'hooks': {'after_create': after_create}}
    binding = execution_config(tmp_path, cli)
    platform.policy.backend = binding.identity
    worker = WorkerExecution(runtime, platform, raw, '{{ issue.title }}', tmp_path / 'run', {}, binding)
    runtime.register_platform(platform, 1, worker)
    ref, obs = (await platform.read_tasks(platform.source('issue', 8)))[0]
    runtime.internal(observation_event(ref, obs, None, 'ready-issue'))
    runtime.reduce()
    runtime.schedule(now_ms())
    if ready_actor != 21:
        task = runtime.journal.get(ref)
        assert obs.agreement is None
        assert task.phase == Phase.PENDING
        assert task.attempt is None
        return
    assert obs.agreement is not None
    effects = asyncio.create_task(runtime._effects())
    try:
        async with asyncio.timeout(5):
            while True:
                runtime.reduce()
                task = runtime.journal.get(ref)
                if task.stopped and task.attempt and task.attempt.submitted:
                    break
                if repair_checkout and task.stopped and task.generation == 1:
                    assert not json.loads(worker.pool.lease_path(task).read_text())["prepared"]
                    runtime.schedule(now_ms())
                await asyncio.sleep(0.05)
        assert task.generation == (2 if repair_checkout else 1)
        assert task.attempt.backend == binding.identity
        assert task.attempt.goal is True
        assert task.attempt.stop_evidence
        _, fresh = (await platform.read_tasks(ref.source))[0]
        assert fresh.versions[item['url']] == head
        runtime.internal(observation_event(ref, fresh, obs, 'manifest-readback'))
        runtime.reduce()
        task = runtime.journal.get(ref)
        assert [result.model_dump(include=set(item)) for result in task.manifest] == [item]
        assert not task.delivery_ready
        assert task.phase == Phase.WAITING_CONDITION
    finally:
        runtime.stop.set()
        await effects
        await worker.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('role', ['developer', 'verifier'])
async def test_cursor_plan_members_submit_host_bound_evidence(tmp_path, role):
    from symphony.plan_artifacts import retain

    root = 'https://gitlab.test/team/project'
    policy = {'engine_actor': '22', 'checks': {'inspect': {'kind': 'review'}}}
    platform = GitLabPlatform('consumer', '1', Policy(backend='cursor'), host='gitlab.test',
                              slug='team/project', api=SimpleNamespace(), provider={}, interval_ms=100,
                              web_base=root, instructions='c' * 64)
    upstream = {'repository_id': '2', 'provider': 'gitlab', 'host': 'gitlab.test', 'kind': 'issue', 'number': 9}
    own = {**upstream, 'repository_id': '1', 'number': 8}
    store = tmp_path / 'artifacts'
    upstream_report = await retain(store, platform, upstream, {'id': 'input', 'kind': 'report'},
                                  {'body': 'Fixed upstream report'})
    candidate = await retain(store, platform, own, {'id': 'report', 'kind': 'report'}, {'body': 'Candidate'})
    runtime = Runtime(Journal(tmp_path / 'tasks.sqlite3'))
    runtime.plans = SimpleNamespace(directory=store, peers=lambda _: set())
    producer = GitLabPlatform('producer', '2', Policy(backend='cursor'), host='gitlab.test',
                              slug='team/upstream', api=SimpleNamespace(), provider={}, interval_ms=100,
                              web_base='https://gitlab.test/team/upstream', instructions='c' * 64)
    upstream_ref = TaskRef(source=producer.source('issue', 9), kind=TaskKind.MEMBER)
    own_ref = TaskRef(source=platform.source('issue', 8), kind=TaskKind.MEMBER)
    from symphony.plan import work

    upstream_facts = {'work': upstream, 'binding': {}, 'candidate': {'artifacts': [upstream_report]}}
    facts = {'work': own, 'role': role, 'binding_sha': 'member-binding', 'binding': {}, 'policy': policy,
             'scope': {'contract_sha': 'contract', 'criteria': ['correct'],
                       'deliverables': [{'id': 'report', 'kind': 'report'}],
                       'verification_checks': {'correct': ['inspect']}},
             'inputs': [{'producer': work(upstream), 'id': 'input', 'version': upstream_report['version']}],
             'candidate': {'digest': 'candidate', 'artifacts': [candidate]} if role == 'verifier' else None}
    observations = {ref: Observation(source=ref.source, source_data={'plan': info})
                    for ref, info in ((upstream_ref, upstream_facts), (own_ref, facts))}

    async def read_tasks(source):
        return [(ref, obs) for ref, obs in observations.items() if ref.source == source]

    platform.read_tasks = read_tasks
    tool = 'task_candidate' if role == 'developer' else 'task_verification'
    arguments = ({'artifacts': [{'id': 'report', 'body': 'New report'}]} if role == 'developer' else
                 {'reviews': {'inspect': {'passed': True, 'rationale': 'Pinned candidate inspected'}}})
    cli = tmp_path / 'member_cli.py'
    cli.write_text(FAKE_CLI.replace(
        "submission = json.dumps({'tool': 'workflow_submit', 'arguments': {'items': []}})",
        "from pathlib import Path\n"
        "assert any(p.read_text() == 'Fixed upstream report' for p in Path('inputs').glob('*/report.md'))\n"
        f"assert ('--mode' in sys.argv) is {role == 'verifier'}\n"
        f"submission = json.dumps({{'tool': {tool!r}, 'arguments': {arguments!r}}})"))
    binding = execution_config(tmp_path, cli)
    platform.policy.backend = binding.identity
    worker = WorkerExecution(runtime, platform, {'agent': {'goal_mode': True}}, '', tmp_path / 'run', {}, binding)
    worker._artifact = AsyncMock(return_value={'url': root + '/-/issues/8#note_1'})
    runtime.register_platform(platform, 1, worker)
    runtime.register_platform(producer, 0, WorkerExecution(runtime, producer, {}, '', tmp_path / 'producer', {}, binding))
    for ref, obs in observations.items():
        runtime.internal(observation_event(ref, obs, None, 'observe:' + ref.source.key))
    runtime.reduce()
    runtime.schedule(now_ms())
    effects = asyncio.create_task(runtime._effects())
    try:
        async with asyncio.timeout(5):
            while True:
                runtime.reduce()
                task = runtime.journal.get(own_ref)
                if task.attempt and task.stopped:
                    break
                await asyncio.sleep(0.05)
        assert not task.last_error
        assert task.attempt.backend == binding.identity
        assert task.attempt.goal is (role == 'developer')
        assert task.attempt.submitted['binding'] == facts['binding_sha']
        expected = 'candidate' if role == 'developer' else 'verification'
        assert task.attempt.submitted['kind'] == expected
        assert worker._artifact.await_args.args[1] == expected
    finally:
        runtime.stop.set()
        await effects
        await worker.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("has_stop_evidence", [True, False])
async def test_cursor_research_publishes_body_and_binds_native_receipt(tmp_path, monkeypatch, has_stop_evidence):
    from symphony.domain import SourceRef, digest
    from symphony.tracker.files import LocalFilePlatform

    directory = tmp_path / "tasks"
    directory.mkdir()
    agreement = {
        "acceptor": "owner", "type": "research", "criteria": ["answer"],
        "deliverables": [{"id": "report", "kind": "report", "criteria": ["answer"]}],
    }
    (directory / "survey.json").write_text(json.dumps({
        "id": "survey", "assignee": "owner", "ready": True, "title": "Survey",
        "agreement": agreement, "authorization": {"id": "ok", "agreement": digest(agreement)},
    }))
    cli = tmp_path / "research.py"
    body = "Evidence and conclusion."
    items = [{"id": "report", "kind": "report", "body": body, "criteria": ["answer"]}]
    cli.write_text(FAKE_CLI.replace("{'items': []}", repr({"items": items})))
    if not has_stop_evidence:
        halt = CursorNative.halt

        async def empty_halt(native):
            await halt(native)
            return {}

        monkeypatch.setattr(CursorNative, "halt", empty_halt)
    binding = execution_config(tmp_path, cli)
    platform = LocalFilePlatform("example", directory, Policy(backend=binding.identity), principal="owner")
    runtime = Runtime(Journal(tmp_path / "tasks.sqlite3"))
    hooks = {"after_create": "echo create >> hook.log", "before_run": "echo before >> hook.log",
             "after_run": "echo after >> hook.log"}
    worker = WorkerExecution(runtime, platform, {"hooks": hooks}, "{{ issue.title }}", tmp_path / "run", {}, binding)
    runtime.register_platform(platform, 1, worker)
    ref = TaskRef(source=SourceRef(platform_id="example", scope="example", kind="issue", key="survey"))
    observation = await platform.read(ref.source)
    runtime.internal(observation_event(ref, observation, None, "survey"))
    runtime.reduce()
    runtime.schedule(now_ms())
    effects = asyncio.create_task(runtime._effects())
    try:
        async with asyncio.timeout(5):
            while True:
                task = runtime.journal.get(ref)
                if task.attempt and task.attempt.submitted and (task.stopped or task.incident):
                    break
                await asyncio.sleep(0.02)
        assert task.stopped is has_stop_evidence
        if not has_stop_evidence:
            assert task.incident.startswith("native_stop_unconfirmed@")
            assert not task.attempt.stop_evidence
            await worker.recover(task)
            assert not runtime.journal.get(ref).stopped
        fresh = await platform.read(ref.source)
        manifest = next(decision for decision in fresh.decisions if decision.action == "manifest")
        item, = manifest.data["items"]
        assert item["url"] in fresh.delivered
        assert item["version"] == fresh.versions[item["url"]] == digest(body)
        assert manifest.contract == observation.agreement.ref
        cwd = worker.pool.root / ("work-" + ref.key)
        assert not (cwd / ".git").exists()
        if has_stop_evidence:
            assert (cwd / "hook.log").read_text().splitlines() == ["create", "before", "after"]
    finally:
        runtime.stop.set()
        await effects
        await worker.shutdown()
