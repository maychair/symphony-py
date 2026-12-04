import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from symphony.domain import EventKind
from symphony.execution import WorkerExecution
from symphony.execution_adapter import ExecutionBinding
from symphony.settings import Service
from symphony.transports import CodexNative


@pytest.mark.asyncio
async def test_service_injects_external_adapter(tmp_path, monkeypatch):
    module = tmp_path / "external_worker.py"
    module.write_text(
        "from symphony.execution_adapter import ExecutionAdapter, Session\n"
        "class ExternalSession(Session):\n"
        "    def __init__(self, marker, env):\n"
        "        self.model = marker\n"
        "        self.effort = env['EXAMPLE_WORKER_ENV']\n"
        "        self.pid = None\n"
        "        self.can_halt = True\n"
        "class External(ExecutionAdapter):\n"
        "    def session(self, request):\n"
        "        return ExternalSession(self.options['marker'], request.env)\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    config = tmp_path / "execution.json"
    config.write_text(json.dumps({"adapter": "external_worker:External", "options": {"marker": "selected"},
                                 "pass_env": ["EXAMPLE_WORKER_ENV"]}))
    monkeypatch.setenv("EXAMPLE_WORKER_ENV", "passed")
    monkeypatch.setenv("SYMPHONY_EXECUTION_CONFIG", str(config))
    workflow = Path(__file__).resolve().parents[1] / "examples/local/WORKFLOW.md"
    service = await Service(workflow, tmp_path / "state").load()
    try:
        repo, = (await service.preflight())["repositories"]
        runtime = service.make_runtime()
        worker = runtime.executors[repo["id"]]
        assert worker.binding.identity == repo["backend"]
        request = SimpleNamespace(env={})
        session = worker.binding.session(request)
        assert request.env == {"EXAMPLE_WORKER_ENV": "passed"}
        assert (session.model, session.effort, session.pid, session.can_halt) == ("selected", "passed", None, True)
    finally:
        await service.close()


def test_missing_configuration_has_no_default():
    with pytest.raises(ValueError, match="SYMPHONY_EXECUTION_CONFIG"):
        ExecutionBinding.load(None)


@pytest.mark.asyncio
async def test_new_adapter_cannot_restart_an_old_attempt(tmp_path):
    platform = SimpleNamespace()
    binding = SimpleNamespace(identity="replacement")
    worker = WorkerExecution(None, platform, {}, "", tmp_path, {}, binding)
    task = SimpleNamespace(ref=SimpleNamespace(key="task"), attempt=SimpleNamespace(
        id="attempt", owner="owner", backend="old", host="local"))
    record = worker._record(task)
    record.parent.mkdir(parents=True)
    record.write_text(json.dumps({"owner": "owner", "backend": "old", "stage": "scheduled"}))
    worker.event = Mock()
    await worker.recover(task)
    assert worker.event.call_args.args[1] == EventKind.UNCERTAIN


@pytest.mark.asyncio
async def test_codex_uses_cli_default_when_effort_is_not_configured(tmp_path):
    session = CodexNative({"command": "codex app-server"}, tmp_path, {}, model=None, effort=None)
    session.rpc = AsyncMock(return_value={"thread": {"id": "thread", "cwd": str(tmp_path)}})

    await session.bind()

    method, params = session.rpc.call_args.args
    assert method == "thread/start"
    assert "model_reasoning_effort" not in params["config"]
    assert params["sandbox"] == "danger-full-access"
    assert params["approvalPolicy"] == "never"
    assert session.thread == "thread"


@pytest.mark.asyncio
async def test_codex_stop_waits_for_app_server_to_release_the_writer(tmp_path):
    session = CodexNative({"command": "codex app-server"}, tmp_path, {}, model=None, effort=None)
    session.thread = "thread"
    session.rpc = AsyncMock(return_value={
        "thread": {"id": "thread", "cwd": str(tmp_path), "status": {"type": "idle"}, "turns": []},
    })
    session.end = AsyncMock()

    receipt = await session.halt()

    session.end.assert_awaited_once()
    assert receipt["thread"] == "thread"
    assert receipt["native_state"] == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("worker", ["host: worker.example", "ssh_hosts: [local, worker.example]"])
async def test_preflight_rejects_nonlocal_worker(tmp_path, worker):
    workflow = tmp_path / "WORKFLOW.md"
    workflow.write_text(f"---\ntracker: {{kind: local, directory: tasks}}\nworker: {{{worker}}}\n---\n")
    binding = SimpleNamespace(identity="fixture")
    with pytest.raises(ValueError, match="Worker host must be local"):
        await Service(workflow, tmp_path / "state", binding=binding).load()
