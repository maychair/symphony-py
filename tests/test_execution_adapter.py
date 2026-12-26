import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from symphony.domain import EventKind, Observation, SourceRef, Task, TaskKind, TaskRef
from symphony.execution import WorkerExecution
from symphony.execution_adapter import ExecutionAdapter, ExecutionBinding, task_model_options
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
        request = SimpleNamespace(env={}, task=task_with_labels())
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


class EchoAdapter(ExecutionAdapter):
    def session(self, request):
        return SimpleNamespace(model=self.options.get("model"), effort=self.options.get("effort"))


def task_with_labels(*labels, kind=TaskKind.WORK):
    source = SourceRef(platform_id="example", scope="1", kind="issue", key="1")
    return Task(
        ref=TaskRef(source=source, kind=kind),
        observation=Observation(source=source, source_data={"labels": list(labels)}),
    )


def test_task_model_label_selects_model_and_effort():
    options = {
        "model": "provider/default",
        "effort": "medium",
        "models": {
            "fast": {"model": "provider/fast", "effort": "low"},
            "default-effort": {"model": "provider/default-effort"},
        },
    }

    assert task_model_options(options, task_with_labels("symphony:ready")) == {}
    assert task_model_options(options, task_with_labels("symphony:model:fast")) == {
        "model": "provider/fast",
        "effort": "low",
    }
    assert task_model_options(options, task_with_labels("symphony:model:default-effort")) == {
        "model": "provider/default-effort",
    }


def test_execution_binding_applies_task_model_label():
    options = {
        "model": "provider/default",
        "effort": "medium",
        "models": {"fast": {"model": "provider/fast", "effort": "low"}},
    }
    binding = ExecutionBinding("identity", EchoAdapter(options), 3600000, ())
    request = SimpleNamespace(task=task_with_labels("symphony:model:fast"), env={})

    selected = binding.session(request)
    default = binding.session(SimpleNamespace(task=task_with_labels("symphony:ready"), env={}))

    assert (selected.model, selected.effort) == ("provider/fast", "low")
    assert (default.model, default.effort) == ("provider/default", "medium")


def test_task_model_label_rejects_conflicts_and_unknown_names():
    options = {"model": "provider/default", "models": {"fast": {"model": "provider/fast"}}}

    with pytest.raises(ValueError, match="Only one symphony:model label"):
        task_model_options(
            options,
            task_with_labels("symphony:model:fast", "symphony:model:slow"),
        )
    with pytest.raises(ValueError, match="Unknown symphony:model label: missing"):
        task_model_options(options, task_with_labels("symphony:model:missing"))
    with pytest.raises(ValueError, match="symphony:model label requires a name"):
        task_model_options(options, task_with_labels("symphony:model:"))


def test_task_model_label_does_not_override_review_options():
    options = {
        "model": "provider/default",
        "effort": "medium",
        "review": {"model": "provider/review", "effort": "high"},
        "models": {"fast": {"model": "provider/fast", "effort": "low"}},
    }
    review = task_with_labels("symphony:model:fast", kind=TaskKind.REVIEW)
    binding = ExecutionBinding("identity", EchoAdapter(options), 3600000, ())

    assert task_model_options(options, review) == {}
    selected = binding.session(SimpleNamespace(task=review, env={}))
    assert selected.model == "provider/default"


def test_execution_config_rejects_invalid_model_settings(tmp_path):
    config = tmp_path / "execution.json"
    config.write_text(json.dumps({
        "adapter": "symphony.transports:CodexAdapter",
        "options": {"command": "codex app-server", "models": {"bad": {"model": ""}}},
    }))

    with pytest.raises(ValueError, match="Invalid model settings for symphony:model:bad"):
        ExecutionBinding.load(str(config))
