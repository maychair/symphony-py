import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from symphony.domain import EventKind
from symphony.execution import WorkerExecution
from symphony.execution_adapter import ExecutionBinding
from symphony.settings import Service


@pytest.mark.asyncio
async def test_service_injects_external_adapter(tmp_path, monkeypatch):
    module = tmp_path / "external_worker.py"
    module.write_text(
        "from symphony.execution_adapter import ExecutionAdapter\n"
        "class External(ExecutionAdapter):\n"
        "    def session(self, request):\n"
        "        return self.options['marker'], request.env\n"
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
        result, env = worker.binding.session(SimpleNamespace(env={}))
        assert result == "selected"
        assert env == {"EXAMPLE_WORKER_ENV": "passed"}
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
        id="attempt", owner="owner", backend="old"))
    record = worker._record(task)
    record.parent.mkdir(parents=True)
    record.write_text(json.dumps({"owner": "owner", "backend": "old", "stage": "scheduled"}))
    worker.event = Mock()
    await worker.recover(task)
    assert worker.event.call_args.args[1] == EventKind.UNCERTAIN


@pytest.mark.asyncio
async def test_ingress_only_runs_without_an_executor(tmp_path, monkeypatch):
    monkeypatch.delenv("SYMPHONY_EXECUTION_CONFIG", raising=False)
    workflow = Path(__file__).resolve().parents[1] / "examples/local/WORKFLOW.md"
    service = await Service(workflow, tmp_path).load(ingress_only=True)
    try:
        assert len(service.repositories) == 1
        with pytest.raises(ValueError, match="Execution configuration required"):
            service.make_runtime()
    finally:
        await service.close()
