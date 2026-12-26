"""Tests for CLI entry point."""

import asyncio
from types import SimpleNamespace

import pytest

from symphony.cli import parse_args, reconfigure
from symphony.settings import Service


class TestArgParsing:
    def test_default_workflow_path(self):
        args = parse_args([])
        assert args.workflow_path == "./WORKFLOW.md"
        assert args.port is None

    def test_explicit_workflow_path(self):
        args = parse_args(["/path/to/WORKFLOW.md"])
        assert args.workflow_path == "/path/to/WORKFLOW.md"

    def test_port_flag(self):
        args = parse_args(["--port", "8080"])
        assert args.port == 8080

    def test_both_args(self):
        args = parse_args(["/path/wf.md", "--port", "3000"])
        assert args.workflow_path == "/path/wf.md"
        assert args.port == 3000


@pytest.mark.asyncio
async def test_reload_updates_review_notice_retry_limit(tmp_path):
    path = tmp_path / "WORKFLOW.md"
    workflow = """---
id: repo
tracker:
  kind: github
  provider:
    repo: example/repo
    repository_id: 1
    review_lane: {enabled: true, reviewer_id: 7}
agent: {max_concurrent_agents: 1, review_notice_retries: 3}
---
Review {{ issue.title }}.
"""
    path.write_text(workflow)
    binding = SimpleNamespace(identity="test", adapter=SimpleNamespace(validate=lambda *_: None))
    service = await Service(path, tmp_path / "state", binding=binding).load()
    runtime = service.make_runtime(shadow=True)
    platform = runtime.registry.platforms["repo"]
    monitor = asyncio.create_task(reconfigure(service, runtime))
    try:
        await asyncio.sleep(0)
        assert platform.policy.review_notice_retries == 3
        path.write_text(workflow.replace("agents: 1", "agents: 2").replace("retries: 3", "retries: 0"))
        async with asyncio.timeout(5):
            while runtime.capacity["repo"] != 2:
                await asyncio.sleep(0.01)
        assert platform.policy.review_notice_retries == 0
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
        await service.close()
