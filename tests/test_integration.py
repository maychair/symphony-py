"""Integration smoke test — verifies components wire together."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from symphony.config import ServiceConfig
from symphony.models import Issue
from symphony.orchestrator import Orchestrator
from symphony.workspace import WorkspaceManager


@pytest.fixture
def config():
    return ServiceConfig.from_raw({
        "tracker": {
            "kind": "gitlab",
            "api_key": "test-token",
            "project_slug": "g/p",
            "active_states": ["Todo"],
            "terminal_states": ["Done"],
        },
        "agent": {"max_concurrent_agents": 2, "max_turns": 1},
        "polling": {"interval_ms": 100},
        "codex": {"stall_timeout_ms": 0},
    })


@pytest.fixture
def mock_tracker():
    tracker = AsyncMock()
    tracker.fetch_candidate_issues.return_value = [
        Issue(
            id="1", iid=1, identifier="proj-#1",
            title="Test issue", state="Todo",
            created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        ),
    ]
    tracker.fetch_issue_states_by_ids.return_value = []
    tracker.fetch_issues_by_states.return_value = []
    return tracker


class TestOrchestratorWiring:
    @pytest.mark.asyncio
    async def test_snapshot_empty_state(self, config, mock_tracker, tmp_path):
        from symphony.config import WorkspaceConfig, HooksConfig
        ws_mgr = WorkspaceManager(WorkspaceConfig(root=tmp_path), HooksConfig())
        orch = Orchestrator(config, mock_tracker, ws_mgr, "Prompt: {{ issue.title }}")
        snap = orch.snapshot()
        assert snap["counts"]["running"] == 0
        assert snap["counts"]["retrying"] == 0

    @pytest.mark.asyncio
    async def test_sort_and_eligibility(self, config, mock_tracker, tmp_path):
        from symphony.config import WorkspaceConfig, HooksConfig
        ws_mgr = WorkspaceManager(WorkspaceConfig(root=tmp_path), HooksConfig())
        orch = Orchestrator(config, mock_tracker, ws_mgr, "Prompt: {{ issue.title }}")
        issues = await mock_tracker.fetch_candidate_issues()
        sorted_issues = Orchestrator.sort_for_dispatch(issues)
        assert len(sorted_issues) == 1
        assert orch._should_dispatch(sorted_issues[0]) is True
