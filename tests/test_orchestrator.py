"""Tests for orchestrator dispatch and scheduling logic."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from symphony.config import ServiceConfig
from symphony.models import BlockerRef, Issue, TokenTotals
from symphony.orchestrator import Orchestrator, OrchestratorState


def _make_issue(iid: int, state: str = "Todo", priority: int | None = None,
                blocked_by: list | None = None,
                created_at: str = "2026-01-01T00:00:00+00:00") -> Issue:
    return Issue(
        id=str(1000 + iid), iid=iid, identifier=f"proj-#{iid}",
        title=f"Issue {iid}", state=state, priority=priority,
        blocked_by=blocked_by or [],
        created_at=datetime.fromisoformat(created_at),
    )


class TestDispatchSorting:
    def test_sort_by_priority_then_created(self):
        issues = [
            _make_issue(1, priority=3, created_at="2026-01-02T00:00:00+00:00"),
            _make_issue(2, priority=1, created_at="2026-01-01T00:00:00+00:00"),
            _make_issue(3, priority=1, created_at="2026-01-03T00:00:00+00:00"),
            _make_issue(4, priority=None, created_at="2026-01-01T00:00:00+00:00"),
        ]
        sorted_issues = Orchestrator.sort_for_dispatch(issues)
        ids = [i.iid for i in sorted_issues]
        # priority 1 first (oldest first), then 3, then None last
        assert ids == [2, 3, 1, 4]


class TestCandidateEligibility:
    def test_already_running_not_eligible(self):
        state = OrchestratorState(max_concurrent_agents=10)
        state.running["1001"] = MagicMock()
        cfg = ServiceConfig.from_raw({"tracker": {"active_states": ["Todo"]}})
        orch = Orchestrator.__new__(Orchestrator)
        orch._state = state
        orch._config = cfg
        issue = _make_issue(1, state="Todo")
        assert orch._should_dispatch(issue) is False

    def test_already_claimed_not_eligible(self):
        state = OrchestratorState(max_concurrent_agents=10)
        state.claimed.add("1001")
        cfg = ServiceConfig.from_raw({"tracker": {"active_states": ["Todo"]}})
        orch = Orchestrator.__new__(Orchestrator)
        orch._state = state
        orch._config = cfg
        issue = _make_issue(1, state="Todo")
        assert orch._should_dispatch(issue) is False

    def test_todo_with_non_terminal_blocker_not_eligible(self):
        state = OrchestratorState(max_concurrent_agents=10)
        cfg = ServiceConfig.from_raw({
            "tracker": {
                "active_states": ["Todo", "In Progress"],
                "terminal_states": ["Done", "Closed"],
            }
        })
        orch = Orchestrator.__new__(Orchestrator)
        orch._state = state
        orch._config = cfg
        issue = _make_issue(1, state="Todo", blocked_by=[
            BlockerRef(id="999", state="In Progress"),
        ])
        assert orch._should_dispatch(issue) is False

    def test_todo_with_terminal_blocker_is_eligible(self):
        state = OrchestratorState(max_concurrent_agents=10)
        cfg = ServiceConfig.from_raw({
            "tracker": {
                "active_states": ["Todo", "In Progress"],
                "terminal_states": ["Done", "Closed"],
            }
        })
        orch = Orchestrator.__new__(Orchestrator)
        orch._state = state
        orch._config = cfg
        issue = _make_issue(1, state="Todo", blocked_by=[
            BlockerRef(id="999", state="Done"),
        ])
        assert orch._should_dispatch(issue) is True

    def test_no_slots_not_eligible(self):
        state = OrchestratorState(max_concurrent_agents=1)
        state.running["1099"] = MagicMock()
        cfg = ServiceConfig.from_raw({"tracker": {"active_states": ["Todo"]}})
        orch = Orchestrator.__new__(Orchestrator)
        orch._state = state
        orch._config = cfg
        issue = _make_issue(2, state="Todo")
        assert orch._should_dispatch(issue) is False


class TestRetryBackoff:
    def test_continuation_delay(self):
        delay = Orchestrator.compute_retry_delay(attempt=1, continuation=True, max_backoff_ms=300000)
        assert delay == 1.0

    def test_exponential_backoff(self):
        delay = Orchestrator.compute_retry_delay(attempt=1, continuation=False, max_backoff_ms=300000)
        assert delay == 10.0  # 10000 * 2^0 = 10000ms = 10s

    def test_exponential_backoff_attempt_3(self):
        delay = Orchestrator.compute_retry_delay(attempt=3, continuation=False, max_backoff_ms=300000)
        assert delay == 40.0  # 10000 * 2^2 = 40000ms = 40s

    def test_backoff_capped(self):
        delay = Orchestrator.compute_retry_delay(attempt=20, continuation=False, max_backoff_ms=300000)
        assert delay == 300.0  # capped at 300000ms = 300s
