"""Tests for domain models."""

from datetime import datetime, timezone

import pytest

from symphony.models import (
    BlockerRef,
    Issue,
    LiveSession,
    RetryEntry,
    RunAttempt,
    RunStatus,
    Workspace,
    WorkflowDefinition,
)


class TestIssue:
    def test_minimal_issue(self):
        issue = Issue(
            id="123",
            iid=42,
            identifier="proj-#42",
            title="Fix bug",
            state="Todo",
        )
        assert issue.id == "123"
        assert issue.iid == 42
        assert issue.labels == []
        assert issue.blocked_by == []
        assert issue.priority is None

    def test_issue_with_all_fields(self):
        issue = Issue(
            id="456",
            iid=7,
            identifier="proj-#7",
            title="Add feature",
            description="Details",
            priority=2,
            state="In Progress",
            branch_name="feature-branch",
            url="https://gitlab.com/g/p/-/issues/7",
            labels=["todo", "backend"],
            blocked_by=[BlockerRef(id="789", identifier="proj-#3", state="Done")],
            created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            updated_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        assert issue.priority == 2
        assert len(issue.blocked_by) == 1


class TestRunStatus:
    def test_all_phases_exist(self):
        phases = [s.value for s in RunStatus]
        assert "preparing_workspace" in phases
        assert "succeeded" in phases
        assert "canceled_by_reconciliation" in phases
        assert len(phases) == 11


class TestWorkspace:
    def test_workspace_fields(self):
        from pathlib import Path

        ws = Workspace(
            path=Path("/tmp/ws/proj-_42"),
            workspace_key="proj-_42",
            created_now=True,
        )
        assert ws.created_now is True


class TestLiveSession:
    def test_default_tokens(self):
        ls = LiveSession(
            session_id="t1-u1",
            thread_id="t1",
            turn_id="u1",
        )
        assert ls.codex_input_tokens == 0
        assert ls.turn_count == 0


class TestRetryEntry:
    def test_retry_entry(self):
        entry = RetryEntry(
            issue_id="123",
            identifier="proj-#42",
            attempt=2,
            due_at_ms=1000.0,
        )
        assert entry.attempt == 2
        assert entry.error is None
