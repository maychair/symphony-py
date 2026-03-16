"""Tests for HTTP server."""

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from symphony.server import create_app


@pytest.fixture
def mock_orchestrator():
    orch = MagicMock()
    orch.snapshot.return_value = {
        "generated_at": "2026-01-01T00:00:00+00:00",
        "counts": {"running": 1, "retrying": 0},
        "running": [{
            "issue_id": "123", "issue_identifier": "proj-#42",
            "state": "In Progress", "session_id": "t1-u1",
            "turn_count": 3, "last_event": "notification",
            "last_message": "Working", "started_at": "2026-01-01T00:00:00+00:00",
            "last_event_at": "2026-01-01T00:01:00+00:00",
            "tokens": {"input_tokens": 100, "output_tokens": 50, "total_tokens": 150},
        }],
        "retrying": [],
        "codex_totals": {"input_tokens": 100, "output_tokens": 50, "total_tokens": 150, "seconds_running": 60.0},
        "rate_limits": None,
    }
    orch.get_issue_detail.return_value = None
    return orch


@pytest.fixture
def client(mock_orchestrator):
    app = create_app(mock_orchestrator)
    return TestClient(app)


class TestStateEndpoint:
    def test_get_state(self, client):
        resp = client.get("/api/v1/state")
        assert resp.status_code == 200
        data = resp.json()
        assert data["counts"]["running"] == 1

    def test_post_state_not_allowed(self, client):
        resp = client.post("/api/v1/state")
        assert resp.status_code == 405


class TestIssueEndpoint:
    def test_unknown_issue_404(self, client):
        resp = client.get("/api/v1/proj-#99")
        assert resp.status_code == 404
        assert resp.json()["error"]["code"] == "issue_not_found"


class TestRefreshEndpoint:
    def test_post_refresh(self, client, mock_orchestrator):
        resp = client.post("/api/v1/refresh")
        assert resp.status_code == 202
        assert resp.json()["queued"] is True
        mock_orchestrator.trigger_refresh.assert_called_once()


class TestDashboard:
    def test_dashboard_returns_html(self, client):
        resp = client.get("/")
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
