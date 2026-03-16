"""Tests for GitLab tracker client."""

import json

import httpx
import pytest
import respx

from symphony.config import TrackerConfig
from symphony.errors import TrackerError
from symphony.models import Issue
from symphony.tracker.gitlab import GitLabClient

PROJECT_SLUG = "mygroup/myproject"
ENCODED_SLUG = "mygroup%2Fmyproject"
BASE = "https://gitlab.com"
API_BASE = f"{BASE}/api/v4/projects/{ENCODED_SLUG}"


@pytest.fixture
def tracker_config():
    return TrackerConfig(
        kind="gitlab",
        endpoint=BASE,
        api_key="test-token",
        project_slug=PROJECT_SLUG,
        active_states=["Todo", "In Progress"],
        terminal_states=["Done", "Closed", "Cancelled"],
    )


@pytest.fixture
def client(tracker_config):
    http = httpx.AsyncClient()
    return GitLabClient(tracker_config, http)


def _make_gitlab_issue(iid: int, labels: list[str], state: str = "opened", weight: int | None = None):
    data = {
        "id": 1000 + iid,
        "iid": iid,
        "title": f"Issue {iid}",
        "description": f"Description for {iid}",
        "state": state,
        "web_url": f"{BASE}/{PROJECT_SLUG}/-/issues/{iid}",
        "labels": labels,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
    }
    if weight is not None:
        data["weight"] = weight
    return data


class TestNormalization:
    @respx.mock
    @pytest.mark.asyncio
    async def test_fetch_candidate_issues(self, client):
        # Mock Todo label query
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Todo"]),
                _make_gitlab_issue(2, ["In Progress"]),
            ])
        )
        issues = await client.fetch_candidate_issues()
        assert len(issues) >= 1
        assert all(isinstance(i, Issue) for i in issues)

    @respx.mock
    @pytest.mark.asyncio
    async def test_labels_lowercased(self, client):
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Todo", "Backend", "URGENT"]),
            ])
        )
        issues = await client.fetch_candidate_issues()
        assert issues[0].labels == ["todo", "backend", "urgent"]

    @respx.mock
    @pytest.mark.asyncio
    async def test_state_terminal_overrides_active(self, client):
        """Issue with both Done and In Progress labels should be terminal."""
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Done", "In Progress"]),
            ])
        )
        issues = await client.fetch_candidate_issues()
        assert issues[0].state == "Done"

    @respx.mock
    @pytest.mark.asyncio
    async def test_closed_issue_is_always_terminal(self, client):
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Todo"], state="closed"),
            ])
        )
        issues = await client.fetch_candidate_issues()
        assert issues[0].state == "Closed"

    @respx.mock
    @pytest.mark.asyncio
    async def test_weight_becomes_priority(self, client):
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Todo"], weight=3),
            ])
        )
        issues = await client.fetch_candidate_issues()
        assert issues[0].priority == 3


class TestFetchByIds:
    @respx.mock
    @pytest.mark.asyncio
    async def test_batch_query(self, client):
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(200, json=[
                _make_gitlab_issue(1, ["Todo"]),
                _make_gitlab_issue(2, ["In Progress"]),
            ])
        )
        issues = await client.fetch_issue_states_by_ids(["1001", "1002"])
        assert len(issues) == 2


class TestErrorHandling:
    @respx.mock
    @pytest.mark.asyncio
    async def test_api_error_raises(self, client):
        respx.get(f"{API_BASE}/issues").mock(
            return_value=httpx.Response(500, json={"error": "server error"})
        )
        with pytest.raises(TrackerError) as exc_info:
            await client.fetch_candidate_issues()
        assert exc_info.value.code == "gitlab_api_status"

    @respx.mock
    @pytest.mark.asyncio
    async def test_network_error_raises(self, client):
        respx.get(f"{API_BASE}/issues").mock(side_effect=httpx.ConnectError("fail"))
        with pytest.raises(TrackerError) as exc_info:
            await client.fetch_candidate_issues()
        assert exc_info.value.code == "gitlab_api_request"
