"""GitLab REST API v4 tracker adapter."""

from __future__ import annotations

from datetime import datetime
from urllib.parse import quote

import httpx

from symphony.config import TrackerConfig
from symphony.errors import TrackerError
from symphony.logging_ import get_logger
from symphony.models import BlockerRef, Issue
from symphony.tracker.base import TrackerClient

log = get_logger(__name__)

_PAGE_SIZE = 50
_TIMEOUT_S = 30.0


class GitLabClient(TrackerClient):
    """GitLab REST API v4 issue tracker client."""

    def __init__(self, config: TrackerConfig, http: httpx.AsyncClient) -> None:
        self._config = config
        self._http = http
        self._encoded_slug = quote(config.project_slug, safe="")
        self._base_url = f"{config.endpoint.rstrip('/')}/api/v4/projects/{self._encoded_slug}"
        self._headers = {"Private-Token": config.api_key}
        self._id_to_iid: dict[str, int] = {}  # global ID → project IID cache

    async def fetch_candidate_issues(self) -> list[Issue]:
        """Fetch issues with any active_state label that are opened."""
        seen: dict[int, Issue] = {}
        for label in self._config.active_states:
            issues = await self._fetch_issues_with_label(label, state="opened")
            for issue in issues:
                if issue.iid not in seen:
                    seen[issue.iid] = issue
        return list(seen.values())

    async def fetch_issue_states_by_ids(self, issue_ids: list[str]) -> list[Issue]:
        """Batch fetch issues by iids using iids[] parameter.

        Maps global IDs to IIDs using internal lookup from _id_to_iid cache.
        """
        if not issue_ids:
            return []

        # Map global IDs to IIDs for GitLab API query;
        # fall back to using the raw ID (parsed as int) when not cached.
        target_iids: list[int] = []
        for gid in issue_ids:
            if gid in self._id_to_iid:
                target_iids.append(self._id_to_iid[gid])
            else:
                try:
                    target_iids.append(int(gid))
                except (ValueError, TypeError):
                    continue
        if not target_iids:
            return []

        params: dict = {
            "iids[]": target_iids,
            "per_page": _PAGE_SIZE,
            "state": "all",
        }

        try:
            resp = await self._http.get(
                f"{self._base_url}/issues",
                params=params,
                headers=self._headers,
                timeout=_TIMEOUT_S,
            )
        except httpx.HTTPError as e:
            raise TrackerError("gitlab_api_request", str(e)) from e

        if resp.status_code != 200:
            raise TrackerError("gitlab_api_status", f"HTTP {resp.status_code}: {resp.text[:200]}")

        return [self._normalize(raw) for raw in resp.json()]

    async def fetch_issues_by_states(self, state_names: list[str]) -> list[Issue]:
        """Fetch issues matching given state labels (for terminal cleanup)."""
        if not state_names:
            return []
        seen: dict[int, Issue] = {}
        for label in state_names:
            issues = await self._fetch_issues_with_label(label, state="all")
            for issue in issues:
                if issue.iid not in seen:
                    seen[issue.iid] = issue
        return list(seen.values())

    async def _fetch_issues_with_label(self, label: str, *, state: str = "opened") -> list[Issue]:
        """Paginate through issues with a specific label."""
        results: list[Issue] = []
        page = 1
        while True:
            params = {
                "labels": label,
                "state": state,
                "per_page": _PAGE_SIZE,
                "page": page,
            }
            try:
                resp = await self._http.get(
                    f"{self._base_url}/issues",
                    params=params,
                    headers=self._headers,
                    timeout=_TIMEOUT_S,
                )
            except httpx.HTTPError as e:
                raise TrackerError("gitlab_api_request", str(e)) from e

            if resp.status_code != 200:
                raise TrackerError("gitlab_api_status", f"HTTP {resp.status_code}: {resp.text[:200]}")

            data = resp.json()
            if not isinstance(data, list):
                raise TrackerError("gitlab_unknown_payload", "Expected list response")

            for raw in data:
                results.append(self._normalize(raw))

            if len(data) < _PAGE_SIZE:
                break
            page += 1

        return results

    def _normalize(self, raw: dict) -> Issue:
        """Normalize GitLab API response to Issue model."""
        iid = raw["iid"]
        global_id = str(raw["id"])
        self._id_to_iid[global_id] = iid  # cache for fetch_issue_states_by_ids
        project_short = self._config.project_slug.split("/")[-1]
        identifier = f"{project_short}-#{iid}"

        raw_labels = raw.get("labels", [])
        labels_lower = [l.lower() for l in raw_labels]

        state = self._determine_state(raw.get("state", "opened"), raw_labels)

        priority = raw.get("weight")
        if priority is not None and not isinstance(priority, int):
            priority = None

        created_at = None
        if raw.get("created_at"):
            try:
                created_at = datetime.fromisoformat(raw["created_at"].replace("Z", "+00:00"))
            except (ValueError, TypeError):
                pass

        updated_at = None
        if raw.get("updated_at"):
            try:
                updated_at = datetime.fromisoformat(raw["updated_at"].replace("Z", "+00:00"))
            except (ValueError, TypeError):
                pass

        return Issue(
            id=str(raw["id"]),
            iid=iid,
            identifier=identifier,
            title=raw.get("title", ""),
            description=raw.get("description"),
            priority=priority,
            state=state,
            url=raw.get("web_url"),
            labels=labels_lower,
            created_at=created_at,
            updated_at=updated_at,
        )

    def _determine_state(self, gitlab_state: str, labels: list[str]) -> str:
        """Determine issue state using label precedence rules.

        Priority: closed > terminal labels > active labels > Unknown
        """
        if gitlab_state == "closed":
            return "Closed"

        labels_lower = [l.lower() for l in labels]

        for ts in self._config.terminal_states:
            if ts.lower() in labels_lower:
                return ts

        for as_ in self._config.active_states:
            if as_.lower() in labels_lower:
                return as_

        return "Unknown"
