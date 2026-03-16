"""Abstract tracker client interface."""

from __future__ import annotations

from abc import ABC, abstractmethod

from symphony.models import Issue


class TrackerClient(ABC):
    """Abstract interface for issue tracker adapters."""

    @abstractmethod
    async def fetch_candidate_issues(self) -> list[Issue]:
        """Return issues in configured active states."""

    @abstractmethod
    async def fetch_issue_states_by_ids(self, issue_ids: list[str]) -> list[Issue]:
        """Fetch current state for specific issues.

        Implementations map issue_ids to their native ID scheme internally.
        """

    @abstractmethod
    async def fetch_issues_by_states(self, state_names: list[str]) -> list[Issue]:
        """Fetch issues matching given state names (for terminal cleanup)."""
