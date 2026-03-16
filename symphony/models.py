"""Pydantic domain models for Symphony."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from pathlib import Path

from pydantic import BaseModel


class BlockerRef(BaseModel):
    """Reference to a blocking issue."""

    id: str | None = None
    identifier: str | None = None
    state: str | None = None


class Issue(BaseModel):
    """Normalized issue from the tracker."""

    id: str
    iid: int
    identifier: str
    title: str
    description: str | None = None
    priority: int | None = None
    state: str
    branch_name: str | None = None
    url: str | None = None
    labels: list[str] = []
    blocked_by: list[BlockerRef] = []
    created_at: datetime | None = None
    updated_at: datetime | None = None


class RunStatus(str, Enum):
    """Run attempt lifecycle phases."""

    PREPARING_WORKSPACE = "preparing_workspace"
    BUILDING_PROMPT = "building_prompt"
    LAUNCHING_AGENT = "launching_agent"
    INITIALIZING_SESSION = "initializing_session"
    STREAMING_TURN = "streaming_turn"
    FINISHING = "finishing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    STALLED = "stalled"
    CANCELED_BY_RECONCILIATION = "canceled_by_reconciliation"


class WorkflowDefinition(BaseModel):
    """Parsed WORKFLOW.md content."""

    config: dict = {}
    prompt_template: str = ""


class Workspace(BaseModel):
    """Workspace directory info."""

    path: Path
    workspace_key: str
    created_now: bool


class LiveSession(BaseModel):
    """Live coding-agent session tracking."""

    session_id: str
    thread_id: str
    turn_id: str
    codex_app_server_pid: str | None = None
    last_codex_event: str | None = None
    last_codex_timestamp: datetime | None = None
    last_codex_message: str | None = None
    codex_input_tokens: int = 0
    codex_output_tokens: int = 0
    codex_total_tokens: int = 0
    last_reported_input_tokens: int = 0
    last_reported_output_tokens: int = 0
    last_reported_total_tokens: int = 0
    turn_count: int = 0


class RunAttempt(BaseModel):
    """Record of a single agent run attempt."""

    issue_id: str
    issue_identifier: str
    attempt: int | None = None
    workspace_path: Path
    started_at: datetime
    status: RunStatus
    error: str | None = None


class RetryEntry(BaseModel):
    """Pending retry queue entry."""

    model_config = {"arbitrary_types_allowed": True}

    issue_id: str
    identifier: str
    attempt: int
    due_at_ms: float
    error: str | None = None


class TokenTotals(BaseModel):
    """Aggregate token counters."""

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    seconds_running: float = 0.0
