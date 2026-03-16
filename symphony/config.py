"""Typed configuration layer with defaults and $VAR resolution."""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path

from pydantic import BaseModel

from symphony.errors import ConfigError


def _resolve_env(value: str) -> str:
    """Resolve $VAR_NAME references in a string value."""
    if isinstance(value, str) and value.startswith("$"):
        var_name = value[1:]
        return os.environ.get(var_name, "")
    return value


def _expand_path(value: str) -> Path:
    """Expand ~ and $VAR in path-like values."""
    resolved = _resolve_env(value)
    return Path(resolved).expanduser().resolve()


class TrackerConfig(BaseModel):
    kind: str = "gitlab"
    endpoint: str = "https://gitlab.com"
    api_key: str = ""
    project_slug: str = ""
    active_states: list[str] = ["Todo", "In Progress"]
    terminal_states: list[str] = ["Done", "Closed", "Cancelled"]


class PollingConfig(BaseModel):
    interval_ms: int = 30000


class WorkspaceConfig(BaseModel):
    root: Path = Path(tempfile.gettempdir()) / "symphony_workspaces"


class HooksConfig(BaseModel):
    after_create: str | None = None
    before_run: str | None = None
    after_run: str | None = None
    before_remove: str | None = None
    timeout_ms: int = 60000


class AgentConfig(BaseModel):
    max_concurrent_agents: int = 10
    max_turns: int = 20
    max_retry_backoff_ms: int = 300000
    max_concurrent_agents_by_state: dict[str, int] = {}


class CodexConfig(BaseModel):
    command: str = "codex app-server"
    approval_policy: str = "auto-edit"
    thread_sandbox: str = "stateful"
    turn_sandbox_policy: str = "permissive"
    turn_timeout_ms: int = 3600000
    read_timeout_ms: int = 5000
    stall_timeout_ms: int = 300000


class ServerConfig(BaseModel):
    port: int | None = None


class ServiceConfig(BaseModel):
    """Full service configuration with typed sub-configs."""

    tracker: TrackerConfig = TrackerConfig()
    polling: PollingConfig = PollingConfig()
    workspace: WorkspaceConfig = WorkspaceConfig()
    hooks: HooksConfig = HooksConfig()
    agent: AgentConfig = AgentConfig()
    codex: CodexConfig = CodexConfig()
    server: ServerConfig = ServerConfig()

    @classmethod
    def from_raw(cls, raw: dict) -> ServiceConfig:
        """Build ServiceConfig from raw front-matter dict.

        Resolves $VAR env references, expands ~ in paths,
        normalizes per-state concurrency keys to lowercase.
        """
        tracker_raw = raw.get("tracker", {})
        tracker = TrackerConfig(
            kind=tracker_raw.get("kind", "gitlab"),
            endpoint=tracker_raw.get("endpoint", "https://gitlab.com"),
            api_key=_resolve_env(tracker_raw.get("api_key", "")),
            project_slug=tracker_raw.get("project_slug", ""),
            active_states=tracker_raw.get("active_states", ["Todo", "In Progress"]),
            terminal_states=tracker_raw.get("terminal_states", ["Done", "Closed", "Cancelled"]),
        )

        polling_raw = raw.get("polling", {})
        polling = PollingConfig(
            interval_ms=polling_raw.get("interval_ms", 30000),
        )

        workspace_raw = raw.get("workspace", {})
        ws_root_str = workspace_raw.get("root", "")
        if ws_root_str:
            ws_root = _expand_path(ws_root_str)
        else:
            ws_root = Path(tempfile.gettempdir()) / "symphony_workspaces"
        workspace = WorkspaceConfig(root=ws_root)

        hooks_raw = raw.get("hooks", {})
        hooks = HooksConfig(
            after_create=hooks_raw.get("after_create"),
            before_run=hooks_raw.get("before_run"),
            after_run=hooks_raw.get("after_run"),
            before_remove=hooks_raw.get("before_remove"),
            timeout_ms=hooks_raw.get("timeout_ms", 60000),
        )

        agent_raw = raw.get("agent", {})
        by_state_raw = agent_raw.get("max_concurrent_agents_by_state", {})
        by_state = {}
        for k, v in by_state_raw.items():
            if isinstance(v, int) and v > 0:
                by_state[k.lower()] = v
        agent = AgentConfig(
            max_concurrent_agents=agent_raw.get("max_concurrent_agents", 10),
            max_turns=agent_raw.get("max_turns", 20),
            max_retry_backoff_ms=agent_raw.get("max_retry_backoff_ms", 300000),
            max_concurrent_agents_by_state=by_state,
        )

        codex_raw = raw.get("codex", {})
        codex = CodexConfig(
            command=codex_raw.get("command", "codex app-server"),
            approval_policy=codex_raw.get("approval_policy", "auto-edit"),
            thread_sandbox=codex_raw.get("thread_sandbox", "stateful"),
            turn_sandbox_policy=codex_raw.get("turn_sandbox_policy", "permissive"),
            turn_timeout_ms=codex_raw.get("turn_timeout_ms", 3600000),
            read_timeout_ms=codex_raw.get("read_timeout_ms", 5000),
            stall_timeout_ms=codex_raw.get("stall_timeout_ms", 300000),
        )

        server_raw = raw.get("server", {})
        server = ServerConfig(port=server_raw.get("port"))

        return cls(
            tracker=tracker,
            polling=polling,
            workspace=workspace,
            hooks=hooks,
            agent=agent,
            codex=codex,
            server=server,
        )

    def validate_dispatch(self) -> None:
        """Dispatch preflight validation.

        Raises:
            ConfigError: If configuration is invalid for dispatch.
        """
        if self.tracker.kind != "gitlab":
            raise ConfigError("unsupported_tracker_kind", f"Unsupported tracker: {self.tracker.kind}")
        if not self.tracker.api_key:
            raise ConfigError("missing_tracker_api_key", "Tracker API key is required")
        if not self.tracker.project_slug:
            raise ConfigError("missing_tracker_project_slug", "Tracker project slug is required")
        if not self.codex.command:
            raise ConfigError("missing_codex_command", "Codex command is required")
