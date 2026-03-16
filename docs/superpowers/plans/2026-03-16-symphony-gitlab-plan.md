# Symphony Python (GitLab) Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the Symphony orchestration service in Python, using GitLab as the issue tracker and Codex app-server as the coding agent.

**Architecture:** Layer-based single package — models → config/workflow → workspace/tracker → agent → orchestrator → server/cli. Each layer only depends on layers below it.

**Tech Stack:** Python 3.12+, asyncio, FastAPI, httpx, Pydantic v2, Jinja2, structlog, watchfiles, PyYAML

**Spec:** `docs/superpowers/specs/2026-03-16-symphony-gitlab-design.md`

---

## File Structure

```
symphony-py/
├── pyproject.toml
├── symphony/
│   ├── __init__.py          # version string
│   ├── models.py            # Pydantic domain models + enums
│   ├── errors.py            # Typed error classes
│   ├── logging_.py          # structlog configuration
│   ├── workflow.py           # WORKFLOW.md parser + file watcher
│   ├── config.py             # ServiceConfig from raw dict
│   ├── workspace.py          # Workspace creation/cleanup/hooks
│   ├── tracker/
│   │   ├── __init__.py       # re-export TrackerClient
│   │   ├── base.py           # ABC TrackerClient
│   │   └── gitlab.py         # GitLab REST API adapter
│   ├── agent.py              # CodexSession + AgentRunner
│   ├── orchestrator.py       # Poll loop, state machine, retry, reconciliation
│   ├── server.py             # FastAPI HTTP server + REST API
│   ├── cli.py                # CLI entry point
│   └── templates/
│       └── dashboard.html    # Jinja2 HTML dashboard
└── tests/
    ├── conftest.py           # shared fixtures
    ├── test_models.py
    ├── test_errors.py
    ├── test_workflow.py
    ├── test_config.py
    ├── test_workspace.py
    ├── test_tracker.py
    ├── test_agent.py
    ├── test_orchestrator.py
    ├── test_server.py
    └── test_cli.py
```

---

## Chunk 1: Foundation

### Task 1: Project Scaffolding

**Files:**
- Create: `pyproject.toml`
- Create: `symphony/__init__.py`
- Create: `symphony/errors.py`
- Create: `tests/conftest.py`

- [ ] **Step 1: Create pyproject.toml**

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "symphony"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "fastapi>=0.115",
    "uvicorn>=0.34",
    "httpx>=0.28",
    "pydantic>=2.10",
    "jinja2>=3.1",
    "structlog>=24.0",
    "watchfiles>=1.0",
    "pyyaml>=6.0",
]

[project.scripts]
symphony = "symphony.cli:main"

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.24",
    "pytest-httpx>=0.35",
    "respx>=0.22",
]
```

- [ ] **Step 2: Create symphony/__init__.py**

```python
"""Symphony — GitLab-based coding agent orchestrator."""

__version__ = "0.1.0"
```

- [ ] **Step 3: Create symphony/errors.py**

```python
"""Typed error classes for Symphony."""


class SymphonyError(Exception):
    """Base error for all Symphony errors."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


class WorkflowError(SymphonyError):
    """Workflow loading/parsing errors."""


class ConfigError(SymphonyError):
    """Configuration validation errors."""


class TrackerError(SymphonyError):
    """Issue tracker communication errors."""


class WorkspaceError(SymphonyError):
    """Workspace creation/management errors."""


class AgentError(SymphonyError):
    """Codex agent session errors."""
```

- [ ] **Step 4: Create tests/conftest.py**

```python
"""Shared test fixtures."""

import pytest


@pytest.fixture
def tmp_workflow(tmp_path):
    """Create a temporary WORKFLOW.md with valid front matter."""
    wf = tmp_path / "WORKFLOW.md"
    wf.write_text(
        "---\n"
        "tracker:\n"
        "  kind: gitlab\n"
        "  api_key: $GITLAB_API_TOKEN\n"
        "  project_slug: group/project\n"
        "---\n"
        "You are working on {{ issue.identifier }}: {{ issue.title }}\n"
    )
    return wf
```

- [ ] **Step 5: Install and verify**

Run: `cd /home/wbsoft/symphony-py && pip install -e '.[dev]' && python -c "import symphony; print(symphony.__version__)"`
Expected: `0.1.0`

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml symphony/__init__.py symphony/errors.py tests/conftest.py
git commit -m "feat: project scaffolding with dependencies and error types"
```

### Task 2: Domain Models

**Files:**
- Create: `symphony/models.py`
- Create: `tests/test_models.py`

- [ ] **Step 1: Write failing tests for models**

```python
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_models.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement models.py**

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_models.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/models.py tests/test_models.py
git commit -m "feat: add Pydantic domain models and enums"
```

### Task 3: Structured Logging

**Files:**
- Create: `symphony/logging_.py`

- [ ] **Step 1: Implement logging_.py**

```python
"""Structured logging configuration using structlog."""

from __future__ import annotations

import logging
import sys

import structlog


def configure_logging(*, json_format: bool = False) -> None:
    """Configure structlog for Symphony.

    Args:
        json_format: Use JSON output (production) vs colored console (dev).
    """
    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
    ]

    if json_format:
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer()

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Get a bound logger instance."""
    return structlog.get_logger(name)
```

- [ ] **Step 2: Verify import works**

Run: `cd /home/wbsoft/symphony-py && python -c "from symphony.logging_ import configure_logging, get_logger; configure_logging(); log = get_logger(); log.info('test', key='value')"`
Expected: Colored log output to stderr

- [ ] **Step 3: Commit**

```bash
git add symphony/logging_.py
git commit -m "feat: add structlog-based structured logging"
```

---

## Chunk 2: Workflow & Config

### Task 4: Workflow Loader

**Files:**
- Create: `symphony/workflow.py`
- Create: `tests/test_workflow.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for workflow loader."""

import pytest

from symphony.errors import WorkflowError
from symphony.models import WorkflowDefinition
from symphony.workflow import WorkflowLoader


class TestWorkflowParsing:
    def test_parse_valid_workflow(self, tmp_workflow):
        loader = WorkflowLoader(tmp_workflow)
        wf = loader.load()
        assert wf.config["tracker"]["kind"] == "gitlab"
        assert "{{ issue.identifier }}" in wf.prompt_template

    def test_parse_no_front_matter(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("Just a prompt template")
        loader = WorkflowLoader(wf_file)
        wf = loader.load()
        assert wf.config == {}
        assert wf.prompt_template == "Just a prompt template"

    def test_parse_empty_front_matter(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n---\nPrompt here")
        loader = WorkflowLoader(wf_file)
        wf = loader.load()
        assert wf.config == {}
        assert wf.prompt_template == "Prompt here"

    def test_missing_file_raises(self, tmp_path):
        loader = WorkflowLoader(tmp_path / "MISSING.md")
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "missing_workflow_file"

    def test_non_map_front_matter_raises(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n- list item\n---\nPrompt")
        loader = WorkflowLoader(wf_file)
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "workflow_front_matter_not_a_map"

    def test_invalid_yaml_raises(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n: invalid: yaml:\n---\nPrompt")
        loader = WorkflowLoader(wf_file)
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "workflow_parse_error"

    def test_effective_returns_last_good_after_bad_reload(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\ntracker:\n  kind: gitlab\n---\nPrompt v1")
        loader = WorkflowLoader(wf_file)
        loader.load()
        assert "Prompt v1" in loader.effective.prompt_template
        # Break the file
        wf_file.write_text("---\n: broken\n---\n")
        try:
            loader.load()
        except WorkflowError:
            pass
        # effective still returns last good
        assert "Prompt v1" in loader.effective.prompt_template
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_workflow.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement workflow.py**

```python
"""WORKFLOW.md loader and file watcher."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING, Callable

import yaml

from symphony.errors import WorkflowError
from symphony.logging_ import get_logger
from symphony.models import WorkflowDefinition

if TYPE_CHECKING:
    pass

log = get_logger(__name__)

_SEPARATOR = "---"


class WorkflowLoader:
    """Loads and watches WORKFLOW.md files."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._current: WorkflowDefinition | None = None
        self._last_good: WorkflowDefinition | None = None

    def load(self) -> WorkflowDefinition:
        """Parse WORKFLOW.md and return a WorkflowDefinition.

        Raises:
            WorkflowError: On missing file, parse error, or non-map front matter.
        """
        if not self.path.exists():
            raise WorkflowError("missing_workflow_file", f"File not found: {self.path}")

        try:
            text = self.path.read_text(encoding="utf-8")
        except OSError as e:
            raise WorkflowError("missing_workflow_file", str(e)) from e

        config, prompt_template = self._parse(text)
        wf = WorkflowDefinition(config=config, prompt_template=prompt_template)
        self._current = wf
        self._last_good = wf
        return wf

    @property
    def effective(self) -> WorkflowDefinition:
        """Return the current effective workflow (last known good on failure)."""
        if self._last_good is not None:
            return self._last_good
        if self._current is not None:
            return self._current
        raise WorkflowError("missing_workflow_file", "No workflow loaded yet")

    def reload(self) -> WorkflowDefinition:
        """Reload the workflow file. On failure, keep last good config."""
        try:
            return self.load()
        except WorkflowError:
            log.error("workflow.reload_failed", path=str(self.path))
            raise

    async def watch(self, on_reload: Callable[[], None]) -> None:
        """Watch WORKFLOW.md for changes and invoke callback on reload."""
        from watchfiles import awatch

        log.info("workflow.watch_started", path=str(self.path))
        async for _changes in awatch(self.path):
            log.info("workflow.file_changed", path=str(self.path))
            try:
                self.reload()
                on_reload()
                log.info("workflow.reloaded")
            except WorkflowError as e:
                log.error(
                    "workflow.reload_failed",
                    code=e.code,
                    message=e.message,
                )

    @staticmethod
    def _parse(text: str) -> tuple[dict, str]:
        """Split text into front matter dict and prompt template string."""
        lines = text.split("\n")

        if not lines or lines[0].strip() != _SEPARATOR:
            return {}, text.strip()

        # Find closing separator
        end_idx = None
        for i in range(1, len(lines)):
            if lines[i].strip() == _SEPARATOR:
                end_idx = i
                break

        if end_idx is None:
            return {}, text.strip()

        front_matter_text = "\n".join(lines[1:end_idx])
        prompt_text = "\n".join(lines[end_idx + 1 :]).strip()

        if not front_matter_text.strip():
            return {}, prompt_text

        try:
            parsed = yaml.safe_load(front_matter_text)
        except yaml.YAMLError as e:
            raise WorkflowError("workflow_parse_error", f"Invalid YAML: {e}") from e

        if parsed is None:
            return {}, prompt_text

        if not isinstance(parsed, dict):
            raise WorkflowError(
                "workflow_front_matter_not_a_map",
                f"Front matter must be a mapping, got {type(parsed).__name__}",
            )

        return parsed, prompt_text
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_workflow.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/workflow.py tests/test_workflow.py
git commit -m "feat: add WORKFLOW.md loader with front matter parsing and file watch"
```

### Task 5: Configuration Layer

**Files:**
- Create: `symphony/config.py`
- Create: `tests/test_config.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for configuration layer."""

import os
import tempfile
from pathlib import Path

import pytest

from symphony.config import ServiceConfig
from symphony.errors import ConfigError


class TestServiceConfigFromRaw:
    def test_defaults(self):
        cfg = ServiceConfig.from_raw({})
        assert cfg.tracker.kind == "gitlab"
        assert cfg.tracker.endpoint == "https://gitlab.com"
        assert cfg.tracker.active_states == ["Todo", "In Progress"]
        assert cfg.polling.interval_ms == 30000
        assert cfg.agent.max_concurrent_agents == 10
        assert cfg.agent.max_turns == 20
        assert cfg.codex.command == "codex app-server"
        assert cfg.server.port is None

    def test_tracker_config(self):
        raw = {
            "tracker": {
                "kind": "gitlab",
                "endpoint": "https://my-gitlab.com",
                "api_key": "token123",
                "project_slug": "group/project",
                "active_states": ["Open"],
                "terminal_states": ["Closed"],
            }
        }
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.endpoint == "https://my-gitlab.com"
        assert cfg.tracker.api_key == "token123"
        assert cfg.tracker.active_states == ["Open"]

    def test_env_var_resolution(self, monkeypatch):
        monkeypatch.setenv("MY_TOKEN", "secret123")
        raw = {"tracker": {"api_key": "$MY_TOKEN"}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.api_key == "secret123"

    def test_env_var_missing_raises(self, monkeypatch):
        monkeypatch.delenv("NONEXISTENT_VAR", raising=False)
        raw = {"tracker": {"api_key": "$NONEXISTENT_VAR"}}
        # Should resolve to empty string, validation catches it later
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.api_key == ""

    def test_tilde_expansion_in_workspace_root(self):
        raw = {"workspace": {"root": "~/symphony_ws"}}
        cfg = ServiceConfig.from_raw(raw)
        assert "~" not in str(cfg.workspace.root)
        assert str(cfg.workspace.root).startswith("/")

    def test_per_state_concurrency_normalizes_keys(self):
        raw = {"agent": {"max_concurrent_agents_by_state": {"In Progress": 3, "TODO": 5}}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.agent.max_concurrent_agents_by_state == {"in progress": 3, "todo": 5}

    def test_unknown_keys_ignored(self):
        raw = {"unknown_section": {"foo": "bar"}, "tracker": {"kind": "gitlab"}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.kind == "gitlab"


class TestDispatchValidation:
    def test_valid_config_passes(self, monkeypatch):
        monkeypatch.setenv("GITLAB_API_TOKEN", "token")
        raw = {
            "tracker": {
                "kind": "gitlab",
                "api_key": "$GITLAB_API_TOKEN",
                "project_slug": "g/p",
            }
        }
        cfg = ServiceConfig.from_raw(raw)
        cfg.validate_dispatch()  # Should not raise

    def test_missing_api_key_raises(self):
        raw = {"tracker": {"kind": "gitlab", "project_slug": "g/p", "api_key": ""}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_tracker_api_key"

    def test_missing_project_slug_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {"tracker": {"api_key": "$TOK", "project_slug": ""}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_tracker_project_slug"

    def test_unsupported_tracker_kind_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {"tracker": {"kind": "jira", "api_key": "$TOK", "project_slug": "p"}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "unsupported_tracker_kind"

    def test_empty_codex_command_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {
            "tracker": {"api_key": "$TOK", "project_slug": "g/p"},
            "codex": {"command": ""},
        }
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_codex_command"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_config.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement config.py**

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_config.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/config.py tests/test_config.py
git commit -m "feat: add typed config layer with env var resolution and validation"
```

---

## Chunk 3: Workspace Manager

### Task 6: Workspace Manager

**Files:**
- Create: `symphony/workspace.py`
- Create: `tests/test_workspace.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for workspace manager."""

import asyncio

import pytest

from symphony.config import HooksConfig, WorkspaceConfig
from symphony.errors import WorkspaceError
from symphony.workspace import WorkspaceManager


class TestSanitizeKey:
    def test_alphanumeric_unchanged(self):
        assert WorkspaceManager.sanitize_key("proj-42") == "proj-42"

    def test_special_chars_replaced(self):
        assert WorkspaceManager.sanitize_key("proj-#42") == "proj-_42"

    def test_slash_replaced(self):
        assert WorkspaceManager.sanitize_key("group/proj-#7") == "group_proj-_7"

    def test_dots_and_underscores_preserved(self):
        assert WorkspaceManager.sanitize_key("a.b_c-d") == "a.b_c-d"


class TestCreateForIssue:
    @pytest.fixture
    def mgr(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        return WorkspaceManager(config, hooks)

    @pytest.mark.asyncio
    async def test_creates_new_directory(self, mgr):
        ws = await mgr.create_for_issue("proj-#42")
        assert ws.created_now is True
        assert ws.path.is_dir()
        assert ws.workspace_key == "proj-_42"

    @pytest.mark.asyncio
    async def test_reuses_existing_directory(self, mgr):
        ws1 = await mgr.create_for_issue("proj-#42")
        ws2 = await mgr.create_for_issue("proj-#42")
        assert ws1.path == ws2.path
        assert ws2.created_now is False

    @pytest.mark.asyncio
    async def test_path_outside_root_raises(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        with pytest.raises(WorkspaceError):
            await mgr.create_for_issue("../../etc/passwd")

    @pytest.mark.asyncio
    async def test_after_create_hook_runs_on_new(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="touch hook_ran.txt", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        ws = await mgr.create_for_issue("proj-1")
        assert (ws.path / "hook_ran.txt").exists()

    @pytest.mark.asyncio
    async def test_after_create_hook_not_on_reuse(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="touch hook_ran.txt", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        ws1 = await mgr.create_for_issue("proj-1")
        (ws1.path / "hook_ran.txt").unlink()
        ws2 = await mgr.create_for_issue("proj-1")
        assert not (ws2.path / "hook_ran.txt").exists()

    @pytest.mark.asyncio
    async def test_after_create_failure_removes_dir(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="exit 1", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        with pytest.raises(WorkspaceError):
            await mgr.create_for_issue("proj-fail")
        assert not (tmp_path / "proj-fail").exists()


class TestCleanup:
    @pytest.mark.asyncio
    async def test_cleanup_removes_directory(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        ws = await mgr.create_for_issue("proj-1")
        assert ws.path.is_dir()
        await mgr.cleanup("proj-1")
        assert not ws.path.exists()

    @pytest.mark.asyncio
    async def test_cleanup_nonexistent_is_noop(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        await mgr.cleanup("proj-nope")  # Should not raise
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_workspace.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement workspace.py**

```python
"""Workspace creation, hook execution, and cleanup."""

from __future__ import annotations

import asyncio
import re
import shutil
import signal
from pathlib import Path

from symphony.config import HooksConfig, WorkspaceConfig
from symphony.errors import WorkspaceError
from symphony.logging_ import get_logger
from symphony.models import Workspace

log = get_logger(__name__)

_SAFE_CHARS = re.compile(r"[^A-Za-z0-9._-]")
_MAX_HOOK_OUTPUT = 4096


class WorkspaceManager:
    """Manages per-issue workspace directories and lifecycle hooks."""

    def __init__(self, config: WorkspaceConfig, hooks: HooksConfig) -> None:
        self._root = config.root.resolve()
        self._hooks = hooks

    @staticmethod
    def sanitize_key(identifier: str) -> str:
        """Replace non-safe characters with underscore."""
        return _SAFE_CHARS.sub("_", identifier)

    def _validate_path(self, workspace_path: Path) -> None:
        """Ensure workspace_path is inside workspace root."""
        try:
            workspace_path.resolve().relative_to(self._root.resolve())
        except ValueError:
            raise WorkspaceError(
                "invalid_workspace_path",
                f"Path {workspace_path} is outside root {self._root}",
            )

    async def create_for_issue(self, identifier: str) -> Workspace:
        """Create or reuse a workspace directory for an issue.

        Runs after_create hook on new directories. On hook failure,
        removes the directory and raises WorkspaceError.
        """
        workspace_key = self.sanitize_key(identifier)
        workspace_path = self._root / workspace_key
        self._validate_path(workspace_path)

        created_now = False

        if workspace_path.exists() and not workspace_path.is_dir():
            workspace_path.unlink()

        if not workspace_path.exists():
            workspace_path.mkdir(parents=True, exist_ok=True)
            created_now = True
            log.info(
                "workspace.created",
                identifier=identifier,
                path=str(workspace_path),
            )

        if created_now and self._hooks.after_create:
            ok = await self._run_hook("after_create", self._hooks.after_create, workspace_path)
            if not ok:
                shutil.rmtree(workspace_path, ignore_errors=True)
                raise WorkspaceError(
                    "hook_failed",
                    f"after_create hook failed for {identifier}",
                )

        return Workspace(
            path=workspace_path,
            workspace_key=workspace_key,
            created_now=created_now,
        )

    async def cleanup(self, identifier: str) -> None:
        """Remove a workspace directory, running before_remove hook first."""
        workspace_key = self.sanitize_key(identifier)
        workspace_path = self._root / workspace_key

        if not workspace_path.exists():
            return

        if self._hooks.before_remove:
            await self._run_hook("before_remove", self._hooks.before_remove, workspace_path)

        shutil.rmtree(workspace_path, ignore_errors=True)
        log.info("workspace.removed", identifier=identifier, path=str(workspace_path))

    async def run_before_run(self, workspace_path: Path) -> bool:
        """Run before_run hook. Returns True on success."""
        if not self._hooks.before_run:
            return True
        return await self._run_hook("before_run", self._hooks.before_run, workspace_path)

    async def run_after_run(self, workspace_path: Path) -> None:
        """Run after_run hook (best-effort, failures logged and ignored)."""
        if self._hooks.after_run:
            await self._run_hook("after_run", self._hooks.after_run, workspace_path)

    async def _run_hook(self, name: str, script: str, cwd: Path) -> bool:
        """Execute a hook script via bash -lc. Returns True on success."""
        log.info("hook.started", hook=name, cwd=str(cwd))
        timeout_s = self._hooks.timeout_ms / 1000.0

        try:
            proc = await asyncio.create_subprocess_exec(
                "bash", "-lc", script,
                cwd=str(cwd),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as e:
            log.error("hook.spawn_failed", hook=name, error=str(e))
            return False

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout_s
            )
        except asyncio.TimeoutError:
            log.error("hook.timeout", hook=name, timeout_ms=self._hooks.timeout_ms)
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                proc.kill()
            return False

        if stdout:
            log.debug("hook.stdout", hook=name, output=stdout[:_MAX_HOOK_OUTPUT].decode(errors="replace"))
        if stderr:
            log.debug("hook.stderr", hook=name, output=stderr[:_MAX_HOOK_OUTPUT].decode(errors="replace"))

        if proc.returncode != 0:
            log.error("hook.failed", hook=name, returncode=proc.returncode)
            return False

        log.info("hook.completed", hook=name)
        return True
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_workspace.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/workspace.py tests/test_workspace.py
git commit -m "feat: add workspace manager with hook execution and path safety"
```

---

## Chunk 4: GitLab Tracker Client

### Task 7: Tracker Abstract Base & GitLab Client

**Files:**
- Create: `symphony/tracker/__init__.py`
- Create: `symphony/tracker/base.py`
- Create: `symphony/tracker/gitlab.py`
- Create: `tests/test_tracker.py`

- [ ] **Step 1: Write failing tests**

```python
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_tracker.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Create tracker/__init__.py and base.py**

`symphony/tracker/__init__.py`:
```python
"""Issue tracker adapters."""

from symphony.tracker.base import TrackerClient

__all__ = ["TrackerClient"]
```

`symphony/tracker/base.py`:
```python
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
```

- [ ] **Step 4: Implement gitlab.py**

```python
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

        # Map global IDs to IIDs for GitLab API query
        target_iids = [self._id_to_iid[gid] for gid in issue_ids if gid in self._id_to_iid]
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
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_tracker.py -v`
Expected: All PASS

- [ ] **Step 6: Commit**

```bash
git add symphony/tracker/ tests/test_tracker.py
git commit -m "feat: add GitLab REST API tracker client with label-based state model"
```

---

## Chunk 5: Agent Runner

### Task 8: Codex Session & Agent Runner

**Files:**
- Create: `symphony/agent.py`
- Create: `tests/test_agent.py`

- [ ] **Step 1: Write failing tests for prompt building and event parsing**

```python
"""Tests for agent runner."""

import asyncio
import json

import pytest

from symphony.agent import AgentEvent, CodexSession, build_turn_prompt
from symphony.config import CodexConfig
from symphony.errors import AgentError
from symphony.models import Issue


@pytest.fixture
def sample_issue():
    return Issue(
        id="123", iid=42, identifier="proj-#42",
        title="Fix bug", state="Todo",
    )


class TestBuildTurnPrompt:
    def test_first_turn_renders_template(self, sample_issue):
        template = "Work on {{ issue.identifier }}: {{ issue.title }}"
        result = build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert result == "Work on proj-#42: Fix bug"

    def test_continuation_turn(self, sample_issue):
        template = "Work on {{ issue.identifier }}"
        result = build_turn_prompt(template, sample_issue, attempt=2, turn=3, max_turns=20)
        assert "Continue working on proj-#42" in result
        assert "Turn 3/20" in result

    def test_strict_mode_fails_on_unknown_var(self, sample_issue):
        template = "{{ unknown_variable }}"
        with pytest.raises(AgentError) as exc_info:
            build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert exc_info.value.code == "template_render_error"

    def test_attempt_available_in_template(self, sample_issue):
        template = "Attempt: {{ attempt }}"
        result = build_turn_prompt(template, sample_issue, attempt=3, turn=1, max_turns=20)
        assert result == "Attempt: 3"

    def test_attempt_none_in_template(self, sample_issue):
        template = "Attempt: {{ attempt }}"
        result = build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert result == "Attempt: None"


class TestAgentEventParsing:
    def test_parse_turn_completed(self):
        line = json.dumps({"method": "turn/completed", "params": {}})
        event = AgentEvent.from_line(line)
        assert event.method == "turn/completed"

    def test_parse_malformed_json(self):
        event = AgentEvent.from_line("not json at all")
        assert event.method == "malformed"

    def test_parse_approval_request(self):
        line = json.dumps({"method": "item/approve", "id": "ap-1", "params": {"type": "command"}})
        event = AgentEvent.from_line(line)
        assert event.method == "item/approve"
        assert event.msg_id == "ap-1"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_agent.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement agent.py**

```python
"""Codex app-server subprocess client and agent runner."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import jinja2

from symphony.config import CodexConfig
from symphony.errors import AgentError
from symphony.logging_ import get_logger
from symphony.models import Issue, RunStatus

log = get_logger(__name__)

_MAX_LINE_SIZE = 10 * 1024 * 1024  # 10 MB


def build_turn_prompt(
    template: str,
    issue: Issue,
    attempt: int | None,
    turn: int,
    max_turns: int,
) -> str:
    """Build the prompt for a given turn.

    Turn 1: renders the full Jinja2 template in strict mode.
    Turn > 1: sends continuation guidance only.
    """
    if turn > 1:
        return f"Continue working on {issue.identifier}. Turn {turn}/{max_turns}."

    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    try:
        tmpl = env.from_string(template)
        return tmpl.render(issue=issue, attempt=attempt)
    except jinja2.UndefinedError as e:
        raise AgentError("template_render_error", str(e)) from e
    except jinja2.TemplateSyntaxError as e:
        raise AgentError("template_parse_error", str(e)) from e


@dataclass
class AgentEvent:
    """Parsed protocol event from codex app-server stdout."""

    method: str
    msg_id: str | None = None
    params: dict = field(default_factory=dict)
    result: dict | None = None
    raw: dict = field(default_factory=dict)
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @classmethod
    def from_line(cls, line: str) -> AgentEvent:
        """Parse a single JSON line from stdout."""
        try:
            data = json.loads(line)
        except (json.JSONDecodeError, TypeError):
            return cls(method="malformed", raw={"line": line[:1000]})

        if not isinstance(data, dict):
            return cls(method="malformed", raw={"line": line[:1000]})

        return cls(
            method=data.get("method", data.get("type", "other_message")),
            msg_id=data.get("id"),
            params=data.get("params", {}),
            result=data.get("result"),
            raw=data,
        )


class CodexSession:
    """Manages a single codex app-server subprocess session."""

    def __init__(self, config: CodexConfig) -> None:
        self._config = config
        self._process: asyncio.subprocess.Process | None = None
        self._next_id = 1
        self._thread_id: str | None = None

    async def start(self, workspace_path: Path) -> str:
        """Launch the subprocess and perform the startup handshake.

        Returns the thread_id.
        """
        cmd = self._config.command
        log.info("codex.launching", command=cmd, cwd=str(workspace_path))

        try:
            self._process = await asyncio.create_subprocess_exec(
                "bash", "-lc", cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(workspace_path),
            )
        except OSError as e:
            raise AgentError("codex_not_found", f"Failed to launch: {e}") from e

        # 1. initialize
        resp = await self._request("initialize", {
            "clientInfo": {"name": "symphony", "version": "1.0"},
            "capabilities": {},
        })

        # 2. initialized notification
        await self._notify("initialized", {})

        # 3. thread/start
        resp = await self._request("thread/start", {
            "approvalPolicy": self._config.approval_policy,
            "sandbox": self._config.thread_sandbox,
            "cwd": str(workspace_path),
        })
        self._thread_id = resp.get("result", {}).get("thread", {}).get("id", "unknown")
        return self._thread_id

    async def start_turn(
        self, prompt: str, issue: Issue, workspace_path: Path
    ) -> str:
        """Send turn/start and return the turn_id."""
        if not self._thread_id:
            raise AgentError("invalid_session", "No active thread")

        resp = await self._request("turn/start", {
            "threadId": self._thread_id,
            "input": [{"type": "text", "text": prompt}],
            "cwd": str(workspace_path),
            "title": f"{issue.identifier}: {issue.title}",
            "approvalPolicy": self._config.approval_policy,
            "sandboxPolicy": {"type": self._config.turn_sandbox_policy},
        })
        return resp.get("result", {}).get("turn", {}).get("id", "unknown")

    async def stream_turn(
        self, on_event: Callable[[AgentEvent], None]
    ) -> str:
        """Read events until turn completes. Returns terminal method name."""
        if not self._process or not self._process.stdout:
            raise AgentError("port_exit", "Process not running")

        timeout_s = self._config.turn_timeout_ms / 1000.0

        try:
            return await asyncio.wait_for(
                self._stream_loop(on_event), timeout=timeout_s
            )
        except asyncio.TimeoutError:
            raise AgentError("turn_timeout", "Turn timed out")

    async def _stream_loop(self, on_event: Callable[[AgentEvent], None]) -> str:
        """Internal event loop reading stdout lines."""
        assert self._process and self._process.stdout

        while True:
            try:
                line_bytes = await self._process.stdout.readline()
            except asyncio.LimitOverrunError:
                continue

            if not line_bytes:
                raise AgentError("port_exit", "Process exited during turn")

            line = line_bytes.decode(errors="replace").strip()
            if not line:
                continue

            event = AgentEvent.from_line(line)
            on_event(event)

            # Handle approval requests — auto-approve
            if event.method in ("item/approve",) and event.msg_id:
                await self._send({"id": event.msg_id, "result": {"approved": True}})
                continue

            # Handle user input required — hard fail
            if event.method in ("item/tool/requestUserInput",) or (
                event.params.get("inputRequired")
            ):
                raise AgentError("turn_input_required", "User input requested")

            # Handle unsupported tool calls
            if event.method == "item/tool/call" and event.msg_id:
                await self._send({
                    "id": event.msg_id,
                    "result": {"success": False, "error": "unsupported_tool_call"},
                })
                continue

            # Terminal events
            if event.method == "turn/completed":
                return "turn/completed"
            if event.method in ("turn/failed", "turn/cancelled"):
                raise AgentError(
                    "turn_failed" if event.method == "turn/failed" else "turn_cancelled",
                    f"Turn ended: {event.method}",
                )

    async def stop(self) -> None:
        """Terminate the subprocess."""
        if self._process and self._process.returncode is None:
            self._process.terminate()
            try:
                await asyncio.wait_for(self._process.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                self._process.kill()
            log.info("codex.stopped", pid=self._process.pid)

    async def _request(self, method: str, params: dict) -> dict:
        """Send a request and wait for a matching response."""
        msg_id = self._next_id
        self._next_id += 1
        await self._send({"id": msg_id, "method": method, "params": params})

        timeout_s = self._config.read_timeout_ms / 1000.0
        try:
            return await asyncio.wait_for(self._read_response(msg_id), timeout=timeout_s)
        except asyncio.TimeoutError:
            raise AgentError("response_timeout", f"Timeout waiting for {method} response")

    async def _read_response(self, expected_id: int) -> dict:
        """Read lines until we get a response matching expected_id."""
        if not self._process or not self._process.stdout:
            raise AgentError("port_exit", "Process not running")

        while True:
            line_bytes = await self._process.stdout.readline()
            if not line_bytes:
                raise AgentError("port_exit", "Process exited during handshake")

            line = line_bytes.decode(errors="replace").strip()
            if not line:
                continue

            try:
                data = json.loads(line)
            except json.JSONDecodeError:
                continue

            if isinstance(data, dict) and data.get("id") == expected_id:
                return data

    async def _notify(self, method: str, params: dict) -> None:
        """Send a notification (no id, no response expected)."""
        await self._send({"method": method, "params": params})

    async def _send(self, msg: dict) -> None:
        """Write a JSON message + newline to stdin."""
        if not self._process or not self._process.stdin:
            raise AgentError("port_exit", "Process not running")

        data = json.dumps(msg) + "\n"
        self._process.stdin.write(data.encode())
        await self._process.stdin.drain()
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_agent.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/agent.py tests/test_agent.py
git commit -m "feat: add Codex app-server session client with JSON-RPC protocol"
```

---

## Chunk 6: Orchestrator

### Task 9: Orchestrator State & Dispatch Logic

**Files:**
- Create: `symphony/orchestrator.py`
- Create: `tests/test_orchestrator.py`

- [ ] **Step 1: Write failing tests for core orchestrator logic**

```python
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_orchestrator.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement orchestrator.py**

```python
"""Orchestrator — poll loop, state machine, retry, reconciliation."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from symphony.agent import AgentEvent, CodexSession, build_turn_prompt
from symphony.config import ServiceConfig
from symphony.errors import AgentError, ConfigError, TrackerError, WorkspaceError
from symphony.logging_ import get_logger
from symphony.models import Issue, RetryEntry, RunStatus, TokenTotals
from symphony.tracker.base import TrackerClient
from symphony.workspace import WorkspaceManager

log = get_logger(__name__)


@dataclass
class RunningEntry:
    """In-memory record of a running worker."""
    worker_task: asyncio.Task
    identifier: str
    issue: Issue
    session_id: str | None = None
    codex_app_server_pid: str | None = None
    last_codex_message: str | None = None
    last_codex_event: str | None = None
    last_codex_timestamp: datetime | None = None
    codex_input_tokens: int = 0
    codex_output_tokens: int = 0
    codex_total_tokens: int = 0
    last_reported_input_tokens: int = 0
    last_reported_output_tokens: int = 0
    last_reported_total_tokens: int = 0
    retry_attempt: int | None = None
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    turn_count: int = 0


@dataclass
class OrchestratorState:
    """Mutable in-memory orchestrator state."""
    max_concurrent_agents: int = 10
    poll_interval_ms: int = 30000
    running: dict[str, RunningEntry] = field(default_factory=dict)
    claimed: set[str] = field(default_factory=set)
    retry_attempts: dict[str, RetryEntry] = field(default_factory=dict)
    retry_timers: dict[str, asyncio.TimerHandle] = field(default_factory=dict)
    completed: set[str] = field(default_factory=set)
    codex_totals: TokenTotals = field(default_factory=TokenTotals)
    codex_rate_limits: dict | None = None


class Orchestrator:
    """Main orchestration loop — single authority for scheduling state."""

    def __init__(
        self,
        config: ServiceConfig,
        tracker: TrackerClient,
        workspace_mgr: WorkspaceManager,
        prompt_template: str,
    ) -> None:
        self._config = config
        self._tracker = tracker
        self._workspace_mgr = workspace_mgr
        self._prompt_template = prompt_template
        self._state = OrchestratorState(
            max_concurrent_agents=config.agent.max_concurrent_agents,
            poll_interval_ms=config.polling.interval_ms,
        )
        self._running = True
        self._refresh_event = asyncio.Event()
        self._tick_task: asyncio.Task | None = None

    # === Public API ===

    async def start(self) -> None:
        """Start the orchestration loop."""
        log.info("orchestrator.starting")
        try:
            self._config.validate_dispatch()
        except ConfigError as e:
            log.error("orchestrator.startup_validation_failed", code=e.code, message=e.message)
            raise

        await self._startup_terminal_cleanup()
        await self._tick()

        while self._running:
            delay_s = self._state.poll_interval_ms / 1000.0
            try:
                await asyncio.wait_for(self._refresh_event.wait(), timeout=delay_s)
                self._refresh_event.clear()
            except asyncio.TimeoutError:
                pass

            if self._running:
                await self._tick()

    async def stop(self) -> None:
        """Graceful shutdown."""
        log.info("orchestrator.stopping")
        self._running = False
        self._refresh_event.set()

        # Cancel retry timers
        for timer in self._state.retry_timers.values():
            timer.cancel()
        self._state.retry_timers.clear()

        # Cancel running workers
        for issue_id, entry in list(self._state.running.items()):
            entry.worker_task.cancel()
            try:
                await asyncio.wait_for(entry.worker_task, timeout=30.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass

        self._state.running.clear()
        self._state.claimed.clear()
        log.info("orchestrator.stopped")

    def trigger_refresh(self) -> None:
        """Trigger an immediate poll+reconcile cycle (from HTTP API)."""
        self._refresh_event.set()

    def reload_config(self, config: ServiceConfig, prompt_template: str) -> None:
        """Apply new config from workflow reload."""
        self._config = config
        self._prompt_template = prompt_template
        self._state.poll_interval_ms = config.polling.interval_ms
        self._state.max_concurrent_agents = config.agent.max_concurrent_agents
        log.info("orchestrator.config_reloaded")

    def snapshot(self) -> dict:
        """Return current state for HTTP API."""
        now = datetime.now(timezone.utc)
        running_list = []
        for entry in self._state.running.values():
            running_list.append({
                "issue_id": entry.issue.id,
                "issue_identifier": entry.identifier,
                "state": entry.issue.state,
                "session_id": entry.session_id,
                "turn_count": entry.turn_count,
                "last_event": entry.last_codex_event,
                "last_message": entry.last_codex_message,
                "started_at": entry.started_at.isoformat(),
                "last_event_at": entry.last_codex_timestamp.isoformat() if entry.last_codex_timestamp else None,
                "tokens": {
                    "input_tokens": entry.codex_input_tokens,
                    "output_tokens": entry.codex_output_tokens,
                    "total_tokens": entry.codex_total_tokens,
                },
            })

        retrying_list = []
        for entry in self._state.retry_attempts.values():
            retrying_list.append({
                "issue_id": entry.issue_id,
                "issue_identifier": entry.identifier,
                "attempt": entry.attempt,
                "due_at": datetime.fromtimestamp(entry.due_at_ms / 1000, tz=timezone.utc).isoformat(),
                "error": entry.error,
            })

        # Compute seconds_running: cumulative + active elapsed
        active_seconds = sum(
            (now - e.started_at).total_seconds()
            for e in self._state.running.values()
        )

        return {
            "generated_at": now.isoformat(),
            "counts": {
                "running": len(self._state.running),
                "retrying": len(self._state.retry_attempts),
            },
            "running": running_list,
            "retrying": retrying_list,
            "codex_totals": {
                "input_tokens": self._state.codex_totals.input_tokens,
                "output_tokens": self._state.codex_totals.output_tokens,
                "total_tokens": self._state.codex_totals.total_tokens,
                "seconds_running": self._state.codex_totals.seconds_running + active_seconds,
            },
            "rate_limits": self._state.codex_rate_limits,
        }

    def get_issue_detail(self, issue_identifier: str) -> dict | None:
        """Return detail for a specific issue, or None if not found."""
        for issue_id, entry in self._state.running.items():
            if entry.identifier == issue_identifier:
                return {
                    "issue_identifier": entry.identifier,
                    "issue_id": issue_id,
                    "status": "running",
                    "workspace": {"path": str(self._workspace_mgr._root / self._workspace_mgr.sanitize_key(entry.identifier))},
                    "attempts": {"current_retry_attempt": entry.retry_attempt},
                    "running": {
                        "session_id": entry.session_id,
                        "turn_count": entry.turn_count,
                        "state": entry.issue.state,
                        "started_at": entry.started_at.isoformat(),
                        "last_event": entry.last_codex_event,
                        "last_message": entry.last_codex_message,
                    },
                    "retry": None,
                    "last_error": None,
                }
        for issue_id, retry in self._state.retry_attempts.items():
            if retry.identifier == issue_identifier:
                return {
                    "issue_identifier": retry.identifier,
                    "issue_id": issue_id,
                    "status": "retrying",
                    "workspace": {"path": str(self._workspace_mgr._root / self._workspace_mgr.sanitize_key(retry.identifier))},
                    "attempts": {"current_retry_attempt": retry.attempt},
                    "running": None,
                    "retry": {
                        "attempt": retry.attempt,
                        "error": retry.error,
                    },
                    "last_error": retry.error,
                }
        return None

    # === Tick ===

    async def _tick(self) -> None:
        """Single poll-and-dispatch tick."""
        await self._reconcile_running_issues()

        try:
            self._config.validate_dispatch()
        except ConfigError as e:
            log.error("dispatch.validation_failed", code=e.code)
            return

        try:
            issues = await self._tracker.fetch_candidate_issues()
        except TrackerError as e:
            log.error("dispatch.tracker_fetch_failed", code=e.code, message=e.message)
            return

        for issue in self.sort_for_dispatch(issues):
            if self._available_global_slots() <= 0:
                break
            if self._should_dispatch(issue):
                await self._dispatch_issue(issue, attempt=None)

    # === Sorting ===

    @staticmethod
    def sort_for_dispatch(issues: list[Issue]) -> list[Issue]:
        """Sort: priority ASC (null last), created_at ASC, identifier ASC."""
        def sort_key(issue: Issue):
            p = issue.priority if issue.priority is not None else 999999
            ca = issue.created_at or datetime.min.replace(tzinfo=timezone.utc)
            return (p, ca, issue.identifier)
        return sorted(issues, key=sort_key)

    # === Eligibility ===

    def _should_dispatch(self, issue: Issue) -> bool:
        """Check if an issue is dispatch-eligible."""
        if not all([issue.id, issue.identifier, issue.title, issue.state]):
            return False

        state_lower = issue.state.lower()
        active_lower = [s.lower() for s in self._config.tracker.active_states]
        terminal_lower = [s.lower() for s in self._config.tracker.terminal_states]

        if state_lower not in active_lower or state_lower in terminal_lower:
            return False

        if issue.id in self._state.running or issue.id in self._state.claimed:
            return False

        if self._available_global_slots() <= 0:
            return False

        if self._available_state_slots(issue.state) <= 0:
            return False

        # Todo blocker rule
        if state_lower == "todo" and issue.blocked_by:
            for blocker in issue.blocked_by:
                if blocker.state and blocker.state.lower() not in terminal_lower:
                    return False

        return True

    def _available_global_slots(self) -> int:
        return max(self._state.max_concurrent_agents - len(self._state.running), 0)

    def _available_state_slots(self, state: str) -> int:
        by_state = self._config.agent.max_concurrent_agents_by_state
        state_lower = state.lower()
        if state_lower not in by_state:
            return self._available_global_slots()
        limit = by_state[state_lower]
        count = sum(
            1 for e in self._state.running.values()
            if e.issue.state.lower() == state_lower
        )
        return max(limit - count, 0)

    # === Dispatch ===

    async def _dispatch_issue(self, issue: Issue, attempt: int | None) -> None:
        """Spawn a worker task for the issue."""
        log.info(
            "issue.dispatching",
            issue_id=issue.id,
            issue_identifier=issue.identifier,
            attempt=attempt,
        )

        task = asyncio.create_task(
            self._run_worker(issue, attempt),
            name=f"worker-{issue.identifier}",
        )

        self._state.running[issue.id] = RunningEntry(
            worker_task=task,
            identifier=issue.identifier,
            issue=issue,
            retry_attempt=attempt,
        )
        self._state.claimed.add(issue.id)
        self._state.retry_attempts.pop(issue.id, None)
        self._state.retry_timers.pop(issue.id, None)

        task.add_done_callback(lambda t: asyncio.ensure_future(self._on_worker_done(issue.id, t)))

    async def _run_worker(self, issue: Issue, attempt: int | None) -> None:
        """Worker coroutine: workspace → prompt → agent session → turns."""
        # Prepare workspace
        ws = await self._workspace_mgr.create_for_issue(issue.identifier)

        if not await self._workspace_mgr.run_before_run(ws.path):
            raise AgentError("hook_failed", "before_run hook failed")

        session = CodexSession(self._config.codex)
        try:
            thread_id = await session.start(ws.path)

            entry = self._state.running.get(issue.id)

            max_turns = self._config.agent.max_turns
            current_issue = issue

            for turn in range(1, max_turns + 1):
                prompt = build_turn_prompt(
                    self._prompt_template, current_issue, attempt, turn, max_turns
                )

                turn_id = await session.start_turn(prompt, current_issue, ws.path)
                session_id = f"{thread_id}-{turn_id}"

                if entry:
                    entry.session_id = session_id
                    entry.turn_count = turn

                def on_event(event: AgentEvent, _entry=entry):
                    if _entry:
                        _entry.last_codex_event = event.method
                        _entry.last_codex_timestamp = event.timestamp
                        if event.params.get("message"):
                            _entry.last_codex_message = str(event.params["message"])[:200]

                await session.stream_turn(on_event)

                # Re-check issue state
                try:
                    refreshed = await self._tracker.fetch_issue_states_by_ids(
                        [issue.id]
                    )
                    if refreshed:
                        current_issue = refreshed[0]
                        active_lower = [s.lower() for s in self._config.tracker.active_states]
                        if current_issue.state.lower() not in active_lower:
                            break
                except TrackerError:
                    break

        finally:
            await session.stop()
            await self._workspace_mgr.run_after_run(ws.path)

    async def _on_worker_done(self, issue_id: str, task: asyncio.Task) -> None:
        """Handle worker task completion."""
        entry = self._state.running.pop(issue_id, None)
        if entry:
            duration = (datetime.now(timezone.utc) - entry.started_at).total_seconds()
            self._state.codex_totals.seconds_running += duration

        identifier = entry.identifier if entry else issue_id
        prev_attempt = entry.retry_attempt if entry else None

        if task.cancelled():
            # Cancelled (by reconciliation or shutdown) → exponential backoff
            log.warning("worker.cancelled", issue_id=issue_id)
            next_attempt = (prev_attempt or 0) + 1
            self._schedule_retry(
                issue_id, attempt=next_attempt, identifier=identifier,
                error="cancelled", continuation=False,
            )
            return

        exc = task.exception()
        if exc is None:
            # Normal exit → continuation retry
            log.info("worker.completed", issue_id=issue_id)
            self._state.completed.add(issue_id)
            self._schedule_retry(
                issue_id, attempt=1, identifier=identifier, continuation=True,
            )
        else:
            # Abnormal exit → exponential backoff
            error_msg = str(exc)
            log.error("worker.failed", issue_id=issue_id, error=error_msg)
            next_attempt = (prev_attempt or 0) + 1
            self._schedule_retry(
                issue_id, attempt=next_attempt, identifier=identifier,
                error=error_msg, continuation=False,
            )

    # === Retry ===

    @staticmethod
    def compute_retry_delay(attempt: int, continuation: bool, max_backoff_ms: int) -> float:
        """Compute retry delay in seconds."""
        if continuation:
            return 1.0
        delay_ms = min(10000 * (2 ** (attempt - 1)), max_backoff_ms)
        return delay_ms / 1000.0

    def _schedule_retry(
        self, issue_id: str, attempt: int, identifier: str,
        error: str | None = None, continuation: bool = False,
    ) -> None:
        """Cancel existing timer and schedule a new retry."""
        old_timer = self._state.retry_timers.pop(issue_id, None)
        if old_timer:
            old_timer.cancel()

        delay_s = self.compute_retry_delay(
            attempt, continuation, self._config.agent.max_retry_backoff_ms
        )
        loop = asyncio.get_event_loop()
        import time
        due_at_ms = time.monotonic() * 1000 + delay_s * 1000

        self._state.retry_attempts[issue_id] = RetryEntry(
            issue_id=issue_id,
            identifier=identifier,
            attempt=attempt,
            due_at_ms=due_at_ms,
            error=error,
        )

        timer = loop.call_later(
            delay_s,
            lambda: asyncio.ensure_future(self._on_retry_timer(issue_id)),
        )
        self._state.retry_timers[issue_id] = timer

    async def _on_retry_timer(self, issue_id: str) -> None:
        """Handle retry timer firing."""
        entry = self._state.retry_attempts.pop(issue_id, None)
        self._state.retry_timers.pop(issue_id, None)
        if not entry:
            return

        try:
            candidates = await self._tracker.fetch_candidate_issues()
        except TrackerError:
            self._schedule_retry(
                issue_id, entry.attempt + 1, entry.identifier,
                error="retry poll failed", continuation=False,
            )
            return

        issue = next((i for i in candidates if i.id == issue_id), None)
        if issue is None:
            self._state.claimed.discard(issue_id)
            return

        if self._available_global_slots() <= 0:
            self._schedule_retry(
                issue_id, entry.attempt + 1, issue.identifier,
                error="no available orchestrator slots", continuation=False,
            )
            return

        await self._dispatch_issue(issue, attempt=entry.attempt)

    # === Reconciliation ===

    async def _reconcile_running_issues(self) -> None:
        """Reconcile stalled and state-changed issues."""
        if not self._state.running:
            return

        # Part A: Stall detection
        stall_ms = self._config.codex.stall_timeout_ms
        if stall_ms > 0:
            now = datetime.now(timezone.utc)
            for issue_id, entry in list(self._state.running.items()):
                ref_time = entry.last_codex_timestamp or entry.started_at
                elapsed_ms = (now - ref_time).total_seconds() * 1000
                if elapsed_ms > stall_ms:
                    log.warning(
                        "reconciliation.stalled",
                        issue_id=issue_id,
                        elapsed_ms=elapsed_ms,
                    )
                    entry.worker_task.cancel()

        # Part B: Tracker state refresh
        running_ids = list(self._state.running.keys())
        try:
            refreshed = await self._tracker.fetch_issue_states_by_ids(running_ids)
        except TrackerError:
            log.debug("reconciliation.state_refresh_failed")
            return

        refreshed_map = {i.id: i for i in refreshed}
        terminal_lower = [s.lower() for s in self._config.tracker.terminal_states]
        active_lower = [s.lower() for s in self._config.tracker.active_states]

        for issue_id, entry in list(self._state.running.items()):
            issue = refreshed_map.get(issue_id)
            if not issue:
                continue

            state_lower = issue.state.lower()
            if state_lower in terminal_lower:
                entry.worker_task.cancel()
                await self._workspace_mgr.cleanup(entry.identifier)
            elif state_lower in active_lower:
                entry.issue = issue
            else:
                entry.worker_task.cancel()

    # === Startup Cleanup ===

    async def _startup_terminal_cleanup(self) -> None:
        """Remove workspaces for issues in terminal states."""
        try:
            terminal_issues = await self._tracker.fetch_issues_by_states(
                self._config.tracker.terminal_states
            )
        except TrackerError as e:
            log.warning("startup.terminal_cleanup_failed", error=e.message)
            return

        for issue in terminal_issues:
            await self._workspace_mgr.cleanup(issue.identifier)
            log.info("startup.workspace_cleaned", identifier=issue.identifier)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_orchestrator.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/orchestrator.py tests/test_orchestrator.py
git commit -m "feat: add orchestrator with dispatch, retry, reconciliation, and state machine"
```

---

## Chunk 7: HTTP Server & CLI

### Task 10: FastAPI HTTP Server

**Files:**
- Create: `symphony/server.py`
- Create: `tests/test_server.py`

- [ ] **Step 1: Write failing tests**

```python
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_server.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement server.py**

```python
"""FastAPI HTTP server for dashboard and REST API."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

import jinja2

from symphony.logging_ import get_logger

log = get_logger(__name__)

_TEMPLATES_DIR = Path(__file__).parent / "templates"


def create_app(orchestrator) -> FastAPI:
    """Create the FastAPI application."""

    app = FastAPI(title="Symphony", version="0.1.0")
    jinja_env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(_TEMPLATES_DIR)),
        autoescape=True,
    )

    @app.get("/", response_class=HTMLResponse)
    async def dashboard():
        try:
            tmpl = jinja_env.get_template("dashboard.html")
            state = orchestrator.snapshot()
            return HTMLResponse(tmpl.render(state=state))
        except Exception as e:
            log.error("dashboard.render_failed", error=str(e))
            return HTMLResponse("<h1>Dashboard Error</h1>", status_code=500)

    @app.get("/api/v1/state")
    async def get_state():
        return orchestrator.snapshot()

    @app.api_route("/api/v1/state", methods=["POST", "PUT", "DELETE", "PATCH"])
    async def state_method_not_allowed():
        return JSONResponse(
            status_code=405,
            content={"error": {"code": "method_not_allowed", "message": "Use GET"}},
        )

    @app.get("/api/v1/{issue_identifier}")
    async def get_issue(issue_identifier: str):
        detail = orchestrator.get_issue_detail(issue_identifier)
        if detail is None:
            return JSONResponse(
                status_code=404,
                content={"error": {"code": "issue_not_found", "message": f"Issue {issue_identifier} not found"}},
            )
        return detail

    @app.post("/api/v1/refresh")
    async def refresh():
        orchestrator.trigger_refresh()
        return JSONResponse(
            status_code=202,
            content={
                "queued": True,
                "coalesced": False,
                "requested_at": datetime.now(timezone.utc).isoformat(),
                "operations": ["poll", "reconcile"],
            },
        )

    return app
```

- [ ] **Step 4: Create dashboard template**

Create: `symphony/templates/dashboard.html`

```html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Symphony Dashboard</title>
    <style>
        body { font-family: monospace; margin: 2rem; background: #1a1a2e; color: #e0e0e0; }
        h1 { color: #00d4ff; }
        table { border-collapse: collapse; width: 100%; margin: 1rem 0; }
        th, td { border: 1px solid #333; padding: 0.5rem; text-align: left; }
        th { background: #16213e; color: #00d4ff; }
        tr:nth-child(even) { background: #0f3460; }
        .count { font-size: 2rem; color: #00d4ff; }
        .section { margin: 2rem 0; }
        .refresh-btn { background: #00d4ff; color: #1a1a2e; border: none; padding: 0.5rem 1rem; cursor: pointer; font-family: monospace; }
    </style>
</head>
<body>
    <h1>Symphony Dashboard</h1>
    <button class="refresh-btn" onclick="location.reload()">Refresh</button>

    <div class="section">
        <h2>Overview</h2>
        <p>Running: <span class="count">{{ state.counts.running }}</span>
           Retrying: <span class="count">{{ state.counts.retrying }}</span></p>
        <p>Tokens: {{ state.codex_totals.total_tokens }} total |
           Runtime: {{ "%.1f"|format(state.codex_totals.seconds_running) }}s</p>
    </div>

    {% if state.running %}
    <div class="section">
        <h2>Running Sessions</h2>
        <table>
            <tr><th>Issue</th><th>State</th><th>Session</th><th>Turns</th><th>Last Event</th><th>Tokens</th></tr>
            {% for s in state.running %}
            <tr>
                <td>{{ s.issue_identifier }}</td>
                <td>{{ s.state }}</td>
                <td>{{ s.session_id or '-' }}</td>
                <td>{{ s.turn_count }}</td>
                <td>{{ s.last_event or '-' }}</td>
                <td>{{ s.tokens.total_tokens }}</td>
            </tr>
            {% endfor %}
        </table>
    </div>
    {% endif %}

    {% if state.retrying %}
    <div class="section">
        <h2>Retry Queue</h2>
        <table>
            <tr><th>Issue</th><th>Attempt</th><th>Due At</th><th>Error</th></tr>
            {% for r in state.retrying %}
            <tr>
                <td>{{ r.issue_identifier }}</td>
                <td>{{ r.attempt }}</td>
                <td>{{ r.due_at }}</td>
                <td>{{ r.error or '-' }}</td>
            </tr>
            {% endfor %}
        </table>
    </div>
    {% endif %}

    <script>
        setTimeout(() => fetch('/api/v1/state').then(r => r.json()).then(data => {
            document.querySelector('.count').textContent = data.counts.running;
        }), 10000);
    </script>
</body>
</html>
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_server.py -v`
Expected: All PASS

- [ ] **Step 6: Commit**

```bash
git add symphony/server.py symphony/templates/dashboard.html tests/test_server.py
git commit -m "feat: add FastAPI HTTP server with dashboard and REST API"
```

### Task 11: CLI Entry Point

**Files:**
- Create: `symphony/cli.py`
- Create: `tests/test_cli.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for CLI entry point."""

import pytest

from symphony.cli import parse_args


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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_cli.py -v`
Expected: FAIL (ImportError)

- [ ] **Step 3: Implement cli.py**

```python
"""CLI entry point for Symphony."""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from pathlib import Path

from symphony.config import ServiceConfig
from symphony.errors import ConfigError, SymphonyError, WorkflowError
from symphony.logging_ import configure_logging, get_logger
from symphony.orchestrator import Orchestrator
from symphony.server import create_app
from symphony.tracker.gitlab import GitLabClient
from symphony.workflow import WorkflowLoader
from symphony.workspace import WorkspaceManager

log = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        prog="symphony",
        description="GitLab-based coding agent orchestrator",
    )
    parser.add_argument(
        "workflow_path",
        nargs="?",
        default="./WORKFLOW.md",
        help="Path to WORKFLOW.md (default: ./WORKFLOW.md)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="HTTP server port (overrides server.port in workflow config)",
    )
    parser.add_argument(
        "--json-log",
        action="store_true",
        default=False,
        help="Use JSON log format instead of console",
    )
    return parser.parse_args(argv)


async def run_all(
    orchestrator: Orchestrator,
    workflow_loader: WorkflowLoader,
    config: ServiceConfig,
    port: int | None,
    http_client: "httpx.AsyncClient | None" = None,
) -> None:
    """Run orchestrator, HTTP server, and file watcher concurrently."""
    tasks: list[asyncio.Task] = []

    # Orchestrator
    tasks.append(asyncio.create_task(orchestrator.start(), name="orchestrator"))

    # Workflow watcher
    def on_reload():
        wf = workflow_loader.effective
        new_config = ServiceConfig.from_raw(wf.config)
        orchestrator.reload_config(new_config, wf.prompt_template)

    tasks.append(asyncio.create_task(workflow_loader.watch(on_reload), name="watcher"))

    # HTTP server
    effective_port = port or config.server.port
    if effective_port is not None:
        import uvicorn
        app = create_app(orchestrator)
        uv_config = uvicorn.Config(
            app, host="127.0.0.1", port=effective_port,
            log_level="warning",
        )
        server = uvicorn.Server(uv_config)
        tasks.append(asyncio.create_task(server.serve(), name="http"))
        log.info("server.started", port=effective_port)

    # Signal handling
    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()

    def handle_signal():
        log.info("signal.received")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_signal)

    # Wait for shutdown signal
    await stop_event.wait()

    # Graceful shutdown
    log.info("shutdown.started")
    await orchestrator.stop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    # Close httpx client
    if http_client:
        await http_client.aclose()
    log.info("shutdown.completed")


def main(argv: list[str] | None = None) -> None:
    """Main entry point."""
    args = parse_args(argv)
    configure_logging(json_format=args.json_log)

    workflow_path = Path(args.workflow_path)
    if not workflow_path.exists():
        print(f"Error: Workflow file not found: {workflow_path}", file=sys.stderr)
        sys.exit(1)

    try:
        loader = WorkflowLoader(workflow_path)
        wf = loader.load()
        config = ServiceConfig.from_raw(wf.config)

        import httpx
        http_client = httpx.AsyncClient()
        tracker = GitLabClient(config.tracker, http_client)
        workspace_mgr = WorkspaceManager(config.workspace, config.hooks)

        orchestrator = Orchestrator(
            config=config,
            tracker=tracker,
            workspace_mgr=workspace_mgr,
            prompt_template=wf.prompt_template,
        )

        asyncio.run(run_all(orchestrator, loader, config, args.port, http_client=http_client))
    except (WorkflowError, ConfigError) as e:
        print(f"Startup error: {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        pass

    sys.exit(0)


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/test_cli.py -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add symphony/cli.py tests/test_cli.py
git commit -m "feat: add CLI entry point with graceful shutdown and signal handling"
```

---

## Chunk 8: Integration Verification

### Task 12: End-to-End Smoke Test

**Files:**
- Create: `tests/test_integration.py`

- [ ] **Step 1: Write integration test**

```python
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
```

- [ ] **Step 2: Run all tests**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/ -v`
Expected: All PASS

- [ ] **Step 3: Commit**

```bash
git add tests/test_integration.py
git commit -m "test: add integration smoke test for orchestrator wiring"
```

### Task 13: Final Verification

- [ ] **Step 1: Run full test suite**

Run: `cd /home/wbsoft/symphony-py && python -m pytest tests/ -v --tb=short`
Expected: All tests PASS

- [ ] **Step 2: Verify package installs cleanly**

Run: `cd /home/wbsoft/symphony-py && pip install -e '.[dev]' && symphony --help`
Expected: Help text displayed

- [ ] **Step 3: Verify imports**

Run: `python -c "from symphony.orchestrator import Orchestrator; from symphony.tracker.gitlab import GitLabClient; from symphony.agent import CodexSession; from symphony.server import create_app; from symphony.cli import main; print('All imports OK')"`
Expected: `All imports OK`
