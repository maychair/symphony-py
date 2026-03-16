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
