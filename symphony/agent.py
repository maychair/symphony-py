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
