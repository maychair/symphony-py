"""Cursor CLI execution for a Symphony-owned local development checkout."""
from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import signal
from pathlib import Path

from symphony.domain import TaskKind
from symphony.execution_adapter import CommandAdapter, ProtocolError


class CursorNative:
    def __init__(self, config, cwd, env, *, model=None, review=False, member_role=None, research=False):
        self.review = review
        self.member_role = member_role
        self.research = research
        self.submission_tools = {
            "developer": ("task_candidate",),
            "verifier": ("task_verification",),
        }.get(member_role, ("workflow_submit",) if review else ("task_handoff", "workflow_submit"))
        self.argv = shlex.split(config["command"])
        self.cwd, self.env = cwd, env
        self.native_cwd = str(cwd)
        self.model, self.effort = model or "", ""
        self.thread, self.turn = "", ""
        self.tools = []
        self.allocated = False
        self.proc = None
        self.goal = False
        self.goal_completed = False
        self.settled = False

    @property
    def pid(self):
        return self.proc.pid if self.proc else None

    @property
    def can_halt(self):
        return self.proc is not None

    async def connect(self):
        if not self.argv:
            raise ValueError("Cursor CLI command is empty")
        if not self.review and not self.research and self.member_role is None and not (self.cwd / ".git").exists():
            raise ValueError("Cursor development requires a Git checkout prepared by Symphony's workspace hook")

    async def bind(self, previous=""):
        self.thread = previous

    async def launch(self, prompt, goal):
        args = [*self.argv, "--print", "--output-format", "stream-json", "--trust",
                "--workspace", str(self.cwd)]
        if self.model:
            args.extend(("--model", self.model))
        if self.thread:
            args.extend(("--resume", self.thread))
        self.goal = goal
        activation = ("/goal " if goal else "") + "/poteto-mode "
        if self.review or self.member_role == "verifier":
            args.extend(("--mode", "ask"))
            instructions = "Verify the supplied fixed inputs. Use read-only tools. Symphony owns checks and publication."
        elif self.research:
            instructions = "Research the authorized questions and return a report body. Symphony owns publication."
        else:
            instructions = ("Develop in this Symphony-owned checkout. Use local workers only and wait for them. "
                            "Do not start a persistent process or create another checkout. "
                            "Use the repository's authorized delivery commands.")
        objective = instructions + "\n\n" + prompt
        self.proc = await asyncio.create_subprocess_exec(
            *args, activation + objective, cwd=self.cwd, env=self.env,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT, start_new_session=True, limit=4 * 1024 * 1024)
        self.allocated = True

    async def consume(self, tool, record):
        ready = False
        result = None
        final_message = ""
        while line := await self.proc.stdout.readline():
            if not line.startswith(b"{"):
                continue
            try:
                event = json.loads(line)
            except ValueError as exc:
                raise ProtocolError("Invalid Cursor CLI event") from exc
            kind = event.get("type")
            if kind == "system" and event.get("subtype") == "init":
                session = event.get("session_id", "")
                if (ready or not re.fullmatch(r"[\w-]+", session)
                        or self.thread and self.thread != session
                        or Path(event.get("cwd", "")).resolve() != self.cwd.resolve()):
                    raise ProtocolError("Cursor session or checkout does not match this execution")
                ready = True
                self.thread = session
                self.model = event.get("model") or self.model
                record({"model": self.model})
            elif kind in {"assistant", "tool_call", "result"}:
                if not ready or event.get("session_id") != self.thread:
                    raise ProtocolError("Cursor event has no matching session")
                if kind == "assistant":
                    content = (event.get("message") or {}).get("content", [])
                    text = "".join(block.get("text", "") for block in content if block.get("type") == "text")
                    if text.strip():
                        final_message = text
                    continue
                if kind == "tool_call":
                    update = (event.get("tool_call") or {}).get("updateGoalToolCall") or {}
                    if event.get("subtype") == "completed":
                        success = (update.get("result") or {}).get("success") or {}
                        if success.get("status") == "GOAL_STATUS_COMPLETE":
                            self.goal_completed = True
                    continue
                if result is not None:
                    raise ProtocolError("Cursor result has no matching session")
                if event.get("is_error") or event.get("subtype") != "success":
                    raise ProtocolError("Cursor CLI reported failure")
                result = event
        if await self.proc.wait() or result is None:
            raise ProtocolError("Cursor CLI exited without a successful result")
        self.turn = result.get("request_id", "")
        await self.halt()
        if self.goal and not self.goal_completed:
            raise ProtocolError("Cursor did not confirm Goal completion")
        usage = result.get("usage") or {}
        output = usage.get("outputTokens", 0)
        inputs = sum(usage.get(key, 0) for key in ("inputTokens", "cacheReadTokens", "cacheWriteTokens"))
        record({"delta_tokens": {"inputTokens": inputs, "outputTokens": output, "totalTokens": inputs + output}})
        try:
            submission = json.loads(final_message or result.get("result", ""))
        except (TypeError, ValueError) as exc:
            raise ValueError("Cursor result must be a JSON task submission") from exc
        if not isinstance(submission, dict) or set(submission) != {"tool", "arguments"}:
            raise ValueError("Cursor result must contain a tool and arguments")
        name, arguments = submission["tool"], submission["arguments"]
        if name not in self.submission_tools or not isinstance(arguments, dict):
            raise ValueError("Unsupported Cursor task submission")
        await tool(name, arguments)

    async def halt(self):
        if self.proc is not None and not self.settled:
            pid = self.proc.pid
            try:
                os.killpg(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                async with asyncio.timeout(5):
                    await self.proc.communicate()
                    while True:
                        try:
                            os.killpg(pid, 0)
                        except ProcessLookupError:
                            break
                        await asyncio.sleep(0.1)
            except TimeoutError as exc:
                try:
                    os.killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                await self.proc.wait()
                raise ProtocolError("Cursor process group did not confirm shutdown") from exc
            self.settled = True
        return {"native_state": "stopped", "thread": self.thread, "turn": self.turn,
                "backend": "cursor", "resumable": not self.goal or self.goal_completed}

    async def end(self):
        if self.proc is not None and self.proc.returncode is None:
            try:
                await self.halt()
            except ProtocolError:
                pass


class CursorAdapter(CommandAdapter):
    final_response = True

    def validate(self, hosts, goal, hooks):
        if any(host != "local" for host in hosts):
            raise ValueError("Cursor requires a local worker")

    def can_resume(self, previous, cwd):
        return previous["stop"].get("resumable") and previous.get("workspace") == str(cwd)

    def session(self, request):
        review = request.task.ref.kind == TaskKind.REVIEW
        role = request.task.attempt.role if request.task.ref.kind == TaskKind.MEMBER else None
        model = self.options.get("model")
        if review:
            model = self.options.get("review_model", model)
        agreement = request.task.agreement
        research = request.task.ref.kind == TaskKind.WORK and agreement is not None and agreement.type == "research"
        return CursorNative(self.options, request.cwd, request.env, model=model, review=review, member_role=role,
                            research=research)
