"""Codex App Server transport and thread stop receipts."""
from __future__ import annotations

import asyncio
import json
import os

from symphony.domain import TaskKind, canonical
from symphony.execution_adapter import CommandAdapter, CommandSession, ProtocolError

SPECS = [
    {"name": "task_handoff", "description": "Publish progress without stopping, or hand off a blocking decision, external dependency or intermediate PR/MR.",
     "inputSchema": {"type": "object", "required": ["kind"], "properties": {
         "kind": {"enum": ["progress", "decision", "review", "blocked"]}, "message": {"type": "string"}, "reason": {"type": "string"},
         "continue_after": {"enum": ["merged"]}, "url": {"type": "string"}, "version": {"type": "string"}}}},
    {"name": "workflow_submit", "description": "Submit the task's fixed delivery and evidence.",
     "inputSchema": {"type": "object", "properties": {
         "result": {"type": "object", "description": "The complete workflow result, including status and evidence."},
         "status": {"enum": ["completed", "failed", "needs_input"]}, "body": {"type": "string"},
         "url": {"type": "string"}, "artifacts": {"type": "array", "items": {"type": "object"}},
         "items": {"type": "array", "items": {"type": "object"}}, "summary": {"type": "string"}, "axes": {"type": "object"},
         "findings": {"type": "array"}, "reason": {"type": "string"}, "failure_kind": {"type": "string"}}}},
    {"name": "publish_evidence", "description": "Publish a report on this Issue.",
     "inputSchema": {"type": "object", "required": ["body"], "properties": {"body": {"type": "string"}}}},
]


class CodexNative(CommandSession):
    def __init__(self, config, cwd, env, *, model, effort):
        super().__init__(config["command"], cwd, env, model=model, effort=effort)
        self.timeout = config.get("read_timeout_ms", 30000) / 1000
        self.interrupt_retries = config.get("interrupt_retries", 2)
        if type(self.interrupt_retries) is not int or self.interrupt_retries < 0:
            raise ValueError("interrupt_retries must be a nonnegative integer")
        self.config = config
        self.reader = None
        self.pending = {}
        self.notifications = asyncio.Queue()
        self.stderr = bytearray()
        self.counter = 0
        self.tools = list(SPECS)

    @property
    def can_halt(self):
        return bool(self.thread)

    async def open(self):
        self.proc = await asyncio.create_subprocess_exec(
            *self.argv, cwd=self.cwd, env=self.env, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, limit=32 * 1024 * 1024)
        self.reader = asyncio.create_task(self._read())
        self.stderr_reader = asyncio.create_task(self._drain_stderr())

    async def _drain_stderr(self):
        while chunk := await self.proc.stderr.read(8192):
            self.stderr.extend(chunk)
            del self.stderr[:-8192]

    async def _read(self):
        try:
            while raw := await self.proc.stdout.readline():
                try:
                    frame = json.loads(raw)
                except (ValueError, RecursionError):
                    continue
                if not isinstance(frame, dict):
                    continue
                ident = frame.get("id")
                if ident in self.pending and not frame.get("method") and (
                    "result" in frame or "error" in frame
                ):
                    future = self.pending[ident]
                    if not future.done():
                        future.set_result(frame)
                else:
                    await self.notifications.put(frame)
        finally:
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(ProtocolError("Native transport closed before acknowledgment"))
            await self.notifications.put({"_closed": True})

    async def send(self, frame):
        self.proc.stdin.write((canonical(frame) + "\n").encode())
        await self.proc.stdin.drain()

    async def end(self):
        if self.proc and self.proc.returncode is None:
            self.proc.stdin.close()
            try:
                await asyncio.wait_for(self.proc.wait(), 2)
            except TimeoutError:
                self.proc.terminate()
                try:
                    await asyncio.wait_for(self.proc.wait(), 2)
                except TimeoutError:
                    self.proc.kill()
                    await self.proc.wait()
        if self.reader:
            await asyncio.gather(self.reader, self.stderr_reader, return_exceptions=True)

    async def rpc(self, method, params):
        self.counter += 1
        ident = "symphony-" + str(self.counter)
        pending = self.pending[ident] = asyncio.get_running_loop().create_future()
        try:
            await self.send({"method": method, "params": params, "id": ident})
            frame = await asyncio.wait_for(pending, self.timeout)
        finally:
            self.pending.pop(ident, None)
        if "error" in frame:
            err = frame["error"]
            raise ProtocolError(f"{method}: {err.get('message', err.get('code', 'failed'))}")
        return frame["result"]

    async def connect(self):
        await self.open()
        await self.rpc("initialize", {"clientInfo": {"name": "symphony", "version": "0.2.0"},
                                      "capabilities": {"experimentalApi": True}})
        await self.send({"method": "initialized", "params": {}})

    async def bind(self, previous=""):
        common = {"cwd": self.native_cwd, "model": self.model,
                  "config": {"model_reasoning_effort": self.effort} if self.effort else {},
                  "approvalPolicy": self.config.get("approval_policy", "never"),
                  "sandbox": self.config.get("thread_sandbox", "danger-full-access")}
        if previous:
            self.thread = previous
            if not await self.idle():
                raise ProtocolError("Cannot resume without native idle evidence")
            result = await self.rpc("thread/resume", {**common, "threadId": previous})
        else:
            self.allocated = True
            result = await self.rpc("thread/start", {**common, "dynamicTools": [dict(s, type="function") for s in self.tools]})
        thread = result["thread"]
        if thread.get("cwd") != self.native_cwd or not thread.get("id") or (previous and thread["id"] != previous):
            raise ProtocolError("Native thread identity or workspace mismatch")
        self.thread = thread["id"]
        self.model = result.get("model") or self.model
        self.effort = result.get("reasoningEffort") or self.effort

    async def launch(self, prompt, goal):
        self.goal = goal
        if goal:
            current = (await self.rpc("thread/goal/get", {"threadId": self.thread})).get("goal")
            if current and current.get("status") == "active":
                raise ProtocolError("Native goal is already active")
            result = await self.rpc("thread/goal/set", {"threadId": self.thread, "objective": prompt,
                                    "status": "active", "origin": "user"})
            if result["goal"]["status"] != "active" or result["goal"]["threadId"] != self.thread:
                raise ProtocolError("Goal activation not confirmed")
        else:
            params = {"threadId": self.thread, "input": [{"type": "text", "text": prompt, "text_elements": []}],
                      "cwd": self.native_cwd, "model": self.model, "effort": self.effort}
            sandbox = self.config.get("turn_sandbox_policy")
            if isinstance(sandbox, dict):
                params["sandboxPolicy"] = sandbox
            self.turn = (await self.rpc("turn/start", params))["turn"]["id"]

    async def inspect(self):
        result = await self.rpc("thread/read", {"threadId": self.thread, "includeTurns": True})
        thread = result["thread"]
        if thread.get("id") != self.thread or thread.get("cwd") != self.native_cwd:
            raise ProtocolError("Native readback does not match recorded owner")
        return thread

    async def idle(self):
        thread = await self.inspect()
        status = (thread.get("status") or {}).get("type")
        return status in {"idle", "notLoaded"} and all(t.get("status") in {"completed", "interrupted", "failed"}
                                                       for t in thread.get("turns", []))

    async def halt(self):
        if self.goal:
            goal = (await self.rpc("thread/goal/get", {"threadId": self.thread})).get("goal")
            if goal and goal["status"] == "active":
                await self.rpc("thread/goal/set", {"threadId": self.thread, "status": "paused", "origin": "automatic"})
        retries = self.interrupt_retries
        interrupted = None
        async with asyncio.timeout(20):
            while True:
                thread = await self.inspect()
                # Earlier turns can still look in progress after a goal starts another turn.
                turns = thread.get("turns", [])
                turn = turns[-1]["id"] if turns and turns[-1]["status"] == "inProgress" else None
                if not turn and await self.idle():
                    break
                if turn and turn != interrupted and (thread.get("status") or {}).get("type") == "active":
                    try:
                        await self.rpc("turn/interrupt", {"threadId": self.thread, "turnId": turn})
                    except ProtocolError as exc:
                        message = str(exc)
                        if not (retries and message.startswith("turn/interrupt: expected active turn id ")
                                and "but found" in message):
                            raise
                        retries -= 1
                    else:
                        interrupted = turn
                await asyncio.sleep(0.15)
        # Until the App Server exits, it can still hold the session's writer even
        # when thread/read reports idle.
        await self.end()
        return {"thread": self.thread, "turn": self.turn, "native_state": "idle", "backend": "codex"}

    async def consume(self, tool, record):
        while True:
            msg = await self.notifications.get()
            if msg.get("_closed"):
                raise ProtocolError("Native execution channel exited")
            method, params = msg.get("method"), msg.get("params") or {}
            if params.get("threadId", self.thread) != self.thread:
                continue
            if method == "item/tool/call" and "id" in msg:
                try:
                    result = await tool(params.get("tool"), params.get("arguments") or {})
                    success, text = True, canonical(result)
                except (ValueError, RuntimeError) as error:
                    success, text = False, str(error)
                await self.send({"id": msg["id"], "result": {"success": success,
                                 "contentItems": [{"type": "inputText", "text": text}]}})
            elif "id" in msg and method:
                await self.send({"id": msg["id"], "error": {"code": -32601, "message": "No interactive approval is configured"}})
            elif method == "turn/started":
                if not self.goal and params["turn"]["id"] != self.turn:
                    continue
                self.turn = params["turn"]["id"]
                record({"turn": self.turn})
            elif method == "thread/tokenUsage/updated":
                usage = (params.get("tokenUsage") or {}).get("total") or {}
                record({"tokens": {k: usage[k] for k in ("inputTokens", "outputTokens", "totalTokens") if k in usage}})
            elif method == "account/rateLimits/updated" and isinstance(params.get("rateLimits"), dict):
                record({"rate_limits": params["rateLimits"]})
            elif method == "item/completed":
                item = params.get("item") or {}
                if item.get("type") == "commandExecution":
                    record({"command": item.get("command"), "exit_code": item.get("exitCode"), "status": item.get("status")})
            elif method == "turn/completed":
                if params["turn"]["id"] != self.turn:
                    continue
                status = params["turn"].get("status")
                if status == "failed":
                    raise ProtocolError("Native turn failed: " + str((params["turn"].get("error") or {}).get("message", "")))
                if not self.goal:
                    return
            elif self.goal and method == "thread/goal/updated" and (params.get("goal") or {}).get("status") != "active":
                # Resuming a thread replays its previous paused goal before the new activation.
                current = (await self.rpc("thread/goal/get", {"threadId": self.thread})).get("goal")
                if current and current.get("threadId") != self.thread:
                    raise ProtocolError("Goal update is outside the owned thread")
                if not current or current.get("status") != "active":
                    return


class CodexAdapter(CommandAdapter):
    recover_by_thread = True

    def can_resume(self, previous, cwd):
        return True  # bind confirms the native thread is idle and owns this workspace.

    def session(self, request):
        model, effort = _model_options(self.options, request.task)
        session = CodexNative(self.options, request.cwd, request.env, model=model, effort=effort)
        if request.task.ref.kind == TaskKind.REVIEW:
            session.tools = [{"name": "review_finish", "description": "Submit the assessment for the pinned review.",
                              "inputSchema": {"type": "object", "properties": {
                                  "axes": {"type": "object"}, "body": {"type": "string"},
                                  "status": {"enum": ["passed", "changes_requested", "needs_input", "failed"]},
                                  "findings": {"type": "array", "items": {"type": "object"}},
                                  "reason": {"type": "string"}, "failure_kind": {"type": "string"}}}}]
        return session


def _model_options(options, task):
    settings = {**options, **(options.get("review", {}) if task.ref.kind == TaskKind.REVIEW else {})}
    return settings.get("model"), settings.get("effort")
