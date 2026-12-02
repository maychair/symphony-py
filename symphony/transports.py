"""Native execution transports. Stop receipts come from a bound thread or settled OMP session."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shlex
from pathlib import Path
from uuid import uuid4

from symphony.domain import TaskKind, canonical
from symphony.execution_adapter import CommandAdapter, ProtocolError

SPECS = [
    {"name": "task_handoff", "description": "Record a concrete question for the task owner or hand off an intermediate MR.",
     "inputSchema": {"type": "object", "required": ["kind"], "properties": {
         "kind": {"enum": ["decision", "review", "blocked"]}, "message": {"type": "string"}, "reason": {"type": "string"},
         "continue_after": {"enum": ["merged"]}, "url": {"type": "string"}, "version": {"type": "string"}}}},
    {"name": "workflow_submit", "description": "Submit the task's fixed delivery or Review result and evidence.",
     "inputSchema": {"type": "object", "properties": {
         "result": {"type": "object", "description": "The complete workflow result, including status and evidence."},
         "status": {"enum": ["completed", "failed", "needs_input"]}, "body": {"type": "string"},
         "url": {"type": "string"}, "artifacts": {"type": "array", "items": {"type": "object"}},
         "items": {"type": "array", "items": {"type": "object"}}, "axes": {"type": "object"},
         "findings": {"type": "array"}, "reason": {"type": "string"}, "failure_kind": {"type": "string"}}}},
    {"name": "publish_evidence", "description": "Publish an Issue report or the final marked Review comment on this task only.",
     "inputSchema": {"type": "object", "required": ["body"], "properties": {"body": {"type": "string"}}}},
]


class JsonProcess:
    def __init__(self, argv, cwd, env, timeout=30):
        self.argv, self.cwd, self.env, self.timeout = argv, cwd, env, timeout
        self.native_cwd = str(cwd)
        self.goal = False
        self.proc = None
        self.reader = None
        self.pending = {}
        self.notifications = asyncio.Queue()
        self.stderr = bytearray()
        self.counter = 0
        self.tools = list(SPECS)

    @property
    def pid(self):
        return self.proc.pid if self.proc else None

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
                    "result" in frame or "error" in frame or frame.get("type") == "response"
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

    async def exchange(self, frame):
        self.counter += 1
        ident = "symphony-" + str(self.counter)
        self.pending[ident] = asyncio.get_running_loop().create_future()
        try:
            await self.send({**frame, "id": ident})
            return await asyncio.wait_for(self.pending[ident], self.timeout)
        finally:
            self.pending.pop(ident, None)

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


class CodexNative(JsonProcess):
    def __init__(self, config, cwd, env, *, model, effort, host="local", remote_cwd=None, ssh_config=None):
        args = shlex.split(config["command"])
        if host != "local":
            remote_cwd = remote_cwd or str(cwd)
            command = "cd -- " + shlex.quote(remote_cwd) + " && exec " + shlex.join(args)
            args = ["ssh", "-o", "BatchMode=yes", *(["-F", str(ssh_config)] if ssh_config else []), "--", host, command]
        super().__init__(args, cwd, env, config.get("read_timeout_ms", 30000) / 1000)
        self.native_cwd = remote_cwd or str(cwd)
        self.config, self.model, self.effort = config, model, effort
        self.thread = self.turn = ""
        self.allocated = False

    async def rpc(self, method, params):
        frame = await self.exchange({"method": method, "params": params})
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
        common = {"cwd": self.native_cwd, "model": self.model, "config": {"model_reasoning_effort": self.effort},
                  "approvalPolicy": self.config.get("approval_policy", "never"),
                  "sandbox": self.config.get("thread_sandbox", "workspace-write")}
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
        async with asyncio.timeout(20):
            while True:
                thread = await self.inspect()
                active = [t for t in thread.get("turns", []) if t["status"] == "inProgress"]
                if not active and await self.idle():
                    break
                for turn in active:
                    await self.rpc("turn/interrupt", {"threadId": self.thread, "turnId": turn["id"]})
                await asyncio.sleep(0.15)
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


class OmpNative(JsonProcess):
    def __init__(self, config, cwd, env, *, model, effort, sessions, previous=None):
        args = shlex.split(config["command"])
        sessions.mkdir(parents=True, exist_ok=True)
        args += ["--session-dir", str(sessions), "--model", model, "--thinking", effort]
        if previous:
            path = Path(previous["file"])
            if hashlib.sha256(path.read_bytes()).hexdigest() != previous["sha256"]:
                raise ProtocolError("OMP transcript boundary changed")
            args.extend(("--resume", str(path)))
        super().__init__(args, cwd, env)
        self.model, self.effort, self.thread, self.turn = model, effort, "", ""
        self.allocated, self.previous = False, previous
        self.transcript = None

    async def rpc(self, action, **params):
        reply = await self.exchange({"type": action, **params})
        if not reply.get("success"):
            raise ProtocolError(f"OMP {action} failed: {reply.get('error', '')}")
        return reply.get("data") or {}

    async def connect(self):
        await self.open()
        if (await asyncio.wait_for(self.notifications.get(), self.timeout)).get("type") != "ready":
            raise ProtocolError("OMP readiness missing")
        await self.rpc("negotiate_protocol", protocolVersion=2)

    async def bind(self, previous=""):
        if not previous:
            self.allocated = True
            await self.rpc("new_session")
        await self.rpc("set_auto_retry", enabled=False)
        await self.rpc("set_host_tools", tools=[{"name": s["name"], "description": s["description"],
                                                 "parameters": s["inputSchema"]} for s in self.tools])
        state = await self.rpc("get_state")
        if state.get("isSettled") is not True or not state.get("sessionId") or previous and previous != state["sessionId"]:
            raise ProtocolError("OMP session does not match a settled owner")
        self.thread, self.transcript = state["sessionId"], state["sessionFile"]
        model = state.get("model") or {}
        if self.model not in {model.get("id"), f"{model.get('provider')}/{model.get('id')}"}:
            catalog = (await self.rpc("get_available_models")).get("models", [])
            matches = [m for m in catalog if self.model in {m["id"], f"{m['provider']}/{m['id']}"}]
            preferred = [m for m in matches if m["provider"] == model.get("provider")]
            matches = preferred or matches
            if len(matches) != 1:
                raise ProtocolError(f"OMP cannot uniquely resolve configured model {self.model}")
            await self.rpc("set_model", provider=matches[0]["provider"], modelId=matches[0]["id"])
        await self.rpc("set_thinking_level", level=self.effort)
        state = await self.rpc("get_state")
        model = state.get("model") or {}
        if (state.get("sessionId") != self.thread or self.model not in {
                model.get("id"), f"{model.get('provider')}/{model.get('id')}"}
                or state.get("thinkingLevel") != self.effort):
            raise ProtocolError("OMP did not apply the configured model and reasoning effort to this session")

    async def launch(self, prompt, goal):
        if goal:
            raise ProtocolError("Native goal requires Codex")
        self.turn = uuid4().hex
        await self.send({"id": self.turn, "type": "prompt", "message": prompt})

    async def consume(self, tool, record):
        while True:
            msg = await self.notifications.get()
            if msg.get("_closed"):
                raise ProtocolError("OMP transport exited")
            kind = msg.get("type")
            if kind == "host_tool_call":
                try:
                    result = canonical(await tool(msg["toolName"], msg.get("arguments", {})))
                    failed = False
                except (ValueError, RuntimeError) as exc:
                    result, failed = str(exc), True
                await self.send({"type": "host_tool_result", "id": msg["id"], "isError": failed,
                                 "result": {"content": [{"type": "text", "text": result}]}})
            elif kind == "prompt_result" and msg.get("id") == self.turn:
                if msg.get("status") not in {"completed", "aborted"}:
                    raise ProtocolError("OMP prompt failed")
                return
            elif kind == "response" and msg.get("id") == self.turn and not msg.get("success", False):
                raise ProtocolError("OMP rejected prompt")
            elif kind == "message_end":
                usage = (msg.get("message") or {}).get("usage") or {}
                input_tokens = sum(usage.get(k, 0) for k in ("input", "cacheRead", "cacheWrite"))
                output_tokens = usage.get("output", 0)
                record({"delta_tokens": {"inputTokens": input_tokens, "outputTokens": output_tokens,
                                         "totalTokens": input_tokens + output_tokens}})

    async def halt(self):
        await self.rpc("abort_and_restore_queue")
        async with asyncio.timeout(20):
            while True:
                state = await self.rpc("get_state")
                if state.get("sessionId") != self.thread or state.get("sessionFile") != self.transcript:
                    raise ProtocolError("OMP stop no longer identifies the same native session")
                if state.get("isSettled") is True:
                    break
                await asyncio.sleep(0.15)
        await self.end()
        path = Path(state["sessionFile"])
        return {"native_state": "settled", "thread": self.thread, "turn": self.turn, "backend": "omp",
                "file": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "model": self.model}


class CodexAdapter(CommandAdapter):
    recover_by_thread = True

    def can_resume(self, previous, cwd):
        return True  # bind confirms the native thread is idle and owns this workspace.

    def session(self, request):
        remote = request.worker
        host = request.task.attempt.host
        remote_cwd = str(Path(remote.get("workspace_root", request.workspace_root)) / request.cwd.name)
        model, effort = _model_options(self.options, request.task)
        return CodexNative(self.options, request.cwd, request.env, model=model, effort=effort, host=host,
                           remote_cwd=remote_cwd if host != "local" else None, ssh_config=remote.get("ssh_config"))


class OmpAdapter(CommandAdapter):
    def validate(self, hosts, goal, hooks):
        if goal or any(host != "local" for host in hosts):
            raise ValueError("OMP supports local ordinary turns")
        if not self.options.get("model") or not self.options.get("effort"):
            raise ValueError("OMP requires model and effort options")

    def can_resume(self, previous, cwd):
        return bool(previous["stop"].get("file") and previous["stop"].get("sha256"))

    def session(self, request):
        model, effort = _model_options(self.options, request.task)
        return OmpNative(self.options, request.cwd, request.env, model=model, effort=effort,
                         sessions=request.records / "omp-sessions", previous=request.previous.get("stop"))


def _model_options(options, task):
    settings = {**options, **(options.get("review", {}) if task.ref.kind == TaskKind.REVIEW else {})}
    return settings.get("model"), settings.get("effort")
