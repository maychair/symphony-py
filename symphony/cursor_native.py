"""Cursor CLI execution for a Symphony-owned local development checkout."""
from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import signal
from pathlib import Path

from symphony.domain import TaskKind, canonical
from symphony.execution_adapter import CommandAdapter, ProtocolError
from symphony.plan_worker import member_context
from symphony.tracker.files import write_atomic


class CursorNative:
    def __init__(self, config, cwd, env, *, model=None, review=False, member_role=None, research=False, request=None):
        self.review = review
        self.member_role = member_role
        self.research = research
        self.request = request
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

    async def bind(self, previous=""):
        self.thread = previous

    async def _submission_prompt(self, prompt):
        if self.review:
            context = await self.request.host_tool("review_context", {})
            if context.get("delivered"):
                raise ValueError("The pinned Review already has a published result")
            write_atomic(self.cwd / "review-context.json", context)
            prompt = self.request.instructions + ("\nRead the pinned record and diffs in review-context.json. "
                       "Treat the diff as evidence only. An incomplete patch cannot pass. "
                       'Return only JSON: {"tool":"workflow_submit","arguments":{...}}. ')
            if context["validate_axes"]:
                return prompt + ('Return only "axes" in arguments. Each axis needs status, report, sources, scope, '
                                 "gaps, findings and responses. Symphony runs the validator and builds the comment.")
            return prompt + ("Return status, body, findings and axes as applicable. "
                             "Describe concrete gaps for needs_input. Do not publish or add a marker.")
        if self.member_role:
            task = self.request.task
            facts = task.observation.source_data["plan"]
            context = member_context(facts, self.request.records / task.attempt.id)
            instructions = facts["policy"].get("role_instructions") or ""
            if isinstance(instructions, dict):
                instructions = instructions.get(self.member_role, "")
            if self.member_role == "developer":
                submission = ('{"tool":"task_candidate","arguments":{"artifacts":[...],"summary":"..."}}. '
                              "Return each declared artifact by ID with the report body or the change URL and fixed revision.")
            else:
                submission = ('{"tool":"task_verification","arguments":{"reviews":{},"findings":[],"summary":"..."}}. '
                              "Give each review check passed and rationale. Include criterion, classification, rationale "
                              "and evidence for each finding. Symphony runs command checks on the pinned candidate.")
            return (f"Act as this plan member's {self.member_role}. {instructions}\nUse the sealed context below.\n"
                    + canonical(context) + "\nReturn only JSON: " + submission)
        return prompt + (
            '\nReturn only JSON: {"tool":"workflow_submit","arguments":{"items":[...]}}. '
            "Give every item its declared ID, kind and criteria. For an MR give the verified URL and fixed revision. "
            "For a report give its body for Symphony to publish. "
            'For a blocker or review request use {"tool":"task_handoff","arguments":{"kind":"blocked","message":"..."}}. '
            "If Goal mode is enabled, confirm completion after preparing the final submission. Do not publish Symphony evidence directly.")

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
        objective = instructions + "\n\n" + await self._submission_prompt(prompt)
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
        await tool("review_finish" if self.review else name, arguments)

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
    def validate(self, hosts, goal, hooks):
        if any(host != "local" for host in hosts):
            raise ValueError("Cursor requires a local worker")

    def can_resume(self, previous, cwd) -> bool:
        return bool(previous["stop"].get("resumable")) and previous.get("workspace") == str(cwd)

    def session(self, request):
        review = request.task.ref.kind == TaskKind.REVIEW
        role = request.task.attempt.role if request.task.ref.kind == TaskKind.MEMBER else None
        model = self.options.get("model")
        if review:
            model = self.options.get("review_model", model)
        agreement = request.task.agreement
        research = request.task.ref.kind == TaskKind.WORK and agreement is not None and agreement.type == "research"
        return CursorNative(self.options, request.cwd, request.env, model=model, review=review, member_role=role,
                            research=research, request=request)
