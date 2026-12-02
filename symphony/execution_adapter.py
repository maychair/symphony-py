"""Deployment-selected execution adapter and the session contract consumed by workers."""
from __future__ import annotations

import json
import os
import shlex
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Protocol

from symphony.domain import Task, digest


class ProtocolError(RuntimeError):
    pass


class Session(Protocol):
    thread: str
    turn: str
    model: str
    effort: str
    goal: bool
    allocated: bool
    native_cwd: str
    pid: int | None
    can_halt: bool
    tools: list

    async def connect(self): ...
    async def bind(self, previous: str): ...
    async def launch(self, prompt: str, goal: bool): ...
    async def consume(self, submit, record): ...
    async def halt(self) -> dict: ...
    async def end(self): ...


@dataclass
class SessionRequest:
    task: Task
    cwd: Path
    env: dict
    previous: dict
    records: Path
    workspace_root: Path
    worker: dict
    instructions: str = ""
    host_tool: Callable[[str, dict], Awaitable[dict]] | None = None


class ExecutionAdapter(ABC):
    recover_by_thread = False

    def __init__(self, options):
        self.options = options

    def validate(self, hosts, goal, hooks):
        """Reject unsupported deployment settings before accepting tasks."""

    def can_resume(self, previous, cwd):
        return False

    @abstractmethod
    def session(self, request: SessionRequest) -> Session: ...


class CommandAdapter(ExecutionAdapter):
    def __init__(self, options):
        super().__init__(options)
        command = options.get("command")
        if not isinstance(command, str) or not shlex.split(command):
            raise ValueError("Deployment options.command must specify the worker command")


@dataclass
class ExecutionBinding:
    identity: str
    adapter: ExecutionAdapter
    turn_timeout_ms: int
    pass_env: tuple[str, ...]

    @classmethod
    def load(cls, filename):
        if not filename:
            raise ValueError("Set SYMPHONY_EXECUTION_CONFIG to the deployment execution JSON file")
        config = json.loads(Path(filename).read_text())
        if not isinstance(config, dict) or set(config) - {"adapter", "options", "turn_timeout_ms", "pass_env"}:
            raise ValueError("Invalid execution configuration fields")
        target = config.get("adapter")
        if not isinstance(target, str) or target.count(":") != 1:
            raise ValueError("Execution adapter must be an installed module:Class")
        module, name = target.split(":")
        try:
            factory = getattr(import_module(module), name)
        except (ImportError, AttributeError, ValueError) as exc:
            raise ValueError(f"Cannot load execution adapter {target}") from exc
        if not isinstance(factory, type) or not issubclass(factory, ExecutionAdapter):
            raise ValueError(f"{target} must implement ExecutionAdapter")
        options = config.get("options", {})
        timeout = config.get("turn_timeout_ms", 3600000)
        keys = config.get("pass_env", [])
        if (not isinstance(options, dict) or type(timeout) is not int or timeout <= 0
                or not isinstance(keys, list) or not all(isinstance(k, str) and k.isidentifier() for k in keys)):
            raise ValueError("Invalid execution options, timeout or environment list")
        return cls(digest([target, options, keys]), factory(options), timeout, tuple(keys))

    def session(self, request):
        request.env.update({k: os.environ[k] for k in self.pass_env if k in os.environ})
        return self.adapter.session(request)
