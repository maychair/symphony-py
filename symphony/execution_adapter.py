"""Deployment-selected execution adapter and the session contract consumed by workers."""
from __future__ import annotations

import asyncio
import importlib
import json
import os
import shlex
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from pydantic import JsonValue

from symphony.domain import Task, TaskKind, digest


class ProtocolError(RuntimeError):
    pass


HostTool = Callable[[str, dict], Awaitable[JsonValue]]

MODEL_LABEL = "symphony:model:"


def validate_model_options(options):
    models = options.get("models", {})
    if not isinstance(models, dict):
        raise ValueError("Deployment options.models must map label names to model settings")
    for name, setting in models.items():
        if (not isinstance(name, str) or not name or not isinstance(setting, dict)
                or not isinstance(setting.get("model"), str) or not setting["model"]
                or not (setting.get("effort") is None or isinstance(setting["effort"], str))):
            raise ValueError(f"Invalid model settings for symphony:model:{name}")


def task_model_options(options, task):
    """Return the model and effort selected by a task's symphony:model label."""
    if task.ref.kind == TaskKind.REVIEW:
        return {}
    observation = task.observation
    source_data = observation.source_data if observation is not None else {}
    labels = source_data.get("labels", []) if isinstance(source_data, dict) else []
    names = sorted({
        label[len(MODEL_LABEL):]
        for label in labels
        if isinstance(label, str) and label.startswith(MODEL_LABEL)
    })
    if len(names) > 1:
        raise ValueError("Only one symphony:model label may be set: " + ", ".join(names))
    if not names:
        return {}
    key = names[0]
    if not key:
        raise ValueError("symphony:model label requires a name")
    choices = options.get("models")
    choice = choices.get(key) if isinstance(choices, dict) else None
    if not isinstance(choice, dict):
        raise ValueError(f"Unknown symphony:model label: {key}")
    model = choice.get("model")
    effort = choice.get("effort")
    if not isinstance(model, str) or not model or not (effort is None or isinstance(effort, str)):
        raise ValueError(f"Invalid model settings for symphony:model:{key}")
    override = {"model": model}
    if effort is not None:
        override["effort"] = effort
    return override


class _SessionLifecycle(Protocol):
    thread: str
    turn: str
    goal: bool
    allocated: bool
    native_cwd: str
    tools: list

    async def connect(self) -> None: ...
    async def bind(self, previous: str) -> None: ...
    async def launch(self, prompt: str, goal: bool) -> None: ...
    async def consume(self, submit: HostTool, record: Callable[[dict], None], /) -> None: ...
    async def halt(self) -> dict: ...
    async def end(self) -> None: ...


class Session(_SessionLifecycle, Protocol):
    """Writable metadata for adapters that explicitly inherit the session protocol."""

    model: str | None
    effort: str | None
    pid: int | None
    can_halt: bool


class SessionView(_SessionLifecycle, Protocol):
    """The worker also accepts sessions that compute these fields on access."""

    @property
    def model(self) -> str | None: ...

    @property
    def effort(self) -> str | None: ...

    @property
    def pid(self) -> int | None: ...

    @property
    def can_halt(self) -> bool: ...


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
    host_tool: HostTool | None = None


class ExecutionAdapter(ABC):
    recover_by_thread = False

    def __init__(self, options):
        self.options = options

    def validate(self, hosts, goal, hooks):
        """Reject unsupported deployment settings before accepting tasks."""

    async def ready_conditions(self, tasks: list[Task]) -> dict[str, str]:
        """Map resolved wait IDs to an empty string, or a blocking error. Never start a worker."""
        return {task.intermediate["id"]: "The active adapter cannot resolve this wait."
                for task in tasks if task.intermediate}

    def can_resume(self, previous, cwd) -> bool:
        return False

    @abstractmethod
    def session(self, request: SessionRequest) -> SessionView: ...


class CommandSession:
    def __init__(self, command, cwd, env, *, model, effort):
        self.argv = shlex.split(command)
        self.cwd, self.env = cwd, env
        self.native_cwd = str(cwd)
        self.model, self.effort = model, effort
        self.thread = self.turn = ""
        self.proc: asyncio.subprocess.Process | None = None
        self.allocated = self.goal = False

    @property
    def pid(self):
        return self.proc.pid if self.proc else None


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
            factory = getattr(importlib.import_module(module), name)  # noqa: TID251 -- ADR-006 deployment adapter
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
        validate_model_options(options)
        return cls(digest([target, options, keys]), factory(options), timeout, tuple(keys))

    def session(self, request: SessionRequest) -> SessionView:
        request.env.update({k: os.environ[k] for k in self.pass_env if k in os.environ})
        override = task_model_options(self.adapter.options, request.task)
        if override:
            # Give this session a merged view of the options without mutating the
            # deployment adapter shared by other tasks.
            adapter = type(self.adapter)({**self.adapter.options, **override})
            return adapter.session(request)
        return self.adapter.session(request)
