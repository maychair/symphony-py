"""Platform registration and callback selection; no provider dispatch in the reducer."""
from __future__ import annotations

import time
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass

from symphony.domain import (
    EventKind, Invocation, Observation, Phase, Policy, Readback, Receipt, SourceRef, Task,
    TaskEvent, TaskKind, TaskRef, Transition, digest,
)


EventSink = Callable[[Sequence[TaskEvent], dict | None], Awaitable[None]]


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True)
class StateCallback:
    name: str
    matches: Callable[[Transition], bool]
    run: Callable[[Invocation], Awaitable[Receipt]]
    target: Callable[[Transition], str] = lambda t: t.after.ref.key


def observation_event(ref: TaskRef, obs: Observation, previous: Observation | None, serial: str) -> TaskEvent:
    kind = EventKind.OBSERVED
    if previous:
        if (previous.routed, previous.routing_removal) != (obs.routed, obs.routing_removal):
            kind = EventKind.READINESS_CHANGED
        elif any(d.action == "reply" and d not in previous.decisions for d in obs.decisions):
            kind = EventKind.REPLY_RECORDED
        elif previous.versions != obs.versions:
            kind = EventKind.EVIDENCE_CHANGED
    revision = digest(obs)
    return TaskEvent(task=ref, kind=kind, id=digest([ref.key, serial, revision]), at=now_ms(),
                     source_version=revision, evidence=obs.url, data=obs.model_dump(mode="json"))


class TaskPlatform(ABC):
    def __init__(self, platform_id: str, scope: str, policy: Policy):
        if not platform_id or not scope:
            raise ValueError("platform identity and source scope are required")
        self.platform_id = platform_id
        self.scope = scope
        self.policy = policy

    @property
    @abstractmethod
    def native_scope(self) -> tuple[str, ...]:
        """Physical source identity, independent of its registered alias."""

    def check_scope(self, ref: SourceRef) -> None:
        if ref.platform_id != self.platform_id or ref.scope != self.scope:
            raise ValueError("source outside registered scope")

    @abstractmethod
    async def listen(self, cursor: dict, emit: EventSink) -> None:
        """Observe this source until cancelled. Returned acknowledgments are durable."""

    @abstractmethod
    async def read(self, ref: SourceRef) -> Observation:
        """Read current native evidence for one object."""

    async def read_tasks(self, ref: SourceRef) -> list[tuple[TaskRef, Observation]]:
        obs = await self.read(ref)
        kind = TaskKind.REVIEW if ref.kind in {"mr", "pr"} else TaskKind.WORK
        return [(TaskRef(source=ref, kind=kind), obs)]

    @abstractmethod
    def state_callbacks(self) -> Mapping[Phase, Sequence[StateCallback]]:
        """Provide the actions for each phase supported by this platform."""

    @abstractmethod
    async def readback(self, call: Invocation) -> Readback:
        """Resolve an external effect without issuing a second write."""

    async def close(self) -> None:
        """Release optional network and file resources."""

    def required_callbacks(self) -> set[tuple[Phase, str]]:
        if not self.policy.versioned or not self.policy.issue_enabled:
            return set()
        return {(Phase.WAITING_INPUT, "request_input"), (Phase.FINALIZING, "close"), (Phase.RUNNING, "publish_artifact")}


class Registry:
    def __init__(self):
        self.platforms: dict[str, TaskPlatform] = {}
        self.scopes: dict[tuple[str, ...], str] = {}
        self.callbacks: dict[tuple[str, Phase, str], StateCallback] = {}

    def register_platform(self, platform: TaskPlatform) -> None:
        if platform.platform_id in self.platforms or platform.native_scope in self.scopes:
            raise ValueError(f"duplicate platform registration: {platform.platform_id}")
        bindings = {}
        for phase, callbacks in platform.state_callbacks().items():
            for cb in callbacks:
                key = (platform.platform_id, Phase(phase), cb.name)
                if not cb.name or key in bindings:
                    raise ValueError(f"duplicate or empty callback name for {phase}")
                bindings[key] = cb
        missing = {(p, n) for p, n in platform.required_callbacks() if (platform.platform_id, p, n) not in bindings}
        if missing:
            raise ValueError(f"{platform.platform_id}: missing state callbacks {sorted(missing)}")
        self.platforms[platform.platform_id] = platform
        self.scopes[platform.native_scope] = platform.platform_id
        self.callbacks.update(bindings)

    def for_task(self, ref: TaskRef) -> TaskPlatform:
        platform = self.platforms[ref.source.platform_id]
        platform.check_scope(ref.source)
        return platform

    def actions(self, change: Transition) -> list[Invocation]:
        task = change.after
        platform = self.for_task(task.ref)
        return [
            invocation(change, platform.platform_id, name, cb.target(change))
            for (handler, phase, name), cb in self.callbacks.items()
            if handler == platform.platform_id and phase == task.phase and cb.matches(change)
        ]

    def callback(self, call: Invocation) -> StateCallback:
        task = call.transition.after
        platform = self.for_task(task.ref)
        if call.handler != platform.platform_id:
            raise ValueError("callback owner mismatch")
        return self.callbacks[(platform.platform_id, task.phase, call.name)]


def invocation(change: Transition, handler: str, name: str, target: str) -> Invocation:
    task = change.after
    key = digest([task.ref.key, task.version, handler, name, target])
    return Invocation(id=key, handler=handler, name=name, target=target, transition=change)


def needs_notice(t: Transition) -> bool:
    if not t.after.stopped or not t.after.question or t.after.phase != Phase.WAITING_INPUT:
        return False
    return not t.after.question.get("notice_ref") and (t.before.question != t.after.question or not t.before.stopped)


def allows_close(task: Task) -> bool:
    return bool(task.ref.kind == TaskKind.WORK and task.phase == Phase.FINALIZING and task.stopped
                and task.agreement and task.agreement.close_on_conclusion and task.observation
                and task.observation.native_state != "closed" and (task.cancelled_ref or task.delivery_ready))


def confirm_closure(task: Task, fresh: Observation, policy: Policy) -> None:
    from symphony.lifecycle import advance
    event = observation_event(task.ref, fresh, task.observation, "verify-closure")
    change = advance(task, event, policy)
    current = change.after if change else task
    if (not allows_close(current) or current.agreement != task.agreement or current.manifest_ref != task.manifest_ref
            or current.acceptance_source != task.acceptance_source or current.cancelled_ref != task.cancelled_ref):
        raise ValueError("Native authority or delivery changed before closure")
