"""Platform registration and callback selection; no provider dispatch in the reducer."""
from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass

from symphony.domain import (
    EventKind, Invocation, NATIVE_EVENTS, Observation, Phase, Policy, Readback, Receipt, SourceRef, Task,
    TaskEvent, TaskKind, TaskRef, Transition, digest,
)


from symphony.logging_ import get_logger

log = get_logger(__name__)


EventSink = Callable[[Sequence[TaskEvent], dict | None], Awaitable[None]]


class ObsoleteReviewNotice(ValueError):
    pass


class ReviewNoticeReadError(RuntimeError):
    """A source check failed before the first possible write."""

    def __init__(self, error: Exception):
        super().__init__(str(error))
        self.retry_at = getattr(error, "retry_at", 0)


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True)
class StateCallback:
    name: str
    matches: Callable[[Transition], bool]
    run: Callable[[Invocation], Awaitable[Receipt]]
    target: Callable[[Transition], str] = lambda t: t.after.ref.key


def observation_event(ref: TaskRef, obs: Observation, previous: Observation | None, serial: str,
                      *, revision: str = "") -> TaskEvent:
    kind, actor, evidence = EventKind.OBSERVED, "", obs.url
    facts = obs.model_dump(mode="json")
    changes = {}
    if previous:
        changed = {key: value for key, value in facts.items() if getattr(obs, key) != getattr(previous, key)}
        readiness = ("routed", "routing_removal", "assigned_review", "assignees")
        fields = ("versions", "artifact_kinds", "change_evidence", "delivered", "dependencies_met",
                  "review_revision", "review_inputs", "prior_review", "marked_comments")
        replies = [d for d in obs.decisions if d.action == "reply" and d not in previous.decisions]
        for group, keys in (("readiness", readiness), ("replies", ("decisions",) if replies else ()),
                            ("evidence", fields)):
            if values := {key: changed.pop(key) for key in keys if key in changed}:
                changes[group] = values
        if changed:
            changes["attributes"] = changed
        if replies:
            kind, actor, evidence = EventKind.REPLY_RECORDED, replies[-1].actor, replies[-1].ref
        elif "readiness" in changes:
            kind = EventKind.READINESS_CHANGED
        elif "evidence" in changes:
            kind = EventKind.EVIDENCE_CHANGED
    revision = revision or digest(obs)
    return TaskEvent(task=ref, kind=kind, id=digest([ref.key, serial, revision]), at=now_ms(),
                     source_version=revision, actor=actor, evidence=evidence, changes=changes, data=facts)


class ObservationCursor:
    def __init__(self, cursor: dict, previous: Callable[[TaskRef], Task | None], *, prefix: str = ""):
        self.data = {**cursor, "versions": dict(cursor.get("versions", {})),
                     "sequence": int(cursor.get("sequence", 0))}
        self.previous = previous
        self.prefix = prefix

    def event(self, key: str, ref: TaskRef, obs: Observation,
              previous: Observation | None = None) -> TaskEvent | None:
        revision = digest(obs)
        if self.data["versions"].get(key) == revision:
            return None
        self.data["versions"][key] = revision
        self.data["sequence"] += 1
        serial = self.prefix + str(self.data["sequence"])
        if previous is None and (task := self.previous(ref)):
            previous = task.observation
        return observation_event(ref, obs, previous, serial, revision=revision)


class TaskPlatform(ABC):
    def __init__(self, platform_id: str, scope: str, policy: Policy):
        if not platform_id or not scope:
            raise ValueError("platform identity and source scope are required")
        self.platform_id = platform_id
        self.scope = scope
        self.policy = policy
        self.previous: Callable[[TaskRef], Task | None] = lambda ref: None
        self.tracked_sources: Callable[[], Sequence[SourceRef]] = lambda: ()
        self.review_requested: Callable[[SourceRef, str], bool] = lambda ref, head: False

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

    async def read_events(self, ref: SourceRef, serial: str) -> list[TaskEvent]:
        events = []
        for task_ref, obs in await self.read_tasks(ref):
            self.check_scope(task_ref.source)
            if obs.source != task_ref.source:
                raise ValueError("Targeted read returned a different source")
            previous = self.previous(task_ref)
            events.append(observation_event(task_ref, obs, previous.observation if previous else None, serial))
        return events

    async def listen_hints(self, queue, health: dict, stop: asyncio.Event, wake: asyncio.Event) -> None:
        owner = self.platform_id
        while not stop.is_set():
            for row in queue.pending_hints(owner, now_ms()):
                ref = SourceRef.model_validate_json(row["ref"])
                try:
                    events = await self.read_events(ref, f"hint:{row['generation']}")
                    queue.consume_hint(row["key"], row["generation"], events)
                    log.info("source.targeted_read", repository=owner, kind=ref.kind, key=ref.key,
                             generation=row["generation"], count=len(events))
                    wake.set()
                except Exception as error:
                    retry_at = getattr(error, "retry_at", 0)
                    due = max(retry_at, now_ms() + 1000 * 2 ** row["tries"])
                    queue.fail_hint(row["key"], row["generation"], str(error), due, count_attempt=not retry_at)
                    if getattr(error, "identity_failure", False):
                        health["identity"] = "binding failed; restart after correcting the binding"
                        return
                    log.warning("source.read_failed", repository=owner, key=ref.key,
                                attempt=row["tries"] + 1, error=str(error))
            await asyncio.sleep(0.25)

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

    def actions(self, change: Transition, *, only: str | None = None) -> list[Invocation]:
        task = change.after
        platform = self.for_task(task.ref)
        return [
            invocation(change, platform.platform_id, name, cb.target(change))
            for (handler, phase, name), cb in self.callbacks.items()
            if handler == platform.platform_id and phase == task.phase
            and (only is None or name == only) and cb.matches(change)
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
    question = t.after.question
    if t.after.ref.kind == TaskKind.WORK and t.after.observation and t.after.observation.native_state == "closed":
        return False
    if t.after.ref.kind == TaskKind.WORK and question.get("kind") != "decision":
        return False
    return (not question.get("notice_ref")
            and (t.event.kind in NATIVE_EVENTS or t.before.question != question or not t.before.stopped
                 or t.before.phase != Phase.WAITING_INPUT))


def allows_close(task: Task) -> bool:
    return bool(task.ref.kind == TaskKind.WORK and task.phase == Phase.FINALIZING and task.stopped
                and task.agreement and task.agreement.close_on_conclusion and task.observation
                and task.observation.native_state != "closed" and (task.cancelled_ref or task.delivery_ready))


def owns_review(fresh: Observation, revision: str) -> bool:
    return fresh.assigned_review and fresh.review_revision == revision


def confirm_issue_publication(task: Task, fresh: Observation, policy: Policy) -> None:
    if not policy.versioned or task.ref.kind != TaskKind.WORK:
        return
    if (fresh.closed_at or fresh.native_state == "closed" or not fresh.agreement
            or not task.attempt or not task.attempt.owns_agreement(task.agreement, fresh.agreement)):
        raise ValueError("Issue publication lost its authorized agreement")


def confirm_closure(task: Task, fresh: Observation, policy: Policy) -> None:
    from symphony.lifecycle import advance
    event = observation_event(task.ref, fresh, task.observation, "verify-closure")
    change = advance(task, event, policy)
    current = change.after if change else task
    if (not allows_close(current) or current.agreement != task.agreement or current.manifest_ref != task.manifest_ref
            or current.acceptance_source != task.acceptance_source or current.cancelled_ref != task.cancelled_ref):
        raise ValueError("Native authority or delivery changed before closure")
