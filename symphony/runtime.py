"""Own registered platforms, apply input to the journal and dispatch committed operations."""
from __future__ import annotations

import asyncio
import fcntl
import os
import uuid
from collections.abc import Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import gettempdir
from typing import Protocol

from symphony.domain import (
    EventKind, Invocation, NATIVE_EVENTS, Observation, Phase, Readback, Receipt,
    SourceRef, Task, TaskEvent, TaskKind, Transition, digest,
)
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.logging_ import get_logger
from symphony.platform import Registry, TaskPlatform, invocation, now_ms, observation_event

log = get_logger(__name__)


class Execution(Protocol):
    def actions(self, change: Transition) -> list[Invocation]: ...
    async def run(self, call: Invocation) -> Receipt: ...
    async def readback(self, call: Invocation) -> Readback: ...
    async def recover(self, task: Task) -> None: ...
    async def shutdown(self) -> None: ...


@contextmanager
def own_journal(path: Path):
    with path.with_suffix(path.suffix + ".owner").open("a+", encoding="utf-8") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"Task journal already has a running service: {path}") from exc
        stream.seek(0)
        stream.truncate()
        stream.write(str(os.getpid()))
        stream.flush()
        yield


class Runtime:
    def __init__(self, journal: Journal, *, shadow: bool = False):
        self.journal = journal
        self.registry = Registry()
        self.capacity: dict[str, int] = {}
        self.executors: dict[str, Execution] = {}
        self.health: dict[str, dict] = {}
        self.shadow = shadow
        self.draining = False
        self.wake = asyncio.Event()
        self.stop = asyncio.Event()
        self.build: dict = {}
        self.plans = None
        self.repositories = []

    def register_platform(self, platform: TaskPlatform, slots: int, executor: Execution) -> None:
        if slots < 0:
            raise ValueError("Worker capacity must be nonnegative")
        self.registry.register_platform(platform)
        platform.journal = self.journal
        self.capacity[platform.platform_id] = slots
        self.executors[platform.platform_id] = executor
        self.health[platform.platform_id] = {"source": "starting"}

    def _reduce(self, task: Task, event: TaskEvent) -> Transition | None:
        return advance(task, event, self.registry.for_task(task.ref).policy)

    def _callbacks(self, change: Transition) -> list[Invocation]:
        if self.shadow:
            return []
        owner = change.after.ref.source.platform_id
        calls = self.registry.actions(change) + self.executors[owner].actions(change)
        if self.plans and change.after.ref.kind in {TaskKind.PLAN, TaskKind.MEMBER} and "observation" in change.changed:
            facts = change.after.observation.source_data.get("plan") or {}
            old = change.before.observation
            if facts.get("peers") and (not old or old.source_data.get("plan") != facts):
                calls.append(invocation(change, "@plans", "refresh_plan_peers", change.after.ref.key))
        return calls

    async def accept(self, platform: TaskPlatform, events: Sequence[TaskEvent], cursor: dict | None):
        for event in events:
            platform.check_scope(event.task.source)
            if event.kind not in NATIVE_EVENTS or Observation.model_validate(event.data).source != event.task.source:
                raise ValueError("Invalid external task event")
        self.journal.ingest(platform.platform_id, events, cursor)
        self.wake.set()

    def internal(self, event: TaskEvent) -> None:
        self.registry.for_task(event.task)
        self.journal.ingest(event.task.source.platform_id, [event])
        self.wake.set()

    def notify(self, owner: str, refs: Sequence[SourceRef], delivery: str = "") -> None:
        platform = self.registry.platforms[owner]
        related = []
        for ref in refs:
            platform.check_scope(ref)
            related.extend(self.journal.routing_dependencies(ref))
        self.journal.notify(owner, list(dict.fromkeys([*refs, *related])), delivery)
        if self.plans:
            for ref in refs:
                for peer in self.plans.peers(ref) - {ref}:
                    peer_id = digest([owner, delivery, ref.model_dump(), peer.model_dump()]) if delivery else ""
                    self.journal.notify(peer.platform_id, [peer], peer_id)
        self.wake.set()

    async def _listen(self, platform: TaskPlatform) -> None:
        owner = platform.platform_id
        async def emit(events, cursor=None):
            await self.accept(platform, events, cursor)
        while not self.stop.is_set():
            try:
                self.health[owner]["source"] = "listening"
                await platform.listen(self.journal.cursor(owner), emit)
                raise RuntimeError("source listener exited")
            except Exception as error:
                self.health[owner]["source"] = str(error)
                log.warning("source.unavailable", repository=owner, error=str(error))
                if getattr(error, "identity_failure", False):
                    self.health[owner]["identity"] = "binding failed; restart after correcting the binding"
                    return
                await asyncio.sleep(2)

    async def _hints(self, platform: TaskPlatform) -> None:
        owner = platform.platform_id
        while not self.stop.is_set():
            for row in self.journal.pending_hints(owner, now_ms()):
                ref = SourceRef.model_validate_json(row["ref"])
                try:
                    observations = await platform.read_tasks(ref)
                    events = []
                    for task_ref, observation in observations:
                        platform.check_scope(task_ref.source)
                        if observation.source != task_ref.source:
                            raise ValueError("targeted read returned a different object")
                        previous = self.journal.get(task_ref)
                        events.append(observation_event(task_ref, observation,
                                                        previous.observation if previous else None,
                                                        f"hint:{row['generation']}"))
                    self.journal.consume_hint(row["key"], row["generation"], events)
                    self.health[owner]["last_read"] = ref.model_dump()
                    log.info("source.targeted_read", repository=owner, kind=ref.kind, key=ref.key,
                             generation=row["generation"], count=len(events))
                    self.wake.set()
                except Exception as error:
                    due = now_ms() + 1000 * 2 ** row["tries"]
                    self.journal.fail_hint(row["key"], row["generation"], str(error), due)
                    if getattr(error, "identity_failure", False):
                        self.health[owner]["identity"] = "binding failed; restart after correcting the binding"
                        return
                    log.warning("source.read_failed", repository=owner, key=ref.key,
                                attempt=row["tries"] + 1, error=str(error))
            await asyncio.sleep(0.25)

    def reduce(self) -> None:
        while self.journal.reduce_one(self._reduce, self._callbacks, self.capacity.__getitem__):
            pass

    def schedule(self, at: int) -> None:
        for task in self.journal.list_tasks():
            if task.ref.source.platform_id not in self.registry.platforms:
                raise ValueError("Journal contains an unregistered platform")
            if not task.observation or self.health[task.ref.source.platform_id].get("identity"):
                continue
            if task.started and (task.charging or (task.agreement and task.agreement.deadline)):
                self.internal(TaskEvent(task=task.ref, at=at, kind=EventKind.CLOCK, id=f"clock:{at}"))
                self.reduce()
                task = self.journal.get(task.ref)
            if (task.phase == Phase.READY and task.stopped and not self.shadow and not self.draining
                    and self.capacity[task.ref.source.platform_id] > 0):
                owner = uuid.uuid4().hex
                scope = task.ref.source.platform_id
                policy = self.registry.for_task(task.ref).policy
                active = [t.attempt.host for t in self.journal.list_tasks(scope) if not t.stopped]
                if len(active) >= self.capacity[scope]:
                    continue
                hosts = [task.attempt.host] if task.attempt and task.ref.kind == TaskKind.WORK else (policy.hosts or [policy.host])
                available = [h for h in hosts if h in (policy.hosts or [policy.host]) and
                             (not policy.host_slots or active.count(h) < policy.host_slots)]
                if not available:
                    continue
                host = min(available, key=active.count)
                if task.ref.kind == TaskKind.REVIEW:
                    revision = task.observation.review_revision
                elif task.ref.kind == TaskKind.MEMBER:
                    revision = task.observation.source_data["plan"]["binding_sha"]
                else:
                    revision = digest(task.observation)
                self.internal(TaskEvent(task=task.ref, kind=EventKind.CLAIM, at=at, id="claim:" + owner,
                                        source_version=revision, owner=owner, attempt_id=owner,
                                        data={"version": task.version, "host": host}))
                self.reduce()

    @staticmethod
    def _obsolete(call: Invocation, current: Task) -> bool:
        old = call.transition.after
        if call.name == "sync_status":
            return old.phase != current.phase
        if call.name == "publish_artifact":
            return (not current.attempt or current.attempt.owner != old.attempt.owner or current.stopped
                    or current.publication != old.publication)
        if call.name == "request_input":
            return not current.question or not old.question or current.question["id"] != old.question["id"]
        if call.name == "close":
            from symphony.platform import allows_close
            return not allows_close(current) or current.manifest_ref != old.manifest_ref or current.cancelled_ref != old.cancelled_ref
        if call.name == "release_workspace":
            return not current.stopped or not old.cleanup_due or current.cleanup_due != old.cleanup_due
        return False

    async def dispatch(self, call: Invocation, uncertain: bool) -> None:
        task = call.transition.after
        if call.handler == "@plans" and call.name == "refresh_plan_peers":
            for target in task.observation.source_data["plan"]["peers"]:
                ref = SourceRef.model_validate(target)
                self.registry.platforms[ref.platform_id].check_scope(ref)
                self.journal.notify(ref.platform_id, [ref], digest([call.id, ref.model_dump()]))
            self.journal.finish_call(call, Receipt(native_ref="journal:" + call.id, version=str(task.version)))
            return
        current = self.journal.get(task.ref)
        if current is None:
            raise RuntimeError("Committed callback has no task")
        executor = call.handler == "@execution"
        handler = self.executors[task.ref.source.platform_id] if executor else self.registry.for_task(task.ref)
        member_publication = task.ref.kind == TaskKind.MEMBER and call.name == "publish_artifact"
        sending = uncertain
        try:
            read = await handler.readback(call)
            if read.status == "matched" and read.receipt:
                receipt = read.receipt
            elif uncertain and member_publication:
                self.journal.defer_call(call, "awaiting native publication readback", now_ms() + 5000, uncertain=True)
                return
            elif self._obsolete(call, current):
                self.journal.skip_call(call, "superseded by a confirmed task version")
                if member_publication:
                    self.notify(task.ref.source.platform_id, [task.ref.source])
                return
            elif read.status != "absent" or uncertain and (
                    call.name in {"request_input", "publish_artifact"} and task.ref.kind == TaskKind.REVIEW
                    or task.ref.kind in {TaskKind.MEMBER, TaskKind.PLAN} and not executor):
                self.journal.defer_call(call, "awaiting native readback", now_ms() + 5000, uncertain=True)
                return
            else:
                sending = True
                execute = handler.run if executor else self.registry.callback(call).run
                receipt = await execute(call)
            event = TaskEvent(task=task.ref, id="receipt:" + call.id, kind=EventKind.RECEIPT,
                              at=now_ms(), evidence=receipt.native_ref,
                              data={**receipt.data, "action": call.name})
            self.journal.finish_call(call, receipt, event)
            if not executor and call.name in {"close", "publish_artifact", "request_input", "publish_candidate", "sync_status",
                                              "publish_manifest", "close_plan", "reopen_member"}:
                self.notify(task.ref.source.platform_id, [task.ref.source])
            self.wake.set()
        except Exception as error:
            log.error("callback.failed", repository=task.ref.source.platform_id, key=task.ref.source.key,
                      operation=call.id, callback=call.name, error=str(error))
            self.journal.defer_call(call, str(error), now_ms() + 3000, uncertain=sending)
            if sending and not uncertain and member_publication:
                self.notify(task.ref.source.platform_id, [task.ref.source])

    async def _effects(self) -> None:
        while not self.stop.is_set():
            call = self.journal.next_call(now_ms()) if not self.draining and not self.shadow else None
            if call:
                await self.dispatch(*call)
            else:
                await asyncio.sleep(0.15)

    async def serve(self) -> None:
        with ExitStack() as ownership:
            ownership.enter_context(own_journal(self.journal.path))
            if not self.shadow:
                directory = Path(os.getenv("XDG_RUNTIME_DIR") or gettempdir()) / f"symphony-platforms-{os.getuid()}"
                directory.mkdir(mode=0o700, exist_ok=True)
                if directory.is_symlink() or directory.stat().st_uid != os.getuid() or directory.stat().st_mode & 0o077:
                    raise ValueError("Platform owner directory must be private to the service account")
                for scope in sorted(self.registry.scopes):
                    ownership.enter_context(own_journal(directory / digest(scope)))
            from symphony.legacy import load_legacy
            load_legacy(self, self.repositories)
            self.journal.recover()
            if self.plans:
                for ref in self.plans.sources():
                    self.notify(ref.platform_id, [ref])
            async with asyncio.TaskGroup() as group:
                jobs = []
                for platform in self.registry.platforms.values():
                    jobs.extend((group.create_task(self._listen(platform)), group.create_task(self._hints(platform))))
                if not self.shadow:
                    for task in self.journal.list_tasks():
                        if not task.stopped:
                            await self.executors[task.ref.source.platform_id].recover(task)
                    jobs.extend(group.create_task(self._effects()) for _ in range(max(1, len(self.registry.platforms))))
                last_tick = 0
                try:
                    while not self.stop.is_set():
                        self.wake.clear()
                        self.reduce()
                        clock = now_ms()
                        if clock >= last_tick + 1000 or clock < last_tick:
                            self.schedule(clock)
                            self.reduce()
                            last_tick = clock
                        try:
                            await asyncio.wait_for(self.wake.wait(), 0.25)
                        except TimeoutError:
                            pass
                finally:
                    self.draining = True
                    for job in jobs:
                        job.cancel()
                    await asyncio.gather(*(ex.shutdown() for ex in self.executors.values()))
                    self.reduce()
                    await asyncio.gather(*(p.close() for p in self.registry.platforms.values()))
