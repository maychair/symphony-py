"""Own registered platforms, apply input to the journal and dispatch committed operations."""
from __future__ import annotations

import asyncio
import fcntl
import os
import uuid
from collections.abc import Awaitable, Callable, Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import gettempdir
from typing import Protocol

from symphony.domain import (
    EventKind, InvalidReviewEvidence, Invocation, Phase, Readback, Receipt,
    SourceRef, Task, TaskEvent, TaskKind, TaskRef, Transition, digest,
)
from symphony.journal import Journal
from symphony.lifecycle import advance
from symphony.logging_ import get_logger
from symphony.notifications import Channel, Notifications
from symphony.platform import ObsoleteReviewNotice, Registry, ReviewNoticeReadError, TaskPlatform, now_ms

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
    def __init__(self, journal: Journal, *, shadow: bool = False, channels: dict[str, Channel] | None = None):
        self.journal = journal
        self.notifications = Notifications(journal, channels or {})
        self.registry = Registry()
        self.capacity: dict[str, int] = {}
        self.claim_urls: dict[str, frozenset[str]] = {}
        self.state_slots: dict[str, dict[str, int]] = {}
        self.executors: dict[str, Execution] = {}
        self.health: dict[str, dict] = {}
        self.condition_reader = None
        self.checkout_probes: dict[str, Callable[[Task, str], Awaitable[str]]] = {}
        self.shadow = shadow
        self.draining = False
        self.admissions: dict[str, asyncio.Task] = {}
        self.wake = asyncio.Event()
        self.stop = asyncio.Event()

    def register_platform(self, platform: TaskPlatform, slots: int, executor: Execution,
                          *, state_slots: dict[str, int] | None = None) -> None:
        if slots < 0:
            raise ValueError("Worker capacity must be nonnegative")
        if state_slots is not None and not isinstance(state_slots, dict):
            raise ValueError("Worker state capacities must be a mapping")
        by_state = {state.casefold(): limit for state, limit in (state_slots or {}).items()
                    if isinstance(state, str) and type(limit) is int and limit > 0}
        self.registry.register_platform(platform)
        platform.previous = self.journal.get
        platform.review_requested = self.journal.review_requested
        platform.tracked_sources = lambda: [t.ref.source for t in self.journal.list_tasks(platform.platform_id)]
        self.capacity[platform.platform_id] = slots
        self.state_slots[platform.platform_id] = by_state
        self.executors[platform.platform_id] = executor
        self.health[platform.platform_id] = {}

    def _reduce(self, task: Task, event: TaskEvent) -> Transition | None:
        return advance(task, event, self.registry.for_task(task.ref).policy)

    def _callbacks(self, change: Transition) -> list[Invocation]:
        if self.shadow:
            return []
        if not change.changed:
            return self.registry.actions(change, only="request_input")
        owner = change.after.ref.source.platform_id
        return self.registry.actions(change) + self.executors[owner].actions(change) + self.notifications.actions(change)

    async def accept(self, platform: TaskPlatform, events: Sequence[TaskEvent], cursor: dict | None):
        for event in events:
            platform.check_scope(event.task.source)
            event.native_observation()
        self.journal.ingest(platform.platform_id, events, cursor)
        self.wake.set()

    def internal(self, event: TaskEvent) -> None:
        self.registry.for_task(event.task)
        self.journal.ingest(event.task.source.platform_id, [event])
        self.wake.set()

    def notify(self, owner: str, refs: Sequence[SourceRef], delivery: str = "") -> None:
        platform = self.registry.platforms[owner]
        for ref in refs:
            platform.check_scope(ref)
        self.journal.notify(owner, refs, delivery)
        self.wake.set()

    async def _listen(self, platform: TaskPlatform) -> None:
        owner = platform.platform_id
        async def emit(events, cursor=None):
            await self.accept(platform, events, cursor)
        while not self.stop.is_set():
            try:
                await platform.listen(self.journal.cursor(owner), emit)
                raise RuntimeError("source listener exited")
            except Exception as error:
                log.warning("source.unavailable", repository=owner, error=str(error))
                if getattr(error, "identity_failure", False):
                    self.health[owner]["identity"] = "binding failed; restart after correcting the binding"
                    return
                await asyncio.sleep(max(2, (getattr(error, "retry_at", 0) - now_ms()) / 1000))

    def reduce(self) -> None:
        while self.journal.reduce_one(self._reduce, self._callbacks, self.capacity.__getitem__,
                                      self.notifications.committed):
            pass

    def schedule(self, at: int) -> None:
        for task in self.journal.list_tasks():
            if task.ref.kind.retired:
                continue
            if task.ref.source.platform_id not in self.registry.platforms:
                raise ValueError("Journal contains an unregistered platform")
            if not task.observation or self.health[task.ref.source.platform_id].get("identity"):
                continue
            if task.charging or task.deadline_ms or (task.agreement and task.agreement.deadline) or task.legacy_budget_hold:
                tick = TaskEvent(task=task.ref, at=at, kind=EventKind.CLOCK, id=f"clock:{at}")
                if not self.journal.checkpoint_clock(task, tick, self._reduce, self._callbacks):
                    self.internal(tick)
                    self.reduce()
                    task = self.journal.get(task.ref)
            scope = task.ref.source.platform_id
            if (task.phase == Phase.READY and task.stopped and not self.shadow and not self.draining
                    and self._eligible_host(self.registry.platforms[scope], task, []) is not None
                    and self.capacity[scope] > 0 and scope not in self.admissions
                    and self.health[scope].get("admission_retry_at", 0) <= at):
                job = asyncio.create_task(self._admit(scope))
                self.admissions[scope] = job
                job.add_done_callback(lambda _, k=scope: self.admissions.pop(k, None))

    @staticmethod
    def _worker_state(task):
        obs = task.observation
        if not obs or task.ref.kind != TaskKind.WORK:
            return ""
        return (obs.source_data.get("native_state") or obs.native_state).casefold()

    def _eligible_host(self, platform, task, active):
        scope = platform.platform_id
        policy = platform.policy
        if len(active) >= self.capacity[scope]:
            return None
        allowed = self.claim_urls.get(task.ref.kind)
        if allowed is not None and (not task.observation or task.observation.url not in allowed):
            return None
        state = self._worker_state(task)
        limit = self.state_slots[scope].get(state) if state else None
        if limit is not None and sum(self._worker_state(t) == state for t in active) >= limit:
            return None
        if policy.host_slots and sum(t.attempt.host == "local" for t in active) >= policy.host_slots:
            return None
        return "local"

    async def _probe_checkout(self, task: Task, operation: str) -> bool:
        scope = task.ref.source.platform_id
        probe = self.checkout_probes.get(scope)
        if not task.agreement or task.agreement.type == "research" or task.ref.kind != TaskKind.WORK:
            return True
        if not probe and not task.waiting_for_checkout():
            return True
        error = reason = ""
        try:
            if not probe:
                raise ValueError("Restore issue_capacity_command to check this waiting checkout")
            reason = await probe(task, operation)
        except (ValueError, RuntimeError, OSError) as exc:
            error = f"Checkout capacity check failed: {str(exc) or type(exc).__name__}"
        self.reduce()
        if (self.stop.is_set() or self.draining or self.health[scope].get("identity")
                or self.journal.get(task.ref).version != task.version):
            return False
        if not error and not reason and not task.waiting_for_checkout():
            return True
        if reason and task.intermediate and task.intermediate.get("message") == reason:
            return False
        self.internal(TaskEvent(task=task.ref, kind=EventKind.RECEIPT, at=now_ms(), id="capacity:" + operation,
                                data={"action": "checkout_capacity", "version": task.version,
                                      "contract": task.agreement.ref, "reason": reason, "error": error}))
        self.reduce()
        return False

    async def _check_checkouts(self):
        if self.draining or self.shadow:
            return
        for task in self.journal.list_tasks():
            if self.draining or self.stop.is_set():
                return
            if (task.phase == Phase.WAITING_CONDITION and task.stopped and task.waiting_for_checkout()
                    and task.agreement and task.observation and task.agreement == task.observation.agreement
                    and not self.health[task.ref.source.platform_id].get("identity")):
                await self._probe_checkout(task, uuid.uuid4().hex)

    async def _admit(self, scope):
        platform = self.registry.platforms[scope]
        for task in self.journal.ready_tasks(scope):
            if self.draining or self.stop.is_set() or self.health[scope].get("identity"):
                return
            active = [t for t in self.journal.list_tasks(scope) if not t.stopped and not t.ref.kind.retired]
            if len(active) >= self.capacity[scope]:
                return
            if self._eligible_host(platform, task, active) is None:
                continue
            owner = uuid.uuid4().hex
            try:
                events = await platform.read_events(task.ref.source, "admission:" + owner)
            except Exception as error:
                retry_at = getattr(error, "retry_at", 0)
                if retry_at:
                    self.health[scope]["admission_retry_at"] = retry_at
                    return
                if getattr(error, "identity_failure", False):
                    self.health[scope]["identity"] = "binding failed; restart after correcting the binding"
                    return
                continue
            self.reduce()
            current = self.journal.get(task.ref)
            if current.version != task.version:
                continue
            self.journal.ingest(scope, events)
            self.reduce()
            current = self.journal.get(task.ref)
            if (not any(e.task == task.ref for e in events) or current.phase != Phase.READY or not current.stopped
                    or self.draining or self.stop.is_set()):
                continue
            if not await self._probe_checkout(current, owner):
                continue
            active = [t for t in self.journal.list_tasks(scope) if not t.stopped and not t.ref.kind.retired]
            host = self._eligible_host(platform, current, active)
            if host is None:
                continue
            self.health[scope].pop("admission_retry_at", None)
            revision = digest(current.observation)
            if current.ref.kind == TaskKind.REVIEW:
                revision = current.observation.review_revision
            self.internal(TaskEvent(task=current.ref, kind=EventKind.CLAIM, at=now_ms(), id="claim:" + owner,
                                    source_version=revision, owner=owner, attempt_id=owner,
                                    data={"version": current.version, "host": host}))
            self.reduce()

    @staticmethod
    def _obsolete(call: Invocation, current: Task) -> bool:
        old = call.transition.after
        if call.name == "sync_status":
            return old.phase != current.phase
        if call.name == "publish_artifact":
            return (not current.attempt or current.attempt.owner != old.attempt.owner or current.stopped
                    or current.ref.kind == TaskKind.WORK and current.phase != Phase.RUNNING
                    or current.publication != old.publication)
        if call.name == "request_input":
            return (not current.question or not old.question or current.question["id"] != old.question["id"]
                    or current.question.get("notice_ref")
                    or call.review_notice and current.phase != Phase.WAITING_INPUT
                    or current.observation and current.observation.native_state in {"closed", "merged"})
        if call.name == "publish_candidate":
            return current.observation and current.observation.native_state == "closed"
        if call.name == "close":
            from symphony.platform import allows_close
            return not allows_close(current) or current.manifest_ref != old.manifest_ref or current.cancelled_ref != old.cancelled_ref
        if call.name == "release_workspace":
            return not current.stopped or not old.cleanup_due or current.cleanup_due != old.cleanup_due
        return False

    def _defer(self, call: Invocation, reason: str, due: int, uncertain: bool, *, invalid_evidence: bool = False) -> None:
        task = call.transition.after
        if call.review_notice:
            retries = 0 if invalid_evidence else self.registry.for_task(task.ref).policy.review_notice_retries
            message = reason if invalid_evidence else (
                "Review evidence notice unconfirmed. Check native comments and access before reassigning the review.")
            exhausted = TaskEvent(task=task.ref, kind=EventKind.RECEIPT, id="blocked:" + call.id, at=now_ms(),
                                  data={"action": "review_notice_failed", "question": call.target, "reason": message})
        elif call.name in {"close", "release_workspace"}:
            retries = self.registry.for_task(task.ref).policy.finalization_retries
            exhausted = TaskEvent(task=task.ref, kind=EventKind.FINALIZATION_FAILED, id="blocked:" + call.id,
                                  at=now_ms(), data={"action": call.name, "target": call.target,
                                                    "manifest": task.manifest_ref, "reason": reason})
        else:
            self.journal.defer_call(call, reason, due, uncertain=uncertain)
            return
        self.journal.defer_call(call, reason, due, uncertain=uncertain, exhausted=exhausted, retries=retries)
        self.wake.set()

    async def dispatch(self, call: Invocation, uncertain: bool) -> None:
        task = call.transition.after
        if task.ref.kind.retired or call.handler in {"@judge", "@plans"} or call.name == "merge_cleanup":
            self.journal.skip_call(call, "Callback belongs to a retired capability")
            return
        executor = call.handler == "@execution"
        handler = self.executors[task.ref.source.platform_id] if executor else self.registry.for_task(task.ref)
        sending = uncertain
        try:
            if call.review_notice:
                current = self.journal.get(task.ref)
                if current and self._obsolete(call, current):
                    self.journal.skip_call(call, "superseded by a confirmed task version")
                    return
            read = await handler.readback(call)
            current = self.journal.get(task.ref)
            if current is None:
                raise RuntimeError("Committed callback has no task")
            if read.status == "matched" and read.receipt:
                receipt = read.receipt
            elif self._obsolete(call, current):
                self.journal.skip_call(call, "superseded by a confirmed task version")
                return
            elif read.status != "absent" or uncertain and (
                    self.draining and not (executor and call.name in {"start", "stop"}) or
                    call.name in {"request_input", "publish_artifact"} and task.ref.kind == TaskKind.REVIEW):
                self._defer(call, "awaiting native readback", now_ms() + 5000, uncertain=True)
                return
            elif call.review_notice and self.journal.call_attempts(call) > handler.policy.review_notice_retries + 1:
                self._defer(call, "Review notice retry limit exhausted", 0, uncertain=False)
                return
            else:
                sending = True
                execute = handler.run if executor else self.registry.callback(call).run
                receipt = await execute(call)
            event = TaskEvent(task=task.ref, id="receipt:" + call.id, kind=EventKind.RECEIPT,
                              at=now_ms(), evidence=receipt.native_ref,
                              data={**receipt.data, "action": call.name})
            self.journal.finish_call(call, receipt, event)
            if not executor and call.name in {"close", "publish_artifact", "request_input", "publish_candidate", "sync_status"}:
                self.notify(task.ref.source.platform_id, [task.ref.source])
            self.wake.set()
        except ObsoleteReviewNotice as error:
            self.journal.skip_call(call, str(error))
            self.notify(task.ref.source.platform_id, [task.ref.source])
        except Exception as error:
            log.error("callback.failed", repository=task.ref.source.platform_id, key=task.ref.source.key,
                      operation=call.id, callback=call.name, error=str(error))
            retry_at = max(getattr(error, "retry_at", 0), now_ms() + 3000)
            self._defer(call, str(error), retry_at, uncertain=sending and not isinstance(error, ReviewNoticeReadError),
                        invalid_evidence=isinstance(error, InvalidReviewEvidence))

    async def _effects(self) -> None:
        while not self.stop.is_set():
            call = self.journal.next_call(now_ms(), draining=self.draining) if not self.shadow else None
            if call:
                await self.dispatch(*call)
            else:
                await asyncio.sleep(0.15)

    async def _check_conditions(self):
        if self.draining or self.shadow or not self.condition_reader:
            return
        waiting = [t for t in self.journal.list_tasks()
                   if t.stopped and t.attempt and t.agreement and t.observation
                   and t.phase == Phase.WAITING_CONDITION and t.ref.kind == TaskKind.WORK
                   and t.owns_adapter_wait() and t.agreement == t.observation.agreement
                   and not t.question and not t.cancelled_ref and not t.restrictions
                   and not self.health[t.ref.source.platform_id].get("identity")]
        if not waiting:
            return
        try:
            ready = await self.condition_reader(waiting)
            if not isinstance(ready, dict) or not all(isinstance(v, str) for v in ready.values()):
                raise ValueError("Invalid condition result")
        except Exception:
            log.exception("execution.condition_failed")
            ready = {t.intermediate["id"]: "External status check failed. Verify the original request "
                     + t.intermediate["ticket"] + " before resuming." for t in waiting}
        for task in waiting:
            if self.draining or self.stop.is_set():
                return
            ident = task.intermediate["id"]
            if ident in ready:
                self.internal(TaskEvent(task=task.ref, kind=EventKind.RECEIPT, id=f"condition:{ident}:{task.version}",
                                        at=now_ms(), attempt_id=task.attempt.id, owner=task.attempt.owner,
                                        data={"action": "condition", "id": ident, "contract": task.agreement.ref,
                                              "error": ready[ident]}))

    async def _conditions(self, check):
        while not self.stop.is_set():
            await check()
            try:
                await asyncio.wait_for(self.stop.wait(), 15)
            except TimeoutError:
                pass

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
            self.journal.recover()
            async with asyncio.TaskGroup() as group:
                jobs = []
                for platform in self.registry.platforms.values():
                    jobs.extend((group.create_task(self._listen(platform)), group.create_task(platform.listen_hints(
                        self.journal, self.health[platform.platform_id], self.stop, self.wake))))
                if not self.shadow:
                    for task in self.journal.list_tasks():
                        if not task.ref.kind.retired and not task.stopped:
                            await self.executors[task.ref.source.platform_id].recover(task)
                    if self.condition_reader:
                        jobs.append(group.create_task(self._conditions(self._check_conditions)))
                    if self.checkout_probes or any(t.waiting_for_checkout() for t in self.journal.list_tasks()):
                        jobs.append(group.create_task(self._conditions(self._check_checkouts)))
                    jobs.extend(group.create_task(self.notifications.serve(name, self.stop))
                                for name in self.notifications.routes)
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
                    jobs.extend(self.admissions.values())
                    for job in jobs:
                        job.cancel()
                    await asyncio.gather(*jobs, return_exceptions=True)
                    await asyncio.gather(*(ex.shutdown() for ex in self.executors.values()))
                    self.reduce()
                    await asyncio.gather(*(p.close() for p in self.registry.platforms.values()))
