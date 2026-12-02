"""Own registered platforms, apply input to the journal and dispatch committed operations."""
from __future__ import annotations

import asyncio
import fcntl
import os
import uuid
from collections import Counter
from collections.abc import Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import gettempdir
from typing import Protocol

from symphony.domain import (
    EventKind, Invocation, JudgeQuestion, Phase, Readback, Receipt,
    SourceRef, Task, TaskEvent, TaskKind, TaskRef, Transition, digest,
)
from symphony.journal import Journal
from symphony.judge import JudgeError, OpenAIJudge
from symphony.lifecycle import advance, judge_comment, judge_comments, judged_decision
from symphony.logging_ import get_logger
from symphony.platform import Registry, TaskPlatform, invocation, now_ms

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
    def __init__(self, journal: Journal, *, shadow: bool = False, judge: OpenAIJudge | None = None):
        self.journal = journal
        self.registry = Registry()
        self.capacity: dict[str, int] = {}
        self.state_slots: dict[str, dict[str, int]] = {}
        self.executors: dict[str, Execution] = {}
        self.health: dict[str, dict] = {}
        self.shadow = shadow
        self.judge = judge
        self.draining = False
        self.admissions: dict[str, asyncio.Task] = {}
        self.wake = asyncio.Event()
        self.stop = asyncio.Event()
        self.build: dict = {}
        self.plans = None
        self.repositories = []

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
        platform.tracked_sources = lambda: [t.ref.source for t in self.journal.list_tasks(platform.platform_id)]
        self.capacity[platform.platform_id] = slots
        self.state_slots[platform.platform_id] = by_state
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
            prior = old.source_data.get("plan", {}) if old else {}
            if (facts.get("peers") or prior.get("peers")) and prior != facts:
                calls.append(invocation(change, "@plans", "refresh_plan_peers", change.after.ref.key))
        if self.judge and "observation" in change.changed and change.after.observation:
            task = change.after
            policy = self.registry.for_task(task.ref).policy
            previous = change.before.observation
            known = {(c.ref, c.agreement_version) for c in previous.judge_comments} if previous else set()
            eligible = judge_comments(task, task.observation, policy)
            for comment in sorted(eligible, key=lambda c: (c.at, c.native_id)):
                if (comment.ref, comment.agreement_version) in known:
                    continue
                if self.judge.config.mode == "active" and comment.ref in task.consumed:
                    continue
                call = invocation(change, "@judge", "judge_comment", comment.ref)
                # One attempt per comment version and agreement, even across re-observation.
                call.id = digest([task.ref.key, call.handler, comment.ref, comment.agreement_version])
                calls.append(call)
        return calls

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

    def notify(self, owner: str, refs: Sequence[SourceRef], delivery: str = "", *, merged=False) -> None:
        platform = self.registry.platforms[owner]
        related = []
        for ref in refs:
            platform.check_scope(ref)
            related.extend(self.journal.routing_dependencies(ref))
        merge_events = [TaskEvent(task=TaskRef(source=ref, kind=TaskKind.REVIEW), kind=EventKind.MERGE_REQUESTED,
                                  id="merge:" + digest([delivery or uuid.uuid4().hex, ref.model_dump(mode="json")]), at=now_ms())
                        for ref in refs if merged and ref.kind == platform.change_kind
                        and platform.enable_merge_cleanup and platform.wants(ref)]
        self.journal.notify(owner, list(dict.fromkeys([*refs, *related])), delivery, events=merge_events)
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
                await asyncio.sleep(max(2, (getattr(error, "retry_at", 0) - now_ms()) / 1000))

    def reduce(self) -> None:
        while self.journal.reduce_one(self._reduce, self._callbacks, self.capacity.__getitem__):
            pass

    def schedule(self, at: int) -> None:
        for task in self.journal.list_tasks():
            if task.ref.source.platform_id not in self.registry.platforms:
                raise ValueError("Journal contains an unregistered platform")
            if not task.observation or self.health[task.ref.source.platform_id].get("identity"):
                continue
            if task.charging or task.deadline_ms or (task.agreement and task.agreement.deadline):
                self.internal(TaskEvent(task=task.ref, at=at, kind=EventKind.CLOCK, id=f"clock:{at}"))
                self.reduce()
                task = self.journal.get(task.ref)
            scope = task.ref.source.platform_id
            if (task.phase == Phase.READY and task.stopped and not self.shadow and not self.draining
                    and self.capacity[scope] > 0 and scope not in self.admissions
                    and not self.workspace_migration(task)
                    and self.health[scope].get("admission_retry_at", 0) <= at):
                job = asyncio.create_task(self._admit(scope))
                self.admissions[scope] = job
                job.add_done_callback(lambda _, k=scope: self.admissions.pop(k, None))

    def workspace_migration(self, task: Task) -> str:
        if task.ref.kind != TaskKind.WORK or task.phase != Phase.READY or not task.stopped or not task.attempt:
            return ""
        policy = self.registry.for_task(task.ref).policy
        if task.attempt.host not in (policy.hosts or [policy.host]):
            return f"Workspace host {task.attempt.host!r} was removed. Migrate the workspace manually before resuming."
        return ""

    @staticmethod
    def _worker_state(platform, task):
        obs = task.observation
        if not obs or task.ref.kind != TaskKind.WORK:
            return ""
        if not platform.policy.versioned and getattr(platform, "legacy_states", None):
            labels = {label.casefold() for label in obs.source_data.get("labels", ())}
            states = [*sorted(getattr(platform, "legacy_terminal", ())), *platform.legacy_states]
            return next((state.casefold() for state in states if state.casefold() in labels), "unknown")
        return (obs.source_data.get("native_state") or obs.native_state).casefold()

    def _eligible_host(self, platform, task, active):
        scope = platform.platform_id
        policy = platform.policy
        if len(active) >= self.capacity[scope] or self.workspace_migration(task):
            return None
        state = self._worker_state(platform, task)
        limit = self.state_slots[scope].get(state) if state else None
        if limit is not None and sum(self._worker_state(platform, t) == state for t in active) >= limit:
            return None
        configured = policy.hosts or [policy.host]
        hosts = [task.attempt.host] if task.attempt and task.ref.kind == TaskKind.WORK else configured
        used = Counter(t.attempt.host for t in active)
        available = [h for h in hosts if h in configured and (not policy.host_slots or used[h] < policy.host_slots)]
        return min(available, key=used.__getitem__, default=None)

    async def _admit(self, scope):
        platform = self.registry.platforms[scope]
        for task in self.journal.ready_tasks(scope):
            if self.draining or self.stop.is_set() or self.health[scope].get("identity"):
                return
            active = [t for t in self.journal.list_tasks(scope) if not t.stopped]
            if len(active) >= self.capacity[scope]:
                return
            if self._eligible_host(platform, task, active) is None:
                continue
            owner = uuid.uuid4().hex
            try:
                events = await platform.read_events(task.ref.source, "admission:" + owner)
            except Exception as error:
                self.health[scope]["admission_error"] = str(error)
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
            active = [t for t in self.journal.list_tasks(scope) if not t.stopped]
            host = self._eligible_host(platform, current, active)
            if host is None:
                continue
            self.health[scope].pop("admission_error", None)
            self.health[scope].pop("admission_retry_at", None)
            revision = digest(current.observation)
            if current.ref.kind == TaskKind.REVIEW:
                revision = current.observation.review_revision
            elif current.ref.kind == TaskKind.MEMBER:
                revision = current.observation.source_data["plan"]["binding_sha"]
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
                    or old.question.get("legacy_notice_retry") and (
                        not current.question.get("legacy_notice_retry")
                        or current.observation and current.observation.native_state == "closed"))
        if call.name == "close":
            from symphony.platform import allows_close
            return not allows_close(current) or current.manifest_ref != old.manifest_ref or current.cancelled_ref != old.cancelled_ref
        if call.name == "release_workspace":
            return not current.stopped or not old.cleanup_due or current.cleanup_due != old.cleanup_due
        return False

    async def _dispatch_judge(self, call: Invocation, current: Task, uncertain: bool) -> None:
        platform = self.registry.for_task(current.ref)
        initial = call.transition.after
        comment = judge_comment(initial, initial.observation, call.target, platform.policy)
        verdict = None
        event = None
        judge = self.judge
        active = (judge and judge.config.mode == "active" and initial.observation
                  and initial.observation.source_data.get("judge_mode") == "active")
        latest = judge_comment(current, current.observation, call.target, platform.policy)
        if uncertain:
            outcome = "interrupted"
        elif not judge:
            outcome = "disabled"
        elif (not comment or not latest or comment.agreement_version != latest.agreement_version
              or (active and (comment != latest or comment.ref in current.consumed
                              or comment.question and comment.question != JudgeQuestion.from_task(current.question)))):
            outcome = "stale"
        else:
            try:
                verdict = await judge.classify(comment.body, comment.question.message if comment.question else None)
            except JudgeError as error:
                outcome = "unavailable"
                log.warning("judge.unavailable", repository=current.ref.source.platform_id, error=str(error))
            else:
                outcome = "abstained" if verdict == "abstain" else "shadow"
                if active and verdict != "abstain":
                    pending = TaskEvent(task=current.ref, kind=EventKind.COMMENT_JUDGED, id="judge:" + call.id,
                                        at=now_ms(), evidence=comment.ref, actor=comment.actor,
                                        source_version=digest(comment), data={"action": verdict})
                    try:
                        fresh = dict(await platform.read_tasks(current.ref.source)).get(current.ref)
                    except Exception:
                        outcome = "readback_failed"
                        log.warning("judge.readback_failed", repository=current.ref.source.platform_id)
                    else:
                        current = self.journal.get(current.ref)
                        if current and judged_decision(current, fresh, pending, platform.policy):
                            event, outcome = pending, "queued"
                        else:
                            outcome = "stale"
        data = {"outcome": outcome}
        if comment:
            data.update(agreement_version=comment.agreement_version, comment_version=comment.ref,
                        question=comment.question.id if comment.question else None,
                        question_version=digest(comment.question) if comment.question else None)
        if verdict is not None:
            data.update(intent=verdict, model=judge.config.model)
        self.journal.finish_call(call, Receipt(native_ref="journal:" + call.id, version=str(initial.version),
                                               data=data), event)
        self.wake.set()

    async def dispatch(self, call: Invocation, uncertain: bool) -> None:
        task = call.transition.after
        if call.handler == "@plans" and call.name == "refresh_plan_peers":
            old = call.transition.before.observation
            previous = old.source_data.get("plan", {}).get("peers", []) if old else []
            targets = [*previous, *task.observation.source_data["plan"].get("peers", [])]
            for ref in dict.fromkeys(SourceRef.model_validate(t) for t in targets):
                self.registry.platforms[ref.platform_id].check_scope(ref)
                self.journal.notify(ref.platform_id, [ref], digest([call.id, ref.model_dump()]))
            self.journal.finish_call(call, Receipt(native_ref="journal:" + call.id, version=str(task.version)))
            return
        current = self.journal.get(task.ref)
        if current is None:
            raise RuntimeError("Committed callback has no task")
        if call.handler == "@judge":
            await self._dispatch_judge(call, current, uncertain)
            return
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
                    self.draining and not (executor and call.name in {"start", "stop"}) or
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
            retry_at = max(getattr(error, "retry_at", 0), now_ms() + 3000)
            self.journal.defer_call(call, str(error), retry_at, uncertain=sending)
            if sending and not uncertain and member_publication:
                self.notify(task.ref.source.platform_id, [task.ref.source])

    async def _effects(self) -> None:
        while not self.stop.is_set():
            call = self.journal.next_call(now_ms(), draining=self.draining) if not self.shadow else None
            if call:
                await self.dispatch(*call)
            else:
                await asyncio.sleep(0.15)

    async def serve(self) -> None:
        from symphony.legacy import load_legacy, own_review_history, review_directory
        with ExitStack() as ownership:
            ownership.enter_context(own_journal(self.journal.path))
            if not self.shadow:
                directory = Path(os.getenv("XDG_RUNTIME_DIR") or gettempdir()) / f"symphony-platforms-{os.getuid()}"
                directory.mkdir(mode=0o700, exist_ok=True)
                if directory.is_symlink() or directory.stat().st_uid != os.getuid() or directory.stat().st_mode & 0o077:
                    raise ValueError("Platform owner directory must be private to the service account")
                for scope in sorted(self.registry.scopes):
                    ownership.enter_context(own_journal(directory / digest(scope)))
                history_dirs = {path for repo in self.repositories if (path := review_directory(repo)) is not None}
                for path in sorted(history_dirs):
                    ownership.enter_context(own_review_history(path))
            load_legacy(self, self.repositories)
            self.journal.recover()
            if self.plans:
                for ref in self.plans.sources():
                    self.notify(ref.platform_id, [ref])
            async with asyncio.TaskGroup() as group:
                jobs = []
                for platform in self.registry.platforms.values():
                    jobs.extend((group.create_task(self._listen(platform)), group.create_task(platform.listen_hints(
                        self.journal, self.health[platform.platform_id], self.stop, self.wake))))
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
                    jobs.extend(self.admissions.values())
                    for job in jobs:
                        job.cancel()
                    await asyncio.gather(*jobs, return_exceptions=True)
                    await asyncio.gather(*(ex.shutdown() for ex in self.executors.values()))
                    self.reduce()
                    await asyncio.gather(*(p.close() for p in self.registry.platforms.values()))
