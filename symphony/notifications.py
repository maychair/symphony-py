"""Select actionable transitions and deliver committed callbacks to configured channels."""
from __future__ import annotations

import asyncio
import json
import os
import re
from pathlib import Path
from typing import Literal

from pydantic import Field, StrictInt, StrictStr

from symphony.handoff import details as question_details
from symphony.domain import Invocation, Phase, Receipt, Record, Task, TaskKind, Transition, digest
from symphony.journal import Journal
from symphony.logging_ import get_logger
from symphony.platform import now_ms
from symphony.process import child_deadline

log = get_logger(__name__)


class ChannelBusy(Exception):
    """The destination is occupied. Only unsubmitted events need another attempt."""

    def __init__(self, receipts: dict[str, str] | None = None):
        self.receipts = receipts or {}
        super().__init__("Notification destination is busy")


class Channel(Record):
    command: list[StrictStr] = Field(min_length=1)
    work: list[Literal["decision", "blocked", "failure", "acceptance", "completed", "budget_warning"]] = []
    review: list[Literal["evidence", "failure", "completed"]] = []
    service: list[Literal["failure"]] = []
    retries: StrictInt = Field(default=3, ge=0)
    busy_retries: StrictInt = Field(default=180, ge=0)
    timeout_seconds: StrictInt = Field(default=230, gt=0)

    def accepts(self, item: dict) -> bool:
        return item["event"] in {"work": self.work, "review": self.review, "service": self.service}[item["kind"]]

    async def send(self, items: list[dict], *, state_dir: Path | None = None, channel: str = "") -> dict[str, str]:
        env = None if state_dir is None else dict(
            os.environ, SYMPHONY_NOTIFICATION_STATE_DIR=str(state_dir), SYMPHONY_NOTIFICATION_CHANNEL=channel)
        child = await asyncio.create_subprocess_exec(
            *self.command, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
        async with child_deadline(child, self.timeout_seconds):
            stdout, _ = await child.communicate(json.dumps(items, ensure_ascii=False).encode())
        if child.returncode:
            raise RuntimeError(f"Channel exited with status {child.returncode}")
        result = json.loads(stdout)
        busy = state_dir is not None and isinstance(result, dict) and result.get("busy") is True
        if busy:
            result = result.get("receipts", {})
        if not isinstance(result, dict):
            raise ValueError("Invalid notification receipts")
        receipts = {key: value for key, value in result.items() if isinstance(value, str) and value.strip()}
        if busy:
            raise ChannelBusy(receipts)
        if any(e.get("kind") == "service" and e["id"] not in receipts for e in items):
            raise ValueError("Missing notification receipt")
        return receipts


def channels(raw: dict) -> dict[str, Channel]:
    if not isinstance(raw, dict):
        raise ValueError("notifications must be a mapping of channel names")
    result = {}
    for name, settings in raw.items():
        if not isinstance(name, str) or not re.fullmatch(r"[\w.-]+", name):
            raise ValueError("Invalid notification channel name")
        channel = Channel.model_validate(settings)
        if not channel.command[0].strip():
            raise ValueError("Empty notification command")
        result[name] = channel
    return result


def delivery(task: Task, evidence: dict[str, dict]) -> list[dict]:
    result = []
    for item in task.manifest:
        proof = evidence.get(item.url, {})
        row = {"url": item.url, "version": item.version, "kind": item.kind}
        if proof.get("head") == item.version:
            for label in ("checks", "review", "prior_review", "feedback", "responses"):
                if proof.get(label):
                    row[label] = proof[label]
        result.append(row)
    return result


def notice(task: Task, managed: bool = False) -> dict | None:
    obs = task.observation
    if not obs or task.ref.kind.retired or (not task.stopped and not task.incident):
        return
    review = task.ref.kind == TaskKind.REVIEW
    q = task.question or {}
    kind = "review" if review and not managed else "work"
    details = {}
    if task.phase == Phase.FAILED or (task.incident and task.phase == Phase.FINALIZING):
        name = "failure"
        key = task.incident or [task.generation, task.last_error]
        details["reason"] = task.last_error or task.incident
    elif task.phase == Phase.WAITING_INPUT:
        if q.get("kind") == "evidence":
            name = "evidence" if kind == "review" else "blocked"
            key = q["id"]
            details["missing"] = q.get("missing", [])
        elif q:
            name = "decision" if q["kind"] == "decision" else "blocked"
            key = q["id"]
            details["question"] = q.get("message")
            details.update(question_details(q))
        else:
            holds = {k: r for k, r in task.restrictions.items() if r.kind not in ("pause", "dependency")}
            if not holds and not task.last_error:
                return
            name = "failure" if task.last_error or "finalization" in holds else "decision"
            key = [[k, r.source, r.at] for k, r in sorted(holds.items())] or task.last_error
            details["restrictions"] = {k: r.message or r.kind for k, r in holds.items()}
            details["reason"] = task.last_error
        if q:
            details["comment"] = q.get("notice_ref")
    elif task.phase == Phase.AWAITING_ACCEPTANCE:
        name, key = "acceptance", task.manifest_ref
    elif task.phase == Phase.COMPLETED and not task.cleanup_due and task.started:
        if review:
            if kind != "review" or not task.review_url:
                return
            key = task.review_url
            result = task.review_result or {}
            details.update(comment=task.review_url, result=result.get("status"))
            if result.get("findings"):
                details["findings"] = len(result["findings"])
                details["required"] = sum(f.get("required") is True for f in result["findings"])
        else:
            key = [task.manifest_ref, task.acceptance_source, obs.closed_at]
        name = "completed"
    else:
        return
    if task.manifest:
        details["delivery"] = delivery(task, obs.change_evidence)
        summary = next((d.data.get("summary") for d in obs.decisions if d.ref == task.manifest_ref), None)
        if summary:
            details["summary"] = summary[:2000]
    if review:
        details["head"] = (task.review_result or {}).get("head") or obs.review_inputs.get("head")
    return dict(
        id=digest([task.ref.key, name, key]),
        kind=kind,
        event=name,
        phase=task.phase,
        url=obs.url,
        title=obs.title,
        **details,
    )


def budget_crossing_notice(change: Transition) -> dict | None:
    task = change.after
    obs = task.observation
    if not obs or not task.budget_reached or change.before.budget_reached:
        return None
    return dict(id=task.budget_notice_id, kind="work", event="budget_warning",
                phase=task.phase, url=obs.url, title=obs.title, used_ms=task.used_ms, budget_ms=task.budget_ms)


class Notifications:
    def __init__(self, journal: Journal, routes: dict[str, Channel]):
        self.journal = journal
        self.routes = routes
        self.ready = {name: asyncio.Event() for name in routes}

    def resolve(self, task: Task) -> dict | None:
        item = notice(task)
        if item and task.ref.kind == TaskKind.REVIEW and self.journal.in_manifest(item["url"]):
            return notice(task, managed=True)
        return item

    def actions(self, change: Transition) -> list[Invocation]:
        if not self.routes:
            return []
        current = self.resolve(change.after)
        before = notice(change.before) if current else None
        if before and current and before["id"] == current["id"]:
            current = None
        calls = []
        for item in (budget_crossing_notice(change), current):
            if not item:
                continue
            for name, channel in self.routes.items():
                if channel.accepts(item):
                    key = item["id"]
                    calls.append(Invocation(id=f"notify:{name}:{key}", handler="@notification",
                                            name=f"notify/{name}", target=key, transition=change))
        return calls

    def committed(self, call: Invocation) -> None:
        if call.handler == "@notification":
            self.ready[call.name.removeprefix("notify/")].set()

    def current_or_skip(self, channel: Channel, call: Invocation) -> dict | None:
        item = budget_crossing_notice(call.transition)
        if not item or item["id"] != call.target:
            task = self.journal.get(call.transition.after.ref)
            item = self.resolve(task) if task else None
        if item and item["id"] == call.target and channel.accepts(item):
            return item
        self.journal.skip_call(call, "Notification superseded or disabled")
        return None

    async def dispatch(self, name: str, calls: list[Invocation]) -> None:
        channel = self.routes[name]
        retries = channel.retries
        for wait in range(channel.busy_retries + 1):
            live = [(call, item) for call in calls if (item := self.current_or_skip(channel, call))]
            if not live:
                return
            reason = "Missing notification receipt"
            try:
                receipts = await channel.send([item for _, item in live], state_dir=self.journal.path.parent,
                                              channel=name)
            except ChannelBusy as busy:
                receipts = busy.receipts
                if wait < channel.busy_retries:
                    confirmed = [call for call, _ in live if call.target in receipts]
                    if confirmed:
                        self.record_receipts(name, confirmed, receipts, reason, retries)
                    calls = [call for call, _ in live if call.target not in receipts]
                    if not calls:
                        return
                    await asyncio.sleep(5)
                    continue
                retries, reason = 0, "Notification destination remained busy"
            except Exception as error:
                reason, receipts = str(error), {}
            self.record_receipts(name, [call for call, _ in live], receipts, reason, retries)
            return

    def record_receipts(self, name: str, calls: list[Invocation], receipts: dict[str, str],
                        reason: str, retries: int) -> None:
        delivered = failed = 0
        for call in calls:
            ref = receipts.get(call.target)
            if ref:
                self.journal.finish_call(call, Receipt(native_ref=ref, version=call.target))
                delivered += 1
            elif self.current_or_skip(self.routes[name], call):
                # A missing receipt only counts as a failure if this alert is still actionable.
                self.journal.defer_call(call, reason, now_ms() + 30000, uncertain=True,
                                        retries=retries)
                failed += 1
        if failed:
            log.error("notification.failed", channel=name, count=failed, error=reason)
        if delivered:
            log.info("notification.delivered", channel=name, count=delivered)

    async def serve(self, name: str, stop: asyncio.Event) -> None:
        ready = self.ready[name]
        while not stop.is_set():
            ready.clear()
            calls, due = self.journal.notification_batch(name, now_ms())
            if calls:
                await self.dispatch(name, calls)
                continue
            try:
                async with asyncio.timeout(None if due is None else max(0, due - now_ms()) / 1000):
                    await ready.wait()
            except TimeoutError:
                pass
