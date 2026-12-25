"""Deliver one batch to an existing local Codex thread and read back its answer."""

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from symphony.domain import TaskKind
from symphony.execution_adapter import ProtocolError
from symphony.journal import Journal
from symphony.notifications import ChannelBusy, notice
from symphony.transports import CodexNative


def answered(turn):
    return turn["status"] == "completed" and any(
        item["type"] == "agentMessage"
        and item.get("phase") in (None, "final_answer")
        and item.get("text", "").strip()
        for item in turn["items"]
    )


def receipts(turns):
    result = {}
    for turn in turns:
        if not answered(turn):
            continue
        for item in turn["items"]:
            marker = item.get("clientId") or ""
            if item["type"] == "userMessage" and marker.startswith("symphony:"):
                for key in event_ids(marker):
                    result[key] = turn["id"]
    return result


def message(events, rules):
    data = [{k: v for k, v in e.items() if k != "id"} for e in events]
    return f"Symphony 通知 · {len(events)} 项更新\n\n{rules}\n\n本批任务数据\n\n" + json.dumps(
        data, ensure_ascii=False
    )


def event_ids(marker):
    return marker.removeprefix("symphony:").split(",") if marker.startswith("symphony:") else []


def transient(event):
    return event.get("kind") != "service" and event.get("event") in ("decision", "blocked", "failure")


def current_events(events, state_dir):
    """A new failure or question on the same issue must not revive an older alert."""
    if state_dir is None:
        return events
    urls = {e["url"] for e in events if transient(e)}
    if not urls:
        return events
    tasks = Journal.notification_tasks(state_dir / "tasks.sqlite3", urls)
    managed = {e["url"] for e in events if e.get("kind") == "work"}
    current = set()
    for task in tasks:
        owned = (task.ref.kind == TaskKind.REVIEW and task.observation is not None
                 and task.observation.url in managed)
        item = notice(task, managed=owned)
        if item:
            current.add(item["id"])
    return [e for e in events if not transient(e) or e["id"] in current]


def busy(info, turns):
    # An observer can see a desktop-owned turn as interrupted until it finishes.
    if (info.get("status") or {}).get("type") == "active":
        return True
    if not turns:
        return False
    latest = turns[0]
    return latest["status"] == "inProgress" or (
        latest["status"] == "interrupted" and latest.get("completedAt") is None
    )


async def retract(client, target, queue, batch, expired):
    """Withdraw only submissions whose complete set of event IDs we own."""
    removed = set()
    for row in queue:
        keys = set(event_ids(row["clientUserMessageId"]))
        if keys & expired and keys <= batch:
            reply = await client.rpc("thread/queue/delete", dict(target, queuedSubmissionId=row["id"]))
            if reply["deleted"]:
                removed.update(keys)
    return removed


async def wake(client, target):
    try:
        await client.rpc("thread/resume", dict(
            target, excludeTurns=True, sandbox="read-only", approvalPolicy="never",
            config={"features.apps": False, "web_search": "disabled"},
        ))
    except ProtocolError as exc:
        if "already has an active writer" not in str(exc):
            raise


async def deliver(client, thread_id, events, cwd, rules, *, state_dir=None, channel=""):
    target = {"threadId": thread_id}
    query = dict(target, itemsView="summary", limit=32, sortDirection="desc")
    batch = {e["id"] for e in events}
    seen, submitted = {}, set()
    wake_at = None
    cutoff = asyncio.get_running_loop().time() + 120
    async with asyncio.timeout(150):
        for step in range(75):
            if step:
                await asyncio.sleep(2)
            info = (await client.rpc("thread/read", target))["thread"]
            if info["id"] != thread_id or info["cwd"] != str(cwd):
                raise ValueError("Notification thread identity or project changed")
            queue = (await client.rpc("thread/queue/list", dict(target, limit=100)))["data"]
            turns = (await client.rpc("thread/turns/list", query))["data"]
            seen.update(receipts(turns))
            queued = {key for row in queue for key in event_ids(row["clientUserMessageId"])}
            submitted.update(queued & batch)
            for turn in turns:
                if turn["status"] in ("inProgress", "interrupted"):
                    for item in turn["items"]:
                        submitted.update(event_ids(item.get("clientId") or ""))

            waiting = [e for e in events if e["id"] not in seen]
            live = current_events(waiting, state_dir)
            expired = {e["id"] for e in waiting} - {e["id"] for e in live}
            # After a restart the sender may already have filtered a sibling from this batch.
            obsolete = set()
            if state_dir and channel and queued - batch:
                obsolete = Journal.obsolete_notifications(state_dir / "tasks.sqlite3", channel, queued - batch)
            if queued & (expired | obsolete):
                removed = await retract(client, target, queue, batch | obsolete, expired | obsolete)
                submitted.difference_update(removed)
                # Re-read a raced claim or rebuild a mixed batch with a new marker.
                continue
            if not live:
                return {key: seen[key] for key in batch if key in seen}

            pending = [e for e in live if e["id"] not in submitted]
            guarded = any(transient(e) for e in live)
            occupied = busy(info, turns)
            # Reserve time for a final queue check. A claimed turn must be read back,
            # never retried as an unsubmitted request.
            if guarded and (step >= 60 or asyncio.get_running_loop().time() >= cutoff):
                remaining = {e["id"] for e in live}
                if queued & remaining:
                    withdrawn = await retract(client, target, queue, remaining, remaining)
                    submitted.difference_update(withdrawn)
                if not (remaining & submitted):
                    raise ChannelBusy({key: seen[key] for key in batch if key in seen})
                continue
            if queue and not occupied and all(row["clientUserMessageId"].startswith("symphony:") for row in queue):
                if wake_at is None:
                    wake_at = step + 4
                elif step >= wake_at:
                    await wake(client, target)
                    wake_at = 75
                    continue
            if guarded and (occupied or queue):
                continue
            if not pending:
                continue
            marker = "symphony:" + ",".join(e["id"] for e in pending)
            result = await client.rpc("thread/queue/add", dict(
                target, clientUserMessageId=marker,
                input=[{"type": "text", "text": message(pending, rules), "text_elements": []}],
            ))
            if result["queuedSubmission"]["clientUserMessageId"] != marker:
                raise RuntimeError("Unexpected queue receipt")
            submitted.update(e["id"] for e in pending)
            wake_at = step + 4
    raise TimeoutError("No completed notification receipt")


async def run(args):
    events = json.load(sys.stdin)
    rules = args.instructions.read_text().strip()
    if rules.startswith("---\n"):
        rules = rules.split("---", 2)[-1].strip()
    if not rules:
        raise ValueError("Empty notification instructions")
    cwd = args.cwd.resolve(strict=True)
    client = CodexNative({"command": "codex app-server"}, cwd, os.environ, model=None, effort=None)
    try:
        await client.connect()
        result = await deliver(client, args.thread, events, cwd, rules, state_dir=args.state_dir,
                               channel=os.getenv("SYMPHONY_NOTIFICATION_CHANNEL", ""))
        print(json.dumps(result))
    except ChannelBusy as exc:
        print(json.dumps({"busy": True, "receipts": exc.receipts}))
    finally:
        await client.end()


def main():
    parser = argparse.ArgumentParser(description="Deliver Symphony notifications to a local Codex thread")
    parser.add_argument("--thread", required=True)
    parser.add_argument("--cwd", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, default=os.getenv("SYMPHONY_NOTIFICATION_STATE_DIR"),
                        help="Revalidate task alerts against this Symphony state directory")
    parser.add_argument("--instructions", type=Path, required=True)
    asyncio.run(run(parser.parse_args()))
