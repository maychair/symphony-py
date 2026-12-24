"""Deliver one batch to an existing local Codex thread and read back its answer."""

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from symphony.execution_adapter import ProtocolError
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


async def deliver(client, thread_id, events, cwd, rules):
    target = {"threadId": thread_id}
    info = (await client.rpc("thread/read", target))["thread"]
    if info["id"] != thread_id or info["cwd"] != str(cwd):
        raise ValueError("Notification thread identity or project changed")
    query = dict(target, itemsView="full", limit=32, sortDirection="desc")
    queue = (await client.rpc("thread/queue/list", dict(target, limit=100)))["data"]
    turns = (await client.rpc("thread/turns/list", query))["data"]
    seen = receipts(turns)
    queued = {key for x in queue for key in event_ids(x["clientUserMessageId"])}
    # A second App Server can see an unfinished desktop turn as interrupted.
    for turn in turns:
        if turn["status"] in ("inProgress", "interrupted"):
            for item in turn["items"]:
                queued.update(event_ids(item.get("clientId") or ""))
    pending = [e for e in events if e["id"] not in seen and e["id"] not in queued]
    if pending:
        marker = "symphony:" + ",".join(e["id"] for e in pending)
        result = await client.rpc(
            "thread/queue/add",
            dict(
                target,
                clientUserMessageId=marker,
                input=[{"type": "text", "text": message(pending, rules), "text_elements": []}],
            ),
        )
        if result["queuedSubmission"]["clientUserMessageId"] != marker:
            raise RuntimeError("Unexpected queue receipt")
    async with asyncio.timeout(150):
        for step in range(75):
            if all(e["id"] in seen for e in events):
                return {e["id"]: seen[e["id"]] for e in events}
            await asyncio.sleep(2)
            if step == 3:
                remaining = (await client.rpc("thread/queue/list", target))["data"]
                if remaining and all(x["clientUserMessageId"].startswith("symphony:") for x in remaining):
                    try:
                        await client.rpc(
                            "thread/resume",
                            dict(
                                target,
                                excludeTurns=True,
                                sandbox="read-only",
                                approvalPolicy="never",
                                config={"features.apps": False, "web_search": "disabled"},
                            ),
                        )
                    except ProtocolError as exc:
                        if "already has an active writer" not in str(exc):
                            raise
            turns = (await client.rpc("thread/turns/list", query))["data"]
            seen.update(receipts(turns))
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
        print(json.dumps(await deliver(client, args.thread, events, cwd, rules)))
    finally:
        await client.end()


def main():
    parser = argparse.ArgumentParser(description="Deliver Symphony notifications to a local Codex thread")
    parser.add_argument("--thread", required=True)
    parser.add_argument("--cwd", type=Path, required=True)
    parser.add_argument("--instructions", type=Path, required=True)
    asyncio.run(run(parser.parse_args()))
