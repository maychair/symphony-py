"""CLI for a single workflow or a multi-repository Symphony service."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
import signal
import sys
from contextlib import nullcontext
from pathlib import Path

import uvicorn

from symphony.errors import SymphonyError
from symphony.domain import digest
from symphony.coordination import decide, status
from symphony.journal import Journal
from symphony.logging_ import configure_logging, get_logger
from symphony.settings import Service
from symphony.webhooks import webhook_app

log = get_logger(__name__)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="symphony", description="Task-platform workflow service")
    parser.add_argument("workflow_path", nargs="?", default="./WORKFLOW.md", help="WORKFLOW.md or SERVICE.md")
    parser.add_argument("--port", type=int, help="Override the HTTP listen port")
    parser.add_argument("--json-log", action="store_true", help="Emit structured JSON logs")
    parser.add_argument("--state-dir", type=Path, help="Service-owned journal and execution records")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--preflight", action="store_true", help="Inspect configuration and native capabilities")
    parser.add_argument("--issue", help="Issue number during preflight, full Issue URL for decisions or PR/MR URL for rereview")
    mode.add_argument("--notifications", action="store_true", help="Show notification deliveries and receipts")
    mode.add_argument("--test-notification", metavar="CHANNEL", help="Send a labeled test to a configured channel")
    mode.add_argument("--notify-service-failure", action="store_true",
                      help="Report a failed systemd invocation from ExecStopPost")
    mode.add_argument("--shadow", action="store_true", help="Observe into a separate shadow journal")
    mode.add_argument("--status", nargs="?", const="", metavar="URL",
                      help="Read active task snapshots, or one Issue, PR or MR including completed tasks")
    mode.add_argument("--decide", choices=("start", "amend", "pause", "resume", "budget", "reply", "rework", "accept", "cancel", "rereview"),
                      help='Preview a repository decision. JSON stdin: {} for start, pause, accept, rereview; '
                           'amend {} or {"description":"full new Issue body"} with optional plain-text reason, '
                           'resume {"restrictions":["..."]}, budget {"add_ms":3600000} (positive integer), '
                           'reply {"body":"..."}, '
                           'rework {"criteria":["..."],"reason":"..."}, cancel {"reason":"..."}')
    parser.add_argument("--apply", metavar="FINGERPRINT", help="Publish a previewed, explicitly authorized decision")
    parser.add_argument("--drain-file", type=Path, help="While this file exists, accept input and suspend new claims")
    args = parser.parse_args(argv)
    if args.issue is not None and not (args.preflight or args.decide):
        parser.error("--issue requires --preflight or --decide")
    if args.decide and not args.issue:
        parser.error("--decide requires --issue")
    if args.apply is not None and not args.decide:
        parser.error("--apply requires --decide")
    return args


async def watch_drain(runtime, path):
    while True:
        runtime.draining = path.exists()
        await asyncio.sleep(0.25)


def workflow_stamps(paths):
    result = {}
    for path in paths:
        try:
            stat = path.stat()
            result[path] = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
        except OSError as error:
            result[path] = ("unavailable", error.errno)
    return result


async def reconfigure(service, runtime):
    paths = [service.path, *(r.path for r in service.repositories)]
    stamps = workflow_stamps(paths)
    while True:
        await asyncio.sleep(0.5)
        updated = workflow_stamps(paths)
        if stamps == updated:
            continue
        stamps = updated
        replacement = None
        try:
            replacement = await Service(service.path, service.state, binding=service.binding).load()
            if replacement.channels != service.channels:
                raise ValueError("Changing notification channels requires a restart")
            if replacement.topology != service.topology:
                raise ValueError("Changing the registered repositories requires a restart")
            updates = []
            for before, repo in zip(service.repositories, replacement.repositories, strict=True):
                mutable = {"agent", "polling"}
                if (before.environment != repo.environment or
                        {k: v for k, v in before.raw.items() if k not in mutable} !=
                        {k: v for k, v in repo.raw.items() if k not in mutable}):
                    raise ValueError("Changing tracker, execution transport or workspace bindings requires a restart")
                for key in ("backend", "goal_mode"):
                    if before.raw.get("agent", {}).get(key) != repo.raw.get("agent", {}).get(key):
                        raise ValueError("Changing execution ownership requires a restart")
                updates.append((before, repo, runtime.executors[before.name]))
            runtime.claim_urls = replacement.claim_urls
            for before, repo, worker in updates:
                worker.prompt, worker.raw = repo.prompt, repo.raw
                before.prompt, before.raw = repo.prompt, repo.raw
                runtime.capacity[repo.name] = repo.raw.get("agent", {}).get("max_concurrent_agents", 10)
                before.platform.policy.budget_ms = repo.platform.policy.budget_ms
                before.platform.policy.finalization_retries = repo.platform.policy.finalization_retries
                before.platform.policy.review_notice_retries = repo.platform.policy.review_notice_retries
                if hasattr(before.platform, "interval"):
                    before.platform.interval = repo.platform.interval
        except Exception as exc:
            log.warning("configuration.rejected", error=str(exc))
        finally:
            if replacement:
                await replacement.close()


async def run(args):
    service = Service(Path(args.workflow_path), args.state_dir)
    if args.notifications:
        print(json.dumps(Journal.notification_status(service.state / "tasks.sqlite3"), ensure_ascii=False))
        return
    if args.notify_service_failure or args.test_notification is not None:
        test = args.test_notification
        if test is not None and test not in service.channels:
            raise ValueError("Unknown notification channel")
        result = os.getenv("SERVICE_RESULT")
        if test is None and result in (None, "success"):
            return
        key = digest(["service", str(service.path), uuid.uuid4().hex if test else os.environ["INVOCATION_ID"]])
        event = dict(id=key, kind="service", event="test" if test else "failure",
                     title="Symphony notification test" if test else "Symphony service failed",
                     phase="test" if test else "failed", reason=None if test else result)
        targets = {name: channel for name, channel in service.channels.items()
                   if name == test or test is None and channel.accepts(event)}
        receipts = await asyncio.gather(*(c.send([event]) for c in targets.values()), return_exceptions=True)
        for name, receipt in zip(targets, receipts, strict=True):
            if isinstance(receipt, BaseException):
                raise RuntimeError(f"{name} notification failed: {receipt}")
            print(json.dumps({"channel": name, "receipt": receipt[key]}))
        return
    if args.status is not None:
        tasks, actions, warned = Journal.status_snapshot(service.state / "tasks.sqlite3")
        print(json.dumps(status(tasks, args.status, service, actions=actions, warned=warned), ensure_ascii=False))
        return
    await service.load()
    if args.decide:
        try:
            payload = json.load(sys.stdin)
            tasks = Journal.snapshots(service.state / "tasks.sqlite3")
            snapshots = {task.ref: task for task in tasks}
            for repo in service.repositories:
                repo.platform.previous = snapshots.get
            result = await decide(service, tasks, args.issue, args.decide, payload, args.apply)
            print(json.dumps(result, ensure_ascii=False))
        finally:
            await service.close()
        return
    if args.preflight:
        try:
            print(json.dumps(await service.preflight(args.issue), ensure_ascii=False, indent=2))
        finally:
            await service.close()
        return
    if args.shadow:
        service.state = service.state / "shadow"
    else:
        await service.verify_publishers()
    runtime = service.make_runtime(shadow=args.shadow)
    if args.drain_file:
        runtime.draining = args.drain_file.exists()
    server_cfg = service.raw.get("server") or {}
    port = args.port if args.port is not None else server_cfg.get("port")
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, runtime.stop.set)
    tasks = [asyncio.create_task(runtime.serve())]
    monitors = [asyncio.create_task(reconfigure(service, runtime))]
    if args.drain_file:
        monitors.append(asyncio.create_task(watch_drain(runtime, args.drain_file)))
    http = None
    try:
        if port is not None:
            http = uvicorn.Server(uvicorn.Config(webhook_app(runtime), host=server_cfg.get("host", "127.0.0.1"),
                                  port=port, log_level="warning", access_log=False))
            http.capture_signals = nullcontext
            tasks.append(asyncio.create_task(http.serve()))
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        runtime.stop.set()
        if http:
            http.should_exit = True
        for monitor in monitors:
            monitor.cancel()
        await asyncio.gather(*monitors, *tasks, return_exceptions=True)
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv=None):
    args = parse_args(argv)
    configure_logging(json_format=args.json_log)
    try:
        asyncio.run(run(args))
    except (OSError, KeyError, ValueError, RuntimeError, SymphonyError) as exc:
        print(f"Startup error: {exc}", file=sys.stderr)
        raise SystemExit(1) from None
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
