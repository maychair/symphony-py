"""CLI for a single workflow or a multi-repository Symphony service."""
from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
from contextlib import nullcontext
from pathlib import Path

import uvicorn

from symphony.errors import ConfigError, SymphonyError, WorkflowError
from symphony.logging_ import configure_logging, get_logger
from symphony.observability import task_app
from symphony.settings import Service, expand

log = get_logger(__name__)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="symphony", description="Task-platform workflow service")
    parser.add_argument("workflow_path", nargs="?", default="./WORKFLOW.md", help="WORKFLOW.md or SERVICE.md")
    parser.add_argument("--port", type=int, help="Override the HTTP listen port")
    parser.add_argument("--json-log", action="store_true", help="Emit structured JSON logs")
    parser.add_argument("--state-dir", type=Path, help="Service-owned journal and execution records")
    parser.add_argument("--preflight", action="store_true", help="Inspect configuration and native capabilities")
    parser.add_argument("--issue", help="Read a single native Issue during single-repository preflight")
    parser.add_argument("--shadow", action="store_true", help="Observe into a separate shadow journal")
    parser.add_argument("--drain-file", type=Path, help="While this file exists, accept input and suspend new claims")
    args = parser.parse_args(argv)
    if args.issue is not None and not args.preflight:
        parser.error("--issue requires --preflight")
    return args


async def reconfigure(service, runtime, drain_file):
    paths = [service.path, *(r.path for r in service.repositories)]
    stamps = {p: p.stat().st_mtime_ns for p in paths}
    while True:
        if drain_file:
            runtime.draining = drain_file.exists()
        await asyncio.sleep(0.5)
        try:
            updated = {p: p.stat().st_mtime_ns for p in paths}
            if stamps == updated:
                continue
            replacement = await Service(service.path, service.state).load()
            if replacement.topology != service.topology:
                raise ValueError("Changing the registered repositories requires a restart")
            for repo in replacement.repositories:
                before = next(r for r in service.repositories if r.name == repo.name)
                mutable = {"agent", "polling"}
                if {k: v for k, v in before.raw.items() if k not in mutable} != {k: v for k, v in repo.raw.items() if k not in mutable}:
                    raise ValueError("Changing tracker, execution transport or workspace bindings requires a restart")
                for key in ("backend", "goal_mode", "run_journal_dir"):
                    if before.raw.get("agent", {}).get(key) != repo.raw.get("agent", {}).get(key):
                        raise ValueError("Changing execution ownership requires a restart")
            for repo in replacement.repositories:
                worker = runtime.executors[repo.name]
                worker.prompt, worker.raw = repo.prompt, repo.raw
                runtime.capacity[repo.name] = repo.raw.get("agent", {}).get("max_concurrent_agents", 10)
                platform = runtime.registry.platforms[repo.name]
                if hasattr(platform, "interval"):
                    platform.interval = repo.platform.interval
                runtime.health[repo.name].pop("configuration_error", None)
            service.repositories = replacement.repositories
            stamps = updated
        except (OSError, ValueError, SymphonyError) as exc:
            for row in runtime.health.values():
                row["configuration_error"] = str(exc)


async def run(args):
    service = await Service(Path(args.workflow_path), args.state_dir).load()
    if args.preflight:
        print(json.dumps(await service.preflight(args.issue), ensure_ascii=False, indent=2))
        return
    if args.shadow:
        service.state = service.state / "shadow"
    runtime = service.make_runtime(shadow=args.shadow)
    if args.drain_file:
        runtime.draining = args.drain_file.exists()
    server_cfg = service.raw.get("server") or {}
    port = args.port if args.port is not None else server_cfg.get("port")
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, runtime.stop.set)
    tasks = [asyncio.create_task(runtime.serve())]
    reload = asyncio.create_task(reconfigure(service, runtime, args.drain_file))
    http = None
    try:
        if port is not None:
            import os
            board = service.raw.get("taskboard") or {}
            token = expand(board.get("control_token") or board.get("operator_token") or os.getenv("SYMPHONY_TASKBOARD_OPERATOR_TOKEN", ""), os.environ)
            http = uvicorn.Server(uvicorn.Config(task_app(runtime, token), host=server_cfg.get("host", "127.0.0.1"),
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
        reload.cancel()
        await asyncio.gather(reload, *tasks, return_exceptions=True)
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
