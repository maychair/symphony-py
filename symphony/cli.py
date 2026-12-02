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
    parser.add_argument("--ingress-max-retries", type=int, default=3, help="Retries per webhook after its initial attempt")
    parser.add_argument("--ingress-route", type=Path, help="Run only durable webhook ingress with a hold/loopback port file")
    args = parser.parse_args(argv)
    if args.issue is not None and not args.preflight:
        parser.error("--issue requires --preflight")
    if args.ingress_route and (args.preflight or args.shadow or args.drain_file or args.port is None):
        parser.error("--ingress-route requires --port and runs separately from the scheduler")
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
            if replacement.topology != service.topology:
                raise ValueError("Changing the registered repositories requires a restart")
            updates = []
            for before, repo in zip(service.repositories, replacement.repositories, strict=True):
                mutable = {"agent", "polling"}
                if (before.environment != repo.environment or
                        {k: v for k, v in before.raw.items() if k not in mutable} !=
                        {k: v for k, v in repo.raw.items() if k not in mutable}):
                    raise ValueError("Changing tracker, execution transport or workspace bindings requires a restart")
                for key in ("backend", "goal_mode", "run_journal_dir"):
                    if before.raw.get("agent", {}).get(key) != repo.raw.get("agent", {}).get(key):
                        raise ValueError("Changing execution ownership requires a restart")
                updates.append((before, repo, runtime.executors[before.name]))
            for before, repo, worker in updates:
                worker.prompt, worker.raw = repo.prompt, repo.raw
                before.prompt, before.raw = repo.prompt, repo.raw
                runtime.capacity[repo.name] = repo.raw.get("agent", {}).get("max_concurrent_agents", 10)
                before.platform.policy.budget_ms = repo.platform.policy.budget_ms
                if hasattr(before.platform, "interval"):
                    before.platform.interval = repo.platform.interval
                runtime.health[repo.name].pop("configuration_error", None)
        except Exception as exc:
            for row in runtime.health.values():
                row["configuration_error"] = str(exc)
            log.warning("configuration.rejected", error=str(exc))
        finally:
            if replacement:
                await replacement.close()


async def run(args):
    service = await Service(Path(args.workflow_path), args.state_dir).load(ingress_only=bool(args.ingress_route))
    if args.preflight:
        try:
            print(json.dumps(await service.preflight(args.issue), ensure_ascii=False, indent=2))
        finally:
            await service.close()
        return
    if args.ingress_route:
        await serve_ingress(args, service)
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
    monitors = [asyncio.create_task(reconfigure(service, runtime))]
    if args.drain_file:
        monitors.append(asyncio.create_task(watch_drain(runtime, args.drain_file)))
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
        for monitor in monitors:
            monitor.cancel()
        await asyncio.gather(*monitors, *tasks, return_exceptions=True)
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


async def serve_ingress(args, service):
    from symphony.ingress import Ingress
    stop = asyncio.Event()
    try:
        if not 1024 <= args.port <= 65535:
            raise ValueError("Ingress requires a valid unprivileged port")
        ingress = Ingress(service.state / "ingress", args.ingress_route,
                          {repo.name: repo.platform for repo in service.repositories}, args.port, args.ingress_max_retries)
        http = uvicorn.Server(uvicorn.Config(ingress.app(), host="127.0.0.1", port=args.port,
                                            log_level="warning", access_log=False))
        worker = asyncio.create_task(ingress.run(stop))
        listener = asyncio.create_task(http.serve())
        try:
            done, _ = await asyncio.wait((worker, listener), return_when=asyncio.FIRST_COMPLETED)
            for job in done:
                job.result()
        finally:
            stop.set()
            ingress.wake.set()
            http.should_exit = True
            await asyncio.gather(worker, listener, return_exceptions=True)
    finally:
        await service.close()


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
