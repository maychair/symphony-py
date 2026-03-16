"""CLI entry point for Symphony."""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from pathlib import Path

from symphony.config import ServiceConfig
from symphony.errors import ConfigError, SymphonyError, WorkflowError
from symphony.logging_ import configure_logging, get_logger
from symphony.orchestrator import Orchestrator
from symphony.server import create_app
from symphony.tracker.gitlab import GitLabClient
from symphony.workflow import WorkflowLoader
from symphony.workspace import WorkspaceManager

log = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        prog="symphony",
        description="GitLab-based coding agent orchestrator",
    )
    parser.add_argument(
        "workflow_path",
        nargs="?",
        default="./WORKFLOW.md",
        help="Path to WORKFLOW.md (default: ./WORKFLOW.md)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="HTTP server port (overrides server.port in workflow config)",
    )
    parser.add_argument(
        "--json-log",
        action="store_true",
        default=False,
        help="Use JSON log format instead of console",
    )
    return parser.parse_args(argv)


async def run_all(
    orchestrator: Orchestrator,
    workflow_loader: WorkflowLoader,
    config: ServiceConfig,
    port: int | None,
    http_client: "httpx.AsyncClient | None" = None,
) -> None:
    """Run orchestrator, HTTP server, and file watcher concurrently."""
    tasks: list[asyncio.Task] = []

    # Orchestrator
    tasks.append(asyncio.create_task(orchestrator.start(), name="orchestrator"))

    # Workflow watcher
    def on_reload():
        wf = workflow_loader.effective
        new_config = ServiceConfig.from_raw(wf.config)
        orchestrator.reload_config(new_config, wf.prompt_template)

    tasks.append(asyncio.create_task(workflow_loader.watch(on_reload), name="watcher"))

    # HTTP server
    effective_port = port or config.server.port
    if effective_port is not None:
        import uvicorn
        app = create_app(orchestrator)
        uv_config = uvicorn.Config(
            app, host="127.0.0.1", port=effective_port,
            log_level="warning",
        )
        server = uvicorn.Server(uv_config)
        tasks.append(asyncio.create_task(server.serve(), name="http"))
        log.info("server.started", port=effective_port)

    # Signal handling
    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()

    def handle_signal():
        log.info("signal.received")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_signal)

    # Wait for shutdown signal
    await stop_event.wait()

    # Graceful shutdown
    log.info("shutdown.started")
    await orchestrator.stop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    # Close httpx client
    if http_client:
        await http_client.aclose()
    log.info("shutdown.completed")


def main(argv: list[str] | None = None) -> None:
    """Main entry point."""
    args = parse_args(argv)
    configure_logging(json_format=args.json_log)

    workflow_path = Path(args.workflow_path)
    if not workflow_path.exists():
        print(f"Error: Workflow file not found: {workflow_path}", file=sys.stderr)
        sys.exit(1)

    try:
        loader = WorkflowLoader(workflow_path)
        wf = loader.load()
        config = ServiceConfig.from_raw(wf.config)

        import httpx
        http_client = httpx.AsyncClient()
        tracker = GitLabClient(config.tracker, http_client)
        workspace_mgr = WorkspaceManager(config.workspace, config.hooks)

        orchestrator = Orchestrator(
            config=config,
            tracker=tracker,
            workspace_mgr=workspace_mgr,
            prompt_template=wf.prompt_template,
        )

        asyncio.run(run_all(orchestrator, loader, config, args.port, http_client=http_client))
    except (WorkflowError, ConfigError) as e:
        print(f"Startup error: {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        pass

    sys.exit(0)


if __name__ == "__main__":
    main()
