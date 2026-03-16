"""FastAPI HTTP server for dashboard and REST API."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

import jinja2

from symphony.logging_ import get_logger

log = get_logger(__name__)

_TEMPLATES_DIR = Path(__file__).parent / "templates"


def create_app(orchestrator) -> FastAPI:
    """Create the FastAPI application."""

    app = FastAPI(title="Symphony", version="0.1.0")
    jinja_env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(_TEMPLATES_DIR)),
        autoescape=True,
    )

    @app.get("/", response_class=HTMLResponse)
    async def dashboard():
        try:
            tmpl = jinja_env.get_template("dashboard.html")
            state = orchestrator.snapshot()
            return HTMLResponse(tmpl.render(state=state))
        except Exception as e:
            log.error("dashboard.render_failed", error=str(e))
            return HTMLResponse("<h1>Dashboard Error</h1>", status_code=500)

    @app.get("/api/v1/state")
    async def get_state():
        return orchestrator.snapshot()

    @app.api_route("/api/v1/state", methods=["POST", "PUT", "DELETE", "PATCH"])
    async def state_method_not_allowed():
        return JSONResponse(
            status_code=405,
            content={"error": {"code": "method_not_allowed", "message": "Use GET"}},
        )

    @app.get("/api/v1/{issue_identifier}")
    async def get_issue(issue_identifier: str):
        detail = orchestrator.get_issue_detail(issue_identifier)
        if detail is None:
            return JSONResponse(
                status_code=404,
                content={"error": {"code": "issue_not_found", "message": f"Issue {issue_identifier} not found"}},
            )
        return detail

    @app.post("/api/v1/refresh")
    async def refresh():
        orchestrator.trigger_refresh()
        return JSONResponse(
            status_code=202,
            content={
                "queued": True,
                "coalesced": False,
                "requested_at": datetime.now(timezone.utc).isoformat(),
                "operations": ["poll", "reconcile"],
            },
        )

    return app
