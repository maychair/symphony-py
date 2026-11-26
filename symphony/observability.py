"""Read-only taskboard and authenticated, durable webhook ingress."""
from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime
from html import escape

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from symphony.domain import Phase, TaskKind


def error(status, code):
    return JSONResponse({"error": {"code": code, "message": code.replace("_", " ")}}, status_code=status)


def projection(task):
    obs = task.observation
    if task.phase in {Phase.COMPLETED, Phase.CANCELLED} and (task.ref.kind != TaskKind.WORK or obs.closed_at):
        return "ended", "Done"
    if task.phase == Phase.RUNNING:
        return "running", "In Progress"
    if task.phase in {Phase.AWAITING_ACCEPTANCE, Phase.FINALIZING}:
        return "review", "Human Review"
    if task.phase in {Phase.FAILED, Phase.WAITING_INPUT, Phase.WAITING_CONDITION} or obs.closed_at:
        return "waiting", "Human Review"
    return "ready", "Todo"


def card(task):
    obs = task.observation
    logical, column = projection(task)
    next_action = (task.question or {}).get("message") or task.last_error
    if not next_action:
        next_action = next((r.message for r in task.restrictions.values() if r.message), "")
    if not next_action and logical == "waiting" and obs.closed_at:
        next_action = "核对当前 Issue 的约定、交付清单和验收决定。"
    if not next_action and task.phase == Phase.AWAITING_ACCEPTANCE:
        next_action = "核对当前版本的交付清单，记录验收或返工决定。"
    research = bool(task.agreement and task.agreement.type == "research")
    stages = {"execution_admitted": "passed" if task.attempt else "not_verified",
              "mr_publication": "not_applicable" if research else "passed" if any(
                  a.kind == "mr" and a.version == obs.versions.get(a.url) for a in task.manifest) else "not_verified",
              "review_handoff": "not_applicable" if research else "passed" if (task.question or {}).get("kind") == "review" else "not_verified",
              "native_execution_stopped": "passed" if task.attempt and task.attempt.stop_evidence else "not_verified",
              "business_validation": "see_issue_evidence" if research else "see_manifest_evidence" if task.agreement
                                     and task.agreement.type == "mixed" else "see_mr_evidence",
              "error": task.last_error or None}
    return {"key": task.ref.key, "source": task.ref.source.model_dump(), "task_kind": task.ref.kind,
            "identifier": task.ref.source.key, "project_id": task.ref.source.platform_id, "title": obs.title,
            "url": obs.url, "phase": task.phase, "state": logical, "column": column, "next_action": next_action,
            "version": task.version, "round": task.generation, "review_url": task.review_url,
            "head": obs.review_inputs.get("head"), "used_ms": task.used_ms, "budget_ms": task.budget_ms,
            "attempt": task.attempt.model_dump() if task.attempt else None, "cleanup_confirmed": task.cleanup_done,
            "closure": obs.closed_at, "manifest": task.manifest_ref, "accepted": task.accepted_ref,
            "stage_results": stages, "restrictions": {k: v.model_dump() for k, v in task.restrictions.items()}}


class Views:
    def __init__(self, runtime):
        self.runtime = runtime

    def members(self, owner=None):
        cards = []
        for task in self.runtime.journal.list_tasks(owner):
            obs = task.observation
            if not obs:
                continue
            policy = self.runtime.registry.for_task(task.ref).policy
            if task.ref.kind == TaskKind.WORK:
                owner_matches = not policy.assignee or obs.assignees == [policy.assignee] or obs.source_data.get("owner_login") == policy.assignee
                if not obs.board_member or len(obs.assignees) != 1 or not owner_matches:
                    continue
            elif task.ref.kind == TaskKind.REVIEW and not task.started and not obs.assigned_review and not obs.marked_comments:
                continue
            cards.append(card(task))
        return cards

    def snapshot(self, owner=None):
        tasks = self.runtime.journal.list_tasks(owner)
        working = [card(t) for t in tasks if t.attempt and not t.stopped and t.observation]
        totals = {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0}
        latest = {}
        for row in self.runtime.journal.lookup("SELECT h.body FROM history h JOIN tasks t ON t.key=h.task "
                "WHERE json_extract(h.body,'$.attempt.tokens') IS NOT NULL AND (? IS NULL OR t.platform=?) ORDER BY h.version", (owner, owner)):
            att = json.loads(row[0])["attempt"]
            key = (att["backend"], att["host"], att["thread"] or att["id"])
            latest[key] = att["tokens"]
        for used in latest.values():
            for key in totals:
                totals[key] += used.get(key, 0)
        return {"generated_at": datetime.now(UTC).isoformat(), "build": self.runtime.build,
                "repositories": [{"id": k, "listener": v, "capacity": self.runtime.capacity[k]}
                                 for k, v in self.runtime.health.items() if not owner or k == owner],
                "counts": {"running": len(working), "retrying": sum(t.failures == 1 and t.phase == Phase.READY for t in tasks)},
                "running": working, "queues": self.runtime.journal.counts(owner),
                "codex_totals": {"input_tokens": totals["inputTokens"], "output_tokens": totals["outputTokens"],
                                 "total_tokens": totals["totalTokens"], "seconds_running": sum(t.used_ms for t in tasks) / 1000},
                "draining": self.runtime.draining, "shadow": self.runtime.shadow}

    def find(self, identifier, owner=None, kind=None):
        matches = []
        for task in self.runtime.journal.list_tasks(owner):
            ref = task.ref
            if task.observation and (not kind or ref.kind == kind) and identifier in {
                ref.key, ref.source.key, f"{ref.source.platform_id}#{ref.source.key}", f"{ref.source.platform_id}-#{ref.source.key}",
            }:
                matches.append(task)
        return matches[0] if len(matches) == 1 else None


def task_app(runtime, operator_token=""):
    app = FastAPI(title="Symphony")
    views = Views(runtime)
    def html(content):
        return HTMLResponse('<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" '
            'content="width=device-width, initial-scale=1"><title>Symphony</title><style>'
            'body{font:16px/1.5 system-ui;margin:2rem;color:#243042;background:#f7f8fa}main{display:grid;'
            'grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:1rem}article,pre{background:white;'
            'padding:1rem;overflow:auto}h2{font-size:1rem}a{color:#155d82}small{display:block}</style>' + content + '</html>')

    @app.get("/")
    async def board_html():
        cards = views.members()
        columns = []
        for col in ("Todo", "In Progress", "Human Review", "Done"):
            items = []
            for c in cards:
                if c["column"] == col:
                    items.append('<article><small>' + escape(c["project_id"]) + " · " + escape(c["identifier"]) +
                                 '</small><a href="' + escape(c["url"], quote=True) + '">' + escape(c["title"]) +
                                 '</a><p>' + escape(c["next_action"]) + '</p></article>')
            columns.append("<section><h2>" + col + "</h2>" + "".join(items) + "</section>")
        return html('<header><h1>Symphony</h1><a href="/runtime">运行状态</a></header><main>' + "".join(columns) + "</main>")

    @app.get("/runtime")
    async def runtime_html():
        return html('<header><h1>运行状态</h1><a href="/">任务看板</a></header><pre>' +
                    escape(json.dumps(views.snapshot(), indent=2, ensure_ascii=False)) + "</pre>")

    @app.get("/api/v1/state")
    async def state(repository: str | None = None):
        if repository is not None and repository not in runtime.registry.platforms:
            return error(404, "project_not_found")
        return views.snapshot(repository)

    @app.get("/api/v1/taskboard")
    async def board():
        return {"projects": list(runtime.registry.platforms), "issues": views.members()}

    @app.get("/api/v1/taskboard/projects/{project_id}")
    async def project(project_id: str):
        if project_id not in runtime.registry.platforms:
            return error(404, "project_not_found")
        return {"id": project_id, "issues": views.members(project_id)}

    @app.get("/api/v1/taskboard/issues/{project_id}/{identifier}")
    async def issue(project_id: str, identifier: str):
        task = views.find(identifier, project_id, TaskKind.WORK)
        return card(task) if task else error(404, "issue_not_found")

    @app.post("/api/v1/taskboard/issues")
    @app.post("/api/v1/taskboard/issues/{project_id}/{identifier}/comments")
    @app.post("/api/v1/taskboard/issues/{project_id}/{identifier}/actions/{action}")
    async def board_write(request: Request):
        token = request.headers.get("x-symphony-taskboard-token", "")
        if not operator_token or not hmac.compare_digest(token.encode(), operator_token.encode()):
            return error(401, "operator_token_required")
        return error(410, "taskboard_read_only")

    @app.post("/api/v1/webhooks/{provider}", status_code=202)
    async def webhook(provider: str, request: Request):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 4_194_304:
                return error(413, "payload_too_large")
        try:
            payload = json.loads(body)
            if not isinstance(payload, dict):
                raise ValueError
        except (ValueError, RecursionError):
            return error(400, "invalid_event")
        lab = provider == "gitlab"
        if provider not in {"gitlab", "github"}:
            return error(404, "unknown_provider")
        event = request.headers.get("x-gitlab-event" if lab else "x-github-event", "")
        project = payload.get("project" if lab else "repository") or {}
        if not isinstance(project, dict):
            return error(400, "invalid_repository")
        for platform in runtime.registry.platforms.values():
            if getattr(platform, "provider", None) != provider or platform.scope != str(project.get("id")):
                continue
            if not platform.event_driven or not platform.secret:
                return error(403, "events_not_enabled")
            presented = request.headers.get("x-gitlab-token" if lab else "x-hub-signature-256", "")
            expected = platform.secret if lab else "sha256=" + hmac.new(platform.secret.encode(), body, hashlib.sha256).hexdigest()
            if not hmac.compare_digest(expected.encode(), presented.encode()):
                return error(403, "event_authentication_failed")
            try:
                refs = platform.hint(payload, event)
            except (KeyError, ValueError, TypeError):
                return error(400, "invalid_native_reference")
            if not refs:
                return {"accepted": False, "ignored": True}
            delivery = request.headers.get("x-gitlab-event-uuid" if lab else "x-github-delivery", "")
            runtime.notify(platform.platform_id, refs, delivery)
            return {"accepted": True, "repository": platform.platform_id, "targets": [r.model_dump() for r in refs]}
        return error(403, "repository_not_registered")

    @app.post("/api/v1/refresh", status_code=202)
    async def refresh(repository: str | None = None):
        if repository and repository not in runtime.registry.platforms:
            return error(404, "project_not_found")
        targets = [runtime.registry.platforms[repository]] if repository else runtime.registry.platforms.values()
        for p in targets:
            if hasattr(p, "refresh"):
                p.refresh.set()
        return {"queued": True}

    @app.get("/api/v1/runs/{identifier}")
    @app.get("/api/v1/{identifier}")
    async def detail(identifier: str, repository: str | None = None):
        task = views.find(identifier, repository)
        if not task:
            return error(404, "issue_not_found")
        history = runtime.journal.lookup("SELECT version,at,event_id FROM history WHERE task=? ORDER BY version", (task.ref.key,))
        legacy = runtime.journal.lookup("SELECT source,version,body FROM legacy WHERE task=?", (task.ref.key,))
        return {**card(task), "history": [dict(h) for h in history],
                "legacy": [{"source": row[0], "version": row[1], "facts": json.loads(row[2])} for row in legacy]}
    return app
