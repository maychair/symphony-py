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


class AmbiguousReference(ValueError):
    pass


class WebhookError(ValueError):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status


async def verified_delivery(platforms, provider, request):
    lab = provider == "gitlab"
    if provider not in {"gitlab", "github"}:
        raise WebhookError(404, "unknown_provider")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 4_194_304:
            raise WebhookError(413, "payload_too_large")
    try:
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise ValueError
    except (ValueError, RecursionError) as exc:
        raise WebhookError(400, "invalid_event") from exc
    event = request.headers.get("x-gitlab-event" if lab else "x-github-event", "")
    project = payload.get("project" if lab else "repository") or {}
    if not isinstance(project, dict):
        raise WebhookError(400, "invalid_repository")
    for platform in platforms.values():
        if getattr(platform, "provider", None) != provider or platform.scope != str(project.get("id")):
            continue
        if not platform.event_driven or not platform.secret:
            raise WebhookError(403, "events_not_enabled")
        presented = request.headers.get("x-gitlab-token" if lab else "x-hub-signature-256", "")
        expected = platform.secret if lab else "sha256=" + hmac.new(platform.secret.encode(), body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected.encode(), presented.encode()):
            raise WebhookError(403, "event_authentication_failed")
        try:
            refs = platform.hint(payload, event)
        except (AttributeError, KeyError, ValueError, TypeError) as exc:
            raise WebhookError(400, "invalid_native_reference") from exc
        delivery = request.headers.get("x-gitlab-event-uuid" if lab else "x-github-delivery", "")
        if lab and not delivery:
            delivery = request.headers.get("idempotency-key", "")
        attrs = payload.get("object_attributes") or {}
        if lab:
            merged = (isinstance(attrs, dict) and event == "Merge Request Hook"
                      and payload.get("object_kind") == "merge_request"
                      and attrs.get("action") == "merge" and attrs.get("state") == "merged")
        else:
            pull = payload.get("pull_request")
            merged = (event == "pull_request" and payload.get("action") == "closed"
                      and isinstance(pull, dict) and pull.get("merged") is True)
        return platform, refs, delivery, event, bytes(body), merged
    raise WebhookError(403, "repository_not_registered")


def workflow_capability():
    layers = (
        ("domain_contract", "领域契约", (("human_decision", 1), ("plan_contract", 1), ("plan_contract", 2))),
        ("provider_discovery", "Provider 与发现", (("work_ref", 1),)),
        ("parent_child_coordination", "父子协调", (("plan_manifest", 2),)),
        ("verification_delivery", "验证与交付", (("task_workflow", 2),)),
        ("review_loop", "Review 闭环", (("review_finding", 1), ("review_lane", 4), ("review_workflow", 4))),
        ("projection_closure", "投影与收尾", (("closure_fence", 1), ("taskboard_projection", 1))),
        ("deployment", "部署", (("workflow_capability", 2),)),
    )
    return {"version": 2, "layers": [
        {"id": ident, "name": name, "capabilities": [
            {"name": protocol, "version": version, "required": True,
             "minimum_version": 1 if protocol == "plan_contract" else version}
            for protocol, version in protocols]}
        for ident, name, protocols in layers],
        "migration": {"status": "manual_verification_required", "automatic": False,
                      "review_lane": {"from": 3, "to": 4, "status": "fresh_state_required"},
                      "upgrade": ["Drain execution and verify ownership before transferring webhook delivery."],
                      "rollback": ["Drain Python, then restore the former executable and its original journal."]}}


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


def card(task, *, workspace_migration=""):
    obs = task.observation
    logical, column = projection(task)
    next_action = (task.question or {}).get("message") or task.last_error
    if workspace_migration:
        logical, column, next_action = "waiting", "Human Review", workspace_migration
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
            "head": (task.attempt.review_inputs if task.attempt and task.attempt.review_inputs else obs.review_inputs).get("head"),
            "conclusion": (task.review_result or {}).get("status"), "used_ms": task.used_ms, "budget_ms": task.budget_ms,
            "attempt": task.attempt.model_dump() if task.attempt else None, "cleanup_confirmed": task.cleanup_done,
            "closure": obs.closed_at, "manifest": task.manifest_ref, "accepted": task.accepted_ref,
            "stage_results": stages, "restrictions": {k: v.model_dump() for k, v in task.restrictions.items()}}


def issue_identifier(task):
    source, url = task.ref.source, task.observation.url
    if source.kind == "issue":
        if "/-/issues/" in url:
            return "GL-" + source.key
        if "/issues/" in url:
            return "GH-" + source.key
    return source.key


def runtime_entry(task, *, workspace_migration=""):
    attempt = task.attempt
    return {**card(task, workspace_migration=workspace_migration),
            "issue_id": task.ref.source.key, "issue_identifier": issue_identifier(task),
            "issue_url": task.observation.url,
            "worker_host": attempt.host if attempt else None, "workspace_path": attempt.workspace if attempt else None,
            "session_id": (attempt.thread or None) if attempt else None,
            "error": workspace_migration or task.last_error or None}


class Views:
    def __init__(self, runtime):
        self.runtime = runtime

    def card(self, task):
        result = card(task, workspace_migration=self.runtime.workspace_migration(task))
        if task.ref.kind != TaskKind.REVIEW:
            return result
        rounds = {}
        for row in self.runtime.journal.lookup("SELECT body FROM legacy WHERE task=? ORDER BY rowid", (task.ref.key,)):
            retained = json.loads(row["body"])
            number = retained.get("round")
            if number:
                rounds[number] = {"round": number, "head": retained.get("head"),
                                  "conclusion": retained.get("conclusion"), "url": None}
        rows = self.runtime.journal.lookup(
            "SELECT json_extract(body,'$.generation') AS round, json_extract(body,'$.attempt.review_inputs.head') AS fixed,"
            "json_extract(body,'$.observation.review_inputs.head') AS head, json_extract(body,'$.review_result.status') AS verdict,"
            "json_extract(body,'$.review_url') AS url, json_extract(body,'$.last_error') AS error FROM history "
            "WHERE task=? AND json_extract(body,'$.generation') > 0 ORDER BY version", (task.ref.key,))
        for row in rows:
            entry = rounds.setdefault(row["round"], {"round": row["round"], "head": None,
                                                     "conclusion": None, "url": None})
            entry["head"] = row["fixed"] or entry["head"] or row["head"]
            if row["verdict"] or row["error"]:
                entry["conclusion"] = row["verdict"] or "failed"
            if row["url"]:
                entry["url"] = row["url"]
        result["review_history"] = [rounds[n] for n in sorted(rounds)]
        if task.generation in rounds:
            result["head"] = rounds[task.generation]["head"]
            result["conclusion"] = result["conclusion"] or rounds[task.generation]["conclusion"]
        return result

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
            cards.append(self.card(task))
        return cards

    def snapshot(self, owner=None):
        tasks = self.runtime.journal.list_tasks(owner)
        visible = [t for t in tasks if t.observation]
        migrations = {t.ref.key: reason for t in visible if (reason := self.runtime.workspace_migration(t))}
        working = [runtime_entry(t) for t in visible if not t.stopped]
        retrying = [{**runtime_entry(t), "attempt": t.failures,
                     "due_at": datetime.fromtimestamp(t.retry_at / 1000, UTC).isoformat() if t.retry_at else None}
                    for t in visible if t.stopped and t.failures == 1 and t.ref.key not in migrations
                    and t.phase in {Phase.READY, Phase.WAITING_CONDITION} and t.retry_at]
        blocked = [runtime_entry(t) for t in visible if t.started and t.stopped
                   and (t.incident or t.question or t.restrictions) and t.phase in {Phase.WAITING_INPUT, Phase.FAILED}]
        blocked.extend(runtime_entry(t, workspace_migration=migrations[t.ref.key])
                       for t in visible if t.ref.key in migrations)
        totals = {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0}
        latest = {}
        for row in self.runtime.journal.lookup("SELECT h.body FROM history h JOIN tasks t ON t.key=h.task "
                "WHERE json_extract(h.body,'$.attempt.tokens') IS NOT NULL AND (? IS NULL OR t.platform=?) ORDER BY h.version", (owner, owner)):
            att = json.loads(row[0])["attempt"]
            # Older OMP snapshots may have acquired a false default while being saved again.
            per_attempt = att["backend"] == "omp" or att.get("attempt_token_counts", False)
            session = att["id"] if per_attempt else att["thread"] or att["id"]
            key = (att["backend"], att["host"], session)
            counters = latest.setdefault(key, {})
            for name, count in att["tokens"].items():
                counters[name] = max(counters.get(name, 0), count)
        for used in latest.values():
            used.setdefault("totalTokens", used.get("inputTokens", 0) + used.get("outputTokens", 0))
            for key in totals:
                totals[key] += used.get(key, 0)
        platforms = {k: p for k, p in self.runtime.registry.platforms.items() if not owner or k == owner}
        listeners = {}
        for name, platform in platforms.items():
            health = self.runtime.health[name]
            source = health.get("source")
            review = platform.policy.review_enabled
            status = ("disabled" if not review else "degraded" if health.get("identity")
                      else source if source in {"starting", "listening"} else "degraded")
            listeners[name] = {"health": status, "disabled": not review,
                               "discovery": "webhook" if getattr(platform, "event_driven", False) else "native_scan"}
        backends = {p.policy.backend for p in platforms.values()}
        limits = {name: self.runtime.health[name].get("rate_limits") for name in platforms}
        return {"generated_at": datetime.now(UTC).isoformat(), "build": self.runtime.build,
                "backend": next(iter(backends)) if len(backends) == 1 else "mixed",
                "workflow_capability": workflow_capability(), "rate_limits": limits.get(owner) if owner else limits,
                "review_lane_listener": listeners.get(owner, {"health": "disabled"}),
                "repositories": list(platforms),
                "repository_status": [{"id": name, "listener": self.runtime.health[name],
                                       "review": listeners[name], "capacity": self.runtime.capacity[name]}
                                      for name in platforms],
                "counts": {"running": len(working), "retrying": len(retrying), "blocked": len(blocked)},
                "running": working, "retrying": retrying, "blocked": blocked,
                "queues": self.runtime.journal.counts(owner),
                "codex_totals": {"input_tokens": totals["inputTokens"], "output_tokens": totals["outputTokens"],
                                 "total_tokens": totals["totalTokens"], "seconds_running": sum(t.used_ms for t in tasks) / 1000},
                "draining": self.runtime.draining, "shadow": self.runtime.shadow}

    def find(self, identifier, owner=None, kind=None):
        matches = []
        prefix = identifier[:1]
        if prefix in ("#", "!"):
            identifier = identifier[1:]
        for task in self.runtime.journal.list_tasks(owner):
            ref = task.ref
            if (prefix == "#" and ref.source.kind != "issue") or (prefix == "!" and ref.kind != TaskKind.REVIEW):
                continue
            if task.observation and (not kind or kind in {ref.kind, ref.source.kind}) and identifier in {
                ref.key, ref.source.key, f"{ref.source.platform_id}#{ref.source.key}", f"{ref.source.platform_id}-#{ref.source.key}",
                issue_identifier(task),
            }:
                matches.append(task)
        if len(matches) > 1:
            raise AmbiguousReference(identifier)
        return matches[0] if matches else None


def task_app(runtime, operator_token=""):
    app = FastAPI(title="Symphony")
    views = Views(runtime)
    @app.exception_handler(AmbiguousReference)
    async def ambiguous(request, exc):
        return error(409, "ambiguous_reference")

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
                    review = ""
                    if c["task_kind"] == TaskKind.REVIEW:
                        lines = []
                        for row in c["review_history"]:
                            label = f"第 {row['round']} 轮 · {row['head'] or ''} · {row['conclusion'] or '进行中'}"
                            link = ' <a href="' + escape(row["url"], quote=True) + '">评论</a>' if row["url"] else ""
                            lines.append("<li>" + escape(label) + link + "</li>")
                        review = "<p>自动 Review · " + escape(c["head"] or "") + "</p><ul>" + "".join(lines) + "</ul>"
                        if c["review_url"] and not any(r["url"] == c["review_url"] for r in c["review_history"]):
                            review += '<a href="' + escape(c["review_url"], quote=True) + '">审查评论</a>'
                    items.append('<article><small>' + escape(c["project_id"]) + " · " + escape(c["identifier"]) +
                                 '</small><a href="' + escape(c["url"], quote=True) + '">' + escape(c["title"]) +
                                 '</a><p>' + escape(c["next_action"]) + '</p>' + review + '</article>')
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
    async def issue(project_id: str, identifier: str, kind: str | None = None):
        task = views.find(identifier, project_id, kind)
        return views.card(task) if task else error(404, "issue_not_found")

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
        try:
            platform, refs, delivery, _, _, merged = await verified_delivery(runtime.registry.platforms, provider, request)
        except WebhookError as exc:
            return error(exc.status, str(exc))
        if not refs:
            return {"accepted": False, "ignored": True}
        runtime.notify(platform.platform_id, refs, delivery, merged=merged)
        return {"accepted": True, "repository": platform.platform_id, "targets": [r.model_dump() for r in refs]}

    @app.post("/api/v1/refresh", status_code=202)
    async def refresh(repository: str | None = None):
        if repository and repository not in runtime.registry.platforms:
            return error(404, "project_not_found")
        targets = [runtime.registry.platforms[repository]] if repository else runtime.registry.platforms.values()
        signals = [p.refresh for p in targets if hasattr(p, "refresh")]
        coalesced = bool(signals) and all(signal.is_set() for signal in signals)
        for signal in signals:
            signal.set()
        return {"queued": True, "coalesced": coalesced, "requested_at": datetime.now(UTC).isoformat(),
                "operations": ["poll", "reconcile"]}

    @app.get("/api/v1/runs/{identifier}")
    @app.get("/api/v1/{identifier}")
    async def detail(identifier: str, repository: str | None = None, kind: str | None = None):
        task = views.find(identifier, repository, kind)
        if not task:
            return error(404, "issue_not_found")
        history = runtime.journal.lookup("SELECT version,at,event_id FROM history WHERE task=? ORDER BY version", (task.ref.key,))
        legacy = runtime.journal.lookup("SELECT source,version,body FROM legacy WHERE task=?", (task.ref.key,))
        return {**views.card(task), "history": [dict(h) for h in history],
                "legacy": [{"source": row[0], "version": row[1], "facts": json.loads(row[2])} for row in legacy]}
    return app
