"""Receive authenticated GitLab and GitHub deliveries for the scheduler."""
from __future__ import annotations

import hashlib
import hmac
import json

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


class WebhookError(ValueError):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status


async def verify_webhook(platforms, provider, request):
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
        return platform, refs, delivery, merged
    raise WebhookError(403, "repository_not_registered")


def webhook_app(runtime):
    app = FastAPI(title="Symphony")

    @app.post("/api/v1/webhooks/{provider}", status_code=202)
    async def webhook(provider: str, request: Request):
        try:
            platform, refs, delivery, merged = await verify_webhook(runtime.registry.platforms, provider, request)
        except WebhookError as exc:
            code = str(exc)
            return JSONResponse({"error": {"code": code, "message": code.replace("_", " ")}}, status_code=exc.status)
        if not refs:
            return {"accepted": False, "ignored": True}
        runtime.notify(platform.platform_id, refs, delivery, merged=merged)
        return {"accepted": True, "repository": platform.platform_id, "targets": [r.model_dump() for r in refs]}

    return app
