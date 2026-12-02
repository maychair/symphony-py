"""Durable webhook ingress for handing execution between service versions."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import re
import sqlite3
import time
from contextlib import closing
from uuid import uuid4

import httpx
from fastapi import FastAPI, Request

from symphony.observability import WebhookError, error, verified_delivery


class Ingress:
    def __init__(self, directory, route, platforms, port, max_retries=3):
        if max_retries < 0:
            raise ValueError("Ingress max retries must be nonnegative")
        self.max_retries = max_retries
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path = directory / "deliveries.sqlite3"
        self.route, self.platforms, self.port = route, platforms, port
        self.in_flight = None
        self.last_error = None
        self.wake = asyncio.Event()
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS delivery(
                seq INTEGER PRIMARY KEY, repository TEXT NOT NULL, provider TEXT NOT NULL, id TEXT NOT NULL,
                event TEXT NOT NULL, body BLOB, destination INTEGER,
                UNIQUE(repository, id))""")

            columns = {row[1] for row in db.execute("PRAGMA table_info(delivery)").fetchall()}
            if "attempts" not in columns:
                db.execute("ALTER TABLE delivery ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
            if "next_attempt" not in columns:
                db.execute("ALTER TABLE delivery ADD COLUMN next_attempt REAL NOT NULL DEFAULT 0")

    def connect(self):
        return sqlite3.connect(self.path)

    def destination(self):
        try:
            raw = self.route.read_text().strip()
        except FileNotFoundError:
            return None
        if raw == "hold":
            return None
        if not re.fullmatch(r"[1-9][0-9]{0,4}", raw) or not 1024 <= int(raw) <= 65535 or int(raw) == self.port:
            raise ValueError("Ingress route must contain hold or a different loopback service port")
        return int(raw)

    def accept(self, platform, provider, ident, event, body):
        with closing(self.connect()) as db, db:
            db.execute("INSERT OR IGNORE INTO delivery(repository,provider,id,event,body,next_attempt) VALUES(?,?,?,?,?,?)",
                       (platform.platform_id, provider, ident, event, body, time.time()))
        self.wake.set()

    def pending(self):
        with closing(self.connect()) as db:
            return db.execute("SELECT seq,repository,provider,id,event,body FROM delivery "
                              "WHERE destination IS NULL AND attempts <= ? AND next_attempt <= ? "
                              "ORDER BY next_attempt, seq LIMIT 1", (self.max_retries, time.time())).fetchone()

    async def run(self, stop):
        from symphony.runtime import own_journal
        with own_journal(self.path):
            async with httpx.AsyncClient(timeout=8, follow_redirects=False, trust_env=False) as client:
                while not stop.is_set():
                    self.wake.clear()
                    try:
                        port = self.destination()
                        row = self.pending() if port is not None else None
                        if row:
                            await self.forward(client, port, row)
                            self.last_error = None
                            continue
                    except (httpx.HTTPError, OSError, ValueError) as exc:
                        self.last_error = type(exc).__name__ + ": " + str(exc)
                    finally:
                        self.in_flight = None
                    try:
                        await asyncio.wait_for(self.wake.wait(), 0.5)
                    except TimeoutError:
                        pass

    async def forward(self, client, port, row):
        seq, repository, provider, ident, event, body = row
        if self.destination() != port:
            return
        # Reserve the attempt before I/O so a restart cannot reset the retry budget.
        with closing(self.connect()) as db, db:
            reserved = db.execute(
                "UPDATE delivery SET attempts=attempts+1, next_attempt=? "
                "WHERE seq=? AND destination IS NULL AND attempts <= ? AND next_attempt <= ?",
                (time.time() + 0.5, seq, self.max_retries, time.time()))
            if not reserved.rowcount:
                return
        platform = self.platforms.get(repository)
        if not platform or platform.provider != provider or not platform.event_driven or not platform.secret:
            raise ValueError(f"Ingress destination configuration lost repository {repository}")
        self.in_flight = seq
        headers = {"Content-Type": "application/json"}
        if provider == "gitlab":
            headers.update({"X-GitLab-Event": event, "X-GitLab-Event-UUID": ident, "Idempotency-Key": ident,
                            "X-GitLab-Token": platform.secret})
        else:
            signature = hmac.new(platform.secret.encode(), body, hashlib.sha256).hexdigest()
            headers.update({"X-GitHub-Event": event, "X-GitHub-Delivery": ident,
                            "X-Hub-Signature-256": "sha256=" + signature})
        response = await client.post(f"http://127.0.0.1:{port}/api/v1/webhooks/{provider}", headers=headers, content=body)
        response.raise_for_status()
        try:
            acknowledgment = response.json()
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"Webhook destination gave an invalid acknowledgment for {repository}") from exc
        if (not isinstance(acknowledgment, dict) or acknowledgment.get("accepted") is not True
                or acknowledgment.get("repository", repository) != repository):
            raise ValueError(f"Webhook destination did not acknowledge delivery for {repository}")
        with closing(self.connect()) as db, db:
            db.execute("UPDATE delivery SET destination=?,body=NULL WHERE seq=? AND destination IS NULL", (port, seq))

    def app(self):
        app = FastAPI(title="Symphony webhook ingress")

        @app.post("/api/v1/webhooks/{provider}", status_code=202)
        async def webhook(provider: str, request: Request):
            try:
                platform, refs, ident, event, body, _ = await verified_delivery(self.platforms, provider, request)
            except WebhookError as exc:
                return error(exc.status, str(exc))
            if not refs:
                return {"accepted": False, "ignored": True}
            if ident and not re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", ident):
                return error(400, "invalid_delivery_id")
            self.accept(platform, provider, ident or str(uuid4()), event, body)
            return {"accepted": True, "durable": True, "repository": platform.platform_id}

        @app.get("/api/v1/ingress")
        async def status():
            with closing(self.connect()) as db:
                pending, high, delivered, exhausted = db.execute(
                    "SELECT count(*)-count(destination),coalesce(max(seq),0),"
                    "coalesce(max(CASE WHEN destination IS NOT NULL THEN seq END),0),"
                    "count(CASE WHEN destination IS NULL AND attempts > ? AND seq != ? THEN 1 END) "
                    "FROM delivery", (self.max_retries, self.in_flight or 0)).fetchone()
            try:
                port = self.destination()
            except (ValueError, OSError):
                port = None
            return {"destination": port, "in_flight": self.in_flight, "pending": pending,
                    "exhausted": exhausted, "received": high, "delivered": delivered, "last_error": self.last_error}

        return app
