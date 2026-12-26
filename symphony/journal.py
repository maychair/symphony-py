"""SQLite inbox, task transitions and transactional callback outbox."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Callable, Iterable, Iterator, Sequence

from symphony.domain import (
    EventKind, Invocation, NATIVE_EVENTS, Phase, Receipt, SourceRef, Task, TaskEvent, TaskRef, Transition,
    canonical, digest,
)


_SCHEMA = """
CREATE TABLE IF NOT EXISTS cursors (platform TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS inbox (
    seq INTEGER PRIMARY KEY, task TEXT NOT NULL, event_id TEXT NOT NULL, body TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0, UNIQUE(task,event_id)
);
CREATE INDEX IF NOT EXISTS unconsumed ON inbox(consumed,seq);
CREATE TABLE IF NOT EXISTS tasks (
    key TEXT PRIMARY KEY, platform TEXT NOT NULL, phase TEXT NOT NULL,
    active INTEGER NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS task_scope ON tasks(platform,active);
CREATE TABLE IF NOT EXISTS history (
    task TEXT NOT NULL, version INTEGER NOT NULL, event_id TEXT NOT NULL,
    at INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY(task,version)
);
CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, task TEXT NOT NULL, version INTEGER NOT NULL,
    body TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', tries INTEGER NOT NULL DEFAULT 0,
    due INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '', receipt TEXT
);
CREATE INDEX IF NOT EXISTS due_callbacks ON outbox(status,due,seq);
CREATE TABLE IF NOT EXISTS hints (
    key TEXT PRIMARY KEY, platform TEXT NOT NULL, ref TEXT NOT NULL, generation INTEGER NOT NULL,
    tries INTEGER NOT NULL DEFAULT 0, due INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS deliveries (
    platform TEXT NOT NULL, id TEXT NOT NULL, PRIMARY KEY(platform,id)
);
"""


class Journal:
    def __init__(self, path: Path):
        self.path = path.resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connection()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise ValueError(f"Unsupported task journal schema {version}")
            db.executescript(_SCHEMA)
            db.execute("PRAGMA user_version=1")

    def _connection(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, isolation_level=None, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connection()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def lookup(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        with closing(self._connection()) as db:
            return db.execute(sql, args).fetchall()

    @staticmethod
    def _enqueue(db: sqlite3.Connection, events: Iterable[TaskEvent]) -> None:
        for event in events:
            db.execute(
                "INSERT INTO inbox(task,event_id,body) VALUES(?,?,?) ON CONFLICT(task,event_id) DO NOTHING",
                (event.task.key, event.id, event.model_dump_json()),
            )

    def ingest(self, platform: str, events: Sequence[TaskEvent], cursor: dict | None = None) -> None:
        if any(event.task.source.platform_id != platform for event in events):
            raise ValueError("event outside registered source")
        with self.transaction() as db:
            self._enqueue(db, events)
            if cursor is not None:
                db.execute("INSERT OR REPLACE INTO cursors VALUES(?,?)", (platform, canonical(cursor)))

    def cursor(self, platform: str) -> dict:
        rows = self.lookup("SELECT value FROM cursors WHERE platform=?", (platform,))
        return json.loads(rows[0][0]) if rows else {}

    def get(self, ref: TaskRef) -> Task | None:
        rows = self.lookup("SELECT body FROM tasks WHERE key=?", (ref.key,))
        return Task.model_validate_json(rows[0][0]) if rows else None

    def list_tasks(self, platform: str | None = None) -> list[Task]:
        sql = "SELECT body FROM tasks"
        rows = self.lookup(sql) if platform is None else self.lookup(sql + " WHERE platform=?", (platform,))
        return [Task.model_validate_json(row[0]) for row in rows]

    @staticmethod
    @contextmanager
    def _snapshot(path: Path) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            if db.execute("PRAGMA user_version").fetchone()[0] != 1:
                raise ValueError("Unsupported task journal")
            yield db

    @classmethod
    def snapshots(cls, path: Path) -> list[Task]:
        with cls._snapshot(path) as db:
            return [Task.model_validate_json(row[0]) for row in db.execute("SELECT body FROM tasks ORDER BY key")]

    @classmethod
    def notification_tasks(cls, path: Path, urls: set[str]) -> list[Task]:
        """Read the current tasks for one in-flight batch, without opening a writer."""
        with cls._snapshot(path) as db:
            rows = db.execute(
                "SELECT body FROM tasks WHERE json_extract(body,'$.observation.url') "
                "IN (SELECT value FROM json_each(?))", (json.dumps(sorted(urls)),))
            return [Task.model_validate_json(body) for body, in rows]

    @classmethod
    def obsolete_notifications(cls, path: Path, channel: str, targets: set[str]) -> set[str]:
        """Recognize withdrawn siblings of a batch left in a receiver's queue."""
        prefix = f"notify:{channel}:"
        with cls._snapshot(path) as db:
            rows = db.execute(
                "SELECT id FROM outbox WHERE status='obsolete' AND id IN (SELECT value FROM json_each(?))",
                (json.dumps([prefix + key for key in targets]),))
            return {key.removeprefix(prefix) for key, in rows}

    @classmethod
    def status_snapshot(cls, path: Path) -> tuple[list[Task], dict[str, list[dict[str, str]]], set[str]]:
        with cls._snapshot(path) as db:
            tasks = [Task.model_validate_json(row[0]) for row in db.execute("SELECT body FROM tasks ORDER BY key")]
            actions: dict[str, list[dict[str, str]]] = {}
            for key, name, state in db.execute(
                "SELECT task,json_extract(body,'$.name'),status FROM outbox "
                "WHERE status IN ('pending','sending','uncertain') ORDER BY seq"
            ):
                actions.setdefault(key, []).append({"name": name, "state": state})
            notified = {key.rsplit(":", 1)[-1] for key, in db.execute("SELECT id FROM outbox WHERE id GLOB 'notify:*'")}
            warned = {t.ref.key for t in tasks if t.budget_notice_id in notified}
            return tasks, actions, warned

    def review_requested(self, ref: SourceRef, head: str) -> bool:
        rows = self.lookup("SELECT body FROM tasks WHERE phase=? AND json_array_length(body,'$.manifest') > 0",
                           (Phase.WAITING_CONDITION,))
        return any(Task.model_validate_json(row[0]).review_targets().get(ref) == head for row in rows)

    def ready_tasks(self, platform: str) -> list[Task]:
        rows = self.lookup(
            "SELECT t.body FROM tasks t WHERE t.platform=? AND t.phase='ready' AND t.active=0 "
            "AND coalesce(json_extract(t.body,'$.ref.kind'),'work') IN ('work','review') "
            "ORDER BY (SELECT min(h.at) FROM history h WHERE h.task=t.key AND h.version > coalesce("
            "(SELECT max(p.version) FROM history p WHERE p.task=t.key AND json_extract(p.body,'$.phase')!='ready'),0)), t.key",
            (platform,))
        return [Task.model_validate_json(row[0]) for row in rows]

    @staticmethod
    def save_snapshot(db: sqlite3.Connection, task: Task, event_id: str, at: int) -> None:
        body = task.model_dump_json()
        db.execute("INSERT OR REPLACE INTO tasks(key,platform,phase,active,version,body) VALUES(?,?,?,?,?,?)",
                   (task.ref.key, task.ref.source.platform_id, task.phase, int(not task.stopped), task.version, body))
        db.execute("INSERT INTO history VALUES(?,?,?,?,?)", (task.ref.key, task.version, event_id, at, body))

    def checkpoint_clock(
        self, before: Task, tick: TaskEvent, decide: Callable[[Task, TaskEvent], Transition | None],
        match_callbacks: Callable[[Transition], Sequence[Invocation]],
    ) -> bool:
        """Keep elapsed time durable between transitions without advancing the task version."""
        with self.transaction() as db:
            current = db.execute(
                "SELECT 1 FROM tasks WHERE key=? AND version=? AND json_extract(body,'$.clock_at')=? "
                "AND NOT EXISTS (SELECT 1 FROM inbox WHERE consumed=0)",
                (before.ref.key, before.version, before.clock_at)).fetchone()
            if not current:
                return False
            change = decide(before, tick)
            if change is None:
                return True
            if change.changed != ["used_ms"] or change.review_updates() or match_callbacks(change):
                return False
            db.execute("UPDATE tasks SET body=json_set(body,'$.clock_at',?,'$.used_ms',?) WHERE key=?",
                       (change.after.clock_at, change.after.used_ms, before.ref.key))
            return True

    def callback_for_target(self, ref: TaskRef, target: str, name: str | None = None) -> sqlite3.Row | None:
        rows = self.lookup("SELECT id,status,receipt FROM outbox WHERE task=? AND json_extract(body,'$.target')=? "
                           "AND (? IS NULL OR json_extract(body,'$.name')=?) ORDER BY seq LIMIT 1",
                           (ref.key, target, name, name))
        return rows[0] if rows else None

    def reduce_one(
        self, decide: Callable[[Task, TaskEvent], Transition | None],
        match_callbacks: Callable[[Transition], Sequence[Invocation]], capacity: Callable[[str], int],
        on_commit: Callable[[Invocation], None] | None = None,
    ) -> bool:
        inserted = []
        with self.transaction() as db:
            row = db.execute("SELECT * FROM inbox WHERE consumed=0 ORDER BY seq LIMIT 1").fetchone()
            if row is None:
                return False
            event = TaskEvent.model_validate_json(row["body"])
            saved = db.execute("SELECT body FROM tasks WHERE key=?", (row["task"],)).fetchone()
            before = Task.model_validate_json(saved[0]) if saved else Task(ref=event.task)
            db.execute("UPDATE inbox SET consumed=1 WHERE seq=?", (row["seq"],))
            scope = event.task.source.platform_id
            if event.kind == EventKind.CLAIM:
                active = db.execute("SELECT count(*) FROM tasks WHERE platform=? AND active=1 AND coalesce(json_extract(body,'$.ref.kind'),'work') IN ('work','review')", (scope,)).fetchone()[0]
                if active >= capacity(scope):
                    return True
            transition = decide(before, event)
            if transition is None:
                if event.kind not in NATIVE_EVENTS or before.ref.kind.retired or not before.question:
                    return True
                # Unchanged observations can recover a missing notice without a new task version.
                transition = Transition(before=before, after=before, event=event, changed=[])
            else:
                after = transition.after
                if after.version != before.version + 1 or after.ref != before.ref:
                    raise ValueError("invalid transition version or source")
                self.save_snapshot(db, after, event.id, event.at)
                if refs := transition.review_updates():
                    self._notify(db, refs)
            for call in match_callbacks(transition):
                if call.name == "request_input" and db.execute(
                    "SELECT 1 FROM outbox WHERE task=? AND json_extract(body,'$.name')='request_input' "
                    "AND json_extract(body,'$.target')=? LIMIT 1", (row["task"], call.target),
                ).fetchone():
                    continue
                cur = db.execute("INSERT INTO outbox(id,task,version,body) VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",
                                 (call.id, row["task"], transition.after.version, call.model_dump_json()))
                if cur.rowcount:
                    inserted.append(call)
        if on_commit:
            for call in inserted:
                on_commit(call)
        return True

    @classmethod
    def notification_status(cls, path: Path) -> list[dict]:
        with cls._snapshot(path) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(
                "SELECT id,json_extract(body,'$.transition.after.observation.url') AS url,status,tries,due,error,"
                "json_extract(receipt,'$.native_ref') AS receipt FROM outbox "
                "WHERE id GLOB 'notify:*' ORDER BY seq DESC")]

    def in_manifest(self, url: str) -> bool:
        return bool(self.lookup(
            "SELECT 1 FROM tasks t, json_each(t.body,'$.manifest') m "
            "WHERE json_extract(t.body,'$.ref.kind')='work' AND json_extract(m.value,'$.kind')='mr' "
            "AND json_extract(m.value,'$.url')=? LIMIT 1", (url,)))

    def notification_batch(self, name: str, now: int) -> tuple[list[Invocation], int | None]:
        with self.transaction() as db:
            rows = db.execute(
                "SELECT seq,body,due FROM outbox WHERE status IN ('pending','uncertain') "
                "AND id GLOB ? ORDER BY due,seq LIMIT 8", (f"notify:{name}:*",)).fetchall()
            if not rows or rows[0]["due"] > now:
                return [], rows[0]["due"] if rows else None
            due = [r for r in rows if r["due"] <= now]
            db.executemany("UPDATE outbox SET status='sending',tries=tries+1 WHERE seq=?",
                           [(r["seq"],) for r in due])
            return [Invocation.model_validate_json(r["body"]) for r in due], None

    def next_call(self, now: int, *, draining: bool = False) -> tuple[Invocation, bool] | None:
        with self.transaction() as db:
            row = db.execute(
                "SELECT * FROM outbox o WHERE status IN ('pending','uncertain') AND due<=? AND id NOT GLOB 'notify:*' "
                "AND (NOT ? OR status='uncertain' OR json_extract(body,'$.handler') = '@execution' "
                "OR json_extract(body,'$.name') IN ('publish_artifact','close')) "
                "AND NOT EXISTS (SELECT 1 FROM outbox busy WHERE busy.task=o.task AND busy.status='sending' AND busy.id NOT GLOB 'notify:*') "
                "ORDER BY due,seq LIMIT 1",
                (now, draining),
            ).fetchone()
            if row is None:
                return None
            db.execute("UPDATE outbox SET status='sending',tries=tries+1 WHERE seq=?", (row["seq"],))
            return Invocation.model_validate_json(row["body"]), row["status"] == "uncertain"

    def call_attempts(self, call: Invocation) -> int:
        return self.lookup("SELECT tries FROM outbox WHERE id=?", (call.id,))[0][0]

    def finish_call(self, call: Invocation, receipt: Receipt, event: TaskEvent | None = None) -> None:
        with self.transaction() as db:
            db.execute("UPDATE outbox SET status='done',error='',receipt=? WHERE id=? AND status='sending'",
                       (receipt.model_dump_json(), call.id))
            if event:
                self._enqueue(db, [event])

    def defer_call(self, call: Invocation, reason: str, due: int, *, uncertain: bool,
                   exhausted: TaskEvent | None = None, retries: int | None = None) -> None:
        with self.transaction() as db:
            if retries is not None and db.execute(
                    "UPDATE outbox SET status='blocked',error=? WHERE id=? AND status='sending' AND tries>?",
                    (reason, call.id, retries)).rowcount:
                if exhausted:
                    self._enqueue(db, [exhausted])
                return
            db.execute("UPDATE outbox SET status=?,error=?,due=? WHERE id=? AND status='sending'",
                       ("uncertain" if uncertain else "pending", reason, due, call.id))

    def skip_call(self, call: Invocation, reason: str) -> None:
        with self.transaction() as db:
            db.execute("UPDATE outbox SET status='obsolete',error=? WHERE id=?", (reason, call.id))

    def recover(self) -> None:
        """Called only by the verified exclusive service owner."""
        with self.transaction() as db:
            db.execute("UPDATE outbox SET status='uncertain',due=0 WHERE status='sending'")
            db.execute("UPDATE hints SET tries=0,due=0 WHERE tries>=0")

    def notify(self, platform: str, refs: Sequence[SourceRef], delivery: str = "") -> None:
        if any(ref.platform_id != platform for ref in refs):
            raise ValueError("hint outside registered source")
        with self.transaction() as db:
            if delivery:
                row = db.execute("INSERT OR IGNORE INTO deliveries VALUES(?,?)", (platform, delivery))
                if not row.rowcount:
                    return
            self._notify(db, refs)

    @staticmethod
    def _notify(db: sqlite3.Connection, refs: Sequence[SourceRef]) -> None:
        targets = dict.fromkeys(refs)
        for source, watches in db.execute(
                "SELECT json_extract(body,'$.ref.source'),json_extract(body,'$.observation.source_data.watches') "
                "FROM tasks WHERE json_array_length(body,'$.observation.source_data.watches') > 0"):
            owner = SourceRef.model_validate_json(source)
            watched = json.loads(watches)
            if any(ref.model_dump() in watched or (owner.platform_id == ref.platform_id and owner.scope == ref.scope
                                                   and [ref.kind, ref.key] in watched) for ref in refs):
                targets[owner] = None
        for ref in targets:
            db.execute(
                "INSERT INTO hints(key,platform,ref,generation) VALUES(?,?,?,1) "
                "ON CONFLICT(key) DO UPDATE SET generation=generation+1,tries=0,due=0,last_error=''",
                (digest(ref), ref.platform_id, ref.model_dump_json()),
            )

    def pending_hints(self, platform: str, now: int) -> list[sqlite3.Row]:
        return self.lookup("SELECT * FROM hints WHERE platform=? AND due<=? AND tries BETWEEN 0 AND 3 ORDER BY due,rowid",
                           (platform, now))

    def consume_hint(self, key: str, generation: int, events: Sequence[TaskEvent]) -> None:
        with self.transaction() as db:
            cur = db.execute("UPDATE hints SET tries=-1,due=0,last_error='' WHERE key=? AND generation=? AND tries>=0", (key, generation))
            if cur.rowcount:
                self._enqueue(db, events)

    def fail_hint(self, key: str, generation: int, error: str, due: int, *, count_attempt: bool = True) -> None:
        with self.transaction() as db:
            db.execute("UPDATE hints SET tries=tries+?,last_error=?,due=? WHERE key=? AND generation=?",
                       (int(count_attempt), error, due, key, generation))
