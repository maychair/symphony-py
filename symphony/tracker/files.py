"""Editable task files with stable identities and atomic, receipt-bearing outputs."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

import yaml
from watchfiles import awatch

from symphony.domain import (
    Agreement, Decision, Invocation, Observation, Phase, Policy, Readback, Receipt, SourceRef,
    TaskKind, TaskRef, canonical, digest,
)
from symphony.platform import EventSink, StateCallback, TaskPlatform, allows_close, confirm_closure, needs_notice, now_ms, observation_event
from symphony.tracker.decisions import timestamp_us


class TaskFileLoader(yaml.SafeLoader):
    pass


TaskFileLoader.add_constructor("tag:yaml.org,2002:timestamp", TaskFileLoader.construct_scalar)


def write_atomic(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".symphony-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as target:
            target.write(canonical(data) + "\n")
            target.flush()
            os.fsync(target.fileno())
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def load_document(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".md":
        lines = text.splitlines()
        if not lines or lines[0] != "---":
            return {}
        end = lines.index("---", 1)
        data = yaml.load("\n".join(lines[1:end]), Loader=TaskFileLoader)
        if isinstance(data, dict):
            data.setdefault("description", "\n".join(lines[end + 1:]).strip())
    else:
        data = json.loads(text) if path.suffix == ".json" else yaml.load(text, Loader=TaskFileLoader)
    if not isinstance(data, dict):
        raise ValueError(f"Expected a task mapping in {path.name}")
    return data


class LocalFilePlatform(TaskPlatform):
    def __init__(self, platform_id: str, directory: Path, policy: Policy, *, principal: str,
                 uid: int | None = None, interval_ms: int = 1000):
        self.directory = directory.resolve(strict=True)
        if not self.directory.is_dir() or not principal:
            raise ValueError("A task directory and local principal are required")
        super().__init__(platform_id, platform_id, policy)
        self.principal = principal
        self.uid = os.getuid() if uid is None else uid
        self.interval = max(50, interval_ms)
        self.output = self.directory / ".symphony-output"
        self.health: dict[str, str] = {}

    @property
    def native_scope(self) -> tuple[str, ...]:
        return ("file", str(self.directory))

    def _files(self) -> list[Path]:
        return sorted(p for p in self.directory.iterdir() if not p.name.startswith((".", "#", "~"))
                      and p.suffix in {".json", ".yaml", ".yml", ".md"} and not p.is_symlink() and p.is_file())

    def _documents(self) -> dict[str, tuple[Path, dict]]:
        result = {}
        errors = {}
        duplicates = set()
        for path in self._files():
            try:
                data = load_document(path)
                key = data.get("id")
                if not isinstance(key, str) or not key:
                    continue
                if key in result:
                    duplicates.add(key)
                result[key] = (path, data)
            except (OSError, ValueError, yaml.YAMLError) as error:
                errors[path.name] = str(error)
        for key in duplicates:
            errors[key] = f"duplicate local task id: {key}"
            del result[key]
        self.health = errors
        return result

    def _output(self, ref: SourceRef) -> tuple[Path, dict]:
        if self.output.is_symlink():
            raise ValueError("output directory must be local to the task directory")
        path = self.output / (digest(ref) + ".json")
        if path.is_symlink():
            raise ValueError("unexpected output symlink")
        if not path.exists():
            return path, {"task": ref.model_dump(), "receipts": {}}
        data = json.loads(path.read_text())
        if data.get("task") != ref.model_dump() or not isinstance(data.get("receipts"), dict):
            raise ValueError("invalid local output receipt")
        return path, data

    def _observe(self, path: Path, src: dict) -> Observation:
        ref = SourceRef(platform_id=self.platform_id, scope=self.scope, kind="issue", key=src["id"])
        _, out = self._output(ref)
        actor = self.principal if path.stat().st_uid == self.uid and self.directory.stat().st_uid == self.uid else ""
        assignee = str(src.get("assignee", ""))
        agreed = src.get("agreement", {})
        agreement = None
        decisions = []
        removal = None
        if isinstance(agreed, dict) and agreed and actor and assignee == actor:
            version = digest(agreed)
            approval = src.get("authorization")
            if isinstance(approval, dict) and approval.get("agreement") == version and approval.get("id"):
                agreement = Agreement.model_validate({
                    **agreed, "ref": f"file:{approval['id']}@{version}",
                    "source_version": version, "authorizer": actor,
                })
        for entry in src.get("decisions", []):
            if not isinstance(entry, dict) or not actor:
                continue
            time = timestamp_us(entry.get("at"))
            if not entry.get("id") or not time:
                continue
            decision = Decision(ref=f"file:{entry['id']}@{digest(entry)}", actor=actor, at=time,
                                action=entry.get("action", ""), contract=entry.get("contract", ""),
                                data=entry.get("data", {}))
            if decision.action == "withdraw_ready":
                if removal is None or decision.at > removal.at:
                    removal = decision
            else:
                decisions.append(decision)
        for reply in src.get("replies", []):
            if (not isinstance(reply, dict) or not actor or not reply.get("id") or
                    not isinstance(reply.get("body"), str) or not reply["body"].strip()):
                continue
            question = out.get("question") or {}
            if reply.get("question") == question.get("id") and question.get("id"):
                decisions.append(Decision(ref=f"file:{reply['id']}@{digest(reply)}", actor=actor,
                                          at=timestamp_us(reply.get("at")), action="reply",
                                          contract=reply.get("contract", ""), data={"question": question["id"], "body": reply["body"]}))
        versions = {}
        delivered = []
        for artifact in src.get("reports", []):
            if isinstance(artifact, dict) and artifact.get("id") and isinstance(artifact.get("body"), str):
                url = f"local:{self.scope}/{src['id']}#report-{artifact['id']}"
                versions[url] = digest(artifact["body"])
                delivered.append(url)
        for record in out.get("publications", {}).values():
            if record["kind"] == "report":
                versions[record["url"]] = digest(record["body"])
                delivered.append(record["url"])
            elif record["kind"] == "manifest":
                decisions.append(Decision(**record["decision"]))
        close = src.get("closed_at") or out.get("closed_at")
        return Observation(source=ref, title=str(src.get("title", ref.key)), description=str(src.get("description", "")),
                           url=path.as_uri(), assignees=[assignee] if assignee else [], routed=bool(actor and src.get("ready") is True),
                           board_member=src.get("todo") is True, native_state="closed" if close else "open",
                           closed_at=str(close) if close else None, agreement=agreement, decisions=decisions,
                           routing_removal=removal, versions=versions, delivered=delivered,
                           artifact_kinds={url: "report" for url in versions},
                           source_data={"publisher": "engine:" + self.platform_id, "input_uid": path.stat().st_uid})

    async def read(self, ref: SourceRef) -> Observation:
        self.check_scope(ref)
        entry = self._documents().get(ref.key)
        if not entry:
            raise FileNotFoundError(f"Local task unavailable: {ref.key}")
        return self._observe(*entry)

    async def listen(self, cursor: dict, emit: EventSink) -> None:
        seen = dict(cursor.get("versions", {}))
        serial = int(cursor.get("sequence", 0))
        previous = {}

        async def scan() -> None:
            nonlocal serial
            events = []
            for key, (path, doc) in self._documents().items():
                try:
                    obs = self._observe(path, doc)
                except (OSError, ValueError, KeyError, TypeError) as error:
                    self.health[key] = str(error)
                    continue
                revision = digest(obs)
                if seen.get(key) != revision:
                    serial += 1
                    ref = TaskRef(source=obs.source)
                    retained = self.previous(ref)
                    prior = previous.get(key) or (retained.observation if retained else None)
                    events.append(observation_event(ref, obs, prior, str(serial)))
                    seen[key] = revision
                previous[key] = obs
            if events:
                await emit(events, {"versions": seen, "sequence": serial})

        await scan()
        async for _ in awatch(self.directory, recursive=False, yield_on_timeout=True, rust_timeout=self.interval):
            await scan()

    def state_callbacks(self):
        sync = StateCallback("sync_status", lambda t: t.before.phase != t.after.phase, self._write)
        ask = StateCallback("request_input", needs_notice, self._write, lambda t: t.after.question["id"])
        close = StateCallback("close", lambda t: allows_close(t.after) and not allows_close(t.before), self._write)
        publish = StateCallback("publish_artifact", lambda t: t.event.kind.value == "publication", self._write,
                                lambda t: t.after.publication["key"])
        return {phase: [sync, publish] + ([ask] if phase == Phase.WAITING_INPUT else [])
                + ([close] if phase == Phase.FINALIZING else []) for phase in Phase}

    async def _write(self, call: Invocation) -> Receipt:
        task = call.transition.after
        self.check_scope(task.ref.source)
        path, out = self._output(task.ref.source)
        if call.id in out["receipts"]:
            return Receipt.model_validate(out["receipts"][call.id])
        if call.name == "close":
            confirm_closure(task, await self.read(task.ref.source), self.policy)
            out["closed_at"] = str(call.transition.event.at)
        elif call.name == "request_input":
            out["question"] = task.question
        elif call.name == "publish_artifact" and self.policy.versioned and task.ref.kind == TaskKind.WORK:
            fresh = await self.read(task.ref.source)
            if (fresh.closed_at or fresh.native_state == "closed"
                    or not fresh.agreement or not task.attempt.bound_to(fresh.agreement)
                    or fresh.agreement != task.agreement):
                raise ValueError("Issue publication lost its authorized agreement")
        out["phase"] = task.phase.value
        out["version"] = task.version
        data = {"operation_id": call.id}
        if call.name == "request_input":
            data.update(question=task.question["id"], posted_at=now_ms() * 1000)
        receipt = Receipt(native_ref=path.as_uri(), version=str(task.version), data=data)
        if call.name == "publish_artifact":
            pub = dict(task.publication)
            url = f"local:{self.scope}/{task.ref.source.key}#report-{pub['key']}"
            version = digest(pub["body"])
            pub["url"] = url
            if pub["kind"] == "manifest":
                decision = Decision(ref="file:" + pub["key"] + "@" + version, actor="engine:" + self.platform_id,
                                    at=now_ms() * 1000, action="manifest", contract=task.agreement.ref,
                                    data=pub["manifest"])
                pub["decision"] = decision.model_dump()
            out.setdefault("publications", {})[pub["key"]] = pub
            receipt = Receipt(native_ref=url, version=version, data=data)
        out["receipts"][call.id] = receipt.model_dump()
        write_atomic(path, out)
        return receipt

    async def readback(self, call: Invocation) -> Readback:
        self.check_scope(call.transition.after.ref.source)
        _, out = self._output(call.transition.after.ref.source)
        row = out["receipts"].get(call.id)
        return Readback(status="matched", receipt=Receipt.model_validate(row)) if row else Readback(status="absent")
