"""Convert native label history and versioned notes into source-bound decisions."""
from __future__ import annotations

import base64
import hashlib
import json
import re
from datetime import datetime

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from symphony.domain import Agreement, Decision, canonical, digest


MARKER = "<!-- symphony-engine-notice -->"
BLOCK = re.compile(r"(?:^|\n)<!-- symphony-(contract|candidate|workflow)\s+(\{.*?\})\s*-->", re.S)
LABELS = {"symphony:ready": "authorize", "symphony:rework": "rework", "symphony:accept": "accept"}
TYPE_LABELS = {"type:development", "type:research", "type:mixed"}
PAUSE = re.compile(r"(?:请)?暂停(?:这个任务|任务|执行)[。.!！]?|(?:please )?pause (?:this task|execution)[.!]?", re.I)
RESUME = re.compile(r"(?:请)?(?:恢复|继续)(?:这个任务|任务|执行)[。.!！]?|(?:please )?resume (?:this task|execution)[.!]?", re.I)


def timestamp_us(value) -> int:
    if type(value) is int:
        return max(0, value)
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return 0
    if not isinstance(value, datetime) or value.tzinfo is None:
        return 0
    return int(value.timestamp()) * 1_000_000 + value.microsecond


def note_ref(note: dict) -> str:
    fields = {k: note[k] for k in ("body", "created_at", "updated_at") if k in note}
    fields["actor"] = (note.get("author") or {}).get("id")
    return f"note:{note['id']}@{digest(fields)}"


def trailer(kind: str, data: dict) -> str:
    return f"<!-- symphony-{kind}\n{canonical(data)}\n-->"


def parse_block(body: str, kinds: set[str], *, final: bool) -> tuple[str, dict] | None:
    tags = sum(body.count("<!-- symphony-" + k) for k in kinds)
    if not tags:
        return None
    matches = [m for m in BLOCK.finditer(body) if m[1] in kinds]
    if tags == 1 and len(matches) == 1 and (not final or not body[matches[0].end():].strip()):
        try:
            payload = json.loads(matches[0][2])
            if isinstance(payload, dict):
                return matches[0][1], payload
        except (ValueError, RecursionError):
            pass
    return "invalid", {}


def checked_contract(body: str) -> dict | None:
    block = parse_block(body, {"contract"}, final=False)
    if block and block[0] == "contract":
        data = dict(block[1])
        checksum = data.pop("contract_sha", None)
        if checksum == digest(data):
            return {**data, "contract_sha": checksum, "issue_version": digest(body)}
    return None


def draft_contract(body: str, labels: list[str], owner: str) -> dict | None:
    """Keep human-authored criteria intact; a draft never grants execution or closure."""
    if "<!-- symphony-" in body:
        return checked_contract(body)
    kinds = TYPE_LABELS.intersection(labels)
    if len(kinds) > 1 or not body.strip() or not owner:
        return None
    criteria = [m.group(1).strip() for m in re.finditer(r"(?m)^\s*[-*]\s+\[[ xX]\]\s+(.+)$", body)]
    if not criteria:
        criteria = [body.strip()]
    kind = next(iter(kinds), "type:development").removeprefix("type:")
    outputs = {"development": [("code", "mr")], "research": [("report", "report")],
               "mixed": [("code", "mr"), ("report", "report")]}[kind]
    scope = {"type": kind, "criteria": list(dict.fromkeys(criteria)), "acceptor": owner,
             "deliverables": [{"id": ident, "kind": typ} for ident, typ in outputs]}
    return {**scope, "contract_sha": digest(scope), "issue_version": digest(body)}


def verified_actor(note: dict, payload: dict, policy: dict, repository: str, issue: int, owner: str,
                   owner_login: str | None = None) -> str:
    native_id = (note.get("author") or {}).get("id")
    if type(native_id) is not int or native_id <= 0:
        return ""
    if "authority" not in payload:
        return str(native_id)
    authority = payload["authority"]
    try:
        grant = authority["grant"]
        issued = grant["issued_at"]
        created = timestamp_us(note["created_at"]) // 1_000_000
        evidence = grant["evidence"]
        request = evidence["request"]
        decision = {k: v for k, v in payload.items() if k != "authority"}
        if not (type(grant["schema"]) is int and grant["schema"] == 1 and owner
                and str(grant["principal"]) == owner and str(policy["principal"]) in (owner, owner_login)
                and grant["publisher"] == str(native_id) == str(policy["publisher"]) and str(native_id) != owner
                and grant["repository"] == repository and type(grant["issue"]) is int and grant["issue"] == issue
                and canonical(grant["decision"]) == canonical(decision)
                and type(issued) is int and created and issued - 60 <= created <= issued + 300
                and note["created_at"] == note["updated_at"]
                and evidence["kind"] == "codex-user-request" and timestamp_us(evidence["at"])
                and re.fullmatch(r"[0-9a-f-]{36}", evidence["session"]) and isinstance(request, str) and request
                and hashlib.sha256(request.encode()).hexdigest() == evidence["request_sha256"]):
            return ""
        key = Ed25519PublicKey.from_public_bytes(base64.b64decode(policy["public_key"], validate=True))
        key.verify(base64.b64decode(authority["signature"], validate=True), canonical(grant).encode())
        return owner
    except (AttributeError, KeyError, TypeError, ValueError, InvalidSignature):
        return ""


def _candidate(candidates: list, action: str, at: int) -> tuple | None:
    preceding = []
    for note, payload in candidates:
        if payload.get("action") not in (action, "unknown"):
            continue
        time = timestamp_us(note.get("created_at"))
        updated = timestamp_us(note.get("updated_at"))
        if (not time or not updated or type(note.get("id")) is not int
                or type((note.get("author") or {}).get("id")) is not int or time == at):
            return None
        if time < at:
            if action != "accept" and (time != updated or payload["action"] == "unknown"):
                return None
            preceding.append((time, note, payload))
    preceding.sort(key=lambda record: record[0])
    if not preceding or (len(preceding) > 1 and preceding[-2][0] == preceding[-1][0]):
        return None
    _, note, payload = preceding[-1]
    return (note, payload) if timestamp_us(note["created_at"]) == timestamp_us(note["updated_at"]) else None


def ready_scope(history: list[dict], body_since: int) -> tuple[tuple[int, int], int]:
    type_change = max(((timestamp_us(label.get("created_at")), label["id"]) for label in history
                       if (label.get("label") or {}).get("name") in TYPE_LABELS
                       and type(label.get("id")) is int), default=(0, 0))
    # A comment and a type label from the same clock tick have no common
    # ordering. A proposal must be strictly newer than the type change.
    type_at = type_change[0]
    return type_change, max(body_since, type_at + bool(type_at))


def issue_decisions(body: str, labels: list[str], history: list[dict], notes: list[dict],
                    owner: str, delegation: dict, repo: str, number: int, question: dict | None = None,
                    pins: dict | None = None, owner_login: str | None = None,
                    retained_agreement: str = "", publisher: str = "", *, ready_body_since: int = 0,
                    implicit_ready_since: int | None = 0
                    ) -> tuple[Agreement | None, list[Decision], Decision | None, dict]:
    baseline = checked_contract(body)
    draft = baseline or draft_contract(body, labels, owner)
    types = {s[5:] for s in TYPE_LABELS.intersection(labels)}
    if not types and not baseline:
        types = {"development"}
    candidates, decisions, prose = [], [], []
    manifests, acceptance_labels = [], []
    signed = dict(pins or {})
    removal = None
    for note in sorted(notes, key=lambda n: n.get("id", 0)):
        if note.get("system") or type(note.get("id")) is not int:
            continue
        text = note.get("body") or ""
        block = parse_block(text, {"candidate", "workflow"}, final=True)
        if block is None:
            if text.strip() and text.rstrip().splitlines()[-1] != MARKER:
                prose.append(note)
            continue
        kind, payload = block
        action = payload.get("action")
        data = payload.get("data")
        author = str((note.get("author") or {}).get("id") or "")
        trusted_proposer = bool(author) and author in {owner, publisher}
        if kind == "candidate" and action == "summarize":
            continue
        if not isinstance(action, str) or not isinstance(data, dict):
            if trusted_proposer:
                candidates.append((note, {"action": "unknown"}))
            continue
        if kind == "candidate":
            if trusted_proposer or (action == "authorize" and data == draft):
                candidates.append((note, payload if action in {"authorize", "rework"} else {"action": "unknown"}))
            continue
        ref = note_ref(note)
        actor = verified_actor(note, payload, delegation, repo, number, owner, owner_login)
        at = timestamp_us(note.get("updated_at"))
        if not actor or not at:
            continue
        if "authority" in payload:
            grant = digest(payload["authority"]["grant"])
            if signed.setdefault(grant, ref) != ref:
                continue
        contract_ref = payload.get("contract") or ""
        if not isinstance(contract_ref, str):
            continue
        decision = Decision(action=action, ref=ref, actor=actor, at=at, contract=contract_ref, data=data)
        if action == "manifest":
            manifests.append((note, decision))
        else:
            decisions.append(decision)
    last_type_change, scope_since = ready_scope(history, ready_body_since)
    ready_candidates = [(note, payload) for note, payload in candidates
                        if not (created := timestamp_us(note.get("created_at"))) or created >= scope_since]
    last_ready = max(((timestamp_us(label.get("created_at")), label["id"], label) for label in history
                      if (label.get("label") or {}).get("name") == "symphony:ready"
                      and type(label.get("id")) is int), default=(0, 0, {}), key=lambda row: row[:2])
    owner_ready = ("symphony:ready" in labels and last_ready[2].get("action") == "add"
                   and str((last_ready[2].get("user") or {}).get("id")) == owner)
    issue_version = digest(body)
    for label in history:
        raw_id = label.get("id")
        raw_actor = (label.get("user") or {}).get("id")
        name = (label.get("label") or {}).get("name")
        when = label.get("created_at")
        at = timestamp_us(when)
        if not at or type(raw_id) is not int or type(raw_actor) is not int or not raw_actor or not raw_id:
            continue
        ref = f"label:{raw_id}@{raw_actor}@{when}"
        if label.get("action") == "remove" and name == "symphony:ready":
            if not removal or at > removal.at:
                observed = digest({"id": raw_id, "action": "remove", "label": name,
                                   "actor": raw_actor, "created_at": when})
                removal = Decision(action="withdraw_ready", actor=str(raw_actor), ref=ref, at=at,
                                   data={"label_observation": observed})
        elif label.get("action") == "add" and name in LABELS:
            if name == "symphony:accept":
                acceptance_labels.append(Decision(action="accept", actor=str(raw_actor), ref=ref, at=at))
                continue
            if name == "symphony:ready" and (at < ready_body_since or (at, raw_id) < last_type_change):
                continue
            # Resolve the historical proposal before checking its revision. Otherwise
            # restoring older text can rebind the label to an older proposal.
            applicable = ready_candidates if name == "symphony:ready" else candidates
            bound = _candidate(applicable, LABELS[name], at)
            matching = bound and (name != "symphony:ready" or (
                bound[1]["data"].get("issue_version") == issue_version
                and len(types) == 1 and bound[1]["data"].get("type") in tuple(types)))
            if matching:
                candidate, payload = bound
                decisions.append(Decision(action=LABELS[name], actor=str(raw_actor), ref=ref, at=at,
                                          contract=payload.get("contract") or "",
                                          data={**payload["data"], "_binding": note_ref(candidate)}))
            elif (name == "symphony:ready" and str(raw_actor) == owner and draft and not baseline
                  and ready_body_since and implicit_ready_since is not None and at >= implicit_ready_since
                  and (owner_ready and (at, raw_id) == last_ready[:2]
                       or ref == retained_agreement and (owner_ready or name not in labels))
                  and not any(payload["action"] in {"authorize", "unknown"}
                              and timestamp_us(note.get("created_at")) <= at
                              and payload.get("data") != draft for note, payload in applicable)):
                decisions.append(Decision(action="authorize", actor=owner, ref=ref, at=at,
                                          data={**draft, "_binding": "issue-body"}))
    agreement = None
    authorized_at = 0
    for d in sorted(decisions, key=lambda d: (d.at, d.ref)):
        if d.actor != owner or d.action != "authorize":
            continue
        data = {k: v for k, v in d.data.items() if k != "_binding"}
        if data.get("issue_version") != issue_version or len(types) != 1 or data.get("type") not in tuple(types):
            continue
        if (baseline and data != baseline) or ("<!-- symphony-contract" in body and not baseline):
            continue
        schema = {k: v for k, v in data.items() if k not in {"issue_version", "contract_sha"}}
        if data.get("contract_sha") != digest(schema):
            continue
        try:
            candidate = Agreement(**schema, ref=d.ref, source_version=digest([data, d.data.get("_binding")]),
                                  authorizer=d.actor)
            if agreement and agreement.source_version == candidate.source_version and d.ref != retained_agreement:
                continue
            agreement = candidate
            authorized_at = d.at
        except ValueError:
            continue
    relevant = [d for d in decisions if d.action != "authorize" and d.at >= authorized_at]
    if agreement:
        eligible = []
        for note, decision in manifests:
            if decision.at >= authorized_at and agreement.published_manifest(decision, publisher):
                relevant.append(decision)
                eligible.append((note, {"action": "accept", "data": {"manifest": decision.ref}}))
        for label in acceptance_labels:
            if label.actor == agreement.acceptor and label.at >= authorized_at:
                bound = _candidate(eligible, "accept", label.at)
                if bound:
                    candidate, payload = bound
                    relevant.append(label.model_copy(update={"contract": agreement.ref,
                                        "data": {**payload["data"], "_binding": note_ref(candidate)}}))
        for note in prose:
            actor = verified_actor(note, {}, {}, repo, number, owner)
            at = timestamp_us(note.get("created_at"))
            if actor != owner or at < authorized_at or not at or note.get("created_at") != note.get("updated_at"):
                continue
            text, ref = note["body"].strip(), note_ref(note)
            if PAUSE.fullmatch(text):
                relevant.append(Decision(ref=ref, action="pause", actor=actor, at=at, contract=agreement.ref))
            elif RESUME.fullmatch(text):
                relevant.append(Decision(ref=ref, action="resume", actor=actor, at=at, contract=agreement.ref,
                                         data={"release_earlier_pauses": True}))
            elif question and question.get("notice_ref") and (at, note["id"]) > (question["at"], question.get("native_id", 0)):
                relevant.append(Decision(ref=ref, action="reply", actor=actor, at=at, contract=agreement.ref,
                                         data={"question": question["id"], "native_id": note["id"], "body": text}))
    return agreement, sorted(relevant, key=lambda d: (d.at, d.ref)), removal, signed
