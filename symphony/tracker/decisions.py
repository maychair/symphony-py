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


def draft_contract(body: str, labels: list[str], owner: str, *, finalize: bool = False) -> dict | None:
    if "<!-- symphony-" in body:
        return checked_contract(body)
    kinds = TYPE_LABELS.intersection(labels)
    if len(kinds) > 1 or not body.strip() or not owner:
        return None
    criteria = [m.group(1).strip() for m in re.finditer(r"(?m)^\s*[-*]\s+\[[ xX]\]\s+(.+)$", body)]
    if not criteria:
        criteria = [body.strip()]
    kind = next(iter(kinds), "type:development").removeprefix("type:")
    sections = re.split(r"(?m)^##[ \t]+交付仓库[ \t]*\r?$", body)
    outputs = []
    if len(sections) > 1:
        if len(sections) != 2 or kind == "research":
            return None
        block = re.split(r"(?m)^#{1,2}[ \t]+", sections[1], maxsplit=1)[0].strip()
        for line in block.splitlines():
            match = re.fullmatch(r"[-*] +`([\w.-]+(?:/[\w.-]+)+)`", line.strip())
            if not match:
                return None
            outputs.append({"id": f"code-{len(outputs) + 1}", "kind": "mr", "project": match[1]})
        if not outputs:
            return None
    elif kind != "research":
        outputs.append({"id": "code", "kind": "mr"})
    if kind != "development":
        outputs.append({"id": "report", "kind": "report"})
    scope = {"type": kind, "criteria": list(dict.fromkeys(criteria)), "acceptor": owner,
             "deliverables": outputs}
    prerequisites = re.split(r"(?m)^##[ \t]+前置工单[ \t]*\r?$", body)
    if len(prerequisites) > 1:
        if len(prerequisites) != 2:
            return None
        block = re.split(r"(?m)^#{1,2}[ \t]+", prerequisites[1], maxsplit=1)[0].strip()
        if not block:
            return None
        scope["dependencies"] = []
        seen = set()
        for line in block.splitlines():
            match = re.fullmatch(r"[-*] +`([\w.-]+(?:/[\w.-]+)+)#([1-9][0-9]*)`", line.strip())
            if not match:
                return None
            project, number = match.groups()
            if (project, number) in seen:
                return None
            seen.add((project, number))
            scope["dependencies"].append(dict(id=f"{project}#{number}", kind="issue",
                                               project=project, number=int(number)))
    if finalize:
        scope["close_on_conclusion"] = True
        if kind == "development":
            scope["acceptance_mode"] = "merge"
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


def _latest_ready(candidates: list, at: int | None = None) -> list:
    latest = []
    newest = 0
    for note, payload in candidates:
        created = timestamp_us(note.get("created_at"))
        if not created:
            return [(note, payload)]
        if (at is not None and created > at) or created < newest:
            continue
        if created > newest:
            newest, latest = created, []
        latest.append((note, payload))
    return latest


def _unchanged_proposal(note: dict, payload: dict) -> bool:
    created = timestamp_us(note.get("created_at"))
    return bool(created and created == timestamp_us(note.get("updated_at")) and payload["action"] == "authorize"
                and type((note.get("author") or {}).get("id")) is int)


def _current_authorization(data, issue_version, types, baseline, owner, ref, binding=None) -> Agreement | None:
    if (data.get("issue_version") != issue_version or len(types) != 1 or data.get("type") not in tuple(types)
            or baseline and data != baseline):
        return None
    schema = {k: v for k, v in data.items() if k not in {"issue_version", "contract_sha"}}
    if data.get("contract_sha") != digest(schema):
        return None
    try:
        return Agreement(**schema, ref=ref, source_version=digest([data, binding]), authorizer=owner)
    except (TypeError, ValueError):
        return None


def _prior_contract(decisions, owner, since):
    # A body can change before the scheduler's first observation. A verified
    # earlier owner note proves history, never consent to the current body.
    for d in sorted(decisions, key=lambda d: (d.at, d.ref), reverse=True):
        if d.action != "authorize" or d.actor != owner or d.at < since or not d.ref.startswith("note:"):
            continue
        version, kind = d.data.get("issue_version"), d.data.get("type")
        if not isinstance(version, str) or not re.fullmatch("[0-9a-f]{64}", version) or not isinstance(kind, str):
            continue
        if previous := _current_authorization(d.data, version, {kind}, None, owner, d.ref):
            return previous
    return None


def issue_decisions(body: str, labels: list[str], history: list[dict], notes: list[dict],
                    owner: str, delegation: dict, repo: str, number: int, question: dict | None = None,
                    pins: dict | None = None, owner_login: str | None = None,
                    retained_agreement: str = "", publisher: str = "", *, ready_body_since: int = 0,
                    implicit_ready_since: int | None = 0, finalize: bool = False,
                    closed_at: int = 0, historical_agreement: Agreement | None = None,
                    ) -> tuple[Agreement | None, list[Decision], Decision | None, dict, dict | None, Agreement | None]:
    baseline = checked_contract(body)
    draft = baseline or draft_contract(body, labels, owner, finalize=finalize)
    types = {s[5:] for s in TYPE_LABELS.intersection(labels)}
    if not types and not baseline:
        types = {"development"}
    candidates, decisions, prose = [], [], []
    manifests, acceptance_labels = [], []
    summaries = []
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
            summaries.append(data)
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
                        if payload["action"] in {"authorize", "unknown"}
                        and (not (created := timestamp_us(note.get("created_at"))) or created >= scope_since)]
    last_ready = max(((timestamp_us(label.get("created_at")), label["id"], label) for label in history
                      if (label.get("label") or {}).get("name") == "symphony:ready"
                      and type(label.get("id")) is int), default=(0, 0, {}), key=lambda row: row[:2])
    owner_ready = ("symphony:ready" in labels and last_ready[2].get("action") == "add"
                   and str((last_ready[2].get("user") or {}).get("id")) == owner)
    issue_version = digest(body)
    historical_draft = (draft_contract(body, labels, owner, finalize=historical_agreement.close_on_conclusion)
                        if closed_at and historical_agreement and not baseline else None)
    valid_draft = draft is not None and _current_authorization(
        draft, issue_version, types, baseline, owner, "draft") is not None

    def usable_proposal(latest):
        if len(latest) != 1:
            return False
        note, payload = latest[0]
        return _unchanged_proposal(note, payload) and _current_authorization(
            payload["data"], issue_version, types, baseline, owner, note_ref(note)) is not None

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
            latest = []
            if name == "symphony:ready":
                # Select the latest proposal before validating it. A newer invalid
                # proposal blocks an older one, and a subsequent clean proposal resolves it.
                latest = _latest_ready(ready_candidates, at)
                bound = latest[0] if usable_proposal(latest) and timestamp_us(
                    latest[0][0].get("created_at")) < at else None
            else:
                bound = _candidate(candidates, LABELS[name], at)
            if bound:
                candidate, payload = bound
                decisions.append(Decision(action=LABELS[name], actor=str(raw_actor), ref=ref, at=at,
                                          contract=payload.get("contract") or "",
                                          data={**payload["data"], "_binding": note_ref(candidate)}))
            elif (name == "symphony:ready" and str(raw_actor) == owner and historical_draft
                  and historical_agreement and ref == historical_agreement.ref and ready_body_since and at <= closed_at
                  and _current_authorization(historical_draft, issue_version, types, baseline, owner, ref, "issue-body")
                  == historical_agreement
                  and all(_unchanged_proposal(note, payload) and payload["data"] == historical_draft
                          for note, payload in latest)):
                decisions.append(Decision(action="authorize", actor=owner, ref=ref, at=at,
                                          data={**historical_draft, "_binding": "issue-body"}))
            elif (name == "symphony:ready" and str(raw_actor) == owner and valid_draft and not baseline
                  and ready_body_since and implicit_ready_since is not None and at >= implicit_ready_since
                  and (owner_ready and (at, raw_id) == last_ready[:2]
                       or ref == retained_agreement and (owner_ready or name not in labels))
                  and all(_unchanged_proposal(note, payload) and payload["data"] == draft
                          for note, payload in latest)):
                decisions.append(Decision(action="authorize", actor=owner, ref=ref, at=at,
                                          data={**draft, "_binding": "issue-body"}))
    agreement = None
    grant = None
    authorized_at = 0
    for d in sorted(decisions, key=lambda d: (d.at, d.ref)):
        if d.actor != owner or d.action != "authorize":
            continue
        if d.ref.startswith("note:") and d.at < scope_since:
            continue
        if closed_at and d.at > closed_at:
            continue
        if finalize and d.at < (implicit_ready_since or 0) and d.ref != retained_agreement:
            continue
        data = {k: v for k, v in d.data.items() if k != "_binding"}
        if "<!-- symphony-contract" in body and not baseline:
            continue
        candidate = _current_authorization(data, issue_version, types, baseline, owner, d.ref, d.data.get("_binding"))
        if candidate is None or (closed_at and historical_agreement and candidate != historical_agreement) or (
                agreement and agreement.source_version == candidate.source_version
                and d.ref != retained_agreement and d.contract != agreement.ref):
            continue
        agreement = candidate
        grant = d
        authorized_at = d.at
    # Keep the actual grant, including its native timestamp and predecessor. A
    # later observation of an old grant is not a new authorization.
    # The owner may have paused or extended the task between two polls. Keep
    # these decisions bound to their original contract for the handover.
    predecessor = grant.contract if grant else ""
    relevant = [d for d in decisions if d is grant or (d.action != "authorize" and d.at >= authorized_at)
                or (predecessor and d.contract == predecessor and d.actor == owner and d.execution_control)]
    if closed_at:
        relevant = [d for d in relevant if d.action not in {"accept", "manifest", "rework", "cancel"} or d.at <= closed_at]
    if agreement:
        eligible = []
        for note, decision in manifests:
            if (decision.at >= authorized_at and (not closed_at or decision.at <= closed_at)
                    and agreement.published_manifest(decision, publisher)):
                relevant.append(decision)
                eligible.append((note, {"action": "accept", "data": {"manifest": decision.ref}}))
        for label in acceptance_labels:
            if label.actor == agreement.acceptor and label.at >= authorized_at and (not closed_at or label.at <= closed_at):
                bound = _candidate(eligible, "accept", label.at)
                if bound:
                    candidate, payload = bound
                    relevant.append(label.model_copy(update={"contract": agreement.ref,
                                        "data": {**payload["data"], "_binding": note_ref(candidate)}}))
        previous_at = next((d.at for d in decisions if d.ref == predecessor and d.action == "authorize"
                            and d.actor == owner), 0)
        for note in prose:
            actor = verified_actor(note, {}, {}, repo, number, owner)
            at = timestamp_us(note.get("created_at"))
            if actor != owner or not at or note.get("created_at") != note.get("updated_at"):
                continue
            if at < authorized_at and (not previous_at or at < previous_at):
                continue
            binding = predecessor if at < authorized_at else agreement.ref
            text, ref = note["body"].strip(), note_ref(note)
            if PAUSE.fullmatch(text):
                relevant.append(Decision(ref=ref, action="pause", actor=actor, at=at, contract=binding))
            elif RESUME.fullmatch(text):
                relevant.append(Decision(ref=ref, action="resume", actor=actor, at=at, contract=binding,
                                         data={"release_earlier_pauses": True}))
            elif at >= authorized_at:
                follows = (question and question.get("notice_ref")
                           and (at, note["id"]) > (question["at"], question.get("native_id", 0)))
                if follows:
                    relevant.append(Decision(ref=ref, action="reply", actor=actor, at=at, contract=agreement.ref,
                                             data={"question": question["id"], "native_id": note["id"], "body": text}))
    proposal = None
    if valid_draft and not (agreement and agreement.source_version == digest([draft, None])):
        if agreement and agreement.source_version == digest([draft, "issue-body"]):
            if draft not in summaries:
                proposal = {"action": "summarize", "data": draft}
        else:
            latest = _latest_ready(ready_candidates)
            if not usable_proposal(latest):
                proposal = {"action": "authorize", "data": draft}
                if scope_since:
                    proposal["scope_since"] = scope_since
                if latest:
                    proposal["replaces"] = [note_ref(note) for note, _ in latest]
    prior = None if agreement or retained_agreement or closed_at else _prior_contract(
        decisions, owner, (implicit_ready_since or 0) if finalize else 0)
    return agreement, sorted(relevant, key=lambda d: (d.at, d.ref)), removal, signed, proposal, prior
