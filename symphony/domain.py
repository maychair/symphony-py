"""Provider-independent task identity, source facts and execution history."""
from __future__ import annotations

import hashlib
import json
import re
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

FINAL_REVIEW_STATUSES = frozenset({"completed", "passed", "changes_requested"})


def required_changes(verdict: dict) -> bool:
    return any(isinstance(f, dict) and f.get("required") is True and f.get("evidence")
               and f.get("location") and f.get("impact") for f in verdict.get("findings", []))


class InvalidReviewEvidence(ValueError):
    pass


def validate_review_evidence(gaps: list, findings: list) -> None:
    if (not isinstance(gaps, list) or not gaps or not isinstance(findings, list)
            or any(not isinstance(line, str) or not line.strip()
                   or re.search(r"https?://|file://|[/~]home/|/tmp/|[<>@]", line, re.I)
                   for line in (*gaps, *findings))):
        raise InvalidReviewEvidence("Provide public evidence gaps and findings as plain text "
                                    "without links, local paths, angle brackets or mentions.")


def canonical(value: object) -> str:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Phase(StrEnum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    WAITING_INPUT = "waiting_input"
    WAITING_CONDITION = "waiting_condition"
    AWAITING_ACCEPTANCE = "awaiting_acceptance"
    FINALIZING = "finalizing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class SourceRef(Record):
    model_config = ConfigDict(frozen=True, extra="forbid")
    platform_id: str = Field(min_length=1)
    scope: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    key: str = Field(min_length=1)


class TaskKind(StrEnum):
    WORK = "work"
    REVIEW = "review"
    PLAN = "plan"
    MEMBER = "member"

    @property
    def retired(self) -> bool:
        return self in {TaskKind.PLAN, TaskKind.MEMBER}


class TaskRef(Record):
    model_config = ConfigDict(frozen=True, extra="forbid")
    source: SourceRef
    kind: TaskKind = TaskKind.WORK

    @property
    def key(self) -> str:
        return digest(self)


class FinalizationFailure(Record):
    action: Literal["close", "release_workspace"]
    target: str
    reason: str


class Restriction(Record):
    kind: str
    source: str
    at: int
    criteria: list[str] = Field(default_factory=list)
    message: str = ""
    failure: FinalizationFailure | None = None


class Decision(Record):
    """A source binding. Only the adapter supplies native identity and time."""
    action: str
    ref: str = Field(min_length=1)
    actor: str
    at: int
    contract: str = ""
    data: dict = Field(default_factory=dict)

    @property
    def execution_control(self) -> bool:
        return self.action in {"pause", "resume", "release", "budget", "deadline"}


class Delivery(Record):
    id: str
    kind: Literal["mr", "report"]
    version: str
    url: str
    criteria: list[str]
    checks: bool = False
    review: bool = False


class RetainedAcceptance(Record):
    contract: str = Field(min_length=1)
    manifest: str = Field(min_length=1)
    acceptance: str = Field(min_length=1)
    items: list[Delivery] = Field(min_length=1)


class Agreement(Record):
    ref: str
    source_version: str
    authorizer: str
    acceptor: str
    type: Literal["development", "research", "mixed"]
    criteria: list[str]
    deliverables: list[dict]
    reviewers: list[str] = Field(default_factory=list)
    acceptance_mode: Literal["separate", "merge"] = "separate"
    close_on_conclusion: bool = False
    dependencies: list[dict] = Field(default_factory=list)
    budget_ms: int | None = Field(default=None, gt=0)
    deadline: int | None = None

    def manifest_items(self, data: dict) -> list[Delivery] | None:
        if data.get("contract") != self.ref or not isinstance(data.get("items"), list):
            return None
        if not isinstance(data.get("summary", ""), str):
            return None
        try:
            items = [Delivery.model_validate(item) for item in data["items"]]
        except ValueError:
            return None
        declared = {d["id"]: d for d in self.deliverables}
        if (len(items) != len(declared) or {x.id for x in items} != set(declared)
                or len({x.url for x in items}) != len(items)):
            return None
        for item in items:
            output = declared[item.id]
            if (item.kind != output["kind"] or not item.version or not item.url or not item.criteria
                    or "criteria" in output and set(item.criteria) != set(output["criteria"])):
                return None
        return items if {c for item in items for c in item.criteria} == set(self.criteria) else None

    def published_manifest(self, decision: Decision, publisher: str | None) -> list[Delivery] | None:
        if decision.action == "manifest" and decision.contract == self.ref and decision.actor in {
                self.authorizer, self.acceptor, publisher}:
            return self.manifest_items(decision.data)
        return None

    @model_validator(mode="after")
    def validate_scope(self):
        if not all((self.ref, self.source_version, self.authorizer, self.acceptor)):
            raise ValueError("Agreement requires a version, authorizer and acceptor")
        if not self.criteria or not all(self.criteria) or len(set(self.criteria)) != len(self.criteria):
            raise ValueError("Criteria require unique nonempty IDs")
        expected = {"development": {"mr"}, "research": {"report"}, "mixed": {"mr", "report"}}
        if {d.get("kind") for d in self.deliverables} != expected[self.type]:
            raise ValueError("Deliverable kinds do not match task type")
        for output in self.deliverables:
            if "project" in output and (output["kind"] != "mr" or not isinstance(output["project"], str)
                                        or not re.fullmatch(r"[\w.-]+(?:/[\w.-]+)+", output["project"])):
                raise ValueError("Expected a project path for an MR")
            if "criteria" in output and (not isinstance(output["criteria"], list) or not output["criteria"]
                    or not all(isinstance(item, str) and item in self.criteria for item in output["criteria"])):
                raise ValueError("Invalid deliverable criterion")
        for group in (self.deliverables, self.dependencies):
            ids = [d.get("id") for d in group]
            if not all(isinstance(i, str) and i.strip() for i in ids) or len(set(ids)) != len(ids):
                raise ValueError("Deliverables and dependencies require unique nonempty IDs")
        if self.acceptance_mode == "merge" and self.type != "development":
            raise ValueError("Merge acceptance requires development MRs")
        for dep in self.dependencies:
            scope = dep.get("scope", [])
            if (dep.get("kind") not in {"mr", "issue"} or type(dep.get("number")) is not int
                    or dep["number"] < 1 or not isinstance(scope, list)
                    or "project" in dep and (not isinstance(dep["project"], str) or not dep["project"].strip())
                    or not all(isinstance(c, str) and c in self.criteria for c in scope)):
                raise ValueError("Invalid dependency")
        return self


class Observation(Record):
    """The current native snapshot. It makes no decision about execution."""
    source: SourceRef
    title: str = ""
    description: str = ""
    url: str = ""
    native_state: str = "open"
    closed_at: str | None = None
    assignees: list[str] = Field(default_factory=list)
    board_member: bool = False
    routed: bool = False
    routing_removal: Decision | None = None
    agreement: Agreement | None = None
    decisions: list[Decision] = Field(default_factory=list)
    versions: dict[str, str] = Field(default_factory=dict)
    artifact_kinds: dict[str, str] = Field(default_factory=dict)
    change_evidence: dict[str, dict] = Field(default_factory=dict)
    delivered: list[str] = Field(default_factory=list)
    dependencies_met: list[str] = Field(default_factory=list)
    assigned_review: bool = False
    prior_review: bool = False
    review_marker: str = ""
    marked_comments: dict[str, str] = Field(default_factory=dict)
    review_revision: str = ""
    review_inputs: dict = Field(default_factory=dict)
    source_data: dict = Field(default_factory=dict)

    @property
    def authorization(self) -> Decision | None:
        agreement = self.agreement
        if agreement is None:
            return None
        return next((d for d in self.decisions if d.action == "authorize" and d.ref == agreement.ref
                     and d.actor == agreement.authorizer), None)

class EventKind(StrEnum):
    OBSERVED = "observed"
    READINESS_CHANGED = "readiness_changed"
    REPLY_RECORDED = "reply_recorded"
    COMMENT_JUDGED = "comment_judged"  # Retained journal events still need to decode.
    EVIDENCE_CHANGED = "evidence_changed"
    MERGE_REQUESTED = "merge_requested"
    CLAIM = "claim"
    ALLOCATING = "allocating"
    SESSION = "session"
    HANDOFF = "handoff"
    PUBLICATION = "publication"
    SUBMITTED = "submitted"
    STOPPED = "stopped"
    ERROR = "error"
    UNCERTAIN = "uncertain"
    CLOCK = "clock"
    RECEIPT = "receipt"
    FINALIZATION_FAILED = "finalization_failed"


NATIVE_EVENTS = frozenset({
    EventKind.OBSERVED, EventKind.READINESS_CHANGED, EventKind.REPLY_RECORDED, EventKind.EVIDENCE_CHANGED,
})


class TaskEvent(Record):
    task: TaskRef
    kind: EventKind
    id: str = Field(min_length=1)
    at: int = Field(ge=0)
    source_version: str = ""
    evidence: str = ""
    actor: str = ""
    attempt_id: str = ""
    owner: str = ""
    data: dict = Field(default_factory=dict)
    baseline_revision: str = ""
    changes: dict = Field(default_factory=dict)

    def native_observation(self, previous: Observation | None = None) -> Observation:
        if self.kind not in NATIVE_EVENTS:
            raise ValueError("Expected a native observation event")
        facts = self.data
        if self.baseline_revision:
            # A listener can read before an earlier event has reached the reducer. The
            # unchanged fields in data allow the same atomic readback to be reconstructed.
            if previous and digest(previous) == self.baseline_revision:
                facts = previous.model_dump(mode="json")
            else:
                facts = dict(self.data)
            for changed in self.changes.values():
                facts.update(changed)
        observation = Observation.model_validate(facts)
        if observation.source != self.task.source or (self.baseline_revision and digest(observation) != self.source_version):
            raise ValueError("Native event disagrees with its source or observed revision")
        return observation


class Attempt(Record):
    id: str
    owner: str
    generation: int
    input_version: str
    role: str
    backend: str
    host: str
    agreement_version: str = ""
    workspace: str = ""
    thread: str = ""
    turn: str = ""
    allocation_intent: bool = False
    stopped: bool = False
    stop_evidence: str = ""
    legacy: bool = False  # Old journal snapshots include this field.
    error: str = ""
    submitted: dict | None = None
    model: str = ""
    effort: str = ""
    goal: bool | None = None
    review_inputs: dict = Field(default_factory=dict)
    attempt_token_counts: bool = False
    tokens: dict[str, int] = Field(default_factory=dict)

    def bound_to(self, agreement: Agreement | None) -> bool:
        return self.agreement_version == (digest(agreement) if agreement else "")

    def owns_agreement(self, agreement: Agreement | None, observed: Agreement | None) -> bool:
        return observed == agreement and self.bound_to(agreement)

    @field_validator("model", "effort", mode="before")
    @classmethod
    def read_nullable_session_metadata(cls, value: object) -> object:
        return "" if value is None else value

    @model_validator(mode="before")
    @classmethod
    def normalize_legacy_token_counts(cls, data):
        if isinstance(data, dict) and data.get("backend") == "omp":
            return {**data, "attempt_token_counts": True}
        return data


class Policy(Record):
    assignee: str = ""
    versioned: bool = True
    issue_enabled: bool = True
    managed_delivery: bool = False
    review_enabled: bool = False
    publish_results: bool = True
    budget_ms: int = Field(default=21600000, gt=0)
    backend: str = ""
    host_slots: int | None = Field(default=None, gt=0)
    issue_cleanup: bool = False
    finalization_retries: int = Field(default=1, ge=0)
    review_notice_retries: int = Field(default=3, ge=0)
    retry_backoff_ms: int = Field(default=1000, ge=0)

    def allows_assignee(self, assignees: list[str], login: str | None) -> bool:
        return not self.assignee or len(assignees) == 1 and self.assignee in (assignees[0], login)


class Task(Record):
    ref: TaskRef
    version: int = 0
    phase: Phase = Phase.PENDING
    observation: Observation | None = None
    agreement: Agreement | None = None
    restrictions: dict[str, Restriction] = Field(default_factory=dict)
    consumed: list[str] = Field(default_factory=list)
    attempt: Attempt | None = None
    generation: int = 0
    failures: int = 0
    retry_at: int = 0
    used_ms: int = 0
    budget_ms: int = 0
    deadline_ms: int | None = None
    clock_at: int = 0
    charging: bool = False
    started: bool = False
    last_removal: str = ""
    retained_label_observations: list[str] = Field(default_factory=list)
    manifest_ref: str = ""
    manifest: list[Delivery] = Field(default_factory=list)
    accepted_ref: str = ""
    acceptance_source: str = ""
    retained_acceptance: RetainedAcceptance | None = None
    cancelled_ref: str = ""
    intermediate: dict | None = None
    question: dict | None = None
    last_reply: dict | None = None
    judged_resume_at: int = 0  # Stored by earlier versions.
    delivery_ready: bool = False
    rework_requests: dict[str, str] = Field(default_factory=dict)
    review_url: str = ""
    review_result: dict | None = None
    publication: dict | None = None
    last_error: str = ""
    incident: str = ""
    incident_epoch: str | None = None
    cleanup_due: str = ""
    cleanup_done: str = ""
    merge_cleanup: Literal["", "pending", "queued", "done"] = ""

    @model_validator(mode="before")
    @classmethod
    def normalize_retained_clocks(cls, data):
        if not isinstance(data, dict) or "deadline_ms" in data or not data.get("clock_at"):
            return data
        # The first journal format wrote scheduler-created restrictions in milliseconds.
        # Native decisions and imported Elixir restrictions already use microseconds.
        restrictions = dict(data.get("restrictions", {}))
        generated = {"reopen", "agreement", "manifest_source", "cancel_source", "owner", "budget", "deadline",
                     "conclusion_conflict", "clock"}
        for name, row in restrictions.items():
            if isinstance(row, dict) and (name in generated or name.startswith("dependency:")):
                at = row.get("at", 0)
                if 0 < at <= data["clock_at"]:
                    restrictions[name] = {**row, "at": at * 1000}
        return {**data, "restrictions": restrictions}

    @property
    def legacy_budget_hold(self) -> bool:
        hold = self.restrictions.get("budget")
        return self.ref.kind == TaskKind.WORK and hold is not None and hold.kind == "budget"

    @property
    def budget_notice_id(self) -> str:
        return digest([self.ref.key, "budget_warning"])

    @property
    def budget_reached(self) -> bool:
        return self.ref.kind == TaskKind.WORK and self.started and self.used_ms >= self.budget_ms > 0

    def waiting_for_checkout(self) -> bool:
        return bool(self.intermediate and self.intermediate.get("continue_after") == "checkout")

    def owns_adapter_wait(self) -> bool:
        wait = self.intermediate
        if not wait or wait.get("continue_after") != "adapter" or not self.attempt or not self.agreement:
            return False
        # An amendment may carry a wait forward, never the old worker's authority.
        if "resume_contract" in wait:
            return wait["resume_contract"] == self.agreement.ref
        return wait["contract"] == self.agreement.ref and self.attempt.bound_to(self.agreement)

    def review_targets(self) -> dict[SourceRef, str]:
        obs = self.observation
        if not obs or not self.stopped or self.phase != Phase.WAITING_CONDITION or not self.manifest:
            return {}
        targets = {}
        for item in self.manifest:
            proof = obs.change_evidence.get(item.url, {})
            if (item.kind == "mr" and item.url not in obs.delivered and proof.get("head") == item.version
                    and proof.get("source")):
                targets[SourceRef.model_validate(proof["source"])] = item.version
        return targets

    @property
    def stopped(self) -> bool:
        return self.attempt is None or self.attempt.stopped


class Transition(Record):
    before: Task
    after: Task
    event: TaskEvent
    changed: list[str]

    def review_updates(self) -> list[SourceRef]:
        if self.after.ref.kind == TaskKind.REVIEW:
            return [self.after.ref.source] if self.after.stopped and not self.before.stopped else []
        old, new = self.before.review_targets(), self.after.review_targets()
        return [ref for ref in old | new if old.get(ref) != new.get(ref)]

    def entered(self, phase: Phase) -> bool:
        return self.after.phase == phase and self.before.phase != phase


class Receipt(Record):
    native_ref: str
    version: str
    data: dict = Field(default_factory=dict)


class Readback(Record):
    status: Literal["matched", "absent", "unknown"]
    receipt: Receipt | None = None


class Invocation(Record):
    id: str
    handler: str
    name: str
    target: str
    transition: Transition

    @property
    def review_notice(self) -> bool:
        return self.name == "request_input" and self.transition.after.ref.kind == TaskKind.REVIEW
