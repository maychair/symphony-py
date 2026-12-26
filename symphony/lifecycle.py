"""Pure task reducer. Source transports and effect implementations live elsewhere."""
from __future__ import annotations

from symphony.handoff import details
from symphony.domain import (
    Attempt, Decision, Delivery, EventKind, FinalizationFailure, FINAL_REVIEW_STATUSES, NATIVE_EVENTS, Observation, Phase,
    Policy, Restriction, Task, TaskEvent, TaskKind, Transition, digest,
)


def _hold(task: Task, key: str, kind: str, source: str, at: int, message: str = "",
          criteria: list[str] | None = None, *, when: bool = True) -> None:
    if not when:
        _release(task, key)
        return
    current = task.restrictions.get(key)
    if current and current.source == source and current.message == message:
        return
    task.restrictions[key] = Restriction(kind=kind, source=source, at=at, message=message, criteria=criteria or [])


def _release(task: Task, key: str) -> None:
    task.restrictions.pop(key, None)


def _decision(task: Task, d: Decision, obs: Observation) -> bool:
    """Return False when this exact decision still needs a prerequisite."""
    c = task.agreement
    if c is None or d.contract != c.ref:
        return False
    actor, data = d.actor, d.data
    if d.action == "reply":
        q = task.question
        if (q and q.get("kind") != "review" and obs.assignees == [actor]
                and q.get("notice_ref") and (d.at, data.get("native_id", 0)) > (q["at"], q.get("native_id", 0))
                and data.get("question") == q["id"]):
            task.last_reply = {"source": d.ref, "contract": c.ref, "actor": actor, "question": q.get("message", ""),
                               "answer": data.get("body", "")}
            task.question = None
            _release(task, "question")
            return True
        return False
    if d.action == "manifest":
        items = c.published_manifest(d, obs.source_data.get("publisher"))
        if items is not None:
            task.manifest = items
            task.manifest_ref = d.ref
            task.accepted_ref = task.acceptance_source = ""
            _release(task, "delivery_changed")
            task.question = task.intermediate = None
            _release(task, "question")
        return True
    if d.action == "accept" and actor == c.acceptor:
        if not task.manifest_ref or data.get("manifest") != task.manifest_ref:
            return False
        task.accepted_ref, task.acceptance_source = task.manifest_ref, d.ref
        return True
    if d.action == "rework" and actor in {c.acceptor, *c.reviewers}:
        criteria = data.get("criteria")
        if not isinstance(criteria, list) or not criteria or not set(criteria).issubset(c.criteria) or data.get("changes") != []:
            _hold(task, "scope", "decision", d.ref, d.at, "Rework requires existing acceptance criteria")
            return True
        task.manifest_ref = task.accepted_ref = task.acceptance_source = ""
        task.manifest = []
        task.question = None
        task.last_reply = {"source": d.ref, "contract": c.ref, "actor": actor,
                           "criteria": criteria, "answer": data.get("reason", "")}
        _release(task, "delivery_changed")
        _release(task, "question")
        if task.stopped:
            _clear_incident(task)
        return True
    if actor != c.authorizer:
        return True
    if d.action in {"pause", "restrict"}:
        ident = data.get("restriction") or d.ref
        if not isinstance(ident, str):
            return True
        scope = data.get("scope", [])
        if not isinstance(scope, list) or not all(isinstance(x, str) and x in c.criteria for x in scope):
            scope = []
        _hold(task, ident, "pause" if d.action == "pause" else "decision", d.ref, d.at,
              str(data.get("reason", "")), [] if d.action == "pause" else scope)
    elif d.action in {"release", "resume"}:
        keys = data.get("restrictions", [])
        if not isinstance(keys, list):
            return True
        deferred = False
        if data.get("release_earlier_pauses"):
            keys = keys + [k for k, r in task.restrictions.items() if r.kind == "pause"]
        for key in keys:
            if not isinstance(key, str):
                continue
            rest = task.restrictions.get(key)
            if rest and d.at > rest.at:
                if key == "question" and task.question and task.question["kind"] != "blocked":
                    continue
                if key == "external_routing" and not obs.routed:
                    deferred = True
                    continue
                _release(task, key)
                if key == "question":
                    task.question = None
        if task.incident and "incident" in keys and d.at > int(task.incident.rpartition("@")[2] or 0) * 1000:
            if not task.stopped:
                return False
            _clear_incident(task)
        return not deferred
    elif d.action == "budget" and type(data.get("add_ms")) is int and data["add_ms"] > 0:
        task.budget_ms += data["add_ms"]
        if task.used_ms < task.budget_ms:
            _release(task, "budget")
    elif d.action == "deadline":
        deadline = data.get("deadline")
        if type(deadline) is int and deadline > max(task.deadline_ms or c.deadline or 0, d.at // 1000):
            task.deadline_ms = deadline
    elif d.action == "cancel" and isinstance(data.get("reason"), str) and data["reason"].strip():
        task.cancelled_ref = d.ref
    return True


def _clear_incident(task: Task) -> None:
    task.incident = task.last_error = ""
    task.failures = task.retry_at = 0


def _billable(task: Task) -> bool:
    return task.started and (not task.stopped or
                             task.phase == Phase.WAITING_CONDITION and task.retry_at > task.clock_at)


def _answered(submission: Decision | None, proof: dict) -> bool:
    summary = submission.data.get("summary", "") if submission else ""
    return any(reply in summary.split() for reply in proof["responses"])


def _request_rework(task: Task, obs: Observation, policy: Policy) -> None:
    if (not policy.managed_delivery or not task.stopped or not task.manifest or task.cancelled_ref or not task.agreement
            or task.agreement != obs.agreement or obs.closed_at or not obs.routed):
        return
    submission = next((d for d in obs.decisions if d.ref == task.manifest_ref), None)
    requests = {}
    for item in task.manifest:
        proof = obs.change_evidence.get(item.url, {})
        feedback = proof.get("feedback")
        if (feedback and task.rework_requests.get(item.url) != feedback["url"] and item.url not in obs.delivered
                and item.version == proof["head"] and not _answered(submission, proof)):
            requests[item.url] = feedback["url"]
    if requests:
        task.rework_requests.update(requests)
        task.manifest_ref = task.accepted_ref = task.acceptance_source = ""
        task.manifest = []
        _release(task, "delivery_changed")


def _verified_item(task: Task, item: Delivery, policy: Policy, *, before_merge=False) -> bool:
    obs = task.observation
    url = item.url
    if obs.artifact_kinds.get(url) != item.kind or obs.versions.get(url) != item.version:
        return False
    if item.kind == "report":
        return url in obs.delivered
    if not before_merge and url not in obs.delivered:
        return False
    proof = obs.change_evidence.get(url, {})
    if proof.get("head") != item.version or not proof.get("checks"):
        return False
    if not policy.managed_delivery and not obs.source_data.get("finalized"):
        return bool(proof.get("review"))
    if not task.agreement:
        return False
    accepted = task.accepted_ref == task.manifest_ref
    owner_merged = task.agreement.acceptance_mode == "merge" and proof.get("merged_by") == task.agreement.acceptor
    if proof.get("review"):
        return before_merge or task.agreement.acceptance_mode != "merge" or accepted or owner_merged
    submission = next((d for d in obs.decisions if d.ref == task.manifest_ref), None)
    if not submission:
        return False
    if not (proof.get("prior_review") or proof.get("feedback") and _answered(submission, proof)):
        return False
    return before_merge or accepted or (owner_merged and proof.get("merged_at", 0) > submission.at)


def _issue_observed(task: Task, obs: Observation, old: Observation | None, policy: Policy, at: int) -> None:
    time_us = at * 1000
    if old and not old.closed_at and obs.closed_at and obs.source_data.get("finalized") is True:
        _release(task, "finalization")
    if old and old.source_data.get("finalized") and obs.closed_at and obs.source_data.get("finalized") is False:
        _hold(task, "finalization", "decision", old.closed_at, time_us, "Verify changed closure archive")
    if policy.versioned and old and old.closed_at and not obs.closed_at:
        _hold(task, "reopen", "decision", old.closed_at, time_us, "Confirm reopened task")
    if not obs.closed_at:
        task.retained_acceptance = None
    if not policy.versioned and old and task.incident and task.stopped and obs.routed and (
            not old.routed or old.closed_at and not obs.closed_at):
        _clear_incident(task)
    if policy.versioned:
        new = obs.agreement
        grant = obs.authorization
        if new and new != task.agreement:
            previous = task.agreement
            if previous is None or previous.authorizer == new.authorizer:
                amendment = previous and grant and grant.contract == previous.ref
                if amendment:
                    for d in sorted(obs.decisions, key=lambda x: (x.at, x.ref)):
                        if (d.contract == previous.ref and d.actor == previous.authorizer and d.at <= grant.at
                                and d.execution_control
                                and d.ref not in task.consumed and _decision(task, d, obs)):
                            task.consumed.append(d.ref)
                wait = task.intermediate
                if task.waiting_for_checkout():
                    task.intermediate = None
                elif wait and wait.get("continue_after") == "adapter":
                    if amendment and task.owns_adapter_wait():
                        wait["resume_contract"] = new.ref
                    else:
                        task.intermediate = None
                task.agreement = new
                if previous is None or previous.deadline != new.deadline:
                    task.deadline_ms = new.deadline
                task.last_reply = None
                if previous is None and not task.started and new.budget_ms:
                    task.budget_ms = new.budget_ms
                task.manifest_ref = task.accepted_ref = task.acceptance_source = task.cancelled_ref = ""
                task.manifest = []
                task.publication = None
                task.rework_requests.clear()
                _release(task, "delivery_changed")
        _hold(task, "agreement", "decision", obs.source.key, time_us, "Confirm the current task agreement",
              when=new is None or new != task.agreement)
        if task.started:
            removal = obs.routing_removal
            if removal and removal.ref != task.last_removal:
                task.last_removal = removal.ref
                retained = (obs.routed and "external_routing" not in task.restrictions
                            and removal.data.get("label_observation") in task.retained_label_observations)
                if not retained:
                    _hold(task, "external_routing", "decision", removal.ref, removal.at,
                          "Release external_routing under the current agreement")
            elif not obs.routed and "external_routing" not in task.restrictions:
                _hold(task, "external_routing", "decision", f"observed:{at}", at * 1000,
                      "Release external_routing under the current agreement")
        if new and new == task.agreement:
            routing = task.restrictions.get("external_routing")
            if task.started and routing and obs.routed and grant and grant.at > routing.at:
                _release(task, "external_routing")
            known = set(task.consumed)
            for d in sorted(obs.decisions, key=lambda x: (x.at, x.ref)):
                if d.ref in known:
                    # A journal written by an older reducer may have consumed this
                    # release while the routing label was still absent.
                    rest = task.restrictions.get("external_routing")
                    if (rest and obs.routed and d.contract == new.ref and d.actor == new.authorizer
                            and d.action in {"release", "resume"} and isinstance(d.data.get("restrictions"), list)
                            and "external_routing" in d.data["restrictions"] and d.at > rest.at):
                        _release(task, "external_routing")
                    continue
                if _decision(task, d, obs):
                    task.consumed.append(d.ref)
                    known.add(d.ref)
            declared = {str(x["id"]): x for x in new.dependencies}
            for key in list(task.restrictions):
                if key.startswith("dependency:") and key[11:] not in declared:
                    _release(task, key)
            for key, dep in declared.items():
                _hold(task, "dependency:" + key, "dependency", new.ref, time_us, criteria=dep.get("scope", []),
                      when=key not in obs.dependencies_met)
        refs = {d.ref for d in obs.decisions}
        _hold(task, "manifest_source", "decision", task.manifest_ref, time_us, "Verify changed delivery manifest",
              when=bool(task.manifest_ref) and task.manifest_ref not in refs)
        if task.acceptance_source and (new != task.agreement or task.acceptance_source not in refs):
            task.accepted_ref = task.acceptance_source = ""
        _hold(task, "cancel_source", "decision", task.cancelled_ref, time_us,
              when=bool(task.cancelled_ref) and task.cancelled_ref not in refs)
    if task.waiting_for_checkout() and (obs.native_state == "closed" or task.cancelled_ref):
        task.intermediate = None
    if task.intermediate:
        url = task.intermediate.get("url")
        if (task.intermediate.get("continue_after") == "merged" and url in obs.delivered
                and obs.versions.get(url) == task.intermediate.get("version")):
            task.intermediate = None
            task.question = None
            _release(task, "question")
            _release(task, "handoff")
    _request_rework(task, obs, policy)
    if task.manifest:
        if any(obs.versions.get(item.url) != item.version for item in task.manifest):
            _hold(task, "delivery_changed", "decision", task.manifest_ref, at * 1000, "Confirm a new manifest for the changed delivery")
            task.accepted_ref = task.acceptance_source = ""
        retained = task.retained_acceptance
        accepted_before_migration = bool(
            retained and obs.native_state == "closed" and obs.closed_at and task.agreement
            and retained.contract == task.agreement.ref and retained.manifest == task.manifest_ref
            and retained.items == task.manifest
            and (retained.acceptance == task.acceptance_source or (
                retained.acceptance == "verified_merge" and task.agreement.acceptance_mode == "merge"
                and len(task.manifest) == 1 and task.manifest[0].kind == "mr")))
        task.delivery_ready = all(
            _verified_item(task, item, policy) or (
                accepted_before_migration and item.checks and item.review and item.url in obs.delivered
                and obs.artifact_kinds.get(item.url) == item.kind and obs.versions.get(item.url) == item.version)
            for item in task.manifest
        )
    else:
        task.delivery_ready = False


def _issue_phase(task: Task, policy: Policy, at: int) -> Phase:
    obs = task.observation
    if not obs:
        return Phase.PENDING
    contract = task.agreement
    if policy.versioned and not task.stopped and not task.attempt.owns_agreement(contract, obs.agreement):
        return Phase.FINALIZING
    owner_ok = policy.allows_assignee(obs.assignees, obs.source_data.get("owner_login"))
    _hold(task, "owner", "decision", obs.source.key, at * 1000, when=task.started and not owner_ok)
    if task.started and task.used_ms >= task.budget_ms and "budget" not in task.restrictions:
        _hold(task, "budget", "budget", "budget", at * 1000, "Execution budget exhausted")
    deadline = task.deadline_ms or (contract.deadline if contract else None)
    if deadline and at >= deadline:
        _hold(task, "deadline", "decision", contract.ref, deadline * 1000)
    else:
        _release(task, "deadline")
    closed = obs.native_state == "closed"
    if closed and not task.stopped:
        return Phase.FINALIZING
    if "finalization" in task.restrictions:
        return Phase.WAITING_INPUT
    valid = owner_ok and not any(k in task.restrictions for k in (
        "agreement", "reopen", "manifest_source", "cancel_source"))
    merged = bool(contract and contract.acceptance_mode == "merge" and task.manifest
                  and all(item.kind == "mr" for item in task.manifest))
    accepted = task.delivery_ready and (merged or (task.accepted_ref and task.accepted_ref == task.manifest_ref))
    if valid and task.cancelled_ref and accepted:
        _hold(task, "conclusion_conflict", "decision", task.cancelled_ref, at * 1000)
        return Phase.WAITING_INPUT
    _release(task, "conclusion_conflict")
    accepted = accepted and all(r.kind in {"pause", "budget", "review", "acceptance"} for r in task.restrictions.values())
    if valid and (task.cancelled_ref or accepted):
        if closed and task.stopped:
            if contract and contract.close_on_conclusion and obs.source_data.get("finalized") is False:
                return Phase.WAITING_INPUT
            return Phase.CANCELLED if task.cancelled_ref else Phase.COMPLETED
        return Phase.FINALIZING
    if closed:
        if not policy.versioned:
            return Phase.COMPLETED if task.stopped else Phase.FINALIZING
        if obs.source_data.get("finalized"):
            return Phase.WAITING_INPUT
        return Phase.CANCELLED
    if task.incident:
        return Phase.FAILED if task.stopped else Phase.FINALIZING
    if task.stopped and task.retry_at > at:
        return Phase.WAITING_CONDITION
    if not policy.issue_enabled or not owner_ok or not obs.routed:
        return Phase.WAITING_INPUT if task.started else Phase.PENDING
    restrictions = list(task.restrictions.values())
    human = any(not r.criteria and r.kind != "dependency" for r in restrictions)
    if human:
        return Phase.WAITING_INPUT if task.started or task.question else Phase.PENDING
    blocked = {c for r in restrictions for c in r.criteria}
    if (task.intermediate or any(not r.criteria and r.kind == "dependency" for r in restrictions)
            or (contract and set(contract.criteria).issubset(blocked))):
        return Phase.WAITING_CONDITION
    if task.manifest:
        ready = task.delivery_ready or (policy.managed_delivery
                                        and all(_verified_item(task, item, policy, before_merge=True) for item in task.manifest))
        return Phase.AWAITING_ACCEPTANCE if ready else Phase.WAITING_CONDITION
    if task.question:
        return Phase.WAITING_INPUT
    if not policy.versioned and task.stopped and task.attempt and task.attempt.submitted is not None:
        return Phase.WAITING_CONDITION
    return Phase.READY if task.stopped else Phase.RUNNING


def _review_phase(task: Task, old: Observation | None, policy: Policy, at: int) -> Phase:
    obs = task.observation
    if not obs:
        return Phase.PENDING
    requested = next((d for d in obs.decisions if d.action == "rereview" and d.ref not in task.consumed), None)
    if requested and task.stopped:
        task.consumed.append(requested.ref)
    result = task.review_result or {}
    if not requested and task.stopped and (task.review_url or result.get("status") in FINAL_REVIEW_STATUSES):
        if not policy.publish_results:
            return Phase.COMPLETED
        url = task.review_url or result.get("url")
        if url in obs.marked_comments and (not result or obs.marked_comments[url] == result.get("body")):
            task.review_url = url
            task.last_error = ""
            return Phase.COMPLETED
        task.last_error = "Published Review was removed or changed. Verify it before accepting delivery."
        return Phase.WAITING_INPUT
    assigned = bool(old and obs.assigned_review and (not old.assigned_review or (
        task.stopped and obs.source_data.get("reviewer_login") and not old.source_data.get("reviewer_login"))))
    changed = bool(old and old.review_revision != obs.review_revision)
    superseded = bool(task.attempt and task.attempt.input_version != obs.review_revision)
    same_assignment = (policy.managed_delivery and old and old.assigned_review and obs.assigned_review
                       and task.stopped and task.attempt and task.attempt.review_inputs == obs.review_inputs
                       and old.review_inputs == obs.review_inputs and old.native_state == obs.native_state)
    if requested or task.started and (assigned or (changed or superseded) and not same_assignment):
        if not task.stopped:
            return Phase.FINALIZING
        task.question = task.review_result = None
        task.last_error = task.incident = task.review_url = ""
    own_publication = task.publication and task.publication.get("kind") == "review" and not task.stopped
    if obs.marked_comments and not (own_publication and not task.review_result):
        task.review_url = next(iter(obs.marked_comments))
        return Phase.COMPLETED if task.stopped else Phase.FINALIZING
    eligible = (policy.review_enabled and obs.assigned_review and obs.native_state in {"open", "opened"}
                and (not obs.prior_review or own_publication and obs.marked_comments))
    if not eligible:
        if not task.stopped:
            return Phase.FINALIZING
        return Phase.CANCELLED if task.started else Phase.PENDING
    if task.incident or task.last_error:
        return Phase.FAILED if task.stopped else Phase.FINALIZING
    result = task.review_result
    if result and task.stopped and result.get("status") == "needs_input" and result.get("missing") and not task.question:
        task.question = {"id": task.attempt.id, "kind": "evidence", "at": at * 1000,
                         "missing": result["missing"], "confirmed": result.get("confirmed", [])}
    if task.question:
        return Phase.WAITING_INPUT
    if result and not task.stopped:
        return Phase.FINALIZING
    return Phase.READY if task.stopped else Phase.RUNNING


def advance(before: Task, event: TaskEvent, policy: Policy) -> Transition | None:
    if event.task != before.ref:
        raise ValueError("event belongs to another task")
    if before.ref.kind.retired:
        return None
    task = before.model_copy(deep=True)
    task.budget_ms = task.budget_ms or policy.budget_ms
    at = event.at
    data = event.data
    old = task.observation
    attempt = task.attempt
    if event.kind in NATIVE_EVENTS:
        obs = event.native_observation(old)
        if obs == old and not (task.ref.kind == TaskKind.WORK and obs.native_state == "closed"):
            return None
        task.observation = obs
        if task.ref.kind == TaskKind.WORK:
            _issue_observed(task, obs, old, policy, at)
    elif event.kind in {EventKind.COMMENT_JUDGED, EventKind.MERGE_REQUESTED}:
        return None
    elif event.kind == EventKind.CLAIM:
        if before.phase != Phase.READY or not task.stopped or data.get("version") != before.version or not event.owner or not event.attempt_id:
            return None
        if not task.started and task.observation.routing_removal:
            task.last_removal = task.observation.routing_removal.ref
        task.generation += 1
        task.started = True
        task.last_error = ""
        task.retry_at = 0
        task.publication = None
        task.cleanup_done = ""
        task.attempt = Attempt(id=event.attempt_id, owner=event.owner, generation=task.generation,
                               input_version=event.source_version, role=task.ref.kind.value,
                               backend=policy.backend, host="local")
        if task.ref.kind == TaskKind.REVIEW:
            task.attempt.review_inputs = dict(task.observation.review_inputs)
        elif task.ref.kind == TaskKind.WORK and task.agreement:
            task.attempt.agreement_version = digest(task.agreement)
    elif event.kind == EventKind.CLOCK:
        if task.clock_at == at:
            return None
    elif event.kind == EventKind.FINALIZATION_FAILED:
        if task.ref.kind != TaskKind.WORK or task.manifest_ref != data["manifest"]:
            return None
        failure = FinalizationFailure(action=data["action"], target=data["target"], reason=data["reason"])
        if (failure.action == "release_workspace" and task.cleanup_due != failure.target
                or failure.action == "close" and task.phase != Phase.FINALIZING):
            return None
        task.restrictions["finalization"] = Restriction(
            kind="decision", source=event.id, at=at * 1000,
            message=f"{failure.action}: {failure.reason}", failure=failure,
        )
    elif event.kind == EventKind.RECEIPT:
        if data.get("action") == "checkout_capacity":
            if (task.ref.kind != TaskKind.WORK or not task.stopped or data["version"] != before.version
                    or not task.agreement or task.agreement.ref != data["contract"] or not old
                    or old.agreement != task.agreement or task.question or task.cancelled_ref
                    or not (before.phase == Phase.READY or
                            before.phase == Phase.WAITING_CONDITION and task.waiting_for_checkout())):
                return None
            task.intermediate = None
            if data.get("error"):
                task.incident = f"checkout_failed@{at}"
                task.last_error = data["error"]
            elif data.get("reason"):
                task.intermediate = dict(continue_after="checkout", contract=data["contract"],
                                         message=data["reason"], since=at)
        elif data.get("action") == "condition":
            wait = task.intermediate
            if (not wait or wait.get("continue_after") != "adapter" or wait["id"] != data.get("id")
                    or not task.stopped or task.phase != Phase.WAITING_CONDITION or task.restrictions
                    or task.question or task.cancelled_ref or task.ref.kind != TaskKind.WORK
                    or not attempt or attempt.id != event.attempt_id or attempt.owner != event.owner
                    or not task.agreement or data.get("contract", wait["contract"]) != task.agreement.ref
                    or not old or old.agreement != task.agreement or not task.owns_adapter_wait()):
                return None
            task.intermediate = None
            if data.get("error"):
                task.question = dict(id=wait["id"], kind="blocked", message=data["error"], at=at * 1000)
                _hold(task, "question", "decision", wait["id"], at * 1000, data["error"])
        elif data.get("action") == "release_workspace" and data.get("closure") == task.cleanup_due:
            task.cleanup_done = task.cleanup_due
        elif data.get("action") == "review_notice_failed":
            if (task.ref.kind != TaskKind.REVIEW or task.phase != Phase.WAITING_INPUT
                    or not task.question or task.question["id"] != data["question"] or task.question.get("notice_ref")):
                return None
            task.question = None
            task.last_error = data["reason"]
        elif data.get("action") == "request_input" and task.question and data.get("question") == task.question["id"]:
            task.question.update(notice_ref=event.evidence, at=data["posted_at"], native_id=data.get("native_id", 0))
        else:
            return None
    else:
        if not attempt or attempt.id != event.attempt_id or attempt.owner != event.owner or attempt.stopped:
            return None
        if (task.ref.kind == TaskKind.WORK and policy.versioned
                and event.kind in {EventKind.HANDOFF, EventKind.PUBLICATION, EventKind.SUBMITTED}
                and (task.observation.native_state == "closed"
                     or not attempt.owns_agreement(task.agreement, task.observation.agreement))):
            return None
        if event.kind == EventKind.ALLOCATING:
            attempt.allocation_intent = True
            attempt.workspace = data["workspace"]
            attempt.goal = data.get("goal")
        elif event.kind == EventKind.SESSION:
            if attempt.thread and data.get("thread") != attempt.thread:
                return None
            attempt.thread = data["thread"]
            attempt.turn = data.get("turn", attempt.turn)
            if data.get("model") is not None:
                attempt.model = data["model"]
            if data.get("effort") is not None:
                attempt.effort = data["effort"]
            if "tokens" in data:
                attempt.attempt_token_counts = data.get("attempt_token_counts", attempt.attempt_token_counts)
                attempt.tokens = {k: max(attempt.tokens.get(k, 0), int(v)) for k, v in data["tokens"].items()}
        elif event.kind == EventKind.HANDOFF and data.get("kind") == "checkout":
            if (task.phase != Phase.RUNNING or task.ref.kind != TaskKind.WORK or not task.agreement
                    or task.agreement.ref != data["contract"] or attempt.allocation_intent):
                return None
            task.intermediate = dict(continue_after="checkout", contract=data["contract"],
                                     message=data["message"], since=at)
        elif event.kind == EventKind.HANDOFF and data.get("kind") == "adapter":
            if (task.phase != Phase.RUNNING or task.ref.kind != TaskKind.WORK or not task.agreement
                    or task.agreement.ref != data.get("contract") or task.question or task.manifest):
                return None
            task.intermediate = dict(continue_after="adapter", id=data["id"], ticket=data["ticket"],
                                     contract=data["contract"], since=at)
        elif event.kind == EventKind.HANDOFF:
            task.question = {**details(data), "id": data["id"], "kind": data["kind"], "message": data["message"], "at": at * 1000}
            _hold(task, "question", "decision", data["id"], at * 1000, data["message"])
            if data.get("continue_after") == "merged":
                task.intermediate = {k: data[k] for k in ("url", "version", "continue_after")}
        elif event.kind == EventKind.PUBLICATION:
            task.publication = data
        elif event.kind == EventKind.SUBMITTED:
            attempt.submitted = data
            if task.ref.kind == TaskKind.REVIEW:
                task.review_result = data
        elif event.kind == EventKind.UNCERTAIN:
            task.incident = f"native_stop_unconfirmed@{at}"
            task.last_error = str(data.get("reason", "Native execution state is unknown"))
        elif event.kind == EventKind.ERROR:
            attempt.error = str(data.get("reason", "Execution failed"))
            task.last_error = attempt.error
        elif event.kind == EventKind.STOPPED:
            if not event.evidence:
                return None
            attempt.stopped = True
            attempt.stop_evidence = event.evidence
            if attempt.error:
                task.failures += 1
                if task.ref.kind == TaskKind.REVIEW or task.failures > 1 or not data.get("transient"):
                    task.incident = f"execution_failed@{at}"
                else:
                    task.retry_at = at + policy.retry_backoff_ms
            elif (task.ref.kind == TaskKind.WORK and attempt.submitted is None and not task.question and not task.manifest and before.phase == Phase.RUNNING
                  and not data.get("scheduled_stop")):
                task.last_error = "Execution stopped without a handoff or delivery"
                task.incident = f"missing_handoff@{at}"
            if task.ref.kind == TaskKind.WORK and policy.versioned and task.observation:
                _issue_observed(task, task.observation, task.observation, policy, at)
    if at < task.clock_at and event.kind == EventKind.CLOCK:
        _hold(task, "clock", "decision", "clock", task.clock_at * 1000, "Clock moved backwards")
    if _billable(before):
        end = min(at, before.retry_at) if before.stopped and before.retry_at > before.clock_at else at
        task.used_ms += max(0, end - task.clock_at)
    task.clock_at = max(at, task.clock_at)
    if task.ref.kind == TaskKind.REVIEW:
        task.phase = _review_phase(task, old, policy, at)
    else:
        task.phase = _issue_phase(task, policy, at)
        obs = task.observation
        task.cleanup_due = (obs.closed_at if obs and obs.closed_at and task.stopped and task.attempt
                            and policy.issue_cleanup and not task.cleanup_done
                            and task.phase in {Phase.COMPLETED, Phase.CANCELLED} else "")
    task.charging = _billable(task)
    changed = [name for name in type(task).model_fields if name not in {"version", "clock_at"}
               and getattr(before, name) != getattr(task, name)]
    if not changed:
        return None
    task.version += 1
    return Transition(before=before, after=task, event=event, changed=changed)
