"""Pure task reducer. Source transports and effect implementations live elsewhere."""
from __future__ import annotations

from symphony.domain import (
    Attempt, Decision, EventKind, FINAL_REVIEW_STATUSES, JudgeComment, JudgeQuestion, NATIVE_EVENTS, Observation, Phase,
    Policy, Restriction, Task, TaskEvent, TaskKind, Transition, digest,
)
from symphony.plan import plan_phase


def _hold(task: Task, key: str, kind: str, source: str, at: int, message: str = "",
          criteria: list[str] | None = None) -> None:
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
            if q.get("legacy_notice_digest"):
                _release(task, "handoff")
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
                if key == "external_routing" and not obs.routed:
                    deferred = True
                    continue
                _release(task, key)
                if key == "question" or key == "handoff" and task.question and task.question.get("legacy_notice_digest"):
                    task.question = None
        if task.incident and "incident" in keys and d.at > int(task.incident.rpartition("@")[2] or 0) * 1000:
            if not task.stopped:
                return False
            _clear_incident(task)
        return not deferred
    elif d.action == "budget" and type(data.get("add_ms")) is int and data["add_ms"] > 0:
        task.budget_ms += data["add_ms"]
    elif d.action == "deadline":
        deadline = data.get("deadline")
        if type(deadline) is int and deadline > max(task.deadline_ms or c.deadline or 0, d.at // 1000):
            task.deadline_ms = deadline
    elif d.action == "cancel" and isinstance(data.get("reason"), str) and data["reason"].strip():
        task.cancelled_ref = d.ref
    return True


def judge_comments(task: Task, obs: Observation | None, policy: Policy) -> list[JudgeComment]:
    if (task.ref.kind != TaskKind.WORK or not policy.versioned or not policy.issue_enabled
            or not obs or obs.source != task.ref.source or obs.native_state == "closed" or obs.closed_at
            or not (obs.routed or obs.board_member or task.started)
            or not task.agreement or task.agreement != obs.agreement
            or obs.assignees != [task.agreement.authorizer]
            or policy.assignee not in ("", task.agreement.authorizer, obs.source_data.get("owner_login"))
            or "reopen" in task.restrictions):
        return []
    version = digest(task.agreement)
    return [comment for comment in obs.judge_comments if comment.actor == task.agreement.authorizer
            and comment.agreement_version == version]


def judge_comment(task: Task, obs: Observation | None, ref: str, policy: Policy) -> JudgeComment | None:
    return next((comment for comment in judge_comments(task, obs, policy) if comment.ref == ref), None)


def judged_decision(task: Task, obs: Observation | None, event: TaskEvent, policy: Policy) -> Decision | None:
    comment = judge_comment(task, obs, event.evidence, policy)
    if (not comment or digest(comment) != event.source_version or comment.actor != event.actor
            or comment.ref in task.consumed):
        return None
    action = event.data.get("action")
    if action == "reply":
        question = JudgeQuestion.from_task(task.question)
        if (not question or comment.question != question
                or (comment.at, comment.native_id) <= (question.at, question.native_id)):
            return None
        data = {"question": question.id, "native_id": comment.native_id, "body": comment.body}
    elif action == "resume":
        data = {"release_earlier_pauses": True}
    elif action == "pause":
        # A newer explicit resume may already have run while the model was deciding.
        if task.judged_resume_at >= comment.at or any(
            d.action in {"resume", "release"} and d.data.get("release_earlier_pauses")
            and d.actor == comment.actor and d.contract == task.agreement.ref and d.at >= comment.at
            for d in obs.decisions
        ):
            return None
        data = {}
    else:
        return None
    return Decision(action=action, ref=comment.ref, actor=comment.actor, at=comment.at,
                    contract=task.agreement.ref, data=data)


def _clear_incident(task: Task) -> None:
    task.incident = task.last_error = ""
    task.incident_epoch = None
    task.failures = task.retry_at = 0


def _billable(task: Task) -> bool:
    if not task.started:
        return False
    if not task.stopped:
        return True
    if task.phase != Phase.WAITING_CONDITION:
        return False
    if task.retry_at > task.clock_at:
        return True
    if task.ref.kind == TaskKind.MEMBER and task.observation:
        facts = task.observation.source_data.get("plan", {})
        publication = task.observation.source_data.get("publication_operation") or {}
        return bool(publication.get("status") == "pending" or (
            facts.get("role") and task.attempt and task.attempt.submitted
            and task.attempt.input_version == facts.get("binding_sha")))
    return False


def _recover_member(task: Task, facts: dict) -> None:
    if not task.stopped or not task.incident or facts.get("gap") or facts.get("holds"):
        return
    released = task.incident in facts.get("released_incidents", [])
    reworked = facts.get("epoch") and task.incident_epoch is not None and facts["epoch"] != task.incident_epoch
    if released or reworked:
        _clear_incident(task)


def _issue_observed(task: Task, obs: Observation, old: Observation | None, policy: Policy, at: int) -> None:
    time_us = at * 1000
    if policy.versioned and old and old.closed_at and not obs.closed_at:
        _hold(task, "reopen", "decision", old.closed_at, time_us, "Confirm reopened task")
    if not obs.closed_at:
        task.retained_acceptance = None
    if task.question and "legacy_notice" in obs.source_data:
        legacy_notice = obs.source_data["legacy_notice"]
        if legacy_notice and legacy_notice["id"] == task.question["id"]:
            task.question.update(legacy_notice)
        elif task.question.get("legacy_notice_digest") and not task.question.get("legacy_notice_replaced"):
            for key in ("notice_ref", "at", "native_id"):
                task.question.pop(key, None)
            if obs.native_state != "closed":
                task.question["legacy_notice_retry"] = True
    if not policy.versioned and old and task.incident and task.stopped and obs.routed and (
            not old.routed or old.closed_at and not obs.closed_at):
        _clear_incident(task)
    if policy.versioned:
        new = obs.agreement
        if new and new != task.agreement:
            previous = task.agreement
            if previous is None or previous.authorizer == new.authorizer:
                task.agreement = new
                task.deadline_ms = new.deadline
                task.last_reply = None
                task.judged_resume_at = 0
                if previous is None and not task.started and new.budget_ms:
                    task.budget_ms = new.budget_ms
                task.manifest_ref = task.accepted_ref = task.acceptance_source = task.cancelled_ref = ""
                task.manifest = []
                task.publication = None
        if new is None or new != task.agreement:
            _hold(task, "agreement", "decision", obs.source.key, time_us, "Confirm the current task agreement")
        else:
            _release(task, "agreement")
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
                if key in obs.dependencies_met:
                    _release(task, "dependency:" + key)
                else:
                    _hold(task, "dependency:" + key, "dependency", new.ref, time_us,
                          criteria=dep.get("scope", []))
        refs = {d.ref for d in obs.decisions}
        if task.manifest_ref and task.manifest_ref not in refs:
            _hold(task, "manifest_source", "decision", task.manifest_ref, time_us, "Verify changed delivery manifest")
        else:
            _release(task, "manifest_source")
        if task.acceptance_source and task.acceptance_source not in refs:
            task.accepted_ref = task.acceptance_source = ""
        if task.cancelled_ref and task.cancelled_ref not in refs:
            _hold(task, "cancel_source", "decision", task.cancelled_ref, time_us)
        else:
            _release(task, "cancel_source")
    if task.intermediate:
        url = task.intermediate.get("url")
        if (task.intermediate.get("continue_after") == "merged" and url in obs.delivered
                and obs.versions.get(url) == task.intermediate.get("version")):
            task.intermediate = None
            task.question = None
            _release(task, "question")
            _release(task, "handoff")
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
            obs.artifact_kinds.get(item.url) == item.kind and obs.versions.get(item.url) == item.version and item.url in obs.delivered
            and (item.kind == "report" or accepted_before_migration and item.checks and item.review or (
                (proof := obs.change_evidence.get(item.url, {})).get("head") == item.version
                and proof.get("checks") and proof.get("review")))
            for item in task.manifest
        )
    else:
        task.delivery_ready = False


def _issue_phase(task: Task, policy: Policy, at: int) -> Phase:
    obs = task.observation
    if not obs:
        return Phase.PENDING
    contract = task.agreement
    if (policy.versioned and not task.stopped
            and (obs.agreement != contract or not task.attempt.bound_to(contract))):
        return Phase.FINALIZING
    owner_ok = not policy.assignee or obs.assignees == [policy.assignee] or (
        len(obs.assignees) == 1 and obs.source_data.get("owner_login") == policy.assignee)
    if task.started and not owner_ok:
        _hold(task, "owner", "decision", obs.source.key, at * 1000)
    else:
        _release(task, "owner")
    if task.started and task.used_ms >= task.budget_ms:
        _hold(task, "budget", "budget", "budget", at * 1000, "Execution budget exhausted")
    else:
        _release(task, "budget")
    deadline = task.deadline_ms or (contract.deadline if contract else None)
    if deadline and at >= deadline:
        _hold(task, "deadline", "decision", contract.ref, deadline * 1000)
    else:
        _release(task, "deadline")
    if obs.closed_at and task.stopped and task.attempt and policy.issue_cleanup and task.cleanup_done != obs.closed_at:
        task.cleanup_due = obs.closed_at
    else:
        task.cleanup_due = ""
    closed = obs.native_state == "closed"
    valid = owner_ok and not any(k in task.restrictions for k in (
        "agreement", "reopen", "manifest_source", "cancel_source"))
    merged = bool(contract and contract.acceptance_mode == "merge" and len(task.manifest) == 1
                  and task.manifest[0].kind == "mr")
    accepted = task.delivery_ready and (merged or (task.accepted_ref and task.accepted_ref == task.manifest_ref))
    if valid and task.cancelled_ref and accepted:
        _hold(task, "conclusion_conflict", "decision", task.cancelled_ref, at * 1000)
        return Phase.WAITING_INPUT
    _release(task, "conclusion_conflict")
    accepted = accepted and all(r.kind in {"pause", "budget", "review", "acceptance"} for r in task.restrictions.values())
    if valid and (task.cancelled_ref or accepted):
        if closed and task.stopped:
            return Phase.CANCELLED if task.cancelled_ref else Phase.COMPLETED
        return Phase.FINALIZING
    if closed:
        if not policy.versioned:
            return Phase.COMPLETED if task.stopped else Phase.FINALIZING
        return Phase.WAITING_INPUT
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
    if task.question and task.question.get("legacy_notice_retry") and not task.intermediate:
        return Phase.WAITING_INPUT
    blocked = {c for r in restrictions for c in r.criteria}
    if (task.intermediate or any(not r.criteria and r.kind == "dependency" for r in restrictions)
            or (contract and set(contract.criteria).issubset(blocked))):
        return Phase.WAITING_CONDITION
    if task.manifest:
        return Phase.AWAITING_ACCEPTANCE if task.delivery_ready else Phase.WAITING_CONDITION
    if task.question:
        return Phase.WAITING_INPUT
    if not policy.versioned and task.stopped and task.attempt and task.attempt.submitted is not None:
        return Phase.WAITING_CONDITION
    return Phase.READY if task.stopped else Phase.RUNNING


def _review_phase(task: Task, old: Observation | None, policy: Policy, at: int) -> Phase:
    obs = task.observation
    if not obs:
        return Phase.PENDING
    changed = bool(old and (old.review_revision != obs.review_revision or not old.assigned_review and obs.assigned_review))
    marker_removed = bool(old and old.marked_comments and not obs.marked_comments)
    superseded = bool(task.attempt and task.attempt.input_version != obs.review_revision)
    if (changed or marker_removed or superseded) and task.started:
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
    owners = obs.source_data.get("plan_owners", [])
    if owners:
        if not task.stopped:
            return Phase.FINALIZING
        return Phase.WAITING_INPUT if len(owners) != 1 or owners[0].startswith("unconfirmed:") else Phase.WAITING_CONDITION
    if task.incident or task.last_error:
        return Phase.FAILED if task.stopped else Phase.FINALIZING
    result = task.review_result
    if result and task.stopped:
        if result.get("status") in FINAL_REVIEW_STATUSES:
            if not policy.publish_results:
                return Phase.COMPLETED
            url, body = result.get("url", ""), result.get("body", "")
            if url and body and obs.marked_comments.get(url) == body:
                task.review_url = url
                return Phase.COMPLETED
            if task.phase != Phase.COMPLETED:
                return Phase.FINALIZING
        elif result.get("status") == "needs_input":
            if result.get("missing") and not task.question:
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
    task = before.model_copy(deep=True)
    task.budget_ms = task.budget_ms or policy.budget_ms
    at = event.at
    data = event.data
    old = task.observation
    attempt = task.attempt
    if event.kind in NATIVE_EVENTS:
        obs = event.native_observation(old)
        if obs == old and not (task.ref.kind == TaskKind.REVIEW and task.merge_cleanup == "pending"
                               and task.stopped and obs.native_state == "merged"):
            return None
        task.observation = obs
        if (task.ref.kind == TaskKind.REVIEW and not task.merge_cleanup and obs.native_state == "merged"
                and obs.source_data.get("merge_cleanup_enabled") is True
                and (old and old.native_state != "merged" or obs.source_data.get("merge_cleanup_scan") is True)):
            task.merge_cleanup = "pending"
        if task.ref.kind == TaskKind.MEMBER:
            facts = obs.source_data.get("plan") or {}
            if not task.started:
                task.budget_ms = facts.get("budget_ms") or task.budget_ms
            prior = old.source_data.get("plan", {}) if old else {}
            if task.incident and task.incident_epoch is None:
                task.incident_epoch = prior.get("epoch", "")
            _recover_member(task, facts)
        if task.ref.kind == TaskKind.WORK:
            _issue_observed(task, obs, old, policy, at)
    elif event.kind == EventKind.COMMENT_JUDGED:
        decision = judged_decision(task, old, event, policy)
        if decision is None or not _decision(task, decision, old):
            return None
        task.consumed.append(decision.ref)
        if decision.action == "resume":
            task.judged_resume_at = max(task.judged_resume_at, decision.at)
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
        task.attempt = Attempt(id=event.attempt_id, owner=event.owner, generation=task.generation,
                               input_version=event.source_version, role=task.ref.kind.value,
                               backend=policy.backend, host=data.get("host", policy.host))
        if task.ref.kind == TaskKind.MEMBER:
            task.attempt.role = task.observation.source_data["plan"]["role"]
        elif task.ref.kind == TaskKind.REVIEW:
            task.attempt.review_inputs = dict(task.observation.review_inputs)
        elif task.ref.kind == TaskKind.WORK and task.agreement:
            task.attempt.agreement_version = digest(task.agreement)
    elif event.kind == EventKind.CLOCK:
        if task.clock_at == at:
            return None
    elif event.kind == EventKind.MERGE_REQUESTED:
        if task.ref.kind != TaskKind.REVIEW or task.merge_cleanup:
            return None
        task.merge_cleanup = "pending"
    elif event.kind == EventKind.RECEIPT:
        if data.get("action") == "release_workspace" and data.get("closure") == task.cleanup_due:
            task.cleanup_done = task.cleanup_due
        elif data.get("action") == "merge_cleanup" and task.merge_cleanup == "queued":
            task.merge_cleanup = "done"
        elif data.get("action") == "request_input" and task.question and data.get("question") == task.question["id"]:
            task.question.update(notice_ref=event.evidence, at=data["posted_at"], native_id=data.get("native_id", 0))
            if task.question.pop("legacy_notice_retry", False):
                task.question["legacy_notice_replaced"] = True
        else:
            return None
    else:
        if not attempt or attempt.id != event.attempt_id or attempt.owner != event.owner or attempt.stopped:
            return None
        if (task.ref.kind == TaskKind.WORK and policy.versioned
                and event.kind in {EventKind.HANDOFF, EventKind.PUBLICATION, EventKind.SUBMITTED}
                and (task.observation.agreement != task.agreement or not attempt.bound_to(task.agreement))):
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
        elif event.kind == EventKind.HANDOFF:
            task.question = {"id": data["id"], "kind": data["kind"], "message": data["message"], "at": at * 1000}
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
                retries = 1
                if task.ref.kind == TaskKind.MEMBER:
                    retries = (task.observation.source_data.get("plan", {}).get("policy") or {}).get("max_retries", 0)
                if task.ref.kind == TaskKind.REVIEW or task.failures > retries or not data.get("transient"):
                    task.incident = f"execution_failed@{at}"
                else:
                    task.retry_at = at + policy.retry_backoff_ms
            elif (task.ref.kind == TaskKind.MEMBER and not attempt.submitted and not task.publication
                  and before.phase == Phase.RUNNING and not data.get("scheduled_stop")):
                task.last_error = "Member execution stopped without submitting its bound work"
                task.incident = f"missing_handoff@{at}"
            elif (task.ref.kind == TaskKind.WORK and attempt.submitted is None and not task.question and not task.manifest and before.phase == Phase.RUNNING
                  and not data.get("scheduled_stop")):
                task.last_error = "Execution stopped without a handoff or delivery"
                task.incident = f"missing_handoff@{at}"
            if task.ref.kind == TaskKind.WORK and policy.versioned and task.observation:
                _issue_observed(task, task.observation, task.observation, policy, at)
        if task.ref.kind == TaskKind.MEMBER and task.incident and task.observation:
            facts = task.observation.source_data.get("plan", {})
            if task.incident_epoch is None:
                task.incident_epoch = facts.get("epoch", "")
            _recover_member(task, facts)
    if at < task.clock_at and event.kind == EventKind.CLOCK:
        _hold(task, "clock", "decision", "clock", task.clock_at * 1000, "Clock moved backwards")
    if _billable(before):
        end = min(at, before.retry_at) if before.stopped and before.retry_at > before.clock_at else at
        task.used_ms += max(0, end - task.clock_at)
    task.clock_at = max(at, task.clock_at)
    if task.ref.kind == TaskKind.REVIEW:
        task.phase = _review_phase(task, old, policy, at)
        if (task.merge_cleanup == "pending" and task.stopped
                and task.observation and task.observation.native_state == "merged"):
            task.merge_cleanup = "queued"
    elif task.ref.kind == TaskKind.WORK:
        task.phase = _issue_phase(task, policy, at)
    else:
        task.phase = plan_phase(task)
    task.charging = _billable(task)
    changed = [name for name in type(task).model_fields if name not in {"version", "clock_at"}
               and getattr(before, name) != getattr(task, name)]
    if not changed:
        return None
    task.version += 1
    return Transition(before=before, after=task, event=event, changed=changed)
