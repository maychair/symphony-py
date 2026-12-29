from __future__ import annotations

import asyncio
import re

from symphony.domain import Agreement, Phase, Task, TaskKind, TaskRef, digest
from symphony.settings import Service
from symphony.tracker.decisions import draft_contract, trailer
from symphony.tracker.repository import NativeRequestError, RepositoryPlatform


def status(tasks: list[Task], url: str, service: Service, *, actions: dict[str, list[dict[str, str]]] | None = None,
           warned: set[str] | None = None) -> dict:
    routes = {}
    for name, _, _, _, raw in service.workflows():
        tracker = raw.get("tracker") or {}
        review = (tracker.get("provider") or {}).get("review_lane") or {}
        routes[name] = {"work": tracker.get("disabled") is not True,
                        "review": review.get("enabled") is True and review.get("disabled") is not True}
    rows = []
    for task in tasks:
        obs = task.observation
        if not obs or task.ref.kind.retired or (url and obs.url != url.replace("/-/work_items/", "/-/issues/")):
            continue
        enabled = routes.get(task.ref.source.platform_id, {}).get(task.ref.kind, False)
        pending = (actions or {}).get(task.ref.key, [])
        unresolved_close = obs.native_state == "closed" and (not task.stopped or pending or "finalization" in task.restrictions)
        if not url and not task.cleanup_due and not unresolved_close and (not enabled or task.phase in {Phase.COMPLETED, Phase.CANCELLED}
                                                or obs.native_state == "closed" and not task.started and not task.agreement
                                                or task.phase == Phase.PENDING and not obs.routed):
            continue
        question = task.question or {}
        blocking = enabled and (task.phase == Phase.AWAITING_ACCEPTANCE or task.phase == Phase.WAITING_INPUT and (
            obs.native_state != "closed" and question.get("kind") == "decision" or
            any(key != "question" and r.kind == "decision" and not r.criteria
                for key, r in task.restrictions.items())))
        delivery = []
        for item in task.manifest:
            proof = obs.change_evidence.get(item.url, {})
            delivery.append(dict(url=item.url, version=item.version, current=obs.versions.get(item.url),
                                 delivered=item.url in obs.delivered, checks=proof.get("checks"),
                                 review=proof.get("review"), prior_review=proof.get("prior_review"),
                                 feedback=proof.get("feedback"), responses=proof.get("responses"),
                                 merged_by=proof.get("merged_by")))
        rows.append(dict(url=obs.url, title=obs.title, kind=task.ref.kind, phase=task.phase, version=task.version,
                         enabled=enabled, task_updated_at_ms=task.clock_at, active=not task.stopped,
                         native_state=obs.native_state, closed_at=obs.closed_at, closed_by=obs.source_data.get("closed_by"),
                         agreement=task.agreement.model_dump() if task.agreement else None,
                         last_reply=task.last_reply, used_ms=task.used_ms, budget_ms=task.budget_ms,
                         budget_warned=task.budget_reached or (warned is not None and task.ref.key in warned),
                         progress=obs.source_data.get("progress"), restrictions={
                             k: r.model_dump() for k, r in task.restrictions.items()},
                         waiting=task.intermediate, question=question or None, needs_decision=blocking, error=task.last_error or None,
                         rework=task.rework_requests,
                         unregistered_projects=obs.source_data.get("unregistered_projects", []),
                         manifest=task.manifest_ref or None, delivery=delivery, accepted=task.acceptance_source or None,
                         cancelled=task.cancelled_ref or None, finalized=obs.source_data.get("finalized"),
                         pending_actions=pending,
                         review=(task.review_result or {}).get("status"), review_url=task.review_url or None,
                         release_pending=bool(task.cleanup_due), released=bool(task.cleanup_done)))
    return {"configured": routes, "tasks": rows}


def _previous_contract(task, obs):
    prior = obs.source_data.get("previous_contract")
    return (task and task.agreement) or obs.agreement or (Agreement.model_validate(prior) if prior else None)


def _authorization(action, data, platform, obs, task):
    previous = _previous_contract(task, obs)
    holds = task.restrictions if task else {}
    # A never-authorized pending Issue also gets an automatic agreement hold.
    prior = (previous or obs.routing_removal or task and (
        task.started or task.last_removal or "external_routing" in holds
        or "agreement" in holds and task.phase != Phase.PENDING))
    if action == "start":
        if data or prior:
            raise ValueError("Expected {} for a first start. Check prior authorization or use amend")
        if platform.issue_labels != ["symphony:ready"]:
            raise ValueError("The standard ready route is required to start")
    else:
        if set(data) - {"description", "reason"} or any(
                not isinstance(value, str) or not value.strip() or "<!--" in value or "\0" in value
                for value in data.values()):
            raise ValueError("Amend accepts only a nonempty description and optional plain-text reason")
        for value in data.values():
            platform.validate_issue_text(value)
        if not prior:
            raise ValueError("Use start for a new Issue")
        if not platform.policy.versioned or not platform.policy.assignee:
            raise ValueError("Amend requires a versioned Issue with a configured owner")
        if previous and previous.authorizer != obs.assignees[0]:
            raise ValueError("Only the original authorizer can amend the agreement")
        pending = [holds[k] for k in ("agreement", "external_routing") if k in holds]
        grant = obs.authorization
        if (obs.agreement and obs.routed and data.get("description", obs.description) == obs.description
                and (not pending or grant and all(grant.at > r.at for r in pending))):
            raise ValueError("The current agreement is already authorized and routed")
    target_body = data.get("description", obs.description)
    draft = draft_contract(target_body, obs.source_data["labels"], obs.assignees[0],
                           finalize=platform.policy.managed_delivery)
    if not draft:
        raise ValueError("A valid Issue contract is required")
    if missing := platform.unavailable_projects(draft["deliverables"], draft.get("dependencies", [])):
        raise ValueError("Unregistered projects or missing managed Review: " + ", ".join(missing))
    decision = {"action": "authorize", "data": draft}
    if previous:
        decision["contract"] = previous.ref
    return decision


async def _amend_write(request):
    # Transport failures can lose a successful reply. The caller reads the
    # source after each write and never retries an ambiguous mutation.
    try:
        await request
    except NativeRequestError as error:
        if error.identity_failure or error.status is not None and error.status < 500:
            raise
    except TimeoutError:
        pass


async def _prepare_amendment(platform, obs, target_body, add_labels):
    ref = obs.source
    labels = set(obs.source_data["labels"])

    async def verify(body, expected):
        current = await platform.object(ref)
        if (current["description"] != body or current["assignees"] != obs.assignees
                or not platform.policy.allows_assignee(current["assignees"], current.get("owner_login"))
                or current["state"] != platform.open_state or set(current["labels"]) != expected):
            raise ValueError("Issue update not confirmed; inspect the source before retrying")

    # Recheck after potentially slow prerequisite reads. Never roll back by
    # overwriting a competing edit or retry a write with an unknown outcome.
    await verify(obs.description, labels)
    if target_body != obs.description:
        await _amend_write(platform.update_issue_description(ref, target_body))
        await verify(target_body, labels)
    if add_labels:
        await _amend_write(platform.set_labels(ref, add_labels, set()))
        await verify(target_body, labels | add_labels)
    if platform.provider == "github":
        # Native comments must be newer than the second-resolution edit or
        # removal, including changes made just before an in-place amendment.
        await asyncio.sleep(1)
        await verify(target_body, labels | add_labels)


def _decision(action, data, platform, obs, task, *, retry_release=False):
    if not isinstance(data, dict):
        raise ValueError("Decision input must be a JSON object")
    if action in {"start", "amend"}:
        return _authorization(action, data, platform, obs, task)
    contract = obs.agreement
    if not contract or not task or task.agreement != contract or not (obs.routed or retry_release):
        raise ValueError("No current routed agreement in Symphony")
    if action == "reply" and set(data) == {"body"} and isinstance(data["body"], str) and data["body"].strip():
        question = task.question
        if not question or not question.get("notice_ref") or question["kind"] == "review":
            raise ValueError("No outstanding decision to answer")
        data = {**data, "question": question["id"]}
    elif action == "accept" and not data:
        current = next((d for d in reversed(obs.decisions) if d.action == "manifest"), None)
        if (not task.manifest_ref or contract.acceptor != obs.assignees[0] or not task.manifest
                or task.accepted_ref or not current or current.ref != task.manifest_ref
                or any(obs.versions.get(x.url) != x.version for x in task.manifest)):
            raise ValueError("Expected the current, unaccepted delivery")
        data = {"manifest": task.manifest_ref}
    elif action == "resume" and set(data) == {"restrictions"}:
        keys = data["restrictions"]
        allowed = {k for k, r in task.restrictions.items()
                   if r.kind == "pause" or k in {"external_routing", "reopen", "finalization"}}
        if task.question and task.question["kind"] == "blocked":
            allowed.add("question")
        if task.incident:
            allowed.add("incident")
        if not isinstance(keys, list) or not keys or not all(isinstance(k, str) and k in allowed for k in keys):
            raise ValueError("Name the current restrictions to release")
    elif action == "budget":
        if set(data) != {"add_ms"} or type(data["add_ms"]) is not int or data["add_ms"] <= 0:
            raise ValueError("Budget requires only add_ms as a positive integer")
    elif action == "rework" and set(data) == {"criteria", "reason"}:
        criteria = data["criteria"]
        if (contract.acceptor != obs.assignees[0] or not isinstance(criteria, list) or not criteria
                or not all(c in contract.criteria for c in criteria)
                or not isinstance(data["reason"], str) or not data["reason"].strip()):
            raise ValueError("Rework requires current criteria and evidence")
        data = {**data, "changes": []}
    elif action == "cancel" and set(data) == {"reason"}:
        if not isinstance(data["reason"], str) or not data["reason"].strip():
            raise ValueError("Provide the confirmed reason for cancellation")
    elif action != "pause" or data:
        raise ValueError("Invalid decision input; see --help")
    return {"action": action, "contract": contract.ref, "data": data}


async def decide(service: Service, tasks: list[Task], url: str, action: str, data: dict, apply: str | None) -> dict:
    url = url.replace("/-/work_items/", "/-/issues/")
    platforms = [repo.platform for repo in service.repositories if isinstance(repo.platform, RepositoryPlatform)]
    review = action == "rereview"
    for platform in platforms:
        if review:
            if platform.policy.review_enabled and (number := platform.change_number(url)):
                ref = platform.source(platform.change_kind, number)
                break
        else:
            match = re.fullmatch(re.escape(platform.web_base + platform.web_issue_route) + r"([1-9][0-9]*)", url)
            if match and platform.policy.issue_enabled:
                ref = platform.source("issue", match[1])
                break
    else:
        raise ValueError("Expected a registered PR/MR for rereview or an enabled repository Issue")
    target = TaskRef(source=ref, kind=TaskKind.REVIEW if review else TaskKind.WORK)
    task = next((t for t in tasks if t.ref == target), None)
    obs = (await platform.read_tasks(ref))[0][1]
    if review:
        owner = platform.policy.assignee
        previous = obs.source_data.get("evidence_notice") or next(iter(obs.marked_comments), "")
        if (data != {} or not owner.isdecimal() or not platform.review_publisher
                or not platform.policy.publish_results or not previous
                or obs.native_state != platform.open_state or task and not task.stopped):
            raise ValueError("Rereview requires an open change, a published result or current evidence notice, and a configured owner")
        decision = {"action": action, "data": {"previous": previous, "revision": obs.review_inputs}}
    else:
        restriction = task.restrictions.get("finalization") if task else None
        failure = restriction.failure if restriction else None
        direct_release_failed = (
            failure and failure.action == "release_workspace" and failure.target == obs.closed_at
            and obs.closed_at and platform.policy.issue_cleanup
            and task and task.observation and obs.closed_at == task.observation.closed_at
            and task.stopped and task.attempt and task.attempt.stop_evidence and not task.cleanup_done
        )
        retry_release = (action == "resume" and data == {"restrictions": ["finalization"]}
                         and obs.native_state == "closed" and (obs.source_data.get("finalized") is True or direct_release_failed))
        if ((obs.native_state != platform.open_state and not retry_release) or len(obs.assignees) != 1
                or not platform.policy.allows_assignee(obs.assignees, obs.source_data.get("owner_login"))):
            raise ValueError("An open Issue assigned to the configured owner is required")
        owner = obs.assignees[0]
        decision = _decision(action, data, platform, obs, task, retry_release=retry_release)
    if action in {"start", "amend"}:
        await platform.check_start(ref, decision["data"], obs.source_data["labels"])
    if await platform.api.current_user() != owner:
        raise ValueError("This command must run as the assigned owner")
    preview = {"issue": url, "owner": owner, "action": action, "data": decision["data"],
               "contract": decision.get("contract"), "manifest": task.manifest_ref if task else ""}
    if action == "amend":
        previous = _previous_contract(task, obs)
        target_body = data.get("description", obs.description)
        labels = set(obs.source_data["labels"])
        # Unlike adding ready, adding todo cannot implicitly authorize an Issue
        # before the owner posts the reviewed contract.
        routes = set(platform.issue_labels)
        if routes == {"symphony:ready"} and not routes <= labels:
            routes = {"symphony:todo"}
        if routes - labels:
            await platform.check_start(ref, decision["data"], sorted(labels | routes))
        preview.update(previous_contract=previous.model_dump() if previous else None,
                       description_changed=target_body != obs.description,
                       description_version=digest(obs.description), reason=data.get("reason"),
                       labels=sorted(labels), add_labels=sorted(routes - labels))
    fingerprint = digest([preview, [d.ref for d in obs.decisions], task.question if task else None,
                          task.incident if task else None, obs.versions, obs.marked_comments, obs.routing_removal.ref if obs.routing_removal else "",
                          {k: r.source for k, r in task.restrictions.items()} if task else {}])
    if apply is None:
        return {**preview, "fingerprint": fingerprint}
    if apply != fingerprint:
        raise ValueError("Stale decision preview; read the source and preview again")
    reason = data.get("reason") or data.get("body") or ""
    message = f"Symphony · {action}" + (f"\n\n{reason}" if reason else "")
    if "<!--" in message:
        raise ValueError("Decision text must be plain Markdown")
    note = message + "\n\n" + trailer("workflow", decision)
    if action == "amend":
        await _prepare_amendment(platform, obs, target_body, set(preview["add_labels"]))
        await _amend_write(platform.add_note(ref, note, False))
    else:
        if action == "start" and not obs.routed and not obs.board_member:
            await platform.set_labels(ref, {"symphony:todo"}, set())
        await platform.add_note(ref, note, False)
    current = (await platform.read_tasks(ref))[0][1]
    if action in {"start", "amend"}:
        if current.routed and current.agreement and current.agreement.authorizer == owner and (
                current.agreement.source_version == digest([decision["data"], None])
                and current.native_state == platform.open_state and current.assignees == [owner]
                and current.description == data.get("description", obs.description)
                and current.authorization and current.authorization.contract == (preview["contract"] or "")
                and current.authorization not in obs.decisions):
            return {**preview, "recorded": current.agreement.ref}
    elif current.agreement == obs.agreement:
        for row in current.decisions:
            if (row.actor == owner and row.contract == (preview["contract"] or "") and row.action == action
                    and row.data == decision["data"] and row not in obs.decisions):
                return {**preview, "recorded": row.ref}
    raise ValueError("Decision not confirmed; inspect the source before retrying")
