from __future__ import annotations

import re

from symphony.domain import Phase, Task, TaskKind, TaskRef, digest
from symphony.settings import Service
from symphony.tracker.decisions import draft_contract, trailer
from symphony.tracker.repository import RepositoryPlatform


def status(tasks: list[Task], url: str, service: Service, *, actions: dict[str, list[dict[str, str]]] | None = None) -> dict:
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
                         last_reply=task.last_reply,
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


def _decision(action, data, platform, obs, task, *, retry_release=False):
    if not isinstance(data, dict):
        raise ValueError("Decision input must be a JSON object")
    if action == "start" and not data:
        if obs.agreement or obs.routing_removal and not obs.routed:
            raise ValueError("Already authorized or routing withdrawn; check the current Issue")
        draft = draft_contract(obs.description, obs.source_data["labels"], obs.assignees[0],
                               finalize=platform.policy.managed_delivery)
        if not draft or platform.issue_labels != ["symphony:ready"]:
            raise ValueError("A valid Issue contract and the standard ready route are required")
        if missing := platform.unavailable_projects(draft["deliverables"], draft.get("dependencies", [])):
            raise ValueError("Unregistered projects or missing managed Review: " + ", ".join(missing))
        return {"action": "authorize", "data": draft}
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
        if (data != {} or not owner.isdecimal() or not platform.review_publisher
                or not platform.policy.publish_results or not obs.marked_comments
                or obs.native_state != platform.open_state or task and not task.stopped):
            raise ValueError("Rereview requires an open change, a published result and a configured owner")
        previous = next(iter(obs.marked_comments))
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
    if action == "start":
        await platform.check_start(ref, decision["data"], obs.source_data["labels"])
    if await platform.api.current_user() != owner:
        raise ValueError("This command must run as the assigned owner")
    preview = {"issue": url, "owner": owner, "action": action, "data": decision["data"],
               "contract": decision.get("contract"), "manifest": task.manifest_ref if task else ""}
    fingerprint = digest([preview, [d.ref for d in obs.decisions], task.question if task else None,
                          task.incident if task else None, obs.versions, obs.marked_comments, obs.routing_removal.ref if obs.routing_removal else "",
                          {k: r.source for k, r in task.restrictions.items()} if task else {}])
    if apply is None:
        return {**preview, "fingerprint": fingerprint}
    if apply != fingerprint:
        raise ValueError("Stale decision preview; read the source and preview again")
    if action == "start" and not obs.routed and not obs.board_member:
        await platform.set_labels(ref, {"symphony:todo"}, set())
    reason = data.get("reason") or data.get("body") or ""
    message = f"Symphony · {action}" + (f"\n\n{reason}" if reason else "")
    if "<!--" in message:
        raise ValueError("Decision text must be plain Markdown")
    await platform.add_note(ref, message + "\n\n" + trailer("workflow", decision), False)
    current = (await platform.read_tasks(ref))[0][1]
    if action == "start":
        if current.routed and current.agreement and current.agreement.authorizer == owner and (
                current.agreement.source_version == digest([decision["data"], None])):
            return {**preview, "recorded": current.agreement.ref}
    elif current.agreement == obs.agreement:
        for row in current.decisions:
            if (row.actor == owner and row.contract == (preview["contract"] or "") and row.action == action
                    and row.data == decision["data"] and row not in obs.decisions):
                return {**preview, "recorded": row.ref}
    raise ValueError("Decision not confirmed; inspect the source before retrying")
