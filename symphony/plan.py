"""Validate sealed native plan graphs and derive version-bound member and parent decisions."""
from __future__ import annotations

import json
import re
from graphlib import CycleError, TopologicalSorter

from symphony.domain import EventKind, Phase, TaskKind, canonical, digest


class PlanGap(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise PlanGap(reason)


def block(text, name):
    token = r"<!--\s*symphony-" + re.escape(name) + r"(?=\s|-->)"
    matches = re.findall(token + r"\s+(\{.*?\})\s*-->", text or "", re.S)
    if not re.search(token, text or ""):
        return None
    require(len(re.findall(token, text)) == len(matches) == 1, "Missing or duplicate " + name)
    try:
        payload = json.loads(matches[0])
    except ValueError as exc:
        raise PlanGap("Invalid " + name) from exc
    require(isinstance(payload, dict), "Invalid " + name + " structure")
    return payload


def positive(x):
    return type(x) is int and x > 0


def names(items):
    return (isinstance(items, list) and bool(items) and all(isinstance(s, str) and s.strip() for s in items)
            and len(set(items)) == len(items))


def work(value):
    require(isinstance(value, dict) and set(value) == {"host", "provider", "repository_id", "kind", "number"},
            "Incomplete native work identity")
    require(value["provider"] in {"gitlab", "github"} and value["kind"] == "issue" and positive(value["number"])
            and isinstance(value["repository_id"], str) and value["repository_id"].isdigit()
            and isinstance(value["host"], str) and re.fullmatch(r"[a-z0-9.-]+(:[0-9]+)?", value["host"]),
            "Invalid native Issue identity")
    return digest(value)


def scoped_contract(obj, identity, parent):
    data = block(obj["description"], "contract")
    require(isinstance(data, dict) and data.get("schema_version") == 2 and "parent" in data
            and data.get("work") == identity and data["parent"] == parent, "Missing sealed Issue scope")
    require(data.get("contract_sha") == digest({k: v for k, v in data.items() if k != "contract_sha"}),
            "Contract digest changed")
    require(isinstance(data.get("goal"), str) and data["goal"].strip() and isinstance(data.get("non_goals"), list)
            and all(isinstance(s, str) and s for s in data["non_goals"]), "Incomplete goal or exclusions")
    criteria = data.get("criteria")
    details = data.get("criteria_details")
    require(names(criteria) and isinstance(details, dict) and set(details) == set(criteria)
            and all(isinstance(v, str) and v.strip() for v in details.values()), "Invalid criterion definitions")
    require(obj["assignees"] == [data.get("authorizer")] and data.get("authorizer"), "The sealed authorizer must be the sole assignee")
    mode = data.get("acceptance_mode")
    require(mode == "separate" and data.get("acceptor") or parent and mode == "technical" and data.get("acceptor") is None,
            "Invalid acceptance mode")
    outputs = data.get("deliverables")
    require(isinstance(outputs, list) and all(isinstance(x, dict) for x in outputs)
            and names([d.get("id") for d in outputs]), "Invalid sealed outputs")
    union = set()
    for output in outputs:
        require(output.get("kind") in {"report", "pr", "mr", "publication"} and names(output.get("criteria")),
                "Invalid output coverage")
        if output["kind"] in {"pr", "mr"}:
            require(output.get("target_branch"), "Missing target branch")
        union.update(output["criteria"])
    require(union == set(criteria), "Outputs do not cover the contract")
    return data


class PlanGraph:
    def __init__(self, plan, parent, contract):
        self.plan = plan
        fields = {"schema_version", "parent", "contract_sha", "authorizer", "criteria", "members",
                  "dependencies", "integration", "budget_ms", "revision"}
        require(isinstance(plan, dict) and set(plan) == fields and plan.get("schema_version") in (1, 2),
                "Unsupported plan schema")
        require(plan["revision"] == digest({k: v for k, v in plan.items() if k != "revision"}), "Plan digest changed")
        require(plan["parent"] == parent and contract["contract_sha"] == plan["contract_sha"]
                and contract["authorizer"] == plan["authorizer"] and names(plan["criteria"])
                and set(contract["criteria"]) == set(plan["criteria"]), "Parent agreement changed")
        self.members = {}
        coverage = set()
        for m in plan["members"]:
            require(set(m) == {"work", "contract_sha", "criteria", "budget_ms", "human_gate"}, "Invalid member fields")
            key = work(m["work"])
            require(key not in self.members and m["work"] != parent and positive(m["budget_ms"])
                    and type(m["human_gate"]) is bool and names(m["criteria"])
                    and set(m["criteria"]) <= set(plan["criteria"]), "Invalid plan member")
            self.members[key] = m
            coverage.update(m["criteria"])
        require(self.members and coverage == set(plan["criteria"]), "Incomplete plan coverage")
        cap = plan["budget_ms"]
        require(cap == contract.get("budget_ms") and (cap is None or positive(cap) and sum(
            m["budget_ms"] for m in self.members.values()) <= cap), "Invalid plan allocations")
        self.inputs = {key: [] for key in self.members}
        self.downstream = {key: set() for key in self.members}
        deps = {key: set() for key in self.members}
        seen = set()
        for e in plan["dependencies"]:
            required = {"from", "to", "artifact", "stage", "criteria"}
            if plan["schema_version"] == 2:
                required.add("selects")
            require(set(e) == required and names(e["criteria"]) and isinstance(e["artifact"], str) and e["artifact"]
                    and e["stage"] in {"verified", "delivered", "published"}, "Invalid dependency")
            require(e.get("selects") is None or isinstance(e["selects"], str) and e["selects"], "Invalid selection")
            a, b = work(e["from"]), work(e["to"])
            require(a in deps and b in deps and a != b and (a, b, e["artifact"]) not in seen, "Invalid edge endpoints")
            seen.add((a, b, e["artifact"]))
            deps[b].add(a)
            self.inputs[b].append(e)
            self.downstream[a].add(b)
        try:
            self.order = list(TopologicalSorter(deps).static_order())
        except CycleError as exc:
            raise PlanGap("Plan dependency cycle") from exc
        integrator = work(plan["integration"])
        require(integrator in self.members and all(integrator in self.consumers({k}) for k in self.members),
                "Integration member cannot cover every member")

    def consumers(self, seeds):
        result = set(seeds)
        todo = list(seeds)
        while todo:
            for child in self.downstream[todo.pop()] - result:
                result.add(child)
                todo.append(child)
        return result

    def rework(self, criteria, evidence):
        require(names(criteria) and set(criteria) <= set(self.plan["criteria"]), "Invalid parent rework criteria")
        affected = set()
        for criterion in criteria:
            matches = {k for k, m in self.members.items() if criterion in m["criteria"]}
            roots = {k for k in matches if not any(k in self.consumers({other}) for other in matches - {k})}
            require(len(roots) == 1, "Ambiguous rework ownership")
            affected.update(roots)
        for key in self.order:
            if key in affected:
                for child in self.downstream[key]:
                    consumed = (evidence.get(child) or {}).get("inputs", [])
                    if any(i["producer"] == key for i in consumed):
                        affected.add(child)
        return affected

    def inputs_for(self, member, evidence):
        inputs = []
        for edge in self.inputs[member]:
            producer = work(edge["from"])
            proof = evidence.get(producer) or {}
            artifact = next((a for a in proof.get("artifacts", []) if a["id"] == edge["artifact"]), None)
            if not artifact or not proof.get("verification") or edge["stage"] not in artifact.get("stages", []):
                return None
            version = artifact.get("delivered_version", artifact["version"]) if edge["stage"] == "delivered" else artifact["version"]
            if edge.get("selects") not in (None, version):
                return None
            inputs.append({"producer": producer, "id": artifact["id"], "version": version,
                           "source": artifact["source"], "stage": edge["stage"], "verification": proof["verification"]})
        return sorted(inputs, key=lambda i: (i["producer"], i["id"]))

    def manifest(self, proof):
        if not all((proof.get(k) or {}).get("closure") for k in self.members):
            return None
        body = dict(schema_version=2, plan_revision=self.plan["revision"], criteria=self.plan["criteria"],
                    integration=self.plan["integration"], members=[dict(work=m["work"], **proof[key])
                                                                   for key, m in self.members.items()])
        return {**body, "revision": digest(body)}


def plan_phase(task):
    facts = task.observation.source_data.get("plan") if task.observation else None
    if not facts or facts.get("gap") or facts.get("holds"):
        return Phase.WAITING_INPUT
    if task.ref.kind == TaskKind.PLAN:
        if facts.get("accepted"):
            return Phase.COMPLETED if task.observation.closed_at else Phase.FINALIZING
        return Phase.AWAITING_ACCEPTANCE if facts.get("manifest") else Phase.WAITING_CONDITION
    if task.incident:
        return Phase.FAILED if task.stopped else Phase.FINALIZING
    operation = task.observation.source_data.get("publication_operation") or {}
    publication_status = None
    if task.publication and operation.get("key") == task.publication["key"]:
        publication_status = operation.get("status")
    if task.attempt and task.stopped and task.publication and not task.attempt.submitted:
        # A stopped worker can still have a committed publication awaiting native readback.
        if publication_status not in {"done", "obsolete"}:
            return Phase.WAITING_INPUT if publication_status == "uncertain" else Phase.WAITING_CONDITION
    if facts.get("closeable"):
        return Phase.COMPLETED if task.stopped and task.observation.closed_at else Phase.FINALIZING
    if task.used_ms >= task.budget_ms:
        return Phase.WAITING_INPUT if task.stopped else Phase.FINALIZING
    if facts.get("reopen"):
        return Phase.FINALIZING
    if task.observation.closed_at:
        return Phase.WAITING_INPUT
    if task.stopped and task.retry_at > task.clock_at:
        return Phase.WAITING_CONDITION
    role = facts.get("role")
    if not role:
        return Phase.WAITING_CONDITION
    if (task.attempt and task.stopped and task.attempt.input_version == facts.get("binding_sha")
            and (task.attempt.submitted or publication_status == "done")):
        return Phase.WAITING_CONDITION
    if not task.stopped and task.attempt.input_version != facts.get("binding_sha"):
        return Phase.FINALIZING
    if task.attempt and not task.stopped and task.attempt.submitted:
        return Phase.FINALIZING
    return Phase.READY if task.stopped else Phase.RUNNING
