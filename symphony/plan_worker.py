"""Role-bound plan tools. Only host receipts attest command checks and native publications."""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

from symphony.domain import EventKind, Phase, canonical, digest
from symphony.plan import require, work
from symphony.plan_artifacts import git, pin, retain, run_check, verify_retained
from symphony.tracker.decisions import MARKER


def tools_for(role):
    schemas = {"task_context": ("Read this member's sealed input, allowed checks and role.", {}),
               "task_candidate": ("Publish immutable declared outputs from this developer generation.",
                                  {"artifacts": {"type": "array", "items": {"type": "object"}}, "summary": {"type": "string"}}),
               "task_check": ("Run an assigned host check on the fixed Git artifact.", {"id": {"type": "string"}}),
               "task_verification": ("Publish independent review conclusions and recorded command results.",
                                     {"reviews": {"type": "object"}, "findings": {"type": "array", "items": {"type": "object"}},
                                      "summary": {"type": "string"}})}
    names = ["task_context", "task_candidate"] if role == "developer" else ["task_context", "task_check", "task_verification"]
    return [{"name": name, "description": schemas[name][0], "inputSchema": {"type": "object", "properties": schemas[name][1],
             "additionalProperties": False}} for name in names]


async def materialize_inputs(worker, task, cwd, native):
    facts = task.observation.source_data["plan"]
    manager = worker.runtime.plans
    sources = {}
    for repo in worker.runtime.registry.platforms:
        for saved in worker.runtime.journal.list_tasks(repo):
            if saved.ref.kind.value != "member" or not saved.observation:
                continue
            info = saved.observation.source_data.get("plan") or {}
            if info.get("work"):
                sources[work(info["work"])] = info
    bundles = []
    for inp in facts.get("inputs") or []:
        producer = sources.get(inp["producer"])
        require(producer and producer.get("candidate"), "Retained dependency source unavailable")
        art = next((a for a in producer["candidate"]["artifacts"] if a["id"] == inp["id"]), None)
        require(art, "Consumer input version changed")
        valid = {art["version"], producer["binding"].get("revisions", {}).get(art["id"])}
        require(inp["version"] in valid, "Consumer input is not a verified retained revision")
        bundles.append((producer["work"], {**art, "version": inp["version"]}))
    if task.attempt.role == "verifier" or facts.get("candidate"):
        bundles.extend((facts["work"], {**a, "version": facts["binding"].get("revisions", {}).get(a["id"], a["version"])})
                       for a in (facts.get("candidate") or {}).get("artifacts", []))
    paths = []
    for identity, art in bundles:
        location = verify_retained(manager.directory, identity, art)
        key = digest([identity, art["id"], art["version"]])
        dest = cwd / "inputs" / key
        if not dest.exists():
            dest.mkdir(parents=True)
            if art["kind"] == "report":
                path = dest / "report.md"
                path.write_bytes((location / "report.md").read_bytes())
                path.chmod(0o444)
            else:
                git(dest, "clone", "--no-local", "--no-checkout", str(location / "source.git"), "source")
                git(dest / "source", "checkout", "--detach", art["version"])
        file = "report.md" if art["kind"] == "report" else "source"
        published_path = dest / file
        if task.attempt.host != "local":
            with tempfile.TemporaryDirectory() as temporary:
                payload = published_path
                if file == "source":
                    payload = Path(temporary) / "input.bundle"
                    git(published_path, "bundle", "create", str(payload), "HEAD")
                with payload.open("rb") as stream:
                    await worker._remote(task, native, "input", key, "report" if file == "report.md" else "git",
                                         art["version"], source=stream)
            published_path = Path(native.native_cwd) / "inputs" / key / file
        pin(manager.directory, identity, art, {"consumer": facts["work"], "binding": facts["binding_sha"]})
        paths.append({"work": identity, "id": art["id"], "version": art["version"],
                      "path": str(published_path)})
    from symphony.tracker.files import write_atomic
    write_atomic(worker._record(task).parent / task.attempt.id / "inputs.json", {"inputs": paths})


def member_context(facts, journal):
    context = {k: facts.get(k) for k in ("scope", "candidate", "verification", "binding", "policy", "inputs")}
    context["materialized"] = json.loads((journal / "inputs.json").read_text())["inputs"]
    return context


async def execute(worker, task, name, args):
    current = worker.runtime.journal.get(task.ref)
    require(current and current.phase == Phase.RUNNING and current.attempt.owner == task.attempt.owner
            and not current.stopped and current.attempt.thread, "Plan execution owner changed")
    obs = dict(await worker.platform.read_tasks(task.ref.source))[task.ref]
    facts = obs.source_data["plan"]
    require(not facts.get("gap") and not facts.get("holds") and not obs.closed_at
            and facts.get("binding_sha") == task.attempt.input_version, "Plan member no longer has its execution binding")
    require(name in {s["name"] for s in tools_for(task.attempt.role)}, "Tool unavailable to this execution role")
    root = worker.runtime.plans.directory
    journal = worker._record(task).parent / task.attempt.id
    if name == "task_context":
        return member_context(facts, journal)
    if name == "task_check":
        result = await run_check(root, current, facts, args["id"], current.attempt.workspace, journal)
        return result
    if name == "task_candidate":
        decl = {d["id"]: d for d in facts["scope"]["deliverables"]}
        items = args.get("artifacts")
        require(isinstance(items, list) and len(items) == len(decl) and all(isinstance(x, dict) for x in items)
                and {x.get("id") for x in items} == set(decl), "Candidate does not match sealed deliverables")
        artifacts = []
        for item in items:
            artifacts.append(await retain(root, worker.platform, facts["work"], decl[item["id"]], item))
        payload = dict(work=facts["work"], contract_sha=facts["scope"]["contract_sha"], inputs=facts["inputs"],
                       artifacts=sorted(artifacts, key=lambda a: a["id"]))
        payload["digest"] = digest(payload)
        kind = "candidate"
    else:
        policy = facts["policy"]
        assigned = sorted({item for ids in facts["scope"]["verification_checks"].values() for item in ids})
        checks = []
        reviews = args.get("reviews") or {}
        require(set(reviews) <= set(assigned), "Unknown review check")
        for ident in assigned:
            cfg = policy["checks"][ident]
            if cfg["kind"] == "command":
                result = await run_check(root, current, facts, ident, current.attempt.workspace, journal)
            else:
                r = reviews.get(ident)
                require(cfg["kind"] == "review" and isinstance(r, dict) and type(r.get("passed")) is bool
                        and isinstance(r.get("rationale"), str) and r["rationale"].strip(),
                        "Independent review lacks a result and rationale")
                result = {"id": ident, "kind": "review", "passed": r["passed"], "rationale": r["rationale"]}
            checks.append(result)
        findings = args.get("findings") or []
        for f in findings:
            require(isinstance(f, dict) and f.get("criterion") in facts["scope"]["criteria"]
                    and f.get("classification") in {"required", "advisory"} and f.get("rationale")
                    and f.get("evidence"), "Finding must name a criterion, impact and evidence")
        payload = dict(candidate=facts["candidate"]["digest"], inputs=facts["inputs"], policy_sha=digest(policy),
                       checks=checks, findings=findings,
                       passed=all(r["passed"] for r in checks) and all(f["classification"] != "required" for f in findings))
        kind = "verification"
    envelope = dict(schema_version=1, kind=kind, binding=facts["binding"], generation=current.generation,
                    thread_id=current.attempt.thread, actor=facts["policy"]["engine_actor"], payload=payload)
    envelope["id"] = digest(envelope)
    summary = args.get("summary") or ("已提交计划成员候选。" if kind == "candidate" else "已完成独立验证。")
    require(isinstance(summary, str) and summary.strip() and "<!-- symphony-" not in summary, "Invalid publication summary")
    envelope["summary"] = summary
    reports = "\n\n".join(a["body"] for a in payload.get("artifacts", []) if a["kind"] == "report")
    trailer = canonical(envelope).replace("<", r"\u003c").replace(">", r"\u003e")
    body = summary + ("\n\n" + reports if reports else "") + "\n\n<!-- symphony-evidence " + trailer + " -->\n" + MARKER
    require(len(body.encode()) <= 64000, "Evidence publication exceeds native limit")
    receipt = await worker._artifact(current, kind, body)
    for artifact in payload.get("artifacts", []):
        pin(root, facts["work"], artifact, {"candidate": payload["digest"], "source": receipt["url"]})
    worker.event(current, EventKind.SUBMITTED, {"kind": kind, "evidence": receipt, "binding": facts["binding_sha"]})
    worker.signals[current.attempt.id].set()
    return receipt
