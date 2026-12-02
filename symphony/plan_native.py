"""Read and reconcile explicitly registered cross-repository plans using their native evidence."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from urllib.parse import urlsplit

from symphony.domain import Observation, Phase, Readback, Receipt, SourceRef, TaskKind, TaskRef, canonical, digest
from symphony.plan import PlanGap, PlanGraph, block, names, positive, require, scoped_contract, work
from symphony.tracker.decisions import MARKER, note_ref, timestamp_us


def native_fact(note, actor):
    return (type(note.get("id")) is int and not note.get("system") and str((note.get("author") or {}).get("id")) == actor
            and timestamp_us(note.get("created_at")) and note.get("created_at") == note.get("updated_at"))


def controls(notes, tag, actor, revision, checksum=None):
    facts = []
    for n in notes:
        if n.get("system") or str((n.get("author") or {}).get("id")) != actor:
            continue
        p = block(n["body"], tag)
        if not p:
            continue
        require(native_fact(n, actor), "Edited or unversioned plan decision")
        if p.get("revision") != revision or checksum is not None and p.get("contract_sha") != checksum:
            continue
        require(p.get("action") in {"authorize", "pause", "resume", "cancel"}, "Unknown plan control")
        facts.append({**p, "source": note_ref(n), "at": timestamp_us(n["created_at"])})
    holds = {}
    for row in sorted(facts, key=lambda f: (f["at"], f["source"])):
        if row["action"] in {"pause", "cancel"}:
            holds[row["source"]] = row
        elif row["action"] == "resume":
            incident = row.get("restriction", "")
            if tag == "task-decision" and isinstance(incident, str) and incident.startswith((
                    "execution_failed@", "missing_handoff@", "native_stop_unconfirmed@")):
                require(incident.rpartition("@")[2].isdigit()
                        and row["at"] > int(incident.rpartition("@")[2]) * 1000, "Stale incident release")
                continue
            target = holds.get(row.get("restriction"))
            require(target and target["action"] == "pause" and target["at"] < row["at"], "Unresolved pause release")
            holds.pop(target["source"])
    return facts, sorted(holds)


def unique_latest(rows):
    result = sorted(rows, key=lambda r: r["at"], reverse=True)
    require(len(result) < 2 or result[0]["at"] != result[1]["at"], "Ambiguous native decisions")
    return result[0] if result else None


class NativePlans:
    def __init__(self, runtime, repositories):
        self.runtime = runtime
        self.catalog, self.roots = {}, {}
        self.directory = runtime.journal.path.parent / "artifacts"
        by_scope = {p.native_scope: p for p in runtime.registry.platforms.values()}
        for repo in repositories:
            provider = repo.raw.get("tracker", {}).get("provider") or {}
            for entry in provider.get("plan_repositories") or []:
                scope = entry["provider"], entry["host"], str(entry["repository_id"])
                platform = by_scope.get(scope)
                require(platform and platform.slug == entry["path"], "Plan repository must match its registered source")
                native_endpoint = urlsplit(entry["api_url"])
                expected_host = "api.github.com" if scope[:2] == ("github", "github.com") else scope[1]
                require(native_endpoint.netloc == expected_host and not native_endpoint.username
                        and (native_endpoint.scheme == "https" or entry.get("allow_insecure_http") is True),
                        "Plan repository endpoint mismatch")
                existing = self.catalog.get(scope)
                policy = (entry.get("execution") or {}).get("policy") or {}
                require(not existing or existing[1] == policy, "Conflicting repository execution policies")
                self.catalog[scope] = (platform, policy)
            for root in provider.get("plan_roots") or []:
                self.roots[work(root)] = root
        for root in self.roots.values():
            self.resolve(root)
        for p, _ in self.catalog.values():
            p.plans = self

    def resolve(self, identity):
        scope = identity["provider"], identity["host"], identity["repository_id"]
        require(scope in self.catalog, "Plan references an unregistered repository")
        platform, policy = self.catalog[scope]
        ref = platform.source("issue", identity["number"])
        require(platform.included(ref), "Plan references a task outside the configured scope")
        return platform, ref, policy

    def sources(self):
        return [self.resolve(root)[1] for root in self.roots.values()]

    async def candidate_owners(self, platform, ref, head, snapshots=None):
        """Resolve only roots with a local publication intent for this exact change."""
        url = platform.url(ref)
        roots, owners = {}, set()
        snapshots = {} if snapshots is None else snapshots
        rows = self.runtime.journal.lookup(
            "SELECT o.body,o.status FROM outbox o JOIN tasks t ON t.key=o.task WHERE t.platform=? "
            "AND json_extract(o.body,'$.name')='publish_artifact' AND o.status!='obsolete' "
            "AND json_extract(o.body,'$.transition.after.publication.kind')='candidate'", (platform.platform_id,))
        for row in rows:
            task = json.loads(row["body"])["transition"]["after"]
            envelope = block(task["publication"]["body"], "evidence")
            if not any(a.get("url") == url and a.get("version") == head for a in envelope["payload"]["artifacts"]):
                continue
            root = task["observation"]["source_data"]["plan"]["root"]
            roots[work(root)] = root
            if row["status"] != "done":
                owners.add("unconfirmed:" + TaskRef.model_validate(task["ref"]).key)
        for key, root in roots.items():
            if key not in snapshots:
                try:
                    snapshots[key] = await self._assess(root)
                except (PlanGap, ValueError, KeyError, TypeError):
                    owners.add("unconfirmed:" + key)
        for states in snapshots.values():
            for facts in states.values():
                identity = facts["work"]
                if (identity["provider"], identity["host"], identity["repository_id"]) != platform.native_scope:
                    continue
                artifacts = (facts.get("candidate") or {}).get("artifacts", [])
                if any(a.get("url") == url and a.get("version") == head for a in artifacts):
                    owners.add(TaskRef(source=platform.source("issue", identity["number"]), kind=TaskKind.MEMBER).key)
        return sorted(owners)

    def peers(self, source):
        result = set()
        for root in self.roots.values():
            _, ref, _ = self.resolve(root)
            saved = self.runtime.journal.get(TaskRef(source=ref, kind=TaskKind.PLAN))
            peers = [ref]
            if saved and saved.observation:
                facts = saved.observation.source_data.get("plan") or {}
                peers.extend(SourceRef.model_validate(value) for value in facts.get("peers", []))
            if source in peers:
                result.update(peers)
        return result

    async def snapshot(self, identity):
        p, ref, policy = self.resolve(identity)
        obj, notes = await asyncio.gather(p.object(ref), p.notes(ref))
        return dict(platform=p, ref=ref, policy=policy, obj=obj, notes=notes, identity=identity)

    def receipts(self, ref, name):
        rows = self.runtime.journal.lookup(
            "SELECT body,receipt FROM outbox WHERE task=? AND status='done' AND json_extract(body,'$.name')=? ORDER BY seq",
            (ref.key, name))
        return [(json.loads(r[0]), json.loads(r[1])) for r in rows]

    def evidence(self, entry, grant, epoch, inputs):
        versions = []
        p, ref, policy = entry["platform"], entry["ref"], entry["policy"]
        notes = {n.get("url"): n for n in entry["notes"]}
        for call, receipt in self.receipts(TaskRef(source=ref, kind=TaskKind.MEMBER), "publish_artifact"):
            after = call["transition"]["after"]
            pub = after["publication"]
            if pub["kind"] not in ("candidate", "verification"):
                continue
            env = block(pub["body"], "evidence")
            binding = env["binding"]
            if (binding["authority"] != grant or binding["epoch"] != epoch or binding["inputs"] != inputs
                    or binding["contract_sha"] != entry["contract"]["contract_sha"] or binding["policy_sha"] != digest(policy)):
                continue
            note = notes.get(receipt["native_ref"])
            require(note and native_fact(note, policy["engine_actor"]) and note["body"] == pub["body"]
                    and env["thread_id"] == after["attempt"]["thread"] and env["generation"] == after["generation"],
                    "Member publication was edited, removed or has unknown ownership")
            versions.append({**env, "source": note_ref(note), "url": note["url"]})
        cand = next((x for x in reversed(versions) if x["kind"] == "candidate"), None)
        verify = next((x for x in reversed(versions) if cand and x["kind"] == "verification"
                       and x["generation"] > cand["generation"] and x["payload"]["candidate"] == cand["payload"]["digest"]
                       and x["thread_id"] != cand["thread_id"]), None)
        failures = {x["id"] for x in versions if x["kind"] == "verification" and not x["payload"]["passed"]}
        return cand, verify, len(failures)

    async def assess(self, root):
        states = await self._assess(root)
        parent = states[work(root)]
        snapshots = {work(root): states}
        for facts in states.values():
            artifacts = (facts.get("candidate") or {}).get("artifacts", [])
            for artifact in artifacts:
                if artifact["kind"] not in {"mr", "pr"}:
                    continue
                platform, source, _ = self.resolve(facts["work"])
                ref = platform.source(platform.change_kind, platform.change_number(artifact["url"]))
                owners = await self.candidate_owners(platform, ref, artifact["version"], snapshots)
                expected = TaskRef(source=source, kind=TaskKind.MEMBER).key
                if owners != [expected]:
                    facts["holds"].append("Candidate ownership is ambiguous or unconfirmed")
                review = self.runtime.journal.get(TaskRef(source=ref, kind=TaskKind.REVIEW))
                if review and not review.stopped and facts.get("role") == "verifier":
                    facts["holds"].append("Awaiting native stop of the independent Review")
                if facts["holds"]:
                    facts["closeable"] = False
                    parent.update(manifest=None, accepted=False)
        return states

    async def _assess(self, root):
        parent = await self.snapshot(root)
        contract = scoped_contract(parent["obj"], root, None)
        plan = block(parent["obj"]["description"], "plan")
        graph = PlanGraph(plan, root, contract)
        events, holds = controls(parent["notes"], "plan-decision", plan["authorizer"], plan["revision"])
        grant = unique_latest([e for e in events if e["action"] == "authorize"])
        require(grant, "Parent authorization missing")
        parent_ref = TaskRef(source=parent["ref"], kind=TaskKind.PLAN)
        saved = self.runtime.journal.get(parent_ref)
        prior = (saved.observation.source_data.get("plan") or {}) if saved and saved.observation else {}
        remembered = prior.get("controls", []) if prior.get("revision") == plan["revision"] else []
        require(set(remembered) <= {e["source"] for e in events}, "A retained parent control changed")
        entries = await asyncio.gather(*(self.snapshot(m["work"]) for m in graph.members.values()))
        proof, states, epochs = {}, {}, dict(prior.get("epochs", {}))
        previous_manifests = []
        for call, receipt in self.receipts(parent_ref, "publish_manifest"):
            payload = call["transition"]["after"]["observation"]["source_data"]["plan"]["manifest"]
            n = next((n for n in parent["notes"] if n["url"] == receipt["native_ref"]), None)
            require(n and native_fact(n, parent["policy"]["engine_actor"]) and block(n["body"], "plan-manifest") == payload,
                    "Published parent manifest no longer matches its receipt")
            if payload["plan_revision"] == plan["revision"]:
                previous_manifests.append((payload, n))
        latest = None
        if previous_manifests:
            last, note = previous_manifests[-1]
            decisions = []
            for n in parent["notes"]:
                if not native_fact(n, contract["acceptor"]):
                    continue
                d = block(n["body"], "plan-acceptance")
                if (d and d.get("revision") == last["revision"] and d.get("manifest") == note_ref(note)
                        and timestamp_us(n["created_at"]) > timestamp_us(note["created_at"])
                        and d.get("action") in {"accept", "rework"}):
                    decisions.append({**d, "source": note_ref(n), "at": timestamp_us(n["created_at"])})
            latest = unique_latest(decisions)
            if latest and latest["action"] == "rework":
                old_proof = {work(m["work"]): m for m in last["members"]}
                for key in graph.rework(latest.get("criteria"), old_proof):
                    epochs[key] = latest["source"]
        keyed = {work(m["identity"]): m for m in entries}
        for key in graph.order:
            entry, member = keyed[key], graph.members[key]
            c = scoped_contract(entry["obj"], entry["identity"], root)
            entry["contract"] = c
            require(c["contract_sha"] == member["contract_sha"] and c.get("budget_ms") == member["budget_ms"]
                    and c["acceptance_mode"] == ("separate" if member["human_gate"] else "technical"), "Member agreement changed")
            policy = entry["policy"]
            check_map = c.get("verification_checks") or {}
            require(policy.get("engine_actor") and set(check_map) == set(c["criteria"])
                    and all(names(ids) and all(i in policy.get("checks", {}) for i in ids) for ids in check_map.values())
                    and all(type(policy.get(k)) is int and policy[k] >= 0 for k in ("max_repairs", "max_retries")),
                    "Member lacks a finite verification policy")
            for edge in graph.inputs[key]:
                output = next((o for o in keyed[work(edge["from"])]["contract"]["deliverables"] if o["id"] == edge["artifact"]), None)
                require(output and set(edge["criteria"]) <= set(output["criteria"]), "Dependency criteria do not match producer output")
            ctl, member_holds = controls(entry["notes"], "task-decision", c["authorizer"], plan["revision"], c["contract_sha"])
            task_ref = TaskRef(source=entry["ref"], kind=TaskKind.MEMBER)
            previous = self.runtime.journal.get(task_ref)
            last_state = (previous.observation.source_data.get("plan") or {}) if previous and previous.observation else {}
            old_controls = last_state.get("controls", []) if last_state.get("revision") == plan["revision"] else []
            require(set(old_controls) <= {e["source"] for e in ctl}, "A retained member control changed")
            inputs = graph.inputs_for(key, proof)
            epoch = epochs.get(key, "")
            cand, verification, failures = self.evidence(entry, grant["source"], epoch, inputs)
            bound_inputs = last_state.get("inputs")
            held = [*holds, *member_holds]
            if (last_state.get("epoch", "") == epoch and last_state.get("revision") == plan["revision"] and
                    previous and previous.started and bound_inputs is not None and inputs != bound_inputs):
                held.append("Consumer input changed without a new selection or rework decision")
            role, stages, closeable = None, [], False
            failed = verification and not verification["payload"]["passed"]
            revisions = await self.delivery_revisions(entry, cand) if cand and not failed else {}
            if inputs is not None:
                if not cand:
                    role = "developer"
                elif failed:
                    if failures > policy["max_repairs"]:
                        held.append("Independent verification repair allowance exhausted")
                    else:
                        role = "developer"
                elif not verification or verification["binding"].get("revisions", {}) != revisions:
                    role = "verifier"
                else:
                    stages = await self.artifact_stages(entry, cand, revisions)
                    complete = all("delivered" in a["stages"] for a in stages)
                    accepted = not member["human_gate"] or any(
                        native_fact(n, c.get("acceptor", "")) and (d := block(n["body"], "task-acceptance"))
                        and d.get("action") == "accept" and d.get("candidate") == cand["payload"]["digest"]
                        and d.get("verification") == verification["source"] for n in entry["notes"])
                    closeable = complete and accepted
                    proof[key] = dict(candidate=cand["payload"]["digest"], verification=verification["source"],
                                      artifacts=stages, inputs=inputs, contract_sha=c["contract_sha"],
                                      closure=entry["obj"].get("closed_at") if closeable and not held and previous and previous.stopped else None)
            binding = dict(work=entry["identity"], contract_sha=c["contract_sha"], role=role, plan_revision=plan["revision"],
                           authority=grant["source"], inputs=inputs, epoch=epoch, policy_sha=digest(policy),
                           candidate=cand["payload"]["digest"] if cand else None, revisions=revisions)
            states[key] = dict(root=root, work=entry["identity"], revision=plan["revision"], controls=[e["source"] for e in ctl],
                               released_incidents=[e["restriction"] for e in ctl if e["action"] == "resume"],
                               holds=held, role=role, inputs=inputs, binding=binding, binding_sha=digest(binding),
                               budget_ms=c["budget_ms"], scope=c, policy=policy, epoch=epoch,
                               candidate=cand["payload"] if cand else None, verification=verification["payload"] if verification else None,
                               closeable=bool(closeable and not held),
                               reopen=bool(epoch and entry["obj"].get("closed_at") and not cand and not held),
                               peers=[parent["ref"].model_dump()])
        manifest = graph.manifest(proof)
        accepted = bool(not holds and latest and latest["action"] == "accept" and manifest and latest["revision"] == manifest["revision"])
        root_state = dict(revision=plan["revision"], work=root, controls=[e["source"] for e in events], holds=holds,
                          manifest=manifest, engine_actor=parent["policy"].get("engine_actor"), accepted=accepted,
                          published=bool(previous_manifests and previous_manifests[-1][0] == manifest),
                          epochs=epochs, peers=[e["ref"].model_dump() for e in entries])
        return {work(root): root_state, **states}

    async def delivery_revisions(self, entry, candidate):
        from symphony.plan_artifacts import retain_commit, root_for
        revisions = {}
        platform = entry["platform"]
        for a in candidate["payload"]["artifacts"]:
            if a["kind"] not in {"mr", "pr"}:
                continue
            native = await platform.object(platform.source(platform.change_kind, platform.change_number(a["url"])))
            require(native["head"] == a["version"] and native["target"] == a["target_branch"],
                    "Native change request no longer binds the selected source and target")
            if native["state"] == "merged":
                final = native.get("merged_version")
                require(final, "Native merge has no confirmed delivery revision")
                if final != a["version"]:
                    await retain_commit(root_for(self.directory, entry["identity"], final), platform, final)
                    revisions[a["id"]] = final
        return revisions

    async def artifact_stages(self, entry, candidate, revisions):
        result = []
        from symphony.plan_artifacts import verify_retained
        for artifact in candidate["payload"]["artifacts"]:
            verify_retained(self.directory, entry["identity"], artifact)
            stages = ["verified"]
            version = artifact["version"]
            if artifact["kind"] == "report":
                stages = ["published", "verified", "delivered"]
            elif artifact["kind"] in {"mr", "pr"}:
                p = entry["platform"]
                native = await p.object(p.source(p.change_kind, p.change_number(artifact["url"])))
                if native["state"] == "merged" and native["target"] == artifact["target_branch"] and native["head"] == version:
                    final = native.get("merged_version")
                    if final == revisions.get(artifact["id"], version):
                        stages.append("delivered")
            result.append({k: v for k, v in {**artifact, "stages": stages, "delivered_version": revisions.get(artifact["id"], version)}.items() if k != "body"})
        return result

    async def project(self, platform, obs, kind, root):
        identity = dict(provider=platform.provider, host=platform.host, repository_id=platform.scope,
                        kind="issue", number=int(obs.source.key))
        key = work(identity)
        ref = TaskRef(source=obs.source, kind=kind)
        saved = self.runtime.journal.get(ref)
        try:
            require(root and work(root) in self.roots, "Plan root is not registered")
            states = await self.assess(root)
            require(key in states, "Task is not a sealed member")
            facts = states[key]
        except (PlanGap, ValueError, KeyError, TypeError) as exc:
            old = saved.observation.source_data.get("plan", {}) if saved and saved.observation else {}
            facts = {k: old[k] for k in ("peers", "controls", "epochs", "epoch", "revision", "inputs", "candidate") if k in old}
            facts.update(gap=str(exc), work=identity)
        source_data = {**obs.source_data, "plan": facts}
        if kind == TaskKind.MEMBER and saved and saved.publication:
            target = saved.publication["key"]
            rows = self.runtime.journal.lookup(
                "SELECT id,status FROM outbox WHERE task=? AND json_extract(body,'$.name')='publish_artifact' "
                "AND json_extract(body,'$.target')=?", (ref.key, target))
            if rows:
                status = rows[0]["status"]
                source_data["publication_operation"] = {
                    "key": target, "id": rows[0]["id"],
                    "status": status if status in {"done", "obsolete", "uncertain"} else "pending",
                }
        watches = list(obs.source_data.get("watches", []))
        for artifact in (facts.get("candidate") or {}).get("artifacts", []):
            if artifact["kind"] in {"mr", "pr"}:
                number = platform.change_number(artifact["url"])
                if number:
                    watches.append([platform.change_kind, str(number)])
                    candidate_ref = platform.source(platform.change_kind, number).model_dump()
                    if candidate_ref not in facts.get("peers", []):
                        facts.setdefault("peers", []).append(candidate_ref)
        return obs.model_copy(update={"source_data": {**source_data, "watches": watches}, "routed": False,
                                      "agreement": None, "decisions": []})

    async def effect(self, platform, call, *, write):
        task = call.transition.after
        ref = task.ref.source
        facts = task.observation.source_data["plan"]
        name = call.name
        if name == "publish_manifest":
            manifest = facts["manifest"]
            body = ("父计划验收清单\n\n" + "\n".join("- " + str(m["work"]["number"]) + " · " + m["candidate"]
                    for m in manifest["members"]) + "\n\n<!-- symphony-plan-manifest " + canonical(manifest) + " -->")
            matches = [n for n in await platform.notes(ref) if n.get("body") == body and native_fact(n, facts["engine_actor"])]
            if len(matches) == 1:
                n = matches[0]
                return Readback(status="matched", receipt=Receipt(native_ref=n["url"], version=note_ref(n)))
            require(not matches, "Multiple native parent manifests for the same operation")
        else:
            obj = await platform.object(ref)
            if (name == "close_plan" and obj["state"] == "closed" and obj.get("closed_at")
                    or name == "reopen_member" and obj["state"] in {"open", "opened"}):
                return Readback(status="matched", receipt=Receipt(native_ref=obj["url"], version=obj.get("closed_at") or facts["epoch"]))
        if not write:
            return Readback(status="absent")
        fresh = (await platform.read_tasks(ref))[0][1].source_data["plan"]
        require(not fresh.get("holds") and not fresh.get("gap"), "Plan authority changed before native write")
        if name == "publish_manifest":
            from symphony.plan_artifacts import pin
            require(fresh.get("manifest") == manifest, "Parent manifest changed before publication")
            for member in manifest["members"]:
                for artifact in member["artifacts"]:
                    pin(self.directory, member["work"], artifact, {"manifest": manifest["revision"], "parent": facts["work"]})
            await platform.add_note(ref, body, False)
        elif name == "close_plan":
            require((fresh.get("accepted") and fresh["manifest"] == facts["manifest"])
                    or (fresh.get("closeable") and fresh["binding_sha"] == facts["binding_sha"]), "Plan closure evidence changed")
            await platform.close_issue(ref)
        else:
            require(fresh.get("reopen") and fresh.get("epoch") == facts["epoch"], "Parent rework decision changed")
            await platform.reopen_issue(ref)
        return await self.effect(platform, call, write=False)
