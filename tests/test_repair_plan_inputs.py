import ctypes
import json
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio

from symphony.domain import digest
from symphony.plan import PlanGap
from symphony.plan_artifacts import git, retain, root_for, run_check, sha
from symphony.plan_native import NativePlans


CHECK = r"""
python3 - <<'PY'
import hashlib, json, os
from pathlib import Path

root = Path(os.environ["SYMPHONY_TASK_INPUTS"])
manifest = Path(os.environ["SYMPHONY_TASK_INPUT_MANIFEST"])
body = manifest.read_bytes()
assert manifest.parent == root
assert hashlib.sha256(body).hexdigest() == os.environ["SYMPHONY_TASK_INPUT_MANIFEST_SHA"]
data = json.loads(body)
inputs = json.dumps(data["binding"]["inputs"], sort_keys=True, separators=(",", ":"))
assert hashlib.sha256(inputs.encode()).hexdigest() == os.environ["SYMPHONY_TASK_INPUTS_SHA"]
folders = {p["input"]["id"]: root / p["path"] for p in data["packages"]}
report = folders["report"] / "report.md"
assert report.read_text() == "Pinned report"
clone = folders["git"] / "source"
assert (clone / "value.txt").read_text() == "Pinned commit"
assert (clone / "linked.txt").read_text() == "Pinned commit"
assert not (clone / ".git").exists()
try:
    report.write_text("Modified")
except PermissionError:
    pass
else:
    raise AssertionError("check can modify an input")
print("pinned inputs checked")
PY
"""


def commit(repo, *, initial=False):
    if initial:
        repo.mkdir()
        git(repo, "init", "--initial-branch=main")
    git(repo, "add", ".")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.com",
        "commit", "--allow-empty", "-m", "Fixture")
    return git(repo, "rev-parse", "HEAD")


@pytest_asyncio.fixture
async def bound_check(tmp_path):
    # The native source advances after the selected input was created.
    producer = {"provider": "github", "host": "example.test", "repository_id": "2",
                "kind": "issue", "number": 4}
    consumer = {**producer, "number": 5}
    root = tmp_path / "retained"
    report = await retain(root, None, producer, {"id": "report", "kind": "report"}, {"body": "Pinned report"})
    source = tmp_path / "producer"
    source.mkdir()
    (source / "value.txt").write_text("Pinned commit")
    (source / "linked.txt").symlink_to("value.txt")
    git(source, "init", "--initial-branch=main")
    input_rev = commit(source)
    (source / "value.txt").write_text("New head")
    commit(source)
    snapshot = root_for(root, producer, input_rev)
    snapshot.mkdir(parents=True)
    git(snapshot, "clone", "--mirror", str(source), "source.git")

    own_source = tmp_path / "consumer"
    rev = commit(own_source, initial=True)
    own_snapshot = root_for(root, consumer, rev)
    own_snapshot.mkdir(parents=True)
    git(own_snapshot, "clone", "--mirror", str(own_source), "source.git")
    inputs = [
        dict(producer=digest(producer), id="git", version=input_rev, stage="delivered",
             source="git-artifact", verification="native-proof"),
        dict(producer=digest(producer), id="report", version=report["version"], stage="published",
             source=report["source"], verification="native-proof"),
    ]
    binding = {"inputs": inputs, "revisions": {}}
    facts = dict(work=consumer, inputs=inputs, binding=binding, binding_sha=digest(binding),
                 candidate={"digest": "candidate", "artifacts": [{"id": "delivery", "kind": "pr", "version": rev}]},
                 policy={"checks": {"review": {"kind": "command", "artifact": "delivery",
                                               "command": CHECK, "timeout_ms": 8000}}},
                 scope={"verification_checks": {"criterion": ["review"]}})
    task = SimpleNamespace(attempt=SimpleNamespace(id="attempt"), generation=1, budget_ms=8000, used_ms=0)
    journal = tmp_path / "journal"
    return root, task, facts, "review", tmp_path, journal


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform != "linux" or ctypes.CDLL(None).syscall(444, 0, 0, 1) < 3,
                    reason="requires Landlock ABI 3")
async def test_command_uses_pinned_input_files_and_attests_manifest(bound_check):
    result = await run_check(*bound_check)
    receipt = result["receipt"]
    directory, = bound_check[-1].glob("checks/*")
    assert result["passed"], (receipt, (directory / "output").read_bytes())
    assert (directory / "output").read_text() == "pinned inputs checked\n"
    manifest = directory / "inputs" / "manifest.json"
    assert receipt["inputs_sha"] == digest(bound_check[2]["inputs"])
    assert receipt["workspace_sha"] == sha(manifest.read_bytes())
    assert await run_check(*bound_check) == result

    receipt_path = directory / "receipt.json"
    receipt_path.write_text(json.dumps({**receipt, "inputs_sha": "different inputs"}))
    with pytest.raises(PlanGap, match="dependency receipt mismatch"):
        await run_check(*bound_check)
    receipt_path.write_text(json.dumps(receipt))

    report, = (directory / "inputs").glob("*/report.md")
    report.chmod(0o644)
    report.write_text("Changed after execution")
    report.chmod(0o444)
    with pytest.raises(PlanGap, match="dependency receipt mismatch"):
        await run_check(*bound_check)


@pytest.mark.asyncio
async def test_plan_delivery_uses_one_native_read_and_requires_verification_of_the_merge(tmp_path, monkeypatch):
    runtime = SimpleNamespace(journal=SimpleNamespace(path=tmp_path / "tasks.sqlite3"),
                              registry=SimpleNamespace(platforms={}))
    manager = NativePlans(runtime, [])
    original, merged = "a" * 40, "b" * 40
    native = AsyncMock(return_value={"head": original, "target": "main", "state": "merged", "merged_version": merged})
    platform = SimpleNamespace(change_kind="pr", change_number=lambda _: "1", source=lambda kind, number: (kind, number),
                               object=native)
    entry = {"platform": platform, "identity": {"repository_id": "9"}}
    artifact = {"id": "change", "kind": "pr", "url": "https://example.test/pull/1", "version": original, "target_branch": "main"}
    retain_commit = AsyncMock()
    verify_retained = Mock()
    monkeypatch.setattr("symphony.plan_artifacts.retain_commit", retain_commit)
    monkeypatch.setattr("symphony.plan_artifacts.verify_retained", verify_retained)
    candidate = {"payload": {"artifacts": [artifact]}}

    assert await manager.delivery(entry, candidate, {"binding": {"revisions": {}}}) == ({"change": merged}, [])
    verify_retained.assert_not_called()
    native.assert_awaited_once_with(("pr", "1"))
    native.reset_mock()

    revisions, stages = await manager.delivery(entry, candidate, {"binding": {"revisions": {"change": merged}}})
    assert revisions == {"change": merged}
    assert stages == [{**artifact, "stages": ["verified", "delivered"], "delivered_version": merged}]
    native.assert_awaited_once_with(("pr", "1"))
    verify_retained.assert_called_once_with(manager.directory, entry["identity"], artifact)


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ("root", "member"))
async def test_cross_repository_plan_reuses_target_observation(tmp_path, target):
    from symphony.domain import Policy, TaskKind
    from symphony.journal import Journal
    from symphony.plan import work
    from symphony.tracker.decisions import trailer
    from symphony.tracker.forges import GitHubPlatform

    platforms = {}
    for number, name in enumerate(("root", "member"), 1):
        platforms[name] = GitHubPlatform(
            name, str(number), Policy(versioned=False), host="example.test", slug=f"team/{name}", api=None,
            provider={}, interval_ms=100, web_base=f"https://example.test/team/{name}", instructions="fixture",
        )
    sources = {name: p.source("issue", 1) for name, p in platforms.items()}
    root, member = (p.review_work(sources[name]) for name, p in platforms.items())

    def contract(identity, parent, mode, acceptor):
        body = {
            "schema_version": 2, "work": identity, "parent": parent, "goal": "Publish a report", "non_goals": [],
            "authorizer": "7", "acceptor": acceptor, "acceptance_mode": mode, "budget_ms": 100,
            "criteria": ["report"], "criteria_details": {"report": "Fixed scope"},
            "deliverables": [{"id": "report", "kind": "report", "criteria": ["report"]}],
            "verification_checks": {"report": ["review"]},
        }
        return {**body, "contract_sha": digest(body)}

    root_contract = contract(root, None, "separate", "8")
    child_contract = contract(member, root, "technical", None)
    plan = {"schema_version": 2, "parent": root, "contract_sha": root_contract["contract_sha"], "authorizer": "7",
            "criteria": ["report"], "members": [{"work": member, "contract_sha": child_contract["contract_sha"],
                                                "criteria": ["report"], "budget_ms": 100, "human_gate": False}],
            "dependencies": [], "integration": member, "budget_ms": 100}
    plan["revision"] = digest(plan)
    created = "2026-10-01T12:00:00Z"
    grant = {"id": 2, "author": {"id": 7}, "created_at": created, "updated_at": created,
             "body": trailer("plan-decision", {"action": "authorize", "revision": plan["revision"]})}
    for name, platform in platforms.items():
        description = (trailer("contract", root_contract) + "\n" + trailer("plan", plan)
                       if name == "root" else trailer("contract", child_contract))
        platform.object = AsyncMock(return_value={"title": name, "state": "open", "assignees": ["7"], "labels": [],
                                                   "description": description, "url": platform.url(sources[name])})
        platform.notes = AsyncMock(return_value=[grant] if name == "root" else [])
    catalog = [{"provider": p.provider, "host": p.host, "repository_id": p.scope, "path": p.slug,
                "api_url": f"https://{p.host}", "execution": {"policy": {
                    "engine_actor": "9", "checks": {"review": {"kind": "review"}}, "max_retries": 0, "max_repairs": 0,
                }}} for p in platforms.values()]
    runtime = SimpleNamespace(journal=Journal(tmp_path / "tasks.sqlite3"), registry=SimpleNamespace(platforms=platforms))
    repo = SimpleNamespace(raw={"tracker": {"provider": {"plan_roots": [root], "plan_repositories": catalog}}})
    NativePlans(runtime, [repo])

    (ref, obs), = await platforms[target].read_tasks(sources[target])
    assert ref.kind == (TaskKind.PLAN if target == "root" else TaskKind.MEMBER)
    facts = obs.source_data["plan"]
    assert "gap" not in facts and facts["revision"] == plan["revision"]
    assert work(facts["work"]) == work(root if target == "root" else member)
    if target == "member":
        assert facts["role"] == "developer" and facts["binding_sha"] == digest(facts["binding"])
    for name, platform in platforms.items():
        platform.object.assert_awaited_once_with(sources[name])
        platform.notes.assert_awaited_once_with(sources[name])
