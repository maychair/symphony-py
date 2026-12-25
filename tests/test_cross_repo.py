import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from symphony.domain import SourceRef, TaskRef, digest
from symphony.execution import WorkerExecution
from symphony.settings import Service
from symphony.tracker.decisions import note_ref, trailer


async def service(tmp_path, monkeypatch, projects, capabilities=None):
    monkeypatch.setenv("HOME", str(tmp_path))
    cli = tmp_path / ".local/bin/glab"
    cli.parent.mkdir(parents=True)
    cli.write_text("#!/bin/sh\nexit 1\n")
    cli.chmod(0o700)
    repositories = []
    for number, (path, host) in enumerate(projects, 1):
        name = f"repo{number}"
        provider = {"project_path": path, "repository_id": number, "api_url": f"https://{host}",
                    "delivery_publisher": 5, "delivery_checks": {"tests": number}}
        provider.update((capabilities or {}).get(path, {}))
        config = {"tracker": {"kind": "gitlab", "assignee": 5, "provider": provider}}
        (tmp_path / name).write_text("---\n" + json.dumps(config) + "\n---\nRun {{ issue.title }}.")
        repositories.append({"id": name, "workflow": name})
    manifest = tmp_path / "SERVICE.md"
    manifest.write_text("---\n" + json.dumps({"repositories": repositories}) + "\n---")
    binding = SimpleNamespace(identity="test", adapter=SimpleNamespace(validate=lambda *_: None))
    return await Service(manifest, binding=binding).load()


def gitlab(repo, notes, head):
    mr = repo.url(repo.source("mr", 7))
    issue = repo.url(repo.source("issue", 4))
    project = int(repo.scope)
    state = {"merged": False}

    async def request(path):
        if path == "/issues/4":
            return {"project_id": project, "iid": 4, "web_url": issue, "title": "Issue", "description": "Build",
                    "state": "opened" if project == 1 else "closed", "labels": ["symphony:ready"],
                    "created_at": "2026-03-01T00:00:00Z", "assignees": [{"id": 5, "username": "owner"}]}
        if path == "/merge_requests/7/approvals":
            return {"approved_by": [{"user": {"id": 8}}]}
        assert path == "/merge_requests/7"
        return {"project_id": project, "iid": 7, "web_url": mr, "title": "Change", "sha": head,
                "state": "merged" if state["merged"] else "opened", "author": {"id": 5}}

    async def pages(path):
        if path.endswith("/resource_label_events"):
            return []
        if path.startswith("/issues/4/notes?"):
            return notes
        if path.endswith("/discussions"):
            return [{"notes": [{"id": 3, "body": "approved this merge request", "system": True, "author": {"id": 8},
                                "created_at": "2026-03-01T00:01:02Z"}]}]
        if path.endswith("/versions"):
            return [{"id": 1, "created_at": "2026-03-01T00:01:01Z", "head_commit_sha": head}]
        assert path == f"/repository/commits/{head}/statuses?all=true"
        return [{"id": project, "name": "tests", "author": {"id": project}, "sha": head, "status": "success"}]

    repo.api = SimpleNamespace(request=request, pages=pages)
    return state


def decision(ident, payload):
    date = f"2026-03-01T00:00:0{ident}Z"
    return {"id": ident, "author": {"id": 5}, "created_at": date, "updated_at": date,
            "body": trailer("workflow", payload)}


def authorize(outputs, dependencies):
    contract = {"type": "development", "acceptor": "5", "criteria": ["Build"],
                "deliverables": outputs, "dependencies": dependencies}
    data = {**contract, "issue_version": digest("Build"), "contract_sha": digest(contract)}
    return decision(1, {"action": "authorize", "data": data})


@pytest.mark.asyncio
async def test_issue_uses_registered_mr_evidence_and_cross_project_updates(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab"), ("b/sub", "lab"), ("c/other", "lab")])
    runtime = app.make_runtime(shadow=True)
    main, sub, other = [r.platform for r in app.repositories]
    issue = main.source("issue", 4)
    auth = authorize([{"id": "main", "kind": "mr"}, {"id": "sub", "kind": "mr", "project": "b/sub"}],
                     [{"id": "pre", "kind": "issue", "project": "b/sub", "number": 4}])
    urls = [repo.url(repo.source("mr", 7)) for repo in (main, sub)]
    items = [{"id": key, "kind": "mr", "url": url, "version": head, "criteria": ["Build"]}
             for key, url, head in zip(("main", "sub"), urls, ("a" * 40, "b" * 40), strict=True)]
    manifest = {"contract": note_ref(auth), "items": items}
    notes = [auth, decision(2, {"action": "manifest", "contract": note_ref(auth), "data": manifest})]
    gitlab(main, notes, items[0]["version"])["merged"] = True
    remote = gitlab(sub, [], items[1]["version"])
    await runtime.accept(main, await main.read_events(issue, "first"), None)
    runtime.reduce()
    task = runtime.journal.get(TaskRef(source=issue))
    assert task.observation.dependencies_met == ["pre"]
    assert not task.delivery_ready
    for project, item in enumerate(items, 1):
        url = item["url"]
        assert task.observation.versions[url] == item["version"]
        proof = task.observation.change_evidence[url]
        assert proof["head"] == item["version"] and proof["checks"] == [project]
        assert proof["review"] == [url + "#note_3"]

    runtime.notify(other.platform_id, [other.source("mr", 7)], "unrelated")
    assert not runtime.journal.pending_hints(main.platform_id, 10**15)
    remote["merged"] = True
    for _ in range(2):
        runtime.notify(sub.platform_id, [sub.source("mr", 7), sub.source("issue", 4)], "delivery")
    hint, = runtime.journal.pending_hints(main.platform_id, 10**15)
    assert hint["generation"] == 1
    assert SourceRef.model_validate_json(hint["ref"]) == issue
    runtime.journal.consume_hint(hint["key"], hint["generation"], await main.read_events(issue, "updated"))
    runtime.reduce()
    assert runtime.journal.get(TaskRef(source=issue)).delivery_ready

    gitlab(sub, [], "c" * 40)["merged"] = True
    await runtime.accept(main, await main.read_events(issue, "different head"), None)
    runtime.reduce()
    assert not runtime.journal.get(TaskRef(source=issue)).delivery_ready


@pytest.mark.asyncio
async def test_resolution_is_limited_to_included_projects_on_the_same_host(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab"), ("b/sub", "lab"), ("b/sub", "other")])
    main, sub, foreign = [r.platform for r in app.repositories]
    sub.only = {"mr": [7]}
    url = sub.url(sub.source("mr", 7))
    assert main.resolve_change(url) == (sub, sub.source("mr", 7))
    assert main.resolve_change(sub.url(sub.source("mr", 8))) is None
    assert main.resolve_change(foreign.url(foreign.source("mr", 7))) is None
    assert main.resolve_change(url.replace("b/sub", "missing/path")) is None
    assert main.resolve_change(url + "?other=1") is None


@pytest.mark.asyncio
async def test_ambiguous_gitlab_project_path_rejected(tmp_path, monkeypatch):
    with pytest.raises(ValueError):
        await service(tmp_path, monkeypatch, [("a/main", "lab"), ("a/main", "lab")])


@pytest.mark.asyncio
async def test_managed_service_checks_login_and_review_with_shared_account(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab")])
    raw = app.repositories[0].raw
    provider = raw["tracker"]["provider"]
    provider.update(finalize_issue=True, review_lane={"enabled": True, "reviewer_id": 5, "publisher_id": 5})
    p, _ = await app._platform("main", raw, {}, tmp_path)
    app.repositories[0].platform = p
    p.api.current_user = AsyncMock(return_value="42")
    with pytest.raises(ValueError, match="publisher"):
        await app.verify_publishers()
    p.api.current_user.return_value = "5"
    await app.verify_publishers()
    gitlab(p, [], "a" * 40)["merged"] = True
    mr = p.source("mr", 7)
    assert not (await p.change_evidence(mr, await p.object(mr)))["review"]


@pytest.mark.asyncio
async def test_unregistered_scope_prevents_claim_and_wrong_project_cannot_deliver(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab"), ("b/sub", "lab")])
    main, sub = [r.platform for r in app.repositories]
    issue = main.source("issue", 4)
    notes = [authorize([{"id": "code", "kind": "mr", "project": "b/missing"}], [])]
    gitlab(main, notes, "a" * 40)["merged"] = True
    rejected = await main.read(issue)
    assert not rejected.routed and rejected.source_data["unregistered_projects"] == ["b/missing"]

    auth = authorize([{"id": "code", "kind": "mr", "project": "b/sub"}], [])
    url = main.url(main.source("mr", 7))
    item = {"id": "code", "kind": "mr", "url": url, "version": "a" * 40, "criteria": ["Build"]}
    manifest = {"contract": note_ref(auth), "items": [item]}
    notes[:] = [auth, decision(2, {"action": "manifest", "contract": note_ref(auth), "data": manifest})]
    mismatch = await main.read(issue)
    assert mismatch.routed and url not in mismatch.versions
    worker = SimpleNamespace(platform=main)
    with pytest.raises(ValueError, match="authorized delivery project"):
        await WorkerExecution._issue_manifest(worker, None, mismatch.agreement, [item])
    gitlab(sub, [], "a" * 40)["merged"] = True
    item["url"] = sub.url(sub.source("mr", 7))
    notes[1] = decision(3, {"action": "manifest", "contract": note_ref(auth), "data": manifest})
    assert item["url"] in (await main.read(issue)).delivered
    with pytest.raises(ValueError, match="submitted revision"):
        await WorkerExecution._issue_manifest(worker, None, mismatch.agreement, [{**item, "version": "d" * 40}])


@pytest.mark.asyncio
async def test_delivery_project_capabilities_and_dependency_state(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab"), ("b/sub", "lab")], {
        "a/main": {"required_capabilities": {"*": ["build"], "compute": ["accelerator"]}},
        "b/sub": {"execution_capabilities": ["build"]},
    })
    try:
        main, sub = [r.platform for r in app.repositories]
        issue = main.source("issue", 4)
        draft = {"deliverables": [{"project": "b/sub"}],
                 "dependencies": [{"id": "pre", "project": "b/sub", "kind": "mr", "number": 7}]}
        sub.object = AsyncMock(return_value={"state": "closed"})
        with pytest.raises(ValueError, match="b/sub.*accelerator"):
            await main.check_start(issue, draft, ["compute"])
        sub.object.assert_not_awaited()
        with pytest.raises(ValueError, match="Unmet prerequisite"):
            await main.check_start(issue, draft, [])
        sub.object.return_value = {"state": "merged"}
        await main.check_start(issue, draft, [])
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_checkout_capability_is_bound_to_source_issue_and_requires_checkout(tmp_path, monkeypatch):
    app = await service(tmp_path, monkeypatch, [("a/main", "lab"), ("b/sub", "lab")], {
        "a/main": {"required_checkout_capabilities": {"compute": ["accelerator"]},
                   "issue_execution_capabilities": {"4": ["accelerator"]}},
        "b/sub": {"execution_capabilities": ["accelerator"]},
    })
    try:
        main = app.repositories[0].platform
        issue = main.source("issue", 4)
        draft = {"deliverables": [{"project": "b/sub"}]}
        await main.check_start(issue, draft, ["compute"])
        with pytest.raises(ValueError, match="a/main#5.*accelerator"):
            await main.check_start(main.source("issue", 5), draft, ["compute"])
        with pytest.raises(ValueError, match="a/main#4.*accelerator"):
            await main.check_start(issue, {**draft, "type": "research"}, ["compute"])
        main.required_capabilities = {"compute": ["accelerator"]}
        with pytest.raises(ValueError, match="a/main missing execution capabilities"):
            await main.check_start(issue, {"deliverables": [{}]}, ["compute"])
    finally:
        await app.close()
