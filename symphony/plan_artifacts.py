"""Retain content-addressed plan artifacts and supervise independent checks on frozen sources."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from symphony.check_runner import input_snapshot
from symphony.domain import digest
from symphony.plan import PlanGap, require
from symphony.platform import now_ms
from symphony.tracker.files import write_atomic


def sha(data):
    return hashlib.sha256(data).hexdigest()


def root_for(root, identity, version):
    return retained_directory(root, digest(identity), version)


def retained_directory(root, producer, version):
    require(isinstance(producer, str) and re.fullmatch(r"[0-9a-f]{64}", producer), "Invalid artifact producer")
    require(isinstance(version, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", version), "Invalid artifact version")
    return root / producer / version


def git(directory, *cmd, binary=False):
    args = ["/usr/bin/git", "--no-replace-objects", "-c", "core.hooksPath=/dev/null", "-C", str(directory), *cmd]
    res = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60,
                         env={"PATH": "/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM": "1", "LC_ALL": "C"})
    if res.returncode:
        raise PlanGap("Fixed Git artifact could not be read: " + cmd[0])
    return res.stdout if binary else res.stdout.decode().strip()


def verify_retained(root, identity, artifact):
    directory = root_for(root, identity, artifact["version"])
    require(not directory.is_symlink(), "Unexpected artifact symlink")
    if artifact["kind"] == "report":
        path = directory / "report.md"
        require(path.is_file() and not path.is_symlink() and sha(path.read_bytes()) == artifact["version"],
                "Retained report content changed")
    else:
        repository = directory / "source.git"
        require(repository.is_dir() and not repository.is_symlink()
                and git(repository, "cat-file", "-t", artifact["version"]) == "commit", "Retained Git revision unavailable")
    return directory


async def native_clone(platform, dest):
    cli = platform.api.cli
    if platform.provider == "gitlab":
        args = [cli, "repo", "clone", platform.web_base + ".git", str(dest), "--", "--mirror"]
    else:
        args = [cli, "repo", "clone", platform.host + "/" + platform.slug, str(dest), "--", "--mirror"]
    proc = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.DEVNULL,
                                               stderr=asyncio.subprocess.DEVNULL, env=platform.api.env)
    try:
        async with asyncio.timeout(120):
            rc = await proc.wait()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    require(rc == 0, "Native repository clone failed")


async def retain_commit(directory, platform, version):
    directory.mkdir(parents=True, exist_ok=True)
    repository = directory / "source.git"
    if not repository.exists():
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            candidate = Path(temporary) / "repo.git"
            await native_clone(platform, candidate)
            require(git(candidate, "cat-file", "-t", version) == "commit", "Pinned commit not found")
            tree = git(candidate, "ls-tree", "-rz", version, binary=True).split(b"\0")
            require(len(tree) <= 10001 and all(not e.startswith(b"160000 ") for e in tree), "Unsupported Git tree")
            if not repository.exists():
                candidate.rename(repository)
    return repository


async def retain(root, platform, identity, declared, argument):
    ident, kind = declared["id"], declared["kind"]
    if kind == "report":
        body = argument.get("body")
        require(isinstance(body, str) and body.strip() and "\0" not in body and "<!-- symphony-" not in body
                and not re.search(r"(?m)^/\w+", body) and len(body.encode()) <= 16384, "Invalid report contents")
        version = sha(body.encode())
        directory = root_for(root, identity, version)
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "report.md"
        if not path.exists():
            with path.open("xb") as stream:
                stream.write(body.encode())
                stream.flush()
                os.fsync(stream.fileno())
        record = dict(id=ident, kind=kind, version=version, source=digest([identity, ident, version]), body=body)
    else:
        require(kind in {"pr", "mr"} and kind == platform.change_kind, "Unsupported native artifact type")
        url, version = argument.get("url", ""), argument.get("version", "")
        number = platform.change_number(url)
        require(number, "Change request is outside the owning repository")
        obj = await platform.object(platform.source(kind, number))
        require(obj["head"] == version and obj["target"] == declared["target_branch"], "Change request inputs changed")
        directory = root_for(root, identity, version)
        await retain_commit(directory, platform, version)
        record = dict(id=ident, kind=kind, version=version, source=digest([identity, ident, version]),
                      url=url, target_branch=declared["target_branch"])
    verify_retained(root, identity, record)
    return record


def pin(root, identity, artifact, owner):
    directory = verify_retained(root, identity, artifact)
    write_atomic(directory / "consumers" / (digest(owner) + ".json"), owner)


def tracked_files(repository, version):
    tree = git(repository, "ls-tree", "-rz", version, binary=True).split(b"\0")[:-1]
    require(len(tree) <= 10000, "Unsupported Git dependency tree")
    with subprocess.Popen(
        ["/usr/bin/git", "--no-replace-objects", "-C", str(repository), "cat-file", "--batch"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={"PATH": "/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM": "1", "LC_ALL": "C"},
    ) as proc:
        for entry in tree:
            head, name = entry.split(b"\t", 1)
            mode, kind, object_id = head.split()
            require(kind == b"blob" and mode in (b"100644", b"100755", b"120000"),
                    "Unsupported Git dependency entry")
            name = name.decode("utf-8")
            require(all(part not in ("", ".", "..") for part in name.split("/")), "Invalid Git dependency path")
            proc.stdin.write(object_id + b"\n")
            proc.stdin.flush()
            header = proc.stdout.readline().split()
            require(len(header) == 3 and header[:2] == [object_id, b"blob"] and header[2].isdigit(),
                    "Unreadable Git dependency blob")
            size = int(header[2])
            data = proc.stdout.read(size)
            require(len(data) == size and proc.stdout.read(1) == b"\n", "Truncated Git dependency blob")
            yield "source/" + name, mode.decode("ascii"), data


def materialize_check_inputs(root, directory, dependencies, binding, generation):
    packages = []
    directory.mkdir()
    for dep in dependencies:
        retained = retained_directory(root, dep["producer"], dep["version"])
        require(not retained.is_symlink(), "Unexpected artifact symlink")
        report, repository = retained / "report.md", retained / "source.git"
        if report.is_file() and not report.is_symlink():
            body = report.read_bytes()
            require(sha(body) == dep["version"], "Retained report content changed")
            entries = [("report.md", "100644", body)]
        else:
            require(repository.is_dir() and not repository.is_symlink()
                    and git(repository, "cat-file", "-t", dep["version"]) == "commit", "Retained Git revision unavailable")
            entries = tracked_files(repository, dep["version"])
        package = digest(dep)
        dest = directory / package
        dest.mkdir()
        files, links = [], []
        for name, mode, data in entries:
            path = dest / name
            path.parent.mkdir(parents=True, exist_ok=True)
            item = dict(path=name, mode=mode, size=len(data), sha256=sha(data))
            if mode == "120000":
                item["target"] = data.decode("utf-8")
                path.symlink_to(item["target"])
                links.append(path)
            else:
                path.write_bytes(data)
                path.chmod(0o555 if mode == "100755" else 0o444)
            files.append(item)
        require(all(path.resolve().is_relative_to(dest.resolve()) for path in links), "Git dependency symlink leaves its package")
        packages.append(dict(input=dep, path=package, files=files))
    manifest = directory / "manifest.json"
    write_atomic(manifest, dict(binding=binding, generation=generation, packages=packages))
    return manifest


async def run_check(root, task, facts, check_id, workspace, journal, *, override_revision=None):
    candidate = facts["candidate"]
    check = facts["policy"]["checks"].get(check_id)
    require(check and check["kind"] == "command" and check_id in {x for v in facts["scope"]["verification_checks"].values() for x in v},
            "Host check was not assigned to this verifier")
    artifact = next((a for a in candidate["artifacts"] if a["id"] == check["artifact"]), None)
    require(artifact and artifact["kind"] in {"mr", "pr"}, "Supervised command checks require a Git artifact")
    require(isinstance(check.get("command"), str) and check["command"].strip() and type(check.get("timeout_ms")) is int
            and check["timeout_ms"] > 0, "Invalid supervised command")
    rev = override_revision or facts["binding"].get("revisions", {}).get(artifact["id"], artifact["version"])
    fixed = verify_retained(root, facts["work"], {**artifact, "version": rev})
    require(re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", rev), "Invalid check revision")
    dependencies = facts["binding"].get("inputs") or []
    require(dependencies == (facts.get("inputs") or []), "Check inputs do not match the execution binding")
    ident = digest([task.attempt.id, facts["binding_sha"], check_id, rev])
    directory = journal / "checks" / ident
    directory.mkdir(parents=True, exist_ok=True)
    checkout, git_dir = directory / "snapshot", directory / "git"
    receiptfile = directory / "receipt.json"
    specfile = directory / "spec.json"
    if not receiptfile.exists():
        require(not specfile.exists(), "An earlier check has no confirmed stop receipt")
        require(not checkout.exists(), "Check preparation requires owner reconciliation")
        git(directory, "clone", "--no-local", "--no-checkout", "--separate-git-dir", str(git_dir), str(fixed / "source.git"), str(checkout))
        git(checkout, "checkout", "--detach", rev)
        budget = task.budget_ms - task.used_ms
        require(budget > 0, "Check budget exhausted")
        manifest = materialize_check_inputs(root, directory / "inputs", dependencies, facts["binding"], task.generation)
        spec = dict(id=ident, binding=facts["binding"], generation=task.generation, check=check_id,
                    revision=rev, command=check["command"], workspace=str(checkout), git_directory=str(git_dir),
                    timeout_ms=min(budget, check["timeout_ms"]), deadline_ms=now_ms() + budget, max_output_bytes=1048576,
                    candidate=candidate["digest"], policy_sha=digest(facts["policy"]), path=check.get("path", ["/usr/bin","/bin"]),
                    read_roots=check.get("read_roots", []), input_manifest=str(manifest),
                    inputs_sha=digest(dependencies), workspace_sha=sha(manifest.read_bytes()))
        write_atomic(specfile, spec)
        proc = await asyncio.create_subprocess_exec(sys.executable, str(Path(__file__).with_name("check_runner.py")), str(specfile),
                       stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        try:
            await proc.wait()
        finally:
            if proc.returncode is None:
                proc.terminate()
                await proc.wait()
    require(receiptfile.exists(), "Supervisor stop or receipt is unconfirmed")
    receipt = json.loads(receiptfile.read_text())
    spec = json.loads(specfile.read_text())
    require(spec.get("binding") == facts["binding"] and spec.get("generation") == task.generation,
            "Supervisor check binding changed")
    if spec.get("input_manifest") is not None or dependencies:
        require(spec.get("input_manifest") == str(directory / "inputs" / "manifest.json")
                and spec.get("inputs_sha") == receipt.get("inputs_sha") == digest(dependencies)
                and spec.get("workspace_sha") == receipt.get("workspace_sha")
                and (not receipt.get("snapshot_valid") or input_snapshot(spec)),
                "Supervisor dependency receipt mismatch")
    require(receipt.get("id") == ident and receipt.get("candidate") == candidate["digest"]
            and receipt.get("revision") == rev and receipt.get("command") == check["command"]
            and receipt.get("policy_sha") == digest(facts["policy"])
            and receipt["output_sha"] == sha((directory / "output").read_bytes()), "Supervisor receipt mismatch")
    return {"id": check_id, "kind": "command", "receipt": receipt, "passed": receipt.get("exit_code") == 0
            and receipt.get("reason") == "completed" and receipt.get("snapshot_valid") and receipt.get("native_stop_confirmed")}
