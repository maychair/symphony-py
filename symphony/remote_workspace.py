"""Workspace operations shipped to the selected SSH host using its system Python."""
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def save(path, record):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as out:
        json.dump(record, out)
        out.flush()
        os.fsync(out.fileno())
    os.replace(out.name, path)


def git(directory, *args):
    return subprocess.check_output(["git", "-c", "core.hooksPath=/dev/null", "-C", str(directory), *args],
                                   stderr=subprocess.DEVNULL, timeout=120).decode().strip()


def install_input(cwd, key, kind, version):
    if not re.fullmatch(r"[a-f0-9]{64}", key) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", version):
        raise ValueError("Invalid input identity")
    base = cwd / "inputs"
    dest = base / key
    if dest.resolve() != dest or kind not in {"report", "git"}:
        raise ValueError("Invalid input destination")
    base.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=base) as staging:
        temp = Path(staging)
        payload = temp / ("report.md" if kind == "report" else "input.bundle")
        with payload.open("xb") as stream:
            shutil.copyfileobj(sys.stdin.buffer, stream)
        if kind == "report":
            if hashlib.sha256(payload.read_bytes()).hexdigest() != version:
                raise ValueError("Report digest changed during transfer")
            payload.chmod(0o444)
        else:
            git(temp, "clone", "--no-checkout", str(payload), "source")
            git(temp / "source", "checkout", "--detach", version)
            git(temp / "source", "remote", "remove", "origin")
            payload.unlink()
        if not dest.exists():
            temp.rename(dest)
        path = dest / ("report.md" if kind == "report" else "source")
        if path.resolve() != path:
            raise ValueError("Input owner path changed")
        actual = hashlib.sha256(path.read_bytes()).hexdigest() if kind == "report" else git(path, "rev-parse", "HEAD")
        if actual != version or kind == "git" and git(path, "status", "--porcelain"):
            raise ValueError("Worker input does not match the retained revision")


def main(args):
    operation, directory, task, owner, previous, *values = args
    path = Path(directory)
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("Remote workspace must be a canonical absolute path")
    ledger = path.parent / ".symphony-remote-owners"
    if ledger.is_symlink():
        raise ValueError("Invalid remote owner directory")
    ledger.mkdir(parents=True, exist_ok=True, mode=0o700)
    key = hashlib.sha256(path.name.encode()).hexdigest()
    marker = ledger / key
    with (ledger / (key + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        exists = path.is_dir()
        path.mkdir(exist_ok=True)
        legacy = path / ".symphony-executor"
        old = marker if marker.exists() else legacy
        if old.is_symlink():
            raise ValueError("Invalid remote owner marker")
        record = json.loads(old.read_text()) if old.exists() else {}
        if operation == "acquire":
            if record and (record.get("task") != task or record.get("owner") not in (owner, previous)):
                raise ValueError("Remote workspace has another owner")
            if not record and any(path.iterdir()):
                raise ValueError("Remote workspace is occupied")
            save(marker, {**record, "task": task, "owner": owner, "prepared": exists and bool(record.get("prepared"))})
            if old == legacy and legacy.exists():
                legacy.unlink()
            return
        if record.get("task") != task or record.get("owner") != owner:
            raise ValueError("Remote workspace owner changed")
        if operation == "input":
            install_input(path, *values)
        elif operation == "hook":
            name, script, timeout = values
            if name == "after_create" and record.get("prepared"):
                return
            subprocess.run(["bash", "-lc", script], cwd=path, timeout=float(timeout), check=True,
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if name == "after_create":
                save(marker, {**record, "prepared": True})
        else:
            raise ValueError("Unknown remote workspace operation")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except subprocess.SubprocessError:
        sys.exit("Remote workspace command failed or exceeded its timeout")
