"""Examples that exercise the project's configured rules, including their boundaries."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(("rule", "rejected", "allowed"), [
    ("S102", "exec(source)", "print(source)"),
    ("S307", "eval(source)", "source.strip()"),
    ("TID251", "from importlib import import_module as load", "import importlib.metadata"),
    ("TID251", "import builtins\nbuiltins.__import__(source)", "import json"),
    ("TID251", "from types import new_class", "class Message: pass"),
    ("B009", 'getattr(item, "name")', 'getattr(item, "name", None)'),
    ("B010", 'setattr(item, "name", source)', "item.name = source"),
    ("B006", "def parse(items=[]): pass", "def parse(items=None): pass"),
    ("PLW0602", "def read():\n    global source\n    return source", "def read(): return source"),
    ("PLW0603", "def set_value():\n    global source\n    source = 'new'", "def value(): return 'new'"),
    ("PLW0604", "global value", "value = 'local'"),
    ("RUF018", "assert (value := source)\nprint(value)", "value = source\nassert value\nprint(value)"),
    ("RUF018", "assert (value := source)\nprint(value)", "assert (value := source)\nassert value"),
    ("ANN401", "from typing import Any\ndef read(item: Any): pass", "def read(item: object): pass"),
    ("B024", "from abc import ABC\nclass Base(ABC): pass",
     "from abc import ABC, abstractmethod\nclass Base(ABC):\n    @abstractmethod\n    def send(self): ..."),
    ("E731", "key = lambda x: x.name", "items.sort(key=lambda x: x.name)"),
    ("PLW0108", "list(map(lambda x: str(x), items))", "list(map(str, items))"),
])
def test_configured_ruff_rule(rule, rejected, allowed):
    prefix = "from types import SimpleNamespace\nitem = SimpleNamespace()\nitems = [item]\nsource = 'text'\n"
    for snippet, expected in ((rejected, {rule}), (allowed, set())):
        result = subprocess.run(
            [sys.executable, "-m", "ruff", "check", "--config", "pyproject.toml",
             "--output-format", "json", "--stdin-filename", "symphony/example.py", "-"],
            cwd=ROOT, input=prefix + snippet + "\n", capture_output=True, text=True,
        )
        assert result.returncode == int(bool(expected)), result.stderr or result.stdout
        assert {finding["code"] for finding in json.loads(result.stdout)} == expected


@pytest.mark.parametrize(("annotation", "expected"), [("bool", []), ("str", ["reportReturnType"])])
def test_callback_returns_a_predicate(tmp_path, annotation, expected):
    fixture = tmp_path / "callback_contract.py"
    fixture.write_text(
        "from symphony.domain import Transition\n"
        "from symphony.platform import StateCallback\n"
        f"def matches(callback: StateCallback, transition: Transition) -> {annotation}:\n"
        "    return callback.matches(transition)\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "-m", "pyright", "--project", "pyproject.toml", "--pythonpath", sys.executable,
         "--outputjson", str(fixture)], cwd=ROOT, capture_output=True, text=True,
    )
    assert result.returncode == int(bool(expected)), result.stderr or result.stdout
    assert [item["rule"] for item in json.loads(result.stdout)["generalDiagnostics"]] == expected


def test_architecture_reports_the_bad_edge_and_the_supported_entrypoint(tmp_path):
    # Scan a disposable copy so line numbers and the editable install stay untouched.
    package = tmp_path / "symphony"
    shutil.copytree(ROOT / "symphony", package, ignore=shutil.ignore_patterns("__pycache__"))
    (package / "subset_probe.py").write_text("from symphony.tracker.forges import GitLabPlatform\n")
    with (package / "lifecycle.py").open("a") as stream:
        stream.write("\nfrom symphony import subset_probe\n")
    with (package / "execution.py").open("a") as stream:
        stream.write("\nfrom symphony import cursor_native\n")
    result = subprocess.run(
        ["lint-imports", "--config", str(ROOT / "pyproject.toml"), "--no-cache"],
        cwd=tmp_path, env=dict(os.environ, PYTHONPATH=str(tmp_path)), capture_output=True, text=True,
    )
    assert result.returncode == 1, result.stderr or result.stdout
    for detail in ("symphony.subset_probe", "symphony.tracker.forges", "symphony.cursor_native",
                   "TaskEvent", "SYMPHONY_EXECUTION_CONFIG"):
        assert detail in result.stdout
