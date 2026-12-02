"""Carry Git provenance from the source distribution into the installed wheel."""
import json
from pathlib import Path
import subprocess
import tempfile

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        source = Path(self.root)
        relative = "symphony/_build.json"
        stamp = source / relative
        self.temporary = None
        if not stamp.is_file():
            commit = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=source,
                                    text=True, capture_output=True)
            if commit.returncode:
                return
            status = subprocess.check_output(["git", "status", "--porcelain"], cwd=source)
            self.temporary = tempfile.TemporaryDirectory()
            stamp = Path(self.temporary.name) / "build.json"
            stamp.write_text(json.dumps({"commit": commit.stdout.strip(), "dirty": bool(status)}))
        build_data["force_include"][str(stamp)] = relative

    def finalize(self, version, build_data, artifact_path):
        if self.temporary is not None:
            self.temporary.cleanup()
