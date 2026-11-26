"""Workspace creation, hook execution, and cleanup."""

from __future__ import annotations

import asyncio
import re
import shutil
import signal
from pathlib import Path

from symphony.config import HooksConfig, WorkspaceConfig
from symphony.errors import WorkspaceError
from symphony.logging_ import get_logger
from symphony.models import Workspace

log = get_logger(__name__)

_SAFE_CHARS = re.compile(r"[^A-Za-z0-9._-]")
_MAX_HOOK_OUTPUT = 4096


class WorkspaceManager:
    """Manages per-issue workspace directories and lifecycle hooks."""

    def __init__(self, config: WorkspaceConfig, hooks: HooksConfig, *, environment=None) -> None:
        self._root = config.root.resolve()
        self._hooks = hooks
        self._environment = environment

    @staticmethod
    def sanitize_key(identifier: str) -> str:
        """Replace non-safe characters with underscore."""
        return _SAFE_CHARS.sub("_", identifier)

    def _validate_path(self, workspace_path: Path) -> None:
        """Ensure workspace_path is inside workspace root."""
        try:
            workspace_path.resolve().relative_to(self._root.resolve())
        except ValueError:
            raise WorkspaceError(
                "invalid_workspace_path",
                f"Path {workspace_path} is outside root {self._root}",
            )

    async def create_for_issue(self, identifier: str) -> Workspace:
        """Create or reuse a workspace directory for an issue.

        Runs after_create hook on new directories. On hook failure,
        removes the directory and raises WorkspaceError.
        """
        # Validate the raw identifier path first to catch traversal attempts
        raw_path = self._root / identifier
        self._validate_path(raw_path)

        workspace_key = self.sanitize_key(identifier)
        workspace_path = self._root / workspace_key
        self._validate_path(workspace_path)

        created_now = False

        if workspace_path.exists() and not workspace_path.is_dir():
            workspace_path.unlink()

        if not workspace_path.exists():
            workspace_path.mkdir(parents=True, exist_ok=True)
            created_now = True
            log.info(
                "workspace.created",
                identifier=identifier,
                path=str(workspace_path),
            )

        if created_now and self._hooks.after_create:
            ok = await self._run_hook("after_create", self._hooks.after_create, workspace_path)
            if not ok:
                shutil.rmtree(workspace_path, ignore_errors=True)
                raise WorkspaceError(
                    "hook_failed",
                    f"after_create hook failed for {identifier}",
                )

        return Workspace(
            path=workspace_path,
            workspace_key=workspace_key,
            created_now=created_now,
        )

    async def cleanup(self, identifier: str) -> None:
        """Remove a workspace directory, running before_remove hook first."""
        workspace_key = self.sanitize_key(identifier)
        workspace_path = self._root / workspace_key

        if not workspace_path.exists():
            return

        if self._hooks.before_remove:
            await self._run_hook("before_remove", self._hooks.before_remove, workspace_path)

        shutil.rmtree(workspace_path, ignore_errors=True)
        log.info("workspace.removed", identifier=identifier, path=str(workspace_path))

    async def run_before_run(self, workspace_path: Path) -> bool:
        """Run before_run hook. Returns True on success."""
        if not self._hooks.before_run:
            return True
        return await self._run_hook("before_run", self._hooks.before_run, workspace_path)

    async def run_after_create(self, path: Path) -> bool:
        return not self._hooks.after_create or await self._run_hook("after_create", self._hooks.after_create, path)

    async def run_after_run(self, workspace_path: Path) -> None:
        """Run after_run hook (best-effort, failures logged and ignored)."""
        if self._hooks.after_run:
            await self._run_hook("after_run", self._hooks.after_run, workspace_path)

    async def _run_hook(self, name: str, script: str, cwd: Path) -> bool:
        """Execute a hook script via bash -lc. Returns True on success."""
        log.info("hook.started", hook=name, cwd=str(cwd))
        timeout_s = self._hooks.timeout_ms / 1000.0

        try:
            proc = await asyncio.create_subprocess_exec(
                "bash", "-lc", script,
                cwd=str(cwd),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._environment,
            )
        except OSError as e:
            log.error("hook.spawn_failed", hook=name, error=str(e))
            return False

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout_s
            )
        except asyncio.TimeoutError:
            log.error("hook.timeout", hook=name, timeout_ms=self._hooks.timeout_ms)
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                proc.kill()
            return False

        if stdout:
            log.debug("hook.stdout", hook=name, output=stdout[:_MAX_HOOK_OUTPUT].decode(errors="replace"))
        if stderr:
            log.debug("hook.stderr", hook=name, output=stderr[:_MAX_HOOK_OUTPUT].decode(errors="replace"))

        if proc.returncode != 0:
            log.error("hook.failed", hook=name, returncode=proc.returncode)
            return False

        log.info("hook.completed", hook=name)
        return True
