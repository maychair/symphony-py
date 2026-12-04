"""Run local lifecycle hooks in an owned workspace."""
from __future__ import annotations

import asyncio
from pathlib import Path

from pydantic import BaseModel

from symphony.logging_ import get_logger

log = get_logger(__name__)
_MAX_HOOK_OUTPUT = 4096


class WorkspaceHooks(BaseModel):
    after_create: str | None = None
    before_run: str | None = None
    after_run: str | None = None
    before_remove: str | None = None
    timeout_ms: int = 60000

    async def run(self, name: str, script: str, cwd: Path, environment: dict) -> bool:
        """Execute a hook script via bash -lc. Returns True on success."""
        log.info("hook.started", hook=name, cwd=str(cwd))
        timeout_s = self.timeout_ms / 1000.0

        try:
            proc = await asyncio.create_subprocess_exec(
                "bash", "-lc", script,
                cwd=str(cwd),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=environment,
            )
        except OSError as e:
            log.error("hook.spawn_failed", hook=name, error=str(e))
            return False

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout_s
            )
        except asyncio.TimeoutError:
            log.error("hook.timeout", hook=name, timeout_ms=self.timeout_ms)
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
