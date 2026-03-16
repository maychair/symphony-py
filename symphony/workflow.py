"""WORKFLOW.md loader and file watcher."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING, Callable

import yaml

from symphony.errors import WorkflowError
from symphony.logging_ import get_logger
from symphony.models import WorkflowDefinition

if TYPE_CHECKING:
    pass

log = get_logger(__name__)

_SEPARATOR = "---"


class WorkflowLoader:
    """Loads and watches WORKFLOW.md files."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._current: WorkflowDefinition | None = None
        self._last_good: WorkflowDefinition | None = None

    def load(self) -> WorkflowDefinition:
        """Parse WORKFLOW.md and return a WorkflowDefinition.

        Raises:
            WorkflowError: On missing file, parse error, or non-map front matter.
        """
        if not self.path.exists():
            raise WorkflowError("missing_workflow_file", f"File not found: {self.path}")

        try:
            text = self.path.read_text(encoding="utf-8")
        except OSError as e:
            raise WorkflowError("missing_workflow_file", str(e)) from e

        config, prompt_template = self._parse(text)
        wf = WorkflowDefinition(config=config, prompt_template=prompt_template)
        self._current = wf
        self._last_good = wf
        return wf

    @property
    def effective(self) -> WorkflowDefinition:
        """Return the current effective workflow (last known good on failure)."""
        if self._last_good is not None:
            return self._last_good
        if self._current is not None:
            return self._current
        raise WorkflowError("missing_workflow_file", "No workflow loaded yet")

    def reload(self) -> WorkflowDefinition:
        """Reload the workflow file. On failure, keep last good config."""
        try:
            return self.load()
        except WorkflowError:
            log.error("workflow.reload_failed", path=str(self.path))
            raise

    async def watch(self, on_reload: Callable[[], None]) -> None:
        """Watch WORKFLOW.md for changes and invoke callback on reload."""
        from watchfiles import awatch

        log.info("workflow.watch_started", path=str(self.path))
        async for _changes in awatch(self.path):
            log.info("workflow.file_changed", path=str(self.path))
            try:
                self.reload()
                on_reload()
                log.info("workflow.reloaded")
            except WorkflowError as e:
                log.error(
                    "workflow.reload_failed",
                    code=e.code,
                    message=e.message,
                )

    @staticmethod
    def _parse(text: str) -> tuple[dict, str]:
        """Split text into front matter dict and prompt template string."""
        lines = text.split("\n")

        if not lines or lines[0].strip() != _SEPARATOR:
            return {}, text.strip()

        # Find closing separator
        end_idx = None
        for i in range(1, len(lines)):
            if lines[i].strip() == _SEPARATOR:
                end_idx = i
                break

        if end_idx is None:
            return {}, text.strip()

        front_matter_text = "\n".join(lines[1:end_idx])
        prompt_text = "\n".join(lines[end_idx + 1 :]).strip()

        if not front_matter_text.strip():
            return {}, prompt_text

        try:
            parsed = yaml.safe_load(front_matter_text)
        except yaml.YAMLError as e:
            raise WorkflowError("workflow_parse_error", f"Invalid YAML: {e}") from e

        if parsed is None:
            return {}, prompt_text

        if not isinstance(parsed, dict):
            raise WorkflowError(
                "workflow_front_matter_not_a_map",
                f"Front matter must be a mapping, got {type(parsed).__name__}",
            )

        return parsed, prompt_text
