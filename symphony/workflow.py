"""Load YAML front matter and prompts from WORKFLOW.md."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel

from symphony.errors import WorkflowError


class WorkflowDefinition(BaseModel):
    """Parsed WORKFLOW.md content."""

    config: dict = {}
    prompt_template: str = ""


class WorkflowLoader:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def load(self) -> WorkflowDefinition:
        if not self.path.exists():
            raise WorkflowError("missing_workflow_file", f"File not found: {self.path}")
        try:
            text = self.path.read_text(encoding="utf-8")
        except OSError as error:
            raise WorkflowError("missing_workflow_file", str(error)) from error
        config, prompt = self._parse(text)
        return WorkflowDefinition(config=config, prompt_template=prompt)

    @staticmethod
    def _parse(text: str) -> tuple[dict, str]:
        """Split text into front matter dict and prompt template string."""
        lines = text.split("\n")

        if not lines or lines[0].strip() != "---":
            return {}, text.strip()

        # Find closing separator
        end_idx = None
        for i in range(1, len(lines)):
            if lines[i].strip() == "---":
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
