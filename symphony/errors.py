"""Typed error classes for Symphony."""


class SymphonyError(Exception):
    """Base error for all Symphony errors."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


class WorkflowError(SymphonyError):
    """Workflow loading/parsing errors."""


class ConfigError(SymphonyError):
    """Configuration validation errors."""


class TrackerError(SymphonyError):
    """Issue tracker communication errors."""


class WorkspaceError(SymphonyError):
    """Workspace creation/management errors."""


class AgentError(SymphonyError):
    """Codex agent session errors."""
