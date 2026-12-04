"""Typed error classes for Symphony."""


class SymphonyError(Exception):
    """Base error for all Symphony errors."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


class WorkflowError(SymphonyError):
    """Workflow loading/parsing errors."""
