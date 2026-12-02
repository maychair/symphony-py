"""Static conformance at the built-in adapter factories used by deployment."""

from typing import assert_type

from symphony.cursor_native import CursorAdapter
from symphony.execution_adapter import ExecutionBinding, Session, SessionRequest
from symphony.transports import CodexAdapter, OmpAdapter


def session_contract(request: SessionRequest, binding: ExecutionBinding, cursor: CursorAdapter,
                     codex: CodexAdapter, omp: OmpAdapter) -> tuple[Session, Session, Session]:
    assert_type(binding.session(request), Session)
    return cursor.session(request), codex.session(request), omp.session(request)
