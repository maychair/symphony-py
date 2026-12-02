"""Static conformance at the built-in adapter factories used by deployment."""

from typing import assert_type

from pydantic import JsonValue

from symphony.cursor_native import CursorAdapter
from symphony.execution_adapter import ExecutionBinding, HostTool, Session, SessionRequest, SessionView
from symphony.transports import CodexAdapter, OmpAdapter


def session_contract(request: SessionRequest, binding: ExecutionBinding, cursor: CursorAdapter,
                     codex: CodexAdapter, omp: OmpAdapter, external: Session) -> tuple[SessionView, ...]:
    assert_type(binding.session(request), SessionView)
    return cursor.session(request), codex.session(request), omp.session(request), external


async def callback_contract(request: SessionRequest, session: SessionView, submit: HostTool) -> None:
    await session.consume(submit, lambda metadata: None)
    assert_type(await submit("jira_rest", {}), JsonValue)
    if request.host_tool is not None:
        assert_type(await request.host_tool("jira_rest", {}), JsonValue)
