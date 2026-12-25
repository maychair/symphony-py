from unittest.mock import AsyncMock

import pytest

from symphony.execution_adapter import ProtocolError
from symphony.transports import CodexNative


def snapshot(*active, status="active"):
    return {"status": {"type": status}, "turns": [{"id": turn, "status": "inProgress"} for turn in active]}


def session(tmp_path, snapshots, errors=(), **options):
    native = CodexNative({"command": "unused", **options}, tmp_path, {}, model=None, effort=None)
    native.thread = "owned"
    native.end = AsyncMock()
    reads = iter(snapshots)
    failures = iter(errors)
    interrupts = []

    async def rpc(method, params):
        assert params["threadId"] == "owned"
        if method == "thread/read":
            data = next(reads, snapshots[-1])
            return {"thread": {"id": "owned", "cwd": str(tmp_path), **data}}
        assert method == "turn/interrupt"
        interrupts.append(params["turnId"])
        if error := next(failures, None):
            raise error
        return {}

    native.rpc = rpc
    return native, interrupts


def switched():
    return ProtocolError("turn/interrupt: expected active turn id old but found unverified")


@pytest.mark.asyncio
async def test_halt_only_interrupts_the_latest_turn(tmp_path):
    history = snapshot("stale", "current")
    settling = snapshot("stale", status="idle")
    settling["turns"].append({"id": "current", "status": "interrupted"})
    native, interrupts = session(tmp_path, [history, history, settling, snapshot(status="idle")])
    receipt = await native.halt()
    assert interrupts == ["current"]
    assert receipt["native_state"] == "idle"
    native.end.assert_awaited_once()


@pytest.mark.asyncio
async def test_idle_label_alone_is_not_stop_evidence(tmp_path):
    stale = snapshot("old", status="idle")
    stale["turns"].append({"id": "current", "status": "completed"})
    native, interrupts = session(tmp_path, [stale, stale, {**stale, "id": "other"}])
    with pytest.raises(ProtocolError, match="recorded owner"):
        await native.halt()
    assert not interrupts
    native.end.assert_not_awaited()


@pytest.mark.asyncio
async def test_changed_turn_is_targeted_only_after_owner_readback(tmp_path):
    native, interrupts = session(tmp_path, [
        snapshot("old"), snapshot("new"), snapshot(status="idle"),
    ], [switched()])
    receipt = await native.halt()
    assert interrupts == ["old", "new"]
    assert receipt["native_state"] == "idle"


@pytest.mark.asyncio
async def test_finished_turn_during_interrupt_needs_no_second_interrupt(tmp_path):
    native, interrupts = session(tmp_path, [snapshot("old"), snapshot(status="idle")], [switched()])
    receipt = await native.halt()
    assert interrupts == ["old"]
    assert receipt["native_state"] == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [{"id": "other"}, {"cwd": "/elsewhere"}])
async def test_changed_owner_after_interrupt_race_fails_closed(tmp_path, change):
    native, interrupts = session(tmp_path, [snapshot("old"), {**snapshot("new"), **change}], [switched()])
    with pytest.raises(ProtocolError, match="recorded owner"):
        await native.halt()
    assert interrupts == ["old"]
    native.end.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("retries", [0, 1])
async def test_interrupt_races_are_bounded(tmp_path, retries):
    errors = [switched(), switched()]
    native, interrupts = session(tmp_path, [snapshot("old"), snapshot("new")], errors, interrupt_retries=retries)
    with pytest.raises(ProtocolError) as raised:
        await native.halt()
    assert raised.value is errors[retries]
    assert interrupts == ["old", "new"][:retries + 1]
    native.end.assert_not_awaited()


@pytest.mark.asyncio
async def test_unrelated_interrupt_error_propagates(tmp_path):
    error = ProtocolError("turn/interrupt: connection lost")
    native, interrupts = session(tmp_path, [snapshot("old"), snapshot(status="idle")], [error])
    with pytest.raises(ProtocolError) as raised:
        await native.halt()
    assert raised.value is error
    assert interrupts == ["old"]
    native.end.assert_not_awaited()
