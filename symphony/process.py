"""Time-bound a child process and reap it on timeout or cancellation."""
import asyncio
import os
from contextlib import asynccontextmanager, suppress


@asynccontextmanager
async def child_deadline(child: asyncio.subprocess.Process, seconds: float):
    try:
        async with asyncio.timeout(seconds):
            yield
    finally:
        if child.returncode is None:
            with suppress(ProcessLookupError):
                child.kill()
            await child.wait()


def signal_group(child: asyncio.subprocess.Process, signum: int) -> None:
    with suppress(ProcessLookupError):
        os.killpg(child.pid, signum)


async def wait_group(child: asyncio.subprocess.Process, *, interval: float) -> None:
    while True:
        try:
            os.killpg(child.pid, 0)
        except ProcessLookupError:
            return
        await asyncio.sleep(interval)
