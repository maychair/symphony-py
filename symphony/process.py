"""Time-bound a child process and reap it on timeout or cancellation."""
import asyncio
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
