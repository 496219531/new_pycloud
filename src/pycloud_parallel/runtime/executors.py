from __future__ import annotations

"""Executor compatibility helpers."""

import asyncio
import contextvars
import functools
from typing import Any


def _shutdown_executor(executor: Any, *, wait: bool = False, cancel_futures: bool = True) -> None:
    """Shut down an executor while remaining compatible with Python 3.8."""
    if executor is None:
        return
    try:
        executor.shutdown(wait=wait, cancel_futures=cancel_futures)
    except TypeError as exc:
        if "cancel_futures" not in str(exc):
            raise
        executor.shutdown(wait=wait)


async def _to_thread(func, /, *args, **kwargs):
    """Run blocking work in a thread, preserving the caller's context on Python 3.8."""
    loop = asyncio.get_running_loop()
    context = contextvars.copy_context()
    call = functools.partial(context.run, func, *args, **kwargs)
    return await loop.run_in_executor(None, call)
