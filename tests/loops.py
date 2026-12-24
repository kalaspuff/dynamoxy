"""One event loop for the many short runs of a test, instead of a new one for each.

Windows has no socket pairs: each new event loop connects its own over loopback TCP, and ``accept()`` waits for that
connection without a limit. When thousands of loops are made in a row, one now and then never arrives, and the test
stands still there (CPython's ``socket._fallback_socketpair()``). So tests that run hundreds of cases, each with a
client of its own, run them here, on one loop for each process.

A run is as separate from the one before as with ``asyncio.run()``: it has a copy of the caller's context, and the
tasks that it left are cancelled, and have ended, before the next one.
"""

from __future__ import annotations

import asyncio
import atexit
import contextvars
from collections.abc import Coroutine
from typing import Any

_runner: asyncio.Runner | None = None


def run[T](main: Coroutine[Any, Any, T], *, context: contextvars.Context | None = None) -> T:
    """Runs ``main`` on the loop of this process. Tasks it leaves stay until :func:`end_tasks`, for the next run."""
    global _runner
    if _runner is None:
        # The factory keeps the loop from being set as the thread's current one, which others would find.
        _runner = asyncio.Runner(loop_factory=asyncio.new_event_loop)
    try:
        return _runner.run(main, context=context if context is not None else contextvars.copy_context())
    except Exception:
        raise
    except BaseException:  # pytest's timeout, Ctrl-C: raised anywhere, so the loop may be amid a callback
        close()
        raise


def run_alone[T](main: Coroutine[Any, Any, T]) -> T:
    """:func:`run`, and ends what it left, as ``asyncio.run()`` does."""
    try:
        return run(main)
    finally:
        end_tasks()


def end_tasks() -> None:
    """Cancels the tasks that the runs so far left, and waits for them, so that the next one meets none."""
    if _runner is not None:
        run(_end_tasks())


async def _end_tasks() -> None:
    while tasks := asyncio.all_tasks() - {asyncio.current_task()}:  # again, as a task may start another as it ends
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@atexit.register
def close() -> None:
    """Closes the loop; the next run makes another."""
    global _runner
    runner, _runner = _runner, None
    if runner is not None:
        runner.close()
