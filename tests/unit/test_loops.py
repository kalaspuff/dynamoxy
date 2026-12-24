"""The loop that tests with hundreds of cases share (``tests/loops.py``): a case meets nothing of the one before."""

from __future__ import annotations

import asyncio
import contextvars

import pytest

from tests import loops

mark: contextvars.ContextVar[str] = contextvars.ContextVar("mark", default="none")


def test_a_run_meets_no_task_and_no_context_of_the_one_before() -> None:
    ended: list[str] = []

    async def left(again: bool = True) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            ended.append("task")
            if again:  # a task that starts another as it ends
                asyncio.get_running_loop().create_task(left(again=False))

    async def leaves() -> asyncio.AbstractEventLoop:
        mark.set("first")
        asyncio.get_running_loop().create_task(left())
        await asyncio.sleep(0)
        return asyncio.get_running_loop()

    async def looks() -> tuple[asyncio.AbstractEventLoop, int, str]:
        return asyncio.get_running_loop(), len(asyncio.all_tasks()), mark.get()

    first = loops.run_alone(leaves())
    assert ended[0] == "task"
    assert loops.run_alone(looks()) == (first, 1, "none")


def test_a_run_that_is_interrupted_leaves_its_loop_to_nobody() -> None:
    async def interrupted() -> None:
        raise KeyboardInterrupt

    async def current() -> asyncio.AbstractEventLoop:
        return asyncio.get_running_loop()

    before = loops.run_alone(current())
    with pytest.raises(KeyboardInterrupt):
        loops.run_alone(interrupted())
    assert before.is_closed()
    assert loops.run_alone(current()) is not before
