"""Background tasks of reads (``prefetch()``, ``segments(n)``) that something other than the reader cancels or breaks.

Middleware runs in the task that makes a request: for a prefetching or parallel read, that is a
task beside the reader. Whatever ends that task (middleware that cancels it, an unexpected
exception) must reach the reader as the same middleware's would on a read without a background
task, and must leave nothing running behind.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
from collections.abc import Awaitable, Callable, Generator
from typing import Any, cast

import pytest

import dynamoxy
from dynamoxy import testing
from tests.models import Event

type Read = Callable[[dynamoxy.Repository[Event]], Awaitable[object]]

ITEMS = 12
LIMIT = 7

READS: list[Any] = [
    pytest.param(lambda events: events.query(Event.stream.eq("s")).page_size(2).all(), id="query"),
    pytest.param(lambda events: events.query(Event.stream.eq("s")).page_size(2).prefetch().all(), id="query-prefetch"),
    pytest.param(
        lambda events: events.query(Event.stream.eq("s")).page_size(2).prefetch(3).all(), id="query-prefetch-3"
    ),
    pytest.param(lambda events: events.scan().page_size(2).prefetch(2).all(), id="scan-prefetch"),
    pytest.param(lambda events: events.scan().page_size(2).segments(2).all(), id="parallel-scan"),
    pytest.param(lambda events: events.scan().page_size(2).segments(4).limit(LIMIT).all(), id="parallel-scan-limit"),
    pytest.param(lambda events: events.scan().page_size(2).segments(3).count(), id="parallel-count"),
]


class MiddlewareBug(BaseException):
    """An exception that is no ``Exception``, as a broken middleware may raise."""


def cancel_at(nth: int, *, after: bool, fired: list[bool] | None = None) -> dynamoxy.Middleware:
    """Middleware that cancels the task making the ``nth`` read request (before it, or after it answered).

    It appends to ``fired`` when it cancels: a read whose other segments fill its limit first
    stops the ``nth`` request before it answers, and then nothing was cancelled.
    """
    seen = 0

    async def cancel() -> None:
        if fired is not None:
            fired.append(True)
        asyncio.current_task().cancel()  # type: ignore[union-attr]
        await asyncio.sleep(0)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal seen
        hit = False
        if request.operation in {"Query", "Scan"}:
            seen += 1
            hit = seen == nth
        if hit and not after:
            await cancel()
        response = await call_next(request)
        if hit and after:
            await cancel()
        return response

    return middleware


def raise_at(nth: int, error: BaseException) -> dynamoxy.Middleware:
    """Middleware that raises ``error`` in the ``nth`` read request."""
    seen = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal seen
        if request.operation in {"Query", "Scan"}:
            seen += 1
            if seen == nth:
                raise error
        return await call_next(request)

    return middleware


@pytest.fixture
async def events(client: dynamoxy.Client) -> dynamoxy.Repository[Event]:
    await client.create_tables(Event)
    repository = client.model(Event)
    await repository.batch_put([Event(stream="s", seq=seq, kind="k") for seq in range(ITEMS)])
    return repository


@contextlib.contextmanager
def nothing_left_behind() -> Generator[list[dict[str, Any]]]:
    """Collects what the event loop reports (unretrieved task exceptions); the caller checks the tasks."""
    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, context: reported.append(context))
    try:
        yield reported
    finally:
        loop.set_exception_handler(previous)


async def settled(before: set[asyncio.Task[Any]]) -> set[asyncio.Task[Any]]:
    """The tasks started since ``before`` that are still running, after the loop had a few turns to end them."""
    current = asyncio.current_task()
    for _ in range(20):
        left = {task for task in asyncio.all_tasks() - before if task is not current and not task.done()}
        if not left:
            return left
        await asyncio.sleep(0)
    return left


async def outcome_of(read: Awaitable[object]) -> asyncio.Task[object]:
    """Runs ``read`` in a task of its own (the reader) and returns it once it ended; fails the test if it hangs."""
    task: asyncio.Task[object] = asyncio.ensure_future(read)
    done, _ = await asyncio.wait([task], timeout=10)
    if not done:
        task.cancel()
        await asyncio.wait([task], timeout=5)
        pytest.fail("the reader waits for good: its background task ended without telling it")
    return task


@pytest.mark.parametrize("after", [False, True], ids=["before-request", "after-answer"])
@pytest.mark.parametrize("nth", [1, 2, 3])
@pytest.mark.parametrize("read", READS)
async def test_a_background_task_cancelled_by_middleware_cancels_the_reader(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], read: Read, nth: int, after: bool
) -> None:
    before = asyncio.all_tasks()
    fired: list[bool] = []
    remove = client.use(cancel_at(nth, after=after, fired=fired))
    with nothing_left_behind() as reported:
        reader = await outcome_of(read(events))
        if fired:
            assert reader.cancelled(), "the reader raises the cancellation, as on a read without a background task"
        else:
            # Only a limited parallel scan can end first: its other segments filled the limit
            # before the nth request answered, and it stopped that request (seen on Windows).
            assert not reader.cancelled()
            assert len(cast("list[Event]", reader.result())) == LIMIT
        assert await settled(before) == set(), "the other segments' tasks, and those reading ahead, are stopped"
    remove()
    assert reported == []
    assert len(await events.scan().all()) == ITEMS, "the client goes on reading"


@pytest.mark.parametrize(
    "error", [RuntimeError("middleware bug"), MiddlewareBug()], ids=["exception", "base-exception"]
)
@pytest.mark.parametrize("read", READS)
async def test_a_background_task_that_raises_hands_the_error_to_the_reader(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], read: Read, error: BaseException
) -> None:
    before = asyncio.all_tasks()
    remove = client.use(raise_at(2, error))
    with nothing_left_behind() as reported:
        reader = await outcome_of(read(events))
        assert not reader.cancelled()
        assert reader.exception() is error
        assert await settled(before) == set()
    remove()
    assert reported == []


# How segment 0's middleware ends its request once the reader has its first item, the limit of the
# scan, and whether the reader then raises (the error, a cancellation) or returns its items.
SEGMENT_ENDINGS: list[Any] = [
    pytest.param("cancel-before-request", LIMIT, asyncio.CancelledError, id="cancel-before-request"),
    pytest.param("cancel-after-answer", LIMIT, asyncio.CancelledError, id="cancel-after-answer"),
    # The queue holds 16 items: the worker waits to queue its error when the others filled it.
    pytest.param("raise", 17, MiddlewareBug, id="raise-with-a-full-queue"),
    # Middleware that cancels its own task and withdraws the cancellation (as an expired
    # asyncio.timeout() it handles does) just as the reader stops: nothing to raise.
    pytest.param("cancel-and-withdraw", LIMIT, None, id="cancel-and-withdraw"),
]


@pytest.mark.parametrize(("ending", "limit", "raised"), SEGMENT_ENDINGS)
async def test_what_ends_a_segment_before_a_limited_parallel_scan_fills_its_limit_is_not_dropped(
    ending: str, limit: int, raised: type[BaseException] | None
) -> None:
    """The other segments fill the limit while what ended segment 0 is still on its way to the reader:
    queued behind the last item, waiting to be queued, or pending in its task. The reader raises it."""
    async with testing.memory_client(tables=(Event,)) as client:
        events = client.model(Event)
        # One partition per item: the memory backend splits a scan's segments by partition.
        await events.batch_put([Event(stream=f"s{seq}", seq=seq, kind="k") for seq in range(60)])
        release, fired, filled = asyncio.Event(), asyncio.Event(), asyncio.Event()
        error = MiddlewareBug()
        answered = 0  # the items the other segments' requests returned

        async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal answered
            if request.operation != "Scan":
                return await call_next(request)
            if request.params.get("segment") != 0:
                response = await call_next(request)
                answered += len(response.output["items"])
                if answered >= limit:
                    filled.set()
                return response
            await release.wait()  # until the reader has its first item
            await filled.wait()  # and the other segments' answers hold the rest
            for _ in range(10):  # in which time their workers queue them (or wait to)
                await asyncio.sleep(0)
            task = asyncio.current_task()
            assert task is not None
            if ending == "raise":
                fired.set()
                raise error
            if ending == "cancel-and-withdraw":
                task.cancel()
                fired.set()  # the reader takes the rest of its items and stops, then:
                try:
                    await asyncio.sleep(0)
                except asyncio.CancelledError:
                    task.uncancel()
                return await call_next(request)
            if ending == "cancel-before-request":
                fired.set()
                task.cancel()
            response = await call_next(request)
            if ending == "cancel-after-answer":
                fired.set()
                task.cancel()
            await asyncio.sleep(0)
            return response

        client.use(middleware)
        before = asyncio.all_tasks()
        received: list[Event] = []

        async def read() -> None:
            async for event in events.scan().page_size(2).segments(4).limit(limit):
                received.append(event)
                if len(received) == 1:
                    release.set()
                    await fired.wait()  # meanwhile the other segments queue the rest of the limit

        with nothing_left_behind() as reported:
            reader = await outcome_of(read())
            assert len(received) == limit, "the other segments had filled the limit"
            if raised is asyncio.CancelledError:
                assert reader.cancelled(), "the segment's cancellation reaches the reader"
            elif raised is not None:
                assert reader.exception() is error, "the segment's error reaches the reader"
            else:
                assert not reader.cancelled()
                assert reader.exception() is None
            assert await settled(before) == set()
        assert reported == []


async def test_the_first_item_of_a_parallel_scan_comes_with_what_ended_another_segment_meanwhile() -> None:
    """first() reads to its limit of one item as all() does: a segment cancelled before the first
    item came is raised, however the reader's and that segment's next steps fall."""
    async with testing.memory_client(tables=(Event,)) as client:
        events = client.model(Event)
        await events.batch_put([Event(stream=f"s{seq}", seq=seq, kind="k") for seq in range(60)])
        held = asyncio.Event()
        first: list[asyncio.Task[Any]] = []

        async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            segment = request.params.get("segment")
            if request.operation != "Scan" or segment is None:
                return await call_next(request)
            if segment == 0:
                first.append(asyncio.current_task())  # type: ignore[arg-type]
                await held.wait()
                return await call_next(request)
            response = await call_next(request)
            if response.output["items"]:
                if first[0].cancelling():  # another segment's item came first: it is the reader's
                    await held.wait()
                first[0].cancel()  # before this segment queues its item
            return response

        remove = client.use(middleware)
        reader = await outcome_of(events.scan().page_size(2).segments(4).first())
        assert reader.cancelled(), "the cancellation of segment 0 reaches the reader"
        remove()
        assert await events.scan().page_size(2).segments(4).first() is not None, "the client goes on reading"


def held_requests(release: asyncio.Event, started: asyncio.Event) -> dynamoxy.Middleware:
    """Middleware that holds every read request after the first until ``release`` is set."""
    seen = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal seen
        if request.operation in {"Query", "Scan"}:
            seen += 1
            if seen > 1:
                started.set()
                await release.wait()
        return await call_next(request)

    return middleware


@pytest.mark.parametrize("read", READS)
async def test_a_reader_cancelled_from_outside_stops_its_background_tasks_quietly(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], read: Read
) -> None:
    release, started = asyncio.Event(), asyncio.Event()
    before = asyncio.all_tasks()
    remove = client.use(held_requests(release, started))
    with nothing_left_behind() as reported:
        reader: asyncio.Task[object] = asyncio.ensure_future(read(events))
        await asyncio.wait_for(started.wait(), 10)
        reader.cancel()
        await asyncio.wait([reader], timeout=10)
        assert reader.cancelled()
        assert await settled(before) == set()
    release.set()
    remove()
    assert reported == []


@pytest.mark.parametrize(
    "items",
    [
        pytest.param(lambda events: events.query(Event.stream.eq("s")).page_size(2).prefetch(2), id="query-prefetch"),
        pytest.param(lambda events: events.scan().page_size(2).segments(3), id="parallel-scan"),
    ],
)
async def test_a_reader_that_stops_early_stops_its_background_tasks_quietly(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], items: Callable[[dynamoxy.Repository[Event]], Any]
) -> None:
    before = asyncio.all_tasks()
    with nothing_left_behind() as reported:
        async with contextlib.aclosing(aiter(items(events))) as iterator:
            async for _ in iterator:
                break
        assert await settled(before) == set()
    assert reported == []


async def test_an_async_hook_that_raises_a_base_exception_is_reported_as_a_failed_hook() -> None:
    # Hooks run in tasks of their own: an error that is no Exception must not stay in the task
    # for asyncio to report (or not) when the task is collected.
    error = MiddlewareBug()
    with nothing_left_behind() as reported:
        client = testing.memory_client(tables=(Event,))
        failures: list[dynamoxy.Event] = []
        client.on(dynamoxy.EventKind.HOOK_FAILED, failures.append)

        async def broken(event: dynamoxy.Event) -> None:
            await asyncio.sleep(0)
            raise error

        client.on(dynamoxy.EventKind.OPERATION_SUCCEEDED, broken)
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        await client.wait_for_hooks()
        await client.close()
        gc.collect()
        await asyncio.sleep(0)
    assert [failure.fields["error"] for failure in failures] == ["MiddlewareBug"]
    assert reported == []
