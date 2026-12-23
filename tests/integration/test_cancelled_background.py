"""Cancellation of what runs beside the caller: closing a client, parallel and prefetching reads, batch writers."""

from __future__ import annotations

import asyncio
import gc
import warnings
import weakref

import pytest

import dynamoxy
from dynamoxy import testing
from tests.conftest import ClientFactory
from tests.models import Event


@pytest.fixture
async def events(client: dynamoxy.Client) -> dynamoxy.Repository[Event]:
    await client.create_tables(Event)
    return client.model(Event)


async def test_a_cancelled_close_raises_the_cancellation_and_closes_the_client() -> None:
    client = testing.memory_client(tables=(Event,))
    await client.__aenter__()  # starts the event pump, which close() stops and waits for
    loop = asyncio.get_running_loop()
    with pytest.raises(TimeoutError):  # noqa: PT012 - the deadline passes inside close()
        async with asyncio.timeout(10) as deadline:
            loop.call_soon(deadline.reschedule, loop.time() - 1)
            await client.close()
            pytest.fail("close() swallowed the cancellation of asyncio.timeout()")
    assert client.closed


async def test_a_close_cancelled_while_it_waits_for_hooks_closes_the_client() -> None:
    client = testing.memory_client(tables=(Event,))
    release = asyncio.Event()

    async def slow_hook(event: dynamoxy.Event) -> None:
        await release.wait()

    client.on("client.connected", slow_hook)
    async with client:
        closing = asyncio.create_task(client.close())
        await asyncio.sleep(0.01)
        assert not closing.done(), "close() waits for the hook"
        await asyncio.create_task(client.close())  # a second close() returns at once
        assert not client.closed
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert client.closed, "a cancelled close() must not leave the client open (and its event pump running)"
        release.set()
    with pytest.raises(dynamoxy.ShutdownError):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))


@pytest.mark.parametrize(
    "read",
    [
        pytest.param(lambda events: events.scan().segments(4).page_size(2).all(), id="parallel-scan"),
        pytest.param(lambda events: events.scan().page_size(2).prefetch(2).all(), id="prefetch"),
        pytest.param(
            lambda events: events.query(Event.stream.eq("s")).page_size(2).prefetch(2).all(), id="prefetch-query"
        ),
    ],
)
async def test_a_request_that_raises_cancelled_error_ends_a_background_read(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], read: object
) -> None:
    for seq in range(12):
        await events.put(Event(stream="s", seq=seq, kind="k"))
    calls = 0

    async def cancelled_request(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        # A middleware whose shared call another task cancelled: not the reader's own cancellation.
        nonlocal calls
        if request.operation in {"Scan", "Query"}:
            calls += 1
            if calls == 3:
                raise asyncio.CancelledError
        return await call_next(request)

    remove = client.use(cancelled_request)
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(20):  # a worker that ends without telling the reader hangs it
            await read(events)  # type: ignore[operator]
    remove()
    current = asyncio.current_task()
    assert current is not None
    assert current.cancelling() == 0, "the caller itself was not cancelled"
    assert len(await events.scan().segments(4).all()) == 12


async def test_a_cancelled_flush_does_not_put_back_a_write_that_a_newer_one_replaced(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    sent = asyncio.Event()
    hold = asyncio.Event()
    calls = 0

    async def held_first_batch(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal calls
        if request.operation == "BatchWriteItem":
            calls += 1
            if calls == 1:
                sent.set()
                await hold.wait()  # cancelled here, before it is sent
        return await call_next(request)

    remove = client.use(held_first_batch)
    writer = client.batch_writer()
    await writer.put(Event(stream="s", seq=1, kind="old"))
    first = asyncio.create_task(writer.flush())
    await sent.wait()
    await writer.put(Event(stream="s", seq=1, kind="new"))
    # Another task's flush of the same key waits for the first one's request (which could still
    # be sent), and writes the newer value after it.
    second = asyncio.create_task(writer.flush())
    await asyncio.sleep(0.01)
    assert not second.done(), "the newer write waits for the request of the older one"
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    remove()
    assert len(writer) == 0, "the cancelled write was replaced by the one written since"
    await writer.flush()
    stored = await events.get(Event.stream.eq("s"), Event.seq.eq(1), consistent=True)
    assert stored is not None
    assert stored.kind == "new"


async def test_a_cancelled_flush_puts_back_the_writes_nothing_replaced(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    hold = asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchWriteItem" and not hold.is_set():
            await hold.wait()
        return await call_next(request)

    remove = client.use(held)
    writer = client.batch_writer()
    await writer.put(Event(stream="s", seq=1, kind="a"))
    await writer.put(Event(stream="s", seq=2, kind="b"))
    first = asyncio.create_task(writer.flush())
    await asyncio.sleep(0.01)
    await writer.put(Event(stream="s", seq=2, kind="c"))  # queued again: replaces the one in flight
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    hold.set()
    remove()
    assert len(writer) == 2
    await writer.flush()
    assert [(event.seq, event.kind) for event in await events.query(Event.stream.eq("s")).all()] == [(1, "a"), (2, "c")]


async def test_calls_made_before_close_finish(client_factory: ClientFactory) -> None:
    # The AWS backend starts each call's task on its runtime: a close() right after many calls
    # were made must not refuse those the runtime had not started yet (#336).
    client = client_factory()
    await client.create_tables(Event)
    events = client.model(Event)
    calls = [asyncio.ensure_future(events.put(Event(stream="s", seq=seq, kind="a"))) for seq in range(300)]
    await asyncio.sleep(0)
    await client.close()
    results = await asyncio.gather(*calls, return_exceptions=True)
    assert [result for result in results if isinstance(result, BaseException)] == []
    with pytest.raises(dynamoxy.ShutdownError):
        await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    reader = client_factory(store=client.store) if client.store is not None else client_factory()
    assert len(await reader.model(Event).query(Event.stream.eq("s")).all()) == 300


async def test_a_flush_leaves_out_writes_that_a_newer_one_replaced(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    hold = asyncio.Event()
    requests: list[list[int]] = []

    async def held_first_batch(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchWriteItem":
            requests.append(sorted(int(item["seq"]) for _, _, item in request.params["requests"]))
            if len(requests) == 1:
                await hold.wait()
        return await call_next(request)

    remove = client.use(held_first_batch)
    writer = client.batch_writer()
    await writer.put(Event(stream="s", seq=1, kind="a"))
    first = asyncio.create_task(writer.flush())  # sent, and held
    await asyncio.sleep(0.01)
    await writer.put(Event(stream="s", seq=1, kind="b"))
    await writer.put(Event(stream="s", seq=2, kind="b"))
    second = asyncio.create_task(writer.flush())  # waits for the first: it writes seq 1 too
    await asyncio.sleep(0.01)
    await writer.put(Event(stream="s", seq=1, kind="c"))
    third = asyncio.create_task(writer.flush())
    await asyncio.sleep(0.01)
    hold.set()
    await asyncio.gather(first, second, third)
    remove()
    assert requests[0] == [1]
    assert sorted(requests[1:]) == [[1], [2]], "the second flush left out seq 1, which the third replaced"
    assert [(event.seq, event.kind) for event in await events.query(Event.stream.eq("s")).all()] == [(1, "c"), (2, "b")]


async def test_a_block_that_raised_flushes_no_more_writes(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    writer = client.batch_writer(flush_size=2)

    async def raising_block() -> None:
        async with writer:
            await writer.put(Event(stream="s", seq=1, kind="a"))
            raise RuntimeError("stop")

    with pytest.raises(RuntimeError, match="stop"):
        await raising_block()
    # Another task goes on queueing past flush_size: nothing is written until flush().
    for seq in range(2, 6):
        await writer.put(Event(stream="s", seq=seq, kind="a"))
    assert len(writer) == 5
    assert await events.query(Event.stream.eq("s")).all() == []
    await writer.flush()
    assert len(await events.query(Event.stream.eq("s")).all()) == 5
    await writer.put(Event(stream="u", seq=1, kind="a"))  # flush() turned automatic flushing on again
    await writer.put(Event(stream="u", seq=2, kind="a"))
    assert len(writer) == 0
    async with writer:  # a new block flushes automatically again
        await writer.put(Event(stream="t", seq=1, kind="a"))
        await writer.put(Event(stream="t", seq=2, kind="a"))
        assert len(writer) == 0


def test_a_client_entered_in_an_earlier_event_loop_closes_in_another() -> None:
    client = testing.memory_client(tables=(Event,))
    asyncio.run(client.__aenter__())  # its event pump belongs to a loop that ends here
    asyncio.run(client.close())
    assert client.closed
    with pytest.raises(dynamoxy.ShutdownError):
        asyncio.run(client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1)))


async def test_an_entered_client_dropped_without_close_is_collected_with_a_warning() -> None:
    # #338: the event pump held the client (and itself) for as long as the event loop ran.
    client = testing.memory_client()
    await client.__aenter__()
    task = client._pump_task
    assert task is not None
    collected = weakref.ref(client)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        del client
        gc.collect()
    assert any("collected without close" in str(warning.message) for warning in caught)
    assert collected() is None
    await asyncio.wait([task], timeout=5)
    assert task.done(), "its pump ended"


def _enter_in_a_loop_closed_without_cancelling(client: dynamoxy.Client) -> None:
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(client.__aenter__())
    finally:
        loop.close()  # leaves its pump pending, not done


@pytest.mark.parametrize("ended", ["asyncio.run", "loop.close"])
def test_a_client_entered_again_in_a_new_event_loop_gets_a_pump_there(ended: str) -> None:
    client = testing.memory_client(tables=(Event,))
    if ended == "asyncio.run":
        asyncio.run(client.__aenter__())  # that loop ends, and its pump with it
    else:
        _enter_in_a_loop_closed_without_cancelling(client)

    async def again() -> None:
        await client.__aenter__()
        task = client._pump_task
        assert task is not None
        assert not task.done()
        assert task.get_loop() is asyncio.get_running_loop()
        await client.close()

    with warnings.catch_warnings():
        warnings.simplefilter("error", ResourceWarning)
        asyncio.run(again())


def test_a_client_left_entered_by_an_ended_event_loop_is_collected_with_a_warning() -> None:
    client = testing.memory_client(tables=(Event,))
    asyncio.run(client.__aenter__())  # cancels the pump: its frame must not keep the client
    ref = weakref.ref(client)
    del client
    with pytest.warns(ResourceWarning, match="collected without close"):
        gc.collect()
    assert ref() is None
