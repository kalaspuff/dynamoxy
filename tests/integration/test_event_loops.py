"""One client used from several event loops: threads that each run one, and asyncio.run() per invocation."""

from __future__ import annotations

import asyncio
import logging
import threading

import pytest

import dynamoxy
from dynamoxy import testing
from tests.conftest import ClientFactory
from tests.models import Event


async def test_loops_of_several_threads_that_connect_at_once_share_one_core_client(
    client_factory: ClientFactory,
) -> None:
    client = client_factory()
    # Another client creates the table: this one has not connected yet.
    await (client_factory(store=client.store) if client.store is not None else client_factory()).create_tables(Event)
    connected: list[dynamoxy.Event] = []
    client.on("client.connected", connected.append)
    threads, puts = 8, 3
    barrier = threading.Barrier(threads)

    def worker(index: int) -> None:
        async def run() -> None:
            barrier.wait()
            for seq in range(puts):
                await client.model(Event).put(Event(stream=f"t{index}", seq=seq, kind="k"))

        asyncio.run(run())

    def run_threads() -> None:
        started = [threading.Thread(target=worker, args=(index,)) for index in range(threads)]
        for thread in started:
            thread.start()
        for thread in started:
            thread.join(60)

    await asyncio.to_thread(run_threads)
    assert len(connected) == 1, "one core client: the loops' first calls connected it once"
    assert client.metrics().operations["PutItem"].calls == threads * puts, "every call is counted"


def test_hooks_of_an_invocation_finish_when_it_waits_for_them() -> None:
    client = testing.memory_client(tables=(Event,))  # module level in a Lambda function
    audited: list[str] = []

    @client.on("operation.failed")
    async def audit(event: dynamoxy.Event) -> None:
        await asyncio.sleep(0.01)
        audited.append(event.fields["operation"])

    async def invocation(wait: bool) -> None:
        events = client.model(Event)
        await events.put(Event(stream="s", seq=1, kind="k"))
        with pytest.raises(dynamoxy.ItemAlreadyExistsError):
            await events.create(Event(stream="s", seq=1, kind="k"))
        if wait:
            await client.wait_for_hooks()

    asyncio.run(invocation(wait=True))
    assert audited == ["PutItem"]


def test_a_hook_that_its_event_loop_cancels_is_reported(caplog: pytest.LogCaptureFixture) -> None:
    client = testing.memory_client(tables=(Event,))

    @client.on("operation.failed")
    async def audit(event: dynamoxy.Event) -> None:
        await asyncio.sleep(1)

    async def invocation() -> None:
        events = client.model(Event)
        await events.put(Event(stream="s", seq=1, kind="k"))
        with pytest.raises(dynamoxy.ItemAlreadyExistsError):
            await events.create(Event(stream="s", seq=1, kind="k"))

    with caplog.at_level(logging.WARNING, logger="dynamoxy"):
        asyncio.run(invocation())  # ends with the hook running: asyncio.run() cancels it
    assert any("was cancelled before it finished" in record.getMessage() for record in caplog.records)
