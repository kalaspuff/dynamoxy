"""One client used from several event loops: threads that each run one, and asyncio.run() per invocation."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
from collections.abc import Mapping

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


async def test_a_connection_made_while_the_client_closes_is_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    # A loop (here: this one) is still connecting when close() runs (from another thread, or
    # here): the core client it gets must not be installed on the closed client, unclosed.
    from dynamoxy import client as client_module

    entered, release = asyncio.Event(), asyncio.Event()
    made: list[dynamoxy._core.CoreClient] = []

    async def slow_connect(config: Mapping[str, object]) -> dynamoxy._core.CoreClient:
        entered.set()
        await release.wait()
        core = client_module.CoreClient.memory(config, testing.MemoryStore())
        made.append(core)
        return core

    monkeypatch.setattr(client_module.CoreClient, "connect", staticmethod(slow_connect))
    client = dynamoxy.Client(region="us-east-1")
    connected: list[dynamoxy.Event] = []
    client.on("client.connected", connected.append)
    connecting = asyncio.create_task(client.connect())
    waiting = asyncio.create_task(client.connect())  # waits for the loop's connect lock
    await entered.wait()
    await client.close()
    release.set()
    for task in (connecting, waiting):
        with pytest.raises(dynamoxy.ShutdownError):
            await task
    assert [core.closed for core in made] == [True], "the connection made meanwhile was closed"
    assert connected == []
    assert client.closed


async def test_a_close_from_a_connected_hook_in_another_thread_is_no_assertion_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # close() of another thread runs while the winning connect emits client.connected.
    from dynamoxy import client as client_module

    async def connect(config: Mapping[str, object]) -> dynamoxy._core.CoreClient:
        return client_module.CoreClient.memory(config, testing.MemoryStore())

    monkeypatch.setattr(client_module.CoreClient, "connect", staticmethod(connect))
    client = dynamoxy.Client(region="us-east-1")

    def close_elsewhere(event: dynamoxy.Event) -> None:
        thread = threading.Thread(target=asyncio.run, args=(client.close(),))
        thread.start()
        thread.join()

    client.on("client.connected", close_elsewhere)
    with contextlib.suppress(dynamoxy.ShutdownError):
        await client.connect()
    assert client.closed
    with pytest.raises(dynamoxy.ShutdownError):
        await client.model(Event).get(stream="s", seq=1)
