"""The asyncio bridge over real HTTP connections, on each kind of event loop the platform has.

The rest of the suite runs its emulator tests on the default loop: on Windows the proactor
loop, which has no ``add_reader`` and is woken from a blocking thread with
``call_soon_threadsafe`` (``crates/dynamoxy-py/src/runtime.rs``, ``Wake::Threadsafe``), and
elsewhere a selector loop, woken through a socket it watches. These tests run real calls on
every loop kind the platform has, with a selector loop that refuses ``add_reader`` standing in
for the proactor loop elsewhere: against the emulator (``e2e``), and against a server that
accepts connections and never answers, for cancelled calls and timeouts with a request on the
wire (no emulator needed).
"""

from __future__ import annotations

import asyncio
import socket
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Iterator
from typing import Any

import pytest

import dynamoxy
from dynamoxy.expressions import F
from tests.conftest import emulator_client, unique_name

type LoopFactory = Callable[[], asyncio.AbstractEventLoop]


class NoReaders(asyncio.SelectorEventLoop):
    """A selector loop without ``add_reader``: the bridge wakes it as it wakes the proactor loop."""

    def add_reader(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError


def _uvloop() -> LoopFactory:
    uvloop = pytest.importorskip("uvloop")
    return uvloop.new_event_loop


LOOP_KINDS: dict[str, Callable[[], LoopFactory]] = {
    "selector": lambda: asyncio.SelectorEventLoop,
    "threadsafe": lambda: NoReaders,
    "proactor": lambda: (
        asyncio.ProactorEventLoop
        if sys.platform == "win32"
        else pytest.skip("the proactor loop exists on Windows only")
    ),
    "uvloop": _uvloop,
}


@pytest.fixture(params=list(LOOP_KINDS))
def new_loop(request: pytest.FixtureRequest) -> LoopFactory:
    """Creates event loops of one kind."""
    return LOOP_KINDS[request.param]()


def run[T](new_loop: LoopFactory, main: Callable[[], Coroutine[Any, Any, T]]) -> T:
    return asyncio.run(main(), loop_factory=new_loop)


async def wait_until(condition: Callable[[], bool], timeout: float = 30.0) -> None:
    """Waits for a condition of a socket server or the client's metrics (there is no event)."""
    async with asyncio.timeout(timeout):
        while not condition():  # noqa: ASYNC110 - polls a counter of another thread
            await asyncio.sleep(0.01)


class SilentServer:
    """Accepts HTTP connections, reads what they send and never answers."""

    def __init__(self) -> None:
        self._socket = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self._socket.getsockname()[1]}"
        self._lock = threading.Lock()
        self.accepted = 0
        self.closed = 0
        self._open: list[socket.socket] = []
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self._socket.accept()
            except OSError:  # closed
                return
            with self._lock:
                self.accepted += 1
                self._open.append(connection)
            threading.Thread(target=self._hold, args=(connection,), daemon=True).start()

    def _hold(self, connection: socket.socket) -> None:
        try:
            while connection.recv(65536):
                pass
        except OSError:  # reset by the client, or closed by close()
            pass
        with self._lock:
            self.closed += 1

    def close(self) -> None:
        self._socket.close()
        with self._lock:
            for connection in self._open:
                connection.close()


@pytest.fixture
def silent() -> Iterator[SilentServer]:
    server = SilentServer()
    yield server
    server.close()


def silent_client(server: SilentServer, **options: Any) -> dynamoxy.Client:
    """A client of the silent server: one attempt per call, so that nothing is retried."""
    return dynamoxy.Client(
        endpoint_url=server.url,
        region="us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        retry=dynamoxy.RetryPolicy(max_attempts=1),
        **options,
    )


def test_cancelled_calls_close_their_connections(new_loop: LoopFactory, silent: SilentServer) -> None:
    calls = 8

    async def main() -> None:
        async with silent_client(silent, timeout=120) as client:
            table = client.table("items")
            tasks = [asyncio.create_task(table.get({"pk": str(number)})) for number in range(calls)]
            await wait_until(lambda: silent.accepted == calls)
            assert client.metrics().in_flight == calls
            for task in tasks:
                task.cancel()
            for task in tasks:
                with pytest.raises(asyncio.CancelledError):
                    await task
            await wait_until(lambda: client.metrics().in_flight == 0)
            await wait_until(lambda: silent.closed == calls)  # the requests were dropped, not left waiting

    run(new_loop, main)


def test_calls_without_an_answer_end_by_their_timeout_or_deadline(new_loop: LoopFactory, silent: SilentServer) -> None:
    async def main() -> None:
        async with silent_client(silent, timeout=0.3) as client:
            started = time.monotonic()
            with pytest.raises(dynamoxy.TransportError, match=r"no response within 0\.3 seconds") as caught:
                await client.table("items").get({"pk": "a"})
            assert caught.value.retryable
            # Wall-clock bounds leave room for slow runners: the point is that the call ends.
            assert time.monotonic() - started < 30
        async with silent_client(silent, timeout=120) as client:
            started = time.monotonic()
            with dynamoxy.deadline(0.3), pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="deadline"):
                await client.table("items").put({"pk": "a"})
            assert time.monotonic() - started < 30
            assert client.metrics().in_flight == 0

    run(new_loop, main)


@pytest.mark.e2e
def test_calls_over_http_resolve_on_the_loop_that_made_them(new_loop: LoopFactory, emulator_endpoint: str) -> None:
    items = 25

    async def main() -> None:
        async with emulator_client(emulator_endpoint, table_prefix=f"{unique_name('dx')}-") as client:
            table = client.table("items")
            await table.create(partition_key=("pk", "S"), sort_key=("n", "N"))
            try:
                await asyncio.gather(*(table.put({"pk": "p", "n": n, "text": f"item {n}"}) for n in range(items)))
                got = await asyncio.gather(*(table.get({"pk": "p", "n": n}, consistent=True) for n in range(items)))
                assert [item["text"] if item else None for item in got] == [f"item {n}" for n in range(items)]
                assert [item["n"] async for item in table.query(F("pk") == "p").page_size(7)] == list(range(items))
                with pytest.raises(dynamoxy.ResourceNotFoundError):
                    await client.table("missing").get({"pk": "p", "n": 0})
                # A call cancelled at any point of its request leaves the client working.
                for delay in (0, 0.001, 0.005, 0.02):
                    task = asyncio.create_task(table.put({"pk": "p", "n": items, "text": "late"}))
                    await asyncio.sleep(delay)
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                await wait_until(lambda: client.metrics().in_flight == 0)
                assert (await table.get({"pk": "p", "n": 0}, consistent=True) or {}).get("text") == "item 0"
            finally:
                await table.delete_table(wait=False, missing_ok=True)

    run(new_loop, main)


@pytest.mark.e2e
def test_loops_of_several_threads_call_over_http_at_once(new_loop: LoopFactory, emulator_endpoint: str) -> None:
    threads, puts = 4, 10
    client = emulator_client(emulator_endpoint, table_prefix=f"{unique_name('dx')}-")
    table = client.table("items")
    run(new_loop, lambda: table.create(partition_key=("pk", "S"), sort_key=("n", "N")))
    results: dict[int, list[Any]] = {}
    errors: list[BaseException] = []

    def worker(index: int) -> None:
        async def main() -> list[Any]:
            await asyncio.gather(*(table.put({"pk": f"t{index}", "n": n}) for n in range(puts)))
            return [item["n"] async for item in table.query(F("pk") == f"t{index}").consistent()]

        try:
            results[index] = run(new_loop, main)
        except BaseException as error:  # reported below, with the thread's traceback
            errors.append(error)

    started = [threading.Thread(target=worker, args=(index,)) for index in range(threads)]
    for thread in started:
        thread.start()
    for thread in started:
        thread.join(120)

    async def cleanup() -> None:
        await table.delete_table(wait=False, missing_ok=True)
        await client.close()

    run(new_loop, cleanup)
    if errors:
        raise errors[0]
    assert results == {index: list(range(puts)) for index in range(threads)}
