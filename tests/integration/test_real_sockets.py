"""The asyncio bridge over real HTTP connections, on each kind of event loop the platform has.

The rest of the suite runs its emulator tests on the default loop: on Windows the proactor
loop, which has no ``add_reader`` and is woken from a blocking thread with
``call_soon_threadsafe`` (``crates/dynamoxy-py/src/runtime.rs``, ``Wake::Threadsafe``), and
elsewhere a selector loop, woken through a socket it watches. These tests run real calls on
every loop kind the platform has, with a selector loop that refuses ``add_reader`` standing in
for the proactor loop elsewhere: against the emulator (``e2e``), and against a server that
accepts connections and never answers, or stops in the middle of an answer, for cancelled calls
and timeouts with a request on the wire (no emulator needed).
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Iterator
from pathlib import Path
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
        self._closing = False
        self._open: list[tuple[socket.socket, threading.Thread]] = []
        self._server = threading.Thread(target=self._serve, daemon=True)
        self._server.start()

    def _serve(self) -> None:
        while True:
            connection, _ = self._socket.accept()
            if self._closing:  # the connection of close()
                connection.close()
                return
            holder = threading.Thread(target=self._hold, args=(connection,), daemon=True)
            with self._lock:
                self.accepted += 1
                self._open.append((connection, holder))
            holder.start()

    def _hold(self, connection: socket.socket) -> None:
        try:
            while connection.recv(65536):
                pass
        except OSError:  # reset by the client, or shut down by close()
            pass
        with self._lock:
            self.closed += 1

    def close(self) -> None:
        """Ends the threads, and only then closes their sockets.

        A thread left in accept() or recv() on a closed socket goes on with its file descriptor's
        number when a signal restarts the call: it took the connections of the next test's server,
        which had got the number.
        """
        if self._closing:
            return
        self._closing = True
        with socket.create_connection(self._socket.getsockname(), timeout=30):  # wakes accept() on every system
            self._server.join(30)
        assert not self._server.is_alive()
        self._socket.close()
        for connection, holder in self._open:
            with contextlib.suppress(OSError):  # the client closed it already
                connection.shutdown(socket.SHUT_RDWR)
            holder.join(30)
            assert not holder.is_alive()
            connection.close()


@pytest.fixture
def silent() -> Iterator[SilentServer]:
    server = SilentServer()
    yield server
    server.close()


class AnsweringServer(SilentServer):
    """Answers each request with a ``GetItem`` response whose second half comes ``pause`` seconds later.

    With ``pause=None`` the second half never comes. ``requests`` has the headers of each request.
    """

    def __init__(self, pause: float | None = 0.0) -> None:
        self.pause = pause
        self.requests: list[dict[str, str]] = []
        super().__init__()

    def _hold(self, connection: socket.socket) -> None:
        body = b'{"Item":{"pk":{"S":"a"},"text":{"S":"hello"}}}'
        head = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: %d\r\n\r\n" % len(body)
        with contextlib.suppress(OSError), connection.makefile("rb") as reader:
            while reader.readline():
                lines = iter(reader.readline, b"\r\n")
                headers = {name.lower(): value.strip() for name, _, value in (x.decode().partition(":") for x in lines)}
                reader.read(int(headers["content-length"]))
                self.requests.append(headers)
                connection.sendall(head + body[:20])
                if self.pause is None:
                    break  # and wait for the client to give up, below
                time.sleep(self.pause)
                connection.sendall(body[20:])
        super()._hold(connection)


def use_role_credentials(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Leaves a role as the only source of credentials: they come from STS."""
    (tmp_path / "token").write_text("token")
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "AWS_CONFIG_FILE": str(tmp_path / "none"),
        "AWS_SHARED_CREDENTIALS_FILE": str(tmp_path / "none"),
        "AWS_WEB_IDENTITY_TOKEN_FILE": str(tmp_path / "token"),
        "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/app",
        "AWS_ROLE_SESSION_NAME": "test",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_MAX_ATTEMPTS": "1",
    }.items():
        monkeypatch.setenv(name, value)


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


@pytest.fixture
def never_accepting() -> Iterator[str]:
    """The URL of an address where a connection is never made: its queue of connections is full."""
    if sys.platform != "linux":
        pytest.skip("only Linux leaves a connection waiting when the queue is full")
    with contextlib.ExitStack() as held:
        listener = held.enter_context(socket.create_server(("127.0.0.1", 0), backlog=0))
        address = listener.getsockname()
        for _ in range(4):
            waiting = held.enter_context(socket.socket())
            waiting.setblocking(False)
            waiting.connect_ex(address)
        yield f"http://127.0.0.1:{address[1]}"


def test_a_write_that_never_connected_is_retried_and_leaves_no_unknown_outcome(
    new_loop: LoopFactory, never_accepting: str, silent: SilentServer
) -> None:
    # Connecting counts within an attempt's timeout, which is shorter than connect_timeout here.
    def client(url: str) -> dynamoxy.Client:
        return dynamoxy.Client(
            endpoint_url=url,
            region="us-east-1",
            credentials=dynamoxy.Credentials("test", "test"),
            timeout=0.3,
            retry=dynamoxy.RetryPolicy(max_attempts=2, base_delay=0, max_delay=0),
        )

    async def main() -> None:
        async with client(never_accepting) as unreachable:
            table = unreachable.table("items")
            for write in (table.put({"pk": "a"}), table.update({"pk": "a"}, F("n").add(1)), table.delete({"pk": "a"})):
                with pytest.raises(dynamoxy.TransportError, match="not sent: no connection within") as caught:
                    await write
                assert caught.value.retryable
                assert caught.value.attempts == 2, "nothing was sent, so nothing can be applied twice"
        async with client(silent.url) as unanswered:
            table = unanswered.table("items")
            with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as unknown:
                await table.put({"pk": "a"})
            assert unknown.value.attempts == 2
            with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as unknown:
                await table.update({"pk": "a"}, F("n").add(1))
            assert unknown.value.attempts == 1, "an ADD is not sent twice"

    run(new_loop, main)


def test_a_write_still_waiting_for_credentials_was_not_sent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, silent: SilentServer
) -> None:
    # The credentials' service never answers: resolving them counts within the attempt's timeout.
    use_role_credentials(monkeypatch, tmp_path)
    monkeypatch.setenv("AWS_ENDPOINT_URL_STS", silent.url)
    dynamodb = SilentServer()

    async def main() -> None:
        retry = dynamoxy.RetryPolicy(max_attempts=2, base_delay=0, max_delay=0)
        async with dynamoxy.Client(endpoint_url=dynamodb.url, region="us-east-1", timeout=0.3, retry=retry) as client:
            with pytest.raises(dynamoxy.CredentialsError, match="nothing was sent") as caught:
                await client.table("items").update({"pk": "a"}, F("n").add(1))
            assert caught.value.retryable
            assert caught.value.attempts == 2, "nothing was sent, so nothing can be applied twice"

    try:
        asyncio.run(main())
        assert silent.accepted
        assert not dynamodb.accepted
    finally:
        dynamodb.close()


def test_a_response_that_stalls_in_its_body_ends_by_the_timeout_or_deadline(new_loop: LoopFactory) -> None:
    server = AnsweringServer(pause=None)

    async def main() -> None:
        async with silent_client(server, timeout=0.3) as client:
            started = time.monotonic()
            with pytest.raises(dynamoxy.TransportError, match=r"no response within 0\.3 seconds") as caught:
                await client.table("items").get({"pk": "a"})
            assert caught.value.retryable
            assert time.monotonic() - started < 30
            with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match=r"no response within 0\.3 seconds"):
                await client.table("items").put({"pk": "a"})
            assert len(server.requests) == 2
            await wait_until(lambda: server.closed == 2)  # neither connection is used again
        async with silent_client(server, timeout=120) as client:
            started = time.monotonic()
            with dynamoxy.deadline(0.3), pytest.raises(dynamoxy.TransportError, match="deadline"):
                await client.table("items").get({"pk": "a"})
            assert time.monotonic() - started < 30
            assert client.metrics().in_flight == 0
            task = asyncio.create_task(client.table("items").get({"pk": "a"}))
            await wait_until(lambda: len(server.requests) == 4)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await wait_until(lambda: server.closed == 4)

    try:
        run(new_loop, main)
    finally:
        server.close()


def test_a_stalled_response_has_the_whole_timeout_to_go_on() -> None:
    # The SDK's stalled-stream protection would end it after 5 to 6 seconds without a byte.
    server = AnsweringServer(pause=6.5)

    async def main() -> None:
        async with silent_client(server, timeout=60) as client:
            assert await client.table("items").get({"pk": "a"}) == {"pk": "a", "text": "hello"}

    try:
        asyncio.run(main())
    finally:
        server.close()


def test_the_user_agent_names_dynamoxy_and_keeps_the_applications_name(monkeypatch: pytest.MonkeyPatch) -> None:
    server = AnsweringServer()
    monkeypatch.setenv("AWS_SDK_UA_APP_ID", "billing-api")

    async def main() -> None:
        async with silent_client(server) as client:
            await client.table("items").get({"pk": "a"})

    try:
        asyncio.run(main())
    finally:
        server.close()
    user_agent = server.requests[0]["x-amz-user-agent"].split()
    assert f"lib/dynamoxy/{dynamoxy.__version__}" in user_agent
    assert "app/billing-api" in user_agent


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


@pytest.mark.parametrize(
    ("variable", "value"),
    [("AWS_RETRY_MODE", "legacy"), ("AWS_MAX_ATTEMPTS", "0"), ("AWS_MAX_ATTEMPTS", "many"), ("AWS_CONFIG_FILE", "")],
)
def test_the_sdks_retry_settings_are_ignored(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, variable: str, value: str
) -> None:
    # The SDK panics on values it does not know, also ones that boto3 takes.
    if variable == "AWS_CONFIG_FILE":
        (tmp_path / "config").write_text("[default]\nretry_mode = legacy\nmax_attempts = 0\n")
        value = str(tmp_path / "config")
    monkeypatch.setenv(variable, value)
    server = AnsweringServer()

    async def main() -> None:
        async with silent_client(server) as client:
            assert await client.table("items").get({"pk": "a"}) == {"pk": "a", "text": "hello"}

    try:
        asyncio.run(main())
    finally:
        server.close()


def test_calls_for_credentials_are_retried_by_the_sdk(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # A role's credentials come from STS: one throttled or failed answer of it is no reason to give up.
    requests = 0

    async def unavailable(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal requests
        await reader.readuntil(b"\r\n\r\n")
        requests += 1
        writer.write(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        await writer.drain()
        writer.close()

    use_role_credentials(monkeypatch, tmp_path)

    async def main() -> None:
        server = await asyncio.start_server(unavailable, "127.0.0.1", 0)
        monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        retry = dynamoxy.RetryPolicy(max_attempts=1)
        async with server, dynamoxy.Client(region="us-east-1", timeout=60, retry=retry) as client:
            with pytest.raises(dynamoxy.CredentialsError, match=r"AWS STS at .* answered 503") as caught:
                await client.table("items").get({"pk": "a"})
            assert caught.value.retryable

    asyncio.run(main())
    assert requests == 3
