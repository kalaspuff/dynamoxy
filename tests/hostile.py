"""A hostile network between dynamoxy and the emulator: an HTTP proxy that breaks on purpose.

:class:`HostileProxy` listens on a local port, forwards each DynamoDB request to the emulator and
does to it, or to its answer, what a :class:`Script` says: a :class:`Fault` such as a connection
reset in the middle of the answer's body, a truncated or corrupted body, a load balancer's HTML
page, or an answer long after the client gave up. The emulator really stores what it was sent, so a
test can compare what a caller was told with what is stored.

A script's faults do not depend on timing: the fault of a request is drawn from the script's seed,
the request's identity (its operation and the ``pk``/``sk`` values it names) and how many requests
of that identity came before. A workload whose tasks write keys of their own therefore meets the
same faults on every run of a seed. :attr:`HostileProxy.journal` lists what each request met, and
``Script(plan={(identity, nth): Fault.X})`` replays chosen entries of it alone.

Outages are the exception: :meth:`HostileProxy.outage` cuts every connection until
:meth:`HostileProxy.restore`, whenever the test calls them.

Standard library only: an asyncio server on a thread of its own.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import enum
import json
import random
import re
import socket
import struct
import threading
import zlib
from collections.abc import Mapping
from typing import Any, Self
from urllib.parse import urlsplit

#: Names of the key attributes that identify a request.
KEY_NAMES = ("pk", "sk")


class Fault(enum.StrEnum):
    """What happens to a request or its answer. ``FORWARDED`` lists those the emulator still runs."""

    NONE = "none"
    # The connection
    RESET_BEFORE = "reset_before"  # reset as the request starts to arrive (an idle connection just closed)
    CLOSE_BEFORE = "close_before"  # closed there, without a reset
    RESET_IN_REQUEST = "reset_in_request"  # reset after the headers, in the middle of the request
    RESET_AFTER_FORWARD = "reset_after_forward"  # the emulator ran it, and no byte of the answer comes
    RESET_IN_ANSWER = "reset_in_answer"  # reset in the middle of the answer's body
    CLOSE_IN_ANSWER = "close_in_answer"  # closed there, without a reset
    CLOSE_AFTER_ANSWER = "close_after_answer"  # a whole answer, then an unannounced close of the idle connection
    RESET_ON_REUSE = "reset_on_reuse"  # a whole answer, then a reset as the connection's next request arrives
    # Time
    DELAY = "delay"  # a short pause before the answer
    TRICKLE = "trickle"  # the answer in small pieces
    LATE_ANSWER = "late_answer"  # run at once, answered after the client gave up
    NO_ANSWER = "no_answer"  # not run, and never answered
    # Answers that are not the emulator's
    ERROR_500 = "error_500"
    ERROR_500_APPLIED = "error_500_applied"  # DynamoDB: "the operation may have succeeded or failed"
    ERROR_503 = "error_503"
    THROTTLED = "throttled"
    HTML_502 = "html_502"  # a load balancer's page: the request never got through
    HTML_504_APPLIED = "html_504_applied"  # a load balancer's page: the request got through, the answer did not
    # Damaged answers
    TRUNCATED = "truncated"  # half of the body, with a content-length that matches
    CORRUPTED = "corrupted"  # valid JSON with another value: only its CRC32 tells
    INVALID_JSON = "invalid_json"
    REPEATED = "repeated"  # the body twice
    ANSWERED_TWICE = "answered_twice"  # the whole answer twice: the second is not the next request's
    EMPTY_200 = "empty_200"  # no body, although the emulator ran the request
    EMPTY_200_DROPPED = "empty_200_dropped"  # no body, and the emulator never saw the request


#: Faults of requests that the emulator ran.
FORWARDED = frozenset(Fault) - {
    Fault.RESET_BEFORE,
    Fault.CLOSE_BEFORE,
    Fault.RESET_IN_REQUEST,
    Fault.NO_ANSWER,
    Fault.ERROR_500,
    Fault.ERROR_503,
    Fault.THROTTLED,
    Fault.HTML_502,
    Fault.EMPTY_200_DROPPED,
}

#: Faults that hold a request until the client's ``timeout`` ends it: rarer, since each costs that long.
SLOW = frozenset({Fault.LATE_ANSWER, Fault.NO_ANSWER})


class Outage(enum.StrEnum):
    """How a network that is down looks to the client."""

    REFUSED = "refused"  # nothing listens: connections are refused
    RESET = "reset"  # connections are accepted and reset
    SILENT = "silent"  # nothing comes back: open connections stay open, new ones are accepted


@dataclasses.dataclass(frozen=True)
class Script:
    """Which fault each request meets: ``plan`` when it names the request, else one drawn from ``seed``.

    ``rate`` is the share of requests that meet a fault of ``faults``.
    """

    seed: int = 0
    rate: float = 0.0
    faults: tuple[Fault, ...] = tuple(fault for fault in Fault if fault is not Fault.NONE)
    plan: Mapping[tuple[str, int], Fault] = dataclasses.field(default_factory=dict)

    def fault(self, identity: str, nth: int) -> Fault:
        planned = self.plan.get((identity, nth))
        if planned is not None:
            return planned
        chance = random.Random(f"{self.seed}/{identity}/{nth}")
        if chance.random() >= self.rate:
            return Fault.NONE
        weights = [1 if fault in SLOW else 4 for fault in self.faults]
        return chance.choices(self.faults, weights)[0]


@dataclasses.dataclass(frozen=True)
class Entry:
    """One request, as the proxy saw it."""

    identity: str
    nth: int
    fault: Fault
    status: int | None  # the emulator's answer (None: not forwarded)


def identity_of(operation: str, body: bytes) -> str:
    """``GetItem u1/3``: the operation and the key values a request names, without tables or random ids."""
    keys: list[str] = []

    def text(value: Any) -> str:
        return str(next(iter(value.values()))) if isinstance(value, dict) and value else str(value)

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            if KEY_NAMES[0] in value:
                keys.append("/".join(text(value[name]) for name in KEY_NAMES if name in value))
                return
            for name, inner in value.items():
                if name == "ExpressionAttributeValues" and operation in {"Query", "Scan"}:
                    keys.extend(text(item) for item in inner.values())
                else:
                    walk(inner)
        elif isinstance(value, list):
            for inner in value:
                walk(inner)

    try:
        request = json.loads(body or b"{}")
    except ValueError:
        return operation
    walk(request)
    if "Segment" in request:
        keys.append(f"segment {request['Segment']}")
    return " ".join([operation, *sorted(keys)])


@dataclasses.dataclass
class _Answer:
    status: int
    headers: list[tuple[str, str]]
    body: bytes

    def encode(self) -> bytes:
        lines = [f"HTTP/1.1 {self.status} {'OK' if self.status == 200 else 'Error'}"]
        lines += [f"{name}: {value}" for name, value in self.headers if name.lower() != "content-length"]
        lines += [f"content-length: {len(self.body)}", "", ""]
        return "\r\n".join(lines).encode("latin-1") + self.body


def _service_error(status: int, code: str, message: str) -> _Answer:
    namespace = "com.amazon.coral.availability" if code == "ThrottlingException" else "com.amazonaws.dynamodb.v20120810"
    body = json.dumps({"__type": f"{namespace}#{code}", "message": message}).encode()
    return _Answer(
        status,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-requestid", "HOSTILE"),
            ("x-amz-crc32", str(zlib.crc32(body))),
        ],
        body,
    )


def _html(status: int, title: str) -> _Answer:
    page = f"<html>\r\n<head><title>{status} {title}</title></head>\r\n<body><h1>{status} {title}</h1></body></html>"
    return _Answer(status, [("server", "awselb/2.0"), ("content-type", "text/html")], page.encode())


#: A string or number attribute value in an answer's JSON.
_VALUE = re.compile(rb'\{\s*"[SN]"\s*:\s*"[^"\\]*[A-Za-z0-9]"\s*\}')


def _corrupt(body: bytes) -> bytes:
    """Another last digit or letter in the last text or number of the items in ``body``, which stays valid JSON."""
    values = list(_VALUE.finditer(body))
    if not values:
        return body + b" "  # no items: other bytes all the same
    at = body.rindex(b'"', values[-1].start(), values[-1].end()) - 1
    return body[:at] + (b"7" if body[at : at + 1] != b"7" else b"3") + body[at + 1 :]


class _ResetError(Exception):
    """Ends a client's connection with a TCP reset."""


class _CloseError(Exception):
    """Ends a client's connection with an orderly close."""


async def _read_message(reader: asyncio.StreamReader, head: bytes = b"") -> tuple[bytes, bytes]:
    """The head and the body of an HTTP message (``IncompleteReadError`` at the end of the connection)."""
    if not head:
        head = await reader.readuntil(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            length = int(value)
    return head, await reader.readexactly(length)


def _header(head: bytes, name: bytes) -> str:
    for line in head.split(b"\r\n")[1:]:
        found, _, value = line.partition(b":")
        if found.strip().lower() == name:
            return value.strip().decode("latin-1")
    return ""


class HostileProxy:
    """A proxy in front of ``upstream`` (``http://127.0.0.1:4566``) that breaks as ``script`` says.

    ``late`` is how long :attr:`Fault.LATE_ANSWER` holds an answer: longer than the client's timeout.
    """

    def __init__(self, upstream: str, script: Script | None = None, *, late: float = 2.0, delay: float = 0.02) -> None:
        parts = urlsplit(upstream)
        self._upstream = (parts.hostname or "127.0.0.1", parts.port or 80)
        self.script = script or Script()
        self.late = late
        self.delay = delay
        self.journal: collections.deque[Entry] = collections.deque(maxlen=200_000)
        self.met: collections.Counter[Fault] = collections.Counter()
        self.accepted = 0
        self._seen: collections.Counter[str] = collections.Counter()
        self._outage: Outage | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._silent: set[asyncio.StreamWriter] = set()  # connections nothing comes back on any more
        self._handlers: set[asyncio.Task[None]] = set()
        self._forwarding: set[asyncio.Task[_Answer]] = set()
        self._server: asyncio.Server | None = None
        self.port = 0
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="hostile-proxy", daemon=True)

    # ---- the test's side ------------------------------------------------------------------

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def connections(self) -> int:
        """Connections clients hold open now."""
        return len(self._writers)

    def __enter__(self) -> Self:
        self._thread.start()
        self._call(self._listen())
        return self

    def __exit__(self, *_: object) -> None:
        self._call(self._shutdown())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(30)
        self._loop.close()

    def use(self, script: Script) -> None:
        """Follows ``script`` from the next request on, counting each identity's requests anew."""

        async def change() -> None:
            self.script = script
            self._seen.clear()

        self._call(change())

    def outage(self, kind: Outage) -> None:
        """Cuts every connection (or silences it), and serves no request until :meth:`restore`."""
        self._call(self._cut(kind))

    def restore(self, *, dead: bool = False) -> None:
        """Serves requests again. ``dead``: connections from a silent outage stay silent for good.

        That is what a NAT gateway or firewall that forgot them does: only new connections work.
        """
        self._call(self._restore(dead))

    def settle(self, timeout: float = 60.0) -> None:
        """Waits until the emulator answered every request forwarded to it, so that it can be read."""
        self._call(self._settled(timeout))

    def _call(self, coroutine: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result(90)

    # ---- the server's side ----------------------------------------------------------------

    async def _listen(self) -> None:
        # Not reuse_port: the port stays this proxy's while it listens; restore() takes the same one again.
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", self.port, limit=1 << 24, backlog=1024)
        self.port = self._server.sockets[0].getsockname()[1]

    async def _cut(self, kind: Outage) -> None:
        self._outage = kind
        if kind is Outage.REFUSED and self._server is not None:
            await self._close_server()
        if kind is Outage.SILENT:
            self._silent |= self._writers
            return
        for writer in list(self._writers):
            self._reset(writer)

    async def _close_server(self) -> None:
        """Stops listening, once the connections accepted already are among ``_writers``.

        asyncio builds a connection's transport a turn after it accepted it, and leaves the socket
        open, without an error, when the server was closed in between.
        """
        if self._server is None:
            return
        server, self._server = self._server, None
        for listening in server.sockets:
            with contextlib.suppress(NotImplementedError):  # Windows' loop builds them as it accepts
                self._loop.remove_reader(listening.fileno())
        for _ in range(4):  # the transport, _accept(), and the first step of _serve()
            await asyncio.sleep(0)
        server.close()

    async def _restore(self, dead: bool) -> None:
        if not dead:
            for writer in list(self._silent):
                self._reset(writer)
        self._outage = None
        if self._server is None:
            await self._listen()

    async def _settled(self, timeout: float) -> None:
        if self._forwarding:
            _, waiting = await asyncio.wait(self._forwarding, timeout=timeout)
            assert not waiting, f"the emulator did not answer {len(waiting)} requests within {timeout} seconds"

    async def _shutdown(self) -> None:
        await self._close_server()
        for writer in list(self._writers):
            self._reset(writer)
        for task in list(self._handlers):
            task.cancel()
        await asyncio.gather(*self._handlers, *self._forwarding, return_exceptions=True)

    @staticmethod
    def _reset(writer: asyncio.StreamWriter) -> None:
        sock = writer.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):  # a zero linger makes the close a reset
                pattern = "hh" if hasattr(socket, "SO_EXCLUSIVEADDRUSE") else "ii"  # Windows: two shorts
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack(pattern, 1, 0))
        writer.transport.abort()

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.accepted += 1
        task = self._loop.create_task(self._serve(reader, writer))
        self._handlers.add(task)
        task.add_done_callback(self._handlers.discard)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.add(writer)
        upstream = _Upstream(self._upstream)
        try:
            if self._outage is Outage.RESET:
                raise _ResetError
            if self._outage is Outage.SILENT:
                self._silent.add(writer)
            while True:
                await self._exchange(reader, writer, upstream)
        except _ResetError:
            self._reset(writer)
        except (_CloseError, OSError, asyncio.IncompleteReadError):
            pass
        finally:
            self._writers.discard(writer)
            self._silent.discard(writer)
            upstream.close()
            writer.close()

    async def _exchange(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, upstream: _Upstream) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        await self._hold(reader, writer)
        head, body = await _read_message(reader, head)
        operation = _header(head, b"x-amz-target").rpartition(".")[2]
        identity = identity_of(operation, body)
        nth = self._seen[identity]
        self._seen[identity] += 1
        fault = self.script.fault(identity, nth)
        self.met[fault] += 1
        answer: _Answer | None = None
        if fault in FORWARDED:
            # A task of its own: the emulator runs what it was sent, however the client's connection ends.
            sent = self._loop.create_task(upstream.send(head + body))
            self._forwarding.add(sent)
            sent.add_done_callback(self._forwarding.discard)
            answer = await asyncio.shield(sent)
        self.journal.append(Entry(identity, nth, fault, None if answer is None else answer.status))
        await self._answer(fault, answer, reader, writer)

    async def _hold(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Holds a request or an answer on a silent connection until the client gives up."""
        if writer in self._silent:
            await reader.read()
            raise _CloseError

    async def _answer(
        self, fault: Fault, answer: _Answer | None, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        match fault:
            case Fault.RESET_BEFORE | Fault.RESET_IN_REQUEST | Fault.RESET_AFTER_FORWARD:
                raise _ResetError
            case Fault.CLOSE_BEFORE:
                raise _CloseError
            case Fault.NO_ANSWER:
                await reader.read()
                raise _CloseError
            case Fault.ERROR_500:
                answer = _service_error(500, "InternalServerError", "Internal server error")
            case Fault.ERROR_500_APPLIED:
                answer = _service_error(500, "InternalServerError", "Internal server error")
            case Fault.ERROR_503:
                answer = _service_error(503, "ServiceUnavailable", "Service is not available, please retry")
            case Fault.THROTTLED:
                answer = _service_error(400, "ThrottlingException", "Rate exceeded")
            case Fault.HTML_502:
                answer = _html(502, "Bad Gateway")
            case Fault.HTML_504_APPLIED:
                answer = _html(504, "Gateway Time-out")
            case Fault.EMPTY_200 | Fault.EMPTY_200_DROPPED:
                answer = _Answer(200, [("content-type", "application/x-amz-json-1.0")], b"")
            case Fault.LATE_ANSWER:
                await asyncio.sleep(self.late)
            case Fault.DELAY:
                await asyncio.sleep(self.delay)
            case _:
                pass
        assert answer is not None
        await self._hold(reader, writer)
        if fault is Fault.TRUNCATED:
            answer.body = answer.body[: len(answer.body) // 2]
        elif fault is Fault.CORRUPTED:
            answer.body = _corrupt(answer.body)
        elif fault is Fault.INVALID_JSON:
            answer.body = answer.body[:-1] + b"]"
        elif fault is Fault.REPEATED:
            answer.body *= 2
        data = answer.encode()
        if fault is Fault.ANSWERED_TWICE:
            data *= 2
        if fault in {Fault.RESET_IN_ANSWER, Fault.CLOSE_IN_ANSWER}:
            writer.write(data[: len(data) - max(1, len(answer.body) // 2)])
            await writer.drain()
            await asyncio.sleep(0.005)  # a reset discards what the client has not read yet
            raise _ResetError if fault is Fault.RESET_IN_ANSWER else _CloseError
        if fault is Fault.TRICKLE:
            step = max(1, len(data) // 10)
            for at in range(0, len(data), step):
                writer.write(data[at : at + step])
                await writer.drain()
                await asyncio.sleep(0.001)
        else:
            writer.write(data)
            await writer.drain()
        if fault is Fault.CLOSE_AFTER_ANSWER:
            raise _CloseError
        if fault is Fault.RESET_ON_REUSE:
            await reader.read(1)
            raise _ResetError


class _Upstream:
    """One kept-alive connection to the emulator, opened again when it closed."""

    def __init__(self, address: tuple[str, int]) -> None:
        self._address = address
        self._streams: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None = None
        self._busy = False
        self._closing = False

    async def send(self, request: bytes) -> _Answer:
        self._busy = True
        try:
            if self._streams is None:
                self._streams = await asyncio.open_connection(*self._address, limit=1 << 24)
            reader, writer = self._streams
            writer.write(request)
            head, body = await _read_message(reader)
        except BaseException:
            self._drop()
            raise
        finally:
            self._busy = False
            if self._closing:
                self._drop()
        lines = head.decode("latin-1").split("\r\n")
        headers = [(name, value.strip()) for name, _, value in (line.partition(":") for line in lines[1:] if line)]
        return _Answer(int(lines[0].split()[1]), headers, body)

    def close(self) -> None:
        self._closing = True
        if not self._busy:
            self._drop()

    def _drop(self) -> None:
        if self._streams is not None:
            self._streams[1].close()
            self._streams = None
