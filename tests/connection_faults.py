"""Breaks a client's connection in each way there is, and prints what the client says of it (JSON).

Run by ``tests/integration/test_connection_errors.py`` in a process of its own, since the TLS library reads
``SSL_CERT_FILE`` once: ``python -m tests.connection_faults [directory of server.pem, server.key and ca.pem]``.
Without the directory, the cases that need a certificate are left out.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import ssl
import struct
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

import dynamoxy
from tests.hostile import Fault, HostileTunnel

type Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]

BODY = b'{"Item":{"pk":{"S":"a"},"text":{"S":"' + b"x" * 2000 + b'"}}}'
HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: %d\r\n\r\n" % len(BODY)
PLAIN = b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n"
#: In the URLs of the proxies: must not be shown.
PASSWORD = "sEcReT"
REMOTE = "https://dynamodb.example.com"


def _reset(writer: asyncio.StreamWriter) -> None:
    connection = writer.get_extra_info("socket")
    # Windows' struct has two shorts: with two ints, it takes the zero for "off", and closes without a reset.
    layout = "hh" if sys.platform == "win32" else "ii"
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack(layout, 1, 0))
    writer.transport.abort()


async def _request(reader: asyncio.StreamReader) -> None:
    head = (await reader.readuntil(b"\r\n\r\n")).lower()
    length = next(line for line in head.split(b"\r\n") if line.startswith(b"content-length:"))
    await reader.readexactly(int(length.split(b":")[1]))


def after_request(answer: bytes = b"", *, reset: bool = False) -> Handler:
    """Reads a request, sends ``answer`` and ends the connection."""

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await _request(reader)
        writer.write(answer)
        await writer.drain()
        await asyncio.sleep(0.05 if answer else 0)
        if reset:
            _reset(writer)

    return handler


def after_first_bytes(answer: bytes = b"", *, reset: bool = False, more: bool = False) -> Handler:
    """Reads what comes first (a TLS client's hello, a CONNECT), sends ``answer`` and ends the connection.

    ``more``: only after what comes next, since closing a connection with bytes unread resets it.
    """

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(10 if reset else 65536)
        writer.write(answer)
        await writer.drain()
        if more:
            await reader.read(65536)
        if reset:
            _reset(writer)

    return handler


async def silent(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    await asyncio.sleep(60)


async def serve(handler: Handler, tls: ssl.SSLContext | None = None) -> int:
    async def guarded(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await handler(reader, writer)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(guarded, "127.0.0.1", 0, ssl=tls)
    return int(server.sockets[0].getsockname()[1])


def unused_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as server:
        return int(server.getsockname()[1])


def proxy_url(port: int, host: str = "127.0.0.1") -> str:
    return f"http://user:{PASSWORD}@{host}:{port}"


class Cases:
    def __init__(self) -> None:
        self.said: dict[str, tuple[str, str]] = {}

    async def call(self, name: str, url: str, proxy: str | None = None, *, connect_timeout: float = 5) -> None:
        """What a read says whose requests go to ``url``."""
        for variable in list(os.environ):
            if variable.lower().endswith("_proxy"):
                del os.environ[variable]
        if proxy:
            os.environ["HTTPS_PROXY"] = proxy
        async with dynamoxy.Client(
            endpoint_url=url,
            region="us-east-1",
            credentials=dynamoxy.Credentials("a", "b"),
            retry=dynamoxy.RetryPolicy.none(),
            connect_timeout=connect_timeout,
            timeout=20,
        ) as client:
            try:
                await client.table("t").get({"pk": "a"})
                self.said[name] = ("", "")
            except dynamoxy.DynamoxyError as error:
                self.said[name] = (type(error).__name__, str(error.message))

    async def without_certificate(self) -> None:
        for name, handler in {
            "closed after the request": after_request(),
            "reset after the request": after_request(reset=True),
            "closed in the answer's head": after_request(HEAD[:30]),
            "closed in the answer": after_request(HEAD + BODY[:100]),
            "reset in the answer": after_request(HEAD + BODY[:100], reset=True),
        }.items():
            await self.call(name, f"http://127.0.0.1:{await serve(handler)}")
        await self.call("refused", f"http://127.0.0.1:{unused_port()}")
        await self.call("unknown host", "https://nowhere.invalid")
        for name, handler in {
            "closed in the handshake": after_first_bytes(),
            "reset in the handshake": after_first_bytes(reset=True),
            "no TLS": after_first_bytes(PLAIN),
        }.items():
            await self.call(name, f"https://127.0.0.1:{await serve(handler)}")
        await self.call("handshake not answered", f"https://127.0.0.1:{await serve(silent)}", connect_timeout=0.3)
        await self.call("proxy: refused", REMOTE, proxy_url(unused_port()))
        await self.call("proxy: unknown host", REMOTE, proxy_url(3128, "nowhere.invalid"))
        for name, handler in {
            "proxy: forbids": after_first_bytes(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n"),
            "proxy: bad gateway": after_first_bytes(b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\n\r\n"),
            "proxy: wants a password": after_first_bytes(b"HTTP/1.1 407 No\r\ncontent-length: 0\r\n\r\n"),
            "proxy: closes": after_first_bytes(),
            "proxy: resets": after_first_bytes(reset=True),
            "proxy: closed behind it": after_first_bytes(b"HTTP/1.1 200 OK\r\n\r\n", more=True),
        }.items():
            await self.call(name, REMOTE, proxy_url(await serve(handler)))
        no_tls = proxy_url(await serve(after_first_bytes(PLAIN))).replace("http:", "https:")
        await self.call("proxy: no TLS", REMOTE, no_tls)

    async def with_certificate(self, directory: Path) -> None:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(directory / "server.pem", directory / "server.key")
        port = await serve(after_request(HEAD + BODY), tls)
        await self.call("TLS: works", f"https://localhost:{port}")
        await self.call("TLS: wrong name", f"https://127.0.0.1:{port}")
        await self.call("TLS: closed after the request", f"https://localhost:{await serve(after_request(), tls)}")
        # A server that ends TLS properly says so first (close_notify); a middlebox, or a server that dies, doesn't.
        for fault in (Fault.CLOSE_BEFORE, Fault.CLOSE_IN_ANSWER, Fault.RESET_IN_REQUEST, Fault.RESET_AFTER_FORWARD):
            with HostileTunnel(rate=1.0, faults=(fault,), route=("127.0.0.1", port)) as tunnel:
                await self.call(f"TLS: {fault}", "https://localhost:443", tunnel.url)
        # The client has ended its part of the handshake by the time that the server wants its certificate.
        wants = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        wants.load_cert_chain(directory / "server.pem", directory / "server.key")
        wants.load_verify_locations(directory / "ca.pem")
        wants.verify_mode = ssl.CERT_REQUIRED
        await self.call("TLS: wants a certificate", f"https://localhost:{await serve(silent, wants)}")


async def main() -> None:
    cases = Cases()
    await cases.without_certificate()
    if len(sys.argv) > 1:
        await cases.with_certificate(Path(sys.argv[1]))
    print(json.dumps(cases.said))


if __name__ == "__main__":
    # Windows' default loop shuts a connection down before it closes it, so it cannot reset one.
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)
