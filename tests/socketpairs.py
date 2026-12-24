"""A ``socket.socketpair()`` for Windows that never waits for good, which ``tests/conftest.py`` installs there.

Windows has no socket pairs. CPython connects two sockets over loopback TCP instead (``socket._fallback_socketpair()``),
and waits for the connection in ``accept()`` without a limit. asyncio makes such a pair for each event loop, and
pytest-asyncio a loop for each async test. On GitHub's Windows runners a connection sometimes never arrives, after
thousands of loops, and the test then stood still until the worker was killed. This one gives up after a few seconds
and tries again on another port.
"""

from __future__ import annotations

import contextlib
import socket

LIMIT = 5.0  # seconds for a connection over loopback, which takes well under a millisecond
ATTEMPTS = 5


def listener(family: int) -> socket.socket:
    """A socket that listens on a free port of the loopback interface."""
    listening = socket.socket(family, socket.SOCK_STREAM)
    try:
        listening.bind(("127.0.0.1" if family == socket.AF_INET else "::1", 0))
        listening.listen()
    except BaseException:
        listening.close()
        raise
    return listening


def socketpair(
    family: int = socket.AF_INET, type: int = socket.SOCK_STREAM, proto: int = 0
) -> tuple[socket.socket, socket.socket]:
    """Two connected TCP sockets, as ``socket.socketpair()`` makes them on Windows.

    Raises:
        TimeoutError: None of a few connections arrived.
        ValueError: Another family, type or protocol than those of a TCP connection.
    """
    if family not in (socket.AF_INET, socket.AF_INET6) or type != socket.SOCK_STREAM or proto != 0:
        raise ValueError("only TCP over IPv4 or IPv6 is supported")
    for attempt in range(ATTEMPTS):
        try:
            return _connected(family)
        except TimeoutError:
            if attempt == ATTEMPTS - 1:
                raise
    raise AssertionError("unreachable")


def _connected(family: int) -> tuple[socket.socket, socket.socket]:
    with listener(family) as listening:
        listening.settimeout(LIMIT)
        near = socket.socket(family, socket.SOCK_STREAM)
        try:
            near.setblocking(False)  # the connection is accepted below, by this thread
            with contextlib.suppress(BlockingIOError, InterruptedError):
                near.connect(listening.getsockname())
            near.setblocking(True)
            far, _ = listening.accept()
        except BaseException:
            near.close()
            raise
    try:
        far.setblocking(True)
        # As CPython does: another process may have connected to the port first.
        if far.getsockname() != near.getpeername() or near.getsockname() != far.getpeername():
            raise ConnectionError("another connection came first")
    except BaseException:
        far.close()
        near.close()
        raise
    return far, near
