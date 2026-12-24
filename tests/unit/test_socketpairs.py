"""The socket pair that event loops get in the tests on Windows (``tests/socketpairs.py``), on every platform."""

from __future__ import annotations

import asyncio
import socket
import sys
import time

import pytest

from tests import socketpairs


class Unreached(socket.socket):
    """Listens, and says another address than its own: the connection goes elsewhere, and never arrives here."""

    elsewhere: socket.socket

    def getsockname(self) -> object:
        return self.elsewhere.getsockname()


def lose_connections(monkeypatch: pytest.MonkeyPatch, count: int, elsewhere: socket.socket) -> list[socket.socket]:
    """The first ``count`` listeners get no connection; returns all that were made."""
    made: list[socket.socket] = []
    real = socketpairs.listener

    def listener(family: int) -> socket.socket:
        listening = real(family)
        if len(made) < count:
            unreached = Unreached(fileno=listening.detach())
            unreached.elsewhere = elsewhere
            listening = unreached
        made.append(listening)
        return listening

    monkeypatch.setattr(socketpairs, "listener", listener)
    monkeypatch.setattr(socketpairs, "LIMIT", 0.05)
    return made


def test_a_pair_is_connected_and_blocks() -> None:
    one, other = socketpairs.socketpair()
    with one, other:
        assert one.gettimeout() is other.gettimeout() is None
        one.sendall(b"ping")
        assert other.recv(4) == b"ping"
        other.sendall(b"pong")
        assert one.recv(4) == b"pong"


def test_a_connection_that_never_arrives_is_made_again(monkeypatch: pytest.MonkeyPatch) -> None:
    with socketpairs.listener(socket.AF_INET) as elsewhere:
        made = lose_connections(monkeypatch, 2, elsewhere)
        one, other = socketpairs.socketpair()
        with one, other:
            one.sendall(b"ping")
            assert other.recv(4) == b"ping"
        assert len(made) == 3
        assert all(listening.fileno() == -1 for listening in made), "each listener is closed"


def test_connections_that_never_arrive_end_with_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    with socketpairs.listener(socket.AF_INET) as elsewhere:
        made = lose_connections(monkeypatch, 99, elsewhere)
        started = time.monotonic()
        with pytest.raises(TimeoutError):
            socketpairs.socketpair()
        assert len(made) == socketpairs.ATTEMPTS
        assert time.monotonic() - started < 30


def test_only_tcp_is_supported() -> None:
    with pytest.raises(ValueError, match="only TCP"):
        socketpairs.socketpair(type=socket.SOCK_DGRAM)


def test_an_event_loop_runs_on_such_a_pair(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(socket, "socketpair", socketpairs.socketpair)

    async def woken() -> str:
        return await asyncio.to_thread(lambda: "woken")  # by call_soon_threadsafe(), through the pair

    assert asyncio.run(woken()) == "woken"


@pytest.mark.skipif(sys.platform != "win32", reason="only Windows makes socket pairs of TCP connections")
def test_event_loops_get_it_on_windows() -> None:
    assert socket.socketpair is socketpairs.socketpair
