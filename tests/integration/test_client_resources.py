"""What a client holds on to after close(): connections, and the counters it reports."""

from __future__ import annotations

import asyncio
import contextlib
import os
import sys
from pathlib import Path

import pytest

from tests.conftest import ClientFactory
from tests.models import Event


def open_sockets() -> set[str]:
    """The process's sockets, by inode ("socket:[12345]"): the kernel numbers each new one anew."""
    sockets = set()
    for fd in Path("/proc/self/fd").iterdir():
        with contextlib.suppress(OSError):  # closed meanwhile
            sockets.add(os.readlink(fd))
    return {name for name in sockets if name.startswith("socket:")}


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads the sockets in /proc/self/fd")
async def test_close_closes_the_clients_connections(client_factory: ClientFactory, backend: str) -> None:
    if backend != "emulator":
        pytest.skip("the in-memory backend has no connections")
    client = client_factory()
    await client.create_tables(Event)
    events = client.model(Event)
    before = open_sockets()
    await asyncio.gather(*(events.put(Event(stream="s", seq=seq, kind="k")) for seq in range(40)))
    # Told apart by inode, not counted: sockets of earlier tests may still be closing meanwhile (#444).
    opened = open_sockets() - before
    assert len(opened) > 10, "the puts opened connections of their own"
    calls = client.metrics().operations["PutItem"].calls
    await client.close()
    for _ in range(100):  # the pool closes its connections on a runtime thread
        if not opened & open_sockets():
            break
        await asyncio.sleep(0.02)
    assert not opened & open_sockets(), "close() left the connection pool open until its idle timeout"
    assert client.metrics().operations["PutItem"].calls == calls, "metrics() still answers after close()"
    client.reset_metrics()
    assert client.metrics().operations == {}, "reset_metrics() resets the counters a closed client kept"


async def test_metrics_after_close_keep_their_counts_until_reset(client_factory: ClientFactory) -> None:
    client = client_factory()
    await client.create_tables(Event)
    await client.model(Event).put(Event(stream="s", seq=1, kind="k"))
    await client.close()
    assert client.metrics().operations["PutItem"].calls == 1
    client.reset_metrics()
    assert client.metrics().operations == {}
