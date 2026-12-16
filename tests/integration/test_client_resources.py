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


def open_sockets() -> int:
    fds = Path("/proc/self/fd")
    count = 0
    for fd in fds.iterdir():
        with contextlib.suppress(OSError):  # closed meanwhile
            count += os.readlink(fd).startswith("socket:")
    return count


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="counts sockets in /proc/self/fd")
async def test_close_closes_the_clients_connections(client_factory: ClientFactory, backend: str) -> None:
    if backend != "emulator":
        pytest.skip("the in-memory backend has no connections")
    client = client_factory()
    await client.create_tables(Event)
    events = client.model(Event)
    before = open_sockets()
    await asyncio.gather(*(events.put(Event(stream="s", seq=seq, kind="k")) for seq in range(40)))
    assert open_sockets() > before + 10, "the puts opened connections of their own"
    calls = client.metrics().operations["PutItem"].calls
    await client.close()
    for _ in range(100):  # the pool closes its connections on a runtime thread
        if open_sockets() <= before + 2:
            break
        await asyncio.sleep(0.02)
    assert open_sockets() <= before + 2, "close() left the connection pool open until its idle timeout"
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
