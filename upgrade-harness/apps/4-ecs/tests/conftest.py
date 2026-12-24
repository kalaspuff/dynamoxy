"""Fixtures: a process started on an in-memory DynamoDB, with fast timers."""

from __future__ import annotations

from collections.abc import AsyncIterator

import dynamoxy
import pytest

from app import Runtime, start, stop
from tests.support import FAST, FakeClock, Pages, memory_store


@pytest.fixture
def store() -> dynamoxy.Client:
    return memory_store()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def pages() -> Pages:
    return Pages()


@pytest.fixture
async def runtime(store: dynamoxy.Client, clock: FakeClock, pages: Pages) -> AsyncIterator[Runtime]:
    started = await start(FAST, page=pages, client=store, clock=clock)
    yield started
    await stop(started)
