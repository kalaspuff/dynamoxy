from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest_asyncio

import dynamoxy
from app.models import DaySummary, Trip, Vehicle
from dynamoxy import testing


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[dynamoxy.Client]:
    async with testing.memory_client(tables=(Vehicle, Trip, DaySummary)) as memory:
        yield memory
