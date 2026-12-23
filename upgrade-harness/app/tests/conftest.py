from collections.abc import AsyncIterator

import pytest

import dynamoxy
from dynamoxy import testing
from shop.models import ALL


@pytest.fixture
def backend() -> str:
    return "memory"


@pytest.fixture
async def client() -> AsyncIterator[dynamoxy.Client]:
    async with testing.memory_client() as client:
        yield client


@pytest.fixture
async def shop(client: dynamoxy.Client) -> dynamoxy.Client:
    await client.create_tables(*ALL)
    return client
