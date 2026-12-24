from collections.abc import Iterator

import pytest

import dynamoxy
from app.catalogue import Product


@pytest.fixture
def client() -> Iterator[dynamoxy.Client]:
    """An in-memory DynamoDB with the products table, empty for each test."""
    store_client = dynamoxy.testing.memory_client(tables=(Product,))
    yield store_client
