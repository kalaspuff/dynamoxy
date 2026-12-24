"""Fixtures: an in-memory DynamoDB with the service's tables, and helpers that read the stored state."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

import dynamoxy
from app.models import Article, Delivery, DeliveryApplied, Order, Stock
from dynamoxy import testing


@pytest.fixture
def client() -> Iterator[dynamoxy.Client]:
    """A client of a fresh in-memory store, with cursors sealed by a secret."""
    yield testing.memory_client(
        tables=(Stock, Order, Delivery, DeliveryApplied, Article),
        cursor_secret="test-secret-with-more-than-32-bytes",
    )


def load_stock(client: dynamoxy.Client, warehouse: str, article: str, on_hand: int, reserved: int = 0) -> None:
    """Store a stock row as the warehouse has it (``available`` derived)."""
    testing.load(
        client,
        Stock(
            warehouse=warehouse,
            article=article,
            on_hand=on_hand,
            reserved=reserved,
            available=on_hand - reserved,
        ),
    )


async def stock_of(client: dynamoxy.Client, warehouse: str, article: str) -> Stock | None:
    """The stock row as stored now (consistent read)."""
    return await client.model(Stock).get(
        Stock.warehouse.eq(warehouse), Stock.article.eq(article), consistent=True
    )


def assert_consistent(stock: Stock | None) -> None:
    """The invariant of the stock: nothing reserved beyond what is on hand, nothing negative."""
    assert stock is not None
    assert 0 <= stock.reserved <= stock.on_hand
    assert stock.available == stock.on_hand - stock.reserved
