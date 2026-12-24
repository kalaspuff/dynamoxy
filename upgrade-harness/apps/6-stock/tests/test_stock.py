"""Applying deliveries to the stock, and count corrections from the scanners."""

from __future__ import annotations

import asyncio

import pytest

import dynamoxy
from app import CountBelowReserved, Delivery, InvalidRequest, LineRequest, apply_delivery, correct_count, reserve
from dynamoxy import testing
from tests.conftest import assert_consistent, load_stock, stock_of


async def add_delivery(client: dynamoxy.Client, delivery_id: str, warehouse: str, article: str, quantity: int) -> None:
    await client.model(Delivery).create(
        Delivery(delivery_id=delivery_id, warehouse=warehouse, article=article, quantity=quantity)
    )


async def test_a_delivery_grows_the_stock_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=4)
    await add_delivery(client, "d1", "W1", "A", 6)

    first = await apply_delivery(client, "d1")
    second = await apply_delivery(client, "d1")

    assert (first, second) == (True, False)
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.on_hand, stock.available) == (10, 10)


async def test_concurrent_applies_add_the_quantity_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=0)
    await add_delivery(client, "d1", "W1", "A", 6)

    results = await asyncio.gather(*(apply_delivery(client, "d1") for _ in range(8)))

    assert results.count(True) == 1
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.on_hand == 6


async def test_a_delivery_into_a_new_warehouse_creates_its_row(client: dynamoxy.Client) -> None:
    await add_delivery(client, "d1", "W7", "Q", 3)

    assert await apply_delivery(client, "d1")

    stock = await stock_of(client, "W7", "Q")
    assert stock is not None and (stock.on_hand, stock.reserved, stock.available) == (3, 0, 3)


async def test_applying_an_unknown_delivery_raises_not_found(client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await apply_delivery(client, "never-imported")


async def test_a_lost_answer_of_an_apply_adds_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=1)
    await add_delivery(client, "d1", "W1", "A", 5)
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)

    await apply_delivery(client, "d1")

    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.on_hand == 6


async def test_a_correction_that_matches_what_was_shown_is_applied(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10, reserved=4)

    result = await correct_count(client, "W1", "A", counted=8, shown=10)

    assert result.corrected
    assert result.stock is not None and (result.stock.on_hand, result.stock.available) == (8, 4)
    assert_consistent(await stock_of(client, "W1", "A"))


async def test_a_correction_refused_when_the_stock_moved_shows_the_new_quantity(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await add_delivery(client, "d1", "W1", "A", 5)
    await apply_delivery(client, "d1")

    result = await correct_count(client, "W1", "A", counted=9, shown=10)

    assert not result.corrected
    assert result.stock is not None and result.stock.on_hand == 15
    stored = await stock_of(client, "W1", "A")
    assert stored is not None and stored.on_hand == 15


async def test_a_correction_refused_when_a_reservation_moved_during_the_count(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    # The correction is slowed down after its read: a reservation made meanwhile fails its condition.
    testing.inject_fault(client, operation="UpdateItem", latency=0.2, times=1)

    async def reserve_meanwhile() -> None:
        await asyncio.sleep(0.05)
        await reserve(client, "o1", [LineRequest("W1", "A", 2)])

    correction, _ = await asyncio.gather(correct_count(client, "W1", "A", counted=7, shown=10), reserve_meanwhile())

    assert not correction.corrected
    stored = await stock_of(client, "W1", "A")
    assert stored is not None and (stored.on_hand, stored.reserved) == (10, 2)


async def test_a_count_below_the_reserved_quantity_is_refused_without_a_write(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10, reserved=6)

    with pytest.raises(CountBelowReserved):
        await correct_count(client, "W1", "A", counted=5, shown=10)
    stored = await stock_of(client, "W1", "A")
    assert stored is not None and stored.on_hand == 10


async def test_negative_counts_are_invalid(client: dynamoxy.Client) -> None:
    with pytest.raises(InvalidRequest):
        await correct_count(client, "W1", "A", counted=-1, shown=0)


async def test_a_first_count_of_a_new_row_creates_it(client: dynamoxy.Client) -> None:
    result = await correct_count(client, "W3", "NEW", counted=4, shown=0)

    assert result.corrected
    stored = await stock_of(client, "W3", "NEW")
    assert stored is not None and (stored.on_hand, stored.available) == (4, 4)


async def test_a_second_first_count_is_refused_when_the_row_exists(client: dynamoxy.Client) -> None:
    await correct_count(client, "W3", "NEW", counted=4, shown=0)

    result = await correct_count(client, "W3", "NEW", counted=5, shown=0)

    assert not result.corrected and result.stock is not None and result.stock.on_hand == 4
