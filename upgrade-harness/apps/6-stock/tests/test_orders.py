"""Reserving, releasing and shipping orders."""

from __future__ import annotations

import asyncio

import pytest

import dynamoxy
from app import (
    InvalidRequest,
    LineRequest,
    Order,
    OrderConflict,
    OrderStateError,
    release,
    reserve,
    ship,
)
from dynamoxy import testing
from tests.conftest import assert_consistent, load_stock, stock_of


def line(warehouse: str, article: str, quantity: int) -> LineRequest:
    return LineRequest(warehouse=warehouse, article=article, quantity=quantity)


async def test_reserve_takes_every_line(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    load_stock(client, "W2", "A", on_hand=5, reserved=1)

    result = await reserve(client, "o1", [line("W1", "A", 3), line("W2", "A", 4)])

    assert result.accepted and not result.repeated and result.status == "reserved" and result.short == ()
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.reserved, stock.available) == (3, 7)
    other = await stock_of(client, "W2", "A")
    assert other is not None and (other.reserved, other.available) == (5, 0)
    assert_consistent(other)


async def test_a_short_line_reserves_nothing_and_says_which_line(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    load_stock(client, "W2", "B", on_hand=4)

    result = await reserve(client, "o1", [line("W1", "A", 3), line("W2", "B", 9)])

    assert not result.accepted and result.status is None
    assert [(s.line.warehouse, s.line.article, s.available) for s in result.short] == [("W2", "B", 4)]
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.reserved == 0
    assert await client.model(Order).get(Order.order_id.eq("o1")) is None


async def test_a_line_without_stock_row_is_short_with_no_available(client: dynamoxy.Client) -> None:
    result = await reserve(client, "o1", [line("W9", "Z", 1)])

    assert not result.accepted
    assert [s.available for s in result.short] == [None]


@pytest.mark.parametrize(
    "lines",
    [
        [],
        [line("W1", "A", n) for n in range(1, 42)],
        [line("W1", "A", 0)],
        [line("W1", "A", -2)],
        [line("W1", "A", 1), line("W1", "A", 2)],
    ],
    ids=["no-lines", "41-lines", "zero-quantity", "negative-quantity", "same-line-twice"],
)
async def test_invalid_orders_are_refused_before_any_write(client: dynamoxy.Client, lines: list[LineRequest]) -> None:
    load_stock(client, "W1", "A", on_hand=100)

    with pytest.raises(InvalidRequest):
        await reserve(client, "o1", lines)

    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.reserved == 0
    assert await client.model(Order).get(Order.order_id.eq("o1")) is None


async def test_forty_lines_are_accepted(client: dynamoxy.Client) -> None:
    lines = [line(f"W{n % 12}", f"A{n}", 1) for n in range(40)]
    for item in lines:
        load_stock(client, item.warehouse, item.article, on_hand=1)

    result = await reserve(client, "big", lines)

    assert result.accepted and len(result.short) == 0


async def test_repeating_a_reserve_does_not_reserve_twice(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    first = await reserve(client, "o1", [line("W1", "A", 3)])
    again = await reserve(client, "o1", [line("W1", "A", 3)])

    assert first.repeated is False and again.repeated is True and again.accepted
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.reserved, stock.available) == (3, 7)


async def test_same_order_id_with_other_lines_is_a_conflict(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])

    with pytest.raises(OrderConflict):
        await reserve(client, "o1", [line("W1", "A", 4)])
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.reserved == 3


async def test_repeat_after_shipping_reports_the_status_and_changes_nothing(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])
    await ship(client, "o1")

    again = await reserve(client, "o1", [line("W1", "A", 3)])

    assert again.repeated and again.status == "shipped"
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.on_hand, stock.reserved) == (7, 0)


async def test_a_lost_answer_of_reserve_is_settled_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    fault = testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)

    result = await reserve(client, "o1", [line("W1", "A", 3)])

    assert fault.triggered == 1 and result.accepted
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.reserved, stock.available) == (3, 7)


async def test_concurrent_reserves_never_exceed_stock(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)

    results = await asyncio.gather(*(reserve(client, f"o{n}", [line("W1", "A", 1)]) for n in range(30)))

    accepted = [r for r in results if r.accepted]
    assert len(accepted) == 10
    stock = await stock_of(client, "W1", "A")
    assert_consistent(stock)
    assert stock is not None and stock.reserved == 10 and stock.available == 0


async def test_concurrent_repeats_of_one_order_reserve_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)

    await asyncio.gather(*(reserve(client, "same", [line("W1", "A", 2)]) for _ in range(20)))

    stock = await stock_of(client, "W1", "A")
    assert stock is not None and stock.reserved == 2


async def test_ship_takes_the_stock_out_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])

    shipped = await ship(client, "o1")
    again = await ship(client, "o1")

    assert shipped.status == "shipped" and again.status == "shipped"
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.on_hand, stock.reserved, stock.available) == (7, 0, 7)


async def test_release_gives_the_stock_back_once(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])

    await release(client, "o1")
    await release(client, "o1")

    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.on_hand, stock.reserved, stock.available) == (10, 0, 10)


async def test_an_order_is_shipped_or_released_never_both(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])
    await ship(client, "o1")

    with pytest.raises(OrderStateError) as refused:
        await release(client, "o1")
    assert refused.value.status == "shipped"
    stock = await stock_of(client, "W1", "A")
    assert stock is not None and (stock.on_hand, stock.reserved) == (7, 0)


async def test_releasing_a_released_order_then_shipping_is_refused(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])
    await release(client, "o1")

    with pytest.raises(OrderStateError):
        await ship(client, "o1")


async def test_settling_an_unknown_order_raises_not_found(client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await ship(client, "nope")


async def test_concurrent_ship_and_release_let_one_win(client: dynamoxy.Client) -> None:
    load_stock(client, "W1", "A", on_hand=10)
    await reserve(client, "o1", [line("W1", "A", 3)])

    outcomes = await asyncio.gather(ship(client, "o1"), release(client, "o1"), return_exceptions=True)

    failures = [o for o in outcomes if isinstance(o, BaseException)]
    assert len(failures) == 1 and isinstance(failures[0], OrderStateError)
    stock = await stock_of(client, "W1", "A")
    assert_consistent(stock)
    assert stock is not None and stock.reserved == 0
    assert stock.on_hand in (7, 10)
