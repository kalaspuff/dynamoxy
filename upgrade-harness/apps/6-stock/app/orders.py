"""Reserving, releasing and shipping orders. Every change is one transaction over the order and its stock."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

import dynamoxy
from dynamoxy import CancellationReason, Client, ItemAlreadyExistsError, TransactionCanceledError

from app.errors import InvalidRequest, OrderConflict, OrderStateError
from app.models import Order, OrderLine, OrderStatus, Stock

MAX_LINES = 40


@dataclass(frozen=True, slots=True)
class LineRequest:
    """A wanted quantity of an article from one warehouse."""

    warehouse: str
    article: str
    quantity: int


@dataclass(frozen=True, slots=True)
class ShortLine:
    """A line that could not be reserved, with the quantity available when it was checked.

    ``available`` is None when the warehouse holds no row of the article at all.
    """

    line: LineRequest
    available: int | None


@dataclass(frozen=True, slots=True)
class ReserveResult:
    """The answer to a reserve call.

    ``accepted`` is true when the order holds its lines (now, or from an earlier call with the same
    order id, whose ``status`` says where it is). ``short`` lists the lines that stopped the order;
    nothing was reserved then.
    """

    accepted: bool
    repeated: bool
    status: OrderStatus | None
    short: tuple[ShortLine, ...] = ()


def check_lines(lines: Sequence[LineRequest]) -> tuple[LineRequest, ...]:
    """Check the lines of an order: 1 to 40 lines, positive quantities, one line per article and warehouse."""
    if not 1 <= len(lines) <= MAX_LINES:
        raise InvalidRequest(f"an order has 1 to {MAX_LINES} lines, got {len(lines)}")
    seen: set[tuple[str, str]] = set()
    for line in lines:
        if line.quantity < 1:
            raise InvalidRequest(f"quantity of article {line.article} must be at least 1, got {line.quantity}")
        pair = (line.warehouse, line.article)
        if pair in seen:
            raise InvalidRequest(
                f"article {line.article} appears twice from warehouse {line.warehouse}: merge the quantities"
            )
        seen.add(pair)
    return tuple(lines)


def stock_key(warehouse: str, article: str) -> tuple[dynamoxy.KeyValue[Stock], dynamoxy.KeyValue[Stock]]:
    """The key of one stock row, for writes by key."""
    return (Stock.warehouse.eq(warehouse), Stock.article.eq(article))


def order_key(order_id: str) -> dynamoxy.KeyValue[Order]:
    """The key of one order, for writes by key."""
    return Order.order_id.eq(order_id)


def _failed_steps(error: TransactionCanceledError) -> list[CancellationReason]:
    return [reason for reason in error.cancellation_reasons if reason.failed]


async def reserve(client: Client, order_id: str, lines: Sequence[LineRequest]) -> ReserveResult:
    """Reserve all lines of an order, or none of them.

    The order record and the stock of every line change in one transaction, so a line that is short
    reserves nothing. A call with an order id that was reserved before returns that order's status
    and reserves nothing again; with other lines it raises ``OrderConflict``. A call whose answer
    was lost may be repeated with the same arguments.
    """
    checked = check_lines(lines)
    order = Order(
        order_id=order_id,
        lines=[OrderLine(warehouse=line.warehouse, article=line.article, quantity=line.quantity) for line in checked],
    )
    try:
        async with client.transaction() as tx:
            tx.create(order)
            for line in checked:
                tx.update(
                    stock_key(line.warehouse, line.article),
                    Stock.available.add(-line.quantity),
                    Stock.reserved.add(line.quantity),
                    condition=Stock.available >= line.quantity,
                    model=Stock,
                )
    except TransactionCanceledError as error:
        return await _refused(client, order_id, checked, error)
    return ReserveResult(accepted=True, repeated=False, status="reserved")


async def _refused(
    client: Client, order_id: str, checked: tuple[LineRequest, ...], error: TransactionCanceledError
) -> ReserveResult:
    failed = _failed_steps(error)
    if any(reason.step == 0 and isinstance(reason.error, ItemAlreadyExistsError) for reason in failed):
        existing = await client.model(Order).get_or_raise(order_key(order_id))
        wanted = [(line.warehouse, line.article, line.quantity) for line in checked]
        held = [(line.warehouse, line.article, line.quantity) for line in existing.lines]
        if sorted(wanted) != sorted(held):
            raise OrderConflict(order_id) from None
        return ReserveResult(accepted=True, repeated=True, status=existing.status)
    short: list[ShortLine] = []
    for reason in failed:
        step = reason.step or 0
        if step == 0 or reason.code != "ConditionalCheckFailed":
            raise error
        line = checked[step - 1]
        available = int(reason.item["available"]) if reason.item is not None else None
        short.append(ShortLine(line=line, available=available))
    if not short:
        raise error
    return ReserveResult(accepted=False, repeated=False, status=None, short=tuple(short))


async def release(client: Client, order_id: str) -> Order:
    """Release a reserved order: its quantities become available again. Repeating it is safe."""
    return await _settle(client, order_id, "released")


async def ship(client: Client, order_id: str) -> Order:
    """Ship a reserved order: its quantities leave the stock. Repeating it is safe."""
    return await _settle(client, order_id, "shipped")


async def _settle(client: Client, order_id: str, wanted: Literal["released", "shipped"]) -> Order:
    orders = client.model(Order)
    order = await orders.get_or_raise(order_key(order_id), consistent=True)
    if order.status == wanted:
        return order
    if order.status != "reserved":
        raise OrderStateError(order_id, order.status, wanted)
    try:
        async with client.transaction() as tx:
            tx.update(
                order_key(order_id),
                Order.status.set(wanted),
                condition=Order.status == "reserved",
                model=Order,
            )
            for line in order.lines:
                if wanted == "released":
                    actions = (Stock.reserved.add(-line.quantity), Stock.available.add(line.quantity))
                else:
                    actions = (Stock.reserved.add(-line.quantity), Stock.on_hand.add(-line.quantity))
                tx.update(stock_key(line.warehouse, line.article), *actions, model=Stock)
    except TransactionCanceledError:
        current = await orders.get_or_raise(order_key(order_id), consistent=True)
        if current.status == wanted:
            return current
        if current.status != "reserved":
            raise OrderStateError(order_id, current.status, wanted) from None
        raise  # still reserved: a conflict or a stock row that is missing, which the caller retries or repairs
    return await orders.get_or_raise(order_key(order_id), consistent=True)
