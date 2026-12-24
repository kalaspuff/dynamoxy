"""Applying deliveries to the stock, and count corrections from the handheld scanners."""

from __future__ import annotations

from dataclasses import dataclass

from dynamoxy import Client, ConditionalCheckFailedError, ItemAlreadyExistsError, TransactionCanceledError

from app.errors import CountBelowReserved, InvalidRequest
from app.models import Delivery, DeliveryApplied, Stock
from app.orders import stock_key


async def apply_delivery(client: Client, delivery_id: str) -> bool:
    """Add a delivery to the stock, once per delivery id.

    Returns True when this call added it, False when it was added before (by this call's earlier
    attempt, or by another caller). The marker of the delivery and the stock change are one
    transaction. Raises ``ItemNotFoundError`` when the delivery was never imported.
    """
    delivery = await client.model(Delivery).get_or_raise(Delivery.delivery_id.eq(delivery_id), consistent=True)
    try:
        async with client.transaction() as tx:
            tx.create(
                DeliveryApplied(
                    delivery_id=delivery.delivery_id,
                    warehouse=delivery.warehouse,
                    article=delivery.article,
                    quantity=delivery.quantity,
                )
            )
            tx.update(
                stock_key(delivery.warehouse, delivery.article),
                Stock.on_hand.add(delivery.quantity),
                Stock.available.add(delivery.quantity),
                model=Stock,
                upsert=True,
            )
    except TransactionCanceledError as error:
        if any(
            reason.step == 0 and isinstance(reason.error, ItemAlreadyExistsError)
            for reason in error.cancellation_reasons
        ):
            return False
        raise
    return True


@dataclass(frozen=True, slots=True)
class CountResult:
    """The outcome of a count correction.

    ``corrected`` is False when the stock moved since the scanner showed its quantity: ``stock`` is
    then the stock as it is now, which the scanner should show. ``stock`` is None when there is no
    row of the article in the warehouse.
    """

    corrected: bool
    stock: Stock | None


async def correct_count(
    client: Client, warehouse: str, article: str, *, counted: int, shown: int
) -> CountResult:
    """Set the on-hand quantity to what a scanner counted, if the stock is still what it showed.

    ``shown`` is the on-hand quantity the scanner was shown. The correction is refused, without a
    write, when the stock has moved since (its on-hand quantity or its reservations changed), and
    the scanner shows the returned stock. A counted quantity below the reserved quantity raises
    ``CountBelowReserved``, since the reservations could not be met.
    """
    if counted < 0 or shown < 0:
        raise InvalidRequest("counted and shown quantities are never negative")
    stocks = client.model(Stock)
    current = await stocks.get(*stock_key(warehouse, article), consistent=True)
    on_hand = current.on_hand if current is not None else 0
    reserved = current.reserved if current is not None else 0
    if on_hand != shown:
        return CountResult(corrected=False, stock=current)
    if counted < reserved:
        raise CountBelowReserved(warehouse, article, counted, reserved)
    if current is None:
        condition = Stock.on_hand.not_exists() & Stock.reserved.not_exists()
    else:
        condition = (Stock.on_hand == shown) & (Stock.reserved == reserved)
    try:
        stock = await stocks.update(
            stock_key(warehouse, article),
            Stock.on_hand.set(counted),
            Stock.available.set(counted - reserved),
            condition=condition,
            upsert=current is None,
        )
    except ConditionalCheckFailedError:
        return CountResult(corrected=False, stock=await stocks.get(*stock_key(warehouse, article), consistent=True))
    return CountResult(corrected=True, stock=stock)
