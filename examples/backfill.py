"""A backfill: rewrite stored items after a field changed its type and another was added.

Orders used to store their total as text and had no currency. The rewrite converts the items the
new model cannot read, fills in the others, and stores its cursor after every page, so that a run
that dies continues where it stopped.

Run: uv run python examples/backfill.py
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key


class Order(Model, table="backfill-orders"):
    order_id: Attr[str] = partition_key()
    total: Attr[Decimal]
    currency: Attr[str | None] = field(default=None)


class Backfill(Model, table="backfill-runs"):
    """Where a backfill is, by name."""

    name: Attr[str] = partition_key()
    cursor: Attr[str | None] = field(default=None)
    done: Attr[bool] = field(default=False)


def add_currency(order: Order) -> Order | None:
    """The change of an item; ``None`` for one that needs none (a rerun gives items again)."""
    if order.currency is not None:
        return None
    order.currency = "EUR"
    return order


async def run_backfill(db: dynamoxy.Client, name: str) -> dynamoxy.RewriteResult | None:
    """Runs the backfill, or what is left of it (``None``: it is done)."""
    orders = db.model(Order)
    run = await Backfill.get(db, Backfill.name.eq(name)) or Backfill(name=name)
    if run.done:
        return None

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Order | None:
        """An old item in the new shape: it is written only over the item it was converted from."""
        if not isinstance(item.get("total"), str):
            return None  # something else is wrong with it: it counts as failed
        order = orders.from_item({**item, "total": Decimal(item["total"])})
        return add_currency(order) or order  # an old item may have a currency already

    async def keep_cursor(progress: dynamoxy.RewriteResult) -> None:
        run.cursor = progress.cursor
        run.done = progress.cursor is None
        await db.model(Backfill).put(run)

    return await orders.rewrite(
        add_currency,
        segments=None if run.cursor is not None else 2,
        max_read_units=100,
        after=run.cursor,
        on_decode_error=convert,
        on_progress=keep_cursor,
    )


async def main(client: dynamoxy.Client | None = None) -> tuple[int, int, bool]:
    """Runs on the in-memory DynamoDB unless a client is given."""
    async with client or dynamoxy.testing.memory_client() as db:
        await db.ensure_tables(Order, Backfill)
        old = db.table("backfill-orders")
        for number in range(1, 6):
            await old.put({"order_id": f"text-{number}", "total": f"{number}.50"})
            await old.put({"order_id": f"number-{number}", "total": number})
        await old.put({"order_id": "text-usd", "total": "9.00", "currency": "USD"})

        result = await run_backfill(db, "order-currency")
        assert result is not None
        print(f"read {result.read}, wrote {result.written}, skipped {result.skipped}, failed {result.failed}")
        total = sum([order.total async for order in Order.scan(db).filter(Order.currency == "EUR")])
        print(f"total: {total} EUR")
        kept = await db.model(Order).get(Order.order_id.eq("text-usd"))
        assert kept is not None
        assert kept.currency == "USD"
        return result.read, result.written, await run_backfill(db, "order-currency") is None


if __name__ == "__main__":
    asyncio.run(main())
