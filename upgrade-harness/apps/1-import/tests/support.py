"""Helpers shared by the tests: CSV files, seeded products and what the store holds."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import dynamoxy

from app.catalogue import Product, shard_of

HEADER = "sku,supplier id,name,price,stock,updated time"
STAMP = "2026-12-23T22:00:00+00:00"


def csv_line(
    sku: str,
    *,
    supplier: str = "S1",
    name: str = "Widget",
    price: str = "9.90",
    stock: int | str = 1,
    updated: str = STAMP,
) -> str:
    return f"{sku},{supplier},{name},{price},{stock},{updated}"


def write_file(directory: Path, lines: Sequence[str], *, header: str = HEADER, name: str = "catalogue.csv") -> Path:
    path = directory / name
    path.write_text("\n".join([header, *lines]) + "\n", encoding="utf-8")
    return path


def make_product(supplier: str, sku: str, *, run: str | None, line: int = 0, stock: int = 0) -> Product:
    return Product(
        sku=sku,
        supplier_id=supplier,
        shard=shard_of(sku),
        name="Old",
        price=Decimal(1),
        stock=stock,
        source_updated_at=datetime(2026, 12, 22, 22, 0, tzinfo=UTC),
        line=line,
        run=run,
    )


async def seed(client: dynamoxy.Client, supplier: str, sku: str, *, run: str | None = "2026-12-22") -> None:
    await client.model(Product).put(make_product(supplier, sku, run=run))


def stored_items(client: dynamoxy.Client) -> dict[tuple[str, str], dict[str, Any]]:
    """Every product as the store holds it, keyed by (supplier, sku), without the write ids."""
    result: dict[tuple[str, str], dict[str, Any]] = {}
    for item in dynamoxy.testing.items(client, Product):
        item.pop("_wid", None)
        result[(item["supplier_id"], item["sku"])] = item
    return result
