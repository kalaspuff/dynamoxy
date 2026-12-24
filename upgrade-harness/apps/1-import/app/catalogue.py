"""The catalogue's products and the parsing of the supplier's CSV lines."""

from __future__ import annotations

import re
import zlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key

SHARDS = 16
"""Partitions per supplier. One partition key value takes about 1,000 writes a second; a supplier's
nightly file can be millions of lines, so its products are spread over this many partitions."""

SHARD_NAMES: tuple[str, ...] = tuple(f"{number:02d}" for number in range(SHARDS))

COLUMNS: tuple[str, ...] = ("sku", "supplier_id", "name", "price", "stock", "updated_time")
"""The columns a file must have, under these names (any order, other columns ignored)."""

_WHOLE_NUMBER = re.compile(r"[0-9]+")


class Product(dynamoxy.Model, table="catalogue_products"):
    """A supplier's product, keyed by its supplier and sku.

    ``run`` names the import that stored the product last: products of a supplier that carry another
    run after a successful import are no longer in its file. ``line`` is the line of the file the
    stored values come from.
    """

    partition: Attr[str] = partition_key(template="SUPPLIER#{supplier_id}#{shard}")
    sku: Attr[str] = sort_key()
    supplier_id: Attr[str]
    shard: Attr[str]
    name: Attr[str] = field(min_length=1)
    price: Attr[Decimal] = field(ge=0)
    stock: Attr[int] = field(ge=0)
    source_updated_at: Attr[datetime]
    line: Attr[int]
    run: Attr[str | None] = field(default=None)


class CatalogueFormatError(ValueError):
    """The file cannot be read at all, for instance because its header lacks a column."""


class RowError(ValueError):
    """A line that cannot become a product. The message says what is wrong, not the values."""


@dataclass(frozen=True, slots=True)
class Columns:
    """Where each column of the file is, and how many cells a line of it has."""

    index: dict[str, int]
    width: int


@dataclass(frozen=True, slots=True)
class Row:
    """A parsed line: values of the file, not yet a product."""

    sku: str
    supplier_id: str
    name: str
    price: Decimal
    stock: int
    updated_at: datetime


def read_columns(header: Sequence[str]) -> Columns:
    """The columns of a file from its header line.

    Names are matched without case, surrounding spaces, or the difference between spaces, hyphens
    and underscores, so ``Supplier ID`` is ``supplier_id``.

    Raises:
        CatalogueFormatError: A column of COLUMNS is missing.
    """
    index: dict[str, int] = {}
    for position, cell in enumerate(header):
        name = cell.strip().lower().replace(" ", "_").replace("-", "_")
        index.setdefault(name, position)
    if "updated_time" not in index and "updated_at" in index:
        index["updated_time"] = index["updated_at"]
    missing = [name for name in COLUMNS if name not in index]
    if missing:
        raise CatalogueFormatError(
            f"the header lacks the column(s) {', '.join(missing)}; the columns are {', '.join(COLUMNS)}"
        )
    return Columns(index={name: index[name] for name in COLUMNS}, width=len(header))


def shard_of(sku: str) -> str:
    """The partition a product of ``sku`` is stored in, the same in every process (not ``hash()``)."""
    return SHARD_NAMES[zlib.crc32(sku.encode("utf-8")) % SHARDS]


def parse_row(columns: Columns, cells: Sequence[str]) -> Row:
    """The values of one line.

    Raises:
        RowError: The line has the wrong number of fields, or a value is missing or malformed.
    """
    if len(cells) != columns.width:
        raise RowError(f"has {len(cells)} fields, the header has {columns.width}")
    text = {name: cells[columns.index[name]].strip() for name in ("sku", "supplier_id", "name")}
    for name, value in text.items():
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise RowError(f"{name} is not valid UTF-8") from None
        if not value:
            raise RowError(f"{name} is empty")
    price_text = cells[columns.index["price"]].strip()
    try:
        price = Decimal(price_text)
    except InvalidOperation:
        raise RowError("price is not a number") from None
    if not price.is_finite():
        raise RowError("price is not a finite number")
    stock_text = cells[columns.index["stock"]].strip()
    if _WHOLE_NUMBER.fullmatch(stock_text) is None:
        raise RowError("stock is not a whole number")
    try:
        updated = datetime.fromisoformat(cells[columns.index["updated_time"]].strip())
    except ValueError:
        raise RowError("updated time is not an ISO 8601 date and time") from None
    if updated.tzinfo is None:
        raise RowError("updated time needs a UTC offset, such as +00:00")
    return Row(
        sku=text["sku"],
        supplier_id=text["supplier_id"],
        name=text["name"],
        price=price,
        stock=int(stock_text),
        updated_at=updated.astimezone(UTC),
    )
