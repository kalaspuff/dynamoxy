from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.catalogue import CatalogueFormatError, RowError, parse_row, read_columns, shard_of
from tests.support import HEADER

COLUMNS = read_columns(HEADER.split(","))


def test_a_line_becomes_its_values_in_utc() -> None:
    row = parse_row(COLUMNS, ["  A1 ", "S1", " Widget ", "9.90", "7", "2026-12-23T23:00:00+01:00"])
    assert (row.sku, row.supplier_id, row.name) == ("A1", "S1", "Widget")
    assert row.price == Decimal("9.90")
    assert row.stock == 7
    assert row.updated_at == datetime(2026, 12, 23, 22, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("cells", "reason"),
    [
        (["A1", "S1", "W", "9.90"], "has 4 fields"),
        (["A1", "S1", "W", "9.90", "7", "2026-12-23T22:00:00+00:00", "extra"], "has 7 fields"),
        (["A1", "S1", "W", "abc", "7", "2026-12-23T22:00:00+00:00"], "price is not a number"),
        (["A1", "S1", "W", "NaN", "7", "2026-12-23T22:00:00+00:00"], "price is not a finite number"),
        (["A1", "S1", "W", "Infinity", "7", "2026-12-23T22:00:00+00:00"], "price is not a finite number"),
        (["A1", "S1", "W", "9.90", "7.5", "2026-12-23T22:00:00+00:00"], "stock is not a whole number"),
        (["A1", "S1", "W", "9.90", "-1", "2026-12-23T22:00:00+00:00"], "stock is not a whole number"),
        (["A1", "S1", "W", "9.90", "7", "2026-12-23"], "needs a UTC offset"),
        (["A1", "S1", "W", "9.90", "7", "yesterday"], "not an ISO 8601"),
        (["", "S1", "W", "9.90", "7", "2026-12-23T22:00:00+00:00"], "sku is empty"),
        (["A1", "S1", "   ", "9.90", "7", "2026-12-23T22:00:00+00:00"], "name is empty"),
        (["A1", "\udcff", "W", "9.90", "7", "2026-12-23T22:00:00+00:00"], "not valid UTF-8"),
    ],
)
def test_a_broken_line_is_refused_with_its_reason(cells: list[str], reason: str) -> None:
    with pytest.raises(RowError, match=reason):
        parse_row(COLUMNS, cells)


def test_header_names_are_matched_loosely() -> None:
    columns = read_columns(["Sku", " Supplier ID ", "name", "Price", "stock", "Updated-Time", "ean"])
    assert columns.index == {
        "sku": 0,
        "supplier_id": 1,
        "name": 2,
        "price": 3,
        "stock": 4,
        "updated_time": 5,
    }
    assert columns.width == 7


def test_updated_at_is_accepted_for_updated_time() -> None:
    columns = read_columns(["sku", "supplier_id", "name", "price", "stock", "updated_at"])
    assert columns.index["updated_time"] == 5


def test_a_header_without_a_column_is_refused() -> None:
    with pytest.raises(CatalogueFormatError, match="updated_time"):
        read_columns(["sku", "supplier id", "name", "price", "stock"])


def test_the_shard_of_a_sku_is_stable_and_in_range() -> None:
    shards = {shard_of(f"SKU-{number}") for number in range(500)}
    assert shard_of("SKU-1") == shard_of("SKU-1")
    assert shards <= {f"{number:02d}" for number in range(16)}
    assert len(shards) == 16
