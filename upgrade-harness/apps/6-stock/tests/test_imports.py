"""The nightly import of deliveries from a CSV file."""

from __future__ import annotations

import io
from pathlib import Path

import dynamoxy
from app import Delivery, Row, import_deliveries
from dynamoxy import testing


def write_file(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def good_line(n: int) -> str:
    return f"A{n},W{n % 12},D{n},{n % 9 + 1},supplier text {n}"


def rejected(stream: io.StringIO) -> dict[int, str]:
    result: dict[int, str] = {}
    for row in stream.getvalue().splitlines():
        line, reason = row.split("\t", 1)
        result[int(line)] = reason
    return result


async def test_every_valid_line_becomes_one_delivery(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(tmp_path / "deliveries.csv", [good_line(n) for n in range(1, 2501)])
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects)

    assert (result.lines, result.stored, result.rejected) == (2500, 2500, 0)
    assert rejects.getvalue() == ""
    stored = testing.items(client, Delivery)
    assert len(stored) == 2500
    item = await client.model(Delivery).get(Delivery.delivery_id.eq("D77"))
    assert item is not None and (item.article, item.warehouse, item.quantity) == ("A77", "W5", 6)


async def test_rejects_name_the_lines_that_were_not_stored(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [good_line(n) for n in range(1, 301)]
    lines[9] = "A10,W1,D10,1"  # four columns
    lines[99] = "A100,W1,D100,many,text"  # quantity is not a number
    lines[149] = "A150,W1,D150,0,text"  # quantity below 1
    lines[199] = ",W1,D200,1,text"  # empty article
    lines[249] = f"A250,W1,D250,1,{'€' * 40_000}"  # 120 KB of text: fine for the csv reader, fine for DynamoDB
    lines[279] = f"A280,W1,D280,1,{'x' * 140_000}"  # longer than the csv reader's field limit
    path = write_file(tmp_path / "deliveries.csv", lines)
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects)

    reasons = rejected(rejects)
    assert sorted(reasons) == [10, 100, 150, 200, 280]
    assert result.rejected == 5 and result.stored == 295
    assert "many" not in rejects.getvalue() and "x" * 20 not in rejects.getvalue()
    assert len(testing.items(client, Delivery)) == 295


async def test_a_text_over_the_item_size_limit_is_rejected_alone(client: dynamoxy.Client, tmp_path: Path) -> None:
    # Four-byte characters: 120,000 of them are inside the csv field limit but over 400 KB as UTF-8.
    lines = [good_line(1), f"A2,W1,D2,1,{'\U0001f600' * 120_000}", good_line(3)]
    path = write_file(tmp_path / "deliveries.csv", lines)
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects)

    assert (result.stored, result.rejected) == (2, 1)
    assert sorted(rejected(rejects)) == [2]
    assert "larger" in rejects.getvalue()


async def test_a_batch_that_could_not_be_written_names_its_lines(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(tmp_path / "deliveries.csv", [good_line(n) for n in range(1, 41)])
    testing.inject_fault(client, operation="BatchWriteItem", error="internal", times=None)
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects, chunk_size=20)

    assert result.stored == 0 and result.rejected == 40
    assert sorted(rejected(rejects)) == list(range(1, 41))
    assert testing.items(client, Delivery) == []


async def test_a_started_again_import_stores_each_line_once(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(tmp_path / "deliveries.csv", [good_line(n) for n in range(1, 501)])
    await import_deliveries(client, path, rejects=io.StringIO())

    again = await import_deliveries(client, path, rejects=io.StringIO())

    assert again.stored == 500 and again.rejected == 0
    assert len(testing.items(client, Delivery)) == 500


async def test_a_header_line_is_skipped_and_counted_as_no_line(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(
        tmp_path / "deliveries.csv", ["article,warehouse,delivery,quantity,text", good_line(1), good_line(2)]
    )
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects, header=True)

    assert (result.lines, result.stored) == (2, 2)
    assert rejects.getvalue() == ""


async def test_a_quoted_supplier_text_with_a_line_break_is_one_line(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(tmp_path / "deliveries.csv", ['A1,W1,D1,2,"two\nlines"', good_line(2)])
    rejects = io.StringIO()

    result = await import_deliveries(client, path, rejects=rejects)

    assert result.stored == 2
    item = await client.model(Delivery).get(Delivery.delivery_id.eq("D1"))
    assert item is not None and item.supplier_text == "two\nlines"


def test_a_row_is_one_mutable_object_loaded_line_by_line() -> None:
    row = Row()

    row.load(["A1", "W1", "D1", "2", "text"])
    first = row.delivery_id
    row.load(["A2", "W2", "D2", "3", "more"])

    assert first == "D1" and row.delivery_id == "D2" and row.quantity == "3"
    assert row.article == "A2" and row.warehouse == "W2" and row.supplier_text == "more"
