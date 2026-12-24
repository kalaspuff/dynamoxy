"""What happens when the job dies, a check fails, the file is damaged, or the arguments are wrong.
A failed import must never remove a product, and a restart must finish the job."""

import csv
from pathlib import Path
from collections.abc import Sequence

import pytest

import dynamoxy
from app.catalogue import CatalogueFormatError, Columns, Product, parse_row
from app.importer import import_catalogue
from tests.support import HEADER, csv_line, seed, stored_items, write_file


async def test_a_job_that_dies_removes_nothing_and_a_restart_completes(
    client: dynamoxy.Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await seed(client, "S1", "OLD")
    path = write_file(tmp_path, [csv_line(f"P{number}") for number in range(10)] + [csv_line("KEEP")])
    real_parse_row = parse_row
    calls = 0

    def dying_parse_row(columns: Columns, cells: Sequence[str]) -> object:
        nonlocal calls
        calls += 1
        if calls == 6:
            raise RuntimeError("the machine went down")
        return real_parse_row(columns, cells)

    monkeypatch.setattr("app.importer.parse_row", dying_parse_row)
    with pytest.raises(RuntimeError, match="went down"):
        await import_catalogue(client, path, run="2026-12-23")
    assert ("S1", "OLD") in stored_items(client), "nothing is removed by a job that did not finish"

    monkeypatch.setattr("app.importer.parse_row", real_parse_row)
    report = await import_catalogue(client, path, run="2026-12-23")
    assert report.complete and report.removed == 1 and report.stored == 11
    assert ("S1", "OLD") not in stored_items(client)


async def test_removals_that_dynamodb_refuses_are_counted_and_a_restart_removes_them(
    client: dynamoxy.Client, tmp_path: Path
) -> None:
    for number in range(150):
        await seed(client, "S1", f"OLD{number:03d}")
    path = write_file(tmp_path, [csv_line("KEEP")])
    # The import's one write is answered; every later batch write, the removals, is refused.
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", table=Product, error="internal", after=1, times=None)

    report = await import_catalogue(client, path, run="2026-12-23")

    assert report.complete and report.stored == 1
    assert report.removed == 0 and report.not_removed == 150
    assert sum(1 for key in stored_items(client) if key[1].startswith("OLD")) == 150

    dynamoxy.testing.clear_faults(client)
    again = await import_catalogue(client, path, run="2026-12-23")
    assert again.removed == 150 and again.not_removed == 0
    assert sum(1 for key in stored_items(client) if key[1].startswith("OLD")) == 0


async def test_a_failed_check_removes_nothing(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S1", "OLD")
    dynamoxy.testing.inject_fault(client, operation="Query", table=Product, error="internal", times=None)
    path = write_file(tmp_path, [csv_line("A"), csv_line("B")])

    with pytest.raises(dynamoxy.DynamoxyError):
        await import_catalogue(client, path, run="2026-12-23")
    assert ("S1", "OLD") in stored_items(client)

    dynamoxy.testing.clear_faults(client)
    report = await import_catalogue(client, path, run="2026-12-23")
    assert report.complete and report.removed == 1


async def test_a_product_whose_check_fails_is_reported_as_not_checked(client: dynamoxy.Client, tmp_path: Path) -> None:
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", table=Product, error="internal", times=None)
    dynamoxy.testing.inject_fault(client, operation="GetItem", table=Product, error="internal", times=None)
    path = write_file(tmp_path, [csv_line("A")])

    report = await import_catalogue(client, path, run="2026-12-23")

    assert [(item.line, item.reason) for item in report.not_stored] == [(2, "not checked: InternalServerError")]
    assert report.stored == 0 and report.removed is None


async def test_a_record_the_csv_module_cannot_read_is_rejected_and_reading_goes_on(
    client: dynamoxy.Client, tmp_path: Path
) -> None:
    huge = "x" * (csv.field_size_limit() + 10)
    lines = [csv_line("A"), csv_line("H", name=huge), csv_line("B")]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert [item.line for item in report.rejected] == [3]
    assert "CSV" in report.rejected[0].reason
    assert report.stored == 2
    assert not report.complete


async def test_a_line_that_is_not_utf8_is_rejected_with_its_number(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = tmp_path / "bytes.csv"
    path.write_bytes(
        (HEADER + "\n").encode("utf-8")
        + csv_line("A").encode("utf-8")
        + b"\n"
        + b"B,S1,Wid\xffget,9.90,1,2026-12-23T22:00:00+00:00\n"
        + csv_line("C").encode("utf-8")
        + b"\n"
    )
    report = await import_catalogue(client, path, run="2026-12-23")

    assert [(item.line, item.reason) for item in report.rejected] == [(3, "name is not valid UTF-8")]
    assert report.stored == 2


async def test_a_header_without_a_column_writes_nothing(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = write_file(tmp_path, [csv_line("A")], header="sku,supplier id,name,price,updated time")

    with pytest.raises(CatalogueFormatError, match="stock"):
        await import_catalogue(client, path, run="2026-12-23")
    assert stored_items(client) == {}


async def test_an_empty_file_is_a_format_error(client: dynamoxy.Client, tmp_path: Path) -> None:
    path = tmp_path / "empty.csv"
    path.write_bytes(b"")
    with pytest.raises(CatalogueFormatError):
        await import_catalogue(client, path, run="2026-12-23")


@pytest.mark.parametrize("run", ["", "../x", "a b", "-leading", "x" * 65])
async def test_a_run_name_must_be_a_plain_name(client: dynamoxy.Client, tmp_path: Path, run: str) -> None:
    path = write_file(tmp_path, [csv_line("A")])
    with pytest.raises(ValueError, match="run must be"):
        await import_catalogue(client, path, run=run)
    assert stored_items(client) == {}


async def test_a_supplier_without_lines_in_the_file_is_left_alone(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S2", "OLD")
    report = await import_catalogue(client, write_file(tmp_path, [csv_line("A", supplier="S1")]), run="2026-12-23")
    assert report.removed == 0
    assert ("S2", "OLD") in stored_items(client)
