"""Imports of files that are well formed or hold ordinary faults: duplicates, broken lines, slow
DynamoDB, retried answers, and the removal of products a file no longer lists."""

import random
from pathlib import Path

import dynamoxy
from app.catalogue import Product, shard_of
from app.importer import ImportReport, import_catalogue
from tests.support import csv_line, seed, stored_items, write_file


async def fetch(client: dynamoxy.Client, supplier: str, sku: str) -> Product | None:
    return await client.model(Product).get(
        Product.supplier_id.eq(supplier), Product.shard.eq(shard_of(sku)), Product.sku.eq(sku)
    )


async def test_distinct_products_are_stored_and_the_last_line_wins(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [
        csv_line("A", stock=1),
        csv_line("B", stock=2),
        *[csv_line(f"F{number}", stock=number) for number in range(300)],
        csv_line("A", stock=99),
        csv_line("B", stock=5, name="Gadget"),
    ]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete
    assert report.lines == len(lines)
    assert report.stored == 302
    assert report.removed == 0
    a = await fetch(client, "S1", "A")
    b = await fetch(client, "S1", "B")
    assert a is not None and b is not None
    assert (a.stock, a.line, a.run) == (99, 304, "2026-12-23")
    assert (b.stock, b.name, b.line) == (5, "Gadget", 305)


async def test_consecutive_lines_of_one_family_keep_their_own_values(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [csv_line(f"SKU{number:03d}", stock=number * 2) for number in range(50)]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete and report.stored == 50
    for number in range(50):
        product = await fetch(client, "S1", f"SKU{number:03d}")
        assert product is not None
        assert (product.stock, product.line, product.name) == (number * 2, number + 2, "Widget")


async def test_the_last_of_many_duplicates_wins_across_flushes(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [csv_line(f"K{number % 7}", stock=number) for number in range(1000)]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete and report.stored == 7
    for key in range(7):
        last = max(number for number in range(1000) if number % 7 == key)
        product = await fetch(client, "S1", f"K{key}")
        assert product is not None
        assert (product.stock, product.line) == (last, last + 2)


async def test_rejected_lines_are_numbered_and_the_rest_is_stored(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [
        csv_line("A"),
        csv_line("BAD1", price="ten"),
        csv_line("C", name='"Big\nWidget"'),  # a record of two lines, which starts at line 4
        csv_line("BAD2", stock="many"),
        csv_line("B", stock=3),
    ]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert [(item.line, item.reason) for item in report.rejected] == [
        (3, "price is not a number"),
        (6, "stock is not a whole number"),
    ]
    assert not report.complete
    assert report.stored == 3
    multi = await fetch(client, "S1", "C")
    assert multi is not None and multi.name == "Big\nWidget" and multi.line == 4
    assert await fetch(client, "S1", "BAD1") is None


async def test_a_line_the_model_refuses_is_rejected_with_the_reason(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [csv_line("A"), csv_line("N", price="-3"), csv_line("H", supplier="S#1"), csv_line("B")]
    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    rejected = {item.line: item.reason for item in report.rejected}
    assert set(rejected) == {3, 4}
    assert "price" in rejected[3]
    assert report.stored == 2
    assert (await fetch(client, "S1", "A")) is not None
    assert (await fetch(client, "S1", "B")) is not None


async def test_stale_products_of_listed_suppliers_are_removed(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S1", "OLD")
    await seed(client, "S1", "KEEP")
    await seed(client, "S2", "OTHER")
    path = write_file(tmp_path, [csv_line("KEEP", stock=4)])

    report = await import_catalogue(client, path, run="2026-12-23")

    assert report.complete and report.removed == 1 and report.not_removed == 0
    assert report.stored == 1
    items = stored_items(client)
    assert ("S1", "OLD") not in items
    assert items[("S1", "KEEP")]["run"] == "2026-12-23"
    assert ("S2", "OTHER") in items, "a supplier that is not in the file is left alone"


async def test_a_restart_with_the_same_run_changes_nothing(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S1", "OLD")
    lines = [csv_line(f"P{number}", stock=number) for number in range(250)]
    path = write_file(tmp_path, lines)

    first = await import_catalogue(client, path, run="2026-12-23")
    before = stored_items(client)
    second = await import_catalogue(client, path, run="2026-12-23")

    assert first.complete and second.complete
    assert (first.stored, first.removed) == (second.stored, 1)
    assert second.removed == 0
    assert stored_items(client) == before


async def test_a_rejected_line_keeps_the_stale_products(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S1", "OLD")
    path = write_file(tmp_path, [csv_line("A"), csv_line("B", price="free")])

    report = await import_catalogue(client, path, run="2026-12-23")

    assert report.removed is None
    assert report.removal_skipped is not None and "1 line(s) rejected" in report.removal_skipped
    assert ("S1", "OLD") in stored_items(client)
    assert report.stored == 1


async def test_failed_writes_are_reported_and_keep_the_stale_products(client: dynamoxy.Client, tmp_path: Path) -> None:
    await seed(client, "S1", "OLD")
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", table=Product, error="internal", times=None)
    path = write_file(tmp_path, [csv_line(f"P{number}") for number in range(120)])

    report = await import_catalogue(client, path, run="2026-12-23")

    assert report.stored == 0
    assert [item.line for item in report.not_stored] == list(range(2, 122))
    assert all(item.reason.startswith("write not stored") for item in report.not_stored)
    assert report.removed is None and report.not_removed == 0
    assert report.removal_skipped is not None and "120 product(s) not stored" in report.removal_skipped
    assert ("S1", "OLD") in stored_items(client)


async def test_a_slow_dynamodb_still_stores_the_last_line(client: dynamoxy.Client, tmp_path: Path) -> None:
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", latency=0.002, times=None)
    lines = [csv_line(f"K{number % 11}", stock=number) for number in range(400)]

    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete and report.stored == 11
    for key in range(11):
        last = max(number for number in range(400) if number % 11 == key)
        product = await fetch(client, "S1", f"K{key}")
        assert product is not None and product.stock == last


async def test_throttled_and_unprocessed_answers_are_retried(client: dynamoxy.Client, tmp_path: Path) -> None:
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", table=Product, error="throttling", times=3)
    dynamoxy.testing.inject_fault(client, operation="BatchWriteItem", table=Product, unprocessed=True, times=3)
    lines = [csv_line(f"P{number}") for number in range(60)]

    report = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete and report.stored == 60
    assert not dynamoxy.testing.pending_faults(client)


async def test_a_run_of_a_failing_store_tells_the_truth_for_every_product(tmp_path: Path) -> None:
    """Whichever writes fail, each product is stored with its last line or reported with it."""
    generator = random.Random(2026)
    failing_trials = 0
    for trial in range(12):
        store_client = dynamoxy.testing.memory_client(tables=(Product,))
        keys = [f"D{generator.randrange(40)}" for _ in range(300)]
        lines = [csv_line(key, stock=number) for number, key in enumerate(keys)]
        last_line: dict[str, int] = {}
        for number, key in enumerate(keys):
            last_line[key] = number + 2
        dynamoxy.testing.inject_fault(
            store_client,
            operation="BatchWriteItem",
            table=Product,
            error="internal",
            times=generator.choice([3, 40, 90, 200, None]),
            after=generator.randrange(0, 4),
        )
        report = await import_catalogue(store_client, write_file(tmp_path, lines, name=f"t{trial}.csv"), run="r1")
        failing_trials += bool(report.not_stored)
        items = stored_items(store_client)
        reported = {(item.supplier_id, item.sku): item.line for item in report.not_stored}
        for key, line in last_line.items():
            stored = items.get(("S1", key))
            if stored is not None and stored["line"] == line:
                assert ("S1", key) not in reported
            else:
                assert reported.get(("S1", key)) == line, (trial, key)
        assert report.stored == sum(1 for item in items.values() if item["run"] == "r1")
    assert failing_trials >= 6, "the injected faults must actually make writes fail"


async def test_a_large_file_is_imported_line_by_line(client: dynamoxy.Client, tmp_path: Path) -> None:
    lines = [csv_line(f"L{number:06d}", stock=number % 50) for number in range(20_000)]
    report: ImportReport = await import_catalogue(client, write_file(tmp_path, lines), run="2026-12-23")

    assert report.complete and report.stored == 20_000 and report.lines == 20_000
    assert report.not_stored == ()
