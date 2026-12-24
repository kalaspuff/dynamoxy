from pathlib import Path

from app.__main__ import describe, main
from app.importer import ImportReport, NotStored, RejectedLine


def test_the_report_names_each_line_that_was_not_imported() -> None:
    report = ImportReport(
        run="2026-12-23",
        lines=10,
        stored=7,
        rejected=(RejectedLine(3, "price is not a number"),),
        not_stored=(NotStored(5, "S1", "A-5", "write not stored: InternalServerError"),),
        removed=None,
        removal_skipped="1 line(s) rejected, 1 product(s) not stored: nothing was removed",
    )
    text = describe(report)

    assert text.splitlines() == [
        "run 2026-12-23: 10 lines, 7 products stored",
        "removed nothing: 1 line(s) rejected, 1 product(s) not stored: nothing was removed",
        "line 3 rejected: price is not a number",
        "line 5 not stored: S1 A-5 (write not stored: InternalServerError)",
    ]


def test_a_file_without_the_columns_exits_with_status_2(tmp_path: Path) -> None:
    path = tmp_path / "bad.csv"
    path.write_text("sku,name\nA,B\n", encoding="utf-8")
    assert main([str(path), "--run", "2026-12-23", "--region", "eu-west-1"]) == 2
