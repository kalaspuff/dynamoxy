"""Run one import: ``python -m app FILE --run NAME [--region REGION]``.

Exit status 0 when every line was imported and stored (and removals ran), 1 when something was
rejected or not stored, 2 when the file cannot be read.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

import dynamoxy

from app.catalogue import CatalogueFormatError
from app.importer import ImportReport, import_catalogue

DESCRIPTION = "Import one supplier catalogue file into DynamoDB."


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app", description=DESCRIPTION)
    parser.add_argument("path", help="the supplier's CSV file")
    parser.add_argument("--run", required=True, help="the name of this import; a restart gives the same")
    parser.add_argument("--region", help="AWS region (default: the usual AWS configuration)")
    args = parser.parse_args(argv)
    try:
        report = asyncio.run(_run(args.path, args.run, args.region))
    except CatalogueFormatError as error:
        print(f"cannot read {args.path}: {error}", file=sys.stderr)
        return 2
    print(describe(report))
    return 0 if report.complete else 1


async def _run(path: str, run: str, region: str | None) -> ImportReport:
    async with dynamoxy.Client(region=region) as client:
        return await import_catalogue(client, path, run=run)


def describe(report: ImportReport) -> str:
    """A plain account of the import, with the line numbers of what was not imported."""
    lines = [
        f"run {report.run}: {report.lines} lines, {report.stored} products stored",
    ]
    if report.removed is None:
        lines.append(f"removed nothing: {report.removal_skipped}")
    else:
        lines.append(f"removed {report.removed} products no longer in the file ({report.not_removed} not removed)")
    for rejected in report.rejected:
        lines.append(f"line {rejected.line} rejected: {rejected.reason}")
    for missed in report.not_stored:
        lines.append(f"line {missed.line} not stored: {missed.supplier_id} {missed.sku} ({missed.reason})")
    return "\n".join(lines)


if __name__ == "__main__":
    raise SystemExit(main())
