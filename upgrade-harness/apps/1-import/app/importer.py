"""The nightly import of a supplier catalogue: stream the CSV, batch-write the products, settle
what was not stored, and remove what a successful import no longer lists."""

from __future__ import annotations

import csv
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Protocol

import dynamoxy

from app.catalogue import SHARD_NAMES, Columns, Product, Row, RowError, parse_row, read_columns, shard_of

_RUN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")

type _Family = tuple[str, str, Decimal, datetime]


class _CsvLines(Protocol):
    """What the csv module's reader offers: its records and the number of the last line read."""

    @property
    def line_num(self) -> int: ...

    def __iter__(self) -> Iterator[list[str]]: ...


@dataclass(frozen=True, slots=True)
class RejectedLine:
    """A line that was not imported, with its number in the file."""

    line: int
    reason: str


@dataclass(frozen=True, slots=True)
class NotStored:
    """A product of the file that tonight's file says should be stored, but is not as it says."""

    line: int
    supplier_id: str
    sku: str
    reason: str


@dataclass(frozen=True, slots=True)
class ImportReport:
    """What an import did.

    ``stored`` counts the products stamped with this run among the suppliers of the file (distinct
    products, whatever the number of their lines). ``removed`` is None when nothing was removed,
    and ``removal_skipped`` then says why.
    """

    run: str
    lines: int
    stored: int
    rejected: tuple[RejectedLine, ...] = field(default=())
    not_stored: tuple[NotStored, ...] = field(default=())
    removed: int | None = None
    not_removed: int = 0
    removal_skipped: str | None = None

    @property
    def complete(self) -> bool:
        """True when every line was imported and every product was stored."""
        return not self.rejected and not self.not_stored


async def import_catalogue(client: dynamoxy.Client, path: str | os.PathLike[str], *, run: str) -> ImportReport:
    """Import one supplier catalogue file.

    ``run`` names this import. A restart must give the same ``run``: its writes are then the same,
    and the products it stored keep the run. Products of a supplier of the file that carry another
    run are removed only after a complete import (every line imported, every product stored).

    Raises:
        ValueError: ``run`` is not 1 to 64 letters, digits, dots, underscores or hyphens, starting
            with a letter or a digit.
        CatalogueFormatError: The header lacks a column; no line was written.
        DynamoxyError: A check of the import could not be made, for instance because DynamoDB
            stopped answering. Nothing is removed then; start the import again.
    """
    if _RUN.fullmatch(run) is None:
        raise ValueError("run must be 1 to 64 letters, digits, '.', '_' or '-', starting with a letter or digit")
    return await _Import(client, run).execute(path)


class _Import:
    def __init__(self, client: dynamoxy.Client, run: str) -> None:
        self.client = client
        self.run = run
        self.products = client.model(Product)
        self.lines = 0
        self.rejected: list[RejectedLine] = []
        self.failed: dict[tuple[str, str], NotStored] = {}
        self.suppliers: set[str] = set()

    async def execute(self, path: str | os.PathLike[str]) -> ImportReport:
        # surrogateescape: a line that is not UTF-8 becomes a rejected line, not a dead import.
        with open(path, encoding="utf-8-sig", errors="surrogateescape", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            columns = read_columns(header if header is not None else [])
            async with self.client.batch_writer() as batch:
                await self._write_lines(batch, reader, columns)
        not_stored = await self._settle_failures()
        complete = not self.rejected and not not_stored
        stored, removed, not_removed = await self._reconcile(remove=complete)
        return ImportReport(
            run=self.run,
            lines=self.lines,
            stored=stored,
            rejected=tuple(self.rejected),
            not_stored=tuple(not_stored),
            removed=removed if complete else None,
            not_removed=not_removed,
            removal_skipped=None if complete else _why_not_removed(self.rejected, not_stored),
        )

    async def _write_lines(self, batch: dynamoxy.BatchWriter, reader: _CsvLines, columns: Columns) -> None:
        family: Product | None = None
        family_key: _Family | None = None
        for line, cells in _records(reader):
            self.lines += 1
            if isinstance(cells, RowError):
                self.rejected.append(RejectedLine(line, str(cells)))
                continue
            try:
                row = parse_row(columns, cells)
            except RowError as error:
                self.rejected.append(RejectedLine(line, str(error)))
                continue
            key: _Family = (row.supplier_id, row.name, row.price, row.updated_at)
            # A family is consecutive lines that differ only in sku and stock: they share one product
            # object. The batch writer writes the object as it is at put(), so the next line may change it.
            try:
                if family is not None and key == family_key:
                    _reuse(family, row, line)
                else:
                    family = _new_product(row, line, self.run)
                    family_key = key
            except dynamoxy.ValidationError as error:
                family = None
                family_key = None
                self.rejected.append(RejectedLine(line, _explain(error)))
                continue
            # Only a product the model accepts names its supplier: the removal pass queries by it.
            try:
                await batch.put(family)
            except dynamoxy.UnprocessedItemsError as error:
                self.suppliers.add(row.supplier_id)
                family = None  # the batch may still hold the object: the next line gets a new one
                family_key = None
                self._note_unprocessed(error)
            except dynamoxy.ValidationError as error:
                family = None
                family_key = None
                self.rejected.append(RejectedLine(line, _explain(error)))
            else:
                self.suppliers.add(row.supplier_id)
        try:
            await batch.flush()
        except dynamoxy.UnprocessedItemsError as error:
            self._note_unprocessed(error)

    def _note_unprocessed(self, error: dynamoxy.UnprocessedItemsError) -> None:
        reason = f"write not stored: {type(error.error).__name__}" if error.error is not None else "write not stored"
        for kind, item in error.unprocessed:
            if kind != "put":
                continue
            missed = NotStored(line=int(item["line"]), supplier_id=str(item["supplier_id"]), sku=str(item["sku"]), reason=reason)
            key = (missed.supplier_id, missed.sku)
            previous = self.failed.get(key)
            if previous is None or previous.line < missed.line:
                self.failed[key] = missed

    async def _settle_failures(self) -> list[NotStored]:
        """The failed writes that still hold: a later line of the same product stored made good an earlier one."""
        settled: list[NotStored] = []
        for (supplier_id, sku), missed in self.failed.items():
            try:
                stored = await self.products.get(
                    Product.supplier_id.eq(supplier_id),
                    Product.shard.eq(shard_of(sku)),
                    Product.sku.eq(sku),
                    consistent=True,
                )
            except dynamoxy.DynamoxyError as error:
                settled.append(NotStored(missed.line, supplier_id, sku, f"not checked: {type(error).__name__}"))
                continue
            if stored is not None and stored.run == self.run:
                if stored.line > missed.line:
                    continue  # a later line of this product was stored
                reason = f"not stored; the stored product is from line {stored.line}"
                settled.append(NotStored(missed.line, supplier_id, sku, reason))
                continue
            settled.append(missed)
        return sorted(settled, key=lambda item: item.line)

    async def _reconcile(self, *, remove: bool) -> tuple[int, int, int]:
        """(stored, removed, not removed) among the suppliers of the file.

        Products stamped with another run are deleted only when ``remove`` is true. The reads are
        consistent: an eventually consistent read could show a product of this run as the version of
        an earlier run, and delete it.
        """
        stored = 0
        queued = 0
        not_removed = 0
        async with self.client.batch_writer() as batch:
            for supplier_id in sorted(self.suppliers):
                for shard in SHARD_NAMES:
                    query = self.products.query(Product.supplier_id.eq(supplier_id), Product.shard.eq(shard), consistent=True)
                    async for product in query:
                        if product.run == self.run:
                            stored += 1
                        elif remove:
                            queued += 1
                            try:
                                await batch.delete(product)
                            except dynamoxy.UnprocessedItemsError as error:
                                not_removed += len(error.unprocessed)
            try:
                await batch.flush()
            except dynamoxy.UnprocessedItemsError as error:
                not_removed += len(error.unprocessed)
        return stored, queued - not_removed, not_removed


def _records(reader: _CsvLines) -> Iterator[tuple[int, list[str] | RowError]]:
    """(line number, cells) of each record of the file, blank lines skipped.

    A record the csv module cannot read is yielded as an error, and reading goes on after it.
    """
    first = reader.line_num + 1
    rows = iter(reader)
    while True:
        try:
            cells = next(rows)
        except StopIteration:
            return
        except csv.Error as error:
            yield reader.line_num, RowError(f"is not a CSV record: {error}")
            first = reader.line_num + 1
            continue
        line, first = first, reader.line_num + 1
        if cells:
            yield line, cells


def _reuse(family: Product, row: Row, line: int) -> None:
    family.sku = row.sku
    family.shard = shard_of(row.sku)
    family.stock = row.stock
    family.line = line


def _new_product(row: Row, line: int, run: str) -> Product:
    return Product(
        sku=row.sku,
        supplier_id=row.supplier_id,
        shard=shard_of(row.sku),
        name=row.name,
        price=row.price,
        stock=row.stock,
        source_updated_at=row.updated_at,
        line=line,
        run=run,
    )


def _explain(error: dynamoxy.ValidationError) -> str:
    return str(error.errors[0]) if error.errors else str(error)


def _why_not_removed(rejected: list[RejectedLine], not_stored: list[NotStored]) -> str:
    parts: list[str] = []
    if rejected:
        parts.append(f"{len(rejected)} line(s) rejected")
    if not_stored:
        parts.append(f"{len(not_stored)} product(s) not stored")
    return "; ".join(parts) + ": nothing was removed"
