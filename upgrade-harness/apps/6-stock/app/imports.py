"""The nightly import of deliveries: a CSV file of up to two million lines, one delivery item per line.

The file is read line by line into one reused ``Row``; every line that cannot be stored is written
to the reject stream as it happens, so memory does not grow with the file. Each line of the file is
stored again when the import is started again from the beginning: the items are overwritten with the
same content, and the applied markers are separate items, so nothing is applied twice.
"""

from __future__ import annotations

import asyncio
import csv
import os
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TextIO

from dynamoxy import Client, ItemTooLargeError, UnprocessedItemsError, ValidationError

from app.models import Delivery

FIELDS = 5
"""The columns of a line: article, warehouse, delivery id, quantity, supplier's text."""


@dataclass(slots=True)
class Row:
    """One line of the file. The import keeps one object and loads every line into it."""

    article: str = ""
    warehouse: str = ""
    delivery_id: str = ""
    quantity: str = ""
    supplier_text: str = ""

    def load(self, fields: Sequence[str]) -> None:
        """Copy the columns of a line into this row; raises ``ValueError`` when there are not five."""
        if len(fields) != FIELDS:
            raise ValueError(f"a line has {FIELDS} columns, found {len(fields)}")
        self.article, self.warehouse, self.delivery_id, self.quantity, self.supplier_text = fields


@dataclass(frozen=True, slots=True)
class ImportResult:
    """What an import did: the lines read (the header not counted), stored and rejected."""

    lines: int
    stored: int
    rejected: int


@dataclass(slots=True)
class _Tally:
    stored: int = 0
    rejected: int = 0


def _row_to_delivery(row: Row) -> Delivery:
    """Build the item of a loaded row; raises ``ValueError`` or ``ValidationError`` for a bad line.

    The messages name the column, never its value: a rejected line's content is not logged.
    """
    if not row.quantity.isdecimal():
        raise ValueError("quantity is not a whole number")
    return Delivery(
        delivery_id=row.delivery_id,
        warehouse=row.warehouse,
        article=row.article,
        quantity=int(row.quantity),
        supplier_text=row.supplier_text,
    )


def _why(error: Exception) -> str:
    """The reason written for a rejected line: the columns that are invalid, never their values."""
    if isinstance(error, ValidationError) and error.errors:
        return "invalid value in " + ", ".join(item.path for item in error.errors)
    return str(error)


def _reject(rejects: TextIO, tally: _Tally, line: int, reason: str) -> None:
    rejects.write(f"{line}\t{reason}\n")
    tally.rejected += 1


async def _store(
    client: Client, chunk: Sequence[tuple[int, Delivery]], rejects: TextIO, tally: _Tally
) -> None:
    """Store a chunk of lines in batches; the lines that were not stored are written to the rejects."""
    repo = client.model(Delivery)
    try:
        await repo.batch_put([item for _, item in chunk])
    except ItemTooLargeError:
        if len(chunk) == 1:
            _reject(rejects, tally, chunk[0][0], "the item is larger than DynamoDB allows")
            return
        # A batch is refused before any request when one of its items is too large: store them one by one.
        for pair in chunk:
            await _store(client, [pair], rejects, tally)
    except UnprocessedItemsError as error:
        by_id = {item.delivery_id: line for line, item in chunk}
        lost: set[int] = set()
        reason = "not stored after retries" if error.error is None else type(error.error).__name__
        for _, stored in error.unprocessed:
            line = by_id.get(str(stored.get("delivery_id")))
            if line is not None and line not in lost:
                lost.add(line)
                _reject(rejects, tally, line, reason)
        tally.stored += len(chunk) - len(lost)
    else:
        tally.stored += len(chunk)


async def _worker(
    queue: asyncio.Queue[list[tuple[int, Delivery]] | None],
    client: Client,
    rejects: TextIO,
    tally: _Tally,
) -> None:
    while (chunk := await queue.get()) is not None:
        await _store(client, chunk, rejects, tally)


async def import_deliveries(
    client: Client,
    path: str | os.PathLike[str],
    *,
    rejects: TextIO,
    header: bool = False,
    chunk_size: int = 1000,
    workers: int = 4,
) -> ImportResult:
    """Store one delivery item per line of a CSV file, and write each line that could not be stored.

    The reject stream gets one ``<line>\\t<reason>`` row per line that was not stored; ``line`` is
    the physical line where the record ends, counted from 1 with the header. A line whose item
    cannot be built (a bad quantity, an empty key, a supplier's text over DynamoDB's size limit) is
    rejected and the import goes on. Any other error (a missing permission, a table that does not
    exist) ends the import: its lines so far are stored or rejected, and the import is started again
    from the beginning.
    """
    tally = _Tally()
    lines = 0
    queue: asyncio.Queue[list[tuple[int, Delivery]] | None] = asyncio.Queue(maxsize=workers * 2)
    row = Row()
    async with asyncio.TaskGroup() as group:
        for _ in range(workers):
            group.create_task(_worker(queue, client, rejects, tally))
        with open(path, newline="", encoding="utf-8") as handle:
            reader = csv.reader(handle)
            chunk: list[tuple[int, Delivery]] = []
            index = 0
            while True:
                try:
                    fields = next(reader)
                except StopIteration:
                    break
                except csv.Error as error:
                    # A field longer than the csv module's limit: the reader goes on with the next line.
                    index += 1
                    lines += 1
                    _reject(rejects, tally, reader.line_num, f"cannot be read: {error}")
                    continue
                index += 1
                line = reader.line_num
                if header and index == 1:
                    continue
                lines += 1
                try:
                    row.load(fields)
                    chunk.append((line, _row_to_delivery(row)))
                except (ValueError, ValidationError) as error:
                    _reject(rejects, tally, line, _why(error))
                    continue
                if len(chunk) >= chunk_size:
                    await queue.put(chunk)
                    chunk = []
            if chunk:
                await queue.put(chunk)
        for _ in range(workers):
            await queue.put(None)
    return ImportResult(lines=lines, stored=tally.stored, rejected=tally.rejected)
