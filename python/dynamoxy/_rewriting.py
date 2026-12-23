"""Rewriting the stored items of a model: the scan, writes and cursor of :meth:`dynamoxy.Repository.rewrite`.

Each segment of a parallel scan reads a page and rewrites its items one after the other, each with
``save()``, before it reads the next page. A segment's place in the cursor moves on once every item
of a page was handled, so a run that ends anywhere continues from the last cursor it reported
without missing an item; the items of the pages in progress are handled again.

An item is written only while it is the item that was read: by its version, or, for an item without
one, by comparing its attributes (see :func:`unchanged`). When it is not, it is read again and given
to the transform again.
"""

from __future__ import annotations

import asyncio
import copy
import json
import random
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import maybe_await
from dynamoxy.errors import (
    ConditionalCheckFailedError,
    DynamoxyError,
    ItemAlreadyExistsError,
    ItemCollectionSizeLimitExceededError,
    ItemDecodeError,
    ItemNotFoundError,
    TransactionCanceledError,
    TransactionConflictError,
    UniqueConstraintError,
    ValidationError,
    cancellation_reasons,
)
from dynamoxy.events import EventKind
from dynamoxy.expressions import Condition, F, and_
from dynamoxy.query import cursor_bytes, cursor_error, cursor_json, cursor_text, emit_decode_error
from dynamoxy.results import RewriteResult
from dynamoxy.schema import WRITE_ID_ATTRIBUTE

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from dynamoxy.query import Scan
    from dynamoxy.repository import Repository
    from dynamoxy.schema import ModelSchema

__all__ = ["MAX_SEGMENTS", "ReadBudget", "Rewrite", "decode_rewrite_cursor", "encode_rewrite_cursor", "unchanged"]

#: The most segments of a rewrite: they run at once, and its cursor holds a place in each.
MAX_SEGMENTS = 256

#: The most attributes compared to tell that an item without a version is unchanged. DynamoDB takes
#: 300 operators in an expression: two for each attribute, and those ``save()`` adds itself.
MAX_COMPARED = 100

#: Times an item that other writers keep changing is written, each time from the item as stored
#: then, and the bounds of the random delay between them.
_ATTEMPTS = 8
_BASE_DELAY = 0.005
_MAX_DELAY = 0.2

#: How often a segment that waits for read capacity looks again at least, in seconds.
_MIN_WAIT = 0.01


def unchanged(schema: ModelSchema, stored: Mapping[str, Any]) -> Condition:
    """The condition that an item is still ``stored``, for items without a version.

    It compares the write id (which every model write changes), the attributes of the model's
    fields, also the missing ones, and the other attributes ``stored`` has: the first
    :data:`MAX_COMPARED` of them, in this order. What it cannot see is an attribute no field
    declares that a writer other than a model's added since.
    """
    assert schema.partition_key is not None
    names = dict.fromkeys((WRITE_ID_ATTRIBUTE, *(spec.attribute for spec in schema.fields.values()), *stored))
    keys = schema._key_attribute_set
    parts: list[Condition] = [F(schema.partition_key.attribute).exists()]
    for name in [name for name in names if name not in keys][:MAX_COMPARED]:
        if name not in stored:
            parts.append(F(name).not_exists())
        elif stored[name] is None:
            parts.append(F(name).is_type("NULL"))
        else:
            parts.append(F(name) == stored[name])
    return and_(*parts)


# ---- cursors --------------------------------------------------------------------------------

#: Where a segment of a rewrite is: not started, after a scan cursor, or at its end.
type Place = str | bool

_NOT_STARTED = False
_DONE = True


def encode_rewrite_cursor(table: str, model: str, places: list[Place]) -> str | None:
    """The cursor of a rewrite: the scan cursor of each segment (``None`` when all are at their end).

    The scan cursors are sealed when the client has a ``cursor_secret``.
    """
    if all(place is _DONE for place in places):
        return None
    return cursor_text(
        json.dumps({"rewrite": model, "table": table, "segments": places}, separators=(",", ":")).encode()
    )


def decode_rewrite_cursor(cursor: str, table: str, model: str) -> list[Place]:
    """The places in ``cursor``, of a rewrite of ``model`` in ``table``.

    Raises:
        InvalidCursorError: It is not a cursor of such a rewrite.
    """
    wire = cursor_json(cursor_bytes(cursor, limit=None))
    places = wire.get("segments")
    if (
        set(wire) != {"rewrite", "table", "segments"}
        or not isinstance(places, list)
        or not 1 <= len(places) <= MAX_SEGMENTS
        or not all(isinstance(place, (str, bool)) for place in places)
    ):
        raise cursor_error("it is not a cursor of rewrite()")
    if (wire["rewrite"], wire["table"]) != (model, table):
        raise cursor_error("it continues the rewrite of another model or table")
    return places


# ---- read capacity --------------------------------------------------------------------------


class ReadBudget:
    """Keeps the read capacity of a scan's segments at ``rate`` units per second.

    A second's worth can be spent at once. What a page costs is known once it was read: each
    request reserves what the last one cost, and the next waits until what was overspent is
    earned back.
    """

    def __init__(self, rate: float) -> None:
        self._rate = rate
        self._available = rate
        self._cost = rate  # of the first request: no other starts until it is known
        self._updated = asyncio.get_running_loop().time()

    def _wait(self) -> float:
        """The seconds until the next request may start (0: now)."""
        now = asyncio.get_running_loop().time()
        self._available = min(self._rate, self._available + (now - self._updated) * self._rate)
        self._updated = now
        return 0.0 if self._available > 0 else max(-self._available / self._rate, _MIN_WAIT)

    async def reserve(self, stopped: asyncio.Event) -> float:
        """Waits until a request may start, or ``stopped``: the units reserved for it."""
        while (delay := self._wait()) and not stopped.is_set():
            try:
                async with asyncio.timeout(delay):
                    await stopped.wait()
            except TimeoutError:
                pass
        self._available -= self._cost
        return self._cost

    def settle(self, reserved: float, consumed: float) -> None:
        """Corrects a reservation to what its request consumed."""
        self._available += reserved - consumed
        self._cost = consumed


# ---- the rewrite ----------------------------------------------------------------------------


class _Loaded[M]:
    """An item that was read, and a copy of it as stored (``None``: ``save()`` checks its version).

    The instance shares nested values with the item it keeps, and ``after_load`` hooks and the
    transform may change them in place: what a write is compared with is copied before they run.
    """

    __slots__ = ("before", "instance")

    def __init__(self, instance: M, before: dict[str, Any] | None) -> None:
        self.instance = instance
        self.before = before


class _Undecoded:
    """A stored item that does not decode, and its error."""

    __slots__ = ("error", "item")

    def __init__(self, error: ItemDecodeError, item: dict[str, Any]) -> None:
        self.error = error
        self.item = item


def _of_one_item(error: Exception) -> bool:
    """Whether ``error`` is about the item being rewritten, so that the others can still be.

    What the application's code raises (the transform, hooks) and what refuses an item, but not a
    failure of the service, the network, the credentials or the client, which the next item meets
    too. A write whose outcome is unknown is one of those: the item is handled again.
    """
    if not isinstance(error, DynamoxyError) or _conflicts(error):
        return True
    return isinstance(
        error,
        (ValidationError, ConditionalCheckFailedError, ItemNotFoundError, ItemCollectionSizeLimitExceededError),
    )


def _conflicts(error: DynamoxyError) -> bool:
    """Whether a write failed because of another write of the item: reading the item again helps."""
    if isinstance(error, TransactionCanceledError):
        codes = {reason.code for reason in cancellation_reasons(error)}
        return "TransactionConflict" in codes and codes <= {"TransactionConflict", "ConditionalCheckFailed", "None"}
    return isinstance(error, (ConditionalCheckFailedError, TransactionConflictError)) and not isinstance(
        error, (UniqueConstraintError, ItemAlreadyExistsError)
    )


class Rewrite[M]:
    """One run of :meth:`dynamoxy.Repository.rewrite` (see there for the arguments)."""

    def __init__(
        self,
        repository: Repository[M],
        transform: Callable[[M], M | Awaitable[M | None] | None],
        *,
        places: list[Place],
        max_read_units: float | None,
        page_size: int,
        consistent: bool,
        on_decode_error: Callable[[ItemDecodeError, dict[str, Any]], M | Awaitable[M | None] | None] | None,
        on_error: Callable[[Exception, M], object] | None,
        on_progress: Callable[[RewriteResult], object] | None,
    ) -> None:
        self._repository = repository
        self._transform = transform
        self._places = places
        self._on_decode_error = on_decode_error
        self._on_error = on_error
        self._on_progress = on_progress
        scan: Scan[Any] = repository.scan(consistent=consistent).page_size(page_size)
        scan = scan._replace(decode=self._read_item, decode_page=None)
        # Built (and the cursor of each checked) before any request.
        self._scans: list[Scan[Any]] = []
        for index, place in enumerate(places):
            segment = scan.segment(index, len(places))
            if isinstance(place, str):
                segment = segment.after(place)
                segment._first_start()
            self._scans.append(segment)
        self._budget = ReadBudget(max_read_units) if max_read_units is not None else None
        self._stopped = asyncio.Event()  # a segment failed: the others end after their item
        self._reporting = asyncio.Lock()
        self._read = self._written = self._skipped = self._failed = 0

    def result(self) -> RewriteResult:
        """The counts so far, and the cursor after the pages that were handled."""
        repository = self._repository
        cursor = encode_rewrite_cursor(repository.table_name, repository.model_class.__name__, self._places)
        return RewriteResult(self._read, self._written, self._skipped, self._failed, cursor)

    async def run(self) -> RewriteResult:
        """Rewrites every segment to its end.

        Raises:
            Exception: The first error that ended a segment, once the others finished the item
                they were at.
        """
        started = asyncio.get_running_loop().time()
        errors: list[BaseException] = []

        async def work(index: int) -> None:
            try:
                await self._segment(index)
            except BaseException as error:  # noqa: BLE001 - raised below, as it is (not as a group)
                errors.append(error)
                self._stopped.set()

        loop = asyncio.get_running_loop()
        tasks = [loop.create_task(work(index)) for index, place in enumerate(self._places) if place is not _DONE]
        try:
            await asyncio.gather(*tasks)
        finally:  # cancelled: so are the segments
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        if errors:
            raise errors[0]
        self._emit(EventKind.REWRITE_FINISHED, "rewrote", duration=round(loop.time() - started, 3))
        return self.result()

    def _emit(self, kind: EventKind, what: str, **fields: Any) -> None:
        repository = self._repository
        events = repository.client.events
        if events.wants(kind):
            model = repository.model_class.__name__
            events.emit(
                kind,
                f"{what} {model} items of {repository.table_name}: {self._read} read, {self._written} written, "
                f"{self._skipped} skipped, {self._failed} failed",
                {
                    "model": model,
                    "table": repository.table_name,
                    "read": self._read,
                    "written": self._written,
                    "skipped": self._skipped,
                    "failed": self._failed,
                    **fields,
                },
            )

    def _read_item(self, item: dict[str, Any]) -> _Loaded[M] | _Undecoded:
        """A stored item to rewrite.

        Raises:
            ItemDecodeError: It does not decode, and there is no ``on_decode_error``.
        """
        repository = self._repository
        version = repository.schema.version_field
        versioned = version is not None and bool(item.get(version.attribute))
        before = None if versioned else copy.deepcopy(item)
        try:
            return _Loaded(repository._load(item), before)
        except ItemDecodeError as error:
            if self._on_decode_error is None:
                raise
            return _Undecoded(error, item)

    async def _segment(self, index: int) -> None:
        """Rewrites a segment from its place to its end, page by page."""
        scan = self._scans[index]
        while not self._stopped.is_set():
            reserved = await self._budget.reserve(self._stopped) if self._budget is not None else 0.0
            if self._stopped.is_set():
                return
            page = await scan.page()
            if self._budget is not None:
                capacity = page.consumed_capacity
                self._budget.settle(reserved, capacity.capacity_units if capacity is not None else 0.0)
            for item in page.items:
                if self._stopped.is_set():
                    return  # the page is not done: the cursor stays before it
                self._read += 1
                await self._item(item)
            async with self._reporting:  # one report at a time: a cursor never replaces a later one
                self._places[index] = page.cursor if page.cursor is not None else _DONE
                self._emit(EventKind.REWRITE_PROGRESS, "rewriting", segment=index)
                if self._on_progress is not None:
                    await maybe_await(self._on_progress(self.result()))
            if page.cursor is None:
                return
            scan = scan.after(page.cursor)

    async def _item(self, item: _Loaded[M] | _Undecoded) -> None:
        """Rewrites one item, and counts what became of it."""
        repository = self._repository
        schema = repository.schema
        for attempt in range(1, _ATTEMPTS + 1):
            if isinstance(item, _Undecoded):
                assert self._on_decode_error is not None
                key = schema.key_values(item.item)
                condition: Condition | None = unchanged(schema, copy.deepcopy(item.item))
                changed = await maybe_await(self._on_decode_error(item.error, item.item))
                if changed is None:
                    self._failed += 1
                    table = repository.table_name
                    emit_decode_error(repository.client, item.error, table=table, operation="Scan")
                    return
                self._check_returned(changed, key, "on_decode_error")
            else:
                instance, before = item.instance, item.before
                stored = repository._stored(instance)
                assert stored is not None
                key = schema.key_values(stored)
                try:
                    changed = await maybe_await(self._transform(instance))
                except Exception as error:  # noqa: BLE001 - the application's code: on_error decides
                    await self._fail(error, instance)
                    return
                if changed is None:
                    self._skipped += 1
                    return
                self._check_returned(changed, key, "the transform")
                if before is not None:
                    current = repository._stored(changed)
                    if current and current.get(WRITE_ID_ATTRIBUTE) != before.get(WRITE_ID_ATTRIBUTE):
                        before = current  # the transform wrote or refreshed the instance itself
                condition = unchanged(schema, before) if before is not None else None
            try:
                await repository.save(changed, condition=condition)
            except Exception as error:  # noqa: BLE001 - raised by _fail() where it is not the item's
                conflict = isinstance(error, DynamoxyError) and _conflicts(error)
                if not conflict or attempt == _ATTEMPTS:
                    await self._fail(error, changed)
                    return
            else:
                self._written += 1
                return
            if attempt > 1:
                await asyncio.sleep(random.uniform(0, min(_MAX_DELAY, _BASE_DELAY * 2**attempt)))  # noqa: S311
            raw = await repository._get_raw(key)
            if raw is None or repository._not_own(raw):
                self._skipped += 1  # deleted meanwhile: it stays deleted
                return
            item = self._read_item(raw)

    def _check_returned(self, changed: Any, key: dict[str, Any], who: str) -> None:
        """Refuses a result that is not the item given: saved, it would write another item, or none."""
        repository = self._repository
        name = repository.model_class.__name__
        if repository._own(changed) is None:
            raise TypeError(f"rewrite(): {who} returned a {type(changed).__name__}, not a {name} or None")
        stored = repository._stored(changed)
        if stored is None:
            raise TypeError(
                f"rewrite(): {who} returned a new {name}, which save() would create: change and return the instance "
                "it was given (or copy.replace(instance, ...)), or bind a converted item with "
                "repository.from_item(converted)"
            )
        identity = repository.schema._key_identity
        if identity(stored) != identity(key):
            raise ValueError(f"rewrite(): {who} returned another {name} than the one it was given")

    async def _fail(self, error: Exception, instance: M) -> None:
        """Counts an item that could not be rewritten, or raises ``error`` to end the rewrite."""
        if self._on_error is None or not _of_one_item(error):
            raise error
        self._failed += 1
        repository = self._repository
        kind = EventKind.ITEM_REWRITE_FAILED
        events = repository.client.events
        if events.wants(kind):
            model = repository.model_class.__name__
            events.emit(
                kind,
                f"rewrite of {repository.table_name} could not rewrite a {model}: {type(error).__name__}",
                {"model": model, "table": repository.table_name, "error": type(error).__name__},
            )
        await maybe_await(self._on_error(error, instance))
