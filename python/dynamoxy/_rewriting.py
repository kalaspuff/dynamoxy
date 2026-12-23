"""Rewriting the stored items of a model: the scan, writes and cursor of :meth:`dynamoxy.Repository.rewrite`.

Each segment of a parallel scan reads a page and rewrites its items one after the other, each with
``save()``, before it reads the next page. A segment's place in the cursor moves on once every item
of a page was handled, so a run that ends anywhere continues from the last cursor it reported
without missing an item; the items of the pages in progress are handled again.

An item is written only while it is the item that was read: its attributes are compared (see
:func:`unchanged`), and its version when it has one. When it is not, it is read again and given to the
transform again.
"""

from __future__ import annotations

import asyncio
import copy
import json
import math
import random
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import maybe_await, stored_identity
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
    from collections.abc import Awaitable, Callable, Generator, Mapping

    from dynamoxy.query import Scan
    from dynamoxy.repository import Repository
    from dynamoxy.schema import ModelSchema

__all__ = [
    "APPLIED_WRITES",
    "ATTEMPTS",
    "MAX_SEGMENTS",
    "ReadBudget",
    "Rewrite",
    "conflict_delay",
    "conflicts",
    "decode_rewrite_cursor",
    "encode_rewrite_cursor",
    "sending",
    "unchanged",
]

#: The most segments of a rewrite: they run at once, and its cursor holds a place in each.
MAX_SEGMENTS = 256

#: The most attributes compared to tell that an item is unchanged. DynamoDB takes
#: 300 operators in an expression: two for each attribute, and those ``save()`` adds itself.
MAX_COMPARED = 100

#: Times an item that other writers keep changing is written, each time from the item as stored
#: then, and the bounds of the random delay between them.
ATTEMPTS = 8
_BASE_DELAY = 0.005
_MAX_DELAY = 0.2

#: How often a segment that waits for read capacity looks again at most, in seconds.
_MIN_WAIT = 0.01

#: The most read units that a page of a scan costs (1 MB, eventually consistent), and an item (400 KB).
_PAGE_UNITS = 128
_ITEM_UNITS = 50


def unchanged(schema: ModelSchema, stored: Mapping[str, Any]) -> Condition:
    """The condition that an item is still ``stored``.

    It compares the write id (which every model write changes), the attributes of the model's
    fields, also the missing ones, and the other attributes ``stored`` has: the first
    :data:`MAX_COMPARED` of them, in this order. What it cannot see is an attribute no field
    declares that was added since by a write that left the write id: one that is not a model's, or
    any on a model with ``write_ids=False``. A version is one of the fields, and not enough by itself:
    applications that are not dynamoxy's do not change it.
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

    What a page costs is known only once it was read, and the pages before it do not tell: each
    request reserves the most a page can cost (``page_cost``) until its answer says what it did.
    When that does not fit, a request may still start while no other is in flight and something is
    left, so that a rate below a page's cost makes progress: what it overspends is earned back
    before the next. No second takes more than ``rate`` and the rest of one page.
    """

    def __init__(self, rate: float, page_cost: float) -> None:
        self._rate = rate
        self._page_cost = page_cost
        self._available = rate  # earned and not spent: below 0 after a page that overspent
        self._in_flight = 0
        self._spent: deque[tuple[float, float]] = deque()  # when, and how much, in the last second
        self._updated = asyncio.get_running_loop().time()
        self._turn = asyncio.Lock()  # the segments start in the order they ask

    def _wait(self) -> float:
        """The seconds until the next request may start, or until it is worth looking again (0: now)."""
        now = asyncio.get_running_loop().time()
        self._available = min(self._rate, self._available + (now - self._updated) * self._rate)
        self._updated = now
        while self._spent and self._spent[0][0] <= now - 1:
            self._spent.popleft()
        left = min(self._available, self._rate - sum(units for _, units in self._spent))
        if left >= (self._in_flight + 1) * self._page_cost or (left > 0 and not self._in_flight):
            return 0.0
        return max(-self._available / self._rate, _MIN_WAIT)

    async def reserve(self, stopped: asyncio.Event) -> None:
        """Waits until a request may start, or ``stopped``."""
        async with self._turn:
            while (delay := self._wait()) and not stopped.is_set():
                try:
                    async with asyncio.timeout(delay):
                        await stopped.wait()
                except TimeoutError:
                    pass
            self._in_flight += 1

    def settle(self, consumed: float) -> None:
        """Replaces a reservation with what its request consumed."""
        self._in_flight -= 1
        self._available -= consumed
        self._spent.append((asyncio.get_running_loop().time(), consumed))


# ---- the rewrite ----------------------------------------------------------------------------

#: The instances whose puts were applied, added by the repository before their ``after_save`` hooks
#: run: a rewrite tells by it that an item was written although its ``save()`` raised.
APPLIED_PUTS: ContextVar[list[Any] | None] = ContextVar("dynamoxy_applied_puts", default=None)


#: The items (table and key) that were written, added as soon as each write was applied. ``patch()`` tells by it
#: that an error came after its write (an ``after_update`` hook's, an ``update()`` override's), and
#: ``rewrite()`` that its function wrote the item itself.
APPLIED_WRITES: ContextVar[list[Any] | None] = ContextVar("dynamoxy_applied_writes", default=None)


@contextmanager
def sending() -> Generator[None]:
    """While a write is sent, the writes that middleware makes are not the caller's own."""
    token = APPLIED_WRITES.set(None)
    try:
        yield
    finally:
        APPLIED_WRITES.reset(token)


class _Loaded[M]:
    """An item that was read, and a copy of it as stored.

    What a write is compared with is copied before the application's code (validators, ``after_load``
    hooks, the transform) runs.
    ``refused`` is what an ``after_load`` hook raised.
    """

    __slots__ = ("before", "instance", "refused")

    def __init__(self, instance: M, before: dict[str, Any], refused: Exception | None = None) -> None:
        self.instance = instance
        self.before = before
        self.refused = refused


class _Undecoded:
    """A stored item (as it was before a validator saw it) that does not decode, and its error."""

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
    if not isinstance(error, DynamoxyError) or conflicts(error):
        return True
    return isinstance(
        error,
        (ValidationError, ConditionalCheckFailedError, ItemNotFoundError, ItemCollectionSizeLimitExceededError),
    )


def conflict_delay(attempt: int) -> float:
    """The seconds to wait before an item that other writers changed is written again, at random."""
    return random.uniform(0, min(_MAX_DELAY, _BASE_DELAY * 2**attempt))  # noqa: S311


def conflicts(error: DynamoxyError) -> bool:
    """Whether a write failed because of another write of the item: reading the item again helps."""
    if isinstance(error, TransactionCanceledError):
        codes = {reason.code for reason in cancellation_reasons(error)}
        return "TransactionConflict" in codes and codes <= {"TransactionConflict", "ConditionalCheckFailed", "None"}
    return isinstance(error, (ConditionalCheckFailedError, TransactionConflictError)) and not isinstance(
        error, (UniqueConstraintError, ItemAlreadyExistsError)
    )


def _same_key(schema: ModelSchema, stored: Mapping[str, Any], instance: Any) -> bool:
    """Whether the values of ``instance``, converted from ``stored``, still give the key of that item.

    As :meth:`ModelSchema.addresses`, for an item whose other attributes do not decode: a key
    stored in a form its codec reads but does not write is the same key.
    """
    rendered = schema.key_of(instance)
    for spec in schema._key_specs:
        wanted = stored_identity(rendered.get(spec.attribute))
        if stored_identity(stored.get(spec.attribute)) == wanted:
            continue
        template = spec.template
        names = template.fields if template is not None else (spec.name,)
        attributes = [schema.fields[name].attribute for name in names]
        try:
            values = schema.decode_values({name: stored[name] for name in attributes if name in stored})
            value = template.render(values, schema.codecs) if template is not None else values[spec.name]
            if stored_identity(spec.codec.encode(value)) != wanted:
                return False
        except (KeyError, ValueError, TypeError, ArithmeticError, DynamoxyError):
            return False
    return True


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
        self._budget: ReadBudget | None = None
        if max_read_units is not None and math.isfinite(max_read_units):
            page_cost = min(_PAGE_UNITS, page_size * _ITEM_UNITS) * (2 if consistent else 1)
            self._budget = ReadBudget(max_read_units, page_cost)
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
        # Before the model sees it: its validators and hooks may change nested values in place.
        before = copy.deepcopy(item)
        try:
            instance = repository._decode_own(item)
            try:
                repository._run_after_load(instance)
            except ItemDecodeError:
                raise
            except Exception as error:  # noqa: BLE001 - the application's code: on_error decides
                return _Loaded(instance, before, error)
        except ItemDecodeError as error:
            if self._on_decode_error is None:
                raise
            return _Undecoded(error, before)
        return _Loaded(instance, before)

    async def _segment(self, index: int) -> None:
        """Rewrites a segment from its place to its end, page by page."""
        scan = self._scans[index]
        while not self._stopped.is_set():
            if self._budget is not None:
                await self._budget.reserve(self._stopped)
            if self._stopped.is_set():
                return
            page = await scan.page()
            if self._budget is not None:
                capacity = page.consumed_capacity
                self._budget.settle(capacity.capacity_units if capacity is not None else 0.0)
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
        for attempt in range(1, ATTEMPTS + 1):
            if isinstance(item, _Undecoded):
                assert self._on_decode_error is not None
                key = schema.key_values(item.item)
                condition = unchanged(schema, item.item)
                changed = await maybe_await(self._on_decode_error(item.error, copy.deepcopy(item.item)))
                if changed is None:
                    self._failed += 1
                    table = repository.table_name
                    emit_decode_error(repository.client, item.error, table=table, operation="Scan")
                    return
                self._check_returned(changed, key, "on_decode_error")
                if not _same_key(schema, item.item, changed):
                    # Its save() cannot tell: the instance was made from the converted item.
                    name = repository.model_class.__name__
                    refused = ValueError(
                        f"rewrite(): on_decode_error changed a value that the key of this {name} is made from, and "
                        "DynamoDB cannot change keys: create the item with its new key and delete the old one"
                    )
                    await self._fail(refused, changed)
                    return
            else:
                instance, before = item.instance, item.before
                if item.refused is not None:
                    await self._fail(item.refused, instance)
                    return
                stored = repository._stored(instance)
                assert stored is not None
                key = schema.key_values(stored)
                writes: list[Any] = []
                reset = APPLIED_WRITES.set(writes)
                try:
                    changed = await maybe_await(self._transform(instance))
                except Exception as error:  # noqa: BLE001 - the application's code: on_error decides
                    await self._fail(error, instance)
                    return
                finally:
                    APPLIED_WRITES.reset(reset)
                if changed is None:
                    self._skipped += 1
                    return
                self._check_returned(changed, key, "the transform")
                current = repository._stored(changed)
                version = schema.version_field
                tells = (WRITE_ID_ATTRIBUTE,) if version is None else (WRITE_ID_ATTRIBUTE, version.attribute)
                wrote = (repository.table_name, stored_identity(key)) in writes
                if wrote and current is stored:  # not by the instance: that one holds the item it wrote
                    # Given the item again, the transform would write it again.
                    name = repository.model_class.__name__
                    refused = ValueError(
                        f"rewrite(): the transform wrote the item of the {name} it returned, by its key or another "
                        "instance: return None to leave it at that, or change the instance and return it"
                    )
                    await self._fail(refused, changed)
                    return
                if current and (wrote or any(current.get(name) != before.get(name) for name in tells)):
                    condition = unchanged(schema, current)  # the transform wrote or refreshed the instance itself
                else:
                    condition = unchanged(schema, before)
            failure = await self._save(changed, condition)
            if failure is None:
                return
            if attempt > 1:
                await asyncio.sleep(conflict_delay(attempt))
            raw = await repository._get_raw(key)
            if raw is None or repository._not_own(raw):
                self._skipped += 1  # deleted meanwhile: it stays deleted
                return
            if attempt == ATTEMPTS:
                await self._fail(failure, changed)
                return
            item = self._read_item(raw)

    async def _save(self, instance: M, condition: Condition) -> DynamoxyError | None:
        """Writes an item and counts it: ``None``, or the conflict with another write of the item."""
        applied: list[Any] = []
        token = APPLIED_PUTS.set(applied)
        try:
            await self._repository.save(instance, condition=condition)
        except Exception as error:  # noqa: BLE001 - raised by _fail() where it is not the item's
            written = any(one is instance for one in applied)  # what failed came after: an after_save hook
            if not written and isinstance(error, DynamoxyError) and conflicts(error):
                return error
            await self._fail(error, instance, written=written)
        else:
            self._written += 1
        finally:
            APPLIED_PUTS.reset(token)
        return None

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

    async def _fail(self, error: Exception, instance: M, *, written: bool = False) -> None:
        """Counts an item whose rewrite raised, or raises ``error`` to end the rewrite."""
        if written:
            self._written += 1
        if self._on_error is None or not _of_one_item(error):
            raise error
        if not written:
            self._failed += 1
        repository = self._repository
        kind = EventKind.ITEM_REWRITE_FAILED
        events = repository.client.events
        if events.wants(kind):
            model = repository.model_class.__name__
            events.emit(
                kind,
                f"rewrite of {repository.table_name} "
                + (f"wrote a {model}, and then failed" if written else f"could not rewrite a {model}")
                + f": {type(error).__name__}",
                {"model": model, "table": repository.table_name, "error": type(error).__name__, "written": written},
            )
        await maybe_await(self._on_error(error, instance))
