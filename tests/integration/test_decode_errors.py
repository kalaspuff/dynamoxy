"""Reads that go on past stored items that do not decode (``on_decode_error``, issue #194).

A handler is given each such item once; pages, limits and cursors stay right around it: an item is
returned, given to the handler, or left to the page that continues from the cursor.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from typing import Annotated, Any

import pytest
from pydantic import BaseModel, Field, field_validator

import dynamoxy
from dynamoxy import (
    Attr,
    Document,
    GlobalIndex,
    Model,
    PartitionKey,
    Projection,
    PydanticModel,
    field,
    partition_key,
    sort_key,
    testing,
)
from tests.conftest import ClientFactory
from tests.models import Customer, Order

COUNT = 12
#: At a page boundary, two in a row, and the last item.
BAD = frozenset({0, 3, 4, 7, 11})
GOOD = [seq for seq in range(COUNT) if seq not in BAD]


class Reports:
    """A handler that records what it is given."""

    def __init__(self) -> None:
        self.calls: list[tuple[dynamoxy.ItemDecodeError, dict[str, Any]]] = []

    def __call__(self, error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        self.calls.append((error, item))

    async def later(self, error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        self.calls.append((error, item))

    @property
    def seqs(self) -> list[int]:
        return [int(item["seq"]) for _, item in self.calls]


class Log(Model, table="decode-errors-log"):
    """Events without indexes on ``kind``, so another writer can store any type in it."""

    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    kind: Attr[str]
    payload: Attr[dict[str, Any]] = field(default_factory=dict)


async def store(repository: dynamoxy.Repository[Log], *, stream: str = "s") -> None:
    for seq in range(COUNT):
        # `kind` is a string: a list of a private value does not decode.
        kind: Any = ["secret-value"] if seq in BAD else ("even" if seq % 2 == 0 else "odd")
        await repository.table.put({"stream": stream, "seq": seq, "kind": kind, "payload": {}})


@pytest.fixture
async def logs(client: dynamoxy.Client) -> dynamoxy.Repository[Log]:
    await client.create_tables(Log)
    repository = client.model(Log)
    await store(repository)
    return repository


def query_of(logs: dynamoxy.Repository[Log]) -> dynamoxy.Query[Log]:
    return logs.query(Log.stream.eq("s"))


async def test_without_a_handler_the_first_item_that_does_not_decode_raises(logs: dynamoxy.Repository[Log]) -> None:
    with testing.capture_events(logs.client, "item.*") as events:
        for read in (query_of(logs).all, logs.scan().all, logs.scan().segments(3).all):
            with pytest.raises(dynamoxy.ItemDecodeError, match="kind: cannot decode"):
                await read()
        with pytest.raises(dynamoxy.ItemDecodeError):
            await logs.batch_get([logs.key(Log.stream.eq("s"), Log.seq.eq(seq)) for seq in range(COUNT)])
    assert events == []


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize("page_size", [1, 2, 3, 5, None])
async def test_the_other_items_are_returned_and_each_bad_one_is_reported_once(
    logs: dynamoxy.Repository[Log], page_size: int | None, prefetch: int
) -> None:
    for handler in ("__call__", "later"):
        for base in (query_of(logs), logs.scan()):
            reports = Reports()
            reader = base.on_decode_error(getattr(reports, handler))
            reader = reader.page_size(page_size) if page_size is not None else reader
            reader = reader.prefetch(prefetch) if prefetch else reader
            found = [log.seq for log in await reader.all()]
            # Scans read items in no particular order (MiniStack's keep none within a partition).
            assert (found if isinstance(reader, dynamoxy.Query) else sorted(found)) == GOOD
            assert sorted(reports.seqs) == sorted(BAD)
    error, item = min(reports.calls, key=lambda call: call[1]["seq"])
    assert error.key == {"stream": "s", "seq": 0}
    assert error.model is Log
    assert [problem.path for problem in error.errors] == ["kind"]
    assert item == {"stream": "s", "seq": 0, "kind": ["secret-value"], "payload": {}}


async def test_items_left_out_emit_an_event_without_their_values(
    client_factory: ClientFactory, caplog: pytest.LogCaptureFixture
) -> None:
    client = client_factory()
    await client.create_tables(Log)
    logs = client.model(Log)
    await store(logs)
    keys = [logs.key(Log.stream.eq("s"), Log.seq.eq(seq)) for seq in range(COUNT)]
    with testing.capture_events(client, "item.decode_failed") as events, caplog.at_level(logging.DEBUG, "dynamoxy"):
        await query_of(logs).on_decode_error(Reports()).all()
        await logs.scan().segments(2).on_decode_error(Reports()).all()
        await logs.batch_get(keys, on_decode_error=Reports())
    assert [event.fields["operation"] for event in events] == ["Query"] * 5 + ["Scan"] * 5 + ["BatchGetItem"] * 5
    assert {event.level for event in events} == {"warning"}
    assert all(
        {**event.fields, "operation": ""}
        == {"operation": "", "table": logs.table_name, "model": "Log", "fields": "kind"}
        for event in events
    )
    records = [record.getMessage() for record in caplog.records if record.name == "dynamoxy.item"]
    assert len(records) == 15
    assert "secret-value" not in caplog.text


@pytest.mark.parametrize("prefetch", [0, 1, 3])
@pytest.mark.parametrize("page_size", [None, 1, 2, 4])
async def test_a_limit_counts_the_items_returned_and_its_cursor_skips_nothing(
    logs: dynamoxy.Repository[Log], page_size: int | None, prefetch: int
) -> None:
    for limit in range(1, len(GOOD) + 2):
        reports = Reports()
        reader = query_of(logs).on_decode_error(reports)
        reader = reader.page_size(page_size) if page_size is not None else reader
        reader = reader.prefetch(prefetch) if prefetch else reader
        pages = [page async for page in reader.limit(limit).pages()]
        seen = [log.seq for page in pages for log in page.items]
        assert seen == GOOD[:limit]
        # What is not handled yet is after the cursor, and nothing else is.
        first = list(reports.seqs)
        assert first == sorted(seq for seq in BAD if seq < seen[-1] or limit > len(GOOD))
        rest = [log.seq for log in await reader.after(pages[-1].cursor).all()] if pages[-1].cursor else []
        assert seen + rest == GOOD
        assert reports.seqs == sorted(BAD)


async def test_reading_page_by_page_continues_from_each_cursor(logs: dynamoxy.Repository[Log]) -> None:
    for size in (1, 2, 3, 5):
        for reader in (query_of(logs).limit(size), query_of(logs).page_size(size), logs.scan().limit(size)):
            reports = Reports()
            seen: list[int] = []
            cursor: str | None = None
            while True:
                page = await reader.on_decode_error(reports).after(cursor).page()
                seen += [log.seq for log in page.items]
                cursor = page.cursor
                if cursor is None:
                    break
            assert sorted(seen) == GOOD
            assert sorted(reports.seqs) == sorted(BAD)


async def test_first_and_one_pass_over_items_that_do_not_decode(logs: dynamoxy.Repository[Log]) -> None:
    reports = Reports()
    found = await query_of(logs).on_decode_error(reports).first()
    assert found is not None
    assert (found.seq, reports.seqs) == (GOOD[0], [0])
    last = await query_of(logs).descending().on_decode_error(Reports()).first()
    assert last is not None
    assert last.seq == GOOD[-1]
    assert await query_of(logs).where(Log.seq.between(3, 4)).on_decode_error(Reports()).first() is None
    only = await query_of(logs).where(Log.seq.between(3, 5)).on_decode_error(Reports()).one()
    assert only.seq == 5
    segmented = await logs.scan().segments(4).on_decode_error(Reports()).first()
    assert segmented is not None
    assert segmented.seq in GOOD


async def test_count_and_exists_decode_nothing(logs: dynamoxy.Repository[Log]) -> None:
    reports = Reports()
    for reader in (query_of(logs), logs.scan(), logs.scan().segments(3)):
        assert await reader.on_decode_error(reports).count() == COUNT
        assert await reader.on_decode_error(reports).exists()
    assert await query_of(logs).where(Log.seq == 0).on_decode_error(reports).exists()
    assert reports.calls == []


async def test_filters_and_projections_keep_the_handler(logs: dynamoxy.Repository[Log]) -> None:
    reports = Reports()
    even = query_of(logs).on_decode_error(reports).filter(Log.kind == "even")
    assert [log.seq for log in await even.all()] == [2, 6, 8, 10]
    assert reports.calls == [], "the filter left them out"
    partial = await query_of(logs).on_decode_error(reports).project(Log.kind, as_model=True).all()
    assert [log.seq for log in partial] == GOOD
    assert reports.seqs == sorted(BAD)
    assert reports.calls[0][1] == {"stream": "s", "seq": 0, "kind": ["secret-value"]}
    # Dicts keep the stored value of what does not decode, as before.
    assert len(await query_of(logs).on_decode_error(reports).project(Log.kind).all()) == COUNT
    assert len(await logs.table.scan().on_decode_error(reports).all()) == COUNT
    assert len(reports.calls) == len(BAD)


@pytest.fixture
async def partitions(client: dynamoxy.Client) -> dynamoxy.Repository[Log]:
    """Eight partitions, so that the segments of a scan each hold some."""
    await client.create_tables(Log)
    repository = client.model(Log)
    for stream in range(8):
        await store(repository, stream=f"s{stream}")
    return repository


def keys_of(items: list[Any]) -> list[tuple[str, int]]:
    return sorted((item.stream, item.seq) for item in items)


async def test_parallel_segments_report_each_item_once(partitions: dynamoxy.Repository[Log]) -> None:
    good = sorted((f"s{stream}", seq) for stream in range(8) for seq in GOOD)
    bad = sorted((f"s{stream}", seq) for stream in range(8) for seq in BAD)
    for handler in ("__call__", "later"):
        reports = Reports()
        scan = partitions.scan().page_size(5).segments(4).on_decode_error(getattr(reports, handler))
        assert keys_of(await scan.all()) == good
        assert sorted((item["stream"], item["seq"]) for _, item in reports.calls) == bad
    # One segment at a time, from its cursors.
    reports, seen = Reports(), []
    for index in range(4):
        cursor: str | None = None
        while True:
            reader = partitions.scan().segment(index, 4).limit(3).on_decode_error(reports)
            pages = [page async for page in reader.after(cursor).pages()]
            seen += [item for page in pages for item in page.items]
            cursor = pages[-1].cursor
            if cursor is None:
                break
    assert keys_of(seen) == good
    assert sorted((item["stream"], item["seq"]) for _, item in reports.calls) == bad


async def test_a_parallel_scan_returns_its_limit_despite_items_left_out(partitions: dynamoxy.Repository[Log]) -> None:
    total = 8 * len(GOOD)
    for limit in (1, 5, total - 1, total, total + 1):
        started: list[Any] = []
        finished: list[Any] = []

        async def slow(
            error: dynamoxy.ItemDecodeError,
            item: dict[str, Any],
            started: list[Any] = started,
            finished: list[Any] = finished,
        ) -> None:
            started.append(error.key)
            await asyncio.sleep(0.001)
            finished.append(error.key)

        items = await partitions.scan().page_size(4).segments(4).on_decode_error(slow).limit(limit).all()
        assert len(set(keys_of(items))) == len(items) == min(limit, total)
        assert started == finished, "reaching the limit cancels no handler"


async def test_a_handler_that_raises_ends_the_read(logs: dynamoxy.Repository[Log]) -> None:
    class StopError(Exception):
        pass

    def stop(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        if item["seq"] == 7:
            raise StopError

    async def stop_later(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        stop(error, item)

    handler: Callable[..., Any]
    for handler in (stop, stop_later):
        for prefetch in (False, True):
            reader = query_of(logs).page_size(3).on_decode_error(handler)
            reader = reader.prefetch() if prefetch else reader
            seen: list[int] = []
            cursor: str | None = None
            with pytest.raises(StopError) as caught:  # noqa: PT012 - the pages before the failure are checked
                async for page in reader.pages():
                    seen += [log.seq for log in page.items]
                    cursor = page.cursor
            assert caught.value.__context__ is None, "it is not an error of the decode error"
            assert seen == [1, 2, 5]
            # The last page returned leads to the one that failed.
            reports = Reports()
            rest = await query_of(logs).on_decode_error(reports).after(cursor).all()
            assert seen + [log.seq for log in rest] == GOOD
            assert reports.seqs == [7, 11]
        with pytest.raises(StopError):
            await logs.scan().segments(3).on_decode_error(handler).all()
        with pytest.raises(StopError):
            await logs.batch_get([Log.key(Log.stream.eq("s"), Log.seq.eq(7))], on_decode_error=handler)


@pytest.mark.parametrize("kind", ["query", "prefetch", "segments", "batch_get"])
async def test_a_cancelled_handler_ends_the_read(logs: dynamoxy.Repository[Log], kind: str) -> None:
    entered, ended = asyncio.Event(), asyncio.Event()

    async def hang(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        entered.set()
        try:
            await asyncio.sleep(3600)
        finally:
            ended.set()

    async def read() -> object:
        if kind == "batch_get":
            return await logs.batch_get([Log.key(Log.stream.eq("s"), Log.seq.eq(0))], on_decode_error=hang)
        reader: Any = logs.scan().segments(2) if kind == "segments" else query_of(logs).page_size(2)
        reader = reader.prefetch(2) if kind == "prefetch" else reader
        return await reader.on_decode_error(hang).all()

    before = asyncio.all_tasks()
    task = asyncio.create_task(read())
    async with asyncio.timeout(30):
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert ended.is_set()
    assert {other for other in asyncio.all_tasks() - before if "dynamoxy" in repr(other.get_coro())} == set()
    assert len(await query_of(logs).on_decode_error(Reports()).all()) == len(GOOD)


async def test_a_handler_that_raises_a_cancellation_is_not_swallowed(logs: dynamoxy.Repository[Log]) -> None:
    def cancelled(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        raise asyncio.CancelledError

    async with asyncio.timeout(30):
        for reader in (query_of(logs), query_of(logs).prefetch(), logs.scan().segments(3)):
            with pytest.raises(asyncio.CancelledError):
                await reader.on_decode_error(cancelled).all()


async def test_leaving_a_read_early_closes_it(logs: dynamoxy.Repository[Log]) -> None:
    reports = Reports()
    async with contextlib.aclosing(aiter(query_of(logs).page_size(2).on_decode_error(reports))) as items:
        async for log in items:
            assert log.seq == GOOD[0]
            break
    assert reports.seqs == [0]


async def test_batch_get_returns_the_others_in_the_order_of_the_keys(logs: dynamoxy.Repository[Log]) -> None:
    order = [5, 3, 0, 1, 3, 99, 5, 11]  # repeated, missing and bad ones
    keys = [(Log.stream.eq("s"), Log.seq.eq(seq)) for seq in order]
    for consistent in (False, True):
        reports = Reports()
        found = await logs.batch_get(keys, consistent=consistent, on_decode_error=reports)
        assert [log.seq for log in found] == [5, 1, 5]
        assert reports.seqs == [3, 0, 11], "once each"
    reports = Reports()
    assert [log.seq for log in await Log.batch_get(logs.client, keys, on_decode_error=reports.later)] == [5, 1, 5]
    assert reports.seqs == [3, 0, 11]
    with dynamoxy.use(logs.client):
        assert len(await Log.batch_get(keys, on_decode_error=Reports())) == 3


class Line(Document):
    qty: Attr[int]
    sku: Attr[str] = field(attribute_name="s")


class PydanticLine(BaseModel):
    qty: int
    sku: str = "a"


class Basket(Model, table="decode-errors-baskets"):
    basket_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="")
    first: Attr[Line | None] = field(default=None)
    lines: Attr[list[Line]] = field(default_factory=list)
    by_name: Attr[dict[str, Line]] = field(default_factory=dict)


class PydanticBasket(PydanticModel, table="decode-errors-pydantic-baskets"):
    basket_id: Annotated[str, PartitionKey()]
    note: str = ""
    first: PydanticLine | None = None
    lines: list[PydanticLine] = Field(default_factory=list)
    by_name: dict[str, PydanticLine] = Field(default_factory=dict)


@pytest.mark.parametrize("model", [Basket, PydanticBasket])
async def test_a_bad_value_inside_a_document_names_the_item_and_the_way_to_it(
    client: dynamoxy.Client, model: type[Any]
) -> None:
    await client.create_tables(model)
    baskets = client.model(model)
    good, bad = {"qty": 1, "s": "a"}, {"qty": "many", "s": "a"}
    cases: dict[str, dict[str, Any]] = {
        "first.qty": {"first": bad},
        "lines[1].qty": {"lines": [good, bad]},
        "by_name": {"by_name": {"x": good, "y": bad}},
    }
    for path, attributes in cases.items():
        await baskets.table.put({"basket_id": "b1", "note": "n", **attributes})
        for read in (
            lambda: baskets.get(model.basket_id.eq("b1")),
            lambda: baskets.query(model.basket_id.eq("b1")).all(),
            lambda: baskets.update(model.basket_id.eq("b1"), model.note.set("read back")),
        ):
            with pytest.raises(dynamoxy.ItemDecodeError) as caught:
                await read()
            error = caught.value
            assert (error.model, error.key) == (model, {"basket_id": "b1"})
            assert [problem.path[: len(path)] for problem in error.errors] == [path]
            assert "many" not in str(error)


async def test_a_handler_must_be_callable(logs: dynamoxy.Repository[Log]) -> None:
    with pytest.raises(TypeError, match="on_decode_error takes a function"):
        query_of(logs).on_decode_error("collect")  # type: ignore[arg-type]
    with (
        testing.capture_events(logs.client, "operation.*") as events,
        pytest.raises(TypeError, match="on_decode_error takes a function"),
    ):
        await logs.batch_get([], on_decode_error="collect")  # type: ignore[arg-type]
    assert events == []


async def test_collections_report_the_items_of_each_model(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer, Order)
    await client.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    table = client.table("app")
    for number in range(4):
        await table.put({"pk": "CUSTOMER#c1", "sk": f"ORDER#o{number}", "_type": "Order", "customer_id": "c1"})
    await table.put({"pk": "CUSTOMER#c2", "sk": "PROFILE", "_type": "Customer", "customer_id": "c2", "name": 3})
    shop = client.collection(Customer, Order)
    calls: list[tuple[Any, Any]] = []

    def report(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        calls.append((error.model, item["sk"]))

    found = await shop.query(Order.customer_id.eq("c1")).page_size(2).on_decode_error(report).all()
    assert [type(item) for item in found] == [Customer]
    assert calls == [(Order, f"ORDER#o{number}") for number in range(4)]
    calls.clear()
    for scan in (shop.scan(), shop.scan().segments(2)):
        assert len(await scan.on_decode_error(report).all()) == 1
    assert sorted(sk for _, sk in calls) == sorted([*(f"ORDER#o{number}" for number in range(4)), "PROFILE"] * 2)
    assert {model for model, _ in calls} == {Customer, Order}
    with pytest.raises(dynamoxy.ItemDecodeError):
        await shop.query(Order.customer_id.eq("c1")).all()


class Profile(PydanticModel, table="decode-errors-profiles"):
    """Refuses stored values in a validator, whose error may quote them."""

    profile_id: Annotated[str, PartitionKey()]
    code: str

    @field_validator("code")
    @classmethod
    def known(cls, value: str) -> str:
        if value.startswith("old-"):
            raise ValueError(f"unknown code {value}")
        return value


class Shelf(Model, table="decode-errors-shelves"):
    """A keys-only index, whose reads are hydrated; an ``after_load`` hook that runs per item read."""

    shelf_id: Attr[str] = partition_key()
    room: Attr[str]
    slot: Attr[int]
    books: Attr[int]

    by_room = GlobalIndex(partition_key="room", sort_key="slot", projection=Projection.keys_only())


async def test_pydantic_validators_are_reported_without_their_values_in_the_event(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.table.put({"profile_id": "p1", "code": "old-secret"})
    await profiles.table.put({"profile_id": "p2", "code": "new"})
    keys: list[Any] = []
    with testing.capture_events(client, "item.*") as events:
        found = await profiles.scan().on_decode_error(lambda error, item: keys.append(error.key)).all()
    assert [profile.profile_id for profile in found] == ["p2"]
    assert keys == [{"profile_id": "p1"}]
    assert "secret" not in repr(events)


async def test_hydrated_reads_report_the_full_items_and_continue_in_the_index(client: dynamoxy.Client) -> None:
    await client.create_tables(Shelf)
    shelves = client.model(Shelf)
    for slot in range(9):
        await shelves.table.put(
            {"shelf_id": f"s{slot}", "room": "r", "slot": slot, "books": "many" if slot % 3 == 0 else slot}
        )
    loaded: list[int] = []
    client.hook("after_load", Shelf)(lambda shelf, context: loaded.append(shelf.slot))
    items: list[dict[str, Any]] = []
    reader = shelves.query(Shelf.room.eq("r"), index=Shelf.by_room).hydrate()
    reader = reader.on_decode_error(lambda error, item: items.append(item))
    page = await anext(aiter(reader.limit(3).pages()))
    first = [shelf.slot for shelf in page.items]
    rest = [shelf.slot async for shelf in reader.after(page.cursor)]
    assert first + rest == [1, 2, 4, 5, 7, 8]
    assert loaded == first + rest, "hooks run once per item returned"
    assert [item["slot"] for item in items] == [0, 3, 6]
    assert items[0] == {"shelf_id": "s0", "room": "r", "slot": 0, "books": "many"}


async def test_unprocessed_keys_raise_before_any_item_is_reported() -> None:
    retry = dynamoxy.RetryPolicy(max_attempts=1, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0)
    async with testing.memory_client(tables=[Log], retry=retry, batch_max_rounds=1) as client:
        logs = client.model(Log)
        await store(logs)
        keys = [Log.key(Log.stream.eq("s"), Log.seq.eq(seq)) for seq in range(COUNT)]
        reports = Reports()
        testing.inject_fault(client, operation="BatchGetItem", unprocessed=True)
        with testing.capture_events(client, "item.*") as events:
            with pytest.raises(dynamoxy.UnprocessedItemsError):
                await logs.batch_get(keys, on_decode_error=reports)
            assert (reports.calls, events) == ([], [])
            # The same call again: every item is returned or reported, once.
            found = await logs.batch_get(keys, on_decode_error=reports)
        assert [log.seq for log in found] == GOOD
        assert reports.seqs == sorted(BAD)
