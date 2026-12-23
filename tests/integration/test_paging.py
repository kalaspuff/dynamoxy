"""Following cursors returns every item once: filtered, projected, hydrated reads, and those checked on the client."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, GlobalIndex, Model, Projection, SortKeyPrefix, field, partition_key, sort_key, testing


class Row(Model, table="paging-rows", entity=SortKeyPrefix("row#")):
    book: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    shelf: Attr[str] = field(default="s")
    rare: Attr[bool] = field(default=False)
    text: Attr[str] = field(default="")

    by_shelf = GlobalIndex(partition_key=shelf, projection=Projection.keys_only())


ROWS = 60
RARE = {f"row#{number:03}" for number in range(ROWS) if number % 13 == 12 or number > 50}

type Rows = dynamoxy.Repository[Row]


async def rows_of(client: dynamoxy.Client) -> Rows:
    await client.create_tables(Row)
    rows = client.model(Row)
    await rows.batch_put(
        [Row(book="b", sk=f"row#{number:03}", rare=f"row#{number:03}" in RARE, text="x") for number in range(ROWS)]
    )
    # Another entity's rows in the partition, before and after the model's.
    others = [{"book": "b", "sk": f"{side}#{number}", "shelf": "s"} for side in ("a", "z") for number in range(9)]
    await client.table("paging-rows").batch_write(puts=others)
    return rows


READS: dict[str, tuple[Callable[[Rows], Any], bool]] = {
    # The read, and whether it returns the rare rows only.
    "query": (lambda rows: rows.query(Row.book.eq("b")), False),
    "query descending": (lambda rows: rows.query(Row.book.eq("b")).descending(), False),
    "query filtered": (lambda rows: rows.query(Row.book.eq("b")).filter(Row.rare == True), True),  # noqa: E712
    "query checked": (lambda rows: rows.query(Row.book.eq("b")).where(Row.sk >= "a#5"), False),
    "query checked and projected": (
        lambda rows: rows.query(Row.book.eq("b")).where(Row.sk >= "a#5").project(Row.text, Row.sk),
        False,
    ),
    "query as model": (lambda rows: rows.query(Row.book.eq("b")).project(Row.sk, as_model=True), False),
    "scan": (lambda rows: rows.scan(), False),
    "scan filtered": (lambda rows: rows.scan().filter(Row.rare == True), True),  # noqa: E712
    "index hydrated": (lambda rows: rows.query(Row.shelf.eq("s"), index=Row.by_shelf).hydrate(), False),
    "index projected": (lambda rows: rows.query(Row.shelf.eq("s"), index=Row.by_shelf).project("sk"), False),
    "dicts filtered": (lambda rows: rows.table.query(F("book") == "b").filter(F("rare") == True), True),  # noqa: E712
    "dicts projected": (
        lambda rows: rows.table.scan().filter(F("rare") == True).project("sk"),  # noqa: E712
        True,
    ),
}


@pytest.mark.parametrize("name", READS)
async def test_following_cursors_returns_every_item_once(client: dynamoxy.Client, name: str) -> None:
    rows = await rows_of(client)
    build, rare = READS[name]
    expected = RARE if rare else {f"row#{number:03}" for number in range(ROWS)}
    whole = [item["sk"] if isinstance(item, dict) else item.sk for item in await build(rows).all()]
    assert (set(whole), len(whole)) == (expected, len(expected))
    if "projected" not in name:
        assert await build(rows).count() == len(expected)
    for limit, page_size in ((1, None), (3, None), (7, 2), (7, 20), (25, 10)):
        # An API that returns `limit` items and the cursor of the last page for the next call.
        seen: list[str] = []
        cursor: str | None = None
        for _ in range(ROWS + len(whole) + 5):
            read = build(rows).limit(limit)
            read = read if page_size is None else read.page_size(page_size)
            read = read if cursor is None else read.after(cursor)
            pages = [page async for page in read.pages()]
            found = [item["sk"] if isinstance(item, dict) else item.sk for page in pages for item in page.items]
            assert len(found) <= limit
            seen += found
            cursor = pages[-1].cursor
            assert len(found) == limit or cursor is None, "a short answer is the last one"
            if cursor is None:
                break
        assert cursor is None
        assert (set(seen), len(seen)) == (expected, len(expected)), (limit, page_size)
        if "scan" not in name and "index" not in name and name != "dicts projected":
            assert seen == whole, "in the same order"


async def test_items_deleted_before_they_are_hydrated_are_left_out() -> None:
    async with testing.memory_client() as client:
        rows = await rows_of(client)

        async def delete_first(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "BatchGetItem":
                await client.table("paging-rows").delete({"book": "b", "sk": "row#000"})
            return await call_next(request)

        client.use(delete_first)
        read = rows.query(Row.shelf.eq("s"), index=Row.by_shelf).hydrate()
        found = await read.all()
        assert len(found) == ROWS - 1
        assert all(row.sk != "row#000" for row in found)


async def test_a_parallel_scan_has_no_pages_and_limits_are_positive(client: dynamoxy.Client) -> None:
    await client.create_tables(Row)
    scan = client.model(Row).scan()
    with pytest.raises(TypeError, match=r"use \.segment\(index, total\)"):
        await scan.segments(2).page()
    with pytest.raises(TypeError, match=r"use \.segment\(index, total\)"):
        async for _ in scan.segments(2).pages():
            pass
    for count in (0, -1):
        with pytest.raises(ValueError, match="limit"):
            scan.limit(count)
        with pytest.raises(ValueError, match="page"):
            scan.page_size(count)
