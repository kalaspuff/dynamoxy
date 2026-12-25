"""Rules of a repository's calls that no other test holds: found by changing the code and seeing no test fail."""

from __future__ import annotations

import asyncio
import copy
import pickle
from collections.abc import Callable, Mapping
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, field, partition_key, sort_key, testing


class Page(Model, table="rules-pages"):
    page_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    views: Attr[int] = field(default=0)
    tags: Attr[list[str]] = field(default_factory=list)


class VersionedPage(Page, table="rules-versioned-pages"):
    version: Attr[str] = dynamoxy.version()


class Member(Model, table="rules-members"):
    org: Attr[str] = field()
    team: Attr[str] = field()
    pk: Attr[str] = partition_key(template="ORG#{org}#{team}")
    sk: Attr[str] = sort_key(template="MEMBER#{name}")
    name: Attr[str] = field()
    email: Attr[str] = field(default="")
    room: Attr[int | None] = field(default=None)
    rank: Attr[int] = field(default=0)

    by_email = GlobalIndex("by-email", partition_key=email)
    by_room = GlobalIndex("by-room", partition_key=room, sort_key=rank)


# ---- an instance that is behind its item --------------------------------------------------------


@pytest.mark.parametrize(
    "again",
    [
        copy.copy,
        copy.deepcopy,
        lambda page: pickle.loads(pickle.dumps(page)),
        lambda page: page,
    ],
    ids=["copy", "deepcopy", "pickle", "itself"],
)
@pytest.mark.parametrize("read", [False, True])
async def test_an_instance_behind_its_item_stays_so(again: Callable[[Any], Any], read: bool) -> None:
    """Its update was applied, and reading the item failed: a ``save()`` of what it holds would undo the update."""
    async with testing.memory_client(tables=(Page,)) as client:
        pages = client.model(Page)
        page = await pages.create(Page(page_id="1"))
        testing.inject_fault(client, operation="GetItem", error="access_denied")
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await pages.update(page, Page.views.add(1), token="t")
        page = again(page)
        if read:  # which may show the item as it was before
            await pages.refresh(page, consistent=False)
        page.title = "new"
        for call in (pages.save, pages.put, lambda one: pages.batch_put([one])):
            with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
                await call(page)
        await pages.refresh(page)
        page.title = "new"
        await pages.save(page)
        [item] = testing.items(client, Page)
        assert (item["title"], item["views"]) == ("new", 1)


async def test_a_refresh_that_other_tasks_keep_overtaking_leaves_the_instance_behind() -> None:
    async with testing.memory_client(tables=(VersionedPage,)) as client:
        pages = client.model(VersionedPage)
        page = await pages.create(VersionedPage(page_id="1"))
        busy = False

        async def overtake(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal busy
            response = await call_next(request)
            if request.operation == "GetItem" and not busy:
                busy = True
                await pages.update(page, VersionedPage.views.add(1))
                busy = False
            return response

        client.use(overtake)
        await pages.refresh(page)
        busy = True
        page.title = "new"
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await pages.save(page)
        await pages.refresh(page)
        [item] = testing.items(client, VersionedPage)
        assert page.views == item["views"]


# ---- cut deletes ----------------------------------------------------------------------------------


async def test_a_delete_that_was_cut_twice_is_settled_by_the_third_call() -> None:
    async with testing.memory_client(tables=(VersionedPage,), retry=dynamoxy.RetryPolicy.none()) as client:
        pages = client.model(VersionedPage)
        page = await pages.create(VersionedPage(page_id="1"))
        ends = iter(("applied", "not sent"))

        async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            how = next(ends, "") if request.operation == "DeleteItem" else ""
            if how == "not sent":
                raise asyncio.CancelledError
            response = await call_next(request)
            if how == "applied":
                raise asyncio.CancelledError
            return response

        client.use(cut)
        for _ in range(2):
            with pytest.raises(asyncio.CancelledError):
                await pages.delete(page)
        await pages.delete(page)
        assert testing.items(client, VersionedPage) == []


# ---- batches ----------------------------------------------------------------------------------------


async def test_a_batch_put_of_nothing_and_a_batch_get_of_nothing_send_nothing(client: dynamoxy.Client) -> None:
    sent: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        sent.append(request.operation)
        return await call_next(request)

    client.use(record)
    pages = client.model(Page)
    await pages.batch_put([])
    await pages.batch_delete([])
    assert await pages.batch_get([]) == []
    assert sent == []


async def test_a_batch_put_that_left_items_and_failed_in_a_hook_reports_both() -> None:
    async with testing.memory_client(tables=(Page,), batch_max_rounds=1) as client:
        pages = client.model(Page)

        @client.hook("after_save", Page)
        def fail(page: Page, context: dynamoxy.HookContext) -> None:
            seen.append(page.page_id)
            raise RuntimeError(page.page_id)

        seen: list[str] = []

        async def leave_one(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "BatchWriteItem":
                left = request.params["requests"][1:2]
                request.params["requests"] = [one for one in request.params["requests"] if one not in left]
                response = await call_next(request)
                response.output["unprocessed"] = left
                return response
            return await call_next(request)

        client.use(leave_one)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await pages.batch_put([Page(page_id=str(n)) for n in range(3)])
        assert [item["page_id"] for _, item in caught.value.unprocessed] == ["1"]
        assert isinstance(caught.value.__cause__, RuntimeError)
        assert seen == ["0", "2"], "each written item's hook ran, and no other"


async def test_a_value_set_back_after_a_batch_put_that_left_the_item_is_stored() -> None:
    """The item was reported as unprocessed, and may have been written all the same."""
    async with testing.memory_client(tables=(Page,), batch_max_rounds=1) as client:
        pages = client.model(Page)
        page = await pages.create(Page(page_id="1", title="old"))
        page.title = "new"

        async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            response = await call_next(request)
            if request.operation == "BatchWriteItem":
                response.output["unprocessed"] = request.params["requests"]
            return response

        client.use(lose)
        with pytest.raises(dynamoxy.UnprocessedItemsError):
            await pages.batch_put([page])
        page.title = "old"
        await pages.update(page, Page.views.add(1))
        assert page.title == "old"
        await pages.save(page)
        [item] = testing.items(client, Page)
        assert (item["title"], item["views"]) == ("old", 1)


# ---- arguments ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("query", "message"),
    [
        (
            lambda members: members.query(Member.email.eq("a@x")),
            r"email\.eq\(.*\) gives the partition key of index 'by-email': query it with index=Member\.by_email",
        ),
        (
            lambda members: members.query(Member.room.eq(1), index=Member.by_email),
            r"gives the partition key of index 'by-room': query it with index=Member\.by_room",
        ),
        (
            lambda members: members.query(Member.org.eq("o"), Member.team.eq("t"), index=Member.by_email),
            r"org\.eq\(.*Member\.team\.eq\(.*\) gives the table's partition key: query the table, without index=",
        ),
        (lambda members: members.query(Member.org.eq("o")), r"team(?!.*query it)(?!.*query the table)"),
        (lambda members: members.query(Member.rank.eq(1)), r"(?!.*query it with)"),
        (lambda members: members.query(key={}), "got none"),
        (lambda members: members.query(key={"sk": "MEMBER#a"}), r"'pk' and optionally 'sk'; got 'sk'"),
        (lambda members: members.query(key={"pk": "ORG#o#t", "email": "a"}), r"got 'pk', 'email'"),
        (lambda members: members.query(key={"pk": 1}), r"'pk' must hold its stored value \(S\), not int"),
        (lambda members: members.query(key={"pk": "ORG#o#t", "sk": b"x"}), r"'sk' must hold its stored value \(S\)"),
        (
            lambda members: members.query(key={"room": True}, index=Member.by_room),
            r"'room' must hold its stored value \(N\), not bool: give field values as Member\.room",
        ),
        (
            lambda members: members.query(key={"room": 1, "rank": "2"}, index=Member.by_room),
            r"'rank' must hold its stored value \(N\), not str",
        ),
        (
            lambda members: members.query(Member.room.eq(1), index="nope"),
            r"no index 'nope' \(indexes: by-email, by-room\)",
        ),
    ],
)
def test_a_query_whose_key_does_not_fit_says_what_would(query: Callable[[Any], Any], message: str) -> None:
    with pytest.raises((ValueError, TypeError), match=message) as caught:
        query(testing.memory_client(tables=(Member,)).model(Member))
    if "?!" in message:
        assert "query it with" not in str(caught.value)


def test_a_model_without_indexes_says_so() -> None:
    with pytest.raises(ValueError, match=r"has no index 'nope' \(indexes: none\)"):
        testing.memory_client(tables=(Page,)).model(Page).query(Page.page_id.eq("1"), index="nope")


async def test_stored_keys_of_an_index_are_queried_as_they_are(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    for rank in range(3):
        await members.create(Member(org="o", team="t", name=str(rank), email="a@x", room=7, rank=rank))
    assert [one.rank for one in await members.query(key={"room": 7}, index=Member.by_room).all()] == [0, 1, 2]
    assert [one.rank for one in await members.query(key={"room": 7, "rank": 1}, index=Member.by_room).all()] == [1]


@pytest.mark.parametrize("size", [0, -1, True, 1.5, "3"])
async def test_a_page_size_of_a_rewrite_is_checked(size: Any) -> None:
    async with testing.memory_client(tables=(Page,)) as client:
        with pytest.raises(ValueError, match="page_size must be a positive int"):
            await client.model(Page).rewrite(lambda page: page, page_size=size)


@pytest.mark.parametrize("token", ["", "\ud800", "x" * 37])
async def test_a_token_of_a_delete_is_checked_before_any_request(token: str) -> None:
    async with testing.memory_client(tables=(Page,)) as client:
        await client.model(Page).create(Page(page_id="1"))
        with pytest.raises(ValueError, match="token"):
            await client.model(Page).delete(Page.page_id.eq("1"), token=token)
        assert len(testing.items(client, Page)) == 1


async def test_an_empty_transaction_and_a_check_without_a_condition(client: dynamoxy.Client) -> None:
    async with client.transaction():
        pass
    tx = client.transaction()
    nothing: Any = None
    with pytest.raises(ValueError, match=r"check\(\) needs a condition"):
        tx.check(Page, Page.page_id.eq("1"), nothing)


# ---- upserts --------------------------------------------------------------------------------------


def slug(data: Mapping[str, Any]) -> str:
    return data["title"].casefold()


def nothing(data: Mapping[str, Any]) -> None:
    return None


class Doc(Model, table="rules-docs"):
    doc_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="Untitled")
    slug: Attr[str] = field(default_factory=slug, max_length=5)
    note: Attr[str | None] = field(default_factory=nothing)
    tags: Attr[set[str]] = field(default_factory=set)
    owner: Attr[str] = field()
    code: Attr[str] = field(unique=True)


async def test_what_an_upsert_gives_an_item_that_it_creates(client: dynamoxy.Client) -> None:
    await client.create_tables(Doc)
    docs = client.model(Doc)
    key = Doc.doc_id.eq("1")
    with pytest.raises(
        ValueError, match=r"required field\(s\) owner, code: .*Doc\.owner\.set_if_not_exists\(.*Doc\.code\.set\("
    ):
        await docs.update(key, Doc.title.set("A"), upsert=True)
    with pytest.raises(dynamoxy.ValidationError, match=r"Doc\.slug: "):  # as the constructor validates it
        await docs.update(key, Doc.title.set("Too long"), Doc.owner.set("o"), Doc.code.set("c"), upsert=True)
    assert await docs.get(key) is None
    made = await docs.update(key, Doc.title.set("Abc"), Doc.owner.set("o"), Doc.code.set("c"), upsert=True)
    assert (made.title, made.slug, made.note, made.tags, made.owner) == ("Abc", "abc", None, set(), "o")
    item = await docs.table.get({"doc_id": "1"}, consistent=True)
    assert item is not None
    assert item["slug"] == "abc"
    assert not {"note", "tags"} & item.keys(), "stored as no attribute, which an item that exists may hold"
    # Without the title the factory cannot be asked: the item reads its slug from what it holds.
    await docs.update(Doc.doc_id.eq("2"), Doc.owner.set("o"), Doc.code.set("d"), upsert=True)
    item = await docs.table.get({"doc_id": "2"}, consistent=True)
    assert item is not None
    assert (item["title"], "slug" in item) == ("Untitled", False)
