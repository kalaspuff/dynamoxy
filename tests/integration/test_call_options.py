"""What a call was asked for reaches DynamoDB and holds: consistency, conditions, tokens, hooks, normalized values.

Dropping one of them on the way changes no answer on a quiet table, so no other test sees it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest

import dynamoxy
from dynamoxy import (
    Attr,
    GlobalIndex,
    Model,
    Projection,
    SortKeyPrefix,
    created_at,
    field,
    partition_key,
    sort_key,
    testing,
)


class Page(Model, table="pages-options"):
    book: Attr[str] = partition_key()
    number: Attr[int] = sort_key()
    text: Attr[str] = field(default="")
    log: Attr[list[str]] = field(default_factory=list)

    @dynamoxy.before_save
    def before_save(self) -> None:
        if self.text == "refused":
            raise RuntimeError("a before_save hook refuses it")
        self.text = self.text.strip()

    @dynamoxy.before_delete
    def before_delete(self) -> None:
        if self.text == "kept":
            raise RuntimeError("a before_delete hook refuses it")


def _lower(value: str) -> str:
    return value.lower()


class Account(Model, table="accounts-options", entity="Account"):
    account_id: Attr[str] = partition_key()
    email: Attr[str | None] = field(default=None, unique=True, validators=(_lower,))


class Alias(Model, table="mailboxes-options", entity="Alias"):
    """A typed model that shares its table with a model that has no entity."""

    box_id: Attr[str] = partition_key()
    address: Attr[str]


class Mailbox(Model, table="mailboxes-options"):
    box_id: Attr[str] = partition_key()
    address: Attr[str] = field(unique=True)


class Note(Model, table="notes-options"):
    note_id: Attr[str] = partition_key()
    text: Attr[str] = field(default="")
    created_at: Attr[datetime | None] = created_at()


async def test_every_read_asks_for_the_consistency_it_was_given() -> None:
    async with testing.memory_client(tables=(Page,)) as client:
        asked: list[bool | None] = []

        async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            params = request.params
            if "request_items" in params:
                asked.extend(table.get("consistent_read") for table in params["request_items"].values())
            else:
                asked.append(params.get("consistent_read"))
            return await call_next(request)

        pages = client.model(Page)
        page = await pages.create(Page(book="b", number=1))
        key = Page.key(Page.book.eq("b"), Page.number.eq(1))
        client.use(record)
        reads: dict[str, Callable[[bool], Awaitable[Any]]] = {
            "get": lambda consistent: pages.get(key, consistent=consistent),
            "get_or_raise": lambda consistent: pages.get_or_raise(key, consistent=consistent),
            "exists": lambda consistent: pages.exists(key, consistent=consistent),
            "refresh": lambda consistent: pages.refresh(page, consistent=consistent),
            "batch_get": lambda consistent: pages.batch_get([key], consistent=consistent),
            "query": lambda consistent: pages.query(Page.book.eq("b"), consistent=consistent).all(),
            "scan": lambda consistent: pages.scan(consistent=consistent).all(),
            "count of a partition": lambda consistent: pages.count(Page.book.eq("b"), consistent=consistent),
            "count": lambda consistent: pages.count(consistent=consistent),
            "Model.get": lambda consistent: Page.get(client, key, consistent=consistent),
            "Model.get_or_raise": lambda consistent: Page.get_or_raise(client, key, consistent=consistent),
            "Model.exists": lambda consistent: Page.exists(client, key, consistent=consistent),
            "Model.batch_get": lambda consistent: Page.batch_get(client, [key], consistent=consistent),
            "Model.query": lambda consistent: Page.query(client, Page.book.eq("b"), consistent=consistent).all(),
            "Model.scan": lambda consistent: Page.scan(client, consistent=consistent).all(),
        }
        for name, read in reads.items():
            for consistent in (True, False):
                asked.clear()
                await read(consistent)
                assert [bool(value) for value in asked] == [consistent], name
        asked.clear()
        await page.refresh()
        assert asked == [True], "refresh() is strongly consistent unless asked otherwise"


async def test_a_delete_with_a_token_checks_its_condition(client: dynamoxy.Client, name: Callable[[str], str]) -> None:
    await client.create_tables(Page)
    pages = client.model(Page)
    page = await pages.create(Page(book="b", number=1, text="new"))
    refused, applied = name("refused"), name("applied")  # an emulator keeps tokens longer than a run
    for target in (page, Page.key(Page.book.eq("b"), Page.number.eq(1))):
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await pages.delete(target, condition=Page.text == "old", token=refused)
    assert await pages.exists(Page.book.eq("b"), Page.number.eq(1), consistent=True)
    await pages.delete(page, condition=Page.text == "new", token=applied)
    assert not await pages.exists(Page.book.eq("b"), Page.number.eq(1), consistent=True)


async def test_batches_run_the_hooks_before_they_write(client: dynamoxy.Client) -> None:
    await client.create_tables(Page)
    pages = client.model(Page)
    await pages.batch_put([Page(book="b", number=1, text=" padded "), Page(book="b", number=2, text="kept")])
    stored = await pages.query(Page.book.eq("b"), consistent=True).all()
    assert [page.text for page in stored] == ["padded", "kept"], "what the hook left is stored"
    with pytest.raises(RuntimeError, match="a before_save hook refuses it"):
        await pages.batch_put([Page(book="b", number=3), Page(book="b", number=4, text="refused")])
    with pytest.raises(RuntimeError, match="a before_delete hook refuses it"):
        await pages.batch_delete(stored)
    assert await pages.count(Page.book.eq("b"), consistent=True) == 2, "nothing was written or deleted"


async def test_batches_of_unique_models_are_refused_and_empty_ones_send_nothing(client: dynamoxy.Client) -> None:
    await client.create_tables(Account, Page)
    accounts = client.model(Account)
    account = await accounts.create(Account(account_id="a1", email="ada@example.com"))
    # A batch cannot write or delete the guard items with the items.
    with pytest.raises(TypeError, match="unique attributes"):
        await accounts.batch_put([Account(account_id="a2")])
    with pytest.raises(TypeError, match="unique attributes"):
        await accounts.batch_delete([account])
    assert await accounts.exists(Account.account_id.eq("a1"), consistent=True)
    with dynamoxy.collect() as collected:
        await client.model(Page).batch_put([])
        await client.model(Page).batch_delete([])
    assert collected.calls == 0


async def test_an_update_stores_and_claims_the_normalized_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    by_key = Account.key(Account.account_id.eq("a1"))
    await accounts.create(Account(account_id="a1"))
    updated = await accounts.update(by_key, Account.email.set("Ada@Example.com"))
    assert updated.email == "ada@example.com"
    # The guard holds the normalized value too, so another spelling is taken.
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await accounts.create(Account(account_id="a2", email="ADA@example.com"))
    loaded = await accounts.get_or_raise(by_key, consistent=True)
    await accounts.update(loaded, Account.email.set("Grace@Example.com"))
    assert loaded.email == "grace@example.com"
    assert (await accounts.verify_unique()).ok
    await accounts.create(Account(account_id="a2", email="ADA@example.com"))  # free again
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await accounts.create(Account(account_id="a3", email="GRACE@example.com"))


async def test_the_unique_audit_leaves_out_the_items_of_typed_models(client: dynamoxy.Client) -> None:
    await client.create_tables(Alias, Mailbox)
    await Mailbox.create(client, box_id="m1", address="ada@example.com")
    await Alias.create(client, box_id="x1", address="ada@example.com")  # its address is not a Mailbox's
    await Alias.create(client, box_id="x2", address="grace@example.com")
    mailboxes = client.model(Mailbox)
    for segments in (None, 2):
        report = await mailboxes.verify_unique(segments=segments)
        assert report.ok, "the aliases hold no unique values"
    repair = await mailboxes.repair_unique()
    assert (repair.created, repair.deleted, repair.reassigned) == ((), (), ())
    await Mailbox.create(client, box_id="m2", address="grace@example.com")  # not claimed by a repair


async def test_an_update_invents_no_creation_time_for_an_item_without_one(client: dynamoxy.Client) -> None:
    await client.create_tables(Note)
    table, notes = client.table("notes-options"), client.model(Note)
    await table.put({"note_id": "n1", "text": "of another writer"})
    key = Note.key(Note.note_id.eq("n1"))
    await notes.update(key, Note.text.set("new"))
    stored = await table.get({"note_id": "n1"}, consistent=True)
    assert stored is not None
    assert "created_at" not in stored
    created = await notes.update(Note.key(Note.note_id.eq("n2")), Note.text.set("new"), upsert=True)
    assert created.created_at is not None


class Pen(Model, table="desk-options", entity="Pen"):
    desk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    color: Attr[str] = field(default="blue")
    owner: Attr[str] = field(default="ada")

    by_owner = GlobalIndex(partition_key=owner, projection=Projection.keys_only())


class Lamp(Model, table="desk-options", entity="Lamp"):
    desk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    watts: Attr[int] = field(default=5)
    owner: Attr[str] = field(default="ada")

    by_owner = GlobalIndex(partition_key=owner, projection=Projection.keys_only())


async def test_collections_read_only_complete_items_of_their_models(client: dynamoxy.Client) -> None:
    await client.create_tables(Pen, Lamp)
    await Pen.create(client, desk="d", sk="1", color="red")
    await Lamp.create(client, desk="d", sk="2", watts=9)
    await client.table("desk-options").put({"desk": "d", "sk": "3", "_type": "Chair", "owner": "ada"})
    things = client.collection(Pen, Lamp)
    for read in (things.query(Pen.desk.eq("d"), consistent=True), things.scan(consistent=True)):
        found = {type(item).__name__: item for item in await read.all()}
        assert found.keys() == {"Pen", "Lamp"}, "the chair is no model's of the collection"
        assert await read.count() == 2
    # Entries of an index that holds the keys only would decode into defaults ("blue", 5).
    for partial in (things.query(Pen.owner.eq("ada"), index="by_owner"), things.scan(index="by_owner")):
        with pytest.raises(ValueError, match="does not hold every attribute"):
            await partial.all()
    with pytest.raises(dynamoxy.ValidationError, match="desk"):
        things.query(Pen.desk.eq(5))  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match="global"):
        await things.query(Pen.owner.eq("ada"), index="by_owner", consistent=True).all()


class Ticket(Model, table="tickets-options", entity=SortKeyPrefix("ticket#")):
    show: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    seat: Attr[str | None] = field(default=None)
    code: Attr[str | None] = field(default=None, unique=True)

    by_seat = GlobalIndex(partition_key=seat)


async def test_a_count_of_an_index_counts_its_entries(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    await Ticket.create(client, show="s", sk="ticket#1", seat="1A")
    await Ticket.create(client, show="s", sk="ticket#2")  # not in the index: it has no seat
    tickets = client.model(Ticket)
    assert await tickets.count(index=Ticket.by_seat) == 1
    assert await tickets.count() == 2


async def test_stored_keys_outside_the_prefix_are_refused(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    other = {"show": "s", "sk": "order#1"}
    await client.table("tickets-options").put(other)
    tickets = client.model(Ticket)
    for call in (
        lambda: tickets.delete(other),
        lambda: tickets.update(other, Ticket.seat.set("1A")),
        lambda: tickets.get(other),
    ):
        with pytest.raises(dynamoxy.ValidationError, match="must start with 'ticket#'"):
            await call()
    assert await client.table("tickets-options").get(other) == other


async def test_unique_audits_scan_with_strong_consistency() -> None:
    async with testing.memory_client(tables=(Ticket,)) as client:
        asked: list[bool] = []

        async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "Scan":
                asked.append(request.params["consistent_read"])
            return await call_next(request)

        client.use(record)
        # A missed guard would be reported (and repaired) as missing.
        assert (await client.model(Ticket).verify_unique(segments=2)).ok
        assert asked == [True, True]
