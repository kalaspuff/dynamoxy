"""What ``rewrite()`` and a ``patch()`` with rules share: they write what changed, on the item as read (ADR 0057)."""

from __future__ import annotations

import asyncio
import copy
import inspect
import itertools
import pickle
import uuid
import warnings
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import (
    ALL_FIELDS,
    Attr,
    F,
    GlobalIndex,
    Model,
    PartitionKey,
    PydanticModel,
    Repository,
    field,
    partition_key,
    sort_key,
)


class Ticket(Model, table="edit-tickets", entity="Ticket"):
    """Every kind of field that a write maintains by itself."""

    pk: Attr[str] = partition_key(template="TICKET#{ticket_id}")
    sk: Attr[str] = sort_key(template="TICKET")
    ticket_id: Attr[str]
    title: Attr[str] = field(default="")
    status: Attr[str] = field(default="open")
    note: Attr[str | None] = field(default=None)
    todo: Attr[str | None] = field(default=None)  # keys a sparse index
    tags: Attr[set[str]] = field(default_factory=set)
    code: Attr[str | None] = field(default=None, immutable=True)
    by: Attr[str] = field(template="STATUS#{status}")
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()

    by_status = GlobalIndex("gsi1", partition_key=by)
    by_todo = GlobalIndex("gsi2", partition_key=todo)

    @dynamoxy.before_save
    def tidy(self) -> None:
        self.title = self.title.strip()
        self.code = self.code or f"C-{self.ticket_id}"


class Versioned(Ticket, table="edit-versioned", entity="Ticket"):
    version: Attr[str] = dynamoxy.version()


class Unique(Ticket, table="edit-unique", entity="Ticket"):
    email: Attr[str | None] = field(default=None, unique=True)
    version: Attr[str] = dynamoxy.version()


class Unmarked(Ticket, table="edit-unmarked", entity="Ticket", write_ids=False):
    """Nothing but its attributes tells that it was written."""


MODELS: tuple[type[Ticket], ...] = (Ticket, Versioned, Unique, Unmarked)
AUTOMATIC = {"_wid", "version", "updated_at"}
KEY = {"pk": "TICKET#1", "sk": "TICKET"}

type Change = Callable[[Repository[Any], dict[str, Any]], Awaitable[Any]]


async def patch_by_key(tickets: Repository[Any], values: dict[str, Any]) -> Any:
    return await tickets.patch(Ticket.ticket_id.eq("1"), values, fields=ALL_FIELDS)


async def patch_instance(tickets: Repository[Any], values: dict[str, Any]) -> Any:
    ticket = await tickets.get_or_raise(Ticket.ticket_id.eq("1"), consistent=True)
    return await tickets.patch(ticket, values, fields=ALL_FIELDS)


async def rewrite(tickets: Repository[Any], values: dict[str, Any]) -> Any:
    def change(ticket: Any) -> Any:
        for name, value in values.items():
            setattr(ticket, name, value)
        return ticket

    return await tickets.rewrite(change, consistent=True)


CHANGES: tuple[Change, ...] = (patch_by_key, patch_instance, rewrite)
changing = pytest.mark.parametrize("change", CHANGES, ids=lambda change: change.__name__)
modelled = pytest.mark.parametrize("model", MODELS, ids=lambda model: model.__name__)


async def make(client: dynamoxy.Client, model: type[Any], **values: Any) -> Repository[Any]:
    await client.create_tables(model)
    tickets: Repository[Any] = client.model(model)
    await tickets.create(model(ticket_id="1", **values))
    return tickets


async def raw(tickets: Repository[Any]) -> dict[str, Any] | None:
    return await tickets.table.get(KEY, consistent=True)


@pytest.fixture(autouse=True)
def _ticking(monkeypatch: pytest.MonkeyPatch) -> None:
    """A clock that moves on with each look at it: Windows' stands still for 15 ms."""
    times = itertools.count()
    start = datetime.now(UTC)
    monkeypatch.setattr(dynamoxy.Client, "_utcnow", lambda _: start + timedelta(milliseconds=next(times)))


class Watch:
    """The writes of a client, and what another writer does right before the first of them."""

    def __init__(self, client: dynamoxy.Client, meanwhile: Callable[[], Awaitable[Any]] | None = None) -> None:
        self.meanwhile = meanwhile
        self.requests: list[dynamoxy.Request] = []
        self.stop = client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in ("PutItem", "UpdateItem", "TransactWriteItems") and self.meanwhile is not None:
            meanwhile, self.meanwhile = self.meanwhile, None
            await meanwhile()
            self.requests.clear()
        self.requests.append(request)
        return await call_next(request)

    @property
    def operations(self) -> list[str]:
        return [request.operation for request in self.requests]

    @property
    def changed(self) -> set[str]:
        """The attributes that the last request sets or removes."""
        params = self.requests[-1].params
        if "transact_items" in params:
            (params,) = [item for item in params["transact_items"] if item.get("key") == KEY]
        names = params["expression_attribute_names"]
        return {name for placeholder, name in names.items() if placeholder in _words(params["update_expression"])}


def _words(expression: str) -> set[str]:
    return set(expression.replace(",", " ").split())


@changing
@modelled
async def test_only_what_changed_is_written(client: dynamoxy.Client, model: type[Any], change: Change) -> None:
    tickets = await make(client, model, title="a", note="n", todo="later", tags={"x"})
    before = await raw(tickets)
    assert before is not None
    watch = Watch(client)
    await change(tickets, {"title": " b ", "status": "done", "note": None, "todo": None})
    watch.stop()
    after = await raw(tickets)
    assert after is not None
    assert watch.changed - AUTOMATIC == {"title", "status", "by", "note", "todo"}
    assert "PutItem" not in watch.operations
    assert (after["title"], after["status"], after["by"]) == ("b", "done", "STATUS#done")
    assert not {"note", "todo"} & after.keys(), "a sparse index does not hold the item any more"
    assert after["updated_at"] > before["updated_at"]
    for name in {"version", "_wid"} & after.keys():
        assert after[name] != before[name]
    same = {"ticket_id", "tags", "code", "created_at", "_type", "pk", "sk"}
    assert {name: after[name] for name in same} == {name: before[name] for name in same}
    assert await tickets.query(model.status.eq("done"), index=model.by_status).count() == 1


@changing
@modelled
@pytest.mark.parametrize(
    "values",
    [{"title": " new "}, {"status": "done"}, {"note": None}, {"todo": "now"}, {"tags": set()}, {"tags": {"y"}}],
    ids=lambda values: next(iter(values)),
)
async def test_the_item_is_as_save_leaves_it(
    client: dynamoxy.Client, model: type[Any], change: Change, values: dict[str, Any]
) -> None:
    start: dict[str, Any] = {"title": "a", "note": "n", "todo": "later", "tags": {"x"}}
    tickets = await make(client, model, **start)
    saved = await tickets.get_or_raise(Ticket.ticket_id.eq("1"), consistent=True)
    for name, value in values.items():
        setattr(saved, name, value)
    await saved.save()
    expected = await raw(tickets)
    await tickets.delete(Ticket.ticket_id.eq("1"))
    await tickets.create(model(ticket_id="1", **start))
    await change(tickets, values)
    found = await raw(tickets)
    assert expected is not None
    assert found is not None
    varying = {*AUTOMATIC, "created_at"}
    assert expected.keys() == found.keys()
    assert {n: v for n, v in found.items() if n not in varying} == {
        n: v for n, v in expected.items() if n not in varying
    }


@changing
async def test_a_unique_value_moves_its_guard(client: dynamoxy.Client, change: Change) -> None:
    tickets = await make(client, Unique, email="a@x")
    await change(tickets, {"email": "b@x"})
    await tickets.create(Unique(ticket_id="2", email="a@x"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await change(tickets, {"email": "a@x"})
    assert (await tickets.verify_unique()).ok
    await tickets.delete(Ticket.ticket_id.eq("2"))
    await change(tickets, {"email": None})
    assert (await tickets.verify_unique()).ok
    await tickets.create(Unique(ticket_id="2", email="b@x"))


@changing
@modelled
async def test_an_attribute_that_no_field_declares_survives(
    client: dynamoxy.Client, model: type[Any], change: Change
) -> None:
    """Another application adds it, between the read and the write, and leaves the write id and the version."""
    tickets = await make(client, model, title="a")
    watch = Watch(client, lambda: tickets.table.update(KEY, F("theirs").set({"n": 1})))
    changed = await change(tickets, {"title": "b"})
    watch.stop()
    item = await raw(tickets)
    assert item is not None
    assert (item["title"], item["theirs"]) == ("b", {"n": 1})
    assert len(watch.operations) == 1, "nothing that was read had changed"
    if change is not rewrite and model is not Unique:  # (a transaction returns no item)
        changed.title = "c"
        await changed.save()
        assert (await raw(tickets) or {})["theirs"] == {"n": 1}


@changing
@modelled
@pytest.mark.parametrize("by", ["the model", "another application"])
async def test_a_change_of_what_was_read_is_never_overwritten(
    client: dynamoxy.Client, model: type[Any], change: Change, by: str
) -> None:
    tickets = await make(client, model, title="a", tags={"x"})
    if by == "the model":
        theirs = lambda: tickets.update(Ticket.ticket_id.eq("1"), model.tags.set({"y"}))  # noqa: E731
    else:
        theirs = lambda: tickets.table.update(KEY, F("tags").set({"y"}))  # noqa: E731
    watch = Watch(client, theirs)
    if by == "the model" and change is patch_instance and model in (Versioned, Unique):
        with pytest.raises(dynamoxy.VersionConflictError):
            await change(tickets, {"title": "b"})
        assert (await raw(tickets) or {})["title"] == "a"
        return
    await change(tickets, {"title": "b"})
    watch.stop()
    item = await raw(tickets)
    assert item is not None
    assert (item["title"], item["tags"]) == ("b", {"y"})
    write = "TransactWriteItems" if watch.operations[-1] == "TransactWriteItems" else "UpdateItem"
    assert watch.operations == [write, "GetItem", write], "the item was read and changed again"


@changing
@modelled
async def test_a_deleted_item_does_not_come_back(client: dynamoxy.Client, model: type[Any], change: Change) -> None:
    tickets = await make(client, model, title="a")
    Watch(client, lambda: tickets.delete(Ticket.ticket_id.eq("1")))
    if change is rewrite:
        result = await change(tickets, {"title": "b"})
        assert (result.written, result.skipped) == (0, 1)
    else:
        with pytest.raises(dynamoxy.ItemNotFoundError):
            await change(tickets, {"title": "b"})
    assert await raw(tickets) is None


@changing
@modelled
async def test_an_unchanged_item_costs_no_write(client: dynamoxy.Client, model: type[Any], change: Change) -> None:
    tickets = await make(client, model, title="a", tags={"x", "y"})
    before, ran = await raw(tickets), []
    client.hook("after_save", model)(lambda ticket, context: ran.append(ticket))
    watch = Watch(client)
    result = await change(tickets, {"title": " a", "tags": {"y", "x"}, "note": None})
    assert not {"PutItem", "UpdateItem", "TransactWriteItems"} & set(watch.operations)
    assert (await raw(tickets), ran) == (before, [])
    if change is rewrite:
        assert (result.written, result.skipped) == (0, 1)
    else:
        assert result.title == "a"


async def test_a_condition_is_checked_when_nothing_changes(client: dynamoxy.Client) -> None:
    tickets = await make(client, Ticket, title="a")
    before = await raw(tickets)
    key = Ticket.ticket_id.eq("1")
    await tickets.patch(key, {"title": "a"}, fields=ALL_FIELDS, condition=Ticket.status == "open")
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tickets.patch(key, {"title": "a"}, fields=ALL_FIELDS, condition=Ticket.status == "done")
    assert await raw(tickets) == before


async def test_an_item_without_a_version_gets_one(client: dynamoxy.Client) -> None:
    """Stored before the model had one: that is worth a write."""
    await client.create_tables(Versioned)
    tickets = client.model(Versioned)
    await tickets.table.put({**KEY, "ticket_id": "1", "code": "C-1", "by": "STATUS#open", "_type": "Ticket"})
    result = await tickets.rewrite(lambda ticket: ticket)
    assert result.written == 1
    assert (await raw(tickets) or {})["version"]
    assert (await tickets.rewrite(lambda ticket: ticket)).written == 0


# ---- more than a request takes ----------------------------------------------------------------


def _wide(count: int) -> type[Any]:
    names = [f"field_{number:03d}" for number in range(count)]
    return type(
        "Wide",
        (Model,),
        {
            "__annotations__": {"wide_id": Attr[str], **dict.fromkeys(names, Attr[int])},
            "wide_id": partition_key(),
            **{name: field(default=0) for name in names},
            "tidy": dynamoxy.before_save(lambda self: None),
            "__module__": __name__,
        },
        table="edit-wide",
    )


@pytest.mark.parametrize("change", ["patch", "rewrite"])
@pytest.mark.parametrize(("count", "operation"), [(150, "UpdateItem"), (420, "PutItem")])
async def test_more_changes_than_an_expression_takes(
    client: dynamoxy.Client, change: str, count: int, operation: str
) -> None:
    """An expression has at most 4 KB: a put of the whole item takes its place, on the same condition."""
    model = _wide(count)
    await client.create_tables(model)
    items = client.model(model)
    key = {"wide_id": "w1"}
    await items.create(model(**key))
    names = [name for name in model.__annotations__ if name != "wide_id"]
    read: list[int] = []

    def add(item: Any) -> Any:
        read.append(item.field_000)
        for name in names:
            setattr(item, name, getattr(item, name) + 1)
        return item

    watch = Watch(client, lambda: items.update(model.wide_id.eq("w1"), model.field_000.set(5), F("theirs").set("x")))
    if change == "rewrite":
        await items.rewrite(add)
        assert read == [0, 5]
    else:
        await items.patch(model.wide_id.eq("w1"), dict.fromkeys(names, 1), fields=ALL_FIELDS)
    assert watch.operations == [operation, "GetItem", operation]
    item = await items.table.get(key, consistent=True)
    assert item is not None
    assert (item["field_000"], item[names[-1]], item["theirs"]) == (6 if read else 1, 1, "x")


# ---- cut writes -------------------------------------------------------------------------------


class Counted(Model, table="edit-counted"):
    """Each write that is made counts, so that one applied twice shows."""

    counted_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    saves: Attr[int] = field(default=0)

    @dynamoxy.before_save
    def count(self) -> None:
        self.saves += 1


class CountedUnique(Counted, table="edit-counted-unique"):
    email: Attr[str | None] = field(default=None, unique=True)
    version: Attr[str] = dynamoxy.version()


@pytest.mark.parametrize("applied", [True, False])
@pytest.mark.parametrize("model", [Counted, CountedUnique])
async def test_a_cut_patch_that_is_sent_again_is_applied_once(
    client: dynamoxy.Client, model: type[Any], *, applied: bool
) -> None:
    await client.create_tables(model)
    items = client.model(model)
    item = await items.create(model(counted_id="1"))
    values = {"title": "b", **({"email": "b@x"} if model is CountedUnique else {})}
    cut = True

    async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal cut
        if not cut or request.operation not in ("UpdateItem", "TransactWriteItems"):
            return await call_next(request)
        cut = False
        if applied:
            await call_next(request)
        raise asyncio.CancelledError

    client.use(lose)
    with pytest.raises(asyncio.CancelledError):
        await items.patch(item, values, fields=ALL_FIELDS)
    assert (item.title, item.saves) == ("", 1), "the instance is as it was"
    assert await items.patch(item, values, fields=ALL_FIELDS) is item
    stored = await items.get_or_raise(model.counted_id.eq("1"), consistent=True)
    assert (stored.title, stored.saves) == (item.title, item.saves) == ("b", 2)
    item.title = "c"
    await item.save()  # nothing is pending any more
    assert (await items.verify_unique()).ok if model is CountedUnique else True


@pytest.mark.parametrize("model", [Counted, CountedUnique])
async def test_a_rewrite_whose_answer_is_lost_writes_once(model: type[Any]) -> None:
    async with dynamoxy.testing.memory_client(tables=(model,)) as client:
        items = client.model(model)
        for number in range(4):
            await items.create(model(counted_id=str(number)))
        operation = "TransactWriteItems" if model is CountedUnique else "UpdateItem"
        dynamoxy.testing.inject_fault(client, operation=operation, lose_response=True, times=2)

        def change(item: Any) -> Any:
            item.title += "x"
            if model is CountedUnique:
                item.email = f"{item.counted_id}@x"
            return item

        assert (await items.rewrite(change)).written == 4
        assert {(item.title, item.saves) for item in await items.scan().all()} == {("x", 2)}


# ---- what the application sees ------------------------------------------------------------------


class Overridden(Repository[Any]):
    """An application's repository that keeps a journal, as many do."""

    journal: list[tuple[str, Any]]

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        self.journal.append(("save", str(condition)))
        return await super().save(item, condition=condition)

    async def update(self, target: Any, *actions: Any, **options: Any) -> Any:
        self.journal.append(("update", len(actions)))
        return await super().update(target, *actions, **options)


@changing
async def test_an_overridden_save_sees_each_write(client: dynamoxy.Client, change: Change) -> None:
    await make(client, Ticket)
    tickets = Overridden(client, Ticket)
    tickets.journal = []
    ran: list[tuple[str, str]] = []
    for point in ("before_save", "after_save", "after_update"):
        client.hook(point, Ticket)(lambda _, context, point=point: ran.append((point, context.operation)))
    await change(tickets, {"title": "b"})
    ((call, condition),) = tickets.journal
    assert call == "save"
    assert "attribute_exists" in condition, "that the item is the one that was read, for whatever the override writes"
    assert ran == [("before_save", "save"), ("after_save", "save")]


class Updating(Repository[Any]):
    """Its ``save()`` updates what changed, as ``changes()`` suggests."""

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if changed := dynamoxy.changes(item):
            await self.update(item, *changed, condition=condition)
        return item


class UpdatingByKey(Repository[Any]):
    """The same by key, which the instance does not see."""

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if changed := dynamoxy.changes(item):
            await self.update(Ticket.ticket_id.eq(item.ticket_id), *changed, condition=condition)
        return item


class UpdatingInTransaction(Repository[Any]):
    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if changed := dynamoxy.changes(item):
            async with self.client.transaction() as tx:
                tx.update(item, *changed, condition=condition)
        return item


@pytest.mark.parametrize("repository", [Updating, UpdatingByKey, UpdatingInTransaction])
@changing
@modelled
async def test_an_overridden_save_that_updates_the_item_is_seen(
    client: dynamoxy.Client, model: type[Any], change: Change, repository: type[Repository[Any]]
) -> None:
    await make(client, model, title="a")
    tickets = repository(client, model)
    for title, written in (("b", 1), ("b", 0)):
        result = await change(tickets, {"title": title})
        assert (await raw(tickets) or {})["title"] == "b"
        if change is rewrite:
            assert (result.written, result.skipped) == (written, 1 - written)
        else:
            assert result.title == "b"
            await result.refresh(consistent=True)


class PuttingACopy(Repository[Any]):
    async def save(self, item: Any, *, condition: Any = None) -> Any:
        await self.put(copy.copy(item), condition=condition)
        return item


class NotingFirst(Repository[Any]):
    """Its ``save()`` updates a copy, which the instance does not see."""

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        await self.update(copy.copy(item), F("note").set("seen"))
        return await super().save(item, condition=condition)


WRITERS = (Updating, UpdatingByKey, UpdatingInTransaction, PuttingACopy, NotingFirst)


@pytest.mark.parametrize("repository", WRITERS)
@changing
@modelled
async def test_an_overridden_save_that_passes_the_condition_on_loses_nothing(
    client: dynamoxy.Client, model: type[Any], change: Change, repository: type[Repository[Any]]
) -> None:
    """Whatever it writes with it: another writer's change is kept, or the call fails."""
    await make(client, model, title="a")
    direct = client.model(model)
    done: list[int] = []

    class Meddling(repository):  # type: ignore[valid-type, misc]
        async def save(self, item: Any, *, condition: Any = None) -> Any:
            if not done:
                done.append(1)
                await direct.table.update(KEY, F("status").set("theirs"))
            return await super().save(item, condition=condition)

    if repository is NotingFirst:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await change(Meddling(client, model), {"title": "b"})
    else:
        await change(Meddling(client, model), {"title": "b"})
    stored = await raw(direct) or {}
    assert (stored["status"], stored["title"]) == ("theirs", "a" if repository is NotingFirst else "b")


async def test_an_override_that_combines_the_condition_keeps_it(client: dynamoxy.Client) -> None:
    class Open(Repository[Any]):
        async def save(self, item: Any, *, condition: Any = None) -> Any:
            unlocked = F("locked").not_exists()
            return await super().save(item, condition=unlocked if condition is None else condition & unlocked)

    await make(client, Ticket, title="a", status="open")
    tickets = Open(client, Ticket)
    mine = Ticket.status == "open"
    assert (
        await tickets.patch(Ticket.ticket_id.eq("1"), {"title": "b"}, fields=ALL_FIELDS, condition=mine)
    ).title == "b"
    await tickets.table.update(KEY, F("locked").set(True))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tickets.patch(Ticket.ticket_id.eq("1"), {"title": "c"}, fields=ALL_FIELDS)
    assert (await raw(tickets) or {})["title"] == "b"


class Counting(Repository[Any]):
    """Its ``save()`` writes the instance in another way too, before or after the save itself."""

    before = after = transaction = False

    async def note(self, item: Any) -> None:
        actions = [*dynamoxy.changes(item), F("note").set((item.note or "") + "+")]
        if self.transaction:
            async with self.client.transaction() as tx:
                tx.update(item, *actions)
        else:
            await self.update(item, *actions)

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if self.before:
            await self.note(item)
        await super().save(item, condition=condition)
        if self.after:
            await self.note(item)
        return item


@pytest.mark.parametrize("transaction", [False, True], ids=["update", "transaction"])
@pytest.mark.parametrize("order", ["before", "after", "both"])
@changing
@modelled
async def test_an_overridden_save_that_writes_the_item_twice(
    client: dynamoxy.Client, model: type[Any], change: Change, order: str, transaction: bool
) -> None:
    """After the save, another write leaves the item that the instance becomes; before it, the condition fails."""
    await make(client, model, title="a", note="")
    tickets = Counting(client, model)
    tickets.before, tickets.after, tickets.transaction = order != "after", order != "before", transaction
    if tickets.before:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await change(tickets, {"title": "b"})
        assert (await raw(tickets) or {})["note"] == "+", "it is not made again"
        return
    result = await change(tickets, {"title": "b"})
    stored = await raw(tickets) or {}
    assert (stored["title"], stored["note"]) == ("b", "+")
    if change is rewrite:
        assert (result.written, result.failed) == (1, 0)
    else:
        assert (result.title, result.note) == (stored["title"], stored["note"])
        result.title = "c"
        await client.model(model).save(result)  # it is not stale
        assert (await raw(tickets) or {})["title"] == "c"


class Copying(Repository[Any]):
    """Its ``save()`` keeps a copy of the instance as another item, and writes that one again."""

    before = transaction = False

    async def keep(self, item: Any) -> None:
        kept = copy.copy(item)  # keeps the state of a loaded instance, as copy.replace() does; item.copy() has none
        kept.ticket_id, kept.code = "kept", None
        if hasattr(kept, "email"):
            kept.email = None
        if self.transaction:
            async with self.client.transaction() as tx:
                tx.create(kept)
        else:
            await self.create(kept)
        await self.update(kept, F("note").set("kept"))

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if self.before:
            await self.keep(item)
        await super().save(item, condition=condition)
        if not self.before:
            await self.keep(item)
        return item


@pytest.mark.parametrize("transaction", [False, True], ids=["create", "transaction"])
@pytest.mark.parametrize("before", [False, True], ids=["after", "before"])
@changing
@modelled
async def test_a_copy_that_an_overridden_save_creates_is_another_item(
    client: dynamoxy.Client, model: type[Any], change: Change, before: bool, transaction: bool
) -> None:
    await make(client, model, title="a")
    tickets = Copying(client, model)
    tickets.before, tickets.transaction = before, transaction
    if change is rewrite:

        def rename(ticket: Any) -> Any:
            if ticket.ticket_id != "1":  # the scan may come to the copy
                return None
            ticket.title = "b"
            return ticket

        result: Any = await tickets.rewrite(rename, consistent=True)
        assert result.written == 1
    else:
        result = await change(tickets, {"title": "b"})
        assert (result.ticket_id, result.title, result.note) == ("1", "b", None)
        result.status = "done"
        await client.model(model).save(result)
        assert (await raw(tickets) or {})["status"] == "done"
    assert (await raw(tickets) or {})["title"] == "b"
    kept = await tickets.get_or_raise(Ticket.ticket_id.eq("kept"), consistent=True)
    assert (kept.title, kept.note, kept.status) == ("b", "kept", "open")


class Mirroring(Repository[Any]):
    """Its ``save()`` puts the instance into the table of another client too, as during a migration."""

    mirror: Repository[Any]
    before = transaction = copied = False

    async def reflect(self, item: Any) -> None:
        item = copy.copy(item) if self.copied else item
        if self.transaction:
            async with self.mirror.client.transaction() as tx:
                tx.put(item)
        else:
            await self.mirror.put(item)

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        if self.before:
            await self.reflect(item)
        await super().save(item, condition=condition)
        if not self.before:
            await self.reflect(item)
        return item


@pytest.mark.parametrize("way", ["put", "transaction", "copy"])
@pytest.mark.parametrize("before", [False, True], ids=["after", "before"])
@changing
@modelled
async def test_a_write_to_another_table_is_not_the_edits(
    client_factory: Callable[..., dynamoxy.Client], model: type[Any], change: Change, before: bool, way: str
) -> None:
    client = client_factory()
    other = client_factory(table_prefix=f"{client.table_prefix}mirror-")
    await other.create_tables(model)
    await make(client, model, title="a")
    tickets = Mirroring(client, model)
    tickets.mirror = other.model(model)
    tickets.before, tickets.transaction, tickets.copied = before, way == "transaction", way == "copy"
    for title in ("a", "b"):  # nothing changes, which the mirror gets nevertheless; then something does
        result = await change(tickets, {"title": title})
        assert (await raw(tickets) or {})["title"] == title
        assert (await raw(tickets.mirror) or {})["title"] == title
        if change is rewrite:
            assert (result.written, result.failed) == (int(title == "b"), 0)
        else:
            result.status = "done"
            await client.model(model).save(result)  # it is this table's item, and not stale
            assert (await raw(tickets) or {})["status"] == "done"


async def test_a_copy_whose_create_is_cut_is_not_pending_on_the_patched_instance() -> None:
    async with dynamoxy.testing.memory_client(tables=(Ticket,)) as client:
        tickets = Copying(client, Ticket)
        ticket = await tickets.create(Ticket(ticket_id="1", title="a"))

        async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            response = await call_next(request)
            if request.operation == "PutItem":
                raise asyncio.CancelledError
            return response

        remove = client.use(cut)
        with pytest.raises(asyncio.CancelledError):
            await tickets.patch(ticket, {"title": "b"}, fields=ALL_FIELDS)
        remove()
        assert (ticket.ticket_id, ticket.title) == ("1", "b")
        ticket.title = "c"
        await client.model(Ticket).save(ticket)
        assert (await raw(tickets) or {})["title"] == "c"


async def test_a_patch_whose_overridden_save_cannot_be_read_back_leaves_the_instance_behind() -> None:
    async with dynamoxy.testing.memory_client(tables=(Ticket,)) as client:
        tickets = UpdatingByKey(client, Ticket)
        ticket = await tickets.create(Ticket(ticket_id="1", title="a"))
        dynamoxy.testing.inject_fault(client, operation="GetItem", error="AccessDeniedException", after=1)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="was applied"):
            await tickets.patch(ticket, {"title": "b"}, fields=ALL_FIELDS)
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
            await client.model(Ticket).save(ticket)


class Recent(Model, table="edit-recent"):
    """Lists items by their last change, and by their version."""

    recent_id: Attr[str] = partition_key()
    status: Attr[str] = field(default="open")
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()
    by_time: Attr[str] = field(template="{status}#{updated_at}")
    by_version: Attr[str] = field(template="V#{version}")

    @dynamoxy.before_save
    def nothing(self) -> None:
        """Makes a patch read the item."""


async def test_templates_of_the_time_and_the_version_are_no_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Recent)
    items = client.model(Recent)
    key = {"recent_id": "1"}
    await items.create(Recent(recent_id="1"))
    before = await items.table.get(key, consistent=True)
    assert (await items.rewrite(lambda item: item)).written == 0
    await items.patch(Recent.recent_id.eq("1"), {"status": "open"}, fields=ALL_FIELDS)
    assert await items.table.get(key, consistent=True) == before
    await items.patch(Recent.recent_id.eq("1"), {"status": "done"}, fields=ALL_FIELDS)
    item = await items.table.get(key, consistent=True)
    assert item is not None
    assert (item["by_time"], item["by_version"]) == (f"done#{item['updated_at']}", f"V#{item['version']}")
    # Rendered by an older template: a rewrite brings it up to date.
    await items.table.update(key, F("by_time").set(item["updated_at"]))
    assert (await items.rewrite(lambda item: item)).written == 1
    assert (await items.table.get(key, consistent=True) or {})["by_time"].startswith("done#")


@pytest.mark.parametrize("bad", ["23/12/2026", 1798027200, None])
async def test_a_time_that_does_not_decode_is_repaired(client: dynamoxy.Client, bad: Any) -> None:
    await client.create_tables(Recent)
    items = client.model(Recent)
    stored = {"recent_id": "1", "status": "open", "version": "v1", "by_time": "open#x", "by_version": "V#v1"}
    await items.table.put({**stored, "updated_at": bad})

    def convert(_: Exception, item: dict[str, Any]) -> Recent:
        return items.from_item({**item, "updated_at": "2026-12-23T00:00:00+00:00"})

    assert (await items.rewrite(lambda item: item, on_decode_error=convert)).written == 1
    item = await items.get_or_raise(Recent.recent_id.eq("1"), consistent=True)
    assert item.by_time == f"open#{(await items.table.get({'recent_id': '1'}, consistent=True) or {})['updated_at']}"
    assert (await items.rewrite(lambda item: item, on_decode_error=convert)).written == 0


class Person(Model, table="edit-people"):
    """Shows less than it stores."""

    person_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    ssn: Attr[str] = field(default="")
    plan: Attr[str] = field(default="free")
    seen: Attr[datetime | None] = field(default=None)
    by_plan: Attr[str] = field(template="{plan}#{person_id}")
    by_ssn: Attr[str] = field(template="SSN#{ssn}")

    @dynamoxy.after_load
    def mask(self) -> None:
        self.ssn = "***" + self.ssn[-2:]

    @dynamoxy.before_save
    def tidy(self) -> None:
        self.title = self.title.strip()


async def test_a_patch_stores_what_it_names_and_not_what_a_read_makes(client: dynamoxy.Client) -> None:
    await client.create_tables(Person)
    people = client.model(Person)
    key = {"person_id": "1"}
    item = {**key, "title": "a", "ssn": "123456789", "by_ssn": "SSN#123456789", "seen": "2025-01-01T00:00:00Z"}
    await people.table.put(item)

    async def stored() -> dict[str, Any]:
        found = await people.table.get(key, consistent=True) or {}
        return {name: value for name, value in found.items() if name != "_wid"}

    patched = await people.patch(Person.person_id.eq("1"), {"title": "b"}, fields=ALL_FIELDS)
    assert (patched.ssn, patched.plan) == ("***89", "free")
    assert await stored() == {**item, "title": "b"}
    # What it names is stored, with what is made of it, also when a read gives that already.
    await people.patch(Person.person_id.eq("1"), {"plan": "free"}, fields=ALL_FIELDS)
    assert await stored() == {**item, "title": "b", "plan": "free", "by_plan": "free#1"}
    await people.patch(Person.person_id.eq("1"), {"ssn": "987"}, fields=ALL_FIELDS)
    assert (await stored())["by_ssn"] == "SSN#987"


class Guarding(Repository[Any]):
    """Its ``save()`` adds a condition of its own to the one it is given."""

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        unlocked = F("locked").not_exists()
        return await super().save(item, condition=unlocked if condition is None else unlocked & condition)


async def test_a_condition_added_by_an_override_changes_nothing_else(client: dynamoxy.Client) -> None:
    await client.create_tables(Person)
    people = Guarding(client, Person)
    key, item = {"person_id": "1"}, {"person_id": "1", "title": "a", "ssn": "123456789"}
    await people.table.put(item)
    await people.patch(Person.person_id.eq("1"), {"title": "b"}, fields=ALL_FIELDS)
    assert (await people.table.get(key, consistent=True) or {})["ssn"] == "123456789"

    await make(client, Ticket, title="a")
    tickets = Guarding(client, Ticket)
    before = await raw(tickets)
    assert (await tickets.rewrite(lambda ticket: ticket, keep_updated_at=True)).written == 0
    assert await raw(tickets) == before
    await tickets.table.update(KEY, F("locked").set(True))
    for title in ("a", "b"):  # checked also when nothing changes
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await tickets.patch(Ticket.ticket_id.eq("1"), {"title": title}, fields=ALL_FIELDS)


class Sealed(Model, table="edit-sealed"):
    """Encrypts before a save, and decrypts after a read."""

    sealed_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    secret: Attr[str] = field(default="")

    @dynamoxy.after_load
    def unseal(self) -> None:
        self.secret = self.secret.removeprefix("sealed:")[::-1]

    @dynamoxy.before_save
    def seal(self) -> None:
        self.secret = "sealed:" + self.secret[::-1]


@pytest.mark.parametrize("by_key", [True, False])
async def test_a_pair_of_hooks_keeps_a_field_encrypted(client: dynamoxy.Client, by_key: bool) -> None:
    await client.create_tables(Sealed)
    items = client.model(Sealed)
    key = Sealed.sealed_id.eq("1")
    await items.create(Sealed(sealed_id="1", title="a", secret="xyz"))
    for values, secret in (({"title": "b"}, "xyz"), ({"secret": "abc"}, "abc")):
        target = key if by_key else await items.get_or_raise(key, consistent=True)
        assert (await items.patch(target, values, fields=ALL_FIELDS)).secret == secret
        found = await items.table.get({"sealed_id": "1"}, consistent=True) or {}
        assert (found["title"], found["secret"]) == ("b", f"sealed:{secret[::-1]}")

    def rename(item: Sealed) -> Sealed:
        item.title = "c"
        return item

    assert (await items.rewrite(rename)).written == 1
    found = await items.table.get({"sealed_id": "1"}, consistent=True) or {}
    assert (found["title"], found["secret"]) == ("c", "sealed:cba")


@pytest.mark.parametrize("override", [False, True])
async def test_a_mirror_that_is_updated_gives_the_item_nothing(
    client_factory: Callable[..., dynamoxy.Client], override: bool
) -> None:
    client = client_factory()
    other = client_factory(table_prefix=f"{client.table_prefix}mirror-")
    tickets, mirror = await make(client, Versioned, title="a"), await make(other, Versioned, title="a")
    await tickets.table.update(KEY, F("legacy").set("mine"))
    await mirror.table.update(KEY, F("theirs").set(1))
    before = await raw(tickets) or {}

    async def reflect(ticket: Any) -> None:
        await mirror.update(Ticket.ticket_id.eq("1"), F("note").set("n"))  # the mirror has a version of its own
        ticket.version = (await raw(mirror) or {})["version"]
        await mirror.update(ticket, F("note").set("m"))

    class Reflecting(Repository[Any]):
        async def save(self, item: Any, *, condition: Any = None) -> Any:
            await reflect(item)
            item.title = "b"
            return await super().save(item, condition=condition)

    async def move(ticket: Any) -> Any:
        if not override:
            await reflect(ticket)
            ticket.title = "b"
        return ticket

    source = Reflecting(client, Versioned) if override else tickets
    assert (await source.rewrite(move, keep_updated_at=True)).written == 1
    after = await raw(tickets) or {}
    assert (after["title"], after["legacy"], after["updated_at"]) == ("b", "mine", before["updated_at"])
    assert "theirs" not in after


async def test_an_unbound_instance_is_not_another_tables(client: dynamoxy.Client) -> None:
    """One that comes back from another process, or was made by ``Model.from_item()``."""
    tickets = await make(client, Ticket, title="a")
    repaired = datetime(2020, 1, 1, tzinfo=UTC)

    def fix(ticket: Ticket) -> Ticket:
        ticket.updated_at = repaired
        return pickle.loads(pickle.dumps(ticket))

    assert (await tickets.rewrite(fix, keep_updated_at=True)).written == 1
    assert (await tickets.get_or_raise(Ticket.ticket_id.eq("1"), consistent=True)).updated_at == repaired

    async def refresh(ticket: Ticket) -> Ticket:
        await tickets.update(ticket, F("note").set("n"))
        ticket.title = "b"
        return pickle.loads(pickle.dumps(ticket))

    assert (await tickets.rewrite(refresh)).written == 1
    stored = await raw(tickets) or {}
    assert (stored["title"], stored["note"]) == ("b", "n")


@pytest.mark.parametrize("bound", [True, False])
@modelled
async def test_a_converted_item_replaces_the_one_that_was_read_or_is_refused(
    client: dynamoxy.Client, model: type[Any], bound: bool
) -> None:
    """``from_item()`` of a copy without the write id or version that the table has says nothing of what it has."""
    tickets = await make(client, model, title="a", note="n")
    await tickets.table.update(KEY, F("legacy").set("x"))

    def convert(ticket: Any) -> Any:
        item = {name: value for name, value in ticket.to_item().items() if name != "note"}
        return (tickets if bound else model).from_item({**item, "title": "b"})

    if model is not Unmarked:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await tickets.rewrite(convert)
        stored = await raw(tickets) or {}
        assert (stored["title"], stored["note"], stored["legacy"]) == ("a", "n", "x")
        return
    assert (await tickets.rewrite(convert)).written == 1
    stored = await raw(tickets) or {}
    assert stored["title"] == "b"
    assert not {"note", "legacy"} & stored.keys(), "it replaces the item"
    assert (await tickets.rewrite(convert)).written == 0


@pytest.mark.parametrize("bound", [True, False])
@modelled
async def test_an_older_copy_is_refused(client: dynamoxy.Client, model: type[Any], bound: bool) -> None:
    """Its write id or version says that the item is still that one, which it is not."""
    tickets = await make(client, model, title="old")
    backup = await raw(tickets) or {}
    await tickets.update(Ticket.ticket_id.eq("1"), F("title").set("broken"))

    def restore(ticket: Any) -> Any:
        return (tickets if bound else model).from_item(backup) if ticket.title == "broken" else None

    if model is Unmarked:  # nothing tells the two apart
        assert (await tickets.rewrite(restore)).written == 1
        return
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tickets.rewrite(restore)
    assert (await raw(tickets) or {})["title"] == "broken"


@pytest.mark.parametrize("changes", [True, False])
@pytest.mark.parametrize("ids", [True, False], ids=["ids", "no-ids"])
@pytest.mark.parametrize("model", [Ticket, Versioned, Unique], ids=lambda model: model.__name__)
async def test_an_instance_of_an_earlier_read_reverts_nothing(
    client: dynamoxy.Client, model: type[Any], ids: bool, changes: bool
) -> None:
    """A result that the function keeps, and returns again when another writer changed the item."""
    tickets = await make(client, model, title="a")
    if not ids:  # as older data, or another application's
        await tickets.table.update(KEY, F("_wid").remove(), F("version").remove())
    kept: list[Any] = []

    async def cached(ticket: Any) -> Any:
        if not kept:
            kept.append(ticket)
            ticket.title = "b" if changes else "a"
            await tickets.update(Ticket.ticket_id.eq("1"), F("note").set("theirs"))
        return kept[0]

    if changes or not (ids or model is Ticket):  # a missing version is written, too
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await tickets.rewrite(cached)
    else:  # it changes nothing of what it read, the first time: there is nothing to write
        assert (await tickets.rewrite(cached)).written == 0
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tickets.rewrite(cached)
    stored = await raw(tickets) or {}
    assert (stored["title"], stored["note"]) == ("a", "theirs")


async def test_a_function_that_converts_what_it_wrote_is_given_the_item_again(client: dynamoxy.Client) -> None:
    tickets = await make(client, Ticket, title="a")

    async def convert(ticket: Any) -> Any:
        if ticket.note is None:
            await tickets.update(Ticket.ticket_id.eq("1"), F("note").set("n"))
        return tickets.from_item({**(await raw(tickets) or {}), "title": "b"})

    assert (await tickets.rewrite(convert)).written == 1
    stored = await raw(tickets) or {}
    assert (stored["title"], stored["note"]) == ("b", "n")


@modelled
async def test_a_function_may_write_a_copy_and_return_it(client: dynamoxy.Client, model: type[Any]) -> None:
    tickets = await make(client, model, title="a")

    async def change(ticket: Any) -> Any:
        copied = copy.copy(ticket)
        await tickets.update(copied, F("note").set("n"))
        copied.title = "b"
        return copied

    if model is Unmarked:  # nothing tells that it was written
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await tickets.rewrite(change)
        return
    assert (await tickets.rewrite(change)).written == 1
    stored = await raw(tickets) or {}
    assert (stored["title"], stored["note"]) == ("b", "n")


async def test_a_function_that_mirrors_the_item_keeps_its_time(
    client_factory: Callable[..., dynamoxy.Client],
) -> None:
    client = client_factory()
    other = client_factory(table_prefix=f"{client.table_prefix}mirror-")
    await other.create_tables(Ticket)
    tickets, mirror = await make(client, Ticket, title="a"), other.model(Ticket)
    before = await raw(tickets)
    assert (await tickets.rewrite(mirror.put, keep_updated_at=True)).written == 0
    assert await raw(tickets) == before


async def test_a_function_that_mirrors_the_item_itself_changes_it_too(
    client_factory: Callable[..., dynamoxy.Client],
) -> None:
    client = client_factory()
    other = client_factory(table_prefix=f"{client.table_prefix}mirror-")
    await other.create_tables(Versioned)
    tickets, mirror = await make(client, Versioned, title="a"), other.model(Versioned)

    async def move(ticket: Any) -> Any:
        ticket.title = "b"
        return await mirror.put(ticket)

    assert (await tickets.rewrite(move)).written == 1
    assert [(await raw(each) or {})["title"] for each in (tickets, mirror)] == ["b", "b"]


@modelled
async def test_a_mirror_does_not_move_a_time_that_is_kept(
    client_factory: Callable[..., dynamoxy.Client], model: type[Any]
) -> None:
    client = client_factory()
    other = client_factory(table_prefix=f"{client.table_prefix}mirror-")
    await other.create_tables(model)
    await make(client, model, title="a")
    tickets = Mirroring(client, model)
    tickets.mirror, tickets.before = other.model(model), True
    before = await raw(tickets) or {}
    assert (await tickets.rewrite(lambda ticket: ticket, keep_updated_at=True)).written == 0

    def rename(ticket: Any) -> Any:
        ticket.title = "b"
        return ticket

    assert (await tickets.rewrite(rename, keep_updated_at=True)).written == 1
    after = await raw(tickets) or {}
    assert (after["title"], after["updated_at"]) == ("b", before["updated_at"])


async def test_a_rewrite_that_keeps_updated_at_may_repair_it(client: dynamoxy.Client) -> None:
    tickets = await make(client, Ticket)
    repaired = datetime(2020, 1, 1, tzinfo=UTC)

    def repair(ticket: Ticket) -> Ticket:
        ticket.updated_at = repaired
        return ticket

    assert (await tickets.rewrite(repair, keep_updated_at=True)).written == 1
    assert (await tickets.get_or_raise(Ticket.ticket_id.eq("1"), consistent=True)).updated_at == repaired
    assert (await tickets.rewrite(repair, keep_updated_at=True)).written == 0


class Entry(Model, table="edit-journal"):
    entry_id: Attr[str] = partition_key()


class Journaled(Repository[Any]):
    """Its ``save()`` writes the item and an entry of a journal in one transaction."""

    async def save(self, item: Any, *, condition: Any = None) -> Any:
        async with self.client.transaction() as tx:
            tx.save(item, condition=condition)
            tx.create(Entry(entry_id=uuid.uuid4().hex))
        return item


@pytest.mark.parametrize("applied", [True, False])
@modelled
async def test_a_cut_transaction_of_an_overridden_save_is_applied_once(
    client: dynamoxy.Client, model: type[Any], *, applied: bool
) -> None:
    await make(client, model, title="a")
    await client.create_tables(Entry)
    tickets = Journaled(client, model)
    ticket = await tickets.get_or_raise(Ticket.ticket_id.eq("1"), consistent=True)
    cut = True

    async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal cut
        if not cut or request.operation != "TransactWriteItems":
            return await call_next(request)
        cut = False
        if applied:
            await call_next(request)
        raise asyncio.CancelledError

    client.use(lose)
    with pytest.raises(asyncio.CancelledError):
        await tickets.patch(ticket, {"title": "b"}, fields=ALL_FIELDS)
    assert ticket.title == "a"
    assert (await tickets.patch(ticket, {"title": "b"}, fields=ALL_FIELDS)).title == "b"
    assert (await raw(tickets) or {})["title"] == "b"
    written = len(await client.model(Entry).scan(consistent=True).all())
    assert written == (2 if model is Unmarked and applied else 1), "a write id tells that it was made"


@changing
@modelled
async def test_an_overridden_save_that_writes_a_transaction_loses_nothing(
    client: dynamoxy.Client, model: type[Any], change: Change
) -> None:
    await make(client, model, title="a", tags={"x"})
    await client.create_tables(Entry)
    tickets = Journaled(client, model)
    changed = await change(tickets, {"title": "b"})
    if change is not rewrite:
        assert changed.title == "b"
    assert (await raw(tickets) or {})["title"] == "b"
    Watch(client, lambda: tickets.table.update(KEY, F("tags").set({"y"}), F("theirs").set(1)))
    await change(tickets, {"title": "c"})
    item = await raw(tickets) or {}
    assert (item["title"], item["tags"], item["theirs"]) == ("c", {"y"}, 1)
    assert len(await client.model(Entry).scan(consistent=True).all()) == 2


async def test_an_overridden_save_sees_the_condition_of_the_caller(client: dynamoxy.Client) -> None:
    await make(client, Ticket)
    tickets = Overridden(client, Ticket)
    tickets.journal = []
    condition = Ticket.status == "open"
    await tickets.patch(Ticket.ticket_id.eq("1"), {"title": "b"}, fields=ALL_FIELDS, condition=condition)
    ((_, seen),) = tickets.journal
    assert "'open'" in seen


@modelled
async def test_a_rewrite_may_keep_updated_at(client: dynamoxy.Client, model: type[Any]) -> None:
    tickets = await make(client, model, title="a")
    before = await raw(tickets)

    def rename(ticket: Any) -> Any:
        ticket.title += "b"
        return ticket

    assert (await tickets.rewrite(rename, keep_updated_at=True)).written == 1
    after = await raw(tickets)
    assert before is not None
    assert after is not None
    assert (after["title"], after["updated_at"]) == ("ab", before["updated_at"])
    for name in {"version", "_wid"} & after.keys():
        assert after[name] != before[name], "other writers still see the write"
    await tickets.rewrite(rename)
    assert (await raw(tickets) or {})["updated_at"] > before["updated_at"]


class Price(PydanticModel, table="edit-prices"):
    price_id: Annotated[str, PartitionKey()]
    currency: str = "EUR"
    amount: int = 0

    @pydantic.field_validator("amount", mode="before")
    @classmethod
    def parse(cls, value: Any, info: pydantic.ValidationInfo) -> Any:
        """Reads "12 EUR", with the help of another field."""
        return value.removesuffix(f" {info.data['currency']}") if isinstance(value, str) else value


async def test_a_patch_validates_with_the_other_fields_of_the_item(client: dynamoxy.Client) -> None:
    """Its validator converts the value only with the help of ``info.data`` (#422)."""
    await client.create_tables(Price)
    prices = client.model(Price)
    await prices.create(Price(price_id="1", currency="SEK"))
    key = dynamoxy.attr(Price.price_id).eq("1")
    assert (await prices.patch(key, {"amount": "12 SEK"}, fields=ALL_FIELDS)).amount == 12
    with pytest.raises(dynamoxy.ValidationError, match="amount"):
        await prices.patch(key, {"amount": "12 EUR"}, fields=ALL_FIELDS)


def test_the_deprecated_copy_warns_where_it_is_called() -> None:
    price = Price(price_id="1")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
        assert price.copy(update={"amount": 3}).amount == 3
    assert (__file__, line) in [(warning.filename, warning.lineno) for warning in caught]
