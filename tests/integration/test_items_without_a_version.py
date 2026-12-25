"""Items stored before their model had a ``version()``: every write of a loaded instance checks that they have none yet.

As a ``save()`` always did (#559); each write gives the item its first version, so another writer's write is seen.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Annotated, Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, field, partition_key, testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


class Shelf(Model, table="early-shelves"):
    shelf: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    label: Attr[str] = field(default="")
    version: Attr[str | None] = dynamoxy.version()


class Badge(Model, table="early-badges"):
    """Written in transactions, with a guard item."""

    shelf: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    label: Attr[str] = field(default="", unique=True)
    version: Attr[str | None] = dynamoxy.version()


class Crate(dynamoxy.PydanticModel, table="early-crates"):
    shelf: Annotated[str, dynamoxy.PartitionKey()]
    count: int = 0
    label: str = ""
    version: Annotated[str | None, dynamoxy.Version()] = None


MODELS = (Shelf, Badge, Crate)


async def store(client: dynamoxy.Client, model: type[Any], shelf: str = "s1", **more: Any) -> dynamoxy.Repository[Any]:
    """Stores an item as the application did before it declared the version."""
    repository = client.model(model)
    await repository.create(model(shelf=shelf, label=f"of {shelf}"))
    item = await repository.table.get({"shelf": shelf}, consistent=True)
    assert item is not None
    del item["version"]
    await repository.table.put({**item, "count": 1, **more})
    return repository


async def stored(repository: dynamoxy.Repository[Any], shelf: str = "s1") -> dict[str, Any] | None:
    return await repository.table.get({"shelf": shelf}, consistent=True)


async def in_transaction(repository: dynamoxy.Repository[Any], operation: str, *arguments: Any) -> None:
    async with repository.client.transaction() as tx:
        getattr(tx, operation)(*arguments)


async def save(repository: dynamoxy.Repository[Any], one: Any) -> None:
    one.count = 7
    await repository.save(one)


async def update(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.update(one, repository.model_class.count.set(7))


async def add(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.update(one, repository.model_class.count.add(6))


async def update_with_token(repository: dynamoxy.Repository[Any], one: Any) -> None:
    token = (
        f"update-{repository.client.table_prefix}"  # each test's own: the emulator remembers them for all its tables
    )
    await repository.update(one, repository.model_class.count.set(7), token=token)


async def patch(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.patch(one, {"count": 7}, fields=["count"])


async def save_in_transaction(repository: dynamoxy.Repository[Any], one: Any) -> None:
    one.count = 7
    await in_transaction(repository, "save", one)


async def update_in_transaction(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await in_transaction(repository, "update", one, repository.model_class.count.set(7))


async def delete(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.delete(one)


async def delete_with_token(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.delete(one, token=f"delete-{repository.client.table_prefix}")


async def delete_in_transaction(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await in_transaction(repository, "delete", one)


async def delete_many(repository: dynamoxy.Repository[Any], one: Any) -> None:
    await repository.delete_many([one])


CHANGES = (save, update, add, update_with_token, patch, save_in_transaction, update_in_transaction)
DELETES = (delete, delete_with_token, delete_in_transaction, delete_many)


@pytest.fixture
async def tables(client: dynamoxy.Client) -> dynamoxy.Client:
    await client.create_tables(*MODELS)
    return client


def refused(error: BaseException) -> bool:
    """Whether another writer's write kept this one from being applied: as with any version."""
    conflicts = (dynamoxy.VersionConflictError, dynamoxy.ItemNotFoundError)  # the latter: an update of what is gone
    if isinstance(error, dynamoxy.ItemsNotDeletedError):
        return all(isinstance(failed.error, conflicts) for failed in error.failed)
    if isinstance(error, dynamoxy.TransactionCanceledError):
        return any(isinstance(one, conflicts) for one in error.errors)
    return isinstance(error, conflicts)


@pytest.mark.parametrize("version", [{}, {"version": None}], ids=["absent", "null"])
@pytest.mark.parametrize("write", CHANGES)
@pytest.mark.parametrize("model", MODELS)
async def test_a_write_gives_the_item_its_first_version(
    tables: dynamoxy.Client, model: type[Any], write: Callable[..., Awaitable[None]], version: dict[str, Any]
) -> None:
    repository = await store(tables, model, **version)
    one = await repository.get_or_raise({"shelf": "s1"}, consistent=True)
    assert one.version is None
    await write(repository, one)
    item = await stored(repository)
    assert item is not None
    assert (item["count"], one.count) == (7, 7)
    assert isinstance(item["version"], str)
    assert one.version == item["version"], "the instance holds it"
    one.label = "mine"
    await repository.save(one)


@pytest.mark.parametrize("write", DELETES)
@pytest.mark.parametrize("model", MODELS)
async def test_a_delete_goes_through_while_nobody_wrote_the_item(
    tables: dynamoxy.Client, model: type[Any], write: Callable[..., Awaitable[None]]
) -> None:
    repository = await store(tables, model)
    await write(repository, await repository.get({"shelf": "s1"}, consistent=True))
    assert await repository.table.scan(consistent=True).all() == []


@pytest.mark.parametrize("others", ["update", "delete"])
@pytest.mark.parametrize("write", CHANGES + DELETES)
@pytest.mark.parametrize("model", MODELS)
async def test_a_write_over_another_writers_is_refused(
    tables: dynamoxy.Client, model: type[Any], write: Callable[..., Awaitable[None]], others: str
) -> None:
    repository = await store(tables, model)
    one = await repository.get_or_raise({"shelf": "s1"}, consistent=True)
    if others == "update":
        await repository.update({"shelf": "s1"}, model.label.set("theirs"))
    else:
        await repository.delete({"shelf": "s1"})
    theirs = await repository.table.scan(consistent=True).all()
    with pytest.raises(dynamoxy.DynamoxyError) as caught:
        await write(repository, one)
    assert refused(caught.value), repr(caught.value)
    assert await repository.table.scan(consistent=True).all() == theirs


@pytest.mark.parametrize("model", MODELS)
async def test_one_of_two_writers_wins(tables: dynamoxy.Client, model: type[Any]) -> None:
    repository = await store(tables, model)
    ones = [await repository.get({"shelf": "s1"}, consistent=True) for _ in range(4)]
    answers = await asyncio.gather(*(add(repository, one) for one in ones), return_exceptions=True)
    item = await stored(repository)
    assert item is not None
    assert item["count"] == 1 + 6 * sum(answer is None for answer in answers)
    assert sum(answer is None for answer in answers) == 1
    assert all(answer is None or isinstance(answer, dynamoxy.DynamoxyError) for answer in answers)


@pytest.mark.parametrize("model", MODELS)
async def test_an_instance_that_was_made_checks_nothing(tables: dynamoxy.Client, model: type[Any]) -> None:
    """It knows of no item, so its update is one by key, as before."""
    repository = await store(tables, model)
    await repository.update({"shelf": "s1"}, model.count.set(2))  # with a version now
    made = model(shelf="s1", label="of s1")
    await repository.update(made, model.count.add(1))
    item = await stored(repository)
    assert item is not None
    assert item["count"] == 3
    await repository.delete(model(shelf="s1", label="of s1"))
    assert await stored(repository) is None


async def test_a_projection_that_did_not_read_the_version_checks_nothing(tables: dynamoxy.Client) -> None:
    repository = await store(tables, Shelf)
    await repository.update({"shelf": "s1"}, Shelf.label.set("theirs"))
    [one] = await repository.scan().project(Shelf.count, as_model=True).all()
    await repository.update(one, Shelf.count.set(5))
    item = await stored(repository)
    assert item is not None
    assert (item["count"], item["label"]) == (5, "theirs")


async def test_a_projection_that_read_that_there_is_none_checks_it(tables: dynamoxy.Client) -> None:
    repository = await store(tables, Shelf)
    [one] = await repository.scan().project(Shelf.count, Shelf.version, as_model=True).all()
    await repository.update({"shelf": "s1"}, Shelf.label.set("theirs"))
    with pytest.raises(dynamoxy.VersionConflictError):
        await repository.update(one, Shelf.count.set(5))


@pytest.mark.parametrize("theirs", [False, True], ids=["alone", "another writer between"])
@pytest.mark.parametrize("applied", [True, False], ids=["applied", "not applied"])
@pytest.mark.parametrize("write", CHANGES + DELETES)
@pytest.mark.parametrize("model", MODELS)
async def test_a_cut_write_made_again(
    model: type[Any], write: Callable[..., Awaitable[None]], *, applied: bool, theirs: bool
) -> None:
    """It is applied once, or refused; another writer's change between the two is never undone."""
    async with testing.memory_client(tables=MODELS, retry=dynamoxy.RetryPolicy(max_attempts=1)) as client:
        repository = await store(client, model)
        one = await repository.get_or_raise({"shelf": "s1"}, consistent=True)
        cut = False

        async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal cut
            if cut or request.operation not in {"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems"}:
                return await call_next(request)
            cut = True
            if applied:
                await call_next(request)
            raise asyncio.CancelledError

        client.use(lose)
        with pytest.raises(asyncio.CancelledError):
            await write(repository, one)
        assert cut
        if theirs:
            await repository.update({"shelf": "s1"}, model.label.set("theirs"), upsert=True)
        failed: BaseException | None = None
        try:
            await write(repository, one)
        except dynamoxy.DynamoxyError as error:
            failed = error
        item = await stored(repository)
        if theirs:
            assert item is not None or (failed is None and write in DELETES)
            if item is not None:
                assert item["label"] == "theirs"
                assert item["count"] in ({1, 7} if write in CHANGES else {0, 1})
                assert failed is None or refused(failed), repr(failed)
        else:
            # Another client.transaction() is another write (it has no token): it finds the version that the first left.
            again = applied and write in {save_in_transaction, update_in_transaction, delete_in_transaction}
            assert refused(failed) if again and failed is not None else failed is None, repr(failed)
            assert (item is None) if write in DELETES else (item is not None and item["count"] == 7)


class Ticket(Model, table="early-tickets"):
    """With a derived attribute, and written by older versions of the application still, which store no version."""

    shelf: Attr[str] = partition_key()
    status: Attr[str] = field(default="new")
    owner: Attr[str] = field(default="")
    count: Attr[int] = field(default=0)
    scope: Attr[str] = field(template="{status}#{owner}")
    version: Attr[str | None] = dynamoxy.version()


class NamedTicket(Ticket, table="early-named-tickets"):
    name: Attr[str] = field(unique=True)


TICKETS = pytest.mark.parametrize("model", [Ticket, NamedTicket])


async def store_ticket(client: dynamoxy.Client, model: type[Any]) -> tuple[dynamoxy.Repository[Any], Any]:
    await client.create_tables(model)
    tickets = client.model(model)
    await tickets.create(model(shelf="s1", owner="ada", **({"name": "n"} if model is NamedTicket else {})))
    await tickets.table.update({"shelf": "s1"}, F("version").remove())
    return tickets, await tickets.get_or_raise({"shelf": "s1"}, consistent=True)


async def set_status(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await tickets.update(one, Ticket.status.set("paid"))


async def set_status_with_a_token(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await tickets.update(one, Ticket.status.set("paid"), token=str(uuid.uuid4()))


async def set_status_in_a_transaction(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await in_transaction(tickets, "update", one, Ticket.status.set("paid"))


async def patch_status(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await tickets.patch(one, {"status": "paid"}, fields=["status"])


async def add_to_the_count(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await tickets.update(one, Ticket.count.add(1))


async def add_to_the_count_with_a_token(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await tickets.update(one, Ticket.count.add(1), token=str(uuid.uuid4()))


async def add_to_the_count_in_a_transaction(tickets: dynamoxy.Repository[Any], one: Any) -> None:
    await in_transaction(tickets, "update", one, Ticket.count.add(1))


UPDATES = pytest.mark.parametrize(
    "write",
    [
        set_status,
        set_status_with_a_token,
        set_status_in_a_transaction,
        patch_status,
        add_to_the_count,
        add_to_the_count_with_a_token,
        add_to_the_count_in_a_transaction,
    ],
)


@UPDATES
@TICKETS
async def test_a_writer_that_stores_no_version_is_seen(
    tables: dynamoxy.Client, model: type[Any], write: Callable[..., Awaitable[None]]
) -> None:
    """That the item has no version yet does not say that nothing changed in it."""
    tickets, one = await store_ticket(tables, model)
    await tickets.table.update({"shelf": "s1"}, F("owner").set("bo"), F("scope").set("new#bo"), F("count").set(5))
    try:
        await write(tickets, one)
    except (dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError):
        # A transaction or a token's request is not made anew: the caller tries again.
        await one.refresh()
        await write(tickets, one)
    item = await stored(tickets)
    assert item is not None
    assert (item["owner"], item["scope"]) == ("bo", f"{item['status']}#bo")
    assert (one.owner, one.count, one.version) == ("bo", item["count"], item["version"]), "it holds the item"
    one.status = "closed"
    await tickets.save(one)
    item = await stored(tickets) or {}
    assert (item["owner"], item["scope"]) == ("bo", "closed#bo")
    assert item["count"] >= 5


@UPDATES
@TICKETS
async def test_what_was_assigned_does_not_undo_a_writer_that_stores_no_version(
    tables: dynamoxy.Client, model: type[Any], write: Callable[..., Awaitable[None]]
) -> None:
    tickets, one = await store_ticket(tables, model)
    one.owner = "mine"
    await tickets.table.update({"shelf": "s1"}, F("owner").set("bo"), F("scope").set("new#bo"))
    try:
        await write(tickets, one)
    except (dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError):
        return  # nothing was stored
    with pytest.raises(dynamoxy.VersionConflictError):
        await tickets.save(one)
    item = await stored(tickets) or {}
    assert (item["owner"], item["scope"]) == ("bo", f"{item['status']}#bo")


async def lose_the_answer(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
    response = await call_next(request)
    if request.operation != "GetItem":
        raise asyncio.CancelledError
    return response


@pytest.mark.parametrize("when", ["before the update", "after it"])
@pytest.mark.parametrize("mode", ["save", "put", "create"])
@UPDATES
@TICKETS
async def test_a_put_that_finds_a_cut_update_does_not_undo_a_writer_that_stores_no_version(
    model: type[Any], write: Callable[..., Awaitable[None]], mode: str, when: str
) -> None:
    async with testing.memory_client(retry=dynamoxy.RetryPolicy(max_attempts=1)) as client:
        tickets, one = await store_ticket(client, model)
        if when == "before the update":
            one.owner = "mine"
        await tickets.table.update({"shelf": "s1"}, F("owner").set("bo"), F("scope").set("new#bo"))
        remove = client.use(lose_the_answer)
        try:
            await write(tickets, one)
        except (dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError):
            return  # nothing was stored: the instance is as it was read, and tells of no other writer
        except asyncio.CancelledError:
            pass
        remove()
        one.owner = "mine"
        with pytest.raises(dynamoxy.VersionConflictError if mode != "create" else dynamoxy.ConditionalCheckFailedError):
            await getattr(tickets, mode)(one)
        assert (await stored(tickets) or {})["owner"] == "bo"


@pytest.mark.parametrize("again", ["update", "token", "patch", "save", "put"])
async def test_a_later_value_of_ones_own_is_saved_after_a_cut_update(again: str) -> None:
    """The item holds what the cut update stored: that is no other writer's."""
    async with testing.memory_client(tables=(Shelf,), retry=dynamoxy.RetryPolicy(max_attempts=1)) as client:
        shelves = await store(client, Shelf)
        one = await shelves.get_or_raise(Shelf.shelf.eq("s1"), consistent=True)
        remove = client.use(lose_the_answer)
        with pytest.raises(asyncio.CancelledError):
            await shelves.update(one, Shelf.label.set("a"))
        remove()
        one.label = "b"
        match again:
            case "patch":
                await shelves.patch(one, {"count": 9}, fields=["count"])
            case "save" | "put":
                await getattr(shelves, again)(one)
            case _:
                await shelves.update(one, Shelf.count.add(1), token=str(uuid.uuid4()) if again == "token" else None)
        assert one.label == "b"
        await shelves.save(one)
        assert (await stored(shelves) or {})["label"] == "b"
