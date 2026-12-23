"""Unknown outcomes of writes that write unique guard items (issue #290, ADR 0036).

A write of a model with unique fields that sets, changes or removes a unique value writes its
item and guard items as one ``TransactWriteItems``. When the transaction's response is lost and
every later attempt is throttled, the outcome is unknown; the repository settles it by the write
id in the transaction's item, as it settles single writes (ADR 0016). Faults only exist in the
memory backend: these tests build their own memory client.
"""

from __future__ import annotations

import dataclasses
from collections.abc import AsyncIterator
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
from tests.models import User

OUTCOMES = [dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN, dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED]
UNKNOWN = [dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN]


class Handle(Model, table="unique-outcomes-handles"):
    """A unique value without a version: deletes have no condition but the guards'."""

    handle_id: Attr[str] = partition_key()
    handle: Attr[str | None] = field(default=None, unique=True)
    bio: Attr[str] = field(default="")


class Unmarked(Model, table="unique-outcomes-unmarked", write_ids=False):
    """A unique value in items that store no write id."""

    unmarked_id: Attr[str] = partition_key()
    handle: Attr[str] = field(unique=True)


@pytest.fixture
async def client() -> AsyncIterator[dynamoxy.Client]:
    policy = dynamoxy.RetryPolicy(
        max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0
    )
    async with testing.memory_client(retry=policy) as client:
        await client.create_tables(User, Handle, Unmarked)
        yield client


def lose_then_throttle(client: dynamoxy.Client) -> None:
    """The next transaction is applied and its response lost; the other attempts are throttled."""
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=2)


async def guard_owners(client: dynamoxy.Client, table: str) -> dict[str, Any]:
    """The guard items of a table: the unique value's key -> the key of the item that owns it."""
    items = [item async for item in client.table(table).scan(consistent=True)]
    return {
        next(value for value in item.values() if isinstance(value, str) and value.startswith("_unique#")): item[
            "_owner"
        ]
        for item in items
        if item.get("_type") == "_unique"
    }


async def test_writes_that_set_or_change_unique_values_settle(client: dynamoxy.Client) -> None:
    users = client.model(User)

    def events() -> Any:
        return testing.capture_events(client, "request.outcome_*")

    with events() as outcomes:
        lose_then_throttle(client)
        user = await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    assert [entry.kind for entry in outcomes] == OUTCOMES
    assert outcomes[1].fields["operation"] == "TransactWriteItems"
    assert user.is_loaded
    assert await guard_owners(client, "users") == {"_unique#User#email#ada@example.com": {"user_id": "u1"}}

    # save() that changes the unique value: the version is checked, the guards move.
    user.email = "ada@new.example.com"
    with events() as outcomes:
        lose_then_throttle(client)
        await users.save(user)
    assert [entry.kind for entry in outcomes] == OUTCOMES
    stored = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    assert (stored.email, stored.version) == ("ada@new.example.com", user.version)
    assert await guard_owners(client, "users") == {"_unique#User#email#ada@new.example.com": {"user_id": "u1"}}

    # update() that sets it returns the item as stored, and refreshes the instance.
    with events() as outcomes:
        lose_then_throttle(client)
        updated = await users.update(user, User.email.set("ada@third.example.com"), User.visits.add(1))
    assert [entry.kind for entry in outcomes] == OUTCOMES
    assert (updated.email, updated.visits) == ("ada@third.example.com", 1)
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).visits == 1, "applied once"
    assert await guard_owners(client, "users") == {"_unique#User#email#ada@third.example.com": {"user_id": "u1"}}

    # put() of a new instance, and update() by key.
    with events() as outcomes:
        lose_then_throttle(client)
        await users.put(User(user_id="u2", email="bob@example.com", name="Bob"))
        lose_then_throttle(client)
        by_key = await users.update(User.key(User.user_id.eq("u2")), User.email.set("bob@new.example.com"))
    assert [entry.kind for entry in outcomes] == OUTCOMES * 2
    assert by_key.email == "bob@new.example.com"
    assert len(await guard_owners(client, "users")) == 2


async def test_updates_that_remove_unique_values_settle(client: dynamoxy.Client) -> None:
    handles = client.model(Handle)
    handle = await handles.create(Handle(handle_id="h1", handle="ada"))
    with testing.capture_events(client, "request.outcome_*") as outcomes:
        lose_then_throttle(client)
        await handles.update(handle, Handle.handle.set(None))
    assert [entry.kind for entry in outcomes] == OUTCOMES
    assert handle.handle is None
    assert await guard_owners(client, "unique-outcomes-handles") == {}


async def test_deletes_settle_when_the_item_is_gone(client: dynamoxy.Client) -> None:
    handles = client.model(Handle)
    handle = await handles.create(Handle(handle_id="h1", handle="ada", bio="hi"))
    with testing.capture_events(client, "request.outcome_*") as outcomes:
        lose_then_throttle(client)
        deleted = await handles.delete(handle)
    assert [entry.kind for entry in outcomes] == OUTCOMES
    assert "deleted" in outcomes[1].message
    assert deleted is not None
    assert (deleted.handle_id, deleted.bio) == ("h1", "hi")
    assert not handle.is_loaded
    assert await guard_owners(client, "unique-outcomes-handles") == {}

    # By key: the delete reads the item first.
    await handles.create(Handle(handle_id="h2", handle="bob"))
    lose_then_throttle(client)
    assert await handles.delete(Handle.key(Handle.handle_id.eq("h2"))) is not None
    assert await handles.get(Handle.handle_id.eq("h2"), consistent=True) is None


async def test_conditional_deletes_stay_unknown(client: dynamoxy.Client) -> None:
    # A version or the caller's condition may have failed: an item that is gone does not tell.
    users, handles = client.model(User), client.model(Handle)
    user = await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    lose_then_throttle(client)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
        await users.delete(user)
    assert caught.value.item is None, "the item is gone"
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None

    await handles.create(Handle(handle_id="h1", handle="ada"))
    lose_then_throttle(client)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await handles.delete(Handle.key(Handle.handle_id.eq("h1")), condition=Handle.bio == "")


async def test_writes_that_were_not_applied_stay_unknown(client: dynamoxy.Client) -> None:
    # The transaction is canceled (the value is taken) and its answer lost: nothing was written,
    # and the item, which holds no id of this write, leaves the outcome unknown.
    users = client.model(User)
    await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    lose_then_throttle(client)
    with (
        testing.capture_events(client, "request.outcome_*") as outcomes,
        pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught,
    ):
        await users.create(User(user_id="u2", email="ada@example.com", name="Ada"))
    assert [entry.kind for entry in outcomes] == UNKNOWN
    assert caught.value.item is None
    assert await users.get(User.user_id.eq("u2"), consistent=True) is None

    # A save() whose version check fails: the stored item holds another write's id.
    user = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    stale = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    user.name = "Ada L."
    await users.save(user)
    stale.email = "ada@new.example.com"
    lose_then_throttle(client)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as unknown:
        await users.save(stale)
    assert unknown.value.item is not None
    assert unknown.value.item["email"] == "ada@example.com"


async def test_models_without_write_ids_stay_unknown(client: dynamoxy.Client) -> None:
    unmarked = client.model(Unmarked)
    lose_then_throttle(client)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await unmarked.create(Unmarked(unmarked_id="m1", handle="ada"))
    assert await unmarked.get(Unmarked.unmarked_id.eq("m1"), consistent=True) is not None, "applied"


async def test_transactions_of_model_writes_settle(client: dynamoxy.Client) -> None:
    users, handles = client.model(User), client.model(Handle)
    await handles.create(Handle(handle_id="h0", handle="old"))
    with testing.capture_events(client, "request.outcome_*") as outcomes:
        lose_then_throttle(client)
        async with client.transaction() as tx:
            tx.create(User(user_id="u1", email="ada@example.com", name="Ada"))
            tx.update(Handle.key(Handle.handle_id.eq("h0")), Handle.handle.set("new"))
            tx.delete(Handle.key(Handle.handle_id.eq("missing")), model=Handle)
    assert [entry.kind for entry in outcomes] == OUTCOMES
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).email == "ada@example.com"
    assert (await handles.get_or_raise(Handle.handle_id.eq("h0"), consistent=True)).handle == "new"
    assert len(await guard_owners(client, "users")) == 1

    # With an idempotency token: the transaction planned again stores the same ids, and sends the
    # same request (DynamoDB refuses another one with the token).
    user = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    user.email = "ada@new.example.com"
    lose_then_throttle(client)
    async with client.transaction(token="order-1") as tx:
        tx.save(user)
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).email == "ada@new.example.com"


async def test_transactions_store_ids_derived_from_their_token() -> None:
    async def commit(token: str | None) -> str:
        # A store of its own for each: the same token sends the same request to each.
        async with testing.memory_client() as client:
            await client.create_tables(Handle)
            async with client.transaction(token=token) as tx:
                tx.put(Handle(handle_id="h1", handle="ada"))
                tx.put(Handle(handle_id="h2", handle="bob"))
            first = await client.table("unique-outcomes-handles").get({"handle_id": "h1"}, consistent=True)
            second = await client.table("unique-outcomes-handles").get({"handle_id": "h2"}, consistent=True)
            assert first is not None
            assert second is not None
            assert first["_wid"] != second["_wid"]
            return first["_wid"]

    assert await commit("t-1") == await commit("t-1"), "derived from the token and the operation's position"
    assert len({await commit("t-1"), await commit("t-2"), await commit(None), await commit(None)}) == 4


async def test_transactions_of_deletes_stay_unknown(client: dynamoxy.Client) -> None:
    handles = client.model(Handle)
    await handles.create(Handle(handle_id="h1", handle="ada"))
    lose_then_throttle(client)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        async with client.transaction() as tx:
            tx.delete(Handle.key(Handle.handle_id.eq("h1")), model=Handle)
    assert await handles.get(Handle.handle_id.eq("h1"), consistent=True) is None


async def test_unique_repairs_settle_by_the_guard_item(client: dynamoxy.Client) -> None:
    handles = client.model(Handle)
    await handles.create(Handle(handle_id="h1", handle="ada"))
    await handles.create(Handle(handle_id="h2", handle="bob"))
    table = client.table("unique-outcomes-handles")
    await table.delete({"handle_id": "_unique#Handle#handle#ada"})  # a missing guard
    await table.put(  # an orphaned guard
        {
            "handle_id": "_unique#Handle#handle#cy",
            "_type": "_unique",
            "_owner": {"handle_id": "gone"},
            "_attribute": "handle",
        }
    )
    report = await handles.verify_unique()
    assert (len(report.missing), len(report.orphaned)) == (1, 1)
    for one in (dataclasses.replace(report, orphaned=()), dataclasses.replace(report, missing=())):
        with testing.capture_events(client, "request.outcome_*") as outcomes:
            lose_then_throttle(client)
            repaired = await handles.repair_unique(one)
        assert [entry.kind for entry in outcomes] == OUTCOMES
        assert (len(repaired.created) + len(repaired.deleted), repaired.skipped) == (1, ())
    assert (await handles.verify_unique()).ok
