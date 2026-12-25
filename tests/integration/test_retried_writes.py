"""Writes cut after they were sent, then retried (ADR 0046), on every backend: applied exactly once.

Writes by key and transactions with an idempotency ``token=``, transactions without one settled by
their instances' next writes, and writes of one kind settled by a write of another kind.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import itertools
import os
import random
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, ClassVar

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
from dynamoxy import repository as repository_module
from dynamoxy.repository import _PENDING_WRITES
from tests import loops
from tests.integration.test_cancellation import cancel_at
from tests.models import Player, User


class Counter(Model, table="retried-counters"):
    """No version and no timestamps: a retried request with the same token is the same request."""

    counter_id: Attr[str] = partition_key()
    hits: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)


class Transfer(Model, table="retried-transfers"):
    transfer_id: Attr[str] = partition_key()
    amount: Attr[Decimal]


@pytest.fixture
async def tables(client: dynamoxy.Client) -> None:
    await client.create_tables(Player, Counter, Transfer, User)


_RUN = uuid.uuid4().hex[:8]


def t(name: str) -> str:
    """A token unique to this test run: DynamoDB's tokens are the account's, MiniStack's the emulator's."""
    test = os.environ.get("PYTEST_CURRENT_TEST", "")
    return f"{name}-{hashlib.sha256(f'{_RUN}{test}'.encode()).hexdigest()[:24]}"


def settled_events(client: dynamoxy.Client) -> list[dynamoxy.Event]:
    events: list[dynamoxy.Event] = []
    client.on("request.outcome_settled", events.append)
    return events


async def cut(client: dynamoxy.Client, operation: str, write: object, *, nth: int = 1) -> None:
    """Runs ``write`` (an awaitable) and cuts it once its ``nth`` ``operation`` was answered."""
    remove = client.use(cancel_at(operation, nth=nth, after=True))
    try:
        with pytest.raises(asyncio.CancelledError):
            await write  # type: ignore[misc]
    finally:
        remove()


# ---- writes by key with a token ------------------------------------------------------------------


@pytest.mark.usefixtures("tables")
async def test_an_update_by_key_with_a_token_is_applied_once_when_retried(client: dynamoxy.Client) -> None:
    players, counters = client.model(Player), client.model(Counter)
    await players.create(Player(player_id="p1", name="Ada"))
    await counters.create(Counter(counter_id="c1"))
    events = settled_events(client)
    # A versioned model with updated_at: the retry is another request (a later timestamp), which
    # DynamoDB refuses for the token; the item holding the token's write id settles it.
    await cut(
        client,
        "TransactWriteItems",
        players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(5), token=t("req-1")),
    )
    player = await players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(5), token=t("req-1"))
    assert player.score == 5
    # No timestamps: the same request again, which DynamoDB answers without applying it.
    action = Counter.log.append(["a"])
    await cut(
        client,
        "TransactWriteItems",
        counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), action, token=t("req-2")),
    )
    counter = await counters.update(
        Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), action, token=t("req-2")
    )
    assert (counter.hits, counter.log) == (1, ["a"])
    stored_player = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    stored_counter = await counters.get_or_raise(Counter.counter_id.eq("c1"), consistent=True)
    assert (stored_player.score, stored_player.version) == (5, player.version)
    assert (stored_counter.hits, stored_counter.log) == (1, ["a"])
    assert len(events) >= 1  # the mismatch was settled by the write id (an identical repeat emits nothing)
    # Another token is another update.
    again = await players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(5), token=t("req-3"))
    assert again.score == 10


async def test_an_update_by_key_with_a_token_whose_read_back_fails_says_it_may_be_applied() -> None:
    """The update was applied: the error of the read after it, which says to try again, would hide that."""
    client = testing.memory_client(tables=(Counter,), retry=dynamoxy.RetryPolicy.none())
    counters = client.model(Counter)
    await counters.create(Counter(counter_id="c1"))
    testing.inject_fault(client, operation="GetItem", error="ThrottlingException")
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="was applied") as caught:
        await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(1), token="req-1")
    assert not caught.value.retryable
    assert isinstance(caught.value.__cause__, dynamoxy.ThrottlingError)
    assert "c1" not in str(caught.value)
    # The same call with its token returns the item, and applies nothing again.
    counter = await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(1), token="req-1")
    assert counter.hits == 1


async def test_a_retry_with_a_token_whose_settling_read_fails_can_be_made_again() -> None:
    """Another request by its timestamp, which DynamoDB refuses for the token; only the item tells it is the same."""
    client = testing.memory_client(tables=(Player, Counter), retry=dynamoxy.RetryPolicy.none())
    players, unknown = client.model(Player), []
    client.on("request.outcome_unknown", unknown.append)
    await players.create(Player(player_id="p1", name="Ada"))

    async def add() -> Player:
        return await players.update(Player.player_id.eq("p1"), Player.score.add(5), token="req-1")

    for told in ("was applied", "made before"):
        # The first read is the plan's: the item its index key is rendered from.
        testing.inject_fault(client, operation="GetItem", error="ThrottlingException", after=1)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match=told):
            await add()
    assert len(unknown) == 2
    assert (await add()).score == 5

    # A delete stores no id: its items being gone tell.
    ada = await players.get_or_raise(Player.player_id.eq("p1"))
    await cut(client, "TransactWriteItems", players.delete(ada, token="req-2"))
    ada = Player(player_id="p1", name="Ada")
    testing.inject_fault(client, operation="GetItem", error="ThrottlingException")
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="made before"):
        await players.delete(ada, token="req-2")
    await players.delete(ada, token="req-2")


@pytest.mark.usefixtures("tables")
async def test_an_update_by_key_with_a_token_that_answered_is_not_applied_again(client: dynamoxy.Client) -> None:
    counters = client.model(Counter)
    await counters.create(Counter(counter_id="c1"))
    await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-1"))
    again = await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-1"))
    assert again.hits == 1
    # Another writer wrote the item since: the same request is still not applied again.
    await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(10))
    third = await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-1"))
    assert third.hits == 11


@pytest.mark.usefixtures("tables")
async def test_an_update_by_key_with_a_token_keeps_its_errors(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await players.update(Player.key(Player.player_id.eq("nobody")), Player.score.add(1), token=t("req-1"))
    await players.create(Player(player_id="p1", name="Ada"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await players.update(
            Player.key(Player.player_id.eq("p1")), Player.score.add(1), condition=Player.name == "Bo", token=t("req-2")
        )
    with pytest.raises(ValueError, match="1 to 36 characters"):
        await players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(1), token="")
    with pytest.raises(ValueError, match="1 to 36 characters"):
        await players.delete(Player.key(Player.player_id.eq("p1")), token="x" * 37)
    created = await players.update(
        Player.key(Player.player_id.eq("p2")),
        Player.name.set_if_not_exists("Bo"),
        Player.score.add(2),
        upsert=True,
        token=t("req-3"),
    )
    assert (created.name, created.score) == ("Bo", 2)


@pytest.mark.usefixtures("tables")
async def test_a_conditional_delete_by_key_with_a_token_succeeds_when_retried(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    await players.create(Player(player_id="p1", name="Ada"))
    condition = Player.name == "Ada"
    await cut(
        client,
        "TransactWriteItems",
        players.delete(Player.key(Player.player_id.eq("p1")), condition=condition, token=t("req-1")),
    )
    assert await players.delete(Player.key(Player.player_id.eq("p1")), condition=condition, token=t("req-1")) is None
    assert await players.get(Player.player_id.eq("p1"), consistent=True) is None
    # A unique model's delete deletes guard items too: the retry, planned on the missing item,
    # is another request. Deletes store no write id, and with a condition the first attempt may
    # as well have been refused and another writer have deleted the user: nothing tells (ADR 0056).
    users = client.model(User)
    await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    user_condition = User.name == "Ada"
    token = t("req-u")
    await cut(
        client,
        "TransactWriteItems",
        users.delete(User.key(User.user_id.eq("u1")), condition=user_condition, token=token),
    )
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await users.delete(User.key(User.user_id.eq("u1")), condition=user_condition, token=token)
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None
    # Without a condition, a user that is gone is all that the delete asks for.
    await users.create(User(user_id="u2", email="b@example.com", name="Bo"))
    token = t("req-u2")
    await cut(client, "TransactWriteItems", users.delete(User.key(User.user_id.eq("u2")), token=token))
    assert await users.delete(User.key(User.user_id.eq("u2")), token=token) is None
    assert await users.get(User.user_id.eq("u2"), consistent=True) is None
    # Without the token, the retry fails on the item its first attempt deleted.
    await players.create(Player(player_id="p2", name="Ada"))
    await cut(client, "DeleteItem", players.delete(Player.key(Player.player_id.eq("p2")), condition=condition))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await players.delete(Player.key(Player.player_id.eq("p2")), condition=condition)


@pytest.mark.usefixtures("tables")
async def test_an_instance_update_with_a_token_loaded_again_is_not_applied_twice(client: dynamoxy.Client) -> None:
    # The retry of a web request loads the instance again: it holds what the first attempt wrote,
    # and its update with the same token is settled rather than applied on top.
    players = client.model(Player)
    await players.create(Player(player_id="p1", name="Ada"))
    first = await players.get_or_raise(Player.player_id.eq("p1"))
    await cut(client, "TransactWriteItems", first.update(Player.score.add(3), token=t("req-1")))
    second = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert second.score == 3  # the first attempt was applied
    await second.update(Player.score.add(3), token=t("req-1"))
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (second.score, stored.score, stored.version) == (3, 3, second.version)


async def test_a_token_repeated_after_ten_minutes_is_refused_by_its_write_id() -> None:
    # DynamoDB forgets a token after 10 minutes; the write id derived from it still settles a
    # repeat when nothing wrote the item since (memory backend: its clock is the test's).
    async with testing.memory_client(tables=(Player, Counter)) as client:
        players, counters = client.model(Player), client.model(Counter)
        await players.create(Player(player_id="p1", name="Ada"))
        await counters.create(Counter(counter_id="c1"))
        testing.set_time(client, 1_000_000)
        await players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(1), token=t("req-1"))
        await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-2"))
        testing.advance_time(client, 11 * 60)
        events = settled_events(client)
        assert (
            await players.update(Player.key(Player.player_id.eq("p1")), Player.score.add(1), token=t("req-1"))
        ).score == 1
        assert (
            await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-2"))
        ).hits == 1
        assert len(events) == 2
        # Once another writer wrote the item, the repeat is a new update (the guide says so).
        await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(10))
        assert (
            await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-2"))
        ).hits == 12


@pytest.mark.usefixtures("tables")
async def test_a_token_used_for_another_write_is_refused(client: dynamoxy.Client) -> None:
    counters = client.model(Counter)
    await counters.create(Counter(counter_id="c1"))
    await counters.create(Counter(counter_id="c2"))
    await counters.update(Counter.key(Counter.counter_id.eq("c1")), Counter.hits.add(1), token=t("req-1"))
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await counters.update(Counter.key(Counter.counter_id.eq("c2")), Counter.hits.add(1), token=t("req-1"))
    assert (await counters.get_or_raise(Counter.counter_id.eq("c2"), consistent=True)).hits == 0


# ---- transactions --------------------------------------------------------------------------------


@pytest.mark.usefixtures("tables")
async def test_a_transaction_with_a_token_made_again_is_applied_once(client: dynamoxy.Client) -> None:
    players, transfers = client.model(Player), client.model(Transfer)
    await players.create(Player(player_id="p1", name="Ada"))

    async def pay(token: str) -> None:
        player = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)  # each attempt reads again
        async with client.transaction(token=token) as tx:
            tx.create(Transfer(transfer_id=token, amount=Decimal(10)))
            tx.update(player, Player.coins.add(-10))

    token = t("pay-1")
    await cut(client, "TransactWriteItems", pay(token))
    await pay(token)  # another request (version, timestamp): settled by the write ids
    await pay(token)
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert stored.coins == -10
    assert (await transfers.get_or_raise(Transfer.transfer_id.eq(token), consistent=True)).amount == 10


@pytest.mark.usefixtures("tables")
async def test_a_settled_transaction_leaves_its_instances_as_stored(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    await players.create(Player(player_id="p1", name="Ada"))
    first = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    async with client.transaction(token=t("tx-1")) as tx:
        tx.update(first, Player.score.add(2))
    second = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    async with client.transaction(token=t("tx-1")) as tx:  # the same token, on the instance as now stored
        tx.update(second, Player.score.add(2))
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.score, second.score, second.version) == (2, 2, stored.version)
    second.name = "Bo"
    await second.save()  # its version is the stored one


@pytest.mark.usefixtures("tables")
async def test_a_transaction_cut_after_it_was_sent_is_settled_by_its_instances_next_writes(
    client: dynamoxy.Client,
) -> None:
    players, users = client.model(Player), client.model(User)
    player = await players.create(Player(player_id="p1", name="Ada"))
    other = await players.create(Player(player_id="p2", name="Bo"))
    user = await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    events = settled_events(client)
    player.name = "Ada2"
    tx = client.transaction().save(player).update(other, Player.score.add(4)).delete(user)
    await cut(client, "TransactWriteItems", tx.commit())
    await player.save()  # settles the transaction's save of it, and writes it again
    await players.update(other, Player.score.add(4))  # the same update: not applied twice
    assert await users.delete(user) is not None  # the item is gone: deleted
    stored, stored_other = (
        await players.get_or_raise(Player.player_id.eq("p1"), consistent=True),
        await players.get_or_raise(Player.player_id.eq("p2")),
    )
    assert (stored.name, stored.version) == ("Ada2", player.version)
    assert (stored_other.score, other.score, stored_other.version) == (4, 4, other.version)
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None
    assert len(events) == 3


# ---- writes of one kind after a cut write of another ---------------------------------------------


@pytest.mark.usefixtures("tables")
async def test_a_save_after_a_cut_update_keeps_the_update_and_the_changes_since(client: dynamoxy.Client) -> None:
    players, counters = client.model(Player), client.model(Counter)
    player = await players.create(Player(player_id="p1", name="Ada"))
    counter = await counters.create(Counter(counter_id="c1"))
    events = settled_events(client)
    await cut(client, "UpdateItem", players.update(player, Player.score.add(3)))
    player.name = "Bo"  # changed after the update was called
    await player.save()
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.name, stored.score, stored.version) == ("Bo", 3, player.version)
    assert (player.name, player.score) == ("Bo", 3)
    # No version: the put requires that the update's write id is not stored, and settles it.
    await cut(client, "UpdateItem", counters.update(counter, Counter.hits.add(1), Counter.log.append(["x"])))
    await counter.save()
    stored_counter = await counters.get_or_raise(Counter.counter_id.eq("c1"), consistent=True)
    assert (stored_counter.hits, stored_counter.log, counter.hits) == (1, ["x"], 1)
    await cut(client, "UpdateItem", counters.update(counter, Counter.hits.add(1)))
    await counters.put(counter)
    assert (await counters.get_or_raise(Counter.counter_id.eq("c1"), consistent=True)).hits == 2
    assert len(events) == 3


@pytest.mark.usefixtures("tables")
async def test_an_update_after_a_cut_save_applies_once_on_top(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    player.name = "Bo"
    await cut(client, "PutItem", player.save())
    await player.update(Player.score.add(2))
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.name, stored.score, stored.version) == ("Bo", 2, player.version)


@pytest.mark.usefixtures("tables")
async def test_a_delete_after_a_cut_write_of_another_kind_deletes(client: dynamoxy.Client) -> None:
    players, users = client.model(Player), client.model(User)
    player = await players.create(Player(player_id="p1", name="Ada"))
    user = await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(2)))
    deleted = await player.delete()
    assert deleted is not None
    assert deleted.score == 2
    assert await players.get(Player.player_id.eq("p1"), consistent=True) is None
    user.name = "Bo"
    await cut(client, "PutItem", user.save())
    assert await user.delete() is not None
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None


@pytest.mark.usefixtures("tables")
async def test_a_settling_write_of_another_kind_that_is_cut_leaves_the_instance_as_it_was(
    client: dynamoxy.Client,
) -> None:
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(3)))
    player.name = "Bo"
    before = player.to_dict()
    await cut(client, "PutItem", player.save(), nth=2)  # the rewrite is cut
    assert player.to_dict() == before
    await player.save()  # settles whichever is stored
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.name, stored.score, stored.version) == ("Bo", 3, player.version)


@pytest.mark.usefixtures("tables")
async def test_a_save_after_a_cut_update_keeps_changes_made_in_place(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(5)))
    player.history.append("won")  # changed in place, after the update was called
    player.badges.add("gold")
    await player.save()
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.score, stored.history, stored.badges) == (5, ["won"], {"gold"})


@pytest.mark.usefixtures("tables")
async def test_a_transaction_put_does_not_replace_a_cut_update(client: dynamoxy.Client) -> None:
    # A transaction settles nothing: it is canceled rather than replace what the update did.
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(5)))
    with pytest.raises(dynamoxy.TransactionCanceledError):
        async with client.transaction() as tx:
            tx.put(player)
    assert (await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)).score == 5
    await players.put(player)  # alone, it settles the update
    assert (await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)).score == 5
    assert player.score == 5


@pytest.mark.usefixtures("tables")
async def test_a_refreshed_instance_has_nothing_pending(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(5)))
    await player.refresh()
    assert player.score == 5
    async with client.transaction() as tx:  # holds what the update did: not canceled
        tx.put(player)
    assert (await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)).score == 5


@pytest.mark.usefixtures("tables")
async def test_an_eventually_consistent_refresh_keeps_the_pending_writes(client: dynamoxy.Client) -> None:
    # Its read may predate the cut write: the next write still settles it.
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(5)))
    await player.refresh(consistent=False)
    state = dynamoxy.schema_of(Player).state(player)
    assert state is not None
    assert state.pending


@pytest.mark.usefixtures("tables")
async def test_a_cut_rewrite_that_settled_an_update_keeps_the_update_when_settled(client: dynamoxy.Client) -> None:
    # A save() settles a cut update() and its rewrite is cut too: the save after it writes the
    # rewrite's item (the update's effect included) with what changed since, not the stale values.
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.badges.add({"gold"})))
    await cut(client, "PutItem", player.save(), nth=2)
    assert player.badges == set()  # as it was before the call
    player.name = "Bo"
    await player.save()
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.name, stored.badges, stored.version) == ("Bo", {"gold"}, player.version)


@pytest.mark.usefixtures("tables")
async def test_a_write_that_settles_its_earlier_attempt_runs_its_hooks_once_but_for_before_save(
    client: dynamoxy.Client,
) -> None:
    players = client.model(Player)
    calls: list[str] = []
    for kind in ("before_save", "before_update", "before_delete", "after_save", "after_update", "after_delete"):
        client.hook(kind, Player)(lambda player, context, kind=kind: calls.append(kind))
    player = await players.create(Player(player_id="p1", name="Ada"))
    player.name = "Bo"
    await cut(client, "PutItem", player.save())
    calls.clear()
    player.name = "Cy"  # a rewrite on the version the cut save stored
    await player.save()  # whose hook sees the item it stores, too
    assert calls == ["before_save", "before_save", "after_save"]
    await cut(client, "UpdateItem", player.update(Player.score.add(1)))
    calls.clear()
    await player.update(Player.history.append(["x"]))  # another update, applied on the item the cut one left
    assert calls == ["before_update", "after_update"]
    await cut(client, "UpdateItem", player.update(Player.score.add(1)))
    calls.clear()
    await player.delete()  # made again on the item the cut update left
    assert calls == ["before_delete", "after_delete"]
    assert await players.get(Player.player_id.eq("p1"), consistent=True) is None


@pytest.mark.usefixtures("tables")
async def test_a_retried_save_that_moves_a_unique_value_again_frees_every_value_it_left(
    client: dynamoxy.Client,
) -> None:
    users = client.model(User)
    user = await users.create(User(user_id="u1", email="a@example.com", name="A"))
    user.email = "b@example.com"
    await cut(client, "TransactWriteItems", user.save())  # applied: the guard moved from a to b
    user.email = "c@example.com"
    await user.save()  # settles the cut save, and moves the guard from b to c
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).email == "c@example.com"
    await users.create(User(user_id="u2", email="a@example.com", name="B"))
    await users.create(User(user_id="u3", email="b@example.com", name="C"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(User(user_id="u4", email="c@example.com", name="D"))


@pytest.mark.usefixtures("tables")
async def test_a_save_or_delete_after_a_cut_update_of_a_unique_value_keeps_the_guards_right(
    client: dynamoxy.Client,
) -> None:
    users = client.model(User)
    user = await users.create(User(user_id="u1", email="a@example.com", name="A"))
    await cut(client, "TransactWriteItems", user.update(User.email.set("b@example.com")))
    user.name = "Z"
    await user.save()
    stored = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    assert (stored.email, stored.name, user.email) == ("b@example.com", "Z", "b@example.com")
    await users.create(User(user_id="u2", email="a@example.com", name="B"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(User(user_id="u3", email="b@example.com", name="C"))
    await cut(client, "TransactWriteItems", user.update(User.email.set("c@example.com")))
    await user.delete()
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None
    await users.create(User(user_id="u3", email="b@example.com", name="C"))
    await users.create(User(user_id="u4", email="c@example.com", name="D"))


@pytest.mark.usefixtures("tables")
async def test_a_write_with_a_token_of_an_instance_settles_its_own_cut_write(
    client: dynamoxy.Client,
) -> None:
    players = client.model(Player)
    calls: list[str] = []
    client.hook("before_update", Player)(lambda player, context: calls.append("before_update"))
    client.hook("before_delete", Player)(lambda player, context: calls.append("before_delete"))
    events = settled_events(client)
    player = await players.create(Player(player_id="p1", name="Ada"))
    await cut(client, "UpdateItem", player.update(Player.score.add(3)))
    # The same update with a token: the cut one was applied, and is not applied again.
    await player.update(Player.score.add(3), token=t("same"))
    assert ((await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)).score, player.score) == (3, 3)
    await cut(client, "UpdateItem", player.update(Player.score.add(1)))
    calls.clear()
    # Another update with a token: made on the item the cut one left, its hooks run once.
    await player.update(Player.history.append(["x"]), token=t("other"))
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.score, stored.history, player.score, player.version) == (4, ["x"], 4, stored.version)
    assert calls == ["before_update"]
    await cut(client, "UpdateItem", player.update(Player.score.add(1)))
    calls.clear()
    assert await player.delete(token=t("delete")) is None
    assert await players.get(Player.player_id.eq("p1"), consistent=True) is None
    assert calls == ["before_delete"]
    # A delete with a token after a cut delete returns as deleted.
    player = await players.create(Player(player_id="p2", name="Bo"))
    await cut(client, "DeleteItem", player.delete())
    assert await player.delete(token=t("del-2")) is None
    assert len(events) == 4


@pytest.mark.usefixtures("tables")
async def test_a_field_assigned_while_a_cut_write_was_in_flight_is_a_change_since(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))

    async def rename_in_flight(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "UpdateItem":
            player.name = "Bo"  # another task that shares the instance, while the update is sent
        return await call_next(request)

    remove = client.use(rename_in_flight)
    await cut(client, "UpdateItem", player.update(Player.score.add(3)))
    remove()
    await player.save()  # settles the update, and keeps the name assigned since it was called
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.name, stored.score, player.name) == ("Bo", 3, "Bo")


# ---- settling transactions: what the items show ---------------------------------------------------


class Ticket(Model, table="retried-tickets"):
    """A version and no timestamps: planned again with its token, a write is the same request."""

    ticket_id: Attr[str] = partition_key()
    seat: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


class Unmarked(Model, table="retried-tickets", write_ids=False):
    """Items that store no write id."""

    ticket_id: Attr[str] = partition_key()
    seat: Attr[str] = field(default="")


NO_DELAYS = dynamoxy.RetryPolicy(max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0)


def lose_then_throttle(client: dynamoxy.Client) -> None:
    """The next transaction is applied and its response lost; its other attempts are throttled."""
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=2)


@pytest.mark.parametrize("kind", ["create", "put", "save", "update"])
async def test_a_versioned_write_planned_again_with_its_token_is_the_same_request(
    client: dynamoxy.Client, kind: str
) -> None:
    await client.create_tables(Ticket)
    sent: list[object] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems":
            sent.append(request.params["transact_items"])
        return await call_next(request)

    if kind == "update":
        await client.model(Ticket).create(Ticket(ticket_id="t1"))
    client.use(record)
    for _ in range(2):
        tx = client.transaction(token=t("same"))
        ticket = Ticket(ticket_id="t1", seat="7A")
        match kind:
            case "create":
                tx.create(ticket)
            case "put":
                tx.put(ticket)
            case "save":
                tx.save(ticket)
            case _:
                tx.update(Ticket.key(Ticket.ticket_id.eq("t1")), Ticket.seat.set("7A"))
        await tx.commit()  # the second is answered as the first: DynamoDB refuses another request
    assert sent[0] == sent[1]
    assert (await client.model(Ticket).get_or_raise(Ticket.ticket_id.eq("t1"), consistent=True)).seat == "7A"


async def test_a_repeated_put_does_not_replace_a_later_write_of_its_transaction() -> None:
    # After DynamoDB forgot the token: an item that still holds the id settles the repeat as a
    # whole, so its other writes are not applied over what other writers stored since.
    async with testing.memory_client(tables=(Counter,)) as client:
        counters = client.model(Counter)
        testing.set_time(client, 1_000_000)

        async def request() -> None:
            async with client.transaction(token="tx-1") as tx:
                tx.put(Counter(counter_id="c1", hits=1))
                tx.update(Counter.key(Counter.counter_id.eq("c2")), Counter.hits.add(1), upsert=True)

        await request()
        await counters.update(Counter.key(Counter.counter_id.eq("c2")), Counter.hits.add(10))
        testing.advance_time(client, 11 * 60)
        await request()
        assert (await counters.get_or_raise(Counter.counter_id.eq("c2"))).hits == 11, "applied once"


@pytest.mark.parametrize("later", [True, False], ids=["later", "same-instant"])
async def test_a_transactions_instance_never_overwrites_an_item_written_since(
    client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch, later: bool
) -> None:
    """The clock is the test's: with an equal ``updated_at`` the repeat is the same request to DynamoDB.

    A later repeat is another request, which the write ids settle: the items are read, and an
    instance whose item is another writer's forgets its stored copy. The same request is answered
    by DynamoDB as applied, so its instances hold what the transaction wrote (ADR 0046).
    """
    now = datetime(2026, 1, 1, tzinfo=UTC)
    monkeypatch.setattr(client, "_utcnow", lambda: now)
    events = settled_events(client)
    await client.create_tables(Player)
    players = client.model(Player)
    for player_id in ("p0", "p1", "p2"):
        await players.create(Player(player_id=player_id, name="Ada"))

    async def load(player_id: str) -> Player:
        return await players.get_or_raise(Player.player_id.eq(player_id), consistent=True)

    async def request(gone: Player, first: Player, second: Player) -> None:
        async with client.transaction(token=t("tx-1")) as tx:
            tx.delete(gone).update(first, Player.score.add(1)).update(second, Player.score.add(1))

    gone = await load("p0")
    stale_first, stale_second = await load("p1"), await load("p2")
    await request(await load("p0"), await load("p1"), await load("p2"))
    # Another writer writes p2; the request is made again with instances read before the first.
    await players.update(Player.key(Player.player_id.eq("p2")), Player.name.set("Bo"))
    if later:
        now += timedelta(milliseconds=1)
    await request(gone, stale_first, stale_second)
    assert len(events) == later
    first, second = await load("p1"), await load("p2")
    assert (first.score, second.score) == (1, 1), "applied once"
    assert (stale_first.score, stale_first.version, stale_first.is_loaded) == (1, first.version, True)
    assert stale_second.is_loaded is not later, "forgotten once it was read as another writer's"
    assert not gone.is_loaded
    with pytest.raises(dynamoxy.VersionConflictError):
        await stale_second.save()
    assert (await load("p2")).name == "Bo"


async def test_a_token_of_deletes_settles_only_when_every_item_is_gone(client: dynamoxy.Client) -> None:
    # Two deletes that are another request when made again (no guard items are left to delete).
    await client.create_tables(User)
    users = client.model(User)
    for user_id in ("u1", "u2"):
        await users.create(User(user_id=user_id, email=f"{user_id}@example.com", name="Ada"))

    async def request() -> None:
        async with client.transaction(token=t("tx-1")) as tx:
            for user_id in ("u1", "u2"):
                tx.delete(User.key(User.user_id.eq(user_id)), model=User)

    await request()
    await request()
    await users.create(User(user_id="u2", email="new@example.com", name="Bo"))  # not what the token's transaction left
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await request()
    assert await users.exists(User.user_id.eq("u2"), consistent=True)


async def test_a_write_of_another_kind_with_a_used_token_does_not_settle_by_missing_items(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Counter)
    counters = client.model(Counter)
    async with client.transaction(token=t("tx-1")) as tx:
        tx.put(Counter(counter_id="c1"))
    other = client.transaction(token=t("tx-1"))
    other.delete(Counter.key(Counter.counter_id.eq("c8")), model=Counter)
    other.put(Counter(counter_id="c9"))
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await other.commit()
    assert not await counters.exists(Counter.counter_id.eq("c9"), consistent=True)


async def test_an_unknown_commit_settles_by_any_item_that_stores_an_id() -> None:
    async with testing.memory_client(tables=(Ticket,), retry=NO_DELAYS) as client:
        tickets, unmarked = client.model(Ticket), client.model(Unmarked)
        await tickets.create(Ticket(ticket_id="t0"))
        events = settled_events(client)
        lose_then_throttle(client)
        async with client.transaction() as tx:  # the first two store no id
            tx.delete(Ticket.key(Ticket.ticket_id.eq("t0")), model=Ticket)
            tx.put(Unmarked(ticket_id="t1"))
            tx.create(Ticket(ticket_id="t2"))
        assert len(events) == 1
        # Without any id in its items, it stays unknown, whatever they hold.
        lose_then_throttle(client)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            async with client.transaction() as tx:
                tx.put(Unmarked(ticket_id="t3"))
        assert await unmarked.exists(Unmarked.ticket_id.eq("t3"))


async def test_a_commit_whose_settling_read_fails_stays_pending_on_its_instances() -> None:
    async with testing.memory_client(tables=(Ticket, Counter), retry=NO_DELAYS) as client:
        tickets = client.model(Ticket)
        ticket = await tickets.create(Ticket(ticket_id="t1"))
        ticket.seat = "7A"
        lose_then_throttle(client)
        testing.inject_fault(client, operation="GetItem", error="throttling", times=3)
        tx = client.transaction().put(Unmarked(ticket_id="t2"))  # stores no id: nothing pending
        tx.put(Counter(counter_id="c1")).save(ticket)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):  # not the read's ThrottlingError
            await tx.commit()
        testing.clear_faults(client)
        ticket.seat = "8B"
        await ticket.save()  # its version is the lost commit's: settled, not a VersionConflictError
        assert (await tickets.get_or_raise(Ticket.ticket_id.eq("t1"))).seat == "8B"


async def test_reads_that_plan_or_settle_a_write_are_strongly_consistent() -> None:
    # An eventually consistent read may miss the write it looks for, and plan guards on old values.
    async with testing.memory_client(tables=(User, Ticket, Counter), retry=NO_DELAYS) as client:
        reads: list[bool] = []

        async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "GetItem":
                reads.append(request.params["consistent_read"])
            return await call_next(request)

        client.use(record)
        users, counters = client.model(User), client.model(Counter)

        async def read_by(write: object) -> list[bool]:
            reads.clear()
            await write  # type: ignore[misc]
            return list(reads)

        async def settled_transaction() -> None:
            lose_then_throttle(client)
            async with client.transaction() as tx:
                tx.put(Counter(counter_id="c1"))

        async def repeated_transaction(hits: int) -> None:
            async with client.transaction(token="tx-1") as tx:
                tx.put(Counter(counter_id="c2", hits=hits))

        async def repeated_delete() -> None:
            async with client.transaction(token="tx-2") as tx:
                tx.delete(User.key(User.user_id.eq("u0")), model=User)

        async def settled_put() -> None:
            testing.inject_fault(client, operation="PutItem", lose_response=True)
            testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
            await counters.put(Counter(counter_id="c3"))

        by_key = User.key(User.user_id.eq("u1"))
        await repeated_transaction(1)
        assert await read_by(settled_transaction()) == [True]
        assert await read_by(repeated_transaction(2)) == [True, True]
        await users.create(User(user_id="u0", email="zero@example.com", name="Zoe"))
        await repeated_delete()
        assert await read_by(repeated_delete()) == [True, True]  # to plan its guards, and to settle it
        assert await read_by(settled_put()) == [True]
        assert await read_by(users.put(User(user_id="u1", email="a@example.com", name="Ada"))) == [True]
        assert await read_by(users.update(by_key, User.email.set("b@example.com"))) == [True, True]
        assert await read_by(users.delete(by_key)) == [True]


async def test_a_unique_write_whose_settling_read_fails_stays_unknown_and_settles_later() -> None:
    async with testing.memory_client(tables=(User,), retry=NO_DELAYS) as client:
        users = client.model(User)
        user = User(user_id="u1", email="ada@example.com", name="Ada")
        lose_then_throttle(client)
        testing.inject_fault(client, operation="GetItem", error="throttling", times=3)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):  # not the read's ThrottlingError
            await users.create(user)
        testing.clear_faults(client)
        events = settled_events(client)
        await users.create(user)  # its own item: created, not an ItemAlreadyExistsError
        assert len(events) == 1
        assert (await users.verify_unique()).ok


async def test_a_unique_update_settled_by_its_read_returns_the_stored_item() -> None:
    async with testing.memory_client(tables=(User,), retry=NO_DELAYS) as client:
        users = client.model(User)
        await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
        by_key = User.key(User.user_id.eq("u1"))
        await client.table("users").update({"user_id": "u1"}, dynamoxy.F("name").set("Countess"))
        lose_then_throttle(client)
        updated = await users.update(by_key, User.email.set("countess@example.com"))
        assert (updated.name, updated.email) == ("Countess", "countess@example.com")
        user = await users.get_or_raise(by_key)
        await client.table("users").update({"user_id": "u1"}, dynamoxy.F("name").set("Ada King"))
        lose_then_throttle(client)
        assert await users.update(user, User.email.set("lovelace@example.com")) is user
        assert (user.name, user.email) == ("Ada King", "lovelace@example.com"), "as the read found it"
        assert (await users.verify_unique()).ok


async def test_a_create_made_again_with_other_values_keeps_its_condition(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    tickets = client.model(Ticket)
    ticket = Ticket(ticket_id="t1", seat="1A")
    await cut(client, "PutItem", tickets.create(ticket))
    ticket.seat = "2B"
    refused = Ticket.seat == "9Z"  # of the item the cut attempt created
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tickets.create(ticket, condition=refused)
    stored = await tickets.get_or_raise(Ticket.ticket_id.eq("t1"), consistent=True)
    assert stored.seat == "1A"


class Audited(Model, table="retried-audited"):
    audit_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="")
    ran: ClassVar[list[str]] = []

    @dynamoxy.after_save
    def after_save(self) -> None:
        self.ran.append("save")

    @dynamoxy.after_update
    def after_update(self) -> None:
        self.ran.append("update")

    @dynamoxy.after_delete
    def after_delete(self) -> None:
        self.ran.append("delete")


async def test_a_write_settled_by_its_repetition_returns_and_runs_its_after_hooks_once(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Audited)
    repository, events = client.model(Audited), settled_events(client)
    Audited.ran.clear()
    item = Audited(audit_id="a1")
    await cut(client, "PutItem", repository.create(item))
    assert Audited.ran == [], "the cut write's hooks did not run"
    assert await repository.create(item) is item
    assert Audited.ran == ["save"]

    await cut(client, "UpdateItem", repository.update(item, Audited.note.set("n")))
    assert await repository.update(item, Audited.note.set("n")) is item
    assert (item.note, Audited.ran) == ("n", ["save", "update"])
    # Nothing is pending any more: the same update made once more is another update.
    assert await repository.update(item, Audited.note.set("n")) is item
    assert Audited.ran == ["save", "update", "update"]

    await cut(client, "DeleteItem", repository.delete(item))
    await repository.delete(item)
    assert Audited.ran == ["save", "update", "update", "delete"]
    assert not await repository.exists(Audited.audit_id.eq("a1"), consistent=True)
    assert len(events) >= 2


@pytest.mark.usefixtures("tables")
async def test_an_update_of_a_versioned_instance_that_was_never_loaded_is_applied_once(client: dynamoxy.Client) -> None:
    """It checks no version, so only the write id tells that the cut update was applied."""
    users = client.model(User)
    await users.create(User(user_id="u1", email="ada@x", name="Ada"))
    unloaded = User(user_id="u1", email="ada@x", name="Ada")
    assert unloaded.version is None
    await cut(client, "UpdateItem", users.update(unloaded, User.visits.add(1)))
    assert await users.update(unloaded, User.visits.add(1)) is unloaded
    assert unloaded.visits == 1
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).visits == 1

    # Another update than the cut one is applied on the item that one left.
    unloaded = User(user_id="u1", email="ada@x", name="Ada")
    await cut(client, "UpdateItem", users.update(unloaded, User.visits.add(1)))
    await users.update(unloaded, User.visits.add(5))
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).visits == 7


# ---- cut writes still on their way ---------------------------------------------------------------


class Memo(Model, table="retried-memos"):
    memo_id: Attr[str] = partition_key()
    note: Attr[str]
    seen: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


class Slip(Model, table="retried-slips"):
    """Written by transactions, with its guards."""

    memo_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True, default="c")
    note: Attr[str]
    seen: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


class Late:
    """Middleware that cuts writes: ``script`` says what happens to each of the next ones."""

    WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems"})

    def __init__(self) -> None:
        self.script: list[str] = []
        self.on_their_way: list[tuple[dynamoxy.Request, dynamoxy.CallNext]] = []
        self.next_read: BaseException | None = None
        self.reads_before = 0  # that are let through before next_read
        self.before_read: Callable[[], Awaitable[object]] | None = None

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "GetItem" and self.before_read is not None:
            before, self.before_read = self.before_read, None
            await before()
        if request.operation == "GetItem" and self.next_read is not None:
            if self.reads_before:
                self.reads_before -= 1
                return await call_next(request)
            failed, self.next_read = self.next_read, None
            raise failed
        step = self.script.pop(0) if self.script and request.operation in self.WRITES else ""
        if step == "cut on its way":  # it was sent, and reaches DynamoDB later
            self.on_their_way.append((request, call_next))
            raise asyncio.CancelledError
        if step == "after the late one":
            late, call_late = self.on_their_way.pop()
            await call_late(late)
        if step == "refused":
            raise dynamoxy.ThrottlingError("slow down")
        if step == "lost":
            raise dynamoxy.WriteOutcomeUnknownError("no answer")
        response = await call_next(request)
        if step == "applied and cut":
            raise asyncio.CancelledError
        if step == "applied, read cut":
            self.next_read = asyncio.CancelledError()
        if step == "applied, second read cut":
            self.next_read, self.reads_before = asyncio.CancelledError(), 1
        if step == "applied, read refused":
            self.next_read = dynamoxy.ThrottlingError("slow down")
        return response

    async def land(self) -> None:
        """The request on its way reaches DynamoDB."""
        request, call_next = self.on_their_way.pop()
        await call_next(request)


async def _write_note(repository: dynamoxy.Repository[Any], memo: Memo | Slip, kind: str, note: str) -> None:
    model = type(memo)
    if kind in ("create", "save"):
        memo.note = note
        await (repository.create(memo) if kind == "create" else repository.save(memo))
    elif kind.startswith("update"):
        await repository.update(memo, model.note.set(note), token=t("late") if "token" in kind else None)
    else:
        await repository.delete(memo, token=t("late") if "token" in kind else None)


@pytest.mark.parametrize(
    ("cut_kind", "kind"),
    [
        ("save", "create"),  # an update() of an instance that was never loaded checks no version
        *itertools.product(["save", "update"], ["save", "update", "update(token=)", "delete", "delete(token=)"]),
        *itertools.product(["delete"], ["delete", "delete(token=)"]),
    ],
)
@pytest.mark.parametrize("model", [Memo, Slip])
async def test_a_cut_write_that_lands_while_an_earlier_one_is_settled_is_settled_too(
    client: dynamoxy.Client,
    backend: str,
    request: pytest.FixtureRequest,
    model: type[Memo | Slip],
    cut_kind: str,
    kind: str,
) -> None:
    """Only this instance writes the item: its own late write is no other writer's conflict."""
    await client.create_tables(model)
    late, repository = Late(), client.model(model)
    client.use(late)
    memo = model(memo_id="m1", note="0")
    first = "create" if kind == "create" else "save"
    if first == "save":
        await repository.create(memo)

    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await (repository.create(memo) if first == "create" else _write_note(repository, memo, "save", "1"))
    # This one finds the first applied, and is cut as it writes on top of it.
    late.script = ["", "cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await _write_note(repository, memo, cut_kind, "2")
    memo.seen = 7  # changed since: saved by the writes that store the instance
    # So does this one, and the second lands just before it writes on top of the first.
    late.script = ["", "after the late one"]
    events = settled_events(client)
    await (repository.create(memo) if kind == "create" else _write_note(repository, memo, kind, "3"))

    assert not late.on_their_way
    assert not late.script
    assert len(events) == 2
    stored = await repository.get({"memo_id": "m1"}, consistent=True)
    if kind.startswith("delete"):
        assert stored is None
        return
    assert stored is not None
    assert (stored.note, stored.version) == (memo.note, memo.version)
    if kind in ("create", "save"):
        assert stored.seen == 7
    assert stored.note == ("2" if kind == "create" else "3")
    await _write_note(repository, memo, "save", "4")  # nothing is left to settle, and nothing in its way
    assert len(events) == 2


async def test_a_write_cut_after_it_settled_a_late_one_is_settled_by_the_next(client: dynamoxy.Client) -> None:
    await client.create_tables(Memo)
    late, repository = Late(), client.model(Memo)
    client.use(late)
    memo = await repository.create(Memo(memo_id="m1", note="0"))
    for script, note in (
        (["applied and cut"], "1"),
        (["", "cut on its way"], "2"),
        (["", "after the late one", "applied and cut"], "3"),
    ):
        late.script = script
        with pytest.raises(asyncio.CancelledError):
            await _write_note(repository, memo, "save", note)
        assert not late.script
    await memo.update(Memo.seen.add(1))
    stored = await repository.get(Memo.memo_id.eq("m1"), consistent=True)
    assert stored is not None
    assert (stored.note, stored.seen, stored.version) == ("3", 1, memo.version)


@pytest.mark.parametrize("first", ["update", "create"])
async def test_a_write_that_settled_the_same_one_leaves_only_the_others_pending(
    client: dynamoxy.Client, first: str
) -> None:
    """Another one, cut on its way, may still land on the item; the one that was settled is over."""
    await client.create_tables(Counter)
    late, repository = Late(), client.model(Counter)
    client.use(late)
    counter = Counter(counter_id="c1")
    if first == "update":
        await repository.create(counter)
        make = lambda: repository.update(counter, Counter.hits.add(1), condition=Counter.log == [])  # noqa: E731
    else:
        make = lambda: repository.create(counter)  # noqa: E731
    # The second update finds the first one stored, and is made again on it; an update checks no pending create().
    late.script = ["applied and cut", *[""] * (first == "update"), "cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await make()
    with pytest.raises(asyncio.CancelledError):
        await repository.update(counter, Counter.hits.add(5))
    await make()  # finds the first one applied
    state = repository.schema.state(counter)
    assert state is not None
    assert [write.new_version for write in state.pending or ()] == [None]
    await late.land()
    await repository.update(counter, Counter.hits.add(5))
    assert (await repository.get_or_raise(Counter.counter_id.eq("c1"), consistent=True)).hits == (
        6 if first == "update" else 5
    )


class HookedMemo(Model, table="retried-hooked-memos"):
    """A ``patch()`` of it reads the whole item, and settles an earlier write before it writes its own."""

    memo_id: Attr[str] = partition_key()
    note: Attr[str]
    seen: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.before_save
    def before(self) -> None:
        self.note = self.note.strip()


@pytest.mark.parametrize("step", [1, 2, 3])
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("model", [Memo, HookedMemo])
async def test_a_patch_settles_a_cut_write_that_lands_at_any_time(
    client: dynamoxy.Client, model: type[Memo | HookedMemo], applied: bool, step: int
) -> None:
    await client.create_tables(model)
    late, repository = Late(), client.model(model)
    client.use(late)
    memo = await repository.create(model(memo_id="m1", note="0"))
    if applied:
        late.script = ["applied and cut"]
        memo.note = "1"
        with pytest.raises(asyncio.CancelledError):
            await repository.save(memo)
    late.script = ["", "cut on its way"] if applied else ["cut on its way"]
    memo.note = "2"
    with pytest.raises(asyncio.CancelledError):
        await repository.save(memo)
    late.script = ["-"] * (step - 1) + ["after the late one"]  # it lands just before this write
    await repository.patch(memo, {"seen": 5}, fields={"seen"})
    stored = await repository.get({"memo_id": "m1"}, consistent=True)
    assert stored is not None
    assert (memo.note, stored.seen, stored.version) == ("2", 5, memo.version)
    assert stored.note == ("1" if applied else "0") if late.on_their_way else stored.note == "2"
    late.script = []
    await repository.save(memo)
    assert (await repository.get_or_raise({"memo_id": "m1"}, consistent=True)).note == "2"


async def test_a_save_after_a_failed_patch_keeps_a_cut_write_that_lands_between_them(client: dynamoxy.Client) -> None:
    """The patch put the instance back as it was: the late write is what it holds, and settles as that."""
    await client.create_tables(HookedMemo)
    late, repository = Late(), client.model(HookedMemo)
    client.use(late)
    memo = await repository.create(HookedMemo(memo_id="m1", note="0"))
    late.script = ["cut on its way"]
    memo.note = "late"
    with pytest.raises(asyncio.CancelledError):
        await repository.save(memo)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await repository.patch(memo, {"seen": 5}, fields={"seen"}, condition=HookedMemo.seen == 1)
    assert memo.note == "late"
    late.script = ["after the late one"]
    memo.seen = 7
    await repository.save(memo)
    stored = await repository.get({"memo_id": "m1"}, consistent=True)
    assert stored is not None
    assert (stored.note, stored.seen, stored.version) == ("late", 7, memo.version)
    assert memo.note == "late"


# ---- instances never take back what they did not read (#434) --------------------------------------


class Named(Model, table="retried-named"):
    """No version and a unique field: updates of the name are transactions, which return no item."""

    counter_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    title: Attr[str] = field(default="old")
    hits: Attr[int] = field(default=0)


async def _late(client: dynamoxy.Client, *models: type[Model]) -> Late:
    await client.create_tables(*models)
    late = Late()
    client.use(late)
    return late


async def _hits(client: dynamoxy.Client, model: Any = Counter) -> int:
    item = await client.model(model).get_or_raise(model.counter_id.eq("c1"), consistent=True)
    return item.hits


async def test_an_update_settled_by_its_token_does_not_take_back_another_writers_change(
    client: dynamoxy.Client,
) -> None:
    """The retry read its instance before the other writer: that copy is not what the first attempt updated."""
    late, memos = await _late(client, Memo), client.model(Memo)
    key = Memo.memo_id.eq("m1")
    await memos.create(Memo(memo_id="m1", note="old"))
    stale = await memos.get_or_raise(key)
    await memos.update(key, Memo.note.set("another writer's"))
    first = await memos.get_or_raise(key, consistent=True)
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await memos.update(first, Memo.seen.add(1), token=t("req-1"))
    late.script = ["lost"]
    await memos.update(stale, Memo.seen.add(1), token=t("req-1"))
    assert (stale.note, stale.seen) == ("another writer's", 1)
    stale.seen = 5
    await memos.save(stale)
    stored = await memos.get_or_raise(key, consistent=True)
    assert (stored.note, stored.seen) == ("another writer's", 5)


@pytest.mark.parametrize("another", [False, True])
async def test_an_instance_whose_update_cannot_be_read_back_does_not_take_it_back(
    client: dynamoxy.Client, another: bool
) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    unknown: list[dynamoxy.Event] = []
    client.on("request.outcome_unknown", unknown.append)
    late.script = ["applied, read refused"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="was applied") as caught:
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    assert not caught.value.retryable
    assert len(unknown) == 1
    if another:  # its write id replaces the one that would settle the update
        await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(10))
    for instance in (counter, copy.deepcopy(counter)):
        instance.log = ["changed"]
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
            await counters.save(instance)
        await counters.refresh(instance)
        instance.log = [*instance.log, "changed"]
        await counters.save(instance)
        assert instance.hits == (11 if another else 1)
        await counters.update(instance, Counter.log.set([]))
    assert await _hits(client) == (11 if another else 1)


@pytest.mark.parametrize("token", [True, False])
async def test_an_update_that_could_not_be_read_back_is_not_applied_again(client: dynamoxy.Client, token: bool) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied, read refused"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    await counters.update(counter, Counter.hits.add(1), token=t("req-1") if token else None)
    assert (counter.hits, await _hits(client)) == (1, 1)
    await counters.update(counter, Counter.hits.add(1))  # another one
    assert (counter.hits, await _hits(client)) == (2, 2)


@pytest.mark.parametrize("read", ["applied, read refused", "applied, read cut"])
async def test_a_transactions_instance_that_could_not_be_read_back_does_not_take_it_back(
    client: dynamoxy.Client, read: str
) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = [read]
    commit = client.transaction().update(counter, Counter.hits.add(1)).commit()
    if "cut" in read:
        with pytest.raises(asyncio.CancelledError):
            await commit
        # Made again, it is refused rather than applied twice: a transaction settles nothing.
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await client.transaction().update(counter, Counter.hits.add(1)).commit()
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await client.transaction().save(counter).commit()
        added = 1
    else:
        await commit
        await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(10))
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
            await counters.save(counter)
        await counters.refresh(counter)
        added = 11
    counter.log = ["changed"]
    await counters.save(counter)
    assert (counter.hits, counter.log, await _hits(client)) == (added, ["changed"], added)


@pytest.mark.parametrize("retry", ["token", "transaction"])
async def test_a_cut_update_made_again_as_a_transaction_is_applied_once(client: dynamoxy.Client, retry: str) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))
    if retry == "token":
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
        assert counter.hits == 1
    else:
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await client.transaction().update(counter, Counter.hits.add(1)).commit()
    assert await _hits(client) == 1


async def test_a_cut_token_made_again_is_the_same_request_after_another_writer(client: dynamoxy.Client) -> None:
    """The pending write asks for no other condition than its token's, or DynamoDB would refuse the repeat."""
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(10))
    await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    assert (counter.hits, await _hits(client)) == (11, 11)


@pytest.mark.parametrize("settling", ["refused", "applied and cut", "lost"])
async def test_a_partial_instance_stays_partial_when_its_settling_write_fails(
    client: dynamoxy.Client, settling: str
) -> None:
    late, tickets = await _late(client, Transfer, Counter), client.model(Counter)
    await tickets.create(Counter(counter_id="c1", hits=100))
    (partial,) = [c async for c in tickets.query(Counter.counter_id.eq("c1")).project(Counter.log, as_model=True)]
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await tickets.update(partial, Counter.log.set(["a"]))
    if settling == "refused":
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await tickets.update(partial, Counter.log.set(["b"]), condition=Counter.hits < 5)
    else:
        late.script = ["", settling]
        with pytest.raises((asyncio.CancelledError, dynamoxy.WriteOutcomeUnknownError)):
            await tickets.update(partial, Counter.log.set(["b"]))
    with pytest.raises(ValueError, match="only the fields a projection"):
        await tickets.save(partial)
    await tickets.update(partial, Counter.log.set(["b"]))
    assert (partial.log, partial.hits, await _hits(client)) == (["b"], 100, 100)


@pytest.mark.parametrize("read", ["applied, read cut", "applied, read refused"])
@pytest.mark.parametrize("settling", [False, True])
async def test_an_update_with_guards_cut_in_its_read_back_is_applied_once(
    client: dynamoxy.Client, settling: bool, read: str
) -> None:
    late, repository = await _late(client, Named), client.model(Named)
    named = await repository.create(Named(counter_id="c1", name="a"))
    both = Named.hits.add(1), Named.name.set("b")
    if settling:
        late.script = ["applied and cut"]
        with pytest.raises(asyncio.CancelledError):
            await repository.update(named, Named.hits.add(10))
    late.script = [*[""] * settling, read]
    expected = 11 if settling else 1
    if "cut" in read:
        with pytest.raises(asyncio.CancelledError):
            await repository.update(named, *both)
        await repository.update(named, *both)
    else:
        await repository.update(named, *both)
    assert (named.hits, named.name, await _hits(client, Named)) == (expected, "b", expected)
    assert (await repository.verify_unique()).ok


async def test_an_update_evaluated_without_its_read_back_does_not_undo_what_it_did_not_see(
    client: dynamoxy.Client,
) -> None:
    late, repository = await _late(client, Named), client.model(Named)
    named = await repository.create(Named(counter_id="c1", name="a"))
    await repository.update(Named.counter_id.eq("c1"), Named.hits.add(10))
    late.script = ["applied, read refused"]
    await repository.update(named, Named.name.set("b"))
    assert named.name == "b"
    named.title = "new"
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
        await repository.save(named)
    await repository.refresh(named)
    named.title = "new"
    await repository.save(named)
    assert (named.hits, named.title, await _hits(client, Named)) == (10, "new", 10)


@pytest.mark.parametrize("model", [Memo, Slip])
async def test_a_cut_write_that_lands_after_the_one_before_it_was_made_again_is_settled(
    client: dynamoxy.Client, model: Any
) -> None:
    late, repository = await _late(client, model), client.model(model)
    memo = await repository.create(model(memo_id="m1", note="0"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(memo, model.note.set("1"))
    late.script = ["", "cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(memo, model.note.set("2"))
    await repository.update(memo, model.note.set("1"))
    await late.land()
    memo.seen = 7
    await repository.save(memo)  # the late one's note, and what changed since
    stored = await repository.get_or_raise(model.memo_id.eq("m1"), consistent=True)
    assert (stored.note, stored.seen, stored.version) == ("2", 7, memo.version)


@pytest.mark.parametrize("model", [Memo, Slip, Counter])
@pytest.mark.parametrize("kind", ["save", "put"])
async def test_a_conditional_write_made_again_after_it_was_applied_returns(
    client: dynamoxy.Client, model: Any, kind: str
) -> None:
    late, repository = await _late(client, model), client.model(model)
    events = settled_events(client)
    counts = model is Counter
    item = await repository.create(Counter(counter_id="c1") if counts else model(memo_id="m1", note="old"))
    if counts:
        item.hits, condition = 1, Counter.hits == 0
    else:
        item.note, condition = "paid", model.note == "old"
    write = repository.save if kind == "save" else repository.put
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await write(item, condition=condition)
    assert await write(item, condition=condition) is item
    assert len(events) == 1
    # Another one is made on the item, and its condition holds or fails for that.
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await write(item, condition=condition)
    if counts:
        item.hits += 1
    else:
        item.note = "sent"
    await write(item)


@pytest.mark.parametrize("step", ["lost", "cut on its way"])
async def test_a_patch_that_fails_keeps_what_its_instance_did_not_save(client: dynamoxy.Client, step: str) -> None:
    late, memos = await _late(client, HookedMemo), client.model(HookedMemo)
    memo = await memos.create(HookedMemo(memo_id="m1", note="0"))
    memo.note = "mine"
    late.script = ["lost"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await memos.save(memo)
    late.script = [step]
    with pytest.raises((asyncio.CancelledError, dynamoxy.WriteOutcomeUnknownError)):
        await memos.patch(memo, {"seen": 5}, fields={"seen"})
    assert (memo.note, memo.seen) == ("mine", 0)
    await memos.save(memo)
    stored = await memos.get_or_raise(HookedMemo.memo_id.eq("m1"), consistent=True)
    assert (stored.note, stored.version) == ("mine", memo.version)


async def test_an_update_by_key_settled_past_its_deadline_returns_its_item() -> None:
    async with testing.memory_client(tables=(Counter,)) as client:
        counters, events = client.model(Counter), settled_events(client)
        await counters.create(Counter(counter_id="c1"))
        testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
        testing.inject_fault(client, operation="TransactWriteItems", latency=60)
        with dynamoxy.deadline(0.5):
            counter = await counters.update(Counter.counter_id.eq("c1"), Counter.hits.add(1), token="req-1")
        assert (counter.hits, len(events)) == (1, 1)


@pytest.mark.parametrize("model", [Memo, Slip, Counter, Named])
async def test_an_update_cut_in_its_hook_is_applied_once(client: dynamoxy.Client, model: Any) -> None:
    await client.create_tables(model)
    repository = client.model(model)
    counts = model in (Counter, Named)
    values = {"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"}
    item = await repository.create(model(**values, **({"name": "a"} if model is Named else {})))
    cancels = [True]

    @client.hook("after_update", model)
    def cancel(_instance: Any, _context: dynamoxy.HookContext) -> None:
        if cancels and cancels.pop():
            raise asyncio.CancelledError

    action = model.hits.add(1) if counts else model.seen.add(1)
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, action)
    await repository.update(item, action)
    assert (item.hits if counts else item.seen) == 1
    await repository.refresh(item)
    assert (item.hits if counts else item.seen) == 1


async def test_a_hook_that_fails_after_a_settling_write_leaves_the_instance_as_stored(client: dynamoxy.Client) -> None:
    late, memos = await _late(client, Memo), client.model(Memo)
    memo = await memos.create(Memo(memo_id="m1", note="0"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await memos.update(memo, Memo.note.set("1"))
    fails = [True]

    @client.hook("after_update", Memo)
    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        if fails and fails.pop():
            raise dynamoxy.ValidationError("the hook's")

    with pytest.raises(dynamoxy.AfterHookError, match="the hook's"):
        await memos.update(memo, Memo.note.set("2"))
    assert memo.note == "2"
    memo.seen = 1
    await memos.save(memo)
    stored = await memos.get_or_raise(Memo.memo_id.eq("m1"), consistent=True)
    assert (stored.note, stored.seen) == ("2", 1)


@pytest.mark.parametrize("lost", [3, 4, _PENDING_WRITES - 2])
async def test_the_first_of_many_cut_updates_in_a_row_is_found(lost: int) -> None:
    """A fifth one used to forget it, and the update made again counted twice without an error (#441)."""
    async with testing.memory_client(tables=(Counter,)) as client:
        late, counters = await _late(client), client.model(Counter)
        counter = await counters.create(Counter(counter_id="c1"))
        await _cut_in_a_row(late, ["applied and cut", *["lost"] * lost], lambda: counter.update(Counter.hits.add(1)))
        await counters.update(counter, Counter.hits.add(1))
        assert (await _hits(client), counter.hits) == (1, 1)


async def _cut_in_a_row(late: Late, script: list[str], write: Callable[[], Awaitable[object]]) -> None:
    late.script = list(script)
    for _ in script:
        with pytest.raises((asyncio.CancelledError, dynamoxy.WriteOutcomeUnknownError)):
            await write()


@pytest.mark.parametrize("model", [Counter, Memo])
async def test_an_instance_that_would_forget_a_cut_update_is_refreshed_first(model: Any) -> None:
    """Nothing else would tell that the forgotten one was applied (#441)."""
    async with testing.memory_client(tables=(model,)) as client:
        late, repository = await _late(client), client.model(model)
        counts = model is Counter
        item = await repository.create(model(**({"counter_id": "c1"} if counts else {"memo_id": "m1", "note": ""})))
        action = Counter.hits.add(1) if counts else Memo.seen.add(1)
        error = dynamoxy.ConditionalCheckFailedError if counts else dynamoxy.VersionConflictError
        full = ["applied and cut", *["lost"] * (_PENDING_WRITES - 1)]
        await _cut_in_a_row(late, full, lambda: repository.update(item, action))
        before = await repository.table.scan(consistent=True).all()

        async def in_a_transaction() -> None:
            async with client.transaction() as tx:
                tx.update(item, action)

        for write in (
            lambda: repository.update(item, action),
            lambda: repository.update(item, action, token=t("new")),
            lambda: repository.put(item),
            lambda: repository.save(item),
            in_a_transaction,
        ):
            with dynamoxy.collect() as calls, pytest.raises(error, match=r"was not sent: the last 20 .* refresh\(\)"):
                await write()
            assert calls.calls == 0
        assert await repository.table.scan(consistent=True).all() == before
        await repository.refresh(item)
        assert (item.hits if counts else item.seen) == 1, "which tells that the first one was applied"
        await repository.update(item, action)
        assert (item.hits if counts else item.seen) == 2


async def test_more_cut_writes_than_an_instance_keeps_do_not_stop_what_forgets_no_update() -> None:
    async with testing.memory_client(tables=(Counter,)) as client:
        late, counters = await _late(client), client.model(Counter)
        many = ["lost"] * (_PENDING_WRITES + 3)
        # Saves store what the instance holds: one that is forgotten is made again.
        saved = await counters.create(Counter(counter_id="c1"))
        saved.hits = 5
        await _cut_in_a_row(late, ["applied and cut", *many], lambda: counters.save(saved))
        await counters.save(saved)
        assert await _hits(client) == 5
        # Attempts of one update with its token are one write.
        again = lambda: counters.update(saved, Counter.hits.add(1), token=t("once"))  # noqa: E731
        await _cut_in_a_row(late, many, again)
        await again()
        assert await _hits(client) == 6
        # A delete is made all the same, also when it is cut in turn; the update stays known.
        await _cut_in_a_row(late, ["applied and cut", *many[4:]], lambda: counters.update(saved, Counter.hits.add(1)))
        await _cut_in_a_row(late, ["lost"], lambda: counters.delete(saved))
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
            await counters.update(saved, Counter.hits.add(1))
        assert await _hits(client) == 7
        await counters.delete(saved)
        assert await counters.get(Counter.counter_id.eq("c1"), consistent=True) is None


async def test_a_settling_write_that_is_cut_does_not_push_a_cut_update_out() -> None:
    async with testing.memory_client(tables=(Counter,)) as client:
        late, counters = await _late(client), client.model(Counter)
        counter = await counters.create(Counter(counter_id="c1"))
        add = Counter.hits.add(1)
        await _cut_in_a_row(late, ["applied and cut"], lambda: counters.update(counter, add))
        await _cut_in_a_row(late, ["lost"], lambda: counters.save(counter))
        await _cut_in_a_row(late, ["lost"] * (_PENDING_WRITES - 2), lambda: counters.update(counter, add))
        late.script = ["", "lost"]  # finds the update applied, and is cut as it is made again on its item
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await counters.delete(counter, condition=Counter.hits == 0)
        assert late.script == []
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
            await counters.update(counter, add)
        assert await _hits(client) == 1


async def test_a_delete_made_again_is_settled_however_many_writes_were_cut_before() -> None:
    async with testing.memory_client(tables=(Memo,)) as client:
        late, memos = await _late(client), client.model(Memo)
        memo = await memos.create(Memo(memo_id="m1", note="0"))
        await _cut_in_a_row(late, ["lost"] * _PENDING_WRITES, lambda: memos.update(memo, Memo.seen.add(1)))
        await _cut_in_a_row(late, ["lost", "applied and cut", "lost"], lambda: memos.delete(memo))
        with pytest.raises(dynamoxy.VersionConflictError, match="was not sent"):
            await memos.update(memo, Memo.seen.add(1))
        await memos.delete(memo)
        assert await memos.get(Memo.memo_id.eq("m1"), consistent=True) is None


@pytest.mark.parametrize("cut", [1, _PENDING_WRITES])
async def test_a_refresh_that_finds_no_item_lets_an_instance_be_written_again(cut: int) -> None:
    async with testing.memory_client(tables=(Counter,)) as client:
        late, counters = await _late(client), client.model(Counter)
        counter, add = Counter(counter_id="c1"), Counter.hits.add(1)

        async def upsert() -> object:
            return await counters.update(counter, add, upsert=True)

        await _cut_in_a_row(late, [*["lost"] * (cut - 1), "cut on its way"], upsert)
        with pytest.raises(dynamoxy.ItemNotFoundError):
            await counters.refresh(counter)
        if cut == 1:  # one that arrives only now is still known
            await late.land()
        await upsert()
        assert await _hits(client) == 1


@pytest.mark.parametrize("model", [Counter, Memo])
def test_an_instance_that_keeps_few_writes_counts_each_update_once(monkeypatch: pytest.MonkeyPatch, model: Any) -> None:
    """Each call is made again until it is answered, one that is refused after a refresh()."""
    monkeypatch.setattr(repository_module, "_PENDING_WRITES", 3)
    counts = model is Counter
    refused = 0

    async def history(seed: int) -> None:
        nonlocal refused
        chance = random.Random(seed)
        async with testing.memory_client(tables=(model,)) as client:
            late, repository = await _late(client), client.model(model)
            values = {"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"}
            item = await repository.create(model(**values))
            name = "hits" if counts else "seen"
            for wanted in range(1, 9):
                kind = chance.choice(["update", "update", "update", "save", "put"])
                # The attempts of a call all have its token, or none has.
                token = t(f"{seed}-{wanted}") if chance.random() < 0.2 else None
                done = False
                while not done:
                    held = getattr(item, name)
                    if kind != "update":
                        setattr(item, name, wanted)
                    late.script = [chance.choice(["", "applied and cut", "lost", "lost"])]
                    try:
                        if kind == "update":
                            await repository.update(item, getattr(model, name).add(1), token=token)
                        else:
                            await getattr(repository, kind)(item)
                        done = True
                    except (asyncio.CancelledError, dynamoxy.WriteOutcomeUnknownError):
                        pass
                    except dynamoxy.ConditionalCheckFailedError as error:
                        # A save() that was forgotten is a conflict with a version, and does no harm without one.
                        known = "was not sent" in str(error)
                        if counts and not known:
                            raise
                        refused += known
                        await repository.refresh(item)
                        done = getattr(item, name) == wanted
                        assert done or getattr(item, name) in (held, wanted - 1), f"seed {seed}"
                stored = (await repository.table.scan(consistent=True).all())[0][name]
                assert stored == wanted == getattr(item, name), f"seed {seed}, write {wanted}: {kind}"

    for seed in range(300):
        loops.run_alone(history(seed))
    assert refused > 50


@pytest.mark.parametrize("model", [Memo, Slip, Counter, Named])
@pytest.mark.parametrize("settling", [False, True])
async def test_an_update_whose_hook_failed_was_made_and_the_same_one_is_another(
    client: dynamoxy.Client, model: Any, settling: bool
) -> None:
    """The caller was told the hook's error, not that the outcome is unknown."""
    late, repository = await _late(client, model), client.model(model)
    counts = model in (Counter, Named)
    values = {"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"}
    item = await repository.create(model(**values, **({"name": "a"} if model is Named else {})))
    action = model.hits.add(1) if counts else model.seen.add(1)
    if settling:  # the failing hook is that of the cut update, which the same one finds applied
        late.script = ["applied and cut"]
        with pytest.raises(asyncio.CancelledError):
            await repository.update(item, action)
    fails = [True]

    @client.hook("after_update", model)
    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        if fails and fails.pop():
            raise RuntimeError("the hook's")

    with pytest.raises(RuntimeError, match="the hook's"):
        await repository.update(item, action)
    await repository.update(item, action)
    assert (item.hits if counts else item.seen) == 2
    await repository.refresh(item)
    assert (item.hits if counts else item.seen) == 2


@pytest.mark.parametrize("model", [Memo, Counter, Named])
async def test_a_transaction_whose_hook_failed_was_made_and_the_same_one_is_another(
    client: dynamoxy.Client, model: Any
) -> None:
    repository = client.model(model)
    await client.create_tables(model)
    values = {"memo_id": "m1", "note": "0"} if model is Memo else {"counter_id": "c1"}
    item = await repository.create(model(**values, **({"name": "a"} if model is Named else {})))
    action = model.seen.add(1) if model is Memo else model.hits.add(1)
    fails = [True]

    @client.hook("after_update", model)
    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        if fails and fails.pop():
            raise RuntimeError("the hook's")

    with pytest.raises(RuntimeError, match="the hook's"):
        await client.transaction().update(item, action).commit()
    await client.transaction().update(item, action).commit()
    await repository.refresh(item)
    assert (item.seen if model is Memo else item.hits) == 2


async def test_a_late_write_after_an_instance_caught_up_is_not_taken_back(client: dynamoxy.Client) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))
    late.script = ["", "cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(5))
    counter.log = ["mine"]
    late.script = ["refused"]
    with pytest.raises(dynamoxy.ThrottlingError):
        await counters.save(counter)
    await late.land()
    await counters.save(counter)
    assert (counter.hits, counter.log, await _hits(client)) == (6, ["mine"], 6)


@pytest.mark.parametrize("by_key", [False, True])
async def test_an_instance_that_was_behind_its_deleted_item_is_created_again(
    client: dynamoxy.Client, by_key: bool
) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied, read refused"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    await counters.delete(Counter.counter_id.eq("c1") if by_key else counter)
    await counters.create(counter)
    await counters.batch_put([counter])  # it is up to date again
    assert await _hits(client) == counter.hits


@pytest.mark.parametrize("model", [Counter, Named])
@pytest.mark.parametrize("cut_in", ["hook", "another item's read"])
async def test_a_save_after_two_cut_updates_keeps_both(client: dynamoxy.Client, model: Any, cut_in: str) -> None:
    """The instance held what the first left as the second was cut."""
    late, repository = await _late(client, model), client.model(model)
    names = {"name": "a"} if model is Named else {}
    item = await repository.create(model(counter_id="c1", **names))
    if cut_in == "hook":
        cuts = [True]

        @client.hook("after_update", model)
        def cut(_instance: Any, _context: dynamoxy.HookContext) -> None:
            if cuts and cuts.pop():
                raise asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await repository.update(item, model.hits.add(1))
    else:
        other = await repository.create(model(counter_id="c2", **({"name": "b"} if names else {})))
        late.script = ["applied, second read cut"]
        with pytest.raises(asyncio.CancelledError):
            await client.transaction().update(item, model.hits.add(1)).update(other, model.hits.add(1)).commit()
    late.script = ["", "applied and cut"]  # it finds the first
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, model.hits.add(10))
    await repository.save(item)
    stored = await repository.get_or_raise(model.counter_id.eq("c1"), consistent=True)
    assert (item.hits, stored.hits) == (11, 11)


@pytest.mark.parametrize(
    ("model", "first"), [*itertools.product([Counter, Named], ["update", "transaction"]), (Memo, "update")]
)
async def test_a_cut_update_is_settled_after_saves_that_failed(client: dynamoxy.Client, model: Any, first: str) -> None:
    late, repository = await _late(client, model), client.model(model)
    values = {"memo_id": "m1", "note": "0"} if model is Memo else {"counter_id": "c1"}
    item = await repository.create(model(**values, **({"name": "a"} if model is Named else {})))
    action = model.seen.add(1) if model is Memo else model.hits.add(1)
    late.script = ["applied and cut" if first == "update" else "applied, read cut"]
    transaction = client.transaction().update(item, action)
    with pytest.raises(asyncio.CancelledError):
        await (repository.update(item, action) if first == "update" else transaction.commit())
    for script in (["", "refused"], ["refused"]):  # as the save is made on top of the first, and before it is found
        late.script = script
        with pytest.raises(dynamoxy.ThrottlingError):
            await repository.save(item)
        assert not late.script
    await repository.update(item, action)
    assert (item.seen if model is Memo else item.hits) == 1
    await repository.refresh(item)
    assert (item.seen if model is Memo else item.hits) == 1


async def test_a_batch_put_replaces_the_item_after_a_save_that_failed_to_settle(client: dynamoxy.Client) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))
    late.script = ["", "refused"]
    with pytest.raises(dynamoxy.ThrottlingError):
        await counters.save(counter)
    await counters.batch_put([counter])
    assert await _hits(client) == counter.hits == 0


async def test_a_create_is_settled_after_it_failed_to_settle(client: dynamoxy.Client) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = Counter(counter_id="c1")
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.create(counter)
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))
    late.script = ["", "refused"]
    with pytest.raises(dynamoxy.ThrottlingError):
        await counters.create(counter)
    await counters.create(counter)
    assert await _hits(client) == counter.hits == 1


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize(
    ("first", "second", "hits"),
    [("one", "two", 2), ("one", "one", 1), (None, "two", 1), ("one", None, 1), (None, None, 1)],
)
async def test_two_updates_with_tokens_of_their_own_count_twice_though_the_first_was_cut(
    client: dynamoxy.Client, first: str | None, second: str | None, hits: int
) -> None:
    """Two tokens name two updates (#507). One given to a call that is made again names none before it."""
    counters = client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))

    def hit(token: str | None) -> Awaitable[Counter]:
        options: dict[str, Any] = {} if token is None else {"token": t(token)}
        return counters.update(counter, Counter.hits.add(1), **options)

    await cut(client, "UpdateItem" if first is None else "TransactWriteItems", hit(first))
    await hit(second)
    stored = await counters.get_or_raise(Counter.counter_id.eq("c1"), consistent=True)
    assert (counter.hits, stored.hits) == (hits, hits)


async def test_a_token_repeats_the_same_request_whatever_was_cut_before_or_since(client: dynamoxy.Client) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    key = Counter.counter_id.eq("c1")
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["lost"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await counters.update(counter, Counter.hits.add(100))  # never arrives
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))
    await counters.update(key, Counter.hits.add(10))  # another writer
    fresh = await counters.get_or_raise(key, consistent=True)
    await counters.update(fresh, Counter.hits.add(1), token=t("req-1"))
    assert fresh.hits == 11

    # An update cut after the one with the token, which is asked for again.
    await counters.update(fresh, Counter.hits.add(100), token=t("req-2"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(fresh, Counter.hits.add(1000))
    await counters.update(fresh, Counter.hits.add(100), token=t("req-2"))
    assert (fresh.hits, await _hits(client)) == (1111, 1111)


async def test_an_update_with_a_token_whose_item_is_deleted_before_it_is_read_back_says_so(
    client: dynamoxy.Client,
) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.before_read = lambda: counters.delete(Counter.counter_id.eq("c1"))
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await counters.update(counter, Counter.hits.add(1), token=t("req-1"))


async def test_a_transaction_with_a_token_refuses_an_instance_whose_cut_update_is_stored(
    client: dynamoxy.Client,
) -> None:
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
        await client.transaction(token=t("req-1")).update(counter, Counter.hits.add(1)).commit()
    assert await _hits(client) == 1
    await counters.refresh(counter)
    await client.transaction(token=t("req-1")).update(counter, Counter.hits.add(1)).commit()
    assert (counter.hits, await _hits(client)) == (2, 2)


async def test_a_patch_that_settles_a_cut_save_is_made_when_hooks_fail(client: dynamoxy.Client) -> None:
    """The ``after_save`` hook runs once, for the patch, whose error comes after its write."""
    late, memos = await _late(client, HookedMemo), client.model(HookedMemo)
    memo = await memos.create(HookedMemo(memo_id="m1", note="0"))
    memo.note = "saved"
    ran: list[int] = []
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await memos.save(memo)

    @client.hook("after_save", HookedMemo)
    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        ran.append(_instance.seen)
        raise RuntimeError("the hook's")

    with pytest.raises(RuntimeError, match="the hook's"):
        await memos.patch(memo, {"seen": 1}, fields={"seen"})
    assert ran == [1]
    stored = await memos.get_or_raise(HookedMemo.memo_id.eq("m1"), consistent=True)
    assert (stored.note, stored.seen) == (memo.note, memo.seen) == ("saved", 1)


class NamedSlip(Model, table="retried-named-slips"):
    """A version and a unique field."""

    slip_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    title: Attr[str] = field(default="old")
    version: Attr[str] = dynamoxy.version()


async def test_an_evaluated_answer_with_a_version_is_not_saved_over_another_writers_change(
    client: dynamoxy.Client,
) -> None:
    """An update by key returns no older version, whose check would refuse the save."""
    late, slips = await _late(client, NamedSlip), client.model(NamedSlip)
    key = NamedSlip.slip_id.eq("s1")
    await slips.create(NamedSlip(slip_id="s1", name="a"))
    late.script = ["applied, read refused"]
    slip = await slips.update(key, NamedSlip.name.set("b"))
    assert late.next_read is None  # it was not read back
    slip.title = "mine"
    with pytest.raises(dynamoxy.VersionConflictError, match="refresh"):
        await slips.save(slip)
    await slips.refresh(slip)
    assert (slip.name, slip.title) == ("b", "old")


async def _behind(client: dynamoxy.Client, model: Any, by: str) -> tuple[dynamoxy.Repository[Any], Any]:
    """An instance whose last update was applied, and whose item could not be read back."""
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(model(counter_id="c1") if model is Counter else model(slip_id="s1", name="a"))
    if by == "an instance never loaded":
        item = model(counter_id="c1") if model is Counter else model(slip_id="s1", name="a")
    action = Counter.hits.add(1) if model is Counter else NamedSlip.title.set("updated")
    late.script = ["applied, read refused"]
    if by == "transaction":
        if model is NamedSlip:  # one that checks a version needs no read
            item = model(slip_id="s1", name="a")
        await client.transaction().update(item, action).commit()
    else:
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="was applied"):
            await repository.update(item, action, token=t("behind"))
    return repository, item


@pytest.mark.parametrize(
    ("model", "by"),
    [
        (Counter, "token"),
        (Counter, "transaction"),
        (Counter, "an instance never loaded"),
        (NamedSlip, "transaction"),
        (NamedSlip, "an instance never loaded"),
    ],
)
async def test_an_instance_behind_its_item_is_not_written_whole(client: dynamoxy.Client, model: Any, by: str) -> None:
    repository, item = await _behind(client, model, by)
    hooks: list[Any] = []
    client.hook("before_save", model)(lambda instance, _context: hooks.append(instance))
    writes: list[Callable[[Any], Awaitable[Any]]] = [
        repository.save,
        repository.put,
        lambda one: repository.save(one, condition=repository.schema._path("nothing").not_exists()),
        lambda one: client.transaction().save(one).commit(),
        lambda one: client.transaction().put(one).commit(),
    ]
    if model is Counter:  # not of a model with unique fields
        writes.append(lambda one: repository.batch_put([one]))
    for write in writes:
        for one in (item, copy.deepcopy(item)):
            with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh") as caught:
                await write(one)
            assert isinstance(caught.value, dynamoxy.VersionConflictError) == (model is NamedSlip)
            assert not caught.value.retryable
            assert caught.value.key == ({"counter_id": "c1"} if model is Counter else {"slip_id": "s1"})
    assert not hooks
    await repository.refresh(item)  # and it is as any other
    for write in writes:
        await write(item)
    assert item.hits == 1 if model is Counter else item.title == "updated"


@pytest.mark.parametrize("by", ["token", "transaction"])
async def test_an_instance_behind_its_item_is_written_again_once_a_write_of_it_answered(
    client: dynamoxy.Client, by: str
) -> None:
    counters, counter = await _behind(client, Counter, by)
    await counters.update(counter, Counter.hits.add(10))
    counter.log = ["changed"]
    await counters.save(counter)
    assert (counter.hits, await _hits(client)) == (11, 11)


async def test_an_instance_behind_its_item_is_saved_after_it_was_deleted(client: dynamoxy.Client) -> None:
    counters, counter = await _behind(client, Counter, "token")
    await counters.delete(counter)
    await counters.save(counter)
    assert await _hits(client) == counter.hits == 0


class Labelled(Model, table="retried-labelled"):
    """A version, a unique field, and an attribute rendered from two others."""

    slip_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    title: Attr[str] = field(default="old")
    note: Attr[str] = field(default="none")
    label: Attr[str] = field(template="{title}/{note}")
    version: Attr[str] = dynamoxy.version()


@pytest.mark.parametrize("read", ["", "applied, read refused"])
@pytest.mark.parametrize("by", ["update", "transaction"])
@pytest.mark.parametrize("model", [NamedSlip, Labelled])
async def test_an_update_of_an_instance_behind_its_item_is_not_evaluated_on_its_values(
    client: dynamoxy.Client, model: Any, by: str, read: str
) -> None:
    """Its version is the item's, but its values miss what another writer changed before that."""
    late, slips, key = await _late(client, model), client.model(model), model.slip_id.eq("s1")
    await slips.create(model(slip_id="s1", name="a"))
    others = [lambda: slips.update(key, model.title.set("theirs"))]

    async def between(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems" and others:
            await others.pop()()  # after the read that the update plans with
        return await call_next(request)

    client.use(between)
    late.script = ["applied, read refused"]
    slip = await slips.update(key, model.name.set("b"))
    assert (slip.name, slip.title) == ("b", "old")
    action = model.name.set("c") if model is NamedSlip else model.note.set("n")
    late.script = [read]
    if by == "update":
        await slips.update(slip, action)
    else:
        await client.transaction().update(slip, action).commit()
    if read and late.next_read is None:  # read, and refused
        with pytest.raises(dynamoxy.VersionConflictError, match="refresh"):
            await slips.save(slip)
        await slips.refresh(slip)
    late.next_read = None
    assert slip.title == "theirs"
    await slips.save(slip)
    stored = await slips.get_or_raise(key, consistent=True)
    assert (stored.title, stored.name) == ("theirs", "c" if model is NamedSlip else "b")
    assert model is NamedSlip or stored.label == "theirs/n"


@pytest.mark.parametrize("again", ["the update", "a save"])
@pytest.mark.parametrize("by", ["token", "transaction"])
@pytest.mark.parametrize("model", [Counter, Named, Memo])
async def test_a_token_made_again_keeps_the_writes_cut_after_it_pending(
    client: dynamoxy.Client, model: Any, by: str, again: str
) -> None:
    late, repository = await _late(client, model), client.model(model)
    counts = model is not Memo
    values = {"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"}
    item = await repository.create(model(**values, **({"name": "a"} if model is Named else {})))
    number = model.hits if counts else model.seen
    token = t("first")

    async def first() -> None:
        if by == "token":
            await repository.update(item, number.add(1), token=token)
        else:
            await client.transaction(token=token).update(item, number.add(1)).commit()

    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await first()
    late.script = ["", "applied and cut"]  # the second settles the first, and is cut
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, number.add(10))
    late.script = []
    await first()  # the same request: DynamoDB answers that it was applied
    if again == "the update":
        await repository.update(item, number.add(10))
    elif model is Counter:
        item.log = ["mine"]
        await repository.save(item)
    else:
        setattr(item, "title" if model is Named else "note", "mine")
        await repository.save(item)
    assert (item.hits if counts else item.seen) == 11
    await repository.refresh(item)
    assert (item.hits if counts else item.seen) == 11


@pytest.mark.parametrize(
    ("model", "write"),
    [(Counter, "save"), (Counter, "put"), (Counter, "update"), (Memo, "save"), (Memo, "delete"), (Memo, "token")],
)
async def test_a_write_whose_cut_update_does_not_load_can_be_made_again(
    client: dynamoxy.Client, model: Any, write: str
) -> None:
    """The item it finds stored fails its ``after_load`` hook once: the update stays pending."""
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(Counter(counter_id="c1") if model is Counter else Memo(memo_id="m1", note="0"))
    key, name = (Counter.counter_id.eq("c1"), "hits") if model is Counter else (Memo.memo_id.eq("m1"), "seen")
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, getattr(model, name).add(1))

    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        raise RuntimeError("no key")

    remove = client.hooks.add("after_load", fail, model)
    if model is Counter:
        item.log = ["mine"]
    else:
        item.note = "mine"
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "save": lambda: repository.save(item),
        "put": lambda: repository.put(item),
        "delete": lambda: repository.delete(item),
        "token": lambda: repository.delete(item, token=t("delete")),
        "update": lambda: repository.update(item, getattr(model, name).add(1)),
    }
    with pytest.raises(RuntimeError, match="no key"):
        await calls[write]()
    remove()
    assert getattr(await repository.get_or_raise(key, consistent=True), name) == 1
    await calls[write]()
    stored = await repository.get(key, consistent=True)
    if write in ("delete", "token"):
        assert stored is None
    else:
        assert stored is not None
        assert getattr(stored, name) == getattr(item, name) == 1


@pytest.mark.parametrize("settling", [False, True])
@pytest.mark.parametrize("by", ["update", "token", "transaction"])
@pytest.mark.parametrize("why", ["hook", "item"])
@pytest.mark.parametrize("model", [Counter, Named])
async def test_an_update_whose_item_does_not_load_was_made_and_its_instance_is_behind(
    client: dynamoxy.Client, model: Any, why: str, by: str, settling: bool
) -> None:
    """The error says that it was made: the same update is another, and a save() does not take it back."""
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(model(counter_id="c1", **({"name": "a"} if model is Named else {})))
    table, key = repository.table, {"counter_id": "c1"}
    if settling:
        if by == "transaction":
            pytest.skip("a transaction settles nothing")
        late.script = ["applied and cut"]
        with pytest.raises(asyncio.CancelledError):
            await repository.update(item, model.hits.add(100))
    before = 100 if settling else 0
    broken = "log" if model is Counter else "title"
    loads = [0]

    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        loads[0] += 1
        if loads[0] > settling:  # not of the item that the cut update left
            raise RuntimeError("no key")

    removes: list[Callable[[], None]] = []
    if why == "hook":
        removes.append(client.hooks.add("after_load", fail, model))
    elif settling:
        pytest.skip("the item that the cut update left would not load")
    else:
        await table.update(key, dynamoxy.F(broken).set(5))

    async def add(number: int) -> None:
        if by == "transaction":
            await client.transaction().update(item, model.hits.add(number)).commit()
        else:
            await repository.update(item, model.hits.add(number), token=t(f"add{number}") if by == "token" else None)

    with pytest.raises(RuntimeError if why == "hook" else dynamoxy.ItemDecodeError):
        await add(1)
    for remove in removes:
        remove()
    if why == "item":
        await table.update(key, dynamoxy.F(broken).remove())
    for write in (repository.save, repository.put):
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
            await write(item)
    if by == "token":
        await repository.update(item, model.hits.add(1), token=t("again"))
    else:
        await add(1)
    assert (item.hits, await _hits(client, model)) == (before + 2, before + 2)
    await repository.save(item)
    assert await _hits(client, model) == before + 2


async def test_a_patch_without_values_that_does_not_load_keeps_what_is_pending(client: dynamoxy.Client) -> None:
    """It writes nothing: a cut update that lands later is still the instance's own."""
    late, counters = await _late(client, Counter), client.model(Counter)
    counter = await counters.create(Counter(counter_id="c1"))
    late.script = ["cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await counters.update(counter, Counter.hits.add(1))

    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        raise RuntimeError("no key")

    remove = client.hooks.add("after_load", fail, Counter)
    with pytest.raises(RuntimeError, match="no key"):
        await counters.patch(counter, {}, fields=dynamoxy.ALL_FIELDS)
    remove()
    await late.land()
    await counters.update(counter, Counter.hits.add(1))
    assert (counter.hits, await _hits(client)) == (1, 1)


@pytest.mark.parametrize("hook", [False, True])
@pytest.mark.parametrize("by", ["token", "transaction"])
@pytest.mark.parametrize("model", [Counter, Named])
async def test_a_token_repeated_after_a_refresh_keeps_a_later_cut_update_pending(
    client: dynamoxy.Client, model: Any, by: str, hook: bool
) -> None:
    """The first call is not pending any more; its repeat writes nothing on top of the later one."""
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(model(counter_id="c1", **({"name": "a"} if model is Named else {})))
    token = t("first")

    async def first() -> None:
        if by == "token":
            await repository.update(item, model.hits.add(1), token=token)
        else:
            await client.transaction(token=token).update(item, model.hits.add(1)).commit()

    await first()
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, model.hits.add(10))
    if by == "transaction":  # which does not settle the later one, but finds it by a read
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="earlier write"):
            await first()
    else:
        fails = [hook]

        @client.hook("after_update", model)
        def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
            if fails.pop() if fails else False:
                raise RuntimeError("the hook's")

        with pytest.raises(RuntimeError) if hook else contextlib.nullcontext():
            await first()
    await repository.update(item, model.hits.add(10))
    assert (item.hits, await _hits(client, model)) == (11, 11)


@pytest.mark.parametrize("write", ["save", "update", "token", "delete"])
async def test_a_write_that_fails_after_a_late_one_landed_keeps_every_cut_write_pending(
    client: dynamoxy.Client, write: str
) -> None:
    """It settles the first one, then the one that landed meanwhile, and is refused: a put() takes back neither."""
    late, memos = await _late(client, Memo), client.model(Memo)
    memo = await memos.create(Memo(memo_id="m1", note="0"))
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await memos.update(memo, Memo.seen.add(1))
    late.script = ["", "cut on its way"]
    memo.note = "1"
    with pytest.raises(asyncio.CancelledError):
        await memos.save(memo)  # settles the update, and its own put is on its way
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "save": lambda: memos.save(memo),
        "update": lambda: memos.update(memo, Memo.seen.add(10)),
        "token": lambda: memos.update(memo, Memo.seen.add(10), token=t("update")),
        "delete": lambda: memos.delete(memo),
    }
    memo.note = "2"
    # A write with a token finds the first one by a read, and sends nothing before it settled that.
    late.script = [*([] if write == "token" else [""]), "after the late one", "refused"]
    with pytest.raises(dynamoxy.ThrottlingError):
        await calls[write]()
    late.script = []
    await memos.put(memo)
    stored = await memos.get_or_raise(Memo.memo_id.eq("m1"), consistent=True)
    assert (stored.seen, stored.note) == (1, "2")
    assert memo.seen == 1


class Paired(Model, table="retried-paired"):
    """Two unique fields: an update of one says nothing of the other."""

    pair_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    handle: Attr[str] = field(unique=True)


@pytest.mark.parametrize("by", ["update", "token", "transaction"])
@pytest.mark.parametrize("behind", [False, True])
@pytest.mark.parametrize("when", ["before the read", "before the write"])
async def test_an_upsert_does_not_create_a_deleted_item_without_its_other_unique_values(
    client: dynamoxy.Client, when: str, behind: bool, by: str
) -> None:
    late, pairs, key = await _late(client, Paired), client.model(Paired), Paired.pair_id.eq("p1")
    pair = await pairs.create(Paired(pair_id="p1", email="a", handle="h"))
    if behind:
        late.script = ["applied, read refused"]
        pair = await pairs.update(key, Paired.email.set("b"))
    deletes = [True]

    async def between(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems" and deletes:
            deletes.pop()
            await pairs.delete(key)
        return await call_next(request)

    if when == "before the read":
        await pairs.delete(key)
    else:
        client.use(between)
    action = Paired.email.set("c")
    upserts: dict[str, Callable[[], Awaitable[Any]]] = {
        "update": lambda: pairs.update(pair, action, upsert=True),
        "token": lambda: pairs.update(pair, action, upsert=True, token=t("upsert")),
        "transaction": lambda: client.transaction().update(pair, action, upsert=True).commit(),
    }
    with pytest.raises((dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError)):
        await upserts[by]()
    assert await pairs.table.scan(consistent=True).all() == []  # nor a guard
    await pairs.create(pair)


class Rendered(Model, table="retried-rendered"):
    """No unique field, and an attribute rendered from two others."""

    pair_id: Attr[str] = partition_key()
    first: Attr[str] = field(default="a")
    second: Attr[str] = field(default="b")
    both: Attr[str] = field(template="{first}/{second}")


@pytest.mark.parametrize("model", [Paired, Rendered])
async def test_an_upsert_through_an_instance_behind_its_deleted_item_creates_a_whole_one(
    client: dynamoxy.Client, model: Any
) -> None:
    """The actions set every unique value, or there is none."""
    late, repository, key = await _late(client, model), client.model(model), model.pair_id.eq("p1")
    values = {"email": "a", "handle": "h"} if model is Paired else {}
    item = await repository.create(model(pair_id="p1", **values))
    if model is Paired:
        late.script = ["applied, read refused"]
        item = await repository.update(key, Paired.email.set("b"))
        actions = [Paired.email.set("c"), Paired.handle.set("i")]
    else:
        client.hooks.add("after_load", _raise_once(), Rendered)
        with pytest.raises(RuntimeError):
            await repository.update(item, Rendered.first.set("x"))
        actions = [Rendered.first.set("c")]
    await repository.delete(key)
    await repository.update(item, *actions, upsert=True)
    stored = await repository.get_or_raise(key, consistent=True)
    assert stored == item
    assert (stored.email, stored.handle) == ("c", "i") if model is Paired else stored.both == "c/b"


def _raise_once() -> Callable[[Any, dynamoxy.HookContext], None]:
    fails = [True]

    def fail(_instance: Any, _context: dynamoxy.HookContext) -> None:
        if fails and fails.pop():
            raise RuntimeError("no key")

    return fail


async def test_a_cut_delete_that_was_not_applied_does_not_claim_another_writers(client: dynamoxy.Client) -> None:
    """An update with a token in between keeps cut updates and puts pending, not deletes."""
    late, memos = await _late(client, Memo), client.model(Memo)
    memo = await memos.create(Memo(memo_id="m1", note="0"))
    late.script = ["lost"]
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await memos.delete(memo)
    await memos.update(memo, Memo.seen.add(1), token=t("update"))
    await memos.delete(Memo.memo_id.eq("m1"))
    deleted: list[Any] = []
    client.hook("after_delete", Memo)(lambda one, _context: deleted.append(one))
    with pytest.raises(dynamoxy.VersionConflictError):
        await memos.delete(memo)
    assert not deleted


@pytest.mark.parametrize("write", ["save", "put", "update", "token", "patch", "refused delete"])
@pytest.mark.parametrize("model", [Memo, Slip, Counter])
async def test_a_write_after_a_token_that_was_cut_twice_settles_it_once(
    client: dynamoxy.Client, model: Any, write: str
) -> None:
    """The instance keeps both attempts, which store one write id."""
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(Counter(counter_id="c1") if model is Counter else model(memo_id="m1", note="0"))
    number = model.hits if model is Counter else model.seen
    token = t("cut")
    for _ in range(2):
        late.script = ["applied and cut"]
        with pytest.raises(asyncio.CancelledError):
            await repository.update(item, number.add(1), token=token)
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "save": lambda: repository.save(item),
        "put": lambda: repository.put(item),
        "update": lambda: repository.update(item, number.add(10)),
        "token": lambda: repository.update(item, number.add(10), token=t("another")),
        "patch": lambda: repository.patch(
            item, {"hits" if model is Counter else "seen": 11}, fields=dynamoxy.ALL_FIELDS
        ),
        "refused delete": lambda: repository.delete(item, condition=number > 100),
    }
    sent: list[str] = []

    async def count(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        sent.append(request.operation)
        return await call_next(request)

    client.use(count)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) if "refused" in write else contextlib.nullcontext():
        await calls[write]()
    assert len(sent) < 8
    await repository.refresh(item)
    assert (item.hits if model is Counter else item.seen) == (11 if write in ("update", "token", "patch") else 1)


@pytest.mark.parametrize("second", ["applied and cut", "applied, read cut", "cut on its way"])
@pytest.mark.parametrize("by", ["token", "transaction"])
@pytest.mark.parametrize("model", [Memo, Slip, Counter])
async def test_a_change_made_between_two_cut_attempts_of_a_token_is_saved(
    client: dynamoxy.Client, model: Any, by: str, second: str
) -> None:
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(Counter(counter_id="c1") if model is Counter else model(memo_id="m1", note="0"))
    number = model.hits if model is Counter else model.seen
    token = t("cut")

    async def add() -> None:
        if by == "token":
            await repository.update(item, number.add(1), token=token)
        else:
            await client.transaction(token=token).update(item, number.add(1)).commit()

    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await add()
    if model is Counter:
        item.log.append("mine")
    else:
        item.note = "mine"
    late.script = [second]
    if second == "applied, read cut" and model is not Counter:
        pytest.skip("the version was checked: nothing is read back")
    with pytest.raises(asyncio.CancelledError):
        await add()
    late.script = []
    await repository.save(item)
    await repository.refresh(item)
    assert (item.hits if model is Counter else item.seen) == 1
    assert item.log == ["mine"] if model is Counter else item.note == "mine"


@pytest.mark.parametrize("second", ["applied and cut", "applied, read cut"])
@pytest.mark.parametrize("by", ["save", "create"])
@pytest.mark.parametrize("model", [Memo, Slip])
async def test_a_value_set_back_after_two_cut_puts_with_a_token_is_saved(
    client: dynamoxy.Client, model: type[Memo | Slip], by: str, second: str
) -> None:
    """The second attempt is the one that was stored: what it held is what a later change is compared with."""
    late, repository = await _late(client, model), client.model(model)
    item = model(memo_id="m1", note="a") if by == "create" else await repository.create(model(memo_id="m1", note="a"))
    token = t("cut")
    for note, step in (("a", "cut on its way"), ("b", second)):
        item.note, late.script = note, [step]
        tx = client.transaction(token=token)
        (tx.create if by == "create" else tx.save)(item)
        with contextlib.suppress(asyncio.CancelledError):
            await tx.commit()
    late.script, late.next_read = [], None
    item.note = "a"
    await repository.save(item)
    assert item.note == "a"
    await repository.refresh(item)
    assert item.note == "a"


@pytest.mark.parametrize("model", [Memo, Slip, Counter])
async def test_a_change_is_saved_after_a_repeated_token_that_settled_another_cut_update(
    client: dynamoxy.Client, model: Any
) -> None:
    late, repository = await _late(client, model), client.model(model)
    item = await repository.create(Counter(counter_id="c1") if model is Counter else model(memo_id="m1", note="0"))
    number = model.hits if model is Counter else model.seen
    token = t("cut")
    late.script = ["cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, number.add(1), token=token)
    late.script = ["applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, number.add(10))
    if model is Counter:
        item.log.append("mine")
    else:
        item.note = "mine"
    # With a version, its first request is refused: it is planned again on what the cut update left.
    late.script = ["applied and cut"] if model is Counter else ["", "applied and cut"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, number.add(1), token=token)
    late.script = []
    await repository.save(item)
    await repository.refresh(item)
    assert (item.hits if model is Counter else item.seen) == 11
    assert item.log == ["mine"] if model is Counter else item.note == "mine"


@pytest.mark.parametrize("kind", ["update", "patch", "instance", "upsert"])
async def test_an_update_sent_again_after_a_lost_answer_never_stores_its_version_a_second_time(kind: str) -> None:
    """Else an instance loaded in between passes its version check on another writer's item, and replaces it."""
    async with testing.memory_client() as client:
        await client.create_tables(User)
        users, key = client.model(User), User.user_id.eq("u1")
        await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
        testing.inject_fault(client, operation="UpdateItem", lose_response=True)
        testing.inject_fault(client, operation="UpdateItem", latency=0.5)  # of the second attempt
        name = User.name.set("Bo")
        write = {
            "update": lambda: users.update(key, name),
            "patch": lambda: users.patch(key, {"name": "Bo"}, fields=["name"]),
            "instance": lambda: users.update(User(user_id="u1", email="a@example.com", name="Ada"), name),  # not loaded
            "upsert": lambda: users.update(key, name, User.email.set("a@example.com"), upsert=True),
        }[kind]
        async with asyncio.TaskGroup() as group:
            task = group.create_task(write())
            async with asyncio.timeout(5):
                while True:
                    stale = await users.get_or_raise(key, consistent=True)
                    if stale.name == "Bo":
                        break
                    await asyncio.sleep(0.005)
            first = stale.version
            other = await users.get_or_raise(key, consistent=True)
            other.visits += 1
            await users.save(other)
            assert not task.done()
        written = task.result()
        stored = await users.get_or_raise(key, consistent=True)
        assert (written.version, stored.visits) == (stored.version, 1)
        assert len({first, other.version, stored.version}) == 3
        stale.name = "Cy"
        with pytest.raises(dynamoxy.VersionConflictError):
            await users.save(stale)


async def test_an_update_whose_second_attempt_was_applied_too_is_settled_by_its_repeat() -> None:
    retry = dynamoxy.RetryPolicy(max_attempts=2, base_delay=0, max_delay=0)
    async with testing.memory_client(retry=retry) as client:
        await client.create_tables(User)
        users, key = client.model(User), User.user_id.eq("u1")
        await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
        user = User(user_id="u1", email="a@example.com", name="Ada")  # not loaded: no version to check
        testing.inject_fault(client, operation="UpdateItem", lose_response=True, times=2)
        testing.inject_fault(client, operation="GetItem", error="throttling", times=2)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await users.update(user, User.name.set("Bo"))
        cut = await users.get_or_raise(key, consistent=True)
        events = settled_events(client)
        await users.update(user, User.name.set("Bo"))
        stored = await users.get_or_raise(key, consistent=True)
        assert user.version == stored.version == cut.version  # it was that write, not another
        assert len(events) == 1


# ---- what no client can settle (issue #441): the guides say so, and what prevents it ----------------------------


@pytest.mark.parametrize("model", [Memo, Counter])
async def test_a_cut_save_that_arrives_late_replaces_later_writes_unless_a_version_is_checked(
    client: dynamoxy.Client, model: Any
) -> None:
    late, repository = await _late(client, model), client.model(model)
    counts = model is Counter
    item = await repository.create(model(**({"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"})))
    key = Counter.counter_id.eq("c1") if counts else Memo.memo_id.eq("m1")
    name = "hits" if counts else "seen"
    setattr(item, name, 1)
    late.script = ["cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await repository.save(item)
    await repository.update(key, getattr(model, name).set(7))  # another writer's
    if model is Memo:  # a version
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await late.land()
    else:
        await late.land()
    stored = await repository.get_or_raise(key, consistent=True)
    assert getattr(stored, name) == (7 if model is Memo else 1)


@pytest.mark.parametrize("checks", ["nothing", "condition", "version"])
async def test_a_delete_with_a_token_that_was_never_applied_deletes_what_is_there_now(
    client: dynamoxy.Client, checks: str
) -> None:
    """As the delete without a token does; a version or a condition says which item is meant."""
    late, memos = await _late(client, Memo), client.model(Memo)
    memo = await memos.create(Memo(memo_id="m1", note="0"))
    target = memo if checks == "version" else Memo.memo_id.eq("m1")
    condition = Memo.note == "0" if checks == "condition" else None
    token = t("gone")
    late.script = ["lost"]  # it never reached DynamoDB
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await memos.delete(target, condition=condition, token=token)
    await memos.update(Memo.memo_id.eq("m1"), Memo.note.set("another writer's"))
    if checks == "nothing":
        await memos.delete(target, token=token)
        assert await memos.get(Memo.memo_id.eq("m1"), consistent=True) is None
    else:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await memos.delete(target, condition=condition, token=token)
        assert (await memos.get_or_raise(Memo.memo_id.eq("m1"), consistent=True)).note == "another writer's"


@pytest.mark.parametrize("model", [Counter, Memo])
async def test_a_cut_update_that_lands_after_the_read_of_a_transaction_with_a_token_counts_unless_versioned(
    client: dynamoxy.Client, model: Any
) -> None:
    """The transaction cannot name the cut update in its condition: its repeat would be another request."""
    late, repository = await _late(client, model), client.model(model)
    counts = model is Counter
    item = await repository.create(model(**({"counter_id": "c1"} if counts else {"memo_id": "m1", "note": "0"})))
    action = Counter.hits.add(1) if counts else Memo.seen.add(1)
    late.script = ["cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await repository.update(item, action)
    late.script = ["after the late one"]
    await repository.update(item, action, token=t("again"))
    assert (item.hits if counts else item.seen) == (2 if counts else 1)
    stored = (await repository.table.scan(consistent=True).all())[0]
    assert stored["hits" if counts else "seen"] == (2 if counts else 1)


async def test_a_version_does_not_come_back_with_an_item_created_again(client: dynamoxy.Client) -> None:
    """A late request that requires the version of a deleted item is refused by the item created since (ADR 0056)."""
    late, memos = await _late(client, Memo), client.model(Memo)
    key = Memo.memo_id.eq("m1")
    memo = await memos.create(Memo(memo_id="m1", note="0"))
    first = memo.version
    token = t("again")
    late.script = ["cut on its way"]
    with pytest.raises(asyncio.CancelledError):
        await memos.update(memo, Memo.seen.add(1), token=token)
    versions = {first}
    for number in range(5):
        await memos.delete(key)
        if number == 0:  # canceled as the item is gone: the token is used up, and a derived one follows
            with pytest.raises(dynamoxy.ItemNotFoundError):
                await memos.update(memo, Memo.seen.add(1), token=token)
        again = await memos.create(Memo(memo_id="m1", note="0"))
        if number == 0:
            await memos.update(again, Memo.seen.add(1), token=token)
        assert again.version not in versions
        versions.add(again.version)
    seen = (await memos.get_or_raise(key, consistent=True)).seen
    with pytest.raises(dynamoxy.TransactionCanceledError):
        await late.land()
    assert (await memos.get_or_raise(key, consistent=True)).seen == seen
