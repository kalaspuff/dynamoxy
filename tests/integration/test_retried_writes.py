"""Writes cut after they were sent, then retried (ADR 0046), on every backend: applied exactly once.

Writes by key and transactions with an idempotency ``token=``, transactions without one settled by
their instances' next writes, and writes of one kind settled by a write of another kind.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import uuid
from decimal import Decimal

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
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
    # is another request, settled by the item being gone.
    users = client.model(User)
    await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    user_condition = User.name == "Ada"
    token = t("req-u")
    await cut(
        client,
        "TransactWriteItems",
        users.delete(User.key(User.user_id.eq("u1")), condition=user_condition, token=token),
    )
    assert await users.delete(User.key(User.user_id.eq("u1")), condition=user_condition, token=token) is None
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None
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
async def test_a_write_that_settles_its_earlier_attempt_runs_its_before_hooks_once(client: dynamoxy.Client) -> None:
    players = client.model(Player)
    calls: list[str] = []
    for kind in ("before_save", "before_update", "before_delete", "after_save", "after_update", "after_delete"):
        client.hook(kind, Player)(lambda player, context, kind=kind: calls.append(kind))
    player = await players.create(Player(player_id="p1", name="Ada"))
    player.name = "Bo"
    await cut(client, "PutItem", player.save())
    calls.clear()
    player.name = "Cy"  # a rewrite on the version the cut save stored
    await player.save()
    assert calls == ["before_save", "after_save"]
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
async def test_a_write_with_a_token_of_an_instance_settles_its_own_cut_write(client: dynamoxy.Client) -> None:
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
