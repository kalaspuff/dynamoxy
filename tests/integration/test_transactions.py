"""Transactions and transactional reads on every backend."""

from __future__ import annotations

import gc
import uuid
import weakref
from datetime import UTC, datetime
from decimal import Decimal

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key
from tests.models import Article, Customer, Event, Order, Player, User

ANNOUNCED: list[str] = []


class Wallet(Model, table="wallets"):
    """Versioned, without timestamps: a transaction planned again sends the same request."""

    wallet_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


class Note(Model, table="notes"):
    """A model whose after_save hook fails for one instance."""

    note_id: Attr[str] = partition_key()
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.after_save
    def announce(self) -> None:
        ANNOUNCED.append(self.note_id)
        if self.note_id == "fails":
            raise RuntimeError("the hook failed")


@pytest.fixture
async def client_with_tables(client: dynamoxy.Client) -> dynamoxy.Client:
    await client.create_tables(User, Event, Customer, Order)
    return client


def order(order_id: str, total: str = "10") -> Order:
    return Order(customer_id="c1", order_id=order_id, placed_at=datetime(2026, 1, 1, tzinfo=UTC), total=Decimal(total))


async def test_a_transaction_planned_again_with_its_token_is_the_same_request(
    client_with_tables: dynamoxy.Client,
) -> None:
    # The version tokens of a transaction with an idempotency token derive from it: planned again
    # (an application's retry), it sends the same request, which DynamoDB applies once.
    client = client_with_tables
    await client.create_tables(Wallet)
    wallets = client.model(Wallet)
    await wallets.create(Wallet(wallet_id="w1"))
    token = uuid.uuid4().hex  # tokens are account-wide for 10 minutes: unique on a shared emulator
    for _ in range(2):
        async with client.transaction(token=token) as tx:
            tx.update(Wallet.key(Wallet.wallet_id.eq("w1")), Wallet.balance.add(10))
    stored = await wallets.get_or_raise(Wallet.wallet_id.eq("w1"))
    assert stored.balance == 10, "applied once"
    async with client.transaction(token=uuid.uuid4().hex) as tx:
        tx.update(Wallet.key(Wallet.wallet_id.eq("w1")), Wallet.balance.add(10))
    assert (await wallets.get_or_raise(Wallet.wallet_id.eq("w1"))).version != stored.version, (
        "another token, another version"
    )
    # Models with timestamps differ between plans anyway (see the transactions guide).


async def test_commit_applies_everything(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    user = await client.model(User).create(User(user_id="u1", email="a@example.com", name="Ada"))
    async with client.transaction() as tx:
        tx.create(Customer(customer_id="c1", name="Ada"))
        tx.create(order("o1"))
        tx.update(user, User.visits.add(5), User.tags.add({"vip"}))
        tx.put_item("events", {"stream": "s", "seq": 1, "kind": "raw"})
    assert len(tx) == 4
    assert await client.model(Customer).get(Customer.customer_id.eq("c1")) is not None
    assert (user.visits, user.tags) == (5, {"vip"}), "instances are refreshed"
    assert user.version == (await client.model(User).get_or_raise(User.user_id.eq("u1"))).version
    assert user.is_loaded
    assert (await client.model(User).get_or_raise(User.user_id.eq("u1"))).visits == 5
    assert await client.table("events").get({"stream": "s", "seq": 1}) == {"stream": "s", "seq": 1, "kind": "raw"}


async def test_instances_are_refreshed_with_list_elements_set_in_index_order(
    client: dynamoxy.Client,
) -> None:
    # A transaction returns no item, so the update is evaluated locally, like DynamoDB: list
    # elements are set in order of their index, and those past the end append in that order.
    await client.create_tables(Player)
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada", history=["x", "y", "z"]))
    async with client.transaction() as tx:
        tx.update(player, Player.history[4].set("b"), Player.history[3].set("a"))
    assert player.history == ["x", "y", "z", "a", "b"]
    assert (await players.get_or_raise(Player.player_id.eq("p1"))).history == player.history


async def test_canceled_transactions_explain_every_operation(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    await client.model(Order).create(order("o1"))
    await client.model(Order).create(order("o3"))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.create(order("o2"))
            tx.create(order("o1"))
            tx.check(Order, Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o3")), Order.total > 100)
    error = caught.value
    reasons = dynamoxy.cancellation_reasons(error)
    assert error.cancellation_reasons == reasons
    assert [reason.code for reason in reasons] == ["None", "ConditionalCheckFailed", "ConditionalCheckFailed"]
    assert [reason.operation for reason in reasons] == ["create Order", "create Order", "check Order"]
    assert isinstance(reasons[1].error, dynamoxy.ItemAlreadyExistsError)
    assert reasons[1].item is not None
    assert reasons[1].item["order_id"] == "o1"
    assert reasons[0].failed is False
    assert [type(specific) for specific in error.errors] == [
        dynamoxy.ItemAlreadyExistsError,
        dynamoxy.ConditionalCheckFailedError,
    ]
    assert await client.model(Order).get(Order.customer_id.eq("c1"), Order.order_id.eq("o2")) is None, (
        "nothing was written"
    )


async def test_failed_checks_and_dict_level_conditions_have_specific_errors(
    client_with_tables: dynamoxy.Client,
) -> None:
    client = client_with_tables
    await client.model(Order).create(order("o3"))
    await client.model(Event).put(Event(stream="s", seq=1, kind="a"))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.check(Order, Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o3")), Order.total > 100)
            tx.check(Order, Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("missing")), Order.total > 100)
            tx.check_item("events", {"stream": "s", "seq": 1}, dynamoxy.F("kind") == "b")
            tx.put_item("events", {"stream": "s", "seq": 2, "kind": "b"}, condition=dynamoxy.F("stream").exists())
    error = caught.value
    reasons = error.cancellation_reasons
    assert [reason.code for reason in reasons] == ["ConditionalCheckFailed"] * 4
    assert all(type(reason.error) is dynamoxy.ConditionalCheckFailedError for reason in reasons)
    stored, missing, raw, put = (reason.error for reason in reasons)
    assert isinstance(stored, dynamoxy.ConditionalCheckFailedError)
    assert stored.item is not None
    assert stored.item["order_id"] == "o3"
    assert stored.key == Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o3"))
    assert "check Order" in str(stored)
    assert isinstance(missing, dynamoxy.ConditionalCheckFailedError)
    assert missing.item is None
    assert "no item has the key" in str(missing)
    assert isinstance(raw, dynamoxy.ConditionalCheckFailedError)
    assert raw.key == {"stream": "s", "seq": 1}
    assert isinstance(put, dynamoxy.ConditionalCheckFailedError)
    assert put.key is None, "a put carries an item, not a key"
    assert error.errors == tuple(reason.error for reason in reasons)


async def test_cancellation_reasons_name_the_step_that_planned_them(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    await client.model(User).create(User(user_id="u1", email="ada@example.com", name="Ada"))
    await client.model(Order).create(order("o3"))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.create(User(user_id="u2", email="bob@example.com", name="Bob"))  # the item and its guard
            tx.check(Order, Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o3")), Order.total > 100)
    reasons = caught.value.cancellation_reasons
    assert [(reason.index, reason.step, reason.operation) for reason in reasons] == [
        (0, 0, "create User"),
        (1, 0, "create User"),
        (2, 1, "check Order"),
    ]
    assert [reason.step for reason in reasons if reason.failed] == [1]


async def test_unique_and_version_failures_in_transactions(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    users = client.model(User)
    ada = await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    stale = await users.get_or_raise(User.user_id.eq("u1"))
    await users.update(ada, User.visits.add(1))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.create(User(user_id="u2", email="ada@example.com", name="Bob"))
            tx.save(stale)
    errors = [reason.error for reason in dynamoxy.cancellation_reasons(caught.value) if reason.error is not None]
    assert {type(error) for error in errors} == {dynamoxy.UniqueConstraintError, dynamoxy.VersionConflictError}


async def test_delete_and_dict_level_operations(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    events = client.model(Event)
    for seq, kind in enumerate("abc", start=1):
        await events.put(Event(stream="s", seq=seq, kind=kind))
    async with client.transaction() as tx:
        tx.delete(Event.key(Event.stream.eq("s"), Event.seq.eq(1)), model=Event)
        tx.update_item("events", {"stream": "s", "seq": 2}, dynamoxy.F("kind").set("c"))
        tx.check_item("events", {"stream": "s", "seq": 3}, dynamoxy.F("kind") == "c")
        tx.delete_item("events", {"stream": "s", "seq": 4})
    assert await events.get(Event.stream.eq("s"), Event.seq.eq(1)) is None
    assert (await events.get_or_raise(Event.stream.eq("s"), Event.seq.eq(2))).kind == "c"


async def test_updates_by_key_of_inherited_fields(client: dynamoxy.Client) -> None:
    # Article.seen_at is declared by the abstract Timestamped; the update is one of an Article.
    await client.create_tables(Article)
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    key = Article.key(Article.article_id.eq("a1"), Article.published_at.eq(moment))
    await client.model(Article).create(Article(article_id="a1", published_at=moment))
    async with client.transaction() as tx:
        tx.update(key, Article.seen_at.set(moment))
    raw = await client.table("articles").get(key)
    assert raw is not None
    assert raw["seen_at"] == "2026-01-01T00:00:00.000000Z", "in Article's datetime_format"


async def test_tokens_make_retries_idempotent(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    events = client.model(Event)
    await events.put(Event(stream="t", seq=1, kind="k", payload={}))
    token = uuid.uuid4().hex  # tokens are account-wide: unique per logical operation, at most 36 characters
    for _ in range(2):
        transaction = client.transaction(token=token)
        transaction.update(
            Event.key(Event.stream.eq("t"), Event.seq.eq(1)), Event.payload["n"].set_if_not_exists(0), model=Event
        )
        await transaction.commit()
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):  # noqa: PT012 - the block commits
        transaction = client.transaction(token=token)
        transaction.put_item("events", {"stream": "t", "seq": 2, "kind": "other"})
        await transaction.commit()


async def test_transactions_validate_before_writing(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    transaction = client.transaction()
    for index in range(101):
        transaction.put_item("events", {"stream": "big", "seq": index, "kind": "k"})
    with pytest.raises(dynamoxy.ValidationError, match="DynamoDB allows 100"):
        await transaction.commit()
    with pytest.raises(dynamoxy.ValidationError, match="DynamoDB allows 100"):  # nothing was sent: planned again
        await transaction.commit()
    with pytest.raises(TypeError, match="pass model="):
        client.transaction().delete({"stream": "x", "seq": 1})  # type: ignore[call-overload]
    with pytest.raises(ValueError, match="1 to 36 characters"):
        client.transaction(token="x" * 37)
    with pytest.raises(ValueError, match="1 to 36 characters"):
        await client.execute_transaction([], token="")


async def test_a_transaction_of_far_too_many_steps_is_refused_before_it_reads() -> None:
    # A delete by key of a model with unique fields reads its item, one by one: a list of ids that a
    # client sent must not become as many reads before the transaction is refused.
    client = dynamoxy.testing.memory_client(tables=(User,))
    hooked: list[object] = []
    client.hook("before_save")(lambda user, _: hooked.append(user))
    transaction = client.transaction()
    transaction.create(User(user_id="new", email="new@example.com", name="New"))
    for index in range(1_000):
        transaction.delete(User.user_id.eq(f"u{index}"))
    with dynamoxy.testing.capture_events(client) as events:
        with pytest.raises(dynamoxy.ValidationError, match=r"has 1001 steps, .* DynamoDB allows 100"):
            await transaction.commit()
        with pytest.raises(dynamoxy.ValidationError, match=r"has 1001 steps"):  # nothing was sent: as before
            await transaction.commit()
    assert events == []
    assert hooked == []


async def test_a_transaction_of_200_steps_and_100_operations_is_written(client_with_tables: dynamoxy.Client) -> None:
    # The checks of deletes that found no item are dropped where another step writes the key.
    async with client_with_tables.transaction() as tx:
        for index in range(50):  # each user takes two operations, its item and the guard of its email
            tx.delete(User.user_id.eq(f"r{index}"))
            tx.delete(User.user_id.eq(f"r{index}"))
            tx.delete(User.user_id.eq(f"r{index}"))
            tx.create(User(user_id=f"r{index}", email=f"r{index}@example.com", name="R"))
    assert await client_with_tables.model(User).get(User.user_id.eq("r49")) is not None


async def test_aborted_blocks_do_not_commit(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    with pytest.raises(RuntimeError, match="abort"):  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.put_item("events", {"stream": "x", "seq": 1, "kind": "k"})
            raise RuntimeError("abort")
    assert await client.table("events").get({"stream": "x", "seq": 1}) is None


async def test_transact_get_reads_a_snapshot(client_with_tables: dynamoxy.Client) -> None:
    client = client_with_tables
    await client.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    await client.model(Order).create(order("o1", "42"))
    customer, found, missing = await client.transact_get(
        dynamoxy.Get(Customer, Customer.customer_id.eq("c1")),
        dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("o1")),
        dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("nope")),
    )
    assert isinstance(customer, Customer)
    assert customer.name == "Ada"
    assert isinstance(found, Order)
    assert found.total == Decimal(42)
    assert missing is None
    assert await client.transact_get() == ()


async def test_failing_hooks_after_a_commit_leave_every_instance_final(client: dynamoxy.Client) -> None:
    await client.create_tables(Note)
    ANNOUNCED.clear()
    failing, other = Note(note_id="fails"), Note(note_id="other")
    tx = client.transaction().create(failing).create(other)
    with pytest.raises(RuntimeError, match="the hook failed"):
        await tx.commit()
    assert ANNOUNCED == ["fails", "other"], "every hook ran"
    assert None not in (failing.version, other.version)
    assert other.is_loaded
    committed = other.version
    await other.save()
    assert other.version not in (None, committed)


class Cart(Model, table="carts"):
    """Unversioned: a transaction's update is refreshed from the item as last read."""

    cart_id: Attr[str] = partition_key()
    items: Attr[list[int] | None] = field(default=None)


async def test_commits_refresh_instances_whose_item_changed_since_the_read(client: dynamoxy.Client) -> None:
    await client.create_tables(Cart)
    carts = client.model(Cart)
    await carts.create(Cart(cart_id="c1"))
    loaded = await carts.get_or_raise(Cart.cart_id.eq("c1"))
    await carts.update(Cart.key(Cart.cart_id.eq("c1")), Cart.items.set([1]))  # another writer
    # The append applies to the stored item, not to the one read (which has no list): the
    # commit succeeded, and the instance is refreshed from the item as stored now.
    async with client.transaction() as tx:
        tx.update(loaded, Cart.items.append([2]))
    assert loaded.items == [1, 2]
    assert loaded.is_loaded
    assert (await carts.get_or_raise(Cart.cart_id.eq("c1"))).items == [1, 2]


async def test_commits_that_cannot_refresh_an_instance_do_not_fail(client: dynamoxy.Client) -> None:
    await client.create_tables(Cart)
    carts = client.model(Cart)
    await carts.create(Cart(cart_id="c1"))
    loaded = await carts.get_or_raise(Cart.cart_id.eq("c1"))
    await carts.update(Cart.key(Cart.cart_id.eq("c1")), Cart.items.set([1]))

    async def delete_after_the_commit(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "TransactWriteItems":
            remove()
            await carts.delete("c1")
        return response

    remove = client.use(delete_after_the_commit)
    await client.transaction().update(loaded, Cart.items.append([2])).commit()  # applied: no error
    assert not loaded.is_loaded, "the item is gone: the instance forgets the stored copy"


async def test_commits_whose_refresh_read_fails_do_not_fail(client: dynamoxy.Client) -> None:
    await client.create_tables(Cart)
    carts = client.model(Cart)
    await carts.create(Cart(cart_id="c1"))
    loaded = await carts.get_or_raise(Cart.cart_id.eq("c1"))
    await carts.update(Cart.key(Cart.cart_id.eq("c1")), Cart.items.set([1]))
    committed = False

    async def fail_reads_after_the_commit(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal committed
        if committed and request.operation == "GetItem":
            raise dynamoxy.TransportError("the connection dropped")
        response = await call_next(request)
        committed = committed or request.operation == "TransactWriteItems"
        return response

    remove = client.use(fail_reads_after_the_commit)
    await client.transaction().update(loaded, Cart.items.append([2])).commit()  # applied: no error
    remove()
    assert not loaded.is_loaded, "the item could not be read: the instance forgets the stored copy"
    assert (await carts.get_or_raise(Cart.cart_id.eq("c1"))).items == [1, 2]


async def test_commits_refresh_instances_whose_version_was_not_checked(client_with_tables: dynamoxy.Client) -> None:
    users = client_with_tables.model(User)
    await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    await users.update(User.key(User.user_id.eq("u1")), User.visits.increment(5))  # another writer
    # Never loaded: the update applies to the item as stored, so the instance is read after the
    # commit rather than evaluated from its own values, and has the stored version.
    instance = User(user_id="u1", email="a@example.com", name="Ada")
    async with client_with_tables.transaction() as tx:
        tx.update(instance, User.name.set("Bo"))
    stored = await users.get_or_raise(User.user_id.eq("u1"))
    assert instance == stored
    assert (instance.name, instance.visits) == ("Bo", 5)
    instance.age = 36
    await users.save(instance)  # the version checked is the one stored: nothing is lost
    assert (await users.get_or_raise(User.user_id.eq("u1"))).visits == 5
    # Unversioned and loaded: the commit does not check that the item is unchanged either.
    events = client_with_tables.model(Event)
    loaded = await events.create(Event(stream="s1", seq=1, kind="created"))
    await events.update(Event.key(Event.stream.eq("s1"), Event.seq.eq(1)), Event.payload.set({"by": "other"}))
    async with client_with_tables.transaction() as tx:
        tx.update(loaded, Event.kind.set("changed"))
    assert loaded == await events.get_or_raise(Event.stream.eq("s1"), Event.seq.eq(1))
    assert loaded.payload == {"by": "other"}


async def test_a_transaction_takes_one_hundred_operations_and_no_more(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    events = client.model(Event)
    tx = client.transaction()
    for seq in range(100):
        tx.put(Event(stream="s", seq=seq, kind="a"))
    await tx.commit()
    gets = [dynamoxy.Get(Event, Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(101)]
    found = await client.transact_get(*gets[:100])
    assert [event.seq for event in found if event is not None] == list(range(100))
    with pytest.raises(ValueError, match="at most 100 items, got 101"):
        await client.transact_get(*gets)
    tx = client.transaction()
    for seq in range(101):
        tx.delete(Event.key(Event.stream.eq("s"), Event.seq.eq(seq)), model=Event)
    with pytest.raises(dynamoxy.ValidationError, match="101 operations"):
        await tx.commit()
    assert await events.count(Event.stream.eq("s"), consistent=True) == 100


async def test_a_committed_transaction_takes_no_operations_and_no_second_commit(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    tx = client.transaction().put(Event(stream="s", seq=1, kind="a"))
    await tx.commit()
    with pytest.raises(RuntimeError, match="committed already"):
        tx.put(Event(stream="s", seq=2, kind="a"))  # would never be written
    with pytest.raises(RuntimeError, match="committed already"):
        await tx.commit()
    for token in ("x", "x" * 36):
        assert client.transaction(token=token).token == token


async def test_failed_conditions_of_raw_writes_hold_the_stored_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    stored = {"stream": "s", "seq": 1, "kind": "a"}
    await client.table("events").put(stored)
    key = {"stream": "s", "seq": 1}
    missing = dynamoxy.F("stream").not_exists()
    for tx in (
        client.transaction().put_item("events", stored, condition=missing),
        client.transaction().update_item("events", key, dynamoxy.F("kind").set("b"), condition=missing),
        client.transaction().delete_item("events", key, condition=missing),
        client.transaction().check_item("events", key, missing),
    ):
        with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
            await tx.commit()
        (error,) = caught.value.errors
        assert isinstance(error, dynamoxy.ConditionalCheckFailedError)
        assert error.item == stored


async def test_transactions_are_freed_without_the_garbage_collector() -> None:
    """A step that refers to its transaction is a cycle, which keeps the instances and costs time in collections."""
    async with dynamoxy.testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        for name in ("saved", "updated", "deleted", "checked"):
            await users.create(User(user_id=name, email=f"{name}@example.com", name="N"))
        for raw in ("u1", "u2", "u3"):
            await client.table("users").put({"user_id": raw})
        saved, updated = [await users.get_or_raise(User.user_id.eq(name)) for name in ("saved", "updated")]
        gc.collect()
        gc.disable()
        try:
            async with client.transaction() as tx:
                tx.create(User(user_id="new", email="new@example.com", name="N"))
                tx.put(User(user_id="put", email="put@example.com", name="N"))
                tx.save(saved)
                tx.update(updated, User.name.set("M"))
                tx.delete(User.user_id.eq("deleted"))
                tx.check(User, User.user_id.eq("checked"), User.name.exists())
                tx.put_item("users", {"user_id": "raw"})
                tx.update_item("users", {"user_id": "u1"}, dynamoxy.F("n").set(1))
                tx.delete_item("users", {"user_id": "u2"})
                tx.check_item("users", {"user_id": "u3"}, dynamoxy.F("user_id").exists())
            freed = weakref.ref(tx)
            del tx
            assert freed() is None
        finally:
            gc.enable()


async def test_two_operations_on_one_item_are_refused_also_after_a_raw_put(client: dynamoxy.Client) -> None:
    # The key of a raw put is not known, which must not end the check of the operations after it.
    await client.create_tables(Event)
    tx = client.transaction().put_item("events", {"stream": "s", "seq": 9, "kind": "raw"})
    tx.put(Event(stream="s", seq=1, kind="a")).put(Event(stream="s", seq=1, kind="b"))
    with pytest.raises(dynamoxy.ValidationError, match="writes one Event item twice"):
        await tx.commit()
    assert await client.table("events").scan(consistent=True).all() == []
