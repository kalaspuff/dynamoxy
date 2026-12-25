"""Repository behaviour on every backend (in-memory and the emulator)."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import enum
import gc
import re
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, ClassVar, Literal, cast, override

import pydantic
import pytest

import dynamoxy
import dynamoxy.testing
from dynamoxy import (
    Attr,
    F,
    GlobalIndex,
    Model,
    Projection,
    attr,
    field,
    partition_key,
    sort_key,
    testing,
    updated_at,
    version,
)
from dynamoxy.repository import _WritePlan
from dynamoxy.schema import schema_of
from tests.conftest import ClientFactory
from tests.helpers import at, record_consistent_reads, wait_for
from tests.models import Account, Article, Customer, Event, Order, OrderStatus, Player, Status, User


class Ticket(Model, table="tickets"):
    """Templates that use automatic fields, an immutable field and a timedelta counter."""

    ticket_id: Attr[str] = partition_key()
    state: Attr[str] = field(default="open")
    title: Attr[str] = field(default="")
    country: Attr[str] = field(default="SE", immutable=True)
    spent: Attr[timedelta] = field(default=timedelta(0))
    updated_at: Attr[datetime] = updated_at()
    version: Attr[str] = version()
    recent: Attr[str] = field(template="{updated_at}")
    state_recent: Attr[str] = field(template="{state}#{updated_at}")
    revision: Attr[str] = field(template="v{version}")


class Counter(Model, table="counters"):
    """Every field has a default: entries of a KEYS_ONLY index would decode without an error."""

    counter_id: Attr[str] = partition_key()
    group: Attr[str] = field(default="a")
    count: Attr[int] = field(default=0)
    note: Attr[str | None] = field(default=None)

    by_group = GlobalIndex(partition_key=group, projection=Projection.keys_only())


class Device(Model, table="devices"):
    device_id: Attr[uuid.UUID] = partition_key()
    label: Attr[str] = field(default="")


class Measurement(Model, table="measurements"):
    sensor: Attr[str] = partition_key()
    value: Attr[float] = sort_key()


def _one_word(value: str) -> str:
    if " " in value.strip():
        raise ValueError("must be one word")
    return value.strip().lower()


class Member(Model, table="members"):
    """Key and index key fields whose validators normalize values, and refuse some."""

    handle: Attr[str] = partition_key(min_length=2, validators=(str.lower,))
    email: Attr[str] = field(unique=True, validators=(str.lower,))
    team: Attr[str] = field(default="core", validators=(_one_word,))

    by_email = GlobalIndex(partition_key=email)
    by_team = GlobalIndex(partition_key=team, sort_key=handle)


class Post(Model, table="posts"):
    author: Attr[str] = partition_key(validators=(str.lower,))
    slug: Attr[str] = sort_key(validators=(_one_word,))


def make_user(user_id: str = "u1", **changes: Any) -> User:
    values: dict[str, Any] = {"user_id": user_id, "email": f"{user_id}@example.com", "name": user_id.upper()}
    values.update(changes)
    return User(**values)


@pytest.fixture
async def users(client: dynamoxy.Client) -> dynamoxy.Repository[User]:
    await client.create_tables(User)
    return client.model(User)


@pytest.fixture
async def events(client: dynamoxy.Client) -> dynamoxy.Repository[Event]:
    await client.create_tables(Event)
    return client.model(Event)


async def test_create_get_and_automatic_fields(users: dynamoxy.Repository[User]) -> None:
    before = datetime.now(UTC) - timedelta(seconds=1)
    user = await users.create(make_user())
    assert user.version is not None
    assert len(user.version) == 16, "a random version token"
    assert user.created_at is not None
    assert user.created_at >= before
    assert user.updated_at == user.created_at
    assert user.is_loaded
    fetched = await users.get(User.user_id.eq("u1"))
    assert fetched == user
    assert fetched is not None
    assert fetched.is_loaded
    assert await users.get(User.user_id.eq("missing")) is None
    assert await users.exists(User.user_id.eq("u1"))
    assert not await users.exists(User.user_id.eq("missing"))
    with pytest.raises(dynamoxy.ItemNotFoundError, match="does not exist"):
        await users.get_or_raise(User.user_id.eq("missing"))


async def test_an_update_of_no_item_raises_with_the_attempts_and_duration_of_its_call(
    users: dynamoxy.Repository[User],
) -> None:
    with pytest.raises(dynamoxy.ItemNotFoundError) as caught:
        await users.update(User.user_id.eq("missing"), User.name.set("Ada"))
    assert (caught.value.attempts, caught.value.operation) == (1, "UpdateItem")
    assert caught.value.duration is not None


async def test_create_refuses_existing_keys(users: dynamoxy.Repository[User]) -> None:
    await users.create(make_user())
    with pytest.raises(dynamoxy.ItemAlreadyExistsError) as caught:
        await users.create(make_user(email="other@example.com"))
    assert caught.value.key == {"user_id": "u1"}
    assert isinstance(caught.value, dynamoxy.ConditionalCheckFailedError)
    assert caught.value.retryable is False


async def test_put_replaces_and_save_checks_versions(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    stale = await users.get_or_raise(User.user_id.eq("u1"))
    created_version = user.version
    user.name = "Ada"
    await users.save(user)
    assert user.version not in (None, created_version)
    stale.name = "Stale"
    with pytest.raises(dynamoxy.VersionConflictError) as caught:
        await users.save(stale)
    assert caught.value.expected_version == created_version
    assert (await users.get_or_raise(User.user_id.eq("u1"))).name == "Ada"
    await users.refresh(stale)
    assert stale.name == "Ada"
    assert stale.version == user.version
    stale.name = "Fresh"
    await users.save(stale)
    replacement = make_user(name="Replaced")
    await users.put(replacement)
    assert (await users.get_or_raise(User.user_id.eq("u1"))).name == "Replaced"


async def test_save_of_a_new_versioned_item_requires_absence(users: dynamoxy.Repository[User]) -> None:
    await users.save(make_user())
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(make_user(email="second@example.com"))


async def test_stale_instances_never_match_a_version_again(users: dynamoxy.Repository[User]) -> None:
    # Versions are random tokens (ADR 0022): a counter restarted at 1 on a put() of an instance
    # that was not loaded and on delete-and-create, so a stale instance passed its check again.
    await users.create(make_user())
    stale = await users.get_or_raise(User.user_id.eq("u1"))
    await users.put(make_user(name="Replaced"))  # not loaded: a new item over the old one
    stale.name = "Stale"
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(stale)
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.update(stale, User.visits.add(1))
    await users.refresh(stale)
    await users.delete(stale)
    await users.create(make_user(name="Created again"))
    stale.name = "Stale"
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(stale)
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.delete(stale)
    assert (await users.get_or_raise(User.user_id.eq("u1"))).name == "Created again"
    for user_id in ("u2", "u3"):
        await users.create(make_user(user_id))
    versions = {
        user.version
        for user in await users.batch_get([User.user_id.eq("u1"), User.user_id.eq("u2"), User.user_id.eq("u3")])
    }
    assert None not in versions
    assert len(versions) == 3, "every write has a token of its own"


async def test_numeric_versions_are_not_read(users: dynamoxy.Repository[User]) -> None:
    # Counters stored before versions were tokens (ADR 0022) are not migrated.
    await users.table.put({"user_id": "u1", "email": "u1@example.com", "name": "U1", "version": 3})
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"version: cannot decode a stored int as str"):
        await users.get(User.user_id.eq("u1"))


def test_version_fields_hold_text() -> None:
    class Counted(dynamoxy.Model, table="counted"):
        counted_id: Attr[str] = partition_key()
        version: Attr[int] = version()

    with pytest.raises(TypeError, match=r"Counted\.version: a version\(\) field holds a random token.*Attr\[str\]"):
        dynamoxy.schema_of(Counted)


async def test_copies_save_like_new_instances(users: dynamoxy.Repository[User]) -> None:
    original = make_user("u1")
    # A fixed moment: the copy's own timestamp is later even where the clock is coarse (Windows'
    # clock advances in steps of about 15 ms on Python 3.12).
    original.created_at = at(1)
    await users.create(original)
    await users.update(original, User.visits.add(1))
    clone = original.copy(user_id="u2", email="u2@example.com")
    assert (clone.version, clone.created_at, clone.updated_at, clone.is_loaded) == (None, None, None, False)
    assert clone.visits == 1, "the other values are copied"
    await users.save(clone)  # a new item: a version and timestamps of its own
    assert clone.version not in (None, original.version)
    assert clone.created_at is not None
    assert clone.created_at > at(1), "not the original's"
    assert (await users.get_or_raise(User.user_id.eq("u1"))).version == original.version, "the original is unchanged"
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(original.copy(name="Same key"))  # like a new instance: the key must be free
    kept = original.copy(user_id="u3", email="u3@example.com", created_at=original.created_at)
    await users.create(kept)
    assert kept.created_at == at(1), "automatic fields given as changes are kept"


async def test_update_actions(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user(tags={"a"}))
    created = user.created_at
    returned = await users.update(
        user,
        User.visits.add(2),
        User.tags.add({"b", "c"}),
        User.name.set("Ada"),
        User.age.set(36),
    )
    assert returned is user
    assert (user.visits, user.tags, user.name, user.age) == (2, {"a", "b", "c"}, "Ada", 36)
    assert user.version == (await users.get_or_raise(User.user_id.eq(user.user_id))).version
    assert user.created_at == created
    assert user.updated_at is not None
    assert user.updated_at >= created
    await users.update(user, User.tags.delete({"a", "b"}), User.age.remove(), User.visits.set(User.visits + 10))
    stored = await users.get_or_raise(User.user_id.eq("u1"))
    assert (stored.tags, stored.age, stored.visits, stored.version) == ({"c"}, None, 12, user.version)
    by_key = await users.update(User.key(User.user_id.eq("u1")), User.visits.decrement(2))
    assert by_key.visits == 10
    assert by_key.version not in (None, user.version)


async def test_upserts_that_create_render_derived_attributes_from_the_new_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    players = client.model(Player)
    # Never written: the increment applies to no item, so the rank is rendered from the score
    # stored (1), not from the instance's (5 + 1).
    player = Player(player_id="p1", name="Ada", score=5)
    await players.update(player, Player.name.set("Ada"), Player.score.increment(1), upsert=True)
    item = await players.table.get({"player_id": "p1"}, consistent=True)
    assert item is not None
    assert (item["score"], item["rank"]) == (1, "SCORE#00000001")
    assert (player.score, player.rank) == (1, "SCORE#00000001")


async def test_update_requires_the_item_unless_upsert(events: dynamoxy.Repository[Event]) -> None:
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await events.update(Event.key(Event.stream.eq("s"), Event.seq.eq(1)), Event.kind.set("x"))
    created = await events.update(Event.key(Event.stream.eq("s"), Event.seq.eq(1)), Event.kind.set("x"), upsert=True)
    assert (created.stream, created.seq, created.kind) == ("s", 1, "x")
    assert created.payload == {}, "untouched fields get their defaults"
    with pytest.raises(ValueError, match=r"Event\.kind\.set_if_not_exists"):
        await events.update(Event.key(Event.stream.eq("s"), Event.seq.eq(1)), Event.payload["n"].set(1), upsert=True)
    again = await events.update(
        Event.key(Event.stream.eq("s"), Event.seq.eq(1)),
        Event.payload["n"].set(1),
        Event.kind.set_if_not_exists("y"),
        upsert=True,
    )
    assert (again.kind, again.payload) == ("x", {"n": 1}), "existing items keep their values"


async def test_upserts_create_complete_items(client: dynamoxy.Client) -> None:
    await client.create_tables(User, Customer, Order)
    users = client.model(User)
    with dynamoxy.collect() as collected, pytest.raises(ValueError, match=r"required field\(s\) email, name"):
        await users.update(User.key(User.user_id.eq("u1")), User.visits.add(1), upsert=True)
    with pytest.raises(ValueError, match="must set it in the actions"):
        await users.update(make_user("u2"), User.visits.add(1), upsert=True)
    assert collected.calls == 0, "refused before any I/O"
    created = await users.update(
        User.key(User.user_id.eq("u3")),
        User.email.set("u3@example.com"),
        User.name.set("Ann"),
        User.visits.add(2),
        upsert=True,
    )
    assert (created.visits, created.status, created.tags) == (2, Status.ACTIVE, set())
    assert created.version is not None
    assert created.created_at is not None
    assert created.created_at == created.updated_at
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.update(
            User.key(User.user_id.eq("u4")), User.email.set("u3@example.com"), User.name.set("Bo"), upsert=True
        )
    loaded = await users.get_or_raise(User.user_id.eq("u3"))
    await users.update(loaded, User.visits.add(1), upsert=True)  # loaded: its guard exists already
    assert loaded.visits == 3
    orders = client.model(Order)
    placed = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="pass the key as field values"):
        await orders.update(
            Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o1")), Order.total.set(10), upsert=True
        )
    upserted = await orders.update(
        {"customer_id": "c1", "order_id": "o1"}, Order.placed_at.set(placed), Order.total.set(10), upsert=True
    )
    assert (upserted.pk, upserted.sk, upserted.status) == ("CUSTOMER#c1", "ORDER#o1", OrderStatus.NEW)
    found = await orders.query(Order.customer_id.eq("c1")).all()
    assert [order.order_id for order in found] == ["o1"], "the entity type is written"
    assert (found[0].gsi1pk, found[0].gsi1sk) == ("STATUS#new", placed.isoformat(timespec="microseconds"))
    by_status = await orders.query(Order.status.eq(OrderStatus.NEW), index=Order.by_status).all()
    assert [order.order_id for order in by_status] == ["o1"], "derived index keys are written"
    await orders.update(
        {"customer_id": "c1", "order_id": "o1"},
        Order.status.set(OrderStatus.PAID),
        Order.placed_at.set_if_not_exists(placed),
        Order.total.set_if_not_exists(0),
        upsert=True,
    )
    paid = await orders.get_or_raise(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))
    assert (paid.status, paid.gsi1pk, paid.total) == (OrderStatus.PAID, "STATUS#paid", 10)


async def test_derived_attributes_follow_arithmetic_updates(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    players = client.model(Player)
    ada = await players.create(Player(player_id="p1", name="Ada"))
    await players.create(Player(player_id="p2", name="Bo", score=5))
    await players.update(ada, Player.score.add(10))  # a loaded instance: computed from the stored item
    assert ada.rank == "SCORE#00000010"
    await players.update(
        Player.key(Player.player_id.eq("p2")), Player.score.set(Player.score + 20)
    )  # by key: read first
    async with client.transaction() as tx:
        tx.update(ada, Player.score.increment(3))
    assert ada.rank == "SCORE#00000013"
    created = await players.update(
        Player.key(Player.player_id.eq("p3")), Player.name.set_if_not_exists("Cy"), Player.score.add(7), upsert=True
    )
    assert created.rank == "SCORE#00000007"
    ranked = await players.query(Player.board.eq("global"), index=Player.by_rank).descending().all()
    assert [(player.player_id, player.rank) for player in ranked] == [
        ("p2", "SCORE#00000025"),
        ("p1", "SCORE#00000013"),
        ("p3", "SCORE#00000007"),
    ]


async def test_update_conditions_and_version_conflicts(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await users.update(user, User.visits.add(1), condition=User.status == Status.SUSPENDED)
    assert not isinstance(caught.value, dynamoxy.VersionConflictError)
    stale = await users.get_or_raise(User.user_id.eq("u1"))
    await users.update(user, User.visits.add(1))
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.update(stale, User.visits.add(1))
    await users.update(stale.copy(), User.visits.add(1)) if False else None  # copies are not loaded


async def test_update_rejects_keys_and_derived_attributes(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    with pytest.raises(ValueError, match="key or derived"):
        await users.update(user, User.user_id.set("u2"))
    with pytest.raises(ValueError, match="at least one action"):
        await users.update(user)


async def test_delete_returns_the_item_and_checks_versions(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    stale = await users.get_or_raise(User.user_id.eq("u1"))
    await users.update(user, User.visits.add(1))
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.delete(stale)
    deleted = await users.delete(user)
    assert deleted is not None
    assert deleted.visits == 1
    assert not user.is_loaded
    assert await users.delete("u1") is None
    assert await users.get(User.user_id.eq("u1")) is None


async def test_delete_with_conditions(events: dynamoxy.Repository[Event]) -> None:
    await events.put(Event(stream="s", seq=1, kind="keep"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await events.delete(("s", 1), condition=Event.kind == "drop")
    deleted = await events.delete(("s", 1), condition=Event.kind == "keep")
    assert deleted is not None
    assert deleted.kind == "keep"


async def test_batches(events: dynamoxy.Repository[Event]) -> None:
    items = [Event(stream="s", seq=index, kind="even" if index % 2 == 0 else "odd") for index in range(130)]
    await events.batch_put(items)
    keys = [Event.key(Event.stream.eq("s"), Event.seq.eq(index)) for index in range(0, 130, 3)] + [
        Event.key(Event.stream.eq("s"), Event.seq.eq(999))
    ]
    found = await events.batch_get(keys)
    assert [event.seq for event in found] == list(range(0, 130, 3)), "order follows the keys; missing are skipped"
    assert await events.count(Event.stream.eq("s")) == 130
    await events.batch_delete([("s", index) for index in range(100)])
    assert await events.count(Event.stream.eq("s")) == 30


async def test_batch_writer_deduplicates_and_flushes(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    async with client.batch_writer(flush_size=10) as batch:
        for index in range(25):
            await batch.put(Event(stream="w", seq=index % 20, kind=f"v{index}"))
        await batch.delete(Event.key(Event.stream.eq("w"), Event.seq.eq(0)), model=Event)
    assert await events.count(Event.stream.eq("w")) == 19
    latest = await events.get(Event.stream.eq("w"), Event.seq.eq(1))
    assert latest is not None
    assert latest.kind in ("v1", "v21")


async def test_query_order_paging_and_cursors(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put(
        [Event(stream="q", seq=index, kind="even" if index % 2 == 0 else "odd") for index in range(20)]
    )
    query = events.query(Event.stream.eq("q"))
    assert [event.seq async for event in query] == list(range(20))
    assert [event.seq for event in await query.descending().limit(3).all()] == [19, 18, 17]
    first_page = await query.page_size(7).page()
    assert [event.seq for event in first_page] == list(range(7))
    assert first_page.cursor is not None
    assert first_page.has_more
    second_page = await query.page_size(7).after(first_page.cursor).page()
    assert [event.seq for event in second_page] == list(range(7, 14))
    pages = [page async for page in query.page_size(8).pages()]
    assert sum(len(page) for page in pages) == 20
    odd = query.filter(Event.kind == "odd")
    assert await odd.count() == 10
    assert [event.seq for event in await odd.limit(4).all()] == [1, 3, 5, 7]
    assert (await query.where(Event.seq.between(5, 8)).all())[-1].seq == 8
    assert (await query.where(Event.seq >= 18).first()).seq == 18  # type: ignore[union-attr]
    assert await query.where(Event.seq > 100).first() is None
    assert not await query.where(Event.seq > 100).exists()
    assert (await query.where(Event.seq == 4).one()).seq == 4
    with pytest.raises(ValueError, match="more than one"):
        await query.one()
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await query.where(Event.seq > 100).one()
    with pytest.raises(dynamoxy.ValidationError, match="invalid cursor"):
        await query.after("not-a-cursor").page()


async def test_cursors_of_another_partition_are_refused_before_any_request(
    events: dynamoxy.Repository[Event],
) -> None:
    await events.batch_put([Event(stream=stream, seq=seq, kind="k") for stream in ("a", "b") for seq in range(3)])
    page = await events.query(Event.stream.eq("a")).page_size(1).page()
    assert page.cursor is not None
    with dynamoxy.collect() as collected:
        with pytest.raises(dynamoxy.ValidationError, match="invalid cursor: it continues a query of another partition"):
            events.query(Event.stream.eq("b")).after(page.cursor)
        raw = events.table.query(dynamoxy.F("stream") == "b")
        with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
            raw.after(page.cursor)
        reordered = events.table.query(dynamoxy.F("seq") >= 0, dynamoxy.F("stream") == "b")
        with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
            reordered.after(page.cursor)
        same_seq = events.table.query(dynamoxy.F("seq") == 0, dynamoxy.F("stream") == "b")
        with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
            same_seq.after(page.cursor)
        with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
            events.query(Event.stream.eq("b")).after({"seq": 0})
    assert collected.calls == 0
    following = await events.query(Event.stream.eq("a")).page_size(1).after(page.cursor).page()
    assert [event.seq for event in following] == [1]
    with pytest.raises(dynamoxy.ValidationError) as caught:
        events.query(Event.stream.eq("b")).after(page.cursor)
    assert [error.path for error in caught.value.errors] == ["cursor"]
    assert all(error.value is None for error in caught.value.errors), "a cursor holds key values"


async def test_cursors_are_checked_on_index_collection_and_float_partitions(client: dynamoxy.Client) -> None:
    table = f"cursors-{uuid.uuid4().hex[:8]}"

    class Reading(Model, table=table, entity="Reading"):
        sensor: Attr[float] = partition_key()
        seq: Attr[int] = sort_key()
        site: Attr[str]

        by_site = GlobalIndex(partition_key="site", sort_key="seq")

    class Calibration(Model, table=table, entity="Calibration"):
        sensor: Attr[float] = partition_key()
        seq: Attr[int] = sort_key()

    await client.create_tables(Reading, Calibration)
    readings = client.model(Reading)
    await readings.batch_put(
        [Reading(sensor=sensor, seq=seq, site=site) for sensor, site in ((0.1, "x"), (0.2, "y")) for seq in range(3)]
    )
    page = await readings.query(Reading.sensor.eq(0.1)).page_size(1).page()
    following = await readings.query(Reading.sensor.eq(0.1)).page_size(1).after(page.cursor).page()
    assert [reading.seq for reading in following] == [1], "a float partition continues with its own cursor"
    raw = await readings.table.query(F("sensor") == 0.1).page_size(1).page()
    assert len(await readings.table.query(F("sensor") == 0.1).after(raw.cursor).all()) == 2
    collection = client.collection(Reading, Calibration)
    mixed = await collection.query(Reading.sensor.eq(0.1)).page_size(1).page()
    assert len(await collection.query(Reading.sensor.eq(0.1)).after(mixed.cursor).all()) == 2
    by_site = await readings.query(Reading.site.eq("x"), index=Reading.by_site).page_size(1).page()
    assert len(await readings.query(Reading.site.eq("x"), index=Reading.by_site).after(by_site.cursor).all()) == 2
    with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
        readings.query(Reading.sensor.eq(0.2)).after(page.cursor)
    with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
        collection.query(Reading.sensor.eq(0.2)).after(mixed.cursor)
    with pytest.raises(dynamoxy.InvalidCursorError, match="another partition"):
        readings.query(Reading.site.eq("y"), index=Reading.by_site).after(by_site.cursor)
    with pytest.raises(dynamoxy.InvalidCursorError, match="another table or index"):
        readings.query(Reading.site.eq("x"), index=Reading.by_site).after(page.cursor)


async def test_limits_bound_requests_and_cursors_continue_after_the_last_item(
    events: dynamoxy.Repository[Event],
) -> None:
    await events.batch_put(
        [Event(stream="c", seq=index, kind="even" if index % 2 == 0 else "odd") for index in range(40)]
    )
    even = events.query(Event.stream.eq("c")).filter(Event.kind == "even")
    page = await even.limit(5).page()
    assert page.scanned_count == 5, "page() evaluates at most `limit` items, like page_size"
    assert [event.seq for event in page] == [0, 2, 4]
    assert page.cursor is not None
    # An API handing out five items and the cursor of their page at a time sees every item once:
    # the page cut at the limit continues right after its last item.
    seen: list[int] = []
    cursor: str | None = None
    for _ in range(20):
        query = even.limit(5).after(cursor) if cursor else even.limit(5)
        pages = [page async for page in query.pages()]
        seen += [event.seq for page in pages for event in page.items]
        cursor = pages[-1].cursor
        if cursor is None:
            break
    assert seen == list(range(0, 40, 2))
    rows = await even.limit(3).project(Event.kind).all()
    assert rows == [{"kind": "even"}] * 3, "key attributes read for cursors stay out of projections"


class Logged(Model, table="logged"):
    """Counts the instances it decodes (``after_load`` runs once per decoded item)."""

    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    kind: Attr[str] = field(default="")
    decoded: ClassVar[int] = 0

    @dynamoxy.after_load
    def _count(self) -> None:
        Logged.decoded += 1


async def test_filtered_limits_evaluate_and_decode_what_they_return(client: dynamoxy.Client) -> None:
    await client.create_tables(Logged)
    logged = client.model(Logged)
    await logged.batch_put([Logged(stream="s", seq=i, kind="skip" if i % 10 == 0 else "x") for i in range(1000)])
    limits: list[int | None] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in ("Query", "Scan"):
            limits.append(request.params.get("limit"))
        return await call_next(request)

    client.use(record)
    Logged.decoded = 0
    matching = logged.query(Logged.stream.eq("s")).filter(Logged.kind == "x")
    rows = await matching.limit(10).all()
    assert [row.seq for row in rows] == [1, 2, 3, 4, 5, 6, 7, 8, 9, 11]
    assert Logged.decoded == 10, "items past the limit are not decoded"
    assert limits == [10, 4], "the first page left one item to find: the next request asks for four times that"
    # The page cut at the limit continues right after its last item.
    pages = [page async for page in matching.limit(10).pages()]
    rest = await matching.after(pages[-1].cursor).limit(2).all()
    assert [row.seq for row in rest] == [12, 13]
    limits.clear()
    assert (await matching.page_size(3).limit(10).all())[-1].seq == 11
    assert limits == [3, 3, 3, 3], "page_size() bounds what the limit asks for"
    limits.clear()
    Logged.decoded = 0
    assert (await logged.query(Logged.stream.eq("s")).filter(Logged.kind == "skip").descending().first()).seq == 990  # type: ignore[union-attr]
    assert (limits, Logged.decoded) == ([1, 4, 16], 1), "first() of a rare value: requests grow fourfold"
    limits.clear()
    assert await logged.query(Logged.stream.eq("s")).filter(Logged.kind == "none").limit(5).all() == []
    assert limits[:3] == [5, 20, 80], "nothing matches: the requests grow until the partition is read"
    # The segments of a parallel scan share its limit: each request asks for what the scan still
    # needs, and the scan decodes only the items it returns.
    limits.clear()
    Logged.decoded = 0
    found = await logged.scan().segments(4).filter(Logged.kind == "x").limit(5).all()
    assert (len(found), Logged.decoded) == (5, 5)
    assert all(limit is not None and limit <= 5 * 4**3 for limit in limits), limits


async def test_parallel_scans_of_tables_by_name_need_no_key_names(client: dynamoxy.Client) -> None:
    # A segment stops at the limit without a cursor to continue from: nothing looks up the table's
    # key attributes (DescribeTable) for a scan of a table by name. One item in 20 matches, so pages
    # come back short and later requests ask for more than the limit leaves: such a page is cut.
    await client.create_tables(Logged)
    items = [Logged(stream=f"s{i % 40}", seq=i, kind="x" if i % 20 == 0 else "y") for i in range(400)]
    await client.model(Logged).batch_put(items)
    operations: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        operations.append(request.operation)
        return await call_next(request)

    client.use(record)
    table = client.table("logged")
    rows = await table.scan().segments(4).filter(F("kind") == "x").limit(3).all()
    assert len(rows) == 3
    assert set(operations) == {"Scan"}, operations


async def test_queries_take_one_sort_key_condition(events: dynamoxy.Repository[Event]) -> None:
    query = events.query(Event.stream.eq("q"))
    with pytest.raises(dynamoxy.ValidationError, match="one sort key condition"):
        query.where(Event.seq >= 1).where(Event.seq <= 5)
    with pytest.raises(dynamoxy.ValidationError, match="one sort key condition"):
        query.where(Event.seq >= 1, Event.seq <= 5)
    with pytest.raises(dynamoxy.ValidationError, match="one sort key condition"):
        events.query(Event.stream.eq("q"), Event.seq.eq(1)).where(Event.seq >= 1)
    assert await query.where(Event.seq.between(1, 5)).all() == []


async def test_parallel_scans_that_stop_early_finish(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put([Event(stream=f"s{index % 7}", seq=index, kind="k") for index in range(300)])
    scan = events.scan().segments(4)

    def workers() -> list[asyncio.Task[Any]]:
        # A task of another test's async generator closing wraps an async_generator_athrow, which has no
        # __qualname__: only look at the coroutines that have one.
        return [task for task in asyncio.all_tasks() if getattr(task.get_coro(), "__qualname__", "").endswith("worker")]

    # Every segment fills the queue while the scan stops after one item: nothing may block.
    assert len(await asyncio.wait_for(scan.limit(1).all(), timeout=10)) == 1
    assert len(await asyncio.wait_for(scan.limit(5).all(), timeout=10)) == 5
    assert await asyncio.wait_for(scan.first(), timeout=10) is not None
    assert not workers(), "first() stops its segments"
    async for _ in scan:
        break
    await wait_for(lambda: not workers())
    assert len(await scan.all()) == 300
    with pytest.raises(TypeError, match="every segment from its start"):
        await events.scan().after({"stream": "s1", "seq": 1}).segments(2).all()


async def test_projection_returns_dicts(events: dynamoxy.Repository[Event]) -> None:
    await events.put(Event(stream="p", seq=1, kind="k", payload={"x": 1, "y": 2}))
    rows = await events.query(Event.stream.eq("p")).project(Event.kind, F("payload")["x"]).all()
    assert rows == [{"kind": "k", "payload": {"x": 1}}]


class Sale(Model, table="sales"):
    """A wide model read in part: aggregations need a few attributes and the model's properties."""

    store: Attr[str] = partition_key()
    sale_id: Attr[str] = sort_key()
    region: Attr[str] = field(default="eu")
    amount: Attr[Decimal] = field(default=Decimal(0))
    vat: Attr[Decimal] = field(default=Decimal("0.25"))
    customer: Attr[str]
    receipt: Attr[str | None] = field(default=None, unique=True)
    lines: Attr[list[str]] = field(default_factory=list)
    version: Attr[str] = version()

    by_region = GlobalIndex(partition_key=region, sort_key=sale_id, projection=Projection.include(amount))

    @property
    def gross(self) -> Decimal:
        return self.amount * (1 + self.vat)


async def test_projections_read_partial_instances(client: dynamoxy.Client) -> None:
    await client.create_tables(Sale)
    sales = client.model(Sale)
    for index in range(6):
        await sales.create(
            Sale(store="s1", sale_id=f"{index}", amount=Decimal(index), vat=Decimal("0.1"), customer=f"c{index}")
        )
    await sales.update(
        Sale.key(Sale.store.eq("s1"), Sale.sale_id.eq("0")), Sale.receipt.set("r0"), Sale.lines.set(["a"])
    )
    partial = await sales.query(Sale.store.eq("s1")).project(Sale.amount, Sale.vat, as_model=True).all()
    assert [sale.gross for sale in partial] == [Decimal(index) * Decimal("1.1") for index in range(6)]
    first = partial[0]
    assert (first.store, first.sale_id, first.region, first.receipt, first.lines) == ("s1", "0", "eu", None, [])
    assert not first.is_loaded, "not read whole: unread fields read as defaults or not at all"
    with pytest.raises(AttributeError, match=r"Sale\.customer was not read: the instance holds only the fields"):
        _ = first.customer
    for write in (sales.save, sales.put, sales.create):
        with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
            await write(first)
    with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
        await client.transaction().save(first).commit()
    # Updates and deletes plan as by key: unique guards and versions as stored.
    await first.update(Sale.receipt.set("r1"))
    assert (first.customer, first.receipt, first.lines, first.is_loaded) == ("c0", "r1", ["a"], True), "refreshed"
    assert (await sales.verify_unique()).ok, "the guard of r0 went with it"
    scanned = await sales.scan().limit(4).project(Sale.amount, as_model=True).all()
    assert len(scanned) == 4
    last = scanned[-1]
    await last.refresh()
    assert last.customer.startswith("c")
    by_index = await sales.query(Sale.region.eq("eu"), index=Sale.by_region).project(Sale.amount, as_model=True).all()
    assert sorted(sale.amount for sale in by_index) == [Decimal(index) for index in range(6)], "an INCLUDE index"
    gone = (await sales.query(Sale.store.eq("s1"), Sale.sale_id.eq("5")).project(Sale.amount, as_model=True).all())[0]
    await gone.delete()
    assert await sales.get(Sale.store.eq("s1"), Sale.sale_id.eq("5")) is None
    with pytest.raises(ValueError, match=r"reads whole attributes into fields, not paths into them"):
        sales.query(Sale.store.eq("s1")).project(Sale.lines[0], as_model=True)
    with pytest.raises(TypeError, match=r"needs a model read"):
        client.table("sales").scan().project("amount", as_model=True)


async def test_partial_instances_write_only_what_they_know(client: dynamoxy.Client) -> None:
    await client.create_tables(Sale, Customer, Order)
    sales = client.model(Sale)
    await sales.create(Sale(store="s1", sale_id="1", amount=Decimal(1), customer="ada", lines=["a"]))
    # A transaction's update refreshes the instance from the item as stored, not from made-up values.
    [sale] = await sales.query(Sale.store.eq("s1")).project(Sale.amount, as_model=True).all()
    await client.transaction().update(sale, Sale.amount.set(Decimal(2))).commit()
    assert (sale.amount, sale.customer, sale.lines, sale.is_loaded) == (Decimal(2), "ada", ["a"], True)
    [sale] = await sales.query(Sale.store.eq("s1")).project(Sale.amount, as_model=True).all()
    with pytest.raises(ValueError, match=r"copy\(\): this instance holds only the fields a projection read"):
        sale.copy(sale_id="2")
    with pytest.raises(ValueError, match=r"update\(upsert=True\): this instance holds only the fields"):
        await sales.update(sale, Sale.amount.set(Decimal(3)), upsert=True)
    await sale.delete()
    with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
        await sales.create(sale), "still partial after a delete: creating it would store made-up values"
    # Templated keys: the instance addresses its item by the key as read.
    orders = client.model(Order)
    await orders.create(
        Order(customer_id="c1", order_id="o1", placed_at=datetime(2026, 1, 1, tzinfo=UTC), total=Decimal(5))
    )
    [order] = await orders.query(Order.customer_id.eq("c1")).project(Order.total, as_model=True).all()
    with pytest.raises(AttributeError, match="was not read"):
        _ = order.customer_id  # a field the key template uses, not read
    assert order.primary_key() == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    await order.update(Order.total.set(Decimal(6)))
    assert (order.customer_id, order.total) == ("c1", Decimal(6)), "refreshed whole"
    [order] = await orders.query(Order.customer_id.eq("c1")).project(Order.total, as_model=True).all()
    await order.refresh()
    assert order.order_id == "o1"
    [order] = await orders.query(Order.customer_id.eq("c1")).project(Order.total, as_model=True).all()
    await order.delete()
    assert await orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1")) is None


class Hooked(Model, table="hooked"):
    """Hooks that read a field projections may leave out."""

    hooked_id: Attr[str] = partition_key()
    title: Attr[str]
    amount: Attr[int] = field(default=0)
    saved: ClassVar[list[str]] = []

    @dynamoxy.before_save
    def _record(self) -> None:
        Hooked.saved.append(self.title.lower())

    @dynamoxy.before_update
    def _record_update(self) -> None:
        Hooked.saved.append(self.title.lower())


async def test_whole_item_writes_refuse_partial_instances_before_their_hooks(client: dynamoxy.Client) -> None:
    await client.create_tables(Hooked)
    hooked = client.model(Hooked)
    await hooked.create(Hooked(hooked_id="h", title="T"))
    Hooked.saved.clear()
    [partial] = await hooked.scan().project(Hooked.amount, as_model=True).all()
    for write in (hooked.save, hooked.put, hooked.create):
        with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
            await write(partial)
    with pytest.raises(ValueError, match=r"Hooked\.batch_put\(\): this instance holds only the fields"):
        await hooked.batch_put([Hooked(hooked_id="other", title="X"), partial])
    with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
        await client.transaction().save(partial).commit()
    with pytest.raises(ValueError, match=r"update\(upsert=True\): this instance holds only the fields"):
        await hooked.update(partial, Hooked.amount.add(1), upsert=True)
    assert Hooked.saved == [], "no hook ran for a write that is refused"


async def test_batch_writes_refuse_partial_instances(events: dynamoxy.Repository[Event]) -> None:
    await events.put(Event(stream="p", seq=1, kind="k", payload={"x": 1}))
    [event] = await events.query(Event.stream.eq("p")).project(Event.kind, as_model=True).all()
    assert (event.kind, event.payload) == ("k", {}), "payload was not read: its default"
    with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
        await events.batch_put([event])
    async with events.client.batch_writer() as writer:
        with pytest.raises(ValueError, match=r"Event\.put\(\): this instance holds only the fields"):
            await writer.put(event)  # at once, before validation or hooks
    assert (await events.get_or_raise(Event.stream.eq("p"), Event.seq.eq(1))).payload == {"x": 1}
    with pytest.raises(ValueError, match=r"copy\.replace\(\) of a Event: this instance holds only the fields"):
        event.__replace__(kind="other")
    assert copy.copy(event).__dict__["__dynamoxy_state__"].partial, "copy.copy() duplicates it, still partial"


async def test_projections_read_partial_pydantic_instances(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    await accounts.create(Account(account_id="a1", owner="Ada", handle="ada", balance=Decimal(5)))
    [account] = await accounts.scan().project(attr(Account.balance), as_model=True).all()
    assert (account.account_id, account.balance) == ("a1", Decimal(5))
    with pytest.raises(AttributeError):
        _ = account.owner  # required and not read: unset, as pydantic's model_construct() leaves it
    with pytest.raises(ValueError, match=r"holds only the fields a projection read"):
        await accounts.save(account)
    with pytest.raises(ValueError, match=r"copy\.replace\(\) of a Account: this instance holds only the fields"):
        account.__replace__(balance=Decimal(7))
    await accounts.update(account, attr(Account.balance).set(Decimal(6)))
    assert (account.owner, account.balance) == ("Ada", Decimal(6))


class Blob(Model, table="blobs"):
    """Items over DynamoDB's 400 KB limit, alone or with their local index entries."""

    blob_id: Attr[str] = partition_key()
    part: Attr[str] = sort_key(default="0")
    data: Attr[str] = field(default="")
    tag: Attr[str] = field(default="t")

    by_tag = dynamoxy.LocalIndex(sort_key=tag)  # holds every attribute: an item counts twice


async def test_items_over_the_size_limit_raise_item_too_large_error(client: dynamoxy.Client, backend: str) -> None:
    await client.create_tables(Blob)
    blobs = client.model(Blob)
    big = "x" * 500_000
    # Whole items over the limit are refused before any request, naming the model and sizes.
    with dynamoxy.collect() as collected:
        with pytest.raises(dynamoxy.ItemTooLargeError, match=r"^a Blob item is too large: 500,\d{3} bytes") as caught:
            await blobs.put(Blob(blob_id="b1", data=big))
        assert isinstance(caught.value, dynamoxy.ValidationError), "a ValidationError, as before"
        with pytest.raises(dynamoxy.ItemTooLargeError, match="is too large"):
            await client.transaction().put(Blob(blob_id="b3", data=big)).commit()
        with pytest.raises(dynamoxy.ItemTooLargeError, match="is too large"):  # not a whole chunk unprocessed
            await blobs.batch_put([Blob(blob_id="b4", data="small"), Blob(blob_id="b5", data=big)])
        async with client.batch_writer() as batch:
            await batch.put(Blob(blob_id="b6", data="small"))
            with pytest.raises(dynamoxy.ItemTooLargeError, match="is too large"):
                await batch.put(Blob(blob_id="b7", data=big))  # refused when queued: the caller knows which
            with pytest.raises(dynamoxy.ItemTooLargeError, match="is too large"):
                await batch.put_item("blobs", {"blob_id": "b8", "part": "0", "data": big})
        with pytest.raises(dynamoxy.ItemTooLargeError, match=r"^puts\[1\] is too large"):
            await blobs.table.batch_write(
                puts=[{"blob_id": "b9", "part": "0"}, {"blob_id": "b10", "part": "0", "data": big}]
            )
    assert collected.by_operation().keys() <= {"BatchWriteItem"}, "nothing over the limit was sent"
    assert await blobs.get(Blob.blob_id.eq("b4"), Blob.part.eq("0")) is None, "batch_put() refused before any request"
    assert await blobs.get(Blob.blob_id.eq("b6"), Blob.part.eq("0")) is not None, (
        "the batch writer kept the other writes"
    )
    await blobs.put(Blob(blob_id="b2", data="small"))
    # The size of an updated item depends on the stored one: DynamoDB says.
    with pytest.raises(dynamoxy.ItemTooLargeError, match="Item size to update has exceeded"):
        await blobs.update(Blob.key(Blob.blob_id.eq("b2"), Blob.part.eq("0")), Blob.data.set(big))
    if backend == "emulator":
        return  # MiniStack does not count local index entries (docs/parity, "Size limits")
    # 210 KB, and as much in the local index: DynamoDB cancels the transaction for that operation.
    with pytest.raises(dynamoxy.TransactionCanceledError) as canceled:
        await client.transaction().put(Blob(blob_id="b5", data="y" * 210_000)).commit()
    [reason] = canceled.value.cancellation_reasons
    assert isinstance(reason.error, dynamoxy.ItemTooLargeError)
    assert str(reason.error) == "put Blob: Item size has exceeded the maximum allowed size"
    assert canceled.value.errors == (reason.error,)
    assert (reason.error.operation, reason.error.attempts) == ("TransactWriteItems", canceled.value.attempts)
    # A model with unique attributes writes its item and guards in a transaction of its own.
    await client.create_tables(UniqueBlob)
    with pytest.raises(dynamoxy.ItemTooLargeError, match=r"^create UniqueBlob: Item size has exceeded"):
        await client.model(UniqueBlob).create(UniqueBlob(blob_id="u1", handle="h", data="y" * 210_000))
    assert await client.model(UniqueBlob).get(UniqueBlob.blob_id.eq("u1"), UniqueBlob.part.eq("0")) is None


class UniqueBlob(Model, table="unique-blobs"):
    blob_id: Attr[str] = partition_key()
    part: Attr[str] = sort_key(default="0")
    handle: Attr[str] = field(unique=True)
    data: Attr[str] = field(default="")
    tag: Attr[str] = field(default="t")

    by_tag = dynamoxy.LocalIndex(sort_key=tag)


async def test_global_and_local_indexes(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put(
        [Event(stream=f"s{index % 3}", seq=index, kind="a" if index < 5 else "b") for index in range(10)]
    )
    kind_a = await events.query(Event.kind.eq("a"), index=Event.by_kind).all()
    assert sorted(event.seq for event in kind_a) == [0, 1, 2, 3, 4]
    local = await events.query(Event.stream.eq("s0"), index="by_kind_local").where(Event.kind == "b").all()
    assert sorted(event.seq for event in local) == [6, 9]
    with pytest.raises(ValueError, match="has no index 'nope'"):
        events.query(Event.kind.eq("a"), index="nope")


async def test_keys_only_index_and_hydration(users: dynamoxy.Repository[User]) -> None:
    for index in range(3):
        await users.create(make_user(f"u{index}"))
    query = users.query(User.status.eq(Status.ACTIVE), index=User.by_status)
    keys = await query.project(User.user_id).all()
    assert sorted(row["user_id"] for row in keys) == ["u0", "u1", "u2"]
    with pytest.raises(ValueError, match=r"add \.hydrate\(\)"):
        await query.all()
    assert await query.exists(), "exists() decodes nothing"
    hydrated = await query.hydrate().all()
    assert sorted(user.name for user in hydrated) == ["U0", "U1", "U2"]


class Kind(str, enum.Enum):  # noqa: UP042 - the mixin of code written before enum.StrEnum
    BOOK = "book"
    CD = "cd"


class Code(int, enum.Enum):  # and of code written before enum.IntEnum
    ONE = 1


class Product(Model, table="products"):
    """`str` and `int` fields that may get members of mixin enums, in keys and unique values."""

    pk: Attr[str] = partition_key(template="KIND#{kind}#{sku}")
    kind: Attr[str]
    sku: Attr[str]
    shelf: Attr[Literal["top", "bottom"]] = field(default="top")
    media: Attr[Literal[Kind.BOOK, Kind.CD]] = field(default=Kind.BOOK)
    alias: Attr[str | int] = field(default="")
    code: Attr[int] = field(default=0)
    label: Attr[str] = field(default="", unique=True)
    gsi1pk: Attr[str] = field(template="CODE#{code}#{shelf}#{media}#{alias}")

    by_code = GlobalIndex("gsi1", partition_key=gsi1pk)


class Shelf(str, enum.Enum):  # noqa: UP042 - a mixin, as above
    TOP = "top"


class Finish(enum.Enum):
    """A plain enum: its members are not their values."""

    MATTE = "matte"
    GLOSS = "gloss"


class Print(Model, table="prints"):
    """Literals of plain enum members, in an attribute, a key template and an index key."""

    pk: Attr[str] = partition_key(template="PRINT#{print_id}#{finish}")
    print_id: Attr[str]
    finish: Attr[Literal[Finish.MATTE, Finish.GLOSS]]
    size: Attr[Literal[Finish.MATTE, "large"] | None] = field(default=None)
    gsi1pk: Attr[str] = field(template="FINISH#{finish}")
    layers: Attr[list[Literal[Finish.MATTE, Finish.GLOSS]]] = field(default_factory=list)
    options: Attr[set[Literal[Finish.MATTE, Finish.GLOSS]]] = field(default_factory=set)
    sides: Attr[dict[str, Literal[Finish.MATTE, Finish.GLOSS]]] = field(default_factory=dict)

    by_finish = GlobalIndex("gsi1", partition_key=gsi1pk)


async def test_literals_of_plain_enum_members_are_stored_as_their_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Print)
    prints = client.model(Print)
    created = await prints.create(
        Print(
            print_id="p1",
            finish=Finish.GLOSS,
            size=Finish.MATTE,
            layers=[Finish.MATTE, Finish.GLOSS],
            options={Finish.MATTE},
            sides={"front": Finish.GLOSS},
        )
    )
    assert (created.pk, created.gsi1pk) == ("PRINT#p1#gloss", "FINISH#gloss")
    [stored] = await client.table("prints").scan().all()
    assert (stored["finish"], stored["size"]) == ("gloss", "matte")
    assert (stored["layers"], stored["options"], stored["sides"]) == (["matte", "gloss"], {"matte"}, {"front": "gloss"})
    loaded = await prints.get_or_raise(Print.print_id.eq("p1"), Print.finish.eq(Finish.GLOSS))
    assert (loaded.finish, loaded.size) == (Finish.GLOSS, Finish.MATTE)
    assert (loaded.layers, loaded.options, loaded.sides) == (
        [Finish.MATTE, Finish.GLOSS],
        {Finish.MATTE},
        {"front": Finish.GLOSS},
    )
    await prints.update(loaded, Print.layers.append([Finish.MATTE]), Print.options.add({Finish.GLOSS}))
    [stored] = await client.table("prints").scan().all()
    assert (stored["layers"], stored["options"]) == (["matte", "gloss", "matte"], {"matte", "gloss"})
    await loaded.save()  # the key it renders is the stored key
    await prints.update(loaded, Print.size.set("large"))
    assert [item.size for item in await prints.query(Print.finish.eq(Finish.GLOSS), index=Print.by_finish).all()] == [
        "large"
    ]
    assert await prints.scan().filter(Print.finish == Finish.GLOSS).count() == 1


async def test_members_of_mixin_enums_are_stored_as_their_values(client: dynamoxy.Client) -> None:
    # str() of such a member is "Kind.BOOK", not its value: keys, index keys and unique guards
    # rendered it, while the item stored the value.
    await client.create_tables(Product)
    products = client.model(Product)
    product = await products.create(
        Product(kind=Kind.BOOK, sku="s1", code=Code.ONE, shelf=Shelf.TOP, label=Kind.BOOK, alias=Kind.CD)  # pyrefly: ignore[bad-argument-type]
    )
    kinds = (type(product.kind), type(product.code), type(product.shelf), type(product.media), type(product.alias))
    assert kinds == (str, int, str, str, str)
    assert (product.pk, product.gsi1pk) == ("KIND#book#s1", "CODE#1#top#book#cd")
    loaded = await products.get_or_raise(Product.kind.eq("book"), Product.sku.eq("s1"))
    assert (loaded.media, loaded.gsi1pk) == ("book", "CODE#1#top#book#cd")
    await loaded.save()  # the key it renders is the stored key
    by_code = products.query(
        Product.code.eq(1),
        Product.shelf.eq("top"),
        Product.media.eq(Kind.BOOK),
        Product.alias.eq(Kind.CD),
        index=Product.by_code,
    )
    assert [item.sku for item in await by_code.all()] == ["s1"]
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await products.create(Product(kind="book", sku="s2", label="book"))
    await products.update(loaded, Product.label.set(Kind.BOOK))  # the same value: the guard stays
    assert {item["pk"] for item in await client.table("products").scan().all()} == {
        "KIND#book#s1",
        "_unique#Product#label#book",
    }


class Preference(Model, table="preferences"):
    """Optional fields with a codec of their own (``codec=``, ``UseCodec``) or a ``Literal`` of ``None``."""

    preference_id: Attr[str] = partition_key()
    data: Attr[dict[str, Any] | None] = field(default=None, codec=dynamoxy.codecs.JsonCodec())
    changed_at: Attr[datetime | None] = field(default=None, codec=dynamoxy.codecs.DateTimeCodec("iso_z"))
    checked_at: Attr[Annotated[datetime | None, dynamoxy.UseCodec(dynamoxy.codecs.DateTimeCodec("epoch"))]] = field(
        default=None
    )
    state: Attr[Literal["on", "off", None]] = field(default=None)  # noqa: PYI061 - the spelling under test


async def test_fields_with_a_codec_of_their_own_may_be_optional(client: dynamoxy.Client) -> None:
    await client.create_tables(Preference)
    preferences = client.model(Preference)
    fields = ("data", "changed_at", "checked_at", "state")
    created = await Preference.create(client, preference_id="p1")
    assert [getattr(created, name) for name in fields] == [None] * 4
    moment = datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)
    await created.update(
        Preference.data.set({"a": [1]}),
        Preference.changed_at.set(moment),
        Preference.checked_at.set(moment),
        Preference.state.set("on"),
    )
    loaded = await Preference.get(client, Preference.preference_id.eq("p1"), consistent=True)
    assert loaded is not None
    assert [getattr(loaded, name) for name in fields] == [{"a": [1]}, moment, moment, "on"]
    await loaded.update(Preference.data.remove(), Preference.changed_at.set(None))
    loaded.checked_at = loaded.state = None
    await loaded.save()
    stored = await preferences.table.get({"preference_id": "p1"}, consistent=True)
    assert stored is not None
    assert not set(fields) & set(stored), "None is not stored"
    assert await Preference.get(client, Preference.preference_id.eq("p1"), consistent=True) == loaded


async def test_projections_read_what_checks_and_hydration_need(client: dynamoxy.Client) -> None:
    await client.create_tables(Player, User)
    players = client.model(Player)
    await players.batch_put([Player(player_id=f"p{index}", name=f"P{index}", score=index * 10) for index in range(5)])
    # where() replaces the "SCORE#" prefix of the templated sort key, which dynamoxy then checks
    # on each item: projected items need the sort key for it, also without a limit.
    best = players.query(Player.board.eq("global"), index=Player.by_rank).where(Player.rank >= "SCORE#00000020")
    expected = [{"name": "P2"}, {"name": "P3"}, {"name": "P4"}]
    assert await best.project(Player.name).all() == expected
    assert (await best.project(Player.name).page()).items == expected
    assert await best.project(Player.name).limit(5).all() == expected
    # hydrate() reads the full items by the table keys of the projected index entries.
    users = client.model(User)
    for index in range(3):
        await users.create(make_user(f"u{index}"))
    by_status = users.query(User.status.eq(Status.ACTIVE), index=User.by_status)
    names = await by_status.project(User.name).hydrate().all()
    assert sorted(row["name"] for row in names) == ["U0", "U1", "U2"]


async def test_hydration_reads_as_consistently_as_the_query(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    await events.batch_put([Event(stream="h", seq=index, kind="k") for index in range(2)])
    sent = record_consistent_reads(client)
    hydrated = events.query(Event.stream.eq("h"), index=Event.by_kind_local).hydrate()
    assert len(await hydrated.all()) == 2
    assert len(await hydrated.consistent().all()) == 2
    assert sent == [("Query", False), ("BatchGetItem", False), ("Query", True), ("BatchGetItem", True)]


async def test_queries_turn_around(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put([Event(stream="s", seq=seq, kind="k") for seq in range(5)])
    query = events.query(Event.stream.eq("s"))
    up, down = [0, 1, 2, 3, 4], [4, 3, 2, 1, 0]
    for ordered, expected in (
        (query, up),
        (query.descending(), down),
        (query.descending().ascending(), up),
        (query.reverse(), down),
        (query.descending().reverse(), up),
    ):
        assert [event.seq for event in await ordered.all()] == expected
        page = await ordered.limit(2).page()
        assert [event.seq for event in await ordered.after(page.cursor).all()] == expected[2:]
    assert await query.where().count() == 5, "no condition: the query as it is"


async def test_limited_counts_count_no_more_than_the_limit(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put([Event(stream=f"s{index % 4}", seq=index, kind="k") for index in range(40)])
    scan, query = events.scan(), events.query(Event.stream.eq("s0"))
    for read, total in ((scan, 40), (scan.segments(4), 40), (query, 10), (query.page_size(3), 10)):
        for limit in (1, 3, total - 1, total, total + 1):
            assert await read.limit(limit).count() == min(limit, total), (read, limit)
            assert len(await read.limit(limit).all()) == min(limit, total), (read, limit)


async def test_dict_level_reads_tell_whether_an_item_exists(events: dynamoxy.Repository[Event]) -> None:
    await events.create(Event(stream="s", seq=1, kind="k"))
    table = events.table
    assert await table.query(F("stream") == "s").exists()
    assert not await table.query(F("stream") == "other").exists()
    assert not await table.query(F("stream") == "s").filter(F("kind") == "other").exists()
    assert await table.scan().segments(2).exists()


async def test_the_split_of_a_parallel_scan_is_checked(events: dynamoxy.Repository[Event]) -> None:
    await events.create(Event(stream="s", seq=1, kind="k"))
    for total in (0, -1, 1_000_001):
        with pytest.raises(ValueError, match="between 1 and 1000000"):
            events.scan().segments(total)
        with pytest.raises(ValueError, match="between 1 and 1000000"):
            events.scan().segment(0, total)
    for index in (-1, 4, 5):
        with pytest.raises(ValueError, match=r"segment index must be in \[0, 4\)"):
            events.scan().segment(index, 4)
    assert await events.scan().segments(1, concurrency=1).count() == 1
    assert await events.scan().segment(0, 1).count() == 1
    events.scan().segments(1_000_000)
    events.scan().segment(999_999, 1_000_000)
    # The later of the two says what is read.
    parts = [await events.scan().segments(3).segment(index, 2).all() for index in range(2)]
    assert sum(map(len, parts)) == 1
    assert len(await events.scan().segment(0, 2).segments(3).all()) == 1


async def test_a_parallel_count_that_fails_leaves_no_request_running() -> None:
    async with dynamoxy.testing.memory_client(tables=(Event,), retry=dynamoxy.RetryPolicy.none()) as client:
        events = client.model(Event)
        started = 0

        async def second_fails(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal started
            started += 1
            if started == 2:
                raise RuntimeError("the second request")
            await asyncio.sleep(30)
            return await call_next(request)

        client.use(second_fails)
        before = asyncio.all_tasks()
        with pytest.raises(RuntimeError, match="the second request"):
            await events.scan().segments(4).count()
        assert asyncio.all_tasks() == before


async def test_scans_filters_and_segments(events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put([Event(stream=f"s{index}", seq=index, kind="k") for index in range(40)])
    assert len(await events.scan().all()) == 40
    assert await events.scan().count() == 40
    assert len(await events.scan().segments(4).all()) == 40
    assert await events.scan().segments(3).count() == 40
    assert len(await events.scan().segments(4).limit(5).all()) == 5
    segment_items = [await events.scan().segment(index, 4).all() for index in range(4)]
    assert sum(len(items) for items in segment_items) == 40
    filtered = await events.scan().filter(Event.seq >= 30).all()
    assert sorted(event.seq for event in filtered) == list(range(30, 40))
    assert await events.count() == 40


class Habitat(enum.Enum):
    """A plain enum: members are stored as their values."""

    POND = "pond"
    FOREST = "forest"


class Spot(dynamoxy.Document):
    name: Attr[str]


class Sighting(Model, table="sightings"):
    """Lists and sets of values that a codec encodes, for ``contains()``."""

    sighting_id: Attr[str] = partition_key()
    seen: Attr[list[datetime]] = field(default_factory=list)
    days: Attr[list[date]] = field(default_factory=list)
    observers: Attr[set[uuid.UUID]] = field(default_factory=set)
    durations: Attr[list[timedelta]] = field(default_factory=list)
    habitats: Attr[list[Habitat]] = field(default_factory=list)
    spots: Attr[list[Spot]] = field(default_factory=list)
    tags: Attr[set[str]] = field(default_factory=set)
    note: Attr[str] = field(default="")
    visits: Attr[list[date] | None] = field(default=None)
    extra: Attr[Any] = field(default=None)


async def test_contains_encodes_members_and_elements_as_stored(client: dynamoxy.Client) -> None:
    await client.create_tables(Sighting)
    sightings = client.model(Sighting)
    observer = uuid.uuid4()
    await sightings.create(
        Sighting(
            sighting_id="s1",
            seen=[at(1), at(2)],
            days=[date(2026, 1, 2)],
            observers={observer},
            durations=[timedelta(minutes=5)],
            habitats=[Habitat.POND],
            spots=[Spot(name="reeds")],
            tags={"heron"},
            note="a grey heron",
            visits=[date(2026, 1, 3)],
            extra=[{"ring": 7}, "x"],
        )
    )
    await sightings.create(Sighting(sighting_id="s2", seen=[at(3)], habitats=[Habitat.FOREST]))
    conditions = [
        Sighting.seen.contains(at(2)),
        Sighting.days.contains(date(2026, 1, 2)),
        Sighting.observers.contains(observer),
        Sighting.durations.contains(timedelta(minutes=5)),
        Sighting.habitats.contains(Habitat.POND),
        Sighting.spots.contains(Spot(name="reeds")),
        Sighting.tags.contains("heron"),
        Sighting.note.contains("grey"),  # a substring
        Sighting.visits.contains(date(2026, 1, 3)),
        Sighting.extra.contains("x"),
        Sighting.extra[0]["ring"] == 7,
        F("days").contains(Sighting.days[0]),
    ]
    for condition in conditions:
        found = await sightings.scan().filter(condition).all()
        assert [sighting.sighting_id for sighting in found] == ["s1"], condition
    assert await sightings.scan().filter(Sighting.seen.contains(at(4))).count() == 0
    stored = await sightings.get_or_raise(Sighting.sighting_id.eq("s1"))
    assert await sightings.update(stored, Sighting.note.set("seen"), condition=Sighting.seen.contains(at(1)))
    with pytest.raises(dynamoxy.ValidationError, match=r"^Sighting\.seen: expected datetime"):
        Sighting.seen.contains("yesterday")  # when the condition is built, before any request


async def test_each_comparison_of_a_size_selects_its_items(users: dynamoxy.Repository[User]) -> None:
    for count in range(4):
        tags = {f"t{number}" for number in range(count)}
        await users.create(User(user_id=f"u{count}", email=f"u{count}@x.io", name="n", tags=tags))
    size = User.tags.size()
    # u0 has no tags: an empty set is stored as no attribute, which has no size.
    for condition, expected in (
        (size == 2, {"u2"}),
        (size != 2, {"u1", "u3"}),
        (size < 2, {"u1"}),
        (size <= 2, {"u1", "u2"}),
        (size > 2, {"u3"}),
        (size >= 2, {"u2", "u3"}),
        (size.between(2, 3), {"u2", "u3"}),
    ):
        found = await users.scan().filter(condition).all()
        # DynamoDB: a comparison with an operand that is missing is false, but for "<>".
        assert {user.user_id for user in found} - {"u0"} == expected, condition


async def test_in_takes_one_to_a_hundred_values(users: dynamoxy.Repository[User]) -> None:
    await users.create(User(user_id="u1", email="u1@x.io", name="n99"))
    hundred = [f"n{number}" for number in range(100)]
    assert await users.scan().filter(User.name.is_in(hundred)).count() == 1
    for values in ([], [*hundred, "one more"]):
        with pytest.raises(ValueError, match=f"takes 1 to 100 values, got {len(values)}"):
            User.name.is_in(values)


async def test_a_step_without_an_amount_is_one(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(User(user_id="u1", email="u1@x.io", name="n", visits=5))
    assert (await users.update(user, User.visits.increment())).visits == 6
    assert (await users.update(User.user_id.eq("u1"), User.visits.decrement())).visits == 5


async def test_consistent_queries_and_scans(client: dynamoxy.Client, events: dynamoxy.Repository[Event]) -> None:
    await events.batch_put([Event(stream="c", seq=index, kind="k") for index in range(3)])
    sent = record_consistent_reads(client)
    eventual = await events.query(Event.stream.eq("c")).page()
    consistent = await events.query(Event.stream.eq("c"), consistent=True).page()
    assert [event.seq for event in consistent] == [0, 1, 2]
    assert eventual.consumed_capacity is not None
    assert consistent.consumed_capacity is not None
    assert consistent.consumed_capacity.capacity_units == 2 * eventual.consumed_capacity.capacity_units
    assert len(await events.scan(consistent=True).all()) == 3
    assert await events.count(consistent=True) == 3
    assert await events.count(Event.stream.eq("c"), consistent=True) == 3
    local = await events.query(Event.stream.eq("c"), index=Event.by_kind_local, consistent=True).all()
    assert sorted(event.seq for event in local) == [0, 1, 2]
    assert sent == [
        ("Query", False),
        ("Query", True),
        ("Scan", True),
        ("Scan", True),  # count() without key values
        ("Query", True),  # count() of a partition
        ("Query", True),  # local indexes support consistent reads
    ]


async def test_consistent_reads_of_global_indexes_fail_before_any_io(client: dynamoxy.Client) -> None:
    events = client.model(Event)
    refused = r"^Event index 'by_kind' is a global secondary index, which does not support consistent reads: remove"
    with dynamoxy.collect() as usage:
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            events.query(Event.kind.eq("k"), index=Event.by_kind, consistent=True)
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            events.query(Event.kind.eq("k"), index=Event.by_kind).consistent()
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            events.scan(index="by_kind", consistent=True)
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            await events.count(Event.kind.eq("k"), index=Event.by_kind, consistent=True)
        events.query(Event.kind.eq("k"), index=Event.by_kind).consistent(False)
    assert usage.calls == 0


async def test_ttl_attribute_is_epoch_seconds(client: dynamoxy.Client, events: dynamoxy.Repository[Event]) -> None:
    moment = datetime(2066, 1, 1, tzinfo=UTC)
    await events.put(Event(stream="t", seq=1, kind="k", expires_at=moment))
    raw = await client.table("events").get(Event.key(Event.stream.eq("t"), Event.seq.eq(1)))
    assert raw is not None
    assert raw["expires_at"] == int(moment.timestamp())
    ttl = await client.table("events").time_to_live()
    assert ttl.enabled
    assert ttl.attribute == "expires_at"


class Reading(dynamoxy.Model, table="readings", datetime_format="iso_z"):
    """Timestamps stored as RFC 3339 text with a ``Z`` suffix."""

    sensor_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    taken_at: dynamoxy.Attr[datetime] = dynamoxy.sort_key()
    value: dynamoxy.Attr[int]
    created_at: dynamoxy.Attr[datetime] = dynamoxy.created_at()
    updated_at: dynamoxy.Attr[datetime] = dynamoxy.updated_at()


async def test_timestamps_with_a_z_suffix(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    for hour in range(4):
        await readings.create(Reading(sensor_id="s1", taken_at=at(1, hour), value=hour))
    raw = await client.table("readings").get(Reading.key(Reading.sensor_id.eq("s1"), Reading.taken_at.eq(at(1, 2))))
    assert raw is not None
    assert raw["taken_at"] == "2026-01-01T02:00:00.000000Z"
    assert raw["created_at"] == raw["updated_at"]
    assert raw["created_at"].endswith("Z")
    window = await readings.query(Reading.sensor_id.eq("s1")).where(Reading.taken_at.between(at(1, 1), at(1, 2))).all()
    assert [reading.value for reading in window] == [1, 2]
    await readings.update(window[0], Reading.value.add(10))
    raw = await client.table("readings").get(Reading.key(Reading.sensor_id.eq("s1"), Reading.taken_at.eq(at(1, 1))))
    assert raw is not None
    assert raw["value"] == 11
    assert raw["updated_at"].endswith("Z")
    assert raw["updated_at"] >= raw["created_at"]
    # Items written by other services or before a format change are read in either style...
    written_elsewhere = {"sensor_id": "s2", "taken_at": "2026-01-01T00:00:00+00:00", "value": 1}
    await client.table("readings").put({**written_elsewhere, "created_at": "2026-01-01T00:00:00.5Z"})
    legacy = await readings.query(Reading.sensor_id.eq("s2")).one()
    assert legacy.taken_at == at(1)
    assert legacy.created_at == at(1) + timedelta(milliseconds=500)
    # ...but keys compare stored text: this key is "...00.000000Z", the stored one "...00+00:00".
    assert await readings.get(Reading.sensor_id.eq("s2"), Reading.taken_at.eq(at(1))) is None


async def test_inherited_fields_use_the_datetime_format_of_the_subclass(client: dynamoxy.Client) -> None:
    # Timestamped declares the fields in the default format; Article stores them with a Z suffix.
    await client.create_tables(Article)
    articles = client.model(Article)
    await articles.create(Article(article_id="a1", published_at=at(1, 1), seen_at=at(1, 1)))
    raw = await client.table("articles").get(
        Article.key(Article.article_id.eq("a1"), Article.published_at.eq(at(1, 1)))
    )
    assert raw is not None
    assert (raw["published_at"], raw["seen_at"]) == ("2026-01-01T01:00:00.000000Z", "2026-01-01T01:00:00.000000Z")
    # Key conditions, filters and write conditions on the inherited fields compare that text (an
    # upper bound in the base class's format, "...01:00:00.000000+00:00", sorts before the item)...
    window = articles.query(Article.article_id.eq("a1")).where(Article.published_at.between(at(1), at(1, 1)))
    assert [article.published_at for article in await window.all()] == [at(1, 1)]
    assert await articles.scan().filter(Article.seen_at == at(1, 1)).count() == 1
    # ...and updates store it.
    updated = await articles.update(
        Article.key(Article.article_id.eq("a1"), Article.published_at.eq(at(1, 1))),
        Article.seen_at.set(at(1, 2)),
        condition=Article.seen_at == at(1, 1),
    )
    assert updated.seen_at == at(1, 2)
    raw = await client.table("articles").get(
        Article.key(Article.article_id.eq("a1"), Article.published_at.eq(at(1, 1)))
    )
    assert raw is not None
    assert raw["seen_at"] == "2026-01-01T02:00:00.000000Z"


async def test_validation_fails_before_any_io(client_factory: ClientFactory) -> None:
    client = client_factory()
    users = client.model(User)
    user = make_user()
    user.__dict__["email"] = "broken"  # bypass assignment validation to simulate corrupted state
    with dynamoxy.collect() as usage, pytest.raises(dynamoxy.ValidationError, match="email"):
        await users.put(user)
    assert usage.calls == 0


async def test_model_and_client_hooks(client: dynamoxy.Client) -> None:
    calls: list[str] = []

    class Hooked(dynamoxy.Model, table="hooked"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()
        email: dynamoxy.Attr[str]

        @dynamoxy.before_save
        def lower(self) -> None:
            calls.append("model.before_save")
            self.email = self.email.lower()

        @dynamoxy.after_load
        def loaded(self) -> None:
            calls.append("model.after_load")

        @dynamoxy.before_delete
        async def deleting(self) -> None:
            calls.append("model.before_delete")

    @client.hook("before_save", Hooked)
    async def audit(item: Hooked, context: dynamoxy.HookContext) -> None:
        calls.append(f"client.before_save:{context.operation}")

    client.hooks.add("after_delete", lambda item, context: calls.append("client.after_delete"))
    await client.create_tables(Hooked)
    repository = client.model(Hooked)
    await repository.create(Hooked(pk="h", email="ADA@EXAMPLE.COM"))
    stored = await repository.get_or_raise(Hooked.pk.eq("h"))
    assert stored.email == "ada@example.com"
    await repository.delete(stored)
    assert calls == [
        "model.before_save",
        "client.before_save:create",
        "model.after_load",
        "model.before_delete",
        "client.after_delete",
        "model.after_load",  # delete() returns the deleted item, decoded from DynamoDB
    ]


async def test_updates_of_instances_refresh_them_with_the_item_returned(client: dynamoxy.Client) -> None:
    loads: list[int] = []

    class Tally(dynamoxy.Model, table="tallies"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()
        count: dynamoxy.Attr[int] = dynamoxy.field(default=0)
        tags: dynamoxy.Attr[set[str]] = dynamoxy.field(default_factory=set)

    class Watched(dynamoxy.Model, table="tallies-watched"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()
        count: dynamoxy.Attr[int] = dynamoxy.field(default=0)

        @dynamoxy.after_load
        def loaded(self) -> None:
            loads.append(self.count)

    await client.create_tables(Tally, Watched)
    tally = await client.model(Tally).create(Tally(pk="t", tags={"a"}))
    await client.model(Tally).table.update({"pk": "t"}, F("count").add(5))  # another writer
    updated = await tally.update(Tally.count.add(1), Tally.tags.discard({"a"}))
    assert updated is tally
    assert (tally.count, tally.tags) == (6, set())
    stored = schema_of(Tally).state(tally).stored  # type: ignore[union-attr]
    assert stored == {"pk": "t", "count": 6, "_wid": stored["_wid"]}
    assert schema_of(Tally).state(tally).repository is not None  # type: ignore[union-attr]

    watched = await client.model(Watched).create(Watched(pk="w"))
    await watched.update(Watched.count.add(2))
    assert loads == [2], "after_load hooks see the item an update returned"


async def test_hooks_can_abort_writes(client: dynamoxy.Client) -> None:
    class Guarded(dynamoxy.Model, table="guarded"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()

        @dynamoxy.before_save
        def refuse(self) -> None:
            raise PermissionError("read-only")

    await client.create_tables(Guarded)
    repository = client.model(Guarded)
    with pytest.raises(PermissionError):
        await repository.put(Guarded(pk="x"))
    assert await repository.get(Guarded.pk.eq("x")) is None


async def test_update_hooks_run_for_updates_of_instances(client: dynamoxy.Client) -> None:
    calls: list[str] = []

    class Counted(dynamoxy.Model, table="counted"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()
        visits: dynamoxy.Attr[int] = dynamoxy.field(default=0)

        @dynamoxy.before_update
        def checking(self) -> None:
            calls.append(f"before_update {self.visits}")
            if self.pk == "frozen":
                raise PermissionError("frozen")

        @dynamoxy.after_update
        async def updated(self) -> None:
            calls.append(f"after_update {self.visits}")

    @client.hook("after_update", Counted)
    def audit(item: Counted, context: dynamoxy.HookContext) -> None:
        calls.append(f"client after_update ({context.operation})")

    await client.create_tables(Counted)
    counted = client.model(Counted)
    item = await counted.create(Counted(pk="c"))
    await counted.update(item, Counted.visits.add(1))
    async with client.transaction() as tx:
        tx.update(item, Counted.visits.add(2))
    await counted.update(Counted.key(Counted.pk.eq("c")), Counted.visits.add(1))  # by key: no instance, so no hooks
    assert calls == [
        "before_update 0",
        "after_update 1",
        "client after_update (update)",
        "before_update 1",
        "after_update 3",
        "client after_update (update)",
    ]
    frozen = await counted.create(Counted(pk="frozen"))
    with dynamoxy.collect() as usage, pytest.raises(PermissionError):
        await counted.update(frozen, Counted.visits.add(1))
    assert usage.calls == 0, "refused before any I/O"
    assert (await counted.get_or_raise(Counted.pk.eq("frozen"))).visits == 0


async def test_repository_subclasses(client: dynamoxy.Client) -> None:
    class UserRepository(dynamoxy.Repository[User]):
        async def by_email(self, email: str) -> User | None:
            return await self.query(User.email.eq(email), index=User.by_email).first()

    await client.create_tables(User)
    repository = UserRepository(client)
    await repository.create(make_user("u7"))
    found = await repository.by_email("u7@example.com")
    assert found is not None
    assert found.user_id == "u7"
    with pytest.raises(TypeError, match="does not know its model"):
        dynamoxy.Repository(client)


async def test_updates_validate_values_they_set(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    users = client.model(User)
    user = await users.create(make_user("u1"))
    with dynamoxy.collect() as collected, pytest.raises(dynamoxy.ValidationError, match=r"User\.age: .*0") as caught:
        await users.update(user, User.age.set(-1))
    assert [error.path for error in caught.value.errors] == ["age"]
    with pytest.raises(dynamoxy.ValidationError, match="is required and cannot be removed"):
        await users.update(user, User.name.remove())
    with pytest.raises(dynamoxy.ValidationError, match="email"):
        await users.update(user, User.email.set("not an email"))
    assert collected.calls == 0, "nothing was sent"
    await users.update(
        user, User.age.remove(), User.visits.add(-5)
    )  # optional fields can go; arithmetic is not checked
    assert (user.age, user.visits) == (None, -5)


class Imported(Model, table="imported"):
    imported_id: Attr[str] = partition_key()
    anything: Attr[Any] = field(default=None)  # Any takes None, for type checkers too


class PydanticImported(dynamoxy.PydanticModel, table="pydantic-imported"):
    imported_id: Annotated[str, dynamoxy.PartitionKey()]
    anything: Any = None


type Payload = Any


def test_any_behind_an_alias_or_annotated_can_default_to_none() -> None:
    class Aliased(Model, table="aliased"):
        aliased_id: Attr[str] = partition_key()
        alias: Attr[Payload] = field(default=None)
        annotated: Attr[Annotated[Payload, "a note"]] = field(default=None)

    class PydanticAliased(dynamoxy.PydanticModel, table="aliased"):
        aliased_id: Annotated[str, dynamoxy.PartitionKey()]
        alias: Payload = None

    item = Aliased(aliased_id="a1")
    assert (item.alias, item.annotated) == (None, None)
    for model in (Aliased, PydanticAliased):
        assert schema_of(model).fields["alias"].optional


async def test_any_fields_that_default_to_none_are_optional(client: dynamoxy.Client) -> None:
    await client.create_tables(Imported, PydanticImported)
    items = client.model(Imported)
    item = await items.create(Imported(imported_id="i1"))
    assert item.anything is None
    assert "anything" not in (await items.table.get({"imported_id": "i1"}) or {})
    for action in (Imported.anything.set(None), Imported.anything.remove()):
        assert (await items.update(item, Imported.anything.set({"a": [1]}))).anything == {"a": [1]}
        assert (await items.update(item, action)).anything is None
    item.anything = None
    await item.save()
    pydantic_items = client.model(PydanticImported)
    other = await pydantic_items.create(PydanticImported(imported_id="i1", anything=1))
    assert (await pydantic_items.update(other, dynamoxy.attr(PydanticImported.anything).remove())).anything is None


async def test_set_none_removes_attributes(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user(age=30))
    await users.update(user, User.age.set(None))
    assert user.age is None
    stored = await users.table.get({"user_id": "u1"})
    assert stored is not None
    assert "age" not in stored, "None is not stored, as with put() and save()"
    assert [found.user_id for found in await users.scan().filter(User.age == None).all()] == ["u1"]  # noqa: E711
    # A NULL that another writer stored reads as None, and compares as None.
    await users.table.put({**stored, "user_id": "u2", "email": "u2@example.com", "age": None})
    assert (await users.get_or_raise(User.user_id.eq("u2"))).age is None
    missing = await users.scan(consistent=True).filter(User.age == None).all()  # noqa: E711
    assert sorted(found.user_id for found in missing) == ["u1", "u2"]
    assert await users.scan(consistent=True).filter(User.age != None).count() == 0  # noqa: E711
    with pytest.raises(dynamoxy.ValidationError, match="is required and cannot be removed"):
        await users.update(user, User.name.set(None))  # type: ignore[call-overload]


class Pass(Model, table="passes"):
    """Defaults computed from the fields declared before them."""

    pass_id: Attr[str] = partition_key()
    starts_at: Attr[datetime]
    holder: Attr[str] = field(default="")
    expires_at: Attr[datetime | None] = dynamoxy.ttl(
        default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)
    )
    label: Attr[str] = field(default_factory=lambda values: f"pass {values['pass_id']}")
    year: Attr[str] = field(default_factory=lambda values: f"{values['starts_at']:%Y}")


async def test_defaults_computed_from_other_fields(client: dynamoxy.Client) -> None:
    await client.create_tables(Pass)
    passes = client.model(Pass)
    start = datetime(2066, 1, 1, tzinfo=UTC)  # not expired: MiniStack deletes items that are
    created = await Pass.create(client, pass_id="p1", starts_at=start)
    assert (created.expires_at, created.label) == (start + timedelta(days=60), "pass p1")
    stored = await passes.table.get({"pass_id": "p1"})
    assert stored is not None
    assert stored["expires_at"] == int((start + timedelta(days=60)).timestamp()), "a TTL in epoch seconds"
    # An item written before the field existed computes it from its stored values, also when an
    # update refreshes an instance from the item it returns.
    await passes.table.put({"pass_id": "p2", "starts_at": "2066-01-01T00:00:00.000000+00:00", "holder": "ada"})
    old = await passes.get_or_raise(Pass.pass_id.eq("p2"))
    assert (old.label, old.expires_at) == ("pass p2", None), "a missing TTL attribute is no expiry"
    renamed = await passes.update(old, Pass.holder.set("bob"))
    assert (renamed.holder, renamed.label) == ("bob", "pass p2")
    # An upsert that creates the item computes them from the key and the values it sets; it adds
    # no TTL, which would also give an existing item without one (no expiry) an expiry.
    made = await passes.update(Pass.key(Pass.pass_id.eq("p3")), Pass.starts_at.set(start), upsert=True)
    assert (made.label, made.expires_at) == ("pass p3", None)
    # A factory that reads a value the upsert does not know leaves the attribute to the reads.
    late = await passes.update(Pass.key(Pass.pass_id.eq("p4")), Pass.starts_at.set_if_not_exists(start), upsert=True)
    assert (late.starts_at, late.year, late.label) == (start, "2066", "pass p4"), "read from the stored starts_at"
    late_item = await passes.table.get({"pass_id": "p4"})
    assert late_item is not None
    assert "year" not in late_item, "the upsert did not know starts_at"
    assert late_item["label"] == "pass p4", "label knew its values"
    assert (await passes.get_or_raise(Pass.pass_id.eq("p4"))).year == "2066"
    with pytest.raises(ValueError, match="nothing sets the required field"):
        await passes.update(Pass.key(Pass.pass_id.eq("p5")), Pass.holder.set("cy"), upsert=True)


class Stay(Model, table="stays"):
    """A TTL field declared without ``None``: every item expires."""

    stay_id: Attr[str] = partition_key()
    starts_at: Attr[datetime]
    guest: Attr[str] = field(default="")
    expires_at: Attr[datetime] = dynamoxy.ttl(
        default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)
    )


class Lease(Model, table="leases"):
    """A required TTL field without a default."""

    lease_id: Attr[str] = partition_key()
    holder: Attr[str] = field(default="")
    expires_at: Attr[int] = dynamoxy.ttl()


async def test_a_ttl_field_declared_without_none_keeps_items_expiring(client: dynamoxy.Client) -> None:
    await client.create_tables(Stay, Lease)
    stays, leases = client.model(Stay), client.model(Lease)
    start = datetime(2066, 11, 1, tzinfo=UTC)  # not expired: MiniStack deletes items that are
    expiry = int((start + timedelta(days=60)).timestamp())
    # An item without the attribute (written by an older version, or by another writer) reads the
    # default from its stored values, and the next write stores it: the item expires.
    await stays.table.put({"stay_id": "s1", "starts_at": "2066-11-01T00:00:00.000000+00:00"})
    old = await stays.get_or_raise(Stay.stay_id.eq("s1"))
    assert old.expires_at == start + timedelta(days=60)
    await old.save()
    assert (await stays.table.get({"stay_id": "s1"}) or {}).get("expires_at") == expiry
    # An update that would store no attribute is refused, as for other required fields.
    with pytest.raises(dynamoxy.ValidationError, match=r"Stay.expires_at: has a default factory that takes"):
        await stays.update(old, Stay.expires_at.set(None))  # type: ignore[call-overload]
    with pytest.raises(dynamoxy.ValidationError, match=r"Stay.expires_at: has a default factory that takes"):
        await stays.update(old, Stay.expires_at.remove())
    lease = await leases.create(Lease(lease_id="l1", expires_at=expiry))
    with pytest.raises(dynamoxy.ValidationError, match=r"Lease.expires_at: is required and cannot be removed"):
        await leases.update(lease, Lease.expires_at.remove())
    assert (await stays.table.get({"stay_id": "s1"}) or {}).get("expires_at") == expiry, "nothing was written"
    # An upsert by key computes it from the values it knows an item holds, as for other fields, and
    # one that cannot is refused before it creates an item that never expires.
    made = await stays.update(Stay.key(Stay.stay_id.eq("s2")), Stay.starts_at.set(start), upsert=True)
    assert made.expires_at == start + timedelta(days=60)
    assert (await stays.table.get({"stay_id": "s2"}) or {}).get("expires_at") == expiry
    with pytest.raises(ValueError, match=r"nothing sets the required field\(s\) expires_at"):
        await leases.update(Lease.key(Lease.lease_id.eq("l2")), Lease.holder.set("ada"), upsert=True)


class Item(Model, table="items-defaults"):
    item_id: Attr[str] = partition_key()
    kind: Attr[str] = field(default="basic")
    label: Attr[str] = field(default_factory=lambda values: f"{values['kind']}-{values['item_id']}")
    tag: Attr[str] = field(default_factory=lambda values: f"tag {values['item_id']}", max_length=8)
    shade: Attr[str] = field(default_factory=lambda values: f"{values.get('kind', 'basic')} shade")
    count: Attr[int] = field(default=0)
    gsi1pk: Attr[str] = field(template="LABEL#{label}")

    by_label = GlobalIndex(partition_key=gsi1pk)


class Fraction(Model, table="fractions"):
    fraction_id: Attr[str] = partition_key()
    n: Attr[int] = field(default=0)
    inverse: Attr[float] = field(default_factory=lambda values: 1 / cast(float, values["n"]))
    count: Attr[int] = field(default=0)


async def test_upserts_compute_defaults_from_values_they_know(client: dynamoxy.Client) -> None:
    await client.create_tables(Item)
    items = client.model(Item)
    # An item stored without label and tag: its reads compute them from what it stores.
    await items.table.put({"item_id": "a", "kind": "premium"})
    assert (await items.get_or_raise(Item.item_id.eq("a"))).label == "premium-a"
    updated = await items.update(Item.key(Item.item_id.eq("a")), Item.count.add(1), upsert=True)
    assert updated.label == "premium-a", "not 'basic-a' from the default of kind, kept for good by if_not_exists"
    assert updated.shade == "premium shade", "a factory that reads with get() is left to the reads too"
    stored = await items.table.get({"item_id": "a"})
    assert stored is not None
    assert not {"label", "shade"} & stored.keys()
    assert "gsi1pk" not in stored, "no index key rendered from a made-up label"
    # A created item reads the factory's value; the derived attributes built from it wait for a
    # write that knows the values the factory reads.
    created = await items.update(Item.key(Item.item_id.eq("c")), Item.count.add(1), upsert=True)
    assert (created.label, created.gsi1pk) == ("basic-c", None)
    await created.save()
    assert [item.item_id for item in await items.query(Item.gsi1pk.eq("LABEL#basic-c"), index=Item.by_label).all()] == [
        "c"
    ]
    # A factory that fails on made-up values (the default n=0) is not called with them.
    await client.create_tables(Fraction)
    await client.table("fractions").put({"fraction_id": "f", "n": 2})
    bumped = await client.model(Fraction).update(
        Fraction.key(Fraction.fraction_id.eq("f")), Fraction.count.add(1), upsert=True
    )
    assert (bumped.inverse, bumped.count) == (0.5, 1)

    made = await items.update(Item.key(Item.item_id.eq("b")), Item.kind.set("gold"), upsert=True)
    assert (made.label, made.tag) == ("gold-b", "tag b"), "from the values the upsert sets"
    with pytest.raises(dynamoxy.ValidationError, match=r"tag: must have at most 8"):
        await items.update(
            Item.key(Item.item_id.eq("long-id")), Item.kind.set("gold"), upsert=True
        )  # validated like given values


class Inverse(Model, table="inverses"):
    inverse_id: Attr[str] = partition_key()
    n: Attr[int] = field(default=1)
    inverse: Attr[float] = field(default_factory=lambda values: 1 / cast(float, values["n"]))


async def test_errors_of_default_factories_say_the_write_was_applied(client: dynamoxy.Client) -> None:
    await client.create_tables(Inverse)
    inverses = client.model(Inverse)
    await inverses.table.put({"inverse_id": "i1", "n": 2})
    loaded = await inverses.get_or_raise(Inverse.inverse_id.eq("i1"))
    assert loaded.inverse == 0.5
    with pytest.raises(dynamoxy.ItemDecodeError, match="the update was applied, but the item it returned does not"):
        await inverses.update(loaded, Inverse.n.set(0))
    assert (await inverses.table.get({"inverse_id": "i1"}) or {})["n"] == 0


class BlankAsMissing(dynamoxy.codecs.StrCodec):
    """Stores ``""`` as no attribute (DynamoDB refuses an empty string as an index key value)."""

    def encode(self, value: str) -> str | None:
        return value or None


@dataclasses.dataclass
class Constant:
    """A default factory that is a dataclass instance: it compares by value, so it cannot be hashed."""

    value: str

    def __call__(self) -> str:
        return self.value


class Memo(Model, table="memos-defaults"):
    """Fields with defaults that updates may remove: the items read the defaults back."""

    memo_id: Attr[str] = partition_key()
    title: Attr[str]
    text: Attr[str] = field(default="")
    pages: Attr[int] = field(default=1, ge=1)
    handle: Attr[str] = field(default="none", unique=True)
    owner: Attr[str] = field(default="", codec=BlankAsMissing(), validators=(str.strip,))
    owner_text: Attr[str] = field(template="{owner}#{text}")
    labels: Attr[list[str]] = field(default_factory=list)
    token: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex)
    seen_at: Attr[datetime] = field(default_factory=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    tag: Attr[str] = field(default_factory=Constant("x"))  # a callable object that cannot be hashed
    version: Attr[str] = version()

    by_owner = GlobalIndex(partition_key=owner_text)


class PydanticMemo(dynamoxy.PydanticModel, table="pydantic-memos-defaults"):
    memo_id: Annotated[str, dynamoxy.PartitionKey()]
    text: str = ""
    pages: int = pydantic.Field(default=1, ge=1)
    labels: list[str] = pydantic.Field(default_factory=list)
    doubled: int = pydantic.Field(default_factory=lambda data: data["pages"] * 2)


async def test_updates_remove_fields_that_have_a_default(client: dynamoxy.Client) -> None:
    await client.create_tables(Memo)
    memos = client.model(Memo)
    memo = await memos.create(Memo(memo_id="m1", title="T", text="hello", pages=3, handle="h1", owner="ada"))
    assert memo.owner_text == "ada#hello"
    await memos.update(memo, Memo.text.remove(), Memo.pages.remove(), Memo.handle.remove())
    assert (memo.text, memo.pages, memo.handle) == ("", 1, "none"), "the instance reads the defaults"
    stored = await memos.table.get({"memo_id": "m1"})
    assert stored is not None
    assert not {"text", "pages", "handle"} & stored.keys(), "nothing is stored for them"
    assert stored["owner_text"] == "ada#", "derived attributes render what the item reads back"
    assert (await memos.verify_unique()).ok, "the guard of h1 went with the value"
    assert await memos.create(Memo(memo_id="m2", title="U", handle="h1")) is not None, "h1 is free again"
    # By key, and to a value that its codec stores as no attribute, also once a validator made it one.
    await memos.update(Memo.key(Memo.memo_id.eq("m2")), Memo.owner.set("bob"), Memo.labels.set(["a"]))
    cleared = await memos.update(Memo.key(Memo.memo_id.eq("m1")), Memo.owner.set(""))
    assert (cleared.owner, cleared.owner_text) == ("", None)
    stripped = await memos.update(Memo.key(Memo.memo_id.eq("m2")), Memo.owner.set("   "), Memo.labels.remove())
    assert (stripped.owner, stripped.owner_text, stripped.labels) == ("", None, [])
    stored = await memos.table.get({"memo_id": "m2"})
    assert stored is not None
    assert not {"owner", "owner_text", "labels"} & stored.keys()
    assert [found.memo_id for found in await memos.scan(index=Memo.by_owner).all()] == []
    for path in (Memo.token, Memo.seen_at, Memo.tag):  # also a factory that happens to give equal values
        with pytest.raises(dynamoxy.ValidationError, match=r"Memo\.\w+: has a default factory, which each read"):
            await memos.update(cleared, path.remove())  # every read of the item could make up another value
    # In a transaction.
    async with client.transaction() as transaction:
        transaction.update(Memo.key(Memo.memo_id.eq("m2")), Memo.text.remove())
    assert (await memos.get_or_raise(Memo.memo_id.eq("m2"))).text == ""
    with pytest.raises(dynamoxy.ValidationError, match=r"Memo\.title: is required and cannot be removed: give the"):
        await memos.update(cleared, Memo.title.remove())


async def test_updates_remove_fields_of_pydantic_models_that_have_a_default(client: dynamoxy.Client) -> None:
    await client.create_tables(PydanticMemo)
    memos = client.model(PydanticMemo)
    memo = await memos.create(PydanticMemo(memo_id="m1", text="hello", pages=3, labels=["a"]))
    assert memo.doubled == 6
    attr = dynamoxy.attr
    await memos.update(
        memo, attr(PydanticMemo.text).remove(), attr(PydanticMemo.pages).remove(), attr(PydanticMemo.labels).remove()
    )
    assert (memo.text, memo.pages, memo.labels) == ("", 1, [])
    stored = await memos.table.get({"memo_id": "m1"})
    assert stored is not None
    assert not {"text", "pages", "labels"} & stored.keys()
    with pytest.raises(dynamoxy.ValidationError, match=r"PydanticMemo\.doubled: has a default factory that takes"):
        await memos.update(memo, attr(PydanticMemo.doubled).remove())


async def test_templates_follow_automatic_fields(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    tickets = client.model(Ticket)
    ticket = await tickets.create(Ticket(ticket_id="t1"))

    async def check() -> None:
        stored = await tickets.table.get({"ticket_id": "t1"}, consistent=True)
        assert stored is not None
        assert stored["recent"] == stored["updated_at"]
        assert stored["state_recent"] == f"{stored['state']}#{stored['updated_at']}"
        assert stored["revision"] == f"v{stored['version']}"

    await check()
    await tickets.update(ticket, Ticket.title.set("hello"))
    assert ticket.revision == f"v{ticket.version}"
    await check()
    await ticket.update(Ticket.state.set("closed"))
    await check()
    await tickets.update(
        Ticket.key(Ticket.ticket_id.eq("t1")), Ticket.title.set("by key")
    )  # renders the new version token
    await check()


async def test_loaded_instances_keep_immutable_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    tickets = client.model(Ticket)
    ticket = await tickets.create(Ticket(ticket_id="t1"))
    ticket.country = "NO"
    with pytest.raises(ValueError, match=r"Ticket\.country is immutable"):
        await ticket.save()
    with pytest.raises(ValueError, match=r"Ticket\.country is immutable"):
        await tickets.put(ticket)
    assert (await tickets.get_or_raise(Ticket.ticket_id.eq("t1"))).country == "SE"
    ticket.country = "SE"
    ticket.title = "fine"
    created_version = ticket.version
    await ticket.save()
    assert ticket.version not in (None, created_version)
    # An instance that was not loaded replaces the item, as put() does.
    await tickets.put(Ticket(ticket_id="t1", country="DK"))
    assert (await tickets.get_or_raise(Ticket.ticket_id.eq("t1"))).country == "DK"


async def test_numbers_of_other_types(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    tickets = client.model(Ticket)
    ticket = await tickets.create(Ticket(ticket_id="t1"))
    await tickets.update(ticket, Ticket.spent.increment(timedelta(seconds=90)))
    assert ticket.spent == timedelta(seconds=90)
    await ticket.update(Ticket.spent.set(Ticket.spent - timedelta(seconds=30)))
    assert ticket.spent == timedelta(seconds=60)
    with pytest.raises(dynamoxy.ValidationError, match="expected int"):
        await tickets.update(ticket, User.visits.increment(0.5))  # pyrefly: ignore[bad-argument-type]


async def test_keys_given_as_field_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Device)
    devices = client.model(Device)
    device_id = uuid.uuid4()
    await devices.create(Device(device_id=device_id))
    updated = await devices.update({"device_id": device_id}, Device.label.set("x"))
    assert updated.label == "x"
    assert (await devices.get_or_raise(Device.device_id.eq(device_id))).label == "x"
    assert await devices.update({"device_id": str(device_id)}, Device.label.set("y")) is not None, "or stored"
    deleted = await devices.delete({"device_id": device_id})
    assert deleted is not None
    assert deleted.label == "y"


async def test_reads_validate_key_values_like_writes(client: dynamoxy.Client) -> None:
    await client.create_tables(Member, Post)
    members, posts = client.model(Member), client.model(Post)
    ada = await members.create(Member(handle="Ada", email="Ada@Example.com", team=" Core "))
    assert (ada.handle, ada.email, ada.team) == ("ada", "ada@example.com", "core"), "the validators normalized"
    assert await members.get(Member.handle.eq("ADA")) == ada
    assert await Member.get(client, Member.handle.eq("Ada")) == ada
    assert await members.get_or_raise(Member.handle.eq("aDa")) == ada
    assert await members.exists(Member.handle.eq("Ada"))
    assert await members.batch_get([Member.handle.eq("Ada"), Member.key(Member.handle.eq("ADA"))]) == [ada, ada]
    assert await members.query(Member.handle.eq("Ada")).all() == [ada]
    assert await members.query(Member.email.eq("ADA@example.COM"), index=Member.by_email).all() == [ada]
    assert await members.query(Member.team.eq("CORE "), Member.handle.eq("Ada"), index=Member.by_team).all() == [ada], (
        "index sort key"
    )
    assert await client.transact_get(dynamoxy.Get(Member, Member.handle.eq("ADA"))) == (ada,)
    intro = await posts.create(Post(author="Ada", slug=" Intro "))
    assert await posts.get(Post.author.eq("ADA"), Post.slug.eq("INTRO")) == intro
    assert await posts.query(Post.author.eq("ada"), Post.slug.eq("intro ")).all() == [intro], "table sort key"
    with dynamoxy.collect() as collected:
        with pytest.raises(dynamoxy.ValidationError, match=r"Member\.handle: must have at least 2"):
            await members.get(Member.handle.eq("A"))
        with pytest.raises(dynamoxy.ValidationError, match=r"Member\.team: must be one word"):
            members.query(Member.team.eq("two words"), index=Member.by_team)
        with pytest.raises(dynamoxy.ValidationError, match=r"Post\.slug: must be one word"):
            await posts.get(Post.author.eq("ada"), Post.slug.eq("two words"))
    assert collected.calls == 0, "refused before any request"


async def test_stored_keys_reach_items_stored_before_a_validator(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    legacy = {"handle": "Bob", "email": "bob@example.com", "team": "core"}  # before `handle` had validators
    await client.table("members").put(legacy)
    assert await members.get(Member.handle.eq("Bob")) is None, "get() looks up 'bob'"
    assert [member.handle for member in await members.batch_get([{"handle": "Bob"}])] == ["Bob"]
    assert await client.table("members").get({"handle": "Bob"}) == legacy


async def test_typed_reads_take_keys_as_stored(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    legacy = {"handle": "Bob", "email": "Bob@Example.com", "team": "core"}  # before the validators lower-cased
    await client.table("members").put(legacy)
    await members.create(Member(handle="ada", email="ada@example.com"))
    assert await members.get(Member.handle.eq("Bob")) is None, "values are normalized: get() looks up 'bob'"
    found = await members.get({"handle": "Bob"})
    assert found is not None
    assert (found.handle, found.email) == ("Bob", "Bob@Example.com"), "a stored key is used as it is"
    assert (await members.get_or_raise({"handle": "Bob"})).handle == "Bob"
    assert await members.exists({"handle": "Bob"})
    assert await members.get({"handle": "ADA"}) is None, "a stored key, as update() and delete() take it: not 'ada'"
    by_email = await members.query(index=Member.by_email, key={"email": "Bob@Example.com"}).all()
    assert [member.handle for member in by_email] == ["Bob"]
    assert await members.query(Member.email.eq("Bob@Example.com"), index=Member.by_email).all() == [], "normalized"
    assert [member.handle for member in await members.query(key={"handle": "Bob"}).all()] == ["Bob"]
    with_sort = await Member.query(client, index=Member.by_team, key={"team": "core", "handle": "Bob"}).all()
    assert [member.handle for member in with_sort] == ["Bob"]
    assert len(await members.query(index=Member.by_team, key={"team": "core"}).all()) == 2
    with pytest.raises(
        ValueError, match=r"query\(key=\.\.\.\) of index 'by_email' takes its key attributes as stored, 'email'"
    ):
        members.query(index=Member.by_email, key={"handle": "Bob"})
    with pytest.raises(ValueError, match=r"'email' must hold its stored value \(S\), not int"):
        members.query(index=Member.by_email, key={"email": 5})
    with pytest.raises(ValueError, match="as field values or as stored"):
        members.query(Member.email.eq("x"), index=Member.by_email, key={"email": "x"})


class Keyed(Model, table="keyed"):
    """A key attribute stored as ``key``, the name of a parameter of ``query()``."""

    keyed_id: Attr[str] = partition_key(attribute_name="key")
    note: Attr[str] = field(default="")


async def test_queries_take_a_key_attribute_stored_as_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Keyed)
    keyed = client.model(Keyed)
    await keyed.create(Keyed(keyed_id="k1"))
    assert [item.keyed_id for item in await keyed.query(F("key").eq("k1")).all()] == ["k1"], "the attribute"
    assert [item.keyed_id for item in await keyed.query(key={"key": "k1"}).all()] == ["k1"], "a stored key"
    assert [item.keyed_id for item in await keyed.query(Keyed.keyed_id.eq("k1")).all()] == ["k1"]


async def test_writes_by_key_validate_key_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    await members.create(Member(handle="ada", email="ada@example.com"))
    await members.create(Member(handle="bob", email="bob@example.com"))
    updated = await members.update(Member.key(Member.handle.eq("Ada")), Member.team.set("Lab"))
    assert updated.team == "lab"
    async with client.transaction() as tx:
        tx.check(Member, "ADA", Member.team == "lab")
        tx.update(Member.key(Member.handle.eq("Bob")), Member.team.set("lab"))
    deleted = await members.delete("BOB")
    assert deleted is not None
    assert deleted.team == "lab"
    assert [member.handle for member in await members.scan().all()] == ["ada"]


async def test_float_keys_in_batch_reads(client: dynamoxy.Client) -> None:
    await client.create_tables(Measurement)
    measurements = client.model(Measurement)
    values = [0.1, 0.3, 2.5, 1e16]
    await measurements.batch_put([Measurement(sensor="s", value=value) for value in values])
    found = await measurements.batch_get(
        [(Measurement.sensor.eq("s"), Measurement.value.eq(value)) for value in values]
    )
    assert [measurement.value for measurement in found] == values, "0.1 is read back as Decimal('0.1')"


async def test_batches_write_repeated_keys_once(events: dynamoxy.Repository[Event]) -> None:
    first, last = Event(stream="d", seq=1, kind="first"), Event(stream="d", seq=1, kind="last")
    await events.batch_put([first, last])
    assert [event.kind for event in await events.query(Event.stream.eq("d")).all()] == ["last"], "the last one wins"
    assert last.is_loaded
    assert not first.is_loaded, "it was not written"
    await events.batch_delete([("d", 1), Event.key(Event.stream.eq("d"), Event.seq.eq(1)), last])
    assert await events.query(Event.stream.eq("d")).all() == []
    assert not last.is_loaded


async def test_index_reads_never_make_up_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Counter, Event)
    counters = client.model(Counter)
    await counters.create(Counter(counter_id="c1", count=42, note="important"))
    by_group = counters.query(Counter.group.eq("a"), index=Counter.by_group)
    with pytest.raises(ValueError, match="does not hold every attribute of Counter"):
        await by_group.first()  # it would be Counter(count=0, note=None), and save() would store that
    assert await by_group.exists()
    assert [(item.count, item.note) for item in await by_group.hydrate().all()] == [(42, "important")]
    assert await by_group.project("counter_id").all() == [{"counter_id": "c1"}]
    events = client.model(Event)
    expires = datetime(2066, 1, 1, tzinfo=UTC)
    await events.put(Event(stream="x", seq=1, kind="k", payload={"a": 1}, expires_at=expires))
    local = await events.query(Event.stream.eq("x"), index="by_kind_local").all()
    projected = await events.query(Event.stream.eq("x"), index="by_kind_local").project("kind", "expires_at").all()
    assert [event.expires_at for event in local] == [expires], "a local index reads the other attributes"
    assert projected == [{"kind": "k", "expires_at": expires}], "also for a projection"
    # DynamoDB refuses a query filter on what a local index does not hold too, although it reads
    # the items from the table; a filter on what it holds goes through.
    by_kind = events.query(Event.stream.eq("x"), index="by_kind_local")
    with pytest.raises(dynamoxy.ValidationError, match="'by_kind_local' does not hold 'expires_at'"):
        by_kind.filter(Event.expires_at.exists())
    assert len(await by_kind.filter(Event.payload["a"] == 1).all()) == 1
    # A scan of a local index reads the items from the table (Select=ALL_ATTRIBUTES), and its
    # filter sees them; one that projects only what the index holds would never match.
    scanned = events.scan(index="by_kind_local").filter(Event.expires_at.exists())
    assert [event.seq for event in await scanned.all()] == [1]
    # Requests that return no items from the table filter the entries, and would never match.
    for never in (scanned.project("kind").all(), scanned.hydrate().all(), scanned.count(), scanned.exists()):
        with pytest.raises(ValueError, match="'by_kind_local' does not hold 'expires_at'"):
            await never
    for hydrated in (scanned.project("kind").hydrate(), scanned.project("expires_at").hydrate()):
        with pytest.raises(ValueError, match="'by_kind_local' does not hold 'expires_at'"):
            await hydrated.all()
    with pytest.raises(ValueError, match="'by_kind_local' does not hold 'expires_at'"):
        await scanned.hydrate().project("expires_at").all()


async def test_upserts_render_derived_keys_from_an_item_created_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    players = client.model(Player)

    async def create_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            remove()
            await players.create(Player(player_id="p1", name="Ada", score=5))
        return response

    remove = client.use(create_after_the_read)
    # The rank is rendered from the item as read: none, so a score of 1. The upsert requires
    # that the item is still missing, and is planned again from the item created meanwhile.
    updated = await players.update(
        Player.key(Player.player_id.eq("p1")), Player.score.add(1), Player.name.set_if_not_exists("Bo"), upsert=True
    )
    assert (updated.name, updated.score, updated.rank) == ("Ada", 6, "SCORE#00000006")
    stored = await players.get_or_raise(Player.player_id.eq("p1"))
    assert (stored.score, stored.rank) == (6, "SCORE#00000006")


class Climber(Model, table="climbers"):
    """A model without a version whose index key follows a counter."""

    climber_id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    score: Attr[int] = field(default=0)
    rank: Attr[str] = field(template="SCORE#{score:08d}")


async def test_updates_of_instances_that_were_not_loaded_render_derived_keys_from_the_stored_item(
    client: dynamoxy.Client,
) -> None:
    # The instance's own values were taken for the stored ones: a score of 10 instead of 15.
    await client.create_tables(Player, Climber)
    await client.model(Player).create(Player(player_id="p1", name="Ada", score=5))
    updated = await client.model(Player).update(Player(player_id="p1", name="Ada"), Player.score.add(10))
    assert (updated.score, updated.rank) == (15, "SCORE#00000015")
    await client.model(Climber).create(Climber(climber_id="c1", score=5))
    climber = await client.model(Climber).update(Climber(climber_id="c1"), Climber.score.increment(1))
    assert (climber.score, climber.rank) == (6, "SCORE#00000006")


@pytest.mark.parametrize("model", [Player, Climber])
async def test_upserts_render_derived_keys_again_when_the_item_is_deleted_meanwhile(
    client: dynamoxy.Client, model: type[Player | Climber]
) -> None:
    # The upsert read the item to render the rank from, and another writer deleted it before it
    # was written: its condition (the score as read) fails on no item, and the upsert is planned
    # again, creating the item from nothing.
    await client.create_tables(model)
    repository: dynamoxy.Repository[Any] = client.model(model)
    key = {next(iter(schema_of(model).fields)): "p1"}
    created = (
        Player(player_id="p1", name="Ada", score=5)
        if model is Player
        else Climber(climber_id="p1", name="Ada", score=5)
    )
    await repository.create(created)

    async def delete_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            remove()
            await repository.delete(key)
        return response

    remove = client.use(delete_after_the_read)
    updated = await repository.update(key, model.score.add(1), model.name.set_if_not_exists("Bo"), upsert=True)
    assert (updated.score, updated.rank) == (1, "SCORE#00000001")
    stored = await repository.table.get(key)
    assert stored is not None
    assert (stored["score"], stored["rank"]) == (1, "SCORE#00000001")


@pytest.mark.parametrize("model", [Player, Climber])
async def test_updates_render_derived_keys_from_an_item_changed_meanwhile(
    client: dynamoxy.Client, model: type[Player | Climber]
) -> None:
    # The update read the item, and another writer changed the score before it was written: the
    # rank was rendered from the score as read (25 instead of 26), also for versioned models.
    await client.create_tables(model)
    repository: dynamoxy.Repository[Any] = client.model(model)
    key = {next(iter(schema_of(model).fields)): "p1"}
    created = (
        Player(player_id="p1", name="Ada", score=5)
        if model is Player
        else Climber(climber_id="p1", name="Ada", score=5)
    )
    await repository.create(created)
    reads = 0

    async def write_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal reads
        response = await call_next(request)
        if request.operation == "GetItem":
            reads += 1
            if reads == 1:
                await repository.update(key, F("score").set(F("score") + 1))
        return response

    client.use(write_after_the_read)
    updated = await repository.update(key, F("score").set(F("score") + 20))
    assert (updated.score, updated.rank) == (26, "SCORE#00000026")
    assert reads == 3, "the first read, the other writer's, and the read of the update planned again"
    stored = await repository.table.get(key)
    assert stored is not None
    assert (stored["score"], stored["rank"]) == (26, "SCORE#00000026")


async def test_updates_of_loaded_instances_render_derived_keys_from_an_item_changed_meanwhile(
    client: dynamoxy.Client,
) -> None:
    # Without a version, nothing told the update of a loaded instance that the score it renders
    # the rank from changed since the instance was loaded.
    await client.create_tables(Climber)
    climbers = client.model(Climber)
    climber = await climbers.create(Climber(climber_id="c1", score=5))
    await climbers.update(Climber.key(Climber.climber_id.eq("c1")), Climber.score.increment(1))  # another writer
    updated = await climbers.update(climber, Climber.score.increment(10))
    assert (updated.score, updated.rank) == (16, "SCORE#00000016")
    stale = await climbers.get_or_raise(Climber.climber_id.eq("c1"))
    await climbers.update(Climber.key(Climber.climber_id.eq("c1")), Climber.score.increment(1))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        async with client.transaction() as tx:  # transactions are not planned again
            tx.update(stale, Climber.score.increment(1))
    [error] = caught.value.errors
    assert isinstance(error, dynamoxy.ConditionalCheckFailedError)
    assert "another writer changed the fields derived attributes are rendered from" in str(error)
    assert (await climbers.get_or_raise(Climber.climber_id.eq("c1"))).score == 17


class Badge(Model, table="badges"):
    badge_id: Attr[str] = partition_key()
    group: Attr[str | None] = field(default=None)
    count: Attr[int] = field(default=0)
    slot: Attr[str | None] = field(template="{group}#{count:04d}")


async def test_derived_keys_read_a_null_and_a_missing_attribute_alike(client: dynamoxy.Client) -> None:
    # A field stored as DynamoDB's NULL reads as None, like a missing one: another writer removing
    # it does not change what the update renders, and must not make it fail.
    await client.create_tables(Badge)
    badges = client.model(Badge)
    await badges.table.put({"badge_id": "b", "group": None, "count": 1})
    removed = False

    async def remove_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal removed
        response = await call_next(request)
        if request.operation == "GetItem" and not removed:
            removed = True
            await badges.table.update({"badge_id": "b"}, F("group").remove())
        return response

    client.use(remove_after_the_read)
    updated = await badges.update(Badge.key(Badge.badge_id.eq("b")), Badge.count.increment(1))
    assert (updated.group, updated.count, updated.slot) == (None, 2, None)
    assert removed


async def test_parallel_scans_read_a_bounded_number_of_segments_at_once(events: dynamoxy.Repository[Event]) -> None:
    # segments(n) splits the scan; at most `concurrency` (16 by default) Scan requests are in
    # flight, whatever n is (#302).
    await events.batch_put([Event(stream=f"s{index % 13}", seq=index, kind="k") for index in range(200)])
    in_flight = 0
    peak = 0
    segments: set[int] = set()

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        segments.add(request.params["segment"])
        try:
            await asyncio.sleep(0.001)  # let the other segments start, as a request in flight would
            return await call_next(request)
        finally:
            in_flight -= 1

    events.client.use(record)
    assert len(await events.scan().segments(100).all()) == 200
    assert (peak, segments) == (16, set(range(100)))
    peak = 0
    segments.clear()
    assert await events.scan().segments(100).count() == 200
    assert (peak, segments) == (16, set(range(100)))
    peak = 0
    assert len(await events.scan().segments(50, concurrency=3).all()) == 200
    assert peak == 3
    peak = 0
    assert await events.scan().segments(50, concurrency=3).count() == 200
    assert peak == 3
    assert len(await events.scan().segments(30, concurrency=4).limit(7).all()) == 7
    # A segment's error is raised as it is, by count() as by iteration (not in an ExceptionGroup).
    with pytest.raises(dynamoxy.ValidationError):
        await (
            events.scan()
            .filter(dynamoxy.condition("begins_with(#k, :v)", names={"#k": "kind"}, values={":v": 1}))
            .segments(8)
            .count()
        )
    for wrong in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="concurrency must be a positive int"):
            events.scan().segments(4, concurrency=wrong)  # type: ignore[arg-type]


class OffloadedBlob(Model, table="offloaded-blobs"):
    """A before_save hook that moves a large value out, as ItemTooLargeError advises."""

    blob_id: Attr[str] = partition_key()
    data: Attr[str] = field(default="")

    @dynamoxy.before_save
    def _offload(self) -> None:
        if len(self.data) > 1_000:
            self.data = f"s3://blobs/{self.blob_id}"


async def test_the_batch_writer_checks_sizes_after_before_save_hooks(client: dynamoxy.Client) -> None:
    await client.create_tables(OffloadedBlob)
    async with client.batch_writer() as batch:
        await batch.put(OffloadedBlob(blob_id="b1", data="x" * 500_000))
    stored = await client.model(OffloadedBlob).get(OffloadedBlob.blob_id.eq("b1"))
    assert stored is not None
    assert stored.data == "s3://blobs/b1"


class HookedBlob(Model, table="hooked-blobs"):
    """A before_save hook that leaves the item as it is."""

    blob_id: Attr[str] = partition_key()
    data: Attr[str] = field(default="")

    @dynamoxy.before_save
    def _noop(self) -> None:
        pass


async def test_the_batch_writer_refuses_a_hooked_item_over_the_limit_when_it_is_queued(client: dynamoxy.Client) -> None:
    await client.create_tables(HookedBlob)
    batch = client.batch_writer()
    await batch.put(HookedBlob(blob_id="small", data="x"))
    with pytest.raises(dynamoxy.ItemTooLargeError, match=r"^a HookedBlob item is too large"):
        await batch.put(HookedBlob(blob_id="large", data="x" * 500_000))
    assert len(batch) == 1, "the other write stays queued"
    await batch.flush()
    assert await client.model(HookedBlob).get(HookedBlob.blob_id.eq("small")) is not None
    assert await client.model(HookedBlob).get(HookedBlob.blob_id.eq("large")) is None


class Expiring(Model, table="expiring-357"):
    """Datetimes stored as whole epoch seconds and milliseconds."""

    item_id: Attr[str] = partition_key()
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default=None)
    seen_ms: Attr[datetime | None] = field(default=None, codec=dynamoxy.codecs.DateTimeCodec("epoch_ms"))


class PydanticExpiring(dynamoxy.PydanticModel, table="pydantic-expiring-357", datetime_format="epoch"):
    item_id: Annotated[str, dynamoxy.PartitionKey()]
    expires_at: Annotated[datetime | None, dynamoxy.TTL()] = None
    created: Annotated[datetime | None, dynamoxy.CreatedAt()] = None


async def test_epoch_datetimes_hold_what_a_read_returns(client: dynamoxy.Client) -> None:
    await client.create_tables(Expiring, PydanticExpiring)
    when = datetime(2066, 1, 1, 12, 0, 0, 987654, tzinfo=UTC)
    item = Expiring(item_id="e1", expires_at=when, seen_ms=when)
    assert item.expires_at == when.replace(microsecond=0), "rounded down when validated"
    assert item.seen_ms == when.replace(microsecond=987000)
    await client.model(Expiring).create(item)
    assert await client.model(Expiring).get(Expiring.item_id.eq("e1")) == item
    pydantic_item = PydanticExpiring(item_id="p1", expires_at=when)
    await client.model(PydanticExpiring).create(pydantic_item)
    assert pydantic_item.expires_at == when.replace(microsecond=0), "rounded down by the write"
    assert await client.model(PydanticExpiring).get(dynamoxy.attr(PydanticExpiring.item_id).eq("p1")) == pydantic_item
    assert pydantic_item.created is not None
    assert pydantic_item.created.microsecond == 0, "an epoch created_at() holds whole seconds too"
    # Every write path sets the stored value on the instance.
    repository = client.model(PydanticExpiring)
    pydantic_item.expires_at = when
    await repository.save(pydantic_item)
    assert pydantic_item.expires_at == when.replace(microsecond=0)
    batched = [PydanticExpiring(item_id="p2", expires_at=when)]
    await repository.batch_put(batched)
    assert batched[0].expires_at == when.replace(microsecond=0)
    written = PydanticExpiring(item_id="p3", expires_at=when)
    async with client.batch_writer() as batch:
        await batch.put(written)
    assert written.expires_at == when.replace(microsecond=0)
    in_transaction = PydanticExpiring(item_id="p4", expires_at=when)
    async with client.transaction() as tx:
        tx.create(in_transaction)
    assert in_transaction.expires_at == when.replace(microsecond=0)
    for instance in (batched[0], written, in_transaction):
        assert await repository.get(dynamoxy.attr(PydanticExpiring.item_id).eq(instance.item_id)) == instance


async def test_updates_that_only_remove_create_no_item(client: dynamoxy.Client, target: str) -> None:
    if target == "localstack":
        pytest.skip(
            "DynamoDB Local adds the key-only item and returns an empty item from TransactGetItems "
            "(docs/parity/localstack-2026.3.0-round6.log)"
        )
    # DynamoDB answers an update of a missing item that only removes with no item, and returns no
    # ALL_NEW attributes (docs/parity, round 6: remove-creates); MiniStack answers alike. An update
    # that sets something creates the item.
    await client.create_tables(Logged)
    table = client.table("logged")
    assert await table.update({"stream": "gone", "seq": 1}, F("kind").remove()) is None
    assert await table.get({"stream": "gone", "seq": 1}) is None
    created = await table.update({"stream": "made", "seq": 1}, F("kind").remove(), F("note").set("x"))
    assert created == {"stream": "made", "seq": 1, "note": "x"}
    # A transactional read whose projection matches nothing of an item returns no item (round 6,
    # tget-empty-projection), where GetItem returns an empty one.
    output = await client.call(
        "transact_get_items",
        "TransactGetItems",
        transact_items=[
            {
                "table_name": table.physical_name,
                "key": {"stream": "made", "seq": 1},
                "projection_expression": "#q",
                "expression_attribute_names": {"#q": "missing"},
            }
        ],
    )
    assert output["responses"] == [None]


async def test_a_key_given_many_times_is_decoded_once(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    events = client.model(Event)
    for seq in (1, 2):
        await events.create(Event(stream="s", seq=seq, kind="k", payload={"rows": list(range(100))}))
    one, two, missing = ({"stream": "s", "seq": seq} for seq in (1, 2, 3))
    found = await events.batch_get([one, two, missing, one, {"stream": "s", "seq": Decimal("1.0")}] + [one] * 500)
    assert [event.seq for event in found] == [1, 2, 1, 1] + [1] * 500
    assert len({id(event) for event in found}) == 2


async def test_planned_writes_are_freed_without_the_garbage_collector() -> None:
    """A plan that its own functions refer to is a cycle, which costs each write some 3 µs in collections."""
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        user = await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
        gc.collect()
        before = {id(one) for one in gc.get_objects() if type(one) is _WritePlan}
        gc.disable()
        try:
            await users.put(user)
            await users.save(user)
            await users.update(user, User.name.set("Bea"))
            await users.delete(user)
            left = [one for one in gc.get_objects() if type(one) is _WritePlan and id(one) not in before]
        finally:
            gc.enable()
    assert left == []


class WholeSeconds(dynamoxy.codecs.DateTimeCodec):
    """``2026-05-01T12:00:00Z``, as many other services write their times."""

    @override
    def validate(self, value: Any) -> datetime:
        return super().validate(value).replace(microsecond=0)

    @override
    def encode(self, value: datetime) -> str:
        return str(super().encode(value))[:19] + "Z"


type Second = Annotated[datetime, dynamoxy.UseCodec(WholeSeconds())]


class Stamped(Model, table="stamped", datetime_format="epoch"):
    stamp_id: Attr[str] = partition_key()
    label: Attr[str] = field(default="")
    made: Attr[Annotated[datetime, dynamoxy.UseCodec(WholeSeconds())]] = dynamoxy.created_at()
    changed: Attr[Second | None] = updated_at()


class PydanticStamped(dynamoxy.PydanticModel, table="pydantic-stamped"):
    stamp_id: Annotated[str, dynamoxy.PartitionKey()]
    label: str = ""
    made: Annotated[datetime | None, dynamoxy.CreatedAt(), dynamoxy.UseCodec(WholeSeconds())] = None
    changed: Annotated[datetime | None, dynamoxy.UpdatedAt(), dynamoxy.UseCodec(WholeSeconds())] = None


@pytest.mark.parametrize("model", [Stamped, PydanticStamped])
async def test_automatic_timestamps_are_stored_by_the_codec_of_their_annotation(
    client: dynamoxy.Client, model: Any
) -> None:
    # created_at() and updated_at() of native models ignored it, and stored the model's format.
    await client.create_tables(model)
    stamps: Any = client.model(model)
    key = dynamoxy.attr(model.stamp_id).eq("s1")
    whole = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")

    async def check(written: Any) -> None:
        raw = await stamps.table.get({"stamp_id": "s1"}, consistent=True)
        assert raw is not None
        assert whole.fullmatch(raw["made"]), raw
        assert whole.fullmatch(raw["changed"]), raw
        read = await stamps.get_or_raise(key, consistent=True)
        assert (written.made, written.changed) == (read.made, read.changed), "the instance holds what a read returns"

    stamp = await stamps.create(model(stamp_id="s1"))
    await check(stamp)
    stamp.label = "saved"
    await stamps.save(stamp)
    await check(stamp)
    await check(await stamps.update(stamp, model.label.set("updated")))
    await check(await stamps.update(key, model.label.set("by key")))
    await check(await stamps.patch(key, {"label": "patched"}, fields=[model.label]))
    await stamps.delete(key)
    await check(await stamps.update(key, model.label.set("upserted"), upsert=True))
    await stamps.delete(key)
    async with client.transaction() as tx:
        tx.create(stamp := model(stamp_id="s1"))
    await check(stamp)


class SecondsText(dynamoxy.codecs.Codec[datetime]):
    """Whole seconds as text, by a codec that leaves the rest to ``encode()``."""

    dynamo_type = "S"

    @override
    def validate(self, value: Any) -> datetime:
        if not isinstance(value, datetime):
            raise ValueError("expected a datetime")
        return value

    @override
    def encode(self, value: datetime) -> str:
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    @override
    def decode(self, value: Any) -> datetime:
        return datetime.fromisoformat(value)


class CutOnValidation(dynamoxy.codecs.DateTimeCodec):
    """Whole seconds only in ``validate()``: the write must store the value it validated."""

    @override
    def validate(self, value: Any) -> datetime:
        return super().validate(value).replace(microsecond=0)


type EncodedSecond = Annotated[datetime, dynamoxy.UseCodec(SecondsText())]
type ValidatedSecond = Annotated[datetime, dynamoxy.UseCodec(CutOnValidation("iso_z"))]


class CodecEntry(Model, table="entries"):
    entry_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(template="AT#{made}")
    label: Attr[str] = field(default="")
    made: Attr[EncodedSecond] = dynamoxy.created_at()
    changed: Attr[ValidatedSecond] = updated_at()
    changed_key: Attr[str] = field(template="C#{changed}")


class PydanticCodecEntry(dynamoxy.PydanticModel, table="entries"):
    entry_id: Annotated[str, dynamoxy.PartitionKey()]
    sk: Annotated[str | None, dynamoxy.SortKey(template="AT#{made}")] = None
    label: str = ""
    made: Annotated[ValidatedSecond | None, dynamoxy.CreatedAt()] = None
    changed: Annotated[EncodedSecond | None, dynamoxy.UpdatedAt()] = None
    changed_key: Annotated[str | None, dynamoxy.Template("C#{changed}")] = None


@pytest.mark.parametrize("model", [CodecEntry, PydanticCodecEntry])
async def test_automatic_timestamps_hold_what_their_codec_stores(client: dynamoxy.Client, model: Any) -> None:
    await client.create_tables(model)
    entries: Any = client.model(model)

    async def check(entry: Any) -> None:
        raw = await entries.table.get(entry.primary_key(), consistent=True)
        assert raw is not None
        assert raw["sk"] == f"AT#{raw['made']}"
        assert raw["changed_key"] == f"C#{raw['changed']}"
        read = model.from_item(raw)
        assert entry.made.microsecond == entry.changed.microsecond == 0
        assert (entry.made, entry.changed, entry.sk) == (read.made, read.changed, read.sk)

    entry = await entries.create(model(entry_id="e1"))
    await check(entry)
    entry.label = "saved"  # its key is rendered from the time it holds: another one would be another item
    await entries.save(entry)
    await check(entry)
    await check(await entries.update(entry, model.label.set("updated")))
    async with client.batch_writer() as batch:
        await batch.put(entry := model(entry_id="e2"))
    await check(entry)


@pytest.mark.parametrize("stored", ["epoch", "epoch_ms"])
async def test_a_timestamp_with_a_codec_reads_the_numbers_stored_while_the_codec_was_ignored(
    client: dynamoxy.Client, stored: Any
) -> None:
    class Old(Model, table="olds", datetime_format=stored):
        old_id: Attr[str] = partition_key()
        made: Attr[datetime] = dynamoxy.created_at()
        changed: Attr[datetime] = updated_at()

    class New(Model, table="olds", datetime_format=stored):
        old_id: Attr[str] = partition_key()
        made: Attr[Annotated[datetime, dynamoxy.UseCodec(dynamoxy.codecs.DateTimeCodec("iso_z"))]] = (
            dynamoxy.created_at()
        )
        changed: Attr[Second] = updated_at()

    await client.create_tables(Old)
    old = await client.model(Old).create(Old(old_id="o1"))
    news = client.model(New)
    new = await news.get_or_raise(New.old_id.eq("o1"))
    assert (new.made, new.changed) == (old.made, old.changed)
    await news.save(new)
    raw = await news.table.get({"old_id": "o1"})
    assert raw is not None
    assert raw["changed"].endswith("Z")
    assert (await news.get_or_raise(New.old_id.eq("o1"))).made == old.made


async def test_records_count_the_items_of_each_call(client: dynamoxy.Client) -> None:
    table = client.table("counted")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    keys = [{"pk": "a", "sk": sk} for sk in range(3)]
    missing = {"pk": "a", "sk": 9}
    with dynamoxy.collect() as collected:
        await table.batch_write(puts=keys)
        await table.put(keys[0])
        await table.update(keys[0], F("n").add(1))
        await table.get(keys[0])
        await table.get(missing)
        await table.query(F("pk") == "a").all()
        await table.scan().all()
        await table.scan().count()
        await table.batch_get([*keys, missing])
        await client.execute(f'SELECT * FROM "{table.physical_name}" WHERE pk = ?', "a")
        await table.delete(keys[0])
        await table.describe()
        await client.call(
            "batch_write_item",
            "BatchWriteItem",
            request_items={table.physical_name: [("put", keys[0]), ("delete", keys[1])]},
        )
    assert [(record.operation, record.items) for record in collected.records] == [
        ("BatchWriteItem", 3),
        ("PutItem", 1),
        ("UpdateItem", 1),
        ("GetItem", 1),
        ("GetItem", 0),
        ("Query", 3),
        ("Scan", 3),
        ("Scan", 3),
        ("BatchGetItem", 3),
        ("ExecuteStatement", 3),
        ("DeleteItem", 1),
        ("DescribeTable", 0),
        ("BatchWriteItem", 2),
    ]


async def test_records_count_the_items_of_transactions(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    with dynamoxy.collect() as collected:
        async with client.transaction() as tx:
            tx.create(Event(stream="s", seq=1, kind="k"))
            tx.create(Event(stream="s", seq=2, kind="k"))
        await client.transact_get(
            *(dynamoxy.Get(Event, Event.stream.eq("s"), Event.seq.eq(seq)) for seq in (1, 2, 3)),
        )
    assert [(record.operation, record.items) for record in collected.records] == [
        ("TransactWriteItems", 2),
        ("TransactGetItems", 2),
    ]


class Lookup(Model, table="lookups"):
    lookup_id: Attr[str] = partition_key()
    part: Attr[str] = dynamoxy.sort_key()
    email: Attr[str | None] = field(default=None)

    by_email = dynamoxy.GlobalIndex(partition_key=email)


async def test_reads_refuse_an_empty_key_value_before_any_request(client: dynamoxy.Client) -> None:
    await client.create_tables(Lookup)
    lookups = client.model(Lookup)
    fine = (Lookup.lookup_id.eq("1"), Lookup.part.eq("a"))
    await lookups.create(Lookup(lookup_id="1", part="a"))
    for key in ((Lookup.lookup_id.eq(""), Lookup.part.eq("a")), (Lookup.lookup_id.eq("1"), Lookup.part.eq(""))):
        with dynamoxy.collect() as usage:
            for call in (
                lambda key=key: lookups.get(*key),
                lambda key=key: lookups.exists(*key),
                lambda key=key: lookups.batch_get([fine, key]),  # one empty id does not fail the others' request
                lambda key=key: lookups.query(*key).all(),
                lambda key=key: client.transact_get(dynamoxy.Get(Lookup, *key)),
                lambda key=key: lookups.query(key={"lookup_id": key[0].value, "part": key[1].value}).all(),
            ):
                with pytest.raises(dynamoxy.ValidationError, match=r"must not be empty.*\(give it a value\)$"):
                    await call()
        assert usage.calls == 0
    with pytest.raises(dynamoxy.ValidationError, match=r"^Lookup\.email: must not be empty.*\(give it a value\)$"):
        lookups.query(Lookup.email.eq(""), index=Lookup.by_email)


async def test_a_limited_count_reads_what_the_limit_needs(client: dynamoxy.Client) -> None:
    await client.create_tables(Lookup)
    lookups = client.model(Lookup)
    await lookups.batch_put([Lookup(lookup_id="1", part=f"{n:03}", email=f"{n % 10}@x") for n in range(200)])
    partition = lookups.query(Lookup.lookup_id.eq("1"))
    with dynamoxy.collect() as usage:
        assert await partition.limit(3).count() == 3
    assert usage.read_capacity_units == 0.5
    with dynamoxy.collect() as usage:
        assert await partition.filter(Lookup.email == "9@x").limit(3).count() == 3
    assert 1 < usage.calls < 6, "asks for more after pages that the filter left short"
    assert await partition.filter(Lookup.email == "9@x").limit(50).count() == 20
    assert await partition.count() == 200
    assert await lookups.scan().segments(2).limit(3).count() == 3
