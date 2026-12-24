"""Table management and dict-level item operations on every backend."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
import dynamoxy.table
from dynamoxy import Attr, F, GlobalIndex, LocalIndex, Model, Projection, field, partition_key, sort_key, testing, ttl
from dynamoxy.table import definitions_for
from tests.conftest import ClientFactory
from tests.helpers import record_consistent_reads
from tests.models import Customer, Event, Order, User


class SessionV1(Model, table="sessions"):
    session_id: Attr[str] = partition_key()
    user: Attr[str] = field(default="")
    team: Attr[str] = field(default="")
    old_expiry: Attr[datetime | None] = ttl(default=None)

    by_user = GlobalIndex(partition_key=user)


class SessionV2(Model, table="sessions"):
    """The same table, with another key for an index of the same name."""

    session_id: Attr[str] = partition_key()
    user: Attr[str] = field(default="")
    team: Attr[str] = field(default="")

    by_user = GlobalIndex(partition_key=team)


class SessionV3(Model, table="sessions"):
    """The same table, with another TTL attribute."""

    session_id: Attr[str] = partition_key()
    user: Attr[str] = field(default="")
    expires_at: Attr[datetime | None] = ttl(default=None)

    by_user = GlobalIndex(partition_key=user)


async def test_create_describe_list_and_delete(client: dynamoxy.Client) -> None:
    created = await client.create_tables(User, Event, Customer, Order)
    assert created == [client.table_name("users"), client.table_name("events"), client.table_name("app")]
    users = await client.table("users").describe()
    assert (users.status, users.partition_key, users.sort_key) == ("ACTIVE", "user_id", None)
    assert users.billing_mode == "PAY_PER_REQUEST"
    assert {name: index.kind for name, index in users.indexes.items()} == {"by_email": "global", "by_status": "global"}
    assert users.indexes["by_status"].projection == "KEYS_ONLY"
    events = await client.table("events").describe()
    assert events.sort_key == "seq"
    local = events.indexes["by_kind_local"]
    assert (local.kind, local.partition_key, local.sort_key) == ("local", "stream", "kind")
    assert (local.projection, local.projected_attributes) == ("INCLUDE", ("payload",))
    assert (await client.table("events").time_to_live()).attribute == "expires_at"
    assert set(created) <= set(await client.list_tables())
    with pytest.raises(dynamoxy.ResourceInUseError):
        await client.create_tables(User)
    assert await client.create_tables(User, exist_ok=True) == []
    await client.delete_tables(User, Event)
    assert not await client.table("users").exists()
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        await client.table("events").describe()
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        await client.table("events").delete_table()
    await client.delete_tables(User)  # missing tables are fine here


async def test_ensure_tables_adds_what_is_missing(client: dynamoxy.Client) -> None:
    await client.table("users").create(partition_key=("user_id", "S"))
    assert await client.ensure_tables(User, Event) == [client.table_name("users"), client.table_name("events")]
    description = await client.table("users").describe()
    assert sorted(description.indexes) == ["by_email", "by_status"]
    assert all(index.status == "ACTIVE" for index in description.indexes.values())
    assert await client.ensure_tables(User, Event) == [], "nothing left to change"
    await client.table("app").create(partition_key=("pk", "S"))
    with pytest.raises(TypeError, match="a table's key cannot change"):
        await client.ensure_tables(Customer)


async def test_ensure_tables_refuses_indexes_and_ttl_that_differ(client: dynamoxy.Client) -> None:
    await client.create_tables(SessionV1)
    assert await client.ensure_tables(SessionV1) == []
    with pytest.raises(TypeError, match="index 'by_user' with the key"):
        await client.ensure_tables(SessionV2)
    with pytest.raises(TypeError, match="Time to Live on 'old_expiry', the models expect 'expires_at'"):
        await client.ensure_tables(SessionV3)


class ThingKeysOnly(Model, table="things"):
    pk: Attr[str] = partition_key()
    kind: Attr[str] = field(default="")
    name: Attr[str] = field(default="")

    by_kind = GlobalIndex(partition_key=kind, projection=Projection.keys_only())


class ThingName(Model, table="things"):
    """The same table; the index projects ``name``."""

    pk: Attr[str] = partition_key()
    kind: Attr[str] = field(default="")
    name: Attr[str] = field(default="")

    by_kind = GlobalIndex(partition_key=kind, projection=Projection.include("name"))


class ThingAll(Model, table="things"):
    """The same table; the index projects every attribute, and the models add another index and TTL."""

    pk: Attr[str] = partition_key()
    kind: Attr[str] = field(default="")
    name: Attr[str] = field(default="")
    expires_at: Attr[datetime | None] = ttl(default=None)

    by_kind = GlobalIndex(partition_key=kind)
    by_name = GlobalIndex(partition_key=name)


async def test_ensure_tables_refuses_indexes_that_project_less(client: dynamoxy.Client) -> None:
    await client.create_tables(ThingKeysOnly)
    with pytest.raises(
        TypeError,
        match=r"global index 'by_kind' with the projection KEYS_ONLY, the models expect ALL: the index lacks "
        r"every attribute but the keys.*give the new index another name",
    ):
        await client.ensure_tables(ThingAll)
    with pytest.raises(TypeError, match=r"projection KEYS_ONLY, the models expect INCLUDE \(name\): .* lacks 'name'"):
        await client.ensure_tables(ThingName)
    description = await client.table("things").describe()
    assert sorted(description.indexes) == ["by_kind"], "nothing changed before the refusal"
    assert not (await client.table("things").time_to_live()).enabled
    await client.table("things").delete_table()

    await client.create_tables(ThingName)
    with pytest.raises(TypeError, match=r"projection INCLUDE \(name\), the models expect ALL: .* every attribute it"):
        await client.ensure_tables(ThingAll)
    assert await client.ensure_tables(ThingName, ThingKeysOnly) == [], "an index may hold more than the models read"
    await client.table("things").delete_table()

    await client.create_tables(ThingAll)
    assert await client.ensure_tables(ThingKeysOnly, ThingName) == []
    assert await client.ensure_tables(ThingAll) == []


class Ticket(Model, table="tickets", entity="Ticket"):
    pk: Attr[str] = partition_key()
    queue: Attr[str] = field(default="")

    by_queue = GlobalIndex(partition_key=queue, projection=Projection.keys_only())


async def test_ensure_tables_refuses_indexes_without_the_entity_type(client: dynamoxy.Client) -> None:
    # Created before the models had an entity type: the index does not hold '_type', which model
    # queries filter on.
    index = dynamoxy.IndexDefinition(
        name="by_queue", kind="global", partition_key=("queue", "S"), projection=Projection.keys_only()
    )
    await client.table("tickets").create(partition_key=("pk", "S"), indexes=[index])
    with pytest.raises(TypeError, match=r"KEYS_ONLY, the models expect INCLUDE \(_type\): the index lacks '_type'"):
        await client.ensure_tables(Ticket)


class LogNarrow(Model, table="logs"):
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    level: Attr[str] = field(default="")
    message: Attr[str] = field(default="")

    by_level = LocalIndex(sort_key=level, projection=Projection.include("level", "seq"))


class LogWide(Model, table="logs"):
    """The same table; the local index projects every attribute."""

    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    level: Attr[str] = field(default="")
    message: Attr[str] = field(default="")

    by_level = LocalIndex(sort_key=level)


async def test_ensure_tables_refuses_local_indexes_that_project_less(client: dynamoxy.Client) -> None:
    await client.create_tables(LogNarrow)
    assert await client.ensure_tables(LogNarrow) == [], "keys in an INCLUDE projection are always held"
    with pytest.raises(TypeError, match=r"local index 'by_level' .*\(create a new table and migrate\)"):
        await client.ensure_tables(LogWide)


class Reading(Model, table="readings"):
    sensor: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    station: Attr[str] = field(default="")

    by_station = GlobalIndex(partition_key=station, sort_key=seq)


async def test_ensure_tables_refuses_keys_of_other_types(client: dynamoxy.Client) -> None:
    await client.table("readings").create(partition_key=("sensor", "N"), sort_key=("seq", "S"))
    with pytest.raises(
        TypeError, match=r"has the key sensor \(N\), seq \(S\), the models expect sensor \(S\), seq \(N\)"
    ):
        await client.ensure_tables(Reading)
    await client.table("readings").delete_table()
    await client.table("readings").create(partition_key=("sensor", "S"), sort_key=("seq", "N"))
    index = dynamoxy.IndexDefinition(
        name="by_station", kind="global", partition_key=("station", "N"), sort_key=("seq", "N")
    )
    await client.table("readings").add_index(index)
    with pytest.raises(TypeError, match=r"index 'by_station' with the key station \(N\), seq \(N\), the models expect"):
        await client.ensure_tables(Reading)


@pytest.mark.parametrize("call", ["create_tables", "ensure_tables"])
async def test_tables_created_by_another_writer_meanwhile_are_existing_tables(
    client: dynamoxy.Client, call: str
) -> None:
    # Another replica creates the table between the existence check and CreateTable.
    async def race(request: dynamoxy.Request, call_next: Any) -> Any:
        try:
            return await call_next(request)
        except dynamoxy.ResourceNotFoundError:
            if request.operation == "DescribeTable":
                remove()
                await client.create_tables(Event)
            raise

    remove = client.use(race)
    if call == "create_tables":
        assert await client.create_tables(Event, exist_ok=True) == []
        with pytest.raises(dynamoxy.ResourceInUseError):
            await client.create_tables(Event)
    else:
        assert await client.ensure_tables(Event) == []
    description = await client.table("events").describe()
    assert description.status == "ACTIVE"


async def test_create_tables_with_exist_ok_enables_the_ttl_a_cancelled_one_left_off(
    client: dynamoxy.Client,
) -> None:
    # Cancelled after CreateTable answered, before Time to Live was enabled (#343).
    async def cancel_after_create(request: dynamoxy.Request, call_next: Any) -> Any:
        response = await call_next(request)
        if request.operation == "CreateTable":
            remove()
            asyncio.current_task().cancel()  # type: ignore[union-attr]
            await asyncio.sleep(0)
        return response

    remove = client.use(cancel_after_create)
    with pytest.raises(asyncio.CancelledError):
        await client.create_tables(Event)
    table = client.table("events")
    await table.wait_until_active()
    assert not (await table.time_to_live()).enabled
    assert await client.create_tables(Event, exist_ok=True) == []
    ttl = await table.time_to_live()
    assert (ttl.enabled, ttl.attribute) == (True, "expires_at")
    assert await client.create_tables(Event, exist_ok=True) == [], "a no-op once enabled"


@pytest.mark.parametrize("call", ["create_tables", "ensure_tables", "enable_time_to_live"])
async def test_time_to_live_enabled_by_another_writer_meanwhile_is_enabled(
    client_factory: ClientFactory, call: str
) -> None:
    # Two replicas run ensure_tables() at the same time: the other one enables Time to Live
    # after this one described it and before its UpdateTimeToLive, which DynamoDB then refuses.
    client = client_factory()
    other = client_factory(store=client.store) if client.store is not None else client_factory()  # the same tables
    table = client.table("events")
    if call != "create_tables":
        (definition,) = definitions_for([Event])
        await table.create_from(dataclasses.replace(definition, ttl_attribute=None))

    async def race(request: dynamoxy.Request, call_next: Any) -> Any:
        if request.operation == "UpdateTimeToLive":
            remove()
            await other.table("events").enable_time_to_live("expires_at")
        return await call_next(request)

    remove = client.use(race)
    if call == "create_tables":
        assert await client.create_tables(Event) == [table.physical_name]
    elif call == "ensure_tables":
        assert await client.ensure_tables(Event) == [table.physical_name]
    else:
        assert (await table.enable_time_to_live("expires_at")).attribute == "expires_at"
    ttl = await table.time_to_live()
    assert (ttl.enabled, ttl.attribute) == (True, "expires_at")


async def test_time_to_live_disabled_by_another_writer_meanwhile_is_disabled() -> None:
    # Memory backend only: DynamoDB allows one change of a table's Time to Live an hour, which
    # only the in-memory clock gets past in a test.
    client = testing.memory_client()
    other = testing.memory_client(store=client.store)
    await client.create_tables(Event)
    table = client.table("events")
    testing.advance_time(client, timedelta(hours=2))

    async def race(request: dynamoxy.Request, call_next: Any) -> Any:
        if request.operation == "UpdateTimeToLive":
            remove()
            await other.table("events").disable_time_to_live()
        return await call_next(request)

    remove = client.use(race)
    assert not (await table.disable_time_to_live()).enabled
    assert not (await table.time_to_live()).enabled


@pytest.mark.parametrize("other_waits", [True, False])
async def test_indexes_added_by_another_writer_meanwhile_are_existing_indexes(
    client_factory: ClientFactory, other_waits: bool
) -> None:
    # Two replicas run ensure_tables() at the same time: the other one adds the missing index
    # after this one described the table and before its UpdateTable, which DynamoDB then refuses
    # (the index exists, or another is being created).
    client = client_factory()
    other = client_factory(store=client.store) if client.store is not None else client_factory()  # the same tables
    table = client.table("events")
    (definition,) = definitions_for([Event])
    missing = [index for index in definition.indexes if index.kind == "global"]
    assert missing
    await table.create_from(
        dataclasses.replace(definition, indexes=tuple(i for i in definition.indexes if i not in missing))
    )

    async def race(request: dynamoxy.Request, call_next: Any) -> Any:
        if request.operation == "UpdateTable":
            remove()
            await other.table("events").add_index(missing[0], wait=other_waits)
        return await call_next(request)

    remove = client.use(race)
    assert await client.ensure_tables(Event) == [table.physical_name]
    description = await table.describe()
    assert description.active
    assert {index.name for index in missing} <= set(description.indexes)


async def test_indexes_can_be_added_and_removed(client: dynamoxy.Client) -> None:
    table = client.table("plain")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    await table.put({"pk": "a", "sk": 1, "kind": "x"})
    await table.put({"pk": "b", "sk": 2, "kind": "x"})
    index = dynamoxy.IndexDefinition(name="by_kind", kind="global", partition_key=("kind", "S"), sort_key=("sk", "N"))
    description = await table.add_index(index)
    assert description.indexes["by_kind"].status == "ACTIVE"
    rows = await table.query(F("kind") == "x", index="by_kind").all()
    assert [row["pk"] for row in rows] == ["a", "b"], "new indexes are backfilled"
    description = await table.delete_index("by_kind")
    assert "by_kind" not in description.indexes
    with pytest.raises(ValueError, match="only global"):
        await table.add_index(dynamoxy.IndexDefinition(name="l", kind="local", partition_key=("pk", "S")))


async def test_time_to_live(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    table = client.table("events")
    ttl = await table.time_to_live()
    assert ttl.enabled
    assert ttl.attribute == "expires_at"
    assert await table.enable_time_to_live("expires_at") == ttl, "enabling it again is a no-op"
    with pytest.raises(dynamoxy.ValidationError, match="disable it before"):
        await table.enable_time_to_live("other")
    # DynamoDB allows one change of a table's Time to Live an hour: creating the table enabled it.
    with pytest.raises(dynamoxy.ValidationError, match="changed less than an hour ago") as refused:
        await table.disable_time_to_live()
    assert refused.value.code == "ValidationException"
    assert "modified multiple times within a fixed interval" in str(refused.value.__cause__)
    assert (await table.time_to_live()).enabled
    plain = client.table("plain")
    await plain.create(partition_key=("pk", "S"))
    assert not (await plain.disable_time_to_live()).enabled, "a no-op when disabled"
    assert (await plain.enable_time_to_live("expires_at")).enabled


async def test_tags(client: dynamoxy.Client) -> None:
    await client.create_tables(User, tags={"team": "core", "env": "test"})
    table = client.table("users")
    assert await table.tags() == {"team": "core", "env": "test"}
    await table.tag({"env": "prod", "cost": "42"})
    await table.untag("team")
    assert await table.tags() == {"env": "prod", "cost": "42"}


async def test_settings(client: dynamoxy.Client) -> None:
    await client.create_tables(Event, billing=dynamoxy.Billing.provisioned(5, 5))
    table = client.table("events")
    description = await table.describe()
    assert (description.billing_mode, description.read_capacity, description.write_capacity) == ("PROVISIONED", 5, 5)
    description = await table.update_settings(billing=dynamoxy.Billing.on_demand(), stream="NEW_AND_OLD_IMAGES")
    assert description.billing_mode == "PAY_PER_REQUEST"
    assert description.stream_view_type == "NEW_AND_OLD_IMAGES"
    assert description.stream_arn
    description = await table.update_settings(deletion_protection=True)
    assert description.deletion_protection
    with pytest.raises(dynamoxy.ValidationError, match=r"deletion protection|protected against deletion"):
        await table.delete_table()
    await table.update_settings(deletion_protection=False, stream=False)
    await table.delete_table()


async def test_backups_and_restores(client: dynamoxy.Client, target: str) -> None:
    if target == "localstack":
        pytest.skip("LocalStack's free edition has no backups (UnknownOperationException)")
    await client.create_tables(Event)
    table = client.table("events")
    await table.put({"stream": "s", "seq": 1, "kind": "before"})
    backup = await table.create_backup("nightly")
    assert backup.name == "nightly"
    assert backup.arn
    assert [listed.arn for listed in await table.backups()] == [backup.arn]
    await table.put({"stream": "s", "seq": 2, "kind": "after"})
    restored = client.table("events-restored")
    await restored.restore_backup(backup.arn)
    assert [row["kind"] for row in await restored.scan().all()] == ["before"]
    with pytest.raises(dynamoxy.DynamoxyError):
        await restored.restore_backup(backup.arn)
    await table.delete_backup(backup.arn)
    assert await table.backups() == []


async def test_restores_and_changes_of_a_table_are_waited_for_longer_than_a_new_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """They ended after 300 seconds with a retryable error, while DynamoDB went on (506 s for an index of one item)."""
    waits: list[Any] = []
    wait_until_active = dynamoxy.table.Table.wait_until_active

    async def wait(table: dynamoxy.table.Table, *, timeout: float = 300.0) -> dynamoxy.TableDescription:
        waits.append((table.name, timeout))
        return await wait_until_active(table, timeout=timeout)

    async with testing.memory_client(tables=(Event,)) as client:
        table = client.table("events")
        backup = await table.create_backup("nightly")
        await table.enable_point_in_time_recovery()
        monkeypatch.setattr(dynamoxy.table.Table, "wait_until_active", wait)
        await client.table("copy-1").restore_backup(backup.arn)
        await table.restore_to("copy-2")
        await client.table("copy-3").restore_backup(backup.arn, timeout=timedelta(hours=5))
        assert waits == [("copy-1", 3600.0), ("copy-2", 3600.0), ("copy-3", 18000.0)]
        waits.clear()
        by_note = dynamoxy.IndexDefinition(name="by_note", kind="global", partition_key=("note", "S"))
        await table.add_index(by_note)
        await table.delete_index("by_note")
        await table.update_settings(deletion_protection=False)
        await client.create_tables(Visit)
        assert waits == [*[("events", 3600.0)] * 3, ("visits", 300.0)]
        # A wait that ends leaves the restore alone: the same table becomes active.
        for name, restore in (
            ("copy-4", client.table("copy-4").restore_backup(backup.arn, timeout=0)),
            ("copy-5", table.restore_to("copy-5", timeout=0)),
        ):
            with pytest.raises(dynamoxy.TransportError, match=f"{name} did not become ACTIVE within 0 seconds"):
                await restore
            assert (await client.table(name).wait_until_active()).status == "ACTIVE"
        for restore in (
            client.table("copy-6").restore_backup(backup.arn, timeout=-1),
            table.restore_to("c6", timeout=-1),
        ):
            with pytest.raises(ValueError, match="timeout"):
                await restore
        assert "copy-6" not in await client.list_tables(), "checked before anything is sent"


async def test_point_in_time_recovery(client: dynamoxy.Client, backend: str, target: str) -> None:
    if target == "localstack":
        pytest.skip("LocalStack's free edition has no point-in-time restores (UnknownOperationException)")
    await client.create_tables(Event)
    table = client.table("events")
    assert not (await table.continuous_backups()).point_in_time_recovery
    await table.put({"stream": "s", "seq": 1, "kind": "before"})
    state = await table.enable_point_in_time_recovery(recovery_period_days=7)
    assert state.point_in_time_recovery
    assert state.recovery_period_days == 7
    assert state.earliest_restorable is not None
    # The latest restorable time is five minutes behind (and not before the earliest).
    assert state.latest_restorable == state.earliest_restorable
    await table.put({"stream": "s", "seq": 2, "kind": "after"})
    await table.restore_to("events-copy")
    restored = await client.table("events-copy").scan().all()
    assert [item["kind"] for item in restored] == ["before"], "not the writes of the last five minutes"
    # In the first minutes both times are when it was enabled, and DynamoDB restores to any time up
    # to now (measured in eu-north-1 on 2026-12-23, round 4, pitr-now).
    await table.restore_to("events-now", at=datetime.now(UTC))
    with pytest.raises(ValueError, match="with a time zone"):
        await table.restore_to("events-naive", at=datetime.now())
    if backend == "memory":  # MiniStack restores to later times too
        with pytest.raises(dynamoxy.BackupError, match="must be within EarliestRestorableDateTime"):
            await table.restore_to("events-later", at=datetime.now(UTC) + timedelta(hours=1))
    assert not (await table.disable_point_in_time_recovery()).point_in_time_recovery


async def test_dict_level_items(client: dynamoxy.Client) -> None:
    table = client.table("plain")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    assert await table.put({"pk": "a", "sk": 1, "n": 1}, return_old=True) is None
    old = await table.put({"pk": "a", "sk": 1, "n": 2}, return_old=True)
    assert old == {"pk": "a", "sk": 1, "n": 1}
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await table.put({"pk": "a", "sk": 1}, condition=F("pk").not_exists())
    assert caught.value.item == {"pk": "a", "sk": 1, "n": 2}
    assert await table.update({"pk": "a", "sk": 1}, F("n").add(3)) == {"pk": "a", "sk": 1, "n": 5}
    assert await table.update({"pk": "a", "sk": 1}, F("n").set(F("n") - 1), return_values="UPDATED_OLD") == {"n": 5}
    assert await table.get({"pk": "a", "sk": 1}, projection=["n"], consistent=True) == {"n": 4}
    await table.batch_write(puts=[{"pk": "b", "sk": index} for index in range(30)], deletes=[{"pk": "a", "sk": 1}])
    keys = [{"pk": "b", "sk": index} for index in range(30)] + [{"pk": "missing", "sk": 0}]
    assert len(await table.batch_get(keys)) == 30
    page = await table.query(F("pk") == "b", F("sk").between(10, 19)).limit(4).page()
    assert [row["sk"] for row in page.items] == [10, 11, 12, 13]
    assert page.cursor is not None
    assert await table.delete({"pk": "b", "sk": 0}, return_old=True) == {"pk": "b", "sk": 0}
    assert await table.delete({"pk": "b", "sk": 0}, return_old=True) is None
    assert await table.query(F("pk") == "b").count() == 29
    with pytest.raises(ValueError, match="needs a key condition"):
        table.query()


async def test_a_batch_write_refuses_two_writes_of_one_key(client: dynamoxy.Client) -> None:
    """Also when they are in different requests, which DynamoDB would make in no set order."""
    table = client.table("plain")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    rows = [{"pk": "secret", "sk": number, "n": 1} for number in range(30)]
    with dynamoxy.collect() as calls, pytest.raises(dynamoxy.ValidationError) as caught:
        await table.batch_write(puts=[*rows, {"pk": "secret", "sk": Decimal("2.0"), "n": 2}])
    assert "puts[30] has the same key as puts[2]" in str(caught.value)
    assert "secret" not in str(caught.value)
    assert [record.operation for record in calls.records] == ["DescribeTable"], "no write was sent"
    with dynamoxy.collect() as calls, pytest.raises(dynamoxy.ValidationError, match=r"deletes\[1\] .* as puts\[4\]"):
        await table.batch_write(puts=rows, deletes=[{"pk": "other", "sk": 4}, {"pk": "secret", "sk": 4}])
    assert [record.operation for record in calls.records if record.operation != "DescribeTable"] == []
    with pytest.raises(dynamoxy.UnprocessedItemsError) as refused:  # one request: DynamoDB refuses it
        await table.batch_write(puts=[rows[0], rows[0]])
    assert isinstance(refused.value.error, dynamoxy.ValidationError)
    assert await table.scan(consistent=True).all() == []
    await table.batch_write(puts=rows)
    assert len(await table.scan(consistent=True).all()) == 30


async def test_a_batch_write_asks_again_for_the_key_of_a_table_that_was_made_again(client: dynamoxy.Client) -> None:
    table = client.table("plain")
    await table.create(partition_key=("pk", "S"))
    await table.batch_write(puts=[{"pk": str(number)} for number in range(26)])
    await table.delete_table()
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    await table.batch_write(puts=[{"pk": "a", "sk": number} for number in range(26)])
    assert len(await table.scan(consistent=True).all()) == 26


async def test_a_batch_write_needs_no_permission_to_describe_the_table() -> None:
    async with dynamoxy.testing.memory_client() as client:
        table = client.table("plain")
        await table.create(partition_key=("pk", "S"))
        denied = dynamoxy.testing.inject_fault(client, operation="DescribeTable", error="access_denied", times=None)
        for _ in range(2):
            await table.batch_write(puts=[{"pk": str(number)} for number in range(26)])
        assert denied.triggered == 1, "asked once"
        assert len(await table.scan(consistent=True).all()) == 26


async def test_an_expired_token_does_not_end_the_check_of_batch_writes() -> None:
    async with testing.memory_client() as client:
        table = client.table("plain")
        await table.create(partition_key=("pk", "S"))
        rows = [{"pk": str(number)} for number in range(30)]
        testing.inject_fault(client, operation="DescribeTable", error="ExpiredTokenException")
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await table.batch_write(puts=rows)
        assert isinstance(caught.value.error, dynamoxy.AccessDeniedError)
        with pytest.raises(dynamoxy.ValidationError, match="has the same key as"):
            await table.batch_write(puts=[*rows, rows[0]])


async def test_a_large_batch_write_to_a_missing_table_or_with_an_invalid_key_fails_as_a_small_one(
    client: dynamoxy.Client,
) -> None:
    missing = client.table("missing")
    for count in (1, 30):
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await missing.batch_write(puts=[{"pk": str(number)} for number in range(count)])
        assert isinstance(caught.value.error, dynamoxy.ResourceNotFoundError)
        assert len(caught.value.unprocessed) == count
    table = client.table("plain")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
    for count in (1, 30):
        with pytest.raises(dynamoxy.ValidationError, match="NaN"):
            await table.batch_write(
                puts=[{"pk": "a", "sk": number} for number in range(count)], deletes=[{"pk": "a", "sk": float("nan")}]
            )


async def test_a_batch_write_whose_key_lookup_fails_reports_every_write_as_unprocessed() -> None:
    async with dynamoxy.testing.memory_client(retry=dynamoxy.RetryPolicy.none()) as client:
        table = client.table("plain")
        await table.create(partition_key=("pk", "S"))
        rows = [{"pk": str(number)} for number in range(30)]
        dynamoxy.testing.inject_fault(client, operation="DescribeTable", error="throttling")
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await table.batch_write(puts=rows, deletes=[{"pk": "old"}])
        assert caught.value.unprocessed == [*(("put", row) for row in rows), ("delete", {"pk": "old"})]
        assert isinstance(caught.value.error, dynamoxy.ThrottlingError)
        assert (caught.value.retryable, caught.value.requests) == (True, 1)
        assert await table.scan(consistent=True).all() == []
        await table.batch_write(puts=rows)

        batch = client.batch_writer()
        await client.table("other").create(partition_key=("pk", "S"))
        for row in rows:
            await batch.put_item("other", row)
        dynamoxy.testing.inject_fault(client, operation="DescribeTable", error="throttling")
        with pytest.raises(dynamoxy.ThrottlingError):
            await batch.flush()
        assert len(batch) == 30, "nothing was sent, and every write is still queued"
        await batch.flush()
        assert len(await client.table("other").scan(consistent=True).all()) == 30


async def test_dict_level_consistent_reads(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    table = client.table("events")
    await table.put({"stream": "s", "seq": 1, "kind": "k"})
    sent = record_consistent_reads(client)
    assert len(await table.query(F("stream") == "s", consistent=True).all()) == 1
    assert len(await table.query(F("stream") == "s", index="by_kind_local", consistent=True).all()) == 1
    assert len(await table.scan(consistent=True).all()) == 1
    assert len(await table.query(F("stream") == "s").all()) == 1
    assert sent == [("Query", True), ("Query", True), ("Scan", True), ("Query", False)]
    # Tables do not know their indexes: DynamoDB refuses consistent reads of a global one.
    with pytest.raises(dynamoxy.ValidationError, match="Consistent reads are not supported on global secondary"):
        await table.query(F("kind") == "k", index="by_kind", consistent=True).all()
    with pytest.raises(dynamoxy.ValidationError, match="Consistent reads are not supported on global secondary"):
        await table.scan(index="by_kind", consistent=True).all()


async def test_writes_return_item_collection_metrics(client: dynamoxy.Client, target: str) -> None:
    # Tables with a local index have item collections; Event has one (by_kind_local).
    if target == "localstack":
        pytest.skip("LocalStack (DynamoDB Local) returns no item collection metrics")
    await client.create_tables(Event)
    name = client.table_name("events")

    def collections(metrics: list[dict[str, Any]]) -> list[Any]:
        """The keys of item collection metrics, whose size estimates are whole gigabytes."""
        assert all(entry["size_estimate_range_gb"] == [0.0, 1.0] for entry in metrics), metrics
        return [entry["item_collection_key"] for entry in metrics]

    put = await client.call(
        "put_item",
        "PutItem",
        table=name,
        table_name=name,
        item={"stream": "s", "seq": 1, "kind": "k"},
        return_item_collection_metrics=True,
    )
    assert collections([put["item_collection_metrics"]]) == [{"stream": "s"}]
    writes = [("put", {"stream": "t", "seq": 1, "kind": "k"}), ("delete", {"stream": "s", "seq": 1})]
    batch = await client.call(
        "batch_write_item", "BatchWriteItem", request_items={name: writes}, return_item_collection_metrics=True
    )
    transaction = await client.call(
        "transact_write_items",
        "TransactWriteItems",
        transact_items=[{"kind": "put", "table_name": name, "item": {"stream": "u", "seq": 1, "kind": "k"}}],
        return_item_collection_metrics=True,
    )
    unasked = await client.call("batch_write_item", "BatchWriteItem", request_items={name: writes[:1]})
    assert unasked["item_collection_metrics"] == {}
    assert {table: collections(metrics) for table, metrics in batch["item_collection_metrics"].items()} == {
        name: [{"stream": "t"}, {"stream": "s"}]
    }
    assert {table: collections(metrics) for table, metrics in transaction["item_collection_metrics"].items()} == {
        name: [{"stream": "u"}]
    }
    # A delete touches the collection its key names, also when there is no such item, and a collection that several
    # writes touch is reported once.
    deleted = await client.call(
        "delete_item",
        "DeleteItem",
        table=name,
        table_name=name,
        key={"stream": "none", "seq": 1},
        return_item_collection_metrics=True,
    )
    assert collections([deleted["item_collection_metrics"]]) == [{"stream": "none"}]
    batch = await client.call(
        "batch_write_item",
        "BatchWriteItem",
        request_items={name: [("delete", {"stream": "s", "seq": 8}), ("delete", {"stream": "s", "seq": 9})]},
        return_item_collection_metrics=True,
    )
    assert collections(batch["item_collection_metrics"][name]) == [{"stream": "s"}]


class Visit(Model, table="visits"):
    visit_id: Attr[str] = partition_key()
    user: Attr[str] = field(default="")
    page: Attr[str] = field(default="")
    expires_at: Attr[datetime | None] = ttl(default=None)

    by_user = GlobalIndex(partition_key=user)
    by_page = GlobalIndex(partition_key=page)


def record_operations(client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The operations of the client's calls, and ``wait`` where a table waiter ran."""
    operations: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        operations.append(request.operation)
        return await call_next(request)

    client.use(record)
    wait_until_active = dynamoxy.table.Table.wait_until_active

    async def recorded_wait(table: dynamoxy.table.Table, **options: Any) -> dynamoxy.TableDescription:
        operations.append("wait")
        return await wait_until_active(table, **options)

    monkeypatch.setattr(dynamoxy.table.Table, "wait_until_active", recorded_wait)
    return operations


async def test_steps_without_waiting_wait_for_the_step_before(
    client: dynamoxy.Client, client_factory: ClientFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    # DynamoDB changes a table one step at a time, and Time to Live needs an active table: with
    # wait=False, the second index was added while the first was being created, and Time to Live
    # enabled on a table that was still being created.
    operations = record_operations(client, monkeypatch)
    await client.ensure_tables(Visit, wait=False)
    assert operations == ["DescribeTable", "CreateTable", "wait", "DescribeTimeToLive", "UpdateTimeToLive"]
    # A table with the key alone (under another name: LocalStack keeps the Time to Live of a
    # table deleted and created again, which DynamoDB does not; docs/parity, round 3).
    again = client_factory(table_prefix=client.table_name("again-"))
    await again.table("visits").create(partition_key=("visit_id", "S"))
    operations = record_operations(again, monkeypatch)
    await again.ensure_tables(Visit, wait=False)
    changes = [operation for operation in operations if operation in ("wait", "UpdateTable", "UpdateTimeToLive")]
    assert changes == ["UpdateTimeToLive", "UpdateTable", "wait", "UpdateTable"], "the last step is not waited for"
    assert await again.ensure_tables(Visit, wait=False) == []


async def test_switching_to_provisioned_billing_gives_global_indexes_capacity(client: dynamoxy.Client) -> None:
    await client.create_tables(Visit)
    table = client.table("visits")
    sent: list[dict[str, Any]] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "UpdateTable":
            sent.append(dict(request.params))
        return await call_next(request)

    client.use(record)
    description = await table.update_settings(billing=dynamoxy.Billing.provisioned(10, 5))
    assert (description.billing_mode, description.read_capacity, description.write_capacity) == ("PROVISIONED", 10, 5)
    updates = sorted(sent[0]["global_secondary_index_updates"], key=lambda update: update["update"]["index_name"])
    assert updates == [
        {"update": {"index_name": name, "provisioned_throughput": (10, 5)}} for name in ("by_page", "by_user")
    ]
    await table.update_settings(billing=dynamoxy.Billing.provisioned(20, 5))  # already provisioned: the table only
    assert "global_secondary_index_updates" not in sent[1]


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("table", ["wait", "UpdateTimeToLive", "UpdateTable", "wait", "UpdateTable"]),
        ("index", ["UpdateTimeToLive", "wait", "UpdateTable", "wait", "UpdateTable"]),
    ],
)
async def test_steps_wait_for_a_change_an_earlier_call_left_in_progress(
    client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch, change: str, expected: list[str]
) -> None:
    # A rerun after a waiter gave up: the table is still being updated, or an index it added is
    # still backfilling (the table is active then, so Time to Live does not wait for it).
    await client.table("visits").create(partition_key=("visit_id", "S"))
    operations = record_operations(client, monkeypatch)
    describe = dynamoxy.table.Table.describe
    calls = 0

    async def still_updating(table: dynamoxy.table.Table) -> dynamoxy.TableDescription:
        nonlocal calls
        calls += 1
        description = await describe(table)
        if calls != 2:  # the description sync_with starts from (exists() reads the first)
            return description
        if change == "table":
            return dataclasses.replace(description, status="UPDATING")
        backfilling = dynamoxy.IndexDescription("old", "global", "o", None, "ALL", status="CREATING", backfilling=True)
        return dataclasses.replace(description, indexes={**description.indexes, "old": backfilling})

    monkeypatch.setattr(dynamoxy.table.Table, "describe", still_updating)
    await client.ensure_tables(Visit, wait=False)
    changes = [operation for operation in operations if operation in ("wait", "UpdateTable", "UpdateTimeToLive")]
    assert changes == expected


async def test_indexes_added_to_a_provisioned_table_get_its_capacity(client: dynamoxy.Client) -> None:
    table = client.table("capacity")
    await table.create(partition_key=("pk", "S"), billing=dynamoxy.Billing.provisioned(3, 2))
    sent: list[dict[str, Any]] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "UpdateTable":
            sent.append(dict(request.params))
        return await call_next(request)

    client.use(record)
    description = await table.add_index(dynamoxy.IndexDefinition("by_owner", "global", ("owner", "S")))
    assert description.indexes["by_owner"].status == "ACTIVE"
    [created] = sent[0]["global_secondary_index_updates"]
    assert created["create"]["provisioned_throughput"] == (3, 2), "DynamoDB refuses an index without capacity there"
    own = dynamoxy.IndexDefinition("by_kind", "global", ("kind", "S"), throughput=dynamoxy.Throughput(4, 1))
    await table.add_index(own)
    [created] = sent[1]["global_secondary_index_updates"]
    assert created["create"]["provisioned_throughput"] == (4, 1), "its own capacity"


async def test_tables_being_created_refuse_changes(client: dynamoxy.Client, backend: str) -> None:
    # DynamoDB refuses to change a table it is still creating (measured, docs/parity); in the
    # in-memory backend a table or index being created is CREATING in the first DescribeTable after
    # it (add_index() makes one) and ACTIVE in the next. MiniStack and LocalStack make tables
    # active at once.
    table = client.table("creating")
    await table.create(partition_key=("pk", "S"), wait=False)
    if backend == "memory":
        # enable_time_to_live() describes Time to Live first, which DynamoDB refuses then (an
        # UpdateTimeToLive would be ResourceNotFoundError).
        with pytest.raises(dynamoxy.ValidationError, match="Cannot describe time to live while table is in CREATING"):
            await table.enable_time_to_live("expires")
        with pytest.raises(dynamoxy.ResourceInUseError, match="Table is being created"):
            await table.add_index(dynamoxy.IndexDefinition("by_owner", "global", ("owner", "S")))
    await table.wait_until_active()
    await table.enable_time_to_live("expires")
    await table.add_index(dynamoxy.IndexDefinition("by_owner", "global", ("owner", "S")), wait=False)
    if backend == "memory":  # MiniStack creates the index at once
        with pytest.raises(dynamoxy.LimitExceededError, match="Only 1 online index"):
            await table.add_index(dynamoxy.IndexDefinition("by_name", "global", ("name", "S")))
    await table.wait_until_active()
    await table.add_index(dynamoxy.IndexDefinition("by_name", "global", ("name", "S")))


async def test_sync_with_waits_for_a_table_being_created(client: dynamoxy.Client) -> None:
    # Another process created the table and did not wait: sync_with() (ensure_tables) waits for it
    # before it describes its Time to Live, which DynamoDB refuses while the table is being
    # created (measured, docs/parity).
    table = client.table("visits")
    await table.create(partition_key=("visit_id", "S"), wait=False)
    [definition] = dynamoxy.table.definitions_for([Visit])
    assert await table.sync_with(definition)
    assert (await table.time_to_live()).attribute == "expires_at"


async def test_a_table_is_deleted_after_the_change_in_progress(
    client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # DynamoDB refuses to delete a table while it is being created, or while an index is being
    # created (MiniStack 1.6 for two seconds, DynamoDB for the minutes of the backfill).
    table = client.table("visits")
    await table.create(partition_key=("visit_id", "S"), wait=False)
    await table.delete_table()
    assert not await table.exists()
    await table.create(partition_key=("visit_id", "S"))
    await table.add_index(dynamoxy.IndexDefinition("by_page", "global", ("page", "S")), wait=False)
    operations = record_operations(client, monkeypatch)
    await table.delete_table(wait=False)
    assert operations[:4] == ["DeleteTable", "DescribeTable", "wait", "DeleteTable"]
    await table.wait_until_deleted()
    await client.ensure_tables(Visit, wait=False)  # the last index is not waited for
    await client.delete_tables(Visit)
    assert not await client.table("visits").exists()


@pytest.mark.parametrize("error", ["AccessDeniedException", "ValidationException"])
async def test_create_tables_with_exist_ok_warns_when_it_cannot_enable_the_ttl(
    error: str, caplog: pytest.LogCaptureFixture
) -> None:
    # A role without UpdateTimeToLive, or a TTL changed within the hour, never fails the startup.
    client = testing.memory_client()
    table = client.table("events")
    definition = next(iter(dynamoxy.table.definitions_for((Event,))))
    await table.create_from(dataclasses.replace(definition, ttl_attribute=None))
    testing.inject_fault(client, operation="UpdateTimeToLive", error=error)
    with caplog.at_level(logging.WARNING, logger="dynamoxy"):
        assert await client.create_tables(Event, exist_ok=True) == []
    assert not (await table.time_to_live()).enabled
    assert any("left Time to Live of events off" in record.getMessage() for record in caplog.records)
    assert await client.create_tables(Event, exist_ok=True) == []
    assert (await table.time_to_live()).enabled, "enabled once it can be"


class Measure(Model, table="measures"):
    measure_id: Attr[str] = partition_key()
    place: Attr[str] = field(default="")

    by_place = GlobalIndex(partition_key=place, throughput=dynamoxy.Throughput(4, 2))


class Forecast(Model, table="measures"):
    measure_id: Attr[str] = partition_key()
    place: Attr[str] = field(default="")

    by_place = GlobalIndex(partition_key=place)


class Scaled(Model, table="measures"):
    measure_id: Attr[str] = partition_key()
    place: Attr[str] = field(default="")

    by_place = GlobalIndex(partition_key=place, throughput=dynamoxy.Throughput(40, 20))


class Station(Model, table="measures"):
    measure_id: Attr[str] = partition_key()
    place: Attr[int] = field(default=0)

    by_number = GlobalIndex(partition_key=place)


async def test_an_attribute_that_two_keys_store_as_different_types_is_refused(client: dynamoxy.Client) -> None:
    """The table was created with the type of the last one, and then refused the items of the other model."""
    with pytest.raises(TypeError, match="use the attribute 'place' as S and as N: a key attribute has one type"):
        await client.create_tables(Event, Measure, Station)
    assert not await client.table("measures").exists()
    assert not await client.table("events").exists(), "no other table was created first"


async def test_an_attribute_of_two_types_is_refused_before_an_index_is_added(client: dynamoxy.Client) -> None:
    """The first of the two indexes was added, and the table then refused the items of the other model."""
    await client.table("measures").create(partition_key=("measure_id", "S"))
    with pytest.raises(TypeError, match="use the attribute 'place' as S and as N"):
        await client.ensure_tables(Measure, Station)
    assert (await client.table("measures").describe()).indexes == {}


@pytest.mark.parametrize("models", [(Measure, Forecast), (Forecast, Measure)])
def test_the_capacity_of_an_index_that_models_share_does_not_depend_on_their_order(
    models: tuple[type[Any], ...],
) -> None:
    (definition,) = definitions_for(models)
    assert [index.throughput for index in definition.indexes] == [dynamoxy.Throughput(4, 2)]


@pytest.mark.parametrize("models", [(Measure, Scaled), (Scaled, Measure)])
def test_models_that_give_an_index_different_capacities_are_refused(models: tuple[type[Any], ...]) -> None:
    with pytest.raises(TypeError, match="disagree about the throughput of index 'by_place'"):
        definitions_for(models)


async def test_the_table_of_models_that_disagree_can_be_deleted(client: dynamoxy.Client) -> None:
    await client.create_tables(Event, Measure)
    await client.delete_tables(Event, Measure, Scaled, Station)
    assert not await client.table("measures").exists()
    assert not await client.table("events").exists()
