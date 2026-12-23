"""Models of tables whose items hold the fields of a key template in their keys only (ADR 0061, issue #281)."""

from __future__ import annotations

import copy
import pickle
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID, uuid4

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, FromKey, Model, PydanticModel, SortKeyPrefix, field, partition_key, sort_key, streams
from dynamoxy.schema import schema_of
from tests.integration.test_streams import records, snapshot


class Reading(Model, table="telemetry-281", entity=SortKeyPrefix("EVT#"), write_ids=False):
    """The items of another service: the values are in the keys, and stay there."""

    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    sk: Attr[str] = sort_key(template="EVT#{at}#{event_id}")
    device_id: Attr[str] = field(from_key=True)
    at: Attr[datetime] = field(from_key=True)
    event_id: Attr[UUID] = field(from_key=True, default_factory=uuid4)
    celsius: Attr[Decimal]
    status: Attr[str] = field(default="ok")
    gsi1pk: Attr[str] = field(template="STATUS#{status}#{device_id}")

    by_status = dynamoxy.GlobalIndex(partition_key=gsi1pk, projection=dynamoxy.Projection.keys_only())


class Device(Model, table="telemetry-281", entity=SortKeyPrefix("META"), write_ids=False):
    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    sk: Attr[str] = sort_key(template="META")
    device_id: Attr[str] = field(from_key=True)
    serial: Attr[str]


class Moving(Model, table="moving-281", entity=SortKeyPrefix("EVT#")):
    """The same layout on its way to stored fields."""

    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    sk: Attr[str] = sort_key(template="EVT#{at}#{seq:06d}")
    device_id: Attr[str] = field(from_key="if_missing")
    at: Attr[datetime] = field(from_key="if_missing")
    seq: Attr[int] = field(from_key="if_missing")
    celsius: Attr[Decimal]
    serial: Attr[str | None] = field(default=None, unique=True)


class Parcel(PydanticModel, table="parcels-281", entity=SortKeyPrefix("PARCEL#"), write_ids=False):
    pk: Annotated[str | None, dynamoxy.PartitionKey(template="DEPOT#{depot}")] = None
    sk: Annotated[str | None, dynamoxy.SortKey(template="PARCEL#{number}")] = None
    depot: Annotated[str, FromKey()]
    number: Annotated[int, FromKey("if_missing")]
    weight: Decimal


NOON = datetime(2026, 5, 1, 12, tzinfo=UTC)
ONE, TWO = UUID(int=1), UUID(int=2)


def raw(at: str = "2026-05-01T12:00:00.000000+00:00", event: UUID = ONE, **attributes: Any) -> dict[str, Any]:
    """An item as the other service writes it, with an attribute that the model does not know."""
    return {
        "pk": "DEVICE#d1",
        "sk": f"EVT#{at}#{event}",
        "celsius": Decimal("21.5"),
        "gsi1pk": "STATUS#ok#d1",
        "status": "ok",
        "firmware": "1.2",
        **attributes,
    }


@pytest.fixture
async def readings(client: dynamoxy.Client) -> dynamoxy.Repository[Reading]:
    await client.ensure_tables(Reading, Device)
    table = client.model(Reading).table
    await table.put(raw())
    await table.put(raw("2026-05-02T00:00:00.000000+00:00", TWO))
    await table.put({"pk": "DEVICE#d1", "sk": "META", "serial": "s-1"})
    return client.model(Reading)


async def stored(repository: dynamoxy.Repository[Any]) -> list[dict[str, Any]]:
    items = await repository.table.scan(consistent=True).all()
    return sorted(items, key=lambda item: (item["pk"], item.get("sk", "")))


async def test_items_load_and_are_found_by_the_values_in_their_keys(readings: dynamoxy.Repository[Reading]) -> None:
    found = await readings.query(Reading.device_id.eq("d1")).all()
    assert [(item.device_id, item.at, item.event_id) for item in found] == [
        ("d1", NOON, ONE),
        ("d1", NOON + timedelta(hours=12), TWO),
    ]
    first = found[0]
    keys = (Reading.device_id.eq("d1"), Reading.at.eq(NOON), Reading.event_id.eq(ONE))
    assert first == await readings.get(*keys)
    assert first == await readings.get(first.primary_key())
    assert [item.event_id for item in await readings.scan().all()] == [ONE, TWO]
    assert await readings.batch_get([item.primary_key() for item in found]) == found
    (got,) = await readings.client.transact_get(dynamoxy.Get(Reading, *keys))
    assert got == first
    bounds = Reading.sk.between("EVT#2026-05-01", "EVT#2026-05-02")
    assert await readings.query(Reading.device_id.eq("d1")).where(bounds).all() == [first]
    both = await readings.client.collection(Reading, Device).query(Reading.device_id.eq("d1")).all()
    assert [type(item).__name__ for item in both] == ["Reading", "Reading", "Device"]
    assert {item.device_id for item in both} == {"d1"}


async def test_writes_keep_the_layout(readings: dynamoxy.Repository[Reading]) -> None:
    before = await stored(readings)
    first, second = await readings.query(Reading.device_id.eq("d1")).all()
    await first.save()
    await readings.put(second)
    assert await stored(readings) == before

    first.status = "hot"
    assert [str(change.path) for change in dynamoxy.changes(first)] == ["status"]
    await first.update(*dynamoxy.changes(first))
    # The index key is rendered from a value that the item holds in its key only.
    assert (await stored(readings))[0] == {**before[0], "status": "hot", "gsi1pk": "STATUS#hot#d1"}
    await readings.update(second.primary_key(), Reading.status.set("cold"))
    assert (await stored(readings))[1] == {**before[1], "status": "cold", "gsi1pk": "STATUS#cold#d1"}

    created = await readings.create(Reading(device_id="d2", at=NOON, event_id=ONE, celsius=Decimal(3)))
    assert (await stored(readings))[-1] == {
        "pk": "DEVICE#d2",
        "sk": f"EVT#2026-05-01T12:00:00.000000+00:00#{ONE}",
        "celsius": Decimal(3),
        "status": "ok",
        "gsi1pk": "STATUS#ok#d2",
    }
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        await readings.create(created.copy())
    await created.delete()
    await readings.delete(second)
    assert len(await stored(readings)) == 2


async def test_transactions_and_batches_keep_the_layout(readings: dynamoxy.Repository[Reading]) -> None:
    client = readings.client
    first, second = await readings.query(Reading.device_id.eq("d1")).all()
    async with client.transaction() as tx:
        first.status = "hot"
        tx.save(first)
        tx.update(second, Reading.celsius.add(Decimal(1)))
        tx.create(Reading(device_id="d3", at=NOON, event_id=ONE, celsius=Decimal(1)))
    await readings.batch_put([Reading(device_id="d4", at=NOON, event_id=ONE, celsius=Decimal(1))])
    names = {"pk", "sk", "celsius", "status", "gsi1pk", "firmware"}
    items = await stored(readings)
    assert len(items) == 5
    assert all(set(item) <= names for item in items if item["sk"] != "META")
    loaded = await readings.scan().all()
    assert sorted(item.device_id for item in loaded) == ["d1", "d1", "d3", "d4"]


async def test_update_answers_and_upserts(readings: dynamoxy.Repository[Reading]) -> None:
    first = await readings.get_or_raise(raw_key())
    warmer = await first.update(Reading.celsius.add(Decimal("0.5")))
    assert (warmer.device_id, warmer.at, warmer.celsius) == ("d1", NOON, Decimal(22))
    by_key = await readings.update(raw_key(), Reading.celsius.set(Decimal(1)))
    assert by_key.event_id == ONE
    # An upsert by the stored key reads the values it needs from it.
    made = await readings.update(
        {"pk": "DEVICE#new", "sk": raw_key()["sk"]}, Reading.celsius.set(Decimal(5)), upsert=True
    )
    assert (made.device_id, made.at, made.gsi1pk) == ("new", NOON, "STATUS#ok#new")
    values = (Reading.device_id.eq("newer"), Reading.at.eq(NOON), Reading.event_id.eq(TWO))
    await readings.update(values, Reading.celsius.set(Decimal(6)), upsert=True)
    items = [item for item in await stored(readings) if item["pk"].startswith("DEVICE#new")]
    assert [set(item) for item in items] == [{"pk", "sk", "celsius", "status", "gsi1pk"}] * 2
    # A key that the model could not read back is not written.
    with pytest.raises(dynamoxy.ValidationError, match=r"Reading\.sk") as failure:
        await readings.update({"pk": "DEVICE#x", "sk": "EVT#junk"}, Reading.celsius.set(Decimal(5)), upsert=True)
    assert "junk" not in str(failure.value)


def raw_key() -> dict[str, Any]:
    return {name: raw()[name] for name in ("pk", "sk")}


async def test_patches_and_rewrites(readings: dynamoxy.Repository[Reading]) -> None:
    patched = await readings.patch(raw_key(), {"status": "hot"}, fields=[Reading.status])
    assert (patched.at, patched.gsi1pk) == (NOON, "STATUS#hot#d1")
    with pytest.raises(dynamoxy.ValidationError, match="part of the key"):
        await readings.patch(raw_key(), {"at": NOON.isoformat()}, fields=[Reading.at])

    def cool(item: Reading) -> Reading:
        item.celsius -= 1
        return item

    outcome = await readings.rewrite(cool)
    assert outcome.written == 2
    assert [item["celsius"] for item in await stored(readings) if "celsius" in item] == [Decimal("20.5")] * 2
    assert (await readings.rewrite(lambda item: item)).written == 0
    assert all("device_id" not in item for item in await stored(readings))


async def test_reads_of_a_part_of_the_items(readings: dynamoxy.Repository[Reading]) -> None:
    index = readings.query(Reading.status.eq("ok"), Reading.device_id.eq("d1"), index=Reading.by_status)
    assert [item.at for item in await index.hydrate().all()] == [NOON, NOON + timedelta(hours=12)]
    query = readings.query(Reading.device_id.eq("d1"))
    for reads in (query.project(Reading.status, as_model=True), index.project(Reading.gsi1pk, as_model=True)):
        part = (await reads.all())[0]
        assert (part.device_id, part.at, part.event_id) == ("d1", NOON, ONE)
        with pytest.raises(AttributeError):
            _ = part.celsius
    assert await query.count() == 2


async def test_an_index_of_keys_alone_can_hold_a_whole_model(client: dynamoxy.Client) -> None:
    class Link(Model, table="links-281", write_ids=False):
        pk: Attr[str] = partition_key(template="FROM#{source}")
        sk: Attr[str] = sort_key(template="TO#{target}")
        source: Attr[str] = field(from_key=True)
        target: Attr[str] = field(from_key=True)
        reverse = dynamoxy.GlobalIndex(partition_key="sk", sort_key="pk", projection=dynamoxy.Projection.keys_only())

    await client.ensure_tables(Link)
    links = client.model(Link)
    link = await links.create(Link(source="a", target="b"))
    # No hydrate(): the keys say everything.
    assert await links.query(Link.target.eq("b"), index=Link.reverse).all() == [link]


REFUSED: dict[str, Callable[[dynamoxy.Repository[Reading]], Any]] = {
    "filter": lambda r: r.query(Reading.device_id.eq("d1")).filter(Reading.at > NOON),
    "filter with not": lambda r: r.scan().filter(~((Reading.status == "x") | Reading.at.exists())),
    "filter by operand": lambda r: r.scan().filter(Reading.device_id.size() > 1),
    "filter by F": lambda r: r.scan().filter(F("at") == "x"),
    "filter as text": lambda r: r.scan().filter(dynamoxy.condition("#n > :x", names={"#n": "at"}, values={":x": 1})),
    "where": lambda r: r.query(Reading.device_id.eq("d1")).where(Reading.at > NOON),
    "project": lambda r: r.scan().project(Reading.at),
    "project by name": lambda r: r.scan().project("celsius", "at"),
    "update": lambda r: r.update(raw_key(), Reading.status.set("x"), condition=Reading.at.exists()),
    "update by F": lambda r: r.update(raw_key(), Reading.status.set("x"), condition=F("at").exists()),
    "patch": lambda r: r.patch(raw_key(), {"status": "x"}, fields=[Reading.status], condition=Reading.at.exists()),
    "delete": lambda r: r.delete(raw_key(), condition=F("at").not_exists()),
    "create": lambda r: r.create(
        Reading(device_id="d9", at=NOON, celsius=Decimal(1)), condition=Reading.device_id.not_exists()
    ),
}


async def outcome_of(call: Any) -> Any:
    return await (call if isinstance(call, Awaitable) else call.all())


@pytest.mark.parametrize("call", REFUSED.values(), ids=REFUSED)
async def test_expressions_that_name_the_fields_are_refused(
    readings: dynamoxy.Repository[Reading], call: Callable[[dynamoxy.Repository[Reading]], Any]
) -> None:
    before = await stored(readings)
    with pytest.raises(dynamoxy.ValidationError, match=r"is read from the key \(from_key\)") as failure:
        await outcome_of(call(readings))
    assert "Reading.sk.begins_with" in str(failure.value) or "Reading.pk" in str(failure.value)
    assert failure.value.errors[0].path in {"at", "device_id"}
    assert await stored(readings) == before


async def test_collections_refuse_the_names_that_no_model_stores(readings: dynamoxy.Repository[Reading]) -> None:
    client = readings.client
    both = client.collection(Reading, Device)
    for call in (
        lambda: both.query(Reading.device_id.eq("d1")).filter(F("at") == "x"),
        lambda: both.scan().filter(Reading.at == NOON),
        lambda: both.scan().project("device_id"),
    ):
        with pytest.raises(dynamoxy.ValidationError, match="is read from the key"):
            call()

    class Note(Model, table="telemetry-281", entity=SortKeyPrefix("NOTE#")):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        at: Attr[str]  # an attribute of these items

    await client.model(Note).create(Note(pk="DEVICE#d1", sk="NOTE#1", at="noon"))
    found = await client.collection(Reading, Note).scan().filter(F("at") == "noon").all()
    assert [type(item) for item in found] == [Note]


async def test_transaction_conditions_that_name_the_fields_are_refused(
    readings: dynamoxy.Repository[Reading],
) -> None:
    with pytest.raises(dynamoxy.ValidationError, match="is read from the key"):
        async with readings.client.transaction() as tx:
            tx.check(Reading, raw_key(), Reading.at.exists())
    with pytest.raises(dynamoxy.ValidationError, match="is read from the key"):
        async with readings.client.transaction() as tx:
            tx.check(Reading, raw_key(), F("at").exists())


async def test_an_upsert_renders_derived_attributes_from_the_key(client: dynamoxy.Client) -> None:
    class Tally(Model, table="tallies-281", write_ids=False):
        pk: Attr[str] = partition_key(template="SHOP#{shop}")
        shop: Attr[str] = field(from_key=True)
        count: Attr[int] = field(default=0)
        rank: Attr[str] = field(template="{shop}#{count:04d}")

    await client.ensure_tables(Tally)
    tallies = client.model(Tally)
    for key in ({"shop": "a"}, {"pk": "SHOP#b"}, Tally(shop="c")):
        assert (await tallies.update(key, Tally.count.increment(2), upsert=True)).count == 2
    expected = [{"pk": f"SHOP#{shop}", "count": 2, "rank": f"{shop}#0002"} for shop in "abc"]
    assert await stored(tallies) == expected


async def test_updates_of_the_fields_are_refused(readings: dynamoxy.Repository[Reading]) -> None:
    first = await readings.get_or_raise(raw_key())
    with pytest.raises(ValueError, match="part of the key"):
        await first.update(Reading.at.set(NOON + timedelta(1)))
    with pytest.raises(ValueError, match="part of the key"):
        await readings.update(raw_key(), F("at").set("noon"))
    first.at = NOON + timedelta(1)
    with pytest.raises(ValueError, match="key"):
        await first.save()


FOREIGN = {
    "another form": "EVT#x",
    "no value": "EVT###",
    "too many values": f"EVT#2026-05-01T12:00:00.000000+00:00#{ONE}#x",
    "no time": f"EVT#soonest#{ONE}",
    "another form of the time": f"EVT#2026-05-01T12:00:00Z#{ONE}",
    "another form of the id": f"EVT#2026-05-01T12:00:00.000000+00:00#{str(UUID(int=10)).upper()}",
}


@pytest.mark.parametrize("sk", FOREIGN.values(), ids=FOREIGN)
async def test_a_key_of_another_form_names_the_key_and_not_its_value(
    readings: dynamoxy.Repository[Reading], sk: str
) -> None:
    await readings.table.put(raw() | {"sk": sk})
    with pytest.raises(dynamoxy.ItemDecodeError) as failure:
        await readings.query(Reading.device_id.eq("d1")).all()
    (problem,) = failure.value.errors
    assert problem.path == "sk"
    text = str(failure.value)
    assert "sk: the stored key" in text
    for part in (sk, "soonest", str(ONE), "2026"):
        assert part not in text
    kept: list[dynamoxy.ItemDecodeError] = []
    found = (
        await readings.query(Reading.device_id.eq("d1")).on_decode_error(lambda error, item: kept.append(error)).all()
    )
    assert (len(found), len(kept)) == (2, 1)
    with pytest.raises(dynamoxy.ItemDecodeError, match="sk: the stored key"):
        await readings.query(Reading.device_id.eq("d1")).project(Reading.status, as_model=True).all()


async def test_an_attribute_of_the_name_is_kept_and_not_read(readings: dynamoxy.Repository[Reading]) -> None:
    await readings.table.put(raw(at="2026-05-01T12:00:00.000000+00:00") | {"at": "midday", "device_id": 7})
    item = await readings.get_or_raise(raw_key())
    assert (item.at, item.device_id) == (NOON, "d1")
    item.status = "hot"
    await item.save()
    assert (await stored(readings))[0]["at"] == "midday"


async def test_an_item_moves_to_stored_fields(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Moving)
    moving = client.model(Moving)
    key = {"pk": "DEVICE#d1", "sk": "EVT#2026-05-01T12:00:00.000000+00:00#000007"}
    await moving.table.put({**key, "celsius": Decimal(1), "serial": "s-1"})
    item = await moving.get_or_raise(key)
    assert (item.device_id, item.at, item.seq) == ("d1", NOON, 7)
    assert not (await moving.verify_unique()).ok  # written without a guard item
    await moving.repair_unique()
    assert (await moving.verify_unique()).ok
    updated = await item.update(Moving.celsius.add(1))
    assert updated.seq == 7
    assert "seq" not in await raw_item(moving, key)  # an update writes what it is given
    with pytest.raises(dynamoxy.ValidationError, match=r"Moving\.at is read from the key"):
        moving.scan().filter(Moving.at > NOON)
    with pytest.raises(dynamoxy.ValidationError, match="is read from the key"):
        moving.scan().project("at")

    assert (await moving.rewrite(lambda item: item)).written == 1
    now = await raw_item(moving, key)
    assert (now["device_id"], now["at"], now["seq"]) == ("d1", "2026-05-01T12:00:00.000000+00:00", 7)
    assert (await moving.rewrite(lambda item: item)).written == 0
    again = await moving.get_or_raise(key)
    assert (again.device_id, again.at, again.seq) == ("d1", NOON, 7)
    created = await moving.create(Moving(device_id="d2", at=NOON, seq=1, celsius=Decimal(1)))
    assert (await raw_item(moving, created.primary_key()))["device_id"] == "d2"


class Ledger(Model, table="ledger-281", write_ids=False):
    pk: Attr[str] = partition_key(template="BOOK#{book}")
    sk: Attr[str] = sort_key(template="EVT#{seq:06d}")
    book: Attr[str] = field(from_key="if_missing", max_length=3)
    seq: Attr[int] = field(from_key="if_missing")
    kind: Attr[str] = field(default="a")
    label: Attr[str] = field(template="{kind}#{seq}")

    by_kind = dynamoxy.GlobalIndex(partition_key="kind", sort_key="sk", projection=dynamoxy.Projection.include("label"))


async def test_an_index_without_the_attribute_does_not_hold_the_item(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Ledger)
    ledger = client.model(Ledger)
    await ledger.create(Ledger(book="b", seq=7))
    query = ledger.query(Ledger.kind.eq("a"), index=Ledger.by_kind)
    with pytest.raises(ValueError, match="hydrate"):
        await query.all()
    (entry,) = await query.hydrate().all()
    async with client.transaction() as tx:
        tx.update(entry, Ledger.kind.set("b"))
    assert (await stored(ledger))[0]["label"] == "b#7"


async def test_a_transaction_goes_on_when_another_writer_stored_the_fields(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Ledger)
    ledger = client.model(Ledger)
    await ledger.table.put({"pk": "BOOK#b", "sk": "EVT#000007", "kind": "a", "label": "a#7"})
    (entry,) = await ledger.scan().all()
    await ledger.rewrite(lambda item: item)
    async with client.transaction() as tx:
        tx.update(entry, Ledger.kind.set("b"))
    (item,) = await stored(ledger)
    assert (item["label"], item["seq"]) == ("b#7", 7)


async def test_a_key_is_not_parsed_for_an_item_that_has_the_attributes(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Ledger)
    ledger = client.model(Ledger)
    key = {"pk": "BOOK#b", "sk": "EVT#7"}  # the field writes 000007
    await ledger.table.put({**key, "seq": 7, "kind": "a", "label": "a#7"})  # and book is in its key only
    item = await ledger.get_or_raise(key)
    assert (item.book, item.seq) == ("b", 7)
    assert (await ledger.update(key, Ledger.kind.set("b"))).label == "b#7"
    assert (await item.update(Ledger.kind.set("c"))).label == "c#7"
    (part,) = await ledger.scan().project(Ledger.kind, as_model=True).all()
    assert (part.book, part.kind) == ("b", "c")
    with pytest.raises(AttributeError):
        _ = part.seq  # not read, and not known
    await ledger.table.put({**key, "kind": "a"})
    with pytest.raises(dynamoxy.ItemDecodeError, match="sk: the stored key"):
        await ledger.get(key)


async def test_an_item_that_has_the_attributes_is_written_under_its_own_key(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Ledger)
    ledger = client.model(Ledger)
    before = {"pk": "BOOK#b", "sk": "EVT#7", "book": "b", "seq": 7, "kind": "a", "label": "a#7"}
    await ledger.table.put(before)
    item = await ledger.get_or_raise(Ledger.pk.eq("BOOK#b"), Ledger.sk.eq("EVT#7"))
    await item.save()
    await ledger.put(item)
    assert (await ledger.rewrite(lambda found: found)).written == 0
    assert await stored(ledger) == [before]
    item.kind = "b"
    async with client.transaction() as tx:
        tx.save(item)
    assert item.sk == "EVT#7"
    await ledger.patch(item, {"kind": "c"}, fields=[Ledger.kind])

    def change(found: Ledger) -> Ledger:
        found.kind = "d"
        return found

    assert (await ledger.rewrite(change)).written == 1
    assert await stored(ledger) == [{**before, "kind": "d", "label": "d#7"}]
    await ledger.delete(item)
    assert await stored(ledger) == []


async def test_a_value_that_validators_change_is_written_where_it_is_stored(client: dynamoxy.Client) -> None:
    class Login(Model, table="logins-281", write_ids=False):
        pk: Attr[str] = partition_key(template="U#{email}")
        email: Attr[str] = field(from_key="if_missing", validators=(str.lower,))
        count: Attr[int] = field(default=0)

    await client.ensure_tables(Login)
    logins = client.model(Login)
    before = {"pk": "U#Ada@x.com", "email": "Ada@x.com", "count": 1}
    await logins.table.put(before)
    (item,) = await logins.scan().all()
    await item.save()
    await logins.put(item)
    assert (await logins.rewrite(lambda found: found)).read == 1
    assert await stored(logins) == [before]
    assert (await item.update(Login.count.add(1))).count == 2
    async with client.transaction() as tx:
        tx.save(item)
    await logins.delete(item)
    assert await stored(logins) == []
    # Without the attribute, a read by the value would not find the item.
    await logins.table.put({"pk": "U#Ada@x.com"})
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"pk: .*another form"):
        await logins.scan().all()


async def test_a_pydantic_upsert_refuses_a_key_that_it_could_not_read(client: dynamoxy.Client) -> None:
    class Badge(PydanticModel, table="badges-281", write_ids=False):
        pk: Annotated[str | None, dynamoxy.PartitionKey(template="U#{uid}")] = None
        uid: Annotated[str, FromKey(), pydantic.Field(max_length=3)]
        scans: int = 0

    await client.ensure_tables(Badge)
    badges = client.model(Badge)
    for call in (
        badges.update({"pk": "U#abcdef"}, dynamoxy.attr(Badge.scans).set(1), upsert=True),
        badges.patch({"pk": "U#abcdef"}, {"scans": 1}, fields=["scans"], upsert=True),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=r"Badge\.uid: .*at most 3") as failure:
            await call
        assert "abcdef" not in str(failure.value)
    assert await stored(badges) == []
    made = await badges.update({"pk": "U#abc"}, dynamoxy.attr(Badge.scans).set(1), upsert=True)
    assert (made.uid, made.scans) == ("abc", 1)


async def test_an_upsert_uses_a_stored_key_as_it_is(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Ledger)
    ledger = client.model(Ledger)
    # As reads do: a constraint of the field is for the values an application gives.
    made = await ledger.update({"pk": "BOOK#abcdef", "sk": "EVT#000001"}, Ledger.kind.set("b"), upsert=True)
    assert (made.book, made.label) == ("abcdef", "b#1")
    patched = await ledger.patch(
        {"pk": "BOOK#ghijkl", "sk": "EVT#000001"}, {"kind": "c"}, fields=[Ledger.kind], upsert=True
    )
    assert patched.book == "ghijkl"
    with pytest.raises(dynamoxy.ValidationError, match="at most 3"):
        await ledger.update({"book": "abcdef", "seq": 1}, Ledger.kind.set("b"), upsert=True)


async def raw_item(repository: dynamoxy.Repository[Any], key: dict[str, Any]) -> dict[str, Any]:
    item = await repository.table.get(key, consistent=True)
    assert item is not None
    return item


async def test_pydantic_models(client: dynamoxy.Client) -> None:
    await client.ensure_tables(Parcel)
    parcels = client.model(Parcel)
    await parcels.table.put({"pk": "DEPOT#north", "sk": "PARCEL#12", "weight": Decimal(2)})
    (parcel,) = await parcels.query(dynamoxy.attr(Parcel.depot).eq("north")).all()
    assert (parcel.depot, parcel.number, parcel.weight) == ("north", 12, Decimal(2))
    parcel.weight = Decimal(3)
    await parcel.save()
    assert await stored(parcels) == [{"pk": "DEPOT#north", "sk": "PARCEL#12", "number": 12, "weight": Decimal(3)}]
    with pytest.raises(dynamoxy.ValidationError, match=r"Parcel\.depot is read from the key"):
        await parcels.scan().filter(dynamoxy.attr(Parcel.depot) == "north").all()
    await parcels.table.put({"pk": "DEPOT#north", "sk": "PARCEL#012", "weight": Decimal(2)})
    with pytest.raises(dynamoxy.ItemDecodeError, match="sk: the stored key"):
        await parcels.scan().all()
    keys = (dynamoxy.attr(Parcel.depot).eq("north"), dynamoxy.attr(Parcel.number).eq(12))
    (part,) = await parcels.query(*keys).project("weight", as_model=True).all()
    assert (part.depot, part.number) == ("north", 12)


async def test_stream_records(readings: dynamoxy.Repository[Reading]) -> None:
    client, models = readings.client, (Reading, Device)
    before = await snapshot(client, Reading)
    first = await readings.get_or_raise(raw_key())
    await first.update(Reading.status.set("hot"))
    await readings.delete({**raw_key(), "sk": f"EVT#2026-05-02T00:00:00.000000+00:00#{TWO}"})
    changes = list(streams.changes(records(before, await snapshot(client, Reading), client, (Reading,)), *models))
    assert [change.event_name for change in changes] == ["MODIFY", "REMOVE"]
    for change, at in zip(changes, (NOON, NOON + timedelta(hours=12)), strict=True):
        assert isinstance(change.old, Reading)
        assert (change.old.device_id, change.old.at) == ("d1", at)
    # A stream of keys only says whose item changed.
    keys_only = records(before, {}, client, (Reading,))
    for record in keys_only:
        record["dynamodb"].pop("OldImage")
        record["dynamodb"]["StreamViewType"] = "KEYS_ONLY"
    assert len(list(streams.changes(keys_only, *models))) == 3


async def test_whole_item_rules_and_hooks(client: dynamoxy.Client) -> None:
    class Visit(Model, table="visits-281", write_ids=False):
        pk: Attr[str] = partition_key(template="SITE#{site}")
        sk: Attr[str] = sort_key(template="VISIT#{n}")
        site: Attr[str] = field(from_key=True)
        n: Attr[int] = field(from_key=True)
        note: Attr[str] = field(default="")
        moves: Attr[bool] = field(default=False)

        @dynamoxy.before_save
        def stamp(self) -> None:
            self.note = f"{self.site}/{self.n}"
            if self.moves:
                self.n += 1

    await client.ensure_tables(Visit)
    visits = client.model(Visit)
    key = {"pk": "SITE#a", "sk": "VISIT#1"}
    await visits.table.put(key)
    patched = await visits.patch(key, {"moves": False}, fields=[Visit.moves])
    assert patched.note == "a/1"
    assert (await visits.rewrite(lambda item: item)).written == 0
    with pytest.raises(ValueError, match="key"):
        await visits.patch(key, {"moves": True}, fields=[Visit.moves])
    assert await stored(visits) == [{**key, "note": "a/1", "moves": False}]


async def test_instances_copy_and_pickle(readings: dynamoxy.Repository[Reading]) -> None:
    item = await readings.get_or_raise(raw_key())
    for other in (copy.copy(item), copy.deepcopy(item), item.copy(), pickle.loads(pickle.dumps(item))):
        assert other == item
        assert other.at == NOON
    assert "at" not in item.to_item()
    assert Reading.from_item(item.to_item()) == item
    assert item.to_dict()["at"] == NOON
    assert schema_of(Reading).attributes.keys() == {"pk", "sk", "celsius", "status", "gsi1pk"}
