"""Verifying and repairing unique guard items (``verify_unique()``, ``repair_unique()``) on every backend."""

from __future__ import annotations

import asyncio
import dataclasses
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, testing
from dynamoxy.constraints import guard_item
from tests.integration.test_unique import Current, Legacy, guards


class Member(Model, table="members", entity="Member"):
    """A unique value in a single table, next to items of another entity."""

    org_id: Attr[str] = partition_key()
    member_id: Attr[str] = sort_key()
    email: Attr[str] = field(unique=True)


class Note(Model, table="members", entity="Note"):
    org_id: Attr[str] = partition_key()
    member_id: Attr[str] = sort_key()
    email: Attr[str]


@pytest.fixture
async def users(client: dynamoxy.Client) -> dynamoxy.Repository[Current]:
    await client.create_tables(Legacy)
    return client.model(Current)


async def store_legacy(client: dynamoxy.Client, **emails: str) -> None:
    for user_id, email in emails.items():
        await client.model(Legacy).create(Legacy(user_id=user_id, email=email))


async def test_missing_guards_of_items_stored_before_the_field_became_unique(
    client: dynamoxy.Client, users: dynamoxy.Repository[Current]
) -> None:
    await store_legacy(client, u1="ada@example.com", u2="bob@example.com")
    await users.create(Current(user_id="u3", email="cy@example.com"))
    report = await users.verify_unique()
    assert (report.model, report.items, report.guards, report.ok) == (Current, 3, 1, False)
    assert sorted((m.field, m.value, m.key["user_id"]) for m in report.missing) == [
        ("email", "ada@example.com", "u1"),
        ("email", "bob@example.com", "u2"),
    ]
    assert (report.orphaned, report.duplicates, report.invalid) == ((), (), ())
    planned = await users.repair_unique(report, dry_run=True)
    assert planned.dry_run
    assert len(planned.created) == 2
    assert len(await guards(users)) == 1, "a dry run writes nothing"
    repair = await users.repair_unique()
    assert (len(repair.created), repair.deleted, repair.reassigned, repair.skipped) == (2, (), (), ())
    assert (await users.verify_unique(segments=2)).ok
    again = await users.repair_unique()
    assert (again.created, again.deleted, again.reassigned, again.skipped) == ((), (), (), ()), "idempotent"
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(Current(user_id="u4", email="ada@example.com"))
    await users.update(Current.key(Current.user_id.eq("u1")), Current.email.set("ada@new.example.com"))
    await users.create(Current(user_id="u4", email="ada@example.com"))
    assert (await users.verify_unique()).ok


async def test_duplicates_are_reported_and_left_alone(
    client: dynamoxy.Client, users: dynamoxy.Repository[Current]
) -> None:
    await store_legacy(client, u1="ada@example.com", u2="ada@example.com", u3="bob@example.com")
    await users.create(Current(user_id="u4", email="cy@example.com"))
    await store_legacy(client, u5="cy@example.com")
    report = await users.verify_unique()
    duplicates = sorted(report.duplicates, key=lambda d: d.value)
    assert [(d.field, d.value, sorted(k["user_id"] for k in d.keys), d.owner) for d in duplicates] == [
        ("email", "ada@example.com", ["u1", "u2"], None),
        ("email", "cy@example.com", ["u4", "u5"], {"user_id": "u4"}),
    ]
    assert [m.key["user_id"] for m in report.missing] == ["u3"]
    with pytest.raises(ValueError, match=r"2 unique values are held by several items .* nothing was written"):
        await users.repair_unique(report)
    assert len(await guards(users)) == 1
    repair = await users.repair_unique(report, skip_duplicates=True)
    assert [m.key["user_id"] for m in repair.created] == ["u3"]
    assert repair.duplicates == report.duplicates
    assert await guards(users) == ["_unique#Current#email#bob@example.com", "_unique#Current#email#cy@example.com"]


async def test_orphaned_guards_are_deleted_or_given_to_the_item_holding_the_value(
    client: dynamoxy.Client, users: dynamoxy.Repository[Current]
) -> None:
    await users.create(Current(user_id="gone", email="gone@example.com"))
    await users.create(Current(user_id="moved", email="old@example.com"))
    await users.create(Current(user_id="taken", email="ada@example.com"))
    await store_legacy(client, holder="ada@example.com")
    table = users.table
    await table.delete({"user_id": "gone"})  # by another tool: its guard stays
    await table.delete({"user_id": "taken"})  # the guard of ada stays, and "holder" holds ada
    await table.update({"user_id": "moved"}, dynamoxy.F("email").set("new@example.com"))  # the guard stays
    await table.put({"user_id": "_unique#Current#nickname#ada", "_type": "_unique", "_attribute": "nickname"})
    report = await users.verify_unique()
    orphaned = {o.key["user_id"]: o for o in report.orphaned}
    assert {name: (o.field, o.reason, o.owner, o.holder) for name, o in orphaned.items()} == {
        "_unique#Current#email#gone@example.com": ("email", "owner missing", {"user_id": "gone"}, None),
        "_unique#Current#email#old@example.com": ("email", "owner changed", {"user_id": "moved"}, None),
        "_unique#Current#email#ada@example.com": (
            "email",
            "owner missing",
            {"user_id": "taken"},
            {"user_id": "holder"},
        ),
        "_unique#Current#nickname#ada": (None, "not unique", None, None),
    }
    assert [(m.value, m.key) for m in report.missing] == [("new@example.com", {"user_id": "moved"})]
    repair = await users.repair_unique(report)
    assert (len(repair.created), len(repair.deleted), len(repair.reassigned), repair.skipped) == (1, 3, 1, ())
    assert await guards(users) == ["_unique#Current#email#ada@example.com", "_unique#Current#email#new@example.com"]
    guard = await table.get({"user_id": "_unique#Current#email#ada@example.com"})
    assert guard is not None
    assert guard["_owner"] == {"user_id": "holder"}
    assert (await users.verify_unique()).ok
    assert await users.delete("holder") is not None, "the holder owns its guard now"


async def test_fixes_skip_data_that_changed_since_the_scan(
    client: dynamoxy.Client, users: dynamoxy.Repository[Current]
) -> None:
    await store_legacy(client, u1="ada@example.com", u2="bob@example.com")
    await users.create(Current(user_id="u3", email="cy@example.com"))
    await users.table.delete({"user_id": "u3"})
    report = await users.verify_unique()
    assert (len(report.missing), len(report.orphaned)) == (2, 1)
    # Meanwhile: u1 changes its value, another item takes bob, and u3 is stored again with cy.
    await users.table.update({"user_id": "u1"}, dynamoxy.F("email").set("ada@new.example.com"))
    await users.create(Current(user_id="u4", email="bob@example.com"))
    await users.table.put({"user_id": "u3", "email": "cy@example.com"})
    repair = await users.repair_unique(report)
    assert (repair.created, repair.deleted, repair.reassigned) == ((), (), ())
    assert len(repair.skipped) == 3
    assert await guards(users) == ["_unique#Current#email#bob@example.com", "_unique#Current#email#cy@example.com"]
    guard = await users.table.get({"user_id": "_unique#Current#email#bob@example.com"})
    assert guard is not None
    assert guard["_owner"] == {"user_id": "u4"}, "the value another writer took stays its own"


async def test_single_tables_verify_only_their_model(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    await members.create(Member(org_id="o1", member_id="m1", email="ada@example.com"))
    await client.model(Note).create(Note(org_id="o1", member_id="n1", email="ada@example.com"))
    await members.table.put({"org_id": "o1", "member_id": "m2", "_type": "Member", "email": "bob@example.com"})
    report = await members.verify_unique()
    assert (report.items, report.guards, report.duplicates, report.orphaned) == (2, 1, (), ())
    assert [m.key for m in report.missing] == [{"org_id": "o1", "member_id": "m2"}]
    await members.repair_unique()
    assert (await members.verify_unique()).ok


async def test_models_without_unique_attributes_are_refused(client: dynamoxy.Client) -> None:
    with pytest.raises(TypeError, match="has no unique attributes"):
        await client.model(Legacy).verify_unique()
    with pytest.raises(TypeError, match="has no unique attributes"):
        await client.model(Legacy).repair_unique()
    with pytest.raises(ValueError, match="the report is of Legacy"):
        await client.model(Current).repair_unique(dynamoxy.UniqueReport(model=Legacy, items=0, guards=0))


async def test_service_errors_of_fixes_are_raised_as_they_are() -> None:
    async with testing.memory_client(retry=dynamoxy.RetryPolicy.none()) as client:
        await client.create_tables(Legacy)
        await store_legacy(client, u1="ada@example.com", u2="bob@example.com")
        users = client.model(Current)
        testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=1)
        with pytest.raises(dynamoxy.ThrottlingError):  # not an ExceptionGroup
            await users.repair_unique()
        await users.repair_unique()  # repairs what is left
        assert len(await guards(users)) == 2
        assert (await users.verify_unique()).ok


class Contact(Model, table="contacts"):
    """Two unique values per item: their fixes share the item."""

    contact_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    phone: Attr[str] = field(unique=True)


class LegacyContact(Model, table="contacts"):
    contact_id: Attr[str] = partition_key()
    email: Attr[str]
    phone: Attr[str]


async def test_fixes_that_share_an_item_never_run_at_once(client: dynamoxy.Client) -> None:
    # DynamoDB cancels one of two concurrent transactions on one item (TransactionConflict).
    await client.create_tables(LegacyContact)
    for index in range(5):
        await client.model(LegacyContact).create(
            LegacyContact(contact_id=f"c{index}", email=f"c{index}@example.com", phone=f"+46{index}")
        )
    in_flight: list[set[str]] = []
    overlaps: list[str] = []
    concurrent = 0

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal concurrent
        if request.operation != "TransactWriteItems":
            return await call_next(request)
        operations = request.params["transact_items"]
        keys = {
            operation["key"]["contact_id"] if "key" in operation else operation["item"]["contact_id"]
            for operation in operations
        }
        overlaps.extend(key for busy in in_flight for key in keys & busy)
        in_flight.append(keys)
        concurrent = max(concurrent, len(in_flight))
        try:
            await asyncio.sleep(0)  # lets the other fixes start
            return await call_next(request)
        finally:
            in_flight.remove(keys)

    client.use(record)
    repair = await client.model(Contact).repair_unique()
    assert len(repair.created) == 10
    assert concurrent > 1, "fixes of different items still run at once"
    assert overlaps == []
    assert (await client.model(Contact).verify_unique()).ok


def test_lock_names_do_not_depend_on_the_order_of_key_attributes() -> None:
    from dynamoxy.repository import _lock_name

    owner = {"member_id": "m1", "org_id": "o1", "seq": Decimal("1.0")}  # as a stored _owner map may order it
    key = {"org_id": "o1", "member_id": "m1", "seq": 1}  # schema order
    assert _lock_name(owner) == _lock_name(key)
    assert _lock_name(key) != _lock_name({"org_id": "o1", "member_id": "m2", "seq": 1})


# ---- the format of guard items, and every shape of table and value ----------------------------


class Numbered(Model, table="unique-numbered"):
    """Guard items in a table whose sort key is a number, of text, binary, boolean and Any values."""

    group: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    code: Attr[str | None] = field(default=None, unique=True)
    digest: Attr[bytes | None] = field(default=None, unique=True)
    primary: Attr[bool | None] = field(default=None, unique=True)
    extra: Attr[Any] = field(default="", unique=True)


class Binary(Model, table="unique-binary"):
    group: Attr[str] = partition_key()
    digest: Attr[bytes] = sort_key()
    code: Attr[str] = field(unique=True)


async def test_guard_items_are_stored_in_one_format(client: dynamoxy.Client) -> None:
    # Guard items are a stored format: another version of dynamoxy must find and delete these.
    await client.create_tables(Numbered, Binary)
    numbered, binary = client.model(Numbered), client.model(Binary)
    item = await numbered.create(
        Numbered(group="g", seq=5, code="A", digest=b"\x00\xff", primary=True, extra=Decimal("1.50"))
    )
    owner = {"group": "g", "seq": 5}

    async def stored_guards(repository: dynamoxy.Repository[Any]) -> dict[str, dict[str, Any]]:
        items = await repository.table.scan(consistent=True).all()
        return {item["group"]: item for item in items if item["group"].startswith("_unique#")}

    assert await stored_guards(numbered) == {
        key: {"group": key, "seq": 0, "_type": "_unique", "_owner": owner, "_attribute": attribute}
        for key, attribute in (
            ("_unique#Numbered#code#A", "code"),
            ("_unique#Numbered#digest#b64:AP8=", "digest"),
            ("_unique#Numbered#primary#True", "primary"),
            ("_unique#Numbered#extra#1.5", "extra"),
        )
    }
    with pytest.raises(dynamoxy.UniqueConstraintError) as caught:
        await numbered.create(Numbered(group="g", seq=6, digest=b"\x00\xff", extra="x"))
    assert (caught.value.field, caught.value.value) == ("digest", b"\x00\xff")
    assert (await numbered.verify_unique()).ok
    await numbered.delete(item)
    assert await stored_guards(numbered) == {}

    await binary.create(Binary(group="g", digest=b"d", code="A"))
    key = "_unique#Binary#code#A"
    assert await stored_guards(binary) == {
        key: {
            "group": key,
            "digest": b"_unique",
            "_type": "_unique",
            "_owner": {"group": "g", "digest": b"d"},
            "_attribute": "code",
        }
    }


async def test_values_that_cannot_be_unique_are_reported(client: dynamoxy.Client) -> None:
    await client.create_tables(Numbered)
    numbered = client.model(Numbered)
    raw = {"group": "g", "seq": 1, "extra": ["a"], "code": "A"}
    await numbered.table.put(raw)
    report = await numbered.verify_unique()
    assert not report.ok
    assert [(entry.field, entry.stored, entry.key) for entry in report.invalid] == [
        ("extra", ["a"], {"group": "g", "seq": 1})
    ]
    assert [entry.field for entry in report.missing] == ["code"], "its other values are checked too"
    repair = await numbered.repair_unique(report)
    assert [entry.field for entry in repair.created] == ["code"]
    assert [entry.field for entry in (await numbered.verify_unique()).invalid] == ["extra"], "only the data can fix it"


class Seat(Model, table="seats-claimed", entity=dynamoxy.SortKeyPrefix("seat#")):
    hall: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    code: Attr[str] = field(unique=True)


class SeatBooking(Model, table="seats-claimed", entity=dynamoxy.SortKeyPrefix("seat#booking#")):
    hall: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Guest(Model, table="guests-claimed"):
    guest_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True)


class Host(Model, table="guests-claimed", entity="Host"):
    guest_id: Attr[str] = partition_key()


async def test_guards_of_items_that_other_models_claim_are_released(client: dynamoxy.Client) -> None:
    # The items were stored through the model before the other model of the table was declared.
    await client.create_tables(Seat, SeatBooking, Guest, Host)
    seats, guests = client.model(Seat), client.model(Guest)
    await seats.create(Seat(hall="h", sk="seat#1", code="A"))
    await guests.create(Guest(guest_id="g1", code="A"))
    booking = {"hall": "h", "sk": "seat#booking#1"}
    await client.table("seats-claimed").put({**booking, "code": "B"})
    await client.table("seats-claimed").put(guard_item(dynamoxy.schema_of(Seat), Seat.code.spec, "B", booking))
    await client.table("guests-claimed").put({"guest_id": "g2", "_type": "Host", "code": "B"})
    await client.table("guests-claimed").put(
        guard_item(dynamoxy.schema_of(Guest), Guest.code.spec, "B", {"guest_id": "g2"})
    )
    for repository in (seats, guests):
        [orphan] = (await repository.verify_unique()).orphaned
        assert orphan.reason == "owner missing"
        repair = await repository.repair_unique()
        assert (len(repair.deleted), repair.skipped) == (1, ())
        assert (await repository.verify_unique()).ok
    # An item that no model claims, as one not migrated to the prefix yet, keeps its value.
    old = {"hall": "h", "sk": "chair#1"}
    await client.table("seats-claimed").put({**old, "code": "C"})
    await client.table("seats-claimed").put(guard_item(dynamoxy.schema_of(Seat), Seat.code.spec, "C", old))
    repair = await seats.repair_unique()
    assert (repair.deleted, len(repair.skipped)) == ((), 1)
    await seats.create(Seat(hall="h", sk="seat#2", code="B"))  # the value is free again
    await guests.create(Guest(guest_id="g3", code="B"))


# ---- what changed between the scan and the fix ------------------------------------------------------


class Badge(Model, table="members", entity="Badge"):
    """Its unique value may be missing: an item without one is the owner of no guard."""

    org_id: Attr[str] = partition_key()
    member_id: Attr[str] = sort_key()
    code: Attr[str | None] = field(default=None, unique=True)
    old: Attr[str | None] = field(default=None)


MEMBER = {"org_id": "o1", "member_id": "m1"}


def stored(entity: str | None, **values: Any) -> dict[str, Any]:
    return {**MEMBER, **({"_type": entity} if entity else {}), **values}


async def guard_owners(repository: dynamoxy.Repository[Any]) -> list[Any]:
    items = await repository.table.scan(consistent=True).all()
    return [item["_owner"]["member_id"] for item in items if item.get("_type") == "_unique"]


@pytest.mark.parametrize(
    ("now", "created"),
    [
        (stored("Member", email="ada@example.com"), True),
        (stored("Member", email="new@example.com"), False),
        (stored("Member"), False),
        (stored("Note", email="ada@example.com"), False),  # another entity's item with the key and the value
        (None, False),
    ],
    ids=["unchanged", "another value", "no value", "another entity", "deleted"],
)
async def test_a_missing_guard_is_created_for_the_item_of_the_scan_only(
    client: dynamoxy.Client, now: dict[str, Any] | None, created: bool
) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    await members.table.put(stored("Member", email="ada@example.com"))
    report = await members.verify_unique()
    assert len(report.missing) == 1
    await (members.table.put(now) if now is not None else members.table.delete(MEMBER))
    repair = await members.repair_unique(report)
    assert (len(repair.created), len(repair.skipped)) == (int(created), int(not created))
    assert await guard_owners(members) == ["m1"] * created


@pytest.mark.parametrize(
    ("then", "now", "deleted"),
    [
        (None, None, True),
        (None, stored("Badge", code="A1"), False),  # stored again: its value is unique again
        (None, stored("Badge"), False),
        (None, stored("Note", email="x"), True),  # another entity's item under the key owns nothing
        (stored("Badge"), stored("Badge"), True),
        (stored("Badge"), stored("Badge", code=None), True),  # DynamoDB's NULL reads as no value too
        (stored("Badge"), stored("Badge", code="A1"), False),
        (stored("Badge", code=None), stored("Badge"), True),
        (stored("Badge", code="B2"), stored("Badge", code="B2"), True),
        (stored("Badge", code="B2"), stored("Badge", code="A1"), False),
        (stored("Badge", code="B2"), stored("Badge", code="C3"), False),
        (stored("Badge", code="B2"), None, False),
    ],
)
async def test_an_orphaned_guard_is_deleted_while_its_owner_is_as_the_scan_saw_it(
    client: dynamoxy.Client, then: dict[str, Any] | None, now: dict[str, Any] | None, deleted: bool
) -> None:
    await client.create_tables(Badge)
    badges = client.model(Badge)

    async def store(item: dict[str, Any] | None) -> None:
        await (badges.table.put(item) if item is not None else badges.table.delete(MEMBER))

    await badges.create(Badge(org_id="o1", member_id="m1", code="A1"))
    await store(then)  # by another tool, which leaves the guard
    report = dataclasses.replace(await badges.verify_unique(), missing=())  # a new value lacks its guard too
    assert len(report.orphaned) == 1
    await store(now)
    repair = await badges.repair_unique(report)
    assert (len(repair.deleted), len(repair.skipped)) == (int(deleted), int(not deleted))
    assert await guard_owners(badges) == ["m1"] * (not deleted)


async def test_guards_of_a_field_that_is_unique_no_more_go_whatever_their_owner_holds(client: dynamoxy.Client) -> None:
    await client.create_tables(Badge)
    badges = client.model(Badge)
    guard = {"org_id": "_unique#Badge#old#x", "member_id": "_unique", "_type": "_unique"}
    await badges.table.put({**guard, "_attribute": "old", "_owner": MEMBER})
    await badges.table.put(stored("Badge", old="x"))
    report = await badges.verify_unique()
    assert [(one.reason, one.owner_found) for one in report.orphaned] == [("not unique", True)]
    await badges.table.put(stored("Badge", old="y"))
    assert len((await badges.repair_unique(report)).deleted) == 1
    assert await guard_owners(badges) == []


@pytest.mark.parametrize("owner", [{"org_id": "o2", "member_id": "m1"}, {"org_id": "o1"}, None])
async def test_a_guard_that_has_another_owner_now_is_left_to_it(
    client: dynamoxy.Client, owner: dict[str, Any] | None
) -> None:
    """Also one whose owner's key was incomplete at the scan, and is complete now."""
    await client.create_tables(Badge)
    badges = client.model(Badge)
    await badges.create(Badge(org_id="o1", member_id="m1", code="A1"))
    await badges.table.delete(MEMBER)
    [guard] = [item for item in await badges.table.scan().all() if item["_type"] == "_unique"]
    complete = guard["_owner"]
    changed = {name: value for name, value in {**guard, "_owner": owner}.items() if value is not None}
    whole = owner is not None and len(owner) == 2
    await badges.table.put(guard if whole else changed)
    report = await badges.verify_unique()
    assert [one.reason for one in report.orphaned] == ["owner missing" if whole else "no owner"]
    await badges.table.put(changed if whole else {**guard, "_owner": complete})
    assert len((await badges.repair_unique(report)).skipped) == 1


@pytest.mark.parametrize("lost", ["the answer", "the request", "the answer and the read"])
@pytest.mark.parametrize("missing", [True, False], ids=["missing", "orphaned"])
async def test_a_fix_whose_answer_is_lost_is_settled_by_reading_the_guard(missing: bool, lost: str) -> None:
    async with testing.memory_client(tables=(Member,), retry=dynamoxy.RetryPolicy.none()) as client:
        members = client.model(Member)
        if missing:
            await members.table.put(stored("Member", email="ada@example.com"))
        else:
            await members.create(Member(org_id="o1", member_id="m1", email="ada@example.com"))
            await members.table.delete(MEMBER)
        report = await members.verify_unique()

        async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "GetItem":
                assert request.params["consistent_read"], "an older answer of the guard would mislead"
                if lost == "the answer and the read":
                    raise dynamoxy.TransportError("no connection")
            if request.operation == "TransactWriteItems":
                if lost != "the request":
                    await call_next(request)
                raise dynamoxy.WriteOutcomeUnknownError("connection lost")
            return await call_next(request)

        client.use(lose)
        if lost == "the answer":
            repair = await members.repair_unique(report)
            assert (len(repair.created), len(repair.deleted)) == (int(missing), int(not missing))
        else:
            with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="connection lost") as caught:
                await members.repair_unique(report)
            if lost == "the request" and not missing:
                assert caught.value.item is not None, "the guard as it is stored"
        kept = [item for item in testing.items(client, Member) if item["_type"] == "_unique"]
        assert bool(kept) == ((lost == "the request") != missing)


async def test_no_fix_starts_once_one_has_failed() -> None:
    async with testing.memory_client(tables=(Legacy,), retry=dynamoxy.RetryPolicy.none()) as client:
        await store_legacy(client, **{f"u{n:02}": f"u{n}@example.com" for n in range(40)})
        fault = testing.inject_fault(client, operation="TransactWriteItems", error="access_denied", times=None)
        with pytest.raises(dynamoxy.AccessDeniedError):
            await client.model(Current).repair_unique()
        assert 1 <= fault.triggered <= 16, "those that ran alongside it"


# ---- values that several items hold, whose guard's owner is gone (#555) ----------------------


class Desk(Model, table="unique-desks", entity="Desk"):
    """A plain unique value, and one that is rendered from two fields."""

    office: Attr[str] = partition_key()
    number: Attr[int] = sort_key()
    floor: Attr[int] = field(default=0)
    name: Attr[str] = field(default="")
    place: Attr[str] = field(template="{floor}#{name}", unique=True)
    code: Attr[str | None] = field(default=None, unique=True)


def desk_key(number: int) -> dict[str, Any]:
    return {"office": "o", "number": number}


async def store_desk(desks: dynamoxy.Repository[Desk], number: int, code: str, name: str) -> None:
    """Stores a desk as another tool does, without guards."""
    item = {**desk_key(number), "_type": "Desk", "floor": 1, "name": name, "place": f"1#{name}", "code": code}
    await desks.table.put(item)


async def desk_guards(desks: dynamoxy.Repository[Desk]) -> dict[str, Any]:
    items = await desks.table.scan(consistent=True).all()
    return {item["office"]: item.get("_owner") for item in items if item["office"].startswith("_unique#")}


async def owned(desks: dynamoxy.Repository[Desk]) -> dict[str, Any]:
    """The guards whose owner holds their value: no repair may free one, or give it to another item."""
    items = await desks.table.scan(consistent=True).all()
    values = {
        (f"_unique#Desk#{name}#{item[name]}", item["number"])
        for item in items
        for name in ("place", "code")
        if item.get("_type") == "Desk" and item.get(name) is not None
    }
    return {
        guard: owner
        for guard, owner in (await desk_guards(desks)).items()
        if isinstance(owner, dict) and owner.get("office") == "o" and (guard, owner.get("number")) in values
    }


async def repair(desks: dynamoxy.Repository[Desk], **options: Any) -> dynamoxy.UniqueRepair:
    before = await owned(desks)
    done = await desks.repair_unique(**options)
    after = await owned(desks)
    assert before.items() <= after.items(), "it took a guard from the item that owned it"
    return done


async def follow_the_guide(desks: dynamoxy.Repository[Desk], how: str) -> None:
    """The steps of docs/guides/constraints-and-concurrency.md, from the second one on."""
    await repair(desks, skip_duplicates=True)
    changes = 0
    for duplicate in (await desks.verify_unique()).duplicates:
        keys = sorted(duplicate.keys, key=lambda key: (key != duplicate.owner, key["number"]))  # the owner first
        for key in keys[:-1]:
            changes += 1
            desk = await desks.get(Desk.office.eq("o"), Desk.number.eq(key["number"]), consistent=True)
            if desk is None or getattr(desk, duplicate.field) != duplicate.value:
                continue  # changed with its other value
            name = {"place": "name", "code": "code"}[duplicate.field]
            match how:
                case "delete":
                    await desks.delete(desk)
                case "save":
                    setattr(desk, name, f"new{changes}")
                    await desks.save(desk)
                case _:
                    await desks.update(key, getattr(Desk, name).set(f"new{changes}"))
    for _ in range(3):
        done = await repair(desks)
        if not done.skipped and not done.duplicates:
            break
    assert (await desks.verify_unique()).ok
    guarded = await desk_guards(desks)
    assert await owned(desks) == guarded
    for number, item in enumerate(await desks.scan(consistent=True).all()):
        with pytest.raises(dynamoxy.UniqueConstraintError):
            await desks.create(Desk(office="o", number=900 + number, name=f"x{number}", code=item.code))
        with pytest.raises(dynamoxy.UniqueConstraintError):
            await desks.create(Desk(office="o", number=900 + number, floor=item.floor, name=item.name))


UNREADABLE: dict[str, Any] = {
    "missing": None,
    "text": "desk 0",
    "empty": {},
    "half a key": {"office": "o"},
    "another key": {"id": "o"},
    "another type": {"office": "o", "number": "0"},
    "an empty text": {"office": "", "number": 0},
    "more than a key": {"office": "o", "number": 0, "floor": 1},
}


@pytest.mark.parametrize("how", ["update", "save", "delete"])
@pytest.mark.parametrize("holders", [1, 2, 3])
@pytest.mark.parametrize("state", ["owner gone", "owner changed", "owner holds it", *UNREADABLE])
async def test_the_steps_of_the_guide_resolve_duplicates_from_every_state(
    client: dynamoxy.Client, state: str, holders: int, how: str
) -> None:
    await client.create_tables(Desk)
    desks = client.model(Desk)
    await desks.create(Desk(office="o", number=0, floor=1, name="a", code="a"))
    match state:
        case "owner gone":  # by Time to Live, or another tool
            await desks.table.delete(desk_key(0))
        case "owner changed":
            await store_desk(desks, 0, "other", "other")
        case "owner holds it":
            pass
        case _:
            await desks.table.delete(desk_key(0))
            for guard in await desk_guards(desks):
                owner = dynamoxy.F("_owner")
                key = {"office": guard, "number": 0}
                recorded = UNREADABLE[state]
                await desks.table.update(key, owner.remove() if recorded is None else owner.set(recorded))
    for number in range(1, holders + 1):
        await store_desk(desks, number, "a", "a")
    report = await desks.verify_unique()
    several = holders > 1 or state == "owner holds it"
    assert len(report.duplicates) == (2 if several else 0)
    if state == "owner holds it":
        assert not report.orphaned
        assert all(duplicate.owner == desk_key(0) for duplicate in report.duplicates)
    else:
        reasons = {"owner gone": "owner missing", "owner changed": "owner changed"}
        assert {one.field: (one.reason, one.holder) for one in report.orphaned} == {
            name: (reasons.get(state, "no owner"), None if several else desk_key(1)) for name in ("place", "code")
        }
        if several:
            with pytest.raises(dynamoxy.UniqueConstraintError, match=r"repair_unique\(skip_duplicates=True\)"):
                await desks.delete((Desk.office.eq("o"), Desk.number.eq(1)))
            with pytest.raises(ValueError, match="skip_duplicates=True"):
                await desks.repair_unique()
    await follow_the_guide(desks, how)


@pytest.mark.parametrize("late", [False, True])  # after the scan, or as the first fix is on its way
@pytest.mark.parametrize(
    "meanwhile",
    [
        "owner returns",
        "owner is deleted",
        "holder frees it",
        "holder is deleted",
        "another holder",
        "guard deleted",
        "value taken",
    ],
)
@pytest.mark.parametrize("state", ["owner gone", "owner changed"])
@pytest.mark.parametrize("holders", [1, 2])
async def test_a_repair_next_to_other_writers_takes_no_value_from_its_owner(
    client: dynamoxy.Client, state: str, holders: int, meanwhile: str, *, late: bool
) -> None:
    await client.create_tables(Desk)
    desks = client.model(Desk)
    await desks.create(Desk(office="o", number=0, floor=1, name="a", code="a"))
    if state == "owner gone":
        await desks.table.delete(desk_key(0))
    else:
        await store_desk(desks, 0, "other", "other")
    for number in range(1, holders + 1):
        await store_desk(desks, number, "a", "a")
    report = await desks.verify_unique()

    async def write() -> dict[str, Any]:
        """Another writer's change; the guards that are owned by the item that holds their value then."""
        match meanwhile:
            case "owner returns":
                await store_desk(desks, 0, "a", "a")
            case "owner is deleted":
                await desks.table.delete(desk_key(0))
            case "holder frees it":
                await store_desk(desks, 1, "free", "free")
            case "holder is deleted":
                await desks.table.delete(desk_key(1))
            case "another holder":
                await store_desk(desks, 9, "a", "a")
            case _:
                for guard in await desk_guards(desks):
                    await desks.table.delete({"office": guard, "number": 0})
                if meanwhile == "value taken":
                    await desks.create(Desk(office="o", number=5, floor=1, name="a", code="a"))
        return await owned(desks)

    before: dict[str, Any] = {}
    written = False

    async def between(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal before, written
        if request.operation == "TransactWriteItems" and not written:
            written = True
            before = await write()
        return await call_next(request)

    if late:
        remove = client.use(between)
        await desks.repair_unique(report, skip_duplicates=True)
        remove()
        assert written
    else:
        before = await write()
        await desks.repair_unique(report, skip_duplicates=True)
    after = await owned(desks)
    assert before.items() <= after.items()
    assert len(before) == (2 if meanwhile in ("owner returns", "value taken") else 0)
    await follow_the_guide(desks, "update")


async def test_a_new_item_may_take_a_value_whose_stale_guard_is_gone(client: dynamoxy.Client) -> None:
    """Then it owns the value: the others give theirs up, or it does."""
    await client.create_tables(Desk)
    desks = client.model(Desk)
    await desks.create(Desk(office="o", number=0, floor=1, name="a", code="a"))
    await desks.table.delete(desk_key(0))
    for number in (1, 2):
        await store_desk(desks, number, "a", "a")
    planned = await desks.repair_unique(skip_duplicates=True, dry_run=True)
    assert (len(planned.deleted), len(await desk_guards(desks))) == (2, 2)
    done = await repair(desks, skip_duplicates=True)
    assert (len(done.deleted), done.created, done.reassigned, done.skipped) == (2, (), (), ())
    assert len(done.duplicates) == 2
    assert not await desk_guards(desks), "none of the holders owns it"
    await desks.create(Desk(office="o", number=3, floor=1, name="a", code="a"))
    report = await desks.verify_unique()
    assert [duplicate.owner for duplicate in report.duplicates] == [desk_key(3)] * 2
    assert (await repair(desks, skip_duplicates=True)).deleted == ()
    await follow_the_guide(desks, "update")
