r"""Items of every kind as a release stored them (``tests/stored/<release>.json``), and what they hold.

Stored formats are API (docs/adr/0008): an item that a release wrote stays readable by the later ones.
``tests/integration/test_stored_items.py`` reads the items of every file with the code as it is now.

A file is written by the release itself, from PyPI, on its in-memory backend, and never changed after::

    uv run --isolated --no-project --with 'dynamoxy[pydantic]==0.8.1' \
        python tests/stored_items.py > tests/stored/0.8.1.json

So this module uses only what every release since 0.8.1 has, or asks whether the release has it, and the
models and samples it holds keep their meaning. A file names the samples it holds: a release that stores
something new adds samples and a file of its own (0.9: cursors of scan segments, and sealed ones).
"""

from __future__ import annotations

import asyncio
import enum
import inspect
import json
import sys
import uuid
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, RootModel

import dynamoxy
from dynamoxy import (
    Attr,
    Document,
    GlobalIndex,
    Model,
    PydanticModel,
    created_at,
    field,
    partition_key,
    sort_key,
    testing,
    ttl,
    updated_at,
    version,
)
from dynamoxy.codecs import AnyCodec, DateTimeCodec, JsonCodec


class Color(enum.StrEnum):
    RED = "red"
    BLUE = "blue"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 10


class Part(Document):
    number: Attr[int]
    price: Attr[Decimal | None] = field(default=None)
    made: Attr[datetime | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)


class Machine(Document):
    main: Attr[Part]
    spares: Attr[list[Part]] = field(default_factory=list)
    by_place: Attr[dict[str, Part]] = field(default_factory=dict)


class Everything(Model, table="everything"):
    """A field of every codec."""

    name: Attr[str] = partition_key()
    number: Attr[int] = sort_key()
    text: Attr[str] = field(default="")
    integer: Attr[int] = field(default=0)
    real: Attr[float] = field(default=0.0)
    decimal: Attr[Decimal] = field(default=Decimal(0))
    flag: Attr[bool] = field(default=False)
    data: Attr[bytes] = field(default=b"")
    at: Attr[datetime | None] = field(default=None)
    at_z: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("iso_z"))
    at_epoch: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("epoch"))
    at_epoch_ms: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("epoch_ms"))
    day: Attr[date | None] = field(default=None)
    duration: Attr[timedelta | None] = field(default=None)
    identifier: Attr[uuid.UUID | None] = field(default=None)
    color: Attr[Color | None] = field(default=None)
    level: Attr[Level | None] = field(default=None)
    literal: Attr[Literal["a", 2] | None] = field(default=None)
    anything: Attr[Any] = field(default="-")
    floats: Attr[Any] = field(default="-", codec=AnyCodec(numbers="float"))
    json_value: Attr[dynamoxy.JsonValue] = field(default=None)
    json_text: Attr[dict[str, Any] | None] = field(default=None, codec=JsonCodec())
    union: Attr[str | int | Decimal | None] = field(default=None)
    texts: Attr[list[str]] = field(default_factory=list)
    optional_integers: Attr[list[int | None]] = field(default_factory=list)
    times: Attr[list[datetime]] = field(default_factory=list)
    numbers: Attr[tuple[int, ...]] = field(default=())
    text_set: Attr[set[str]] = field(default_factory=set)
    integer_set: Attr[set[int]] = field(default_factory=set)
    decimal_set: Attr[set[Decimal]] = field(default_factory=set)
    data_set: Attr[frozenset[bytes]] = field(default=frozenset())
    identifier_set: Attr[set[uuid.UUID]] = field(default_factory=set)
    counts: Attr[dict[str, int]] = field(default_factory=dict)
    nested: Attr[dict[str, dict[str, list[Decimal]]]] = field(default_factory=dict)
    machine: Attr[Machine | None] = field(default=None)
    renamed: Attr[str | None] = field(default=None, attribute_name="re-named")
    created: Attr[datetime] = created_at()
    updated: Attr[datetime] = updated_at()
    revision: Attr[str] = version()
    expires: Attr[datetime | None] = ttl(default=None)


class Reading(Model, table="readings", datetime_format="iso_z"):
    """Keys that are not text the application chose: a timestamp and binary."""

    at: Attr[datetime] = partition_key()
    sensor: Attr[bytes] = sort_key()
    seen: Attr[datetime] = updated_at()


class Tick(Model, table="ticks", datetime_format="epoch_ms", write_ids=False):
    """Number keys, epoch timestamps, and no write id."""

    at: Attr[datetime] = partition_key()
    price: Attr[Decimal] = sort_key()
    seen: Attr[datetime] = updated_at(format="epoch")


class Person(Model, table="people"):
    """Guard items for a value of each key type, and for a derived one."""

    person_id: Attr[str] = partition_key()
    tenant: Attr[str] = field(default="t1")
    email: Attr[str] = field(unique=True)
    badge: Attr[int | None] = field(default=None, unique=True)
    share: Attr[Decimal | None] = field(default=None, unique=True)
    secret: Attr[bytes | None] = field(default=None, unique=True)
    joined: Attr[datetime | None] = field(default=None, unique=True)
    tenant_email: Attr[str] = field(template=dynamoxy.KeyTemplate("{tenant}#{email}"), unique=True)
    revision: Attr[str] = version()


class Customer(Model, table="shop", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    email: Attr[str | None] = field(default=None, unique=True)


class Order(Model, table="shop", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{placed_at:%Y-%m}#{number:06d}")
    customer_id: Attr[str]
    number: Attr[int]
    placed_at: Attr[datetime]
    status: Attr[Color | None] = field(default=None)
    amount: Attr[Decimal] = field(default=Decimal("1.50"))
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    gsi1sk: Attr[str] = field(template="{placed_at}|{amount}")

    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)


class Round(Model, table="plans", entity=dynamoxy.SortKeyPrefix("round#")):
    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Plan(Model, table="plans", entity=dynamoxy.FieldValue("record_type", "plan")):
    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    record_type: Attr[str] = field(template="plan")


class Remark(Model, table="plans"):
    """The table's other rows: no entity."""

    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Address(BaseModel):
    street: str
    since: datetime | None = None
    codes: list[int] = []


class Loose(BaseModel):
    model_config = ConfigDict(extra="allow")
    known: int = 0


class Tags(RootModel[list[str]]):
    pass


class Account(PydanticModel, table="accounts"):
    account_id: Annotated[str, dynamoxy.PartitionKey()]
    sk: Annotated[str, dynamoxy.SortKey(template="V#{number:04d}")] = ""
    number: int = 0
    handle: Annotated[str, dynamoxy.Unique()]
    nickname: str = Field(default="", alias="nickName")
    stored_as: Annotated[int, dynamoxy.AttributeName("stored-as")] = 3
    address: Address | None = None
    addresses: dict[str, Address] = Field(default_factory=dict)
    loose: Loose | None = None
    tags: Tags | None = None
    credit: Decimal = Decimal(0)
    settings: Annotated[dict[str, Any] | None, dynamoxy.UseCodec(JsonCodec())] = None
    created: Annotated[datetime | None, dynamoxy.CreatedAt("iso_z")] = None
    updated: Annotated[datetime | None, dynamoxy.UpdatedAt()] = None
    revision: Annotated[str | None, dynamoxy.Version()] = None
    expires: Annotated[datetime | None, dynamoxy.TTL()] = None


class Extra(PydanticModel, table="extras"):
    model_config = ConfigDict(extra="allow", validate_assignment=True, use_enum_values=True)
    extra_id: Annotated[str, dynamoxy.PartitionKey()]
    color: Color = Color.RED


MODELS: tuple[type[Any], ...] = (
    Everything,
    Reading,
    Tick,
    Person,
    Customer,
    Order,
    Round,
    Plan,
    Remark,
    Account,
    Extra,
)
#: Fields each write sets by itself: what they hold differs from run to run.
AUTOMATIC = frozenset({"created", "updated", "revision", "seen"})

AT = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)
SECOND, MILLISECOND = AT.replace(microsecond=0), AT.replace(microsecond=678000)
ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
LOW, HIGH = datetime(1, 1, 1, tzinfo=UTC), datetime.max.replace(tzinfo=UTC)

#: What the sealed cursors of the files are sealed with.
CURSOR_SECRET = "a secret of the stored cursors of tests"

#: Attributes that no model declares, which another writer added to every item: writes keep them.
UNDECLARED: dict[str, Any] = {"legacy": {"set": {"a", "b"}, "null": None, "list": [b"\x00\x01", Decimal("1.5")]}}


def samples() -> dict[str, Any]:
    """An unsaved instance for each stored item, by the name it has in the files."""

    def everything(number: int, **values: Any) -> Everything:
        return Everything(name="n", number=number, **values)

    return {
        "defaults": everything(1),
        "scalars": everything(
            2, text="héllo ☃\x00", integer=-5, real=1.5, decimal=Decimal("1.50"), flag=True, data=b"\x00\xff"
        ),
        "times": everything(
            3,
            at=AT,
            at_z=AT.astimezone(timezone(timedelta(hours=5, minutes=30))),
            at_epoch=SECOND,
            at_epoch_ms=MILLISECOND,
            day=date(2026, 2, 28),
            duration=timedelta(days=-1, microseconds=1),
            times=[AT],
            expires=SECOND,
        ),
        "first times": everything(4, at=LOW, at_z=LOW, at_epoch=LOW, at_epoch_ms=LOW, day=date.min),
        "last times": everything(5, at=HIGH, at_z=HIGH, at_epoch=HIGH.replace(microsecond=0), day=date.max),
        "large numbers": everything(6, integer=10**37 + 1, decimal=Decimal("9." + "9" * 37 + "E+125"), real=1.5e125),
        "small numbers": everything(7, integer=-(10**38 - 1), decimal=Decimal("1E-130"), real=-1e-130),
        "choices": everything(8, color=Color.BLUE, level=Level.HIGH, literal=2, identifier=ID),
        "any": everything(
            9,
            anything={"n": None, "l": [1, Decimal("2.5"), "", b"", True, {"e": {}}], "s": {"x", "y"}, "i": {1, 2}},
            floats={"f": 1.5, "l": [1, 2.25]},
            json_value={"a": [1, 2.5, None, True, {"b": ""}], "big": 10**30},
            json_text={"z": 1, "a": [1.5, None, {"é": "☃"}]},
            union=Decimal("1.1"),
        ),
        "collections": everything(
            10,
            texts=["", "a"],
            optional_integers=[1, None],
            numbers=(3, 2, 1),
            text_set={"b", "a"},
            integer_set={3, 1},
            decimal_set={Decimal("1.0"), Decimal("2.50")},
            data_set=frozenset({b"b", b"a"}),
            identifier_set={ID},
            counts={"a": 1, "a b": 2, "#x.y": 3},
            nested={"a": {"b": [Decimal("1.10")]}},
            renamed="r",
        ),
        "documents": everything(
            11,
            machine=Machine(
                main=Part(number=1, price=Decimal("2.0"), made=AT, tags={"q"}),
                spares=[Part(number=2)],
                by_place={"shelf#1": Part(number=3)},
            ),
        ),
        "reading": Reading(at=AT, sensor=b"\x00\xff"),
        "tick": Tick(at=MILLISECOND, price=Decimal("-1.50")),
        "person": Person(person_id="p1", email="a@x"),
        "person with every value": Person(
            person_id="p2", email="B@x é", badge=5, share=Decimal("5.0"), secret=b"\x00\xff", joined=AT
        ),
        "person with a long value": Person(person_id="p3", email="x" * 900),
        "customer": Customer(customer_id="c1", email="c@x"),
        "customer without email": Customer(customer_id="c2"),
        "order": Order(customer_id="c1", number=7, placed_at=AT, status=Color.RED),
        "order outside the index": Order(customer_id="c1", number=8, placed_at=AT, amount=Decimal(100)),
        "round": Round(plan_id="p1", sk="round#1"),
        "plan": Plan(plan_id="p1", sk="plan"),
        "remark": Remark(plan_id="p1", sk="zzz"),
        "account": Account(account_id="a1", handle="h1"),
        "account with every value": Account(
            account_id="a2",
            number=12,
            handle="h2",
            nickName="nick",
            stored_as=9,
            address=Address(street="s", since=AT, codes=[1]),
            addresses={"home": Address(street="")},
            loose=Loose.model_validate({"known": 1, "more": {"x": [1, "y"]}}),
            tags=Tags(["a", "b"]),
            credit=Decimal("10.10"),
            settings={"b": 1, "a": None},
            expires=SECOND,
        ),
        "extra": Extra.model_validate({"extra_id": "e1", "color": "blue", "bonus": 5, "map": {"a": [1]}}),
    }


async def _store() -> dict[str, Any]:
    """The items of every sample and the cursors of some reads, as the installed release stores them."""
    client = testing.memory_client()
    await client.create_tables(*MODELS)
    for sample in samples().values():
        repository = client.model(type(sample))
        await repository.create(sample)
        table = repository.table
        (stored,) = await table.batch_get([sample.primary_key()])
        await table.put({**stored, **UNDECLARED})
    everything, shop = client.table("everything"), client.table("shop")
    cursors = {
        "query": (await everything.query(dynamoxy.F("name") == "n").limit(4).page()).cursor,
        "index": (await shop.query(dynamoxy.F("gsi1pk") == "STATUS#red", index="gsi1").limit(1).page()).cursor,
        "scan": (await client.model(Everything).scan().limit(4).page()).cursor,
    }
    if "cursor_secret" in inspect.signature(dynamoxy.Client.__init__).parameters:  # since 0.9
        cursors["segment"] = await _segment_cursor(client)
        sealing = testing.memory_client(store=client.store, cursor_secret=CURSOR_SECRET)
        read = sealing.model(Everything).query(Everything.name.eq("n"))
        cursors["sealed query"] = (await read.limit(4).page()).cursor
        orders = sealing.table("shop").query(dynamoxy.F("gsi1pk") == "STATUS#red", index="gsi1")
        cursors["sealed index"] = (await orders.limit(1).page()).cursor
        cursors["sealed scan"] = (await sealing.model(Everything).scan().limit(4).page()).cursor
        cursors["sealed segment"] = await _segment_cursor(sealing)
    tables = sorted({client.model(model).table.name for model in MODELS})
    return {
        "release": dynamoxy.__version__,
        "samples": sorted(samples()),
        "tables": {name: _in_order(await client.table(name).scan().all()) for name in tables},
        "cursors": cursors,
    }


async def _segment_cursor(client: dynamoxy.Client) -> str | None:
    """A cursor of the first of two scan segments that has more than one item."""
    for segment in range(2):
        cursor = (await client.model(Everything).scan().segment(segment, 2).limit(1).page()).cursor
        if cursor is not None:
            return f"{segment} {cursor}"
    return None


def _in_order(items: list[dict[str, Any]]) -> list[Any]:
    from dynamoxy import _core

    wire = [_core.to_wire(item, base64_binary=True) for item in items]
    for item in wire:
        _sort_sets(item)
    return sorted(wire, key=lambda item: json.dumps(item, sort_keys=True))


def _sort_sets(value: Any) -> None:
    """Sorts the members of sets, which have no order, so that a file does not change from run to run."""
    if isinstance(value, dict):
        for name, member in value.items():
            if name in ("SS", "NS", "BS") and isinstance(member, list):
                member.sort()
            else:
                _sort_sets(member)
    elif isinstance(value, list):
        for member in value:
            _sort_sets(member)


if __name__ == "__main__":
    json.dump(asyncio.run(_store()), sys.stdout, indent=1, sort_keys=True, ensure_ascii=False)
    print()
