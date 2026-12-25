"""Items that earlier releases stored are read, written and deleted by this one (stored formats are API).

``tests/stored_items.py`` holds the models and the samples, and says how a release's file is made.
"""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

import dynamoxy
from dynamoxy import _core
from dynamoxy.table import definitions_for
from tests import stored_items
from tests.stored_items import Color, Everything, Order

FILES = sorted((Path(__file__).parents[1] / "stored").glob("*.json"))
SAMPLES = stored_items.samples()
#: Attributes that every write sets anew: the write id, versions and the time of the write.
SET_BY_WRITES = {"_wid", "revision", "updated", "seen"}

type Items = dict[tuple[str, str], dict[str, Any]]


@pytest.fixture(params=FILES, ids=lambda path: path.stem)
def stored(request: pytest.FixtureRequest) -> dict[str, Any]:
    """What a release stored."""
    contents: dict[str, Any] = json.loads(request.param.read_text(encoding="utf-8"))
    assert contents["release"] == request.param.stem
    return contents


@pytest.fixture
async def shop(client: dynamoxy.Client, stored: dict[str, Any]) -> dynamoxy.Client:
    """A client whose tables hold a release's items, without Time to Live: some expired, and MiniStack deletes those."""
    for definition in definitions_for(stored_items.MODELS):
        await client.table(definition.name).create_from(replace(definition, ttl_attribute=None))
    for table, items in stored["tables"].items():
        await client.table(table).batch_write(puts=[_core.from_wire(item) for item in items])
    return client


async def items_of(client: dynamoxy.Client, stored: dict[str, Any]) -> Items:
    """Every item of the tables, guard items included, by its table and key."""
    found: Items = {}
    for name in stored["tables"]:
        table = client.table(name)
        description = await table.describe()
        keys = [key for key in (description.partition_key, description.sort_key) if key is not None]
        for item in await table.scan().all():
            found[name, repr([item[key] for key in keys])] = item
    return found


def plain(value: Any) -> Any:
    """A field's value for comparing: nested models as their values, with the types of everything."""
    if isinstance(value, dynamoxy.Document):
        return type(value), plain(value.to_dict())
    if isinstance(value, BaseModel):
        # Members that no field declares are not shown; test_saves_store_items_as_they_were checks that they stay.
        return type(value), {name: plain(getattr(value, name)) for name in type(value).model_fields}
    if isinstance(value, dict):
        return {key: plain(member) for key, member in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value), [plain(member) for member in value]
    return type(value), value


def values_of(instance: Any) -> dict[str, Any]:
    """The values of an instance, but for those each write sets."""
    names = [name for name in dynamoxy.schema_of(type(instance)).fields if name not in stored_items.AUTOMATIC]
    return {name: plain(getattr(instance, name)) for name in names}


def expected_of(sample: Any) -> dict[str, Any]:
    """The values that reading the stored ``sample`` gives: its own, and those of templates, which a write renders."""
    rendered = sample.to_item()
    fields = dynamoxy.schema_of(type(sample)).fields
    derived = {name: plain(rendered.get(spec.attribute)) for name, spec in fields.items() if spec.template is not None}
    return {**values_of(sample), **derived}


def form_of(value: Any) -> Any:
    """How a value that each write sets anew is stored: its type and layout (``0000-00-00T...``, digits)."""
    return type(value), re.sub(r"[0-9a-f]", "0", str(value))


def with_forms(items: Items) -> Items:
    """``items`` with the form of the attributes that each write sets anew in the place of their values."""
    return {
        key: {name: form_of(value) if name in SET_BY_WRITES else value for name, value in item.items()}
        for key, item in items.items()
    }


def instant(stored_value: Any) -> datetime:
    """The time that a stored timestamp is, read without dynamoxy's codecs: ISO text or epoch seconds."""
    if isinstance(stored_value, str):
        return datetime.fromisoformat(stored_value)
    return datetime.fromtimestamp(int(stored_value), UTC)


async def load(client: dynamoxy.Client, name: str) -> Any:
    sample = SAMPLES[name]
    return await client.model(type(sample)).get_or_raise(sample.primary_key())


def test_there_are_files() -> None:
    assert {"0.8.1", "0.9.1"} <= {path.stem for path in FILES}


@pytest.mark.parametrize("name", SAMPLES)
async def test_items_read_as_they_were_written(name: str, shop: dynamoxy.Client, stored: dict[str, Any]) -> None:
    if name not in stored["samples"]:
        pytest.skip("this release did not store it")
    sample = SAMPLES[name]
    instance = await load(shop, name)
    expected = expected_of(sample)
    assert values_of(instance) == expected
    (item,) = await shop.model(type(sample)).table.batch_get([sample.primary_key()])
    for automatic in stored_items.AUTOMATIC & set(dynamoxy.schema_of(type(sample)).fields):
        written = item[automatic]
        assert getattr(instance, automatic) == (written if automatic == "revision" else instant(written))
    scanned = [
        item for item in await shop.model(type(sample)).scan().all() if item.primary_key() == sample.primary_key()
    ]
    assert [values_of(item) for item in scanned] == [expected]


async def test_saves_store_items_as_they_were(shop: dynamoxy.Client, stored: dict[str, Any]) -> None:
    before = await items_of(shop, stored)
    for name in stored["samples"]:
        await (await load(shop, name)).save()
    after = await items_of(shop, stored)
    assert with_forms(after) == with_forms(before)


async def test_unique_values_stay_reserved_and_are_freed(shop: dynamoxy.Client, stored: dict[str, Any]) -> None:
    for model in (stored_items.Person, stored_items.Customer, stored_items.Account):
        assert (await shop.model(model).verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await shop.model(stored_items.Person).create(stored_items.Person(person_id="p9", email="B@x é"))
    for name in stored["samples"]:
        await (await load(shop, name)).delete()
    assert await items_of(shop, stored) == {}


async def test_cursors_continue_their_reads(shop: dynamoxy.Client, stored: dict[str, Any]) -> None:
    everything, cursors = shop.model(Everything), stored["cursors"]
    page = await everything.query(Everything.name.eq("n")).limit(4).after(cursors["query"]).page()
    assert [item.number for item in page.items] == [5, 6, 7, 8]
    # A scan's order is the backend's own: the cursor holds a key that a scan continues from.
    assert dynamoxy.query.decode_cursor(cursors["scan"]).keys() == {"name", "number"}
    await everything.scan().limit(4).after(cursors["scan"]).page()
    orders = shop.model(Order).query(Order.status.eq(Color.RED), index=Order.by_status)
    assert (await orders.after(cursors["index"]).page()).items == []


async def test_segment_and_sealed_cursors_continue_their_reads(stored: dict[str, Any]) -> None:
    cursors = stored["cursors"]
    if "sealed query" not in cursors:
        pytest.skip("this release had none")
    # On the in-memory backend only: they hold its table names and its order of a scan.
    plain_client = dynamoxy.testing.memory_client(tables=stored_items.MODELS)
    for table, items in stored["tables"].items():
        await plain_client.table(table).batch_write(puts=[_core.from_wire(item) for item in items])
    sealing = dynamoxy.testing.memory_client(store=plain_client.store, cursor_secret=stored_items.CURSOR_SECRET)
    everything = sealing.model(Everything)
    page = await everything.query(Everything.name.eq("n")).limit(4).after(cursors["sealed query"]).page()
    assert [item.number for item in page.items] == [5, 6, 7, 8]
    orders = sealing.table("shop").query(dynamoxy.F("gsi1pk") == "STATUS#red", index="gsi1")
    assert (await orders.after(cursors["sealed index"]).page()).items == []
    every = {item.number for item in await everything.scan().all()}
    rest = [item.number for item in await everything.scan().after(cursors["sealed scan"]).all()]
    assert len(rest) == len(every) - 4
    for client, name in ((plain_client, "segment"), (sealing, "sealed segment")):
        segment, _, cursor = cursors[name].partition(" ")
        scan = client.model(Everything).scan()
        whole = [item.number for item in await scan.segment(int(segment), 2).all()]
        assert [item.number for item in await scan.segment(int(segment), 2).after(cursor).all()] == whole[1:]
        with pytest.raises(dynamoxy.InvalidCursorError):
            await scan.segment(1 - int(segment), 2).after(cursor).page()
