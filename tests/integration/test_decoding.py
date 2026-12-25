"""Items that other writers stored with other types decode exactly or not at all, on every backend.

Converting them (``int(2.5)``, ``bool("false")``) changed them silently: the next write stored
the converted value, and a converted key pointed at another item.
"""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID, uuid4

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Model, PartitionKey, PydanticModel, SortKey, attr, field, partition_key, sort_key
from dynamoxy.codecs import AnyCodec


class Account(Model, table="decoding-accounts"):
    account_id: Attr[str] = partition_key()
    credits: Attr[int] = field(default=0)
    active: Attr[bool] = field(default=False)
    note: Attr[str] = field(default="")


class Reading(Model, table="decoding-readings"):
    sensor: Attr[str] = partition_key()
    at: Attr[int] = sort_key()
    value: Attr[str] = field(default="")


@pytest.fixture
async def accounts(client: dynamoxy.Client) -> dynamoxy.Repository[Account]:
    await client.create_tables(Account, Reading)
    return client.model(Account)


async def test_a_fraction_in_an_int_field_is_not_truncated(accounts: dynamoxy.Repository[Account]) -> None:
    await accounts.table.put({"account_id": "a1", "credits": Decimal("2.5")})  # another writer
    with pytest.raises(dynamoxy.ItemDecodeError, match="credits: cannot decode a stored Decimal as int") as caught:
        await accounts.get(Account.account_id.eq("a1"))
    assert caught.value.errors[0].value == Decimal("2.5")
    assert (await accounts.table.get({"account_id": "a1"}) or {})["credits"] == Decimal("2.5")


async def test_text_in_a_bool_field_is_not_converted(accounts: dynamoxy.Repository[Account]) -> None:
    await accounts.table.put({"account_id": "a1", "active": "false"})  # bool("false") is True
    with pytest.raises(dynamoxy.ItemDecodeError, match="active: cannot decode a stored str as bool"):
        await accounts.get(Account.account_id.eq("a1"))


async def test_a_fraction_in_an_int_key_does_not_read_another_items_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    await readings.table.put({"sensor": "s1", "at": Decimal("1700000000.5"), "value": "x"})  # another writer
    await readings.table.put({"sensor": "s1", "at": 1700000000, "value": "y"})
    # Truncated, the first item read as the second one's key, and delete() or update() of it
    # changed the second item.
    with pytest.raises(dynamoxy.ItemDecodeError, match="at: cannot decode a stored Decimal as int"):
        await readings.query(Reading.sensor.eq("s1")).all()
    stored = await readings.table.scan(consistent=True).all()
    assert sorted(str(item["at"]) for item in stored) == ["1700000000", "1700000000.5"]


async def test_writes_whose_returned_item_does_not_decode_say_they_were_applied(
    accounts: dynamoxy.Repository[Account],
) -> None:
    await accounts.table.put({"account_id": "a1", "credits": Decimal("2.5")})
    with pytest.raises(dynamoxy.ItemDecodeError, match="the update was applied") as caught:
        await accounts.update({"account_id": "a1"}, Account.note.set("checked"))
    assert caught.value.key == {"account_id": "a1"}
    assert (await accounts.table.get({"account_id": "a1"}) or {})["note"] == "checked"

    with pytest.raises(dynamoxy.ItemDecodeError, match="the delete was applied"):
        await accounts.delete({"account_id": "a1"})
    assert await accounts.table.get({"account_id": "a1"}) is None


async def test_updates_of_instances_whose_returned_item_does_not_decode_say_they_were_applied(
    accounts: dynamoxy.Repository[Account],
) -> None:
    account = await accounts.create(Account(account_id="a1"))
    await accounts.table.put({"account_id": "a1", "credits": Decimal("2.5")})  # another writer
    with pytest.raises(dynamoxy.ItemDecodeError, match="the update was applied"):
        await account.update(Account.note.set("checked"))
    assert (await accounts.table.get({"account_id": "a1"}) or {})["note"] == "checked"


class Device(Model, table="decoding-devices"):
    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    day: Attr[date] = sort_key()
    device_id: Attr[UUID]
    since: Attr[date] = field(immutable=True)
    name: Attr[str] = field(default="")


async def test_keys_stored_in_another_form_address_their_item(client: dynamoxy.Client) -> None:
    # Another writer stored the UUID upper-case and the dates in ISO 8601's basic format. They
    # decode, but render in another form: writes through the instance addressed no item, and
    # saves took the immutable date for a changed one.
    await client.create_tables(Device)
    devices = client.model(Device)
    device_id = UUID("6f1c2a52-8a5e-4f43-9a54-0a4a4b0e5c11")
    key = {"pk": f"DEVICE#{str(device_id).upper()}", "day": "20260102"}
    await devices.table.put({**key, "device_id": str(device_id).upper(), "since": "20250101", "name": "a"})

    [device] = await devices.query(Device.pk.eq(key["pk"])).all()
    assert (device.device_id, device.day) == (device_id, date(2026, 1, 2))
    assert device.primary_key() == key
    assert Device(device_id=device_id, day=date(2026, 1, 2), since=date(2025, 1, 1)).primary_key() != key

    device.name = "b"
    await devices.save(device)
    assert device.pk == key["pk"]
    await devices.refresh(device)
    await devices.update(device, Device.name.set("c"))
    async with client.transaction() as tx:
        tx.update(device, Device.name.set("d"))
    async with client.batch_writer() as batch:
        device.name = "e"
        await batch.put(device)
    assert (device.pk, device.primary_key()) == (key["pk"], key)
    stored = await devices.table.scan(consistent=True).all()
    assert [(item["pk"], item["day"], item["since"], item["name"]) for item in stored] == [
        (key["pk"], key["day"], "20250101", "e")
    ]
    device.since = date(2025, 1, 2)
    with pytest.raises(ValueError, match=r"Device\.since is immutable"):
        await devices.save(device)
    device.since = date(2025, 1, 1)

    device.device_id = uuid4()  # now another item: refused as before
    with pytest.raises(ValueError, match="the key of this instance changed"):
        await devices.save(device)
    device.device_id = device_id
    await devices.delete(device)
    assert await devices.table.scan(consistent=True).all() == []


class Member(PydanticModel, table="decoding-members"):
    """Validators that normalize run on reads, so an instance never shows the key as another writer stored it."""

    pk: Annotated[str, PartitionKey(template="TENANT#{tenant}")] = ""
    email: Annotated[str, SortKey(), pydantic.AfterValidator(str.lower)]
    tenant: Annotated[str, pydantic.AfterValidator(str.lower)]
    name: str = ""


async def test_a_key_that_a_pydantic_validator_normalizes_is_written_as_stored(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    key = {"pk": "TENANT#Acme", "email": "Ada@Example.com"}
    await members.table.put({**key, "tenant": "Acme", "name": "a"})
    member = await members.get_or_raise(key)
    assert (member.email, member.tenant, member.primary_key()) == ("ada@example.com", "acme", key)
    member.name = "b"
    await members.save(member)
    await members.update(member, attr(Member.name).set("c"))
    stored = await members.table.scan(consistent=True).all()
    assert [(item["pk"], item["email"], item["name"]) for item in stored] == [(key["pk"], key["email"], "c")]
    member.email = "bob@example.com"  # another item
    with pytest.raises(ValueError, match="the key of this instance changed"):
        await members.save(member)
    member.email = "ada@example.com"
    await members.delete(member)
    assert await members.table.scan(consistent=True).all() == []


class Hook(Model, table="decoding-hooks"):
    """Free-form JSON: webhook payloads and UI state."""

    hook_id: Attr[str] = partition_key()
    payload: Attr[dict[str, dynamoxy.JsonValue]] = field(default_factory=dict)
    state: Attr[Any | None] = field(default=None, codec=AnyCodec(numbers="float"))
    raw: Attr[Any | None] = field(default=None)


class PydanticHook(dynamoxy.PydanticModel, table="decoding-pydantic-hooks"):
    hook_id: Annotated[str, dynamoxy.PartitionKey()]
    payload: dict[str, pydantic.JsonValue] = pydantic.Field(default_factory=dict)


async def test_json_values_read_their_numbers_as_json_does(client: dynamoxy.Client) -> None:
    await client.create_tables(Hook, PydanticHook)
    hooks = client.model(Hook)
    payload: dict[str, dynamoxy.JsonValue] = {"ratio": 0.5, "count": 3, "rows": [{"x": 1.25}, None, "s"], "on": True}
    await hooks.create(Hook(hook_id="h1", payload=payload, state={"zoom": 1.5, "tabs": [2, 2.5]}, raw={"r": 0.5}))
    stored = await hooks.get_or_raise(Hook.hook_id.eq("h1"))
    assert stored.payload == payload
    assert (type(stored.payload["ratio"]), type(stored.payload["count"])) == (float, int)
    assert stored.state == {"zoom": 1.5, "tabs": [2, 2.5]}
    assert stored.raw == {"r": Decimal("0.5")}, "Any keeps reading Decimal: every stored number exactly"
    item = await hooks.table.get({"hook_id": "h1"})
    assert item is not None
    assert item["payload"]["ratio"] == Decimal("0.5"), "stored as a number (a map, not a JSON string)"
    found = await hooks.scan().filter(Hook.payload["ratio"] == 0.5).all()
    assert [hook.hook_id for hook in found] == ["h1"], "conditions reach into the map"
    with pytest.raises(
        dynamoxy.ValidationError, match=r"Hook is invalid: payload: \.<key 0>: a value of type Decimal is not a JSON"
    ):
        Hook(hook_id="h2", payload={"at": Decimal("1.5")})  # type: ignore[dict-item]
    pydantic_hooks = client.model(PydanticHook)
    await pydantic_hooks.create(PydanticHook(hook_id="h1", payload=payload))
    read = await pydantic_hooks.get_or_raise(dynamoxy.attr(PydanticHook.hook_id).eq("h1"))
    assert read.payload == payload
    as_json = json.loads(read.model_dump_json())
    assert as_json == {"hook_id": "h1", "payload": payload}, "numbers, not the strings pydantic makes of Decimals"
    # A set or binary data that another writer stored is no JSON: refused, not converted to a list or text.
    await hooks.table.put({"hook_id": "h3", "payload": {"tags": {"a"}}})
    await pydantic_hooks.table.put({"hook_id": "h3", "payload": {"tags": {"a"}}})
    with pytest.raises(dynamoxy.ItemDecodeError, match="payload: cannot decode a stored dict"):
        await hooks.get(Hook.hook_id.eq("h3"))
    with pytest.raises(dynamoxy.ItemDecodeError):
        await pydantic_hooks.get(attr(PydanticHook.hook_id).eq("h3"))
