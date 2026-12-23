"""Reading and loading what an in-memory store holds, without awaiting (testing.load, load_items, items)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, field, partition_key, testing
from tests.models import User

ITEM: dict[str, Any] = {
    "user_id": "raw",
    "number": Decimal("1.5"),
    "binary": b"\x00\xff",
    "tags": {"a", "b"},
    "nested": {"list": [1, None, True, {"deep": "x"}]},
}


def user(name: str) -> User:
    return User(user_id=name, email=f"{name}@example.com", name=name)


def test_instances_are_created_as_the_model_creates_them() -> None:
    client = testing.memory_client(tables=(User,), table_prefix="t-")
    ada = user("ada")
    testing.load(client, ada, user("bob"))
    assert ada.is_loaded
    assert ada.version is not None
    assert ada.created_at is not None
    stored = testing.items(client, User)
    assert stored == testing.items(client, "t-users") == testing.items(client.store or client, "t-users")
    assert len(stored) == 4, "two items and their guard items"
    with pytest.raises(dynamoxy.UniqueConstraintError) as caught:
        testing.load(client, user("new"), User(user_id="other", email="ada@example.com", name="Other"))
    assert caught.value.__notes__ == ["testing.load: instance 2 of 2, of User"]
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        testing.load(client, user("ada"))


async def test_instances_load_while_an_event_loop_runs() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        ada = user("ada")
        testing.load(client, ada)
        ada.name = "Ada L."
        await ada.save()  # it belongs to the client's repository
        found = await client.model(User).get(User.user_id.eq("ada"))
        assert found is not None
        assert found.name == "Ada L."


def test_a_store_has_the_tables_logical_names_and_its_clock() -> None:
    store = dynamoxy.MemoryStore()
    testing.create_tables(store, User)
    testing.set_time(store, datetime(2030, 1, 1, tzinfo=UTC))
    ada = user("ada")
    testing.load(store, ada)
    assert ada.created_at == datetime(2030, 1, 1, tzinfo=UTC)
    assert len(testing.items(store, User)) == 2


def test_hooks_run_and_async_event_hooks_finish() -> None:
    class Account(dynamoxy.Model, table="accounts"):
        account_id: Attr[str] = partition_key()
        slug: Attr[str] = field(default="")

        @dynamoxy.before_save
        async def slugify(self) -> None:
            self.slug = self.account_id.lower()

    client = testing.memory_client(tables=(Account,))
    seen: list[str] = []

    async def record(event: dynamoxy.Event) -> None:
        seen.append(event.kind)

    client.on("operation.succeeded", record)
    testing.load(client, Account(account_id="ADA"))
    assert testing.items(client, Account)[0]["slug"] == "ada"
    assert seen


def test_async_event_hooks_finish_when_an_instance_is_refused() -> None:
    client = testing.memory_client(tables=(User,))
    seen: list[str] = []

    async def record(event: dynamoxy.Event) -> None:
        await asyncio.sleep(0.01)
        seen.append(event.kind)

    client.on("operation.failed", record)
    with pytest.raises(dynamoxy.UniqueConstraintError):
        testing.load(client, user("ada"), User(user_id="other", email="ada@example.com", name="Other"))
    assert seen == ["operation.failed"]


@pytest.mark.parametrize("value", [User, {"user_id": "u1"}, None])
def test_only_instances_of_models_load(value: object) -> None:
    client = testing.memory_client(tables=(User,))
    with pytest.raises(TypeError, match="is not a dynamoxy model"):
        testing.load(client, user("ada"), value)
    assert testing.items(client, User) == []


def test_raw_items_round_trip() -> None:
    client = testing.memory_client(tables=(User,))
    testing.load_items(client, User, [ITEM])
    assert testing.items(client, User) == [ITEM]
    exported = json.dumps([dynamoxy.to_wire(item, base64_binary=True) for item in testing.items(client, User)])
    other = dynamoxy.MemoryStore()
    testing.create_tables(other, User)
    testing.load_items(other, "users", (dynamoxy.from_wire(item) for item in json.loads(exported)))
    assert testing.items(other, User) == [ITEM]
    testing.items(other, User)[0]["user_id"] = "changed"  # a copy
    testing.load_items(other, User, [{"user_id": "raw"}])
    assert testing.items(other, User) == [{"user_id": "raw"}], "replaced"


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ({"email": "x"}, r"items\[1\]: .*Missing the key user_id"),
        ({"user_id": 1}, r"items\[1\]: .*Type mismatch for key user_id"),
        ({"user_id": "x", "value": object()}, r"items\[1\]\.value: cannot store a value of type object"),
        ({"user_id": "ada"}, r"items\[0\] and items\[1\] have the same key"),
        ("ada", r"items\[1\] must be a dict"),
    ],
)
def test_a_refused_item_is_named_and_nothing_is_written(item: Any, message: str) -> None:
    client = testing.memory_client(tables=(User,))
    with pytest.raises(dynamoxy.ValidationError, match=message):
        testing.load_items(client, User, [{"user_id": "ada"}, item])
    assert testing.items(client, User) == []


def test_mistaken_calls_say_what_to_pass() -> None:
    client = testing.memory_client(tables=(User,), table_prefix="t-")
    with pytest.raises(TypeError, match="not one item"):
        testing.load_items(client, User, ITEM)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=r"items: table 'users' lacks the client's table_prefix"):
        testing.items(client, "users")
    with pytest.raises(dynamoxy.ResourceNotFoundError, match="t-orders not found"):
        testing.items(client, "t-orders")
    with pytest.raises(dynamoxy.ResourceNotFoundError, match="orders not found"):
        testing.load_items(dynamoxy.MemoryStore(), "orders", [])
    with pytest.raises(TypeError, match="in-memory client"):
        testing.items(dynamoxy.Client(region="us-east-1"), User)


async def test_no_request_is_made() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        testing.inject_fault(client, error="internal", times=None)
        with testing.capture_events(client) as events, dynamoxy.collect() as usage:
            testing.load_items(client, User, [ITEM])
            assert testing.items(client, User) == [ITEM]
        assert events == []
        assert usage.calls == 0
