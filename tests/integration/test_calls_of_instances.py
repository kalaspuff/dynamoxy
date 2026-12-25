"""The calls of models and instances (``User.get()``, ``user.update()``) pass on every option they take."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Annotated, Any
from uuid import uuid4

import pytest

import dynamoxy
from dynamoxy import Attr, Document, Model, PydanticModel, field, partition_key


class Stats(Document):
    wins: Attr[int] = field(default=0)
    ranks: Attr[list[int]] = field(default_factory=list)


class Account(Model, table="calls-accounts"):
    account_id: Attr[str] = partition_key()
    owner: Attr[str] = field(default="ada")
    balance: Attr[int] = field(default=0)
    labels: Attr[set[str]] = field(default_factory=set)
    stats: Attr[Stats] = field(default_factory=Stats)
    extra: Attr[Any] = field(default=None)
    notes: Attr[list[str]] = field(default_factory=list)


class PydanticAccount(PydanticModel, table="calls-pydantic-accounts"):
    account_id: Annotated[str, dynamoxy.PartitionKey()]
    owner: str = "ada"
    balance: int = 0


type Call = Callable[[Any, Any], Awaitable[Any]]
BOB = "bob"
CONDITIONAL: dict[str, Call] = {
    "save": lambda one, condition: one.save(condition=condition),
    "delete": lambda one, condition: one.delete(condition=condition),
    "delete token": lambda one, condition: one.delete(condition=condition, token=uuid4().hex),
    "update": lambda one, condition: one.update(dynamoxy.F("balance").set(5), condition=condition),
    "update token": lambda one, condition: one.update(
        dynamoxy.F("balance").set(5),
        condition=condition,
        token=uuid4().hex,
    ),
    "add": lambda one, condition: one.add(dynamoxy.attr(type(one).balance), 1, condition=condition),
    "increment": lambda one, condition: one.increment(dynamoxy.attr(type(one).balance), condition=condition),
    "decrement": lambda one, condition: one.decrement(dynamoxy.attr(type(one).balance), condition=condition),
}


@pytest.mark.parametrize("model", [Account, PydanticAccount])
@pytest.mark.parametrize("how", CONDITIONAL)
async def test_the_condition_of_an_instances_write_is_checked(client: dynamoxy.Client, model: Any, how: str) -> None:
    await client.create_tables(model)
    account = await client.model(model).create(model(account_id="1", balance=1))
    before = await client.model(model).table.get({"account_id": "1"}, consistent=True)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await CONDITIONAL[how](account, dynamoxy.F("owner") == BOB)
    assert await client.model(model).table.get({"account_id": "1"}, consistent=True) == before
    account = await client.model(model).get_or_raise(dynamoxy.attr(model.account_id).eq("1"), consistent=True)
    await CONDITIONAL[how](account, dynamoxy.F("owner") == "ada")
    after = await client.model(model).table.get({"account_id": "1"}, consistent=True)
    assert after != before


@pytest.mark.parametrize("token", [False, True])
async def test_an_instances_update_creates_the_item_only_as_an_upsert(
    client: dynamoxy.Client, token: str | None
) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    account = await accounts.create(Account(account_id="1"))
    await accounts.delete(Account.account_id.eq("1"))
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await account.update(Account.balance.set(5), token=uuid4().hex if token else None)
    await account.update(Account.balance.set(5), upsert=True, token=uuid4().hex if token else None)
    assert (await accounts.get_or_raise(Account.account_id.eq("1"), consistent=True)).balance == 5


@pytest.mark.parametrize("consistent", [None, False, True])
async def test_reads_of_a_model_are_consistent_when_asked(client: dynamoxy.Client, consistent: bool | None) -> None:
    await client.create_tables(Account)
    key = Account.account_id.eq("1")
    await client.model(Account).create(Account(account_id="1"))
    asked: list[Any] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        asked.append("'consistent_read': True" in repr(request.params) or "'consistent': True" in repr(request.params))
        return await call_next(request)

    client.use(record)
    options: dict[str, bool] = {} if consistent is None else {"consistent": consistent}
    with dynamoxy.use(client):
        assert await Account.get(key, **options)
        assert await Account.get_or_raise(key, **options)
        assert await Account.exists(key, **options)
        assert await Account.batch_get([key], **options)
        assert await Account.get(client, key, **options)
        assert await Account.get_or_raise(client, key, **options)
        assert await Account.exists(client, key, **options)
        assert await Account.batch_get(client, [key], **options)
    assert [bool(one) for one in asked] == [bool(consistent)] * 8


async def test_a_call_without_a_key_says_what_is_missing(client: dynamoxy.Client) -> None:
    with dynamoxy.use(client):
        for call in (Account.get, Account.get_or_raise, Account.exists):
            with pytest.raises((TypeError, ValueError), match="account_id"):
                await call()
        with pytest.raises((TypeError, ValueError), match="account_id"):
            Account.query()


async def test_add_by_the_type_of_the_field_or_of_the_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    account = await client.model(Account).create(Account(account_id="1"))
    await account.add(Account.labels, "a")
    await account.add(Account.labels, {"b", "c"})
    await account.add(Account.notes, "first")
    await account.add(Account.stats["wins"], 2)
    await account.add(Account.stats["ranks"], 7)
    await account.add(Account.extra, 1)
    await account.add(Account.extra, Decimal("0.5"))
    assert (account.labels, account.notes, account.extra) == ({"a", "b", "c"}, ["first"], Decimal("1.5"))
    assert (account.stats.wins, account.stats.ranks) == (2, [7])
    with pytest.raises(TypeError, match=r"Account\.extra has no known type, so add\(\) takes a number or a set"):
        await account.add(Account.extra, True)
    with pytest.raises(dynamoxy.ValidationError, match="expected a number, got bool"):
        await account.increment(Account.extra, True)
    with pytest.raises(TypeError, match=r"Account\.owner holds .* values: add\(\) works on numbers, sets and lists"):
        await account.add(Account.owner, "x")  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match=r"Account\.stats\.wins: "):
        await account.increment(Account.stats["wins"], "many")  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match=r"Account\.stats\.ranks\[0\]: "):
        await account.increment(Account.stats["ranks"][0], "many")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"takes an attribute path such as Account\.<field>, got str"):
        await account.increment("balance")  # type: ignore[call-overload]


async def test_a_path_of_another_model_names_the_one_to_use(client: dynamoxy.Client) -> None:
    class Other(Model, table="calls-others"):
        other_id: Attr[str] = partition_key()
        balance: Attr[int] = field(default=0)
        points: Attr[int] = field(default=0)

    await client.create_tables(Account)
    account = await client.model(Account).create(Account(account_id="1"))
    with pytest.raises(TypeError, match=r"Other\.balance is not a field of Account: use Account\.balance"):
        await account.increment(Other.balance)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"Other\.points is not a field of Account$"):
        await account.increment(Other.points)  # type: ignore[arg-type]


async def test_an_unbound_instance_says_how_to_bind_it() -> None:
    account = Account(account_id="1")
    with pytest.raises(RuntimeError, match=r"client\.model\(Account\)\.update\(item, \.\.\.\)"):
        await account.increment(Account.balance)
    with pytest.raises(RuntimeError, match=r"client\.model\(Account\)\.save\(item\)"):
        await account.save()
