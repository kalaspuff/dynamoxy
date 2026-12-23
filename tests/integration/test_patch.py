"""Partial updates from data (``Repository.patch``) and of an instance's changes (``dynamoxy.changes``), #193."""

from __future__ import annotations

import asyncio
import collections
import copy
import functools
import pickle
import queue
import threading
import types
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, cast, override

import pydantic
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import (
    ALL_FIELDS,
    Attr,
    Document,
    KeyTemplate,
    Model,
    PydanticModel,
    UpdateAction,
    field,
    partition_key,
    sort_key,
)
from dynamoxy.schema import schema_of
from tests.models import Order, OrderStatus, Player, User


class Address(Document):
    city: Attr[str]
    street: Attr[str | None] = field(default=None)


class Profile(Model, table="profiles"):
    """Every kind of field a request may name, or must not."""

    tenant: Attr[str]
    pk: Attr[str] = partition_key(template="TENANT#{tenant}")
    sk: Attr[str] = sort_key(template="PROFILE")
    email: Attr[str] = field(unique=True)
    name: Attr[str] = field(min_length=1)
    plan: Attr[str] = field(default="free")
    region: Attr[str] = field(default="eu")
    nickname: Attr[str | None] = field(default="nick")
    signup_code: Attr[str | None] = field(default=None, immutable=True)
    address: Attr[Address | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)
    settings: Attr[dict[str, Any]] = field(default_factory=dict)
    by_plan_pk: Attr[str] = field(template=KeyTemplate("PLAN#{plan}#{region}"))
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()

    by_plan = dynamoxy.GlobalIndex(partition_key=by_plan_pk)


KEY = Profile.tenant.eq("t1")


def requests(client: dynamoxy.Client) -> list[str]:
    """Records the operations a client sends from now on."""
    sent: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        sent.append(request.operation)
        return await call_next(request)

    client.use(record)
    return sent


@pytest.fixture
async def profiles(client: dynamoxy.Client) -> dynamoxy.Repository[Profile]:
    await client.create_tables(Profile)
    repository = client.model(Profile)
    await repository.create(
        Profile(tenant="t1", email="ada@x", name="Ada", signup_code="s1", address=Address(city="Malmö", street="A 1"))
    )
    return repository


async def raw(repository: dynamoxy.Repository[Any], key: dict[str, Any]) -> dict[str, Any]:
    item = await repository.table.get(key, consistent=True)
    assert item is not None
    return item


# ---- what is refused ------------------------------------------------------------------------


async def test_refused_names_and_values_are_listed_in_one_error_before_any_request(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    sent = requests(client)
    body: dict[Any, Any] = {
        "is_admin": True,
        "save": "x",  # a method of the model
        "_type": "Admin",
        "_wid": "0" * 16,
        "pk": "TENANT#t2",
        "sk": "ADMIN",
        "tenant": "t2",
        "by_plan_pk": "PLAN#gold#eu",
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC),
        "version": "0" * 16,
        "signup_code": "s2",
        "name": "",
        "plan": "a#b",  # the separator of the template that reads it
        "region": None,
        "address": {"street": "B 2"},
        "tags": "vip",
        "email": "bo@x",  # valid, and not written either
        7: "x",
    }
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await profiles.patch(KEY, body, fields=ALL_FIELDS)
    problems = {problem.path: problem.message for problem in caught.value.errors}
    assert set(problems) == {"<int>", *(name for name in body if isinstance(name, str) and name != "email")}
    for name in ("is_admin", "save", "_type", "_wid", "<int>"):
        assert problems[name] == "is not a field of Profile"
    assert "key attribute" in problems["pk"]
    assert "key attribute" in problems["sk"]
    assert "part of the key" in problems["tenant"]
    assert "derived" in problems["by_plan_pk"]
    assert {problems[name] for name in ("created_at", "updated_at", "version")} == {"is set automatically"}
    assert problems["signup_code"] == "is immutable"
    assert "must not be None" in problems["region"]
    assert "city: is required" in problems["address"]
    assert all(f"{name}: " in str(caught.value) for name in problems)
    assert sent == []
    assert (await profiles.get_or_raise(KEY)).email == "ada@x"


def nested(depth: int) -> Any:
    value: Any = 1
    for _ in range(depth):
        value = {"a": value}
    return value


async def test_untyped_values_dynamodb_cannot_store_name_their_field(docs: dynamoxy.Repository[Doc]) -> None:
    body = {"data": {"x": object()}, "anything": {"y": {1: 2}}, "json": nested(20_000), "count": "1"}
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await docs.patch(Doc.id.eq("d1"), body, fields=ALL_FIELDS)
    assert [problem.path for problem in caught.value.errors] == list(body)
    with pytest.raises(dynamoxy.ValidationError):  # as before the stored copy had maps of its own
        await docs.put(Doc(id="d3", data=nested(2_000)))


async def test_only_the_fields_a_call_allows_change(profiles: dynamoxy.Repository[Profile]) -> None:
    with pytest.raises(dynamoxy.ValidationError, match="plan: cannot be changed here"):
        await profiles.patch(KEY, {"name": "Bo", "plan": "gold"}, fields=[Profile.name, "nickname"])
    assert (await profiles.patch(KEY, {"name": "Bo"}, fields=[Profile.name, "nickname"])).name == "Bo"
    # Allowing a field does not make it writable by a request.
    with pytest.raises(dynamoxy.ValidationError, match="version: is set automatically"):
        await profiles.patch(KEY, {"version": "x"}, fields=[Profile.version])
    for unknown in ("nmae", Profile.settings["x"]):
        with pytest.raises(ValueError, match="is not a field of Profile"):
            await profiles.patch(KEY, {}, fields=[unknown])
    with pytest.raises(TypeError, match="several fields"):
        await profiles.patch(KEY, {}, fields="name")


async def test_data_that_is_no_mapping(profiles: dynamoxy.Repository[Profile]) -> None:
    for body in ([1], "name", None):
        with pytest.raises(dynamoxy.ValidationError, match="expected an object"):
            await profiles.patch(KEY, body, fields=ALL_FIELDS)  # type: ignore[arg-type]

    class Body(pydantic.BaseModel):
        name: str | None = None

    with pytest.raises(TypeError, match=r"model_dump\(exclude_unset=True\)"):
        await profiles.patch(KEY, Body(name="Bo"), fields=ALL_FIELDS)  # type: ignore[arg-type]


def test_names_from_the_data_are_cut_and_quoted_in_messages() -> None:
    profiles = dynamoxy.testing.memory_client().model(Profile)
    with pytest.raises(dynamoxy.ValidationError) as caught:
        profiles.patch_actions(
            {"x" * 100_000: 1, "a\nb": 2, "address": {"city": "x", "evil": 1}, "email": ""}, fields=ALL_FIELDS
        )
    message = str(caught.value)
    assert len(message) < 600
    assert "\n" not in message
    assert "'a\\nb'" in message
    assert "evil" in message, "a nested object's unknown members are refused"


def test_an_empty_text_that_keys_an_index_is_listed_with_the_rest() -> None:
    class Indexed(Model, table="patch-indexed"):
        id: Attr[str] = partition_key()
        group: Attr[str] = field(default="g")
        by_group = dynamoxy.GlobalIndex(partition_key=group)

    with pytest.raises(dynamoxy.ValidationError) as caught:
        dynamoxy.testing.memory_client().model(Indexed).patch_actions({"group": "", "other": 1}, fields=ALL_FIELDS)
    assert [problem.path for problem in caught.value.errors] == ["group", "other"]
    assert caught.value.errors[0].message.startswith("must not be empty")


# ---- what is written ------------------------------------------------------------------------


async def test_a_patch_writes_as_an_update_does(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    # Written long ago: a coarse clock (Windows) gives two writes in a row the same time.
    before = await raw(profiles, Profile.key(KEY)) | {"updated_at": "2026-01-01T00:00:00.000000+00:00"}
    await profiles.table.put(before)
    patched = await profiles.patch(
        KEY, {"name": "Bo", "plan": "gold", "email": "bo@x", "tags": {"a"}}, fields=ALL_FIELDS
    )
    after = await raw(profiles, Profile.key(KEY))
    assert (patched.name, patched.plan, patched.tags) == ("Bo", "gold", {"a"})
    assert after["by_plan_pk"] == "PLAN#gold#eu", "derived attributes follow"
    assert after["version"] != before["version"]
    assert after["_wid"] != before["_wid"]
    assert after["updated_at"] > before["updated_at"]
    assert after["created_at"] == before["created_at"]
    assert after["address"] == before["address"]
    assert after["signup_code"] == "s1"
    assert [found.name async for found in profiles.query(Profile.by_plan_pk.eq("PLAN#gold#eu"), index="by_plan")] == [
        "Bo"
    ]
    # The guard moved: the old value is free, the new one is taken.
    await profiles.create(Profile(tenant="t2", email="ada@x", name="Ada 2"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await profiles.patch(Profile.tenant.eq("t2"), {"email": "bo@x"}, fields=ALL_FIELDS)
    assert (await profiles.verify_unique()).ok


async def test_none_and_a_missing_name(profiles: dynamoxy.Repository[Profile]) -> None:
    patched = await profiles.patch(KEY, {"name": "Bo"}, fields=ALL_FIELDS)
    assert patched.nickname == "nick"
    assert patched.address is not None
    patched = await profiles.patch(KEY, {"nickname": None, "address": None}, fields=ALL_FIELDS)
    assert patched.nickname is None, "not the default"
    assert patched.address is None
    item = await raw(profiles, Profile.key(KEY))
    assert "nickname" not in item
    assert "address" not in item
    for name in ("name", "plan", "tags", "settings"):  # required, with a default, and with a factory
        with pytest.raises(dynamoxy.ValidationError, match=f"{name}: must not be None"):
            await profiles.patch(KEY, {name: None}, fields=ALL_FIELDS)
    assert (await profiles.patch(KEY, {"tags": {"a"}}, fields=ALL_FIELDS)).tags == {"a"}
    assert (await profiles.patch(KEY, {"tags": set()}, fields=ALL_FIELDS)).tags == set()


async def test_a_nested_object_is_replaced(profiles: dynamoxy.Repository[Profile]) -> None:
    patched = await profiles.patch(KEY, {"address": {"city": "Lund"}}, fields=ALL_FIELDS)
    assert patched.address == Address(city="Lund"), "not merged: the street is gone"
    assert (await raw(profiles, Profile.key(KEY)))["address"] == {"city": "Lund"}


async def test_an_instance_checks_its_version_and_is_refreshed(profiles: dynamoxy.Repository[Profile]) -> None:
    profile = await profiles.get_or_raise(KEY)
    stale = await profiles.get_or_raise(KEY)
    assert await profiles.patch(profile, {"name": "Bo"}, fields=ALL_FIELDS) is profile
    assert profile.name == "Bo"
    for body in ({"name": "Cy"}, {}):
        with pytest.raises(dynamoxy.VersionConflictError):
            await profiles.patch(stale, body, fields=ALL_FIELDS)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await profiles.patch(profile, {"name": "Cy"}, condition=Profile.plan == "gold", fields=ALL_FIELDS)


async def test_an_empty_patch_checks_and_returns_the_item(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    before = await raw(profiles, Profile.key(KEY))
    hooks: list[str] = []
    client.hook("before_update", Profile)(lambda instance, context: hooks.append("before"))
    client.hook("after_update", Profile)(lambda instance, context: hooks.append("after"))
    profile = await profiles.get_or_raise(KEY)
    assert (await profiles.patch(KEY, {}, fields=ALL_FIELDS)).name == "Ada"
    assert (await profiles.patch(KEY, {}, token="t", upsert=False, fields=ALL_FIELDS)).name == "Ada"
    assert (await profiles.patch(profile, {}, condition=Profile.plan == "free", fields=ALL_FIELDS)) is profile
    assert await raw(profiles, Profile.key(KEY)) == before, "nothing was written: version, updated_at and _wid too"
    assert hooks == []
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await profiles.patch(KEY, {}, condition=Profile.plan == "gold", fields=ALL_FIELDS)
    assert (await profiles.patch(KEY, {}, upsert=True, fields=ALL_FIELDS)).name == "Ada", (
        "it creates nothing: no field is missing"
    )
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await profiles.patch(Profile.tenant.eq("t9"), {}, upsert=True, fields=ALL_FIELDS)
    missing = PageViews.page.eq("nowhere")
    await client.create_tables(PageViews)
    for upsert in (False, True):
        with pytest.raises(dynamoxy.ItemNotFoundError):
            await client.model(PageViews).patch(missing, {}, upsert=upsert, fields=ALL_FIELDS)
    assert await client.model(PageViews).get(missing) is None
    # Only a patch: a bare update() would lose what was assigned before it.
    with pytest.raises(ValueError, match="at least one action"):
        await profiles.update(profile)
    # The same values are a write as any other.
    same = await profiles.patch(KEY, {"name": "Ada"}, fields=ALL_FIELDS)
    assert same.version != before["version"]


class PageViews(Model, table="page-views"):
    page: Attr[str] = partition_key()
    title: Attr[str] = field(default="untitled")
    views: Attr[int] = field(default=0)


async def test_an_upsert_names_the_required_fields_that_are_missing(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    sent = requests(client)
    other = Profile.tenant.eq("t9")
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await profiles.patch(other, {"plan": "gold"}, upsert=True, fields=ALL_FIELDS)
    assert [problem.path for problem in caught.value.errors] == ["email", "name"]
    assert sent == []
    created = await profiles.patch(other, {"email": "z@x", "name": "Zoe"}, upsert=True, fields=ALL_FIELDS)
    assert (created.name, created.plan, created.by_plan_pk) == ("Zoe", "free", "PLAN#free#eu")


async def test_overrides_of_update_see_every_patch(client: dynamoxy.Client, profiles: Any) -> None:
    class Audited(dynamoxy.Repository[Profile]):
        seen: list[int]

        @override
        async def update(self, target: Any, /, *actions: UpdateAction[Profile], **options: Any) -> Profile:
            self.seen.append(len(actions))
            return await super().update(target, *actions, **options)

    audited = Audited(client)
    audited.seen = []
    await audited.patch(KEY, {"name": "Bo"}, fields=ALL_FIELDS)
    await audited.patch(KEY, {}, fields=ALL_FIELDS)
    assert audited.seen == [1, 0]


async def test_a_token_applies_a_patch_once(profiles: dynamoxy.Repository[Profile]) -> None:
    first = await profiles.patch(KEY, {"name": "Bo"}, token="req-1", fields=ALL_FIELDS)
    again = await profiles.patch(KEY, {"name": "Bo"}, token="req-1", fields=ALL_FIELDS)
    assert first.version == again.version


async def test_actions_of_a_patch_in_a_transaction(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    async with client.transaction() as tx:
        tx.update(KEY, *profiles.patch_actions({"name": "Bo", "plan": "gold", "email": "b@x"}, fields=ALL_FIELDS))
    item = await raw(profiles, Profile.key(KEY))
    assert (item["name"], item["by_plan_pk"]) == ("Bo", "PLAN#gold#eu")
    assert (await profiles.verify_unique()).ok
    with pytest.raises(ValueError, match="at least one action"):
        async with client.transaction() as tx:
            tx.update(KEY, *profiles.patch_actions({}, fields=ALL_FIELDS))


class Tagged(Model, table="patch-tagged"):
    """A validator whose result it would change again."""

    id: Attr[str] = partition_key()
    code: Attr[str] = field(default="", validators=(lambda value: f"{value}!",))


async def test_a_validator_runs_once_per_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Tagged)
    tagged = client.model(Tagged)
    item = await tagged.create(Tagged(id="1"))
    assert (await tagged.patch(item, {"code": "a"}, fields=ALL_FIELDS)).code == "a!"
    item.code = "b"
    await item.update(*dynamoxy.changes(item))
    assert (await raw(tagged, {"id": "1"}))["code"] == item.code == "b!"


# ---- pydantic -------------------------------------------------------------------------------


class Shipping(pydantic.BaseModel):
    city: str
    street: str | None = None


class Customer(PydanticModel, table="patch-customers"):
    model_config = pydantic.ConfigDict(extra="ignore")

    customer_id: Annotated[str, dynamoxy.PartitionKey()] = pydantic.Field(alias="id")
    full_name: str = pydantic.Field(alias="fullName", min_length=1)
    email: Annotated[str, pydantic.BeforeValidator(lambda value: str(value).strip().lower()), dynamoxy.Unique()]
    age: int | None = pydantic.Field(default=None, validation_alias=pydantic.AliasChoices("age_years", "ageYears"))
    strict_age: int = pydantic.Field(default=0, strict=True)
    origin: str = pydantic.Field(default="web", frozen=True)
    joined: datetime | None = None
    labels: set[str] = set()  # noqa: RUF012 - pydantic copies defaults
    shipping: Shipping | None = None
    credit: Decimal = Decimal(0)
    updated_at: Annotated[datetime | None, dynamoxy.UpdatedAt()] = None
    version: Annotated[str | None, dynamoxy.Version()] = None


async def test_pydantic_validates_as_the_model_does(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer)
    customers = client.model(Customer)
    key = dynamoxy.attr(Customer.customer_id).eq("c1")
    await Customer.create(client, id="c1", fullName="Ada", email="ada@x")
    patched = await customers.patch(
        key,
        {
            "fullName": "Bo",
            "email": "  BO@x ",  # a mode="before" validator
            "ageYears": "41",  # converted, as pydantic's lax mode does
            "joined": "2026-01-02T03:04:05Z",
            "labels": ["a", "a"],
            "shipping": {"city": "Lund"},
            "credit": "1.50",
        },
        fields=ALL_FIELDS,
    )
    assert (patched.full_name, patched.email, patched.age, patched.labels) == ("Bo", "bo@x", 41, {"a"})
    assert patched.shipping == Shipping(city="Lund")
    assert patched.credit == Decimal("1.50")
    assert patched.joined == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert (await raw(customers, {"customer_id": "c1"}))["labels"] == {"a"}
    assert (await customers.patch(key, {"full_name": "Cy", "age": None}, fields=ALL_FIELDS)).full_name == "Cy", (
        "by Python name too"
    )
    assert (await customers.verify_unique()).ok
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await customers.patch(
            key,
            {
                "id": "c2",
                "fullName": "",
                "full_name": "Di",
                "strict_age": "3",
                "origin": "app",
                "shipping": {"street": "x"},
                "labels": None,
                "other": 1,  # although the model ignores extra input
                "version": "x",
            },
            fields=ALL_FIELDS,
        )
    problems = {problem.path: problem.message for problem in caught.value.errors}
    assert list(problems) == [
        "id", "fullName", "full_name", "strict_age", "origin", "shipping", "labels", "other", "version",
    ]  # fmt: skip
    assert problems["full_name"] == "names the same field as fullName"
    assert "city" in problems["shipping"]
    assert problems["origin"] == "is immutable"


def test_a_name_that_is_another_fields_alias_is_refused() -> None:
    class Swapped(PydanticModel, table="patch-swapped"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        first: str = pydantic.Field(default="", alias="second")
        second: str = pydantic.Field(default="", alias="first")

    with pytest.raises(dynamoxy.ValidationError, match=r"first: names several fields \(first, second\)"):
        dynamoxy.testing.memory_client().model(Swapped).patch_actions({"first": "x"}, fields=ALL_FIELDS)


# ---- the changes of an instance -------------------------------------------------------------


class Doc(Model, table="patch-docs"):
    """No version: only what changed may be written."""

    id: Attr[str] = partition_key()
    title: Attr[str] = field(default="t")
    count: Attr[int] = field(default=0)
    note: Attr[str | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)
    lines: Attr[list[Address]] = field(default_factory=list)
    address: Attr[Address | None] = field(default=None)
    points: Attr[dict[str, int]] = field(default_factory=dict)
    data: Attr[dict[str, Any]] = field(default_factory=dict)
    anything: Attr[Any] = field(default="")
    parts: Attr[list[Any]] = field(default_factory=list)
    json: Attr[dynamoxy.JsonValue] = field(default=None)
    at: Attr[datetime | None] = field(default=None)
    token: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex)


def names(actions: list[UpdateAction[Any]]) -> list[tuple[str, str]]:
    return [(action.kind, str(action.path)) for action in actions]


@pytest.fixture
async def docs(client: dynamoxy.Client) -> dynamoxy.Repository[Doc]:
    await client.create_tables(Doc)
    repository = client.model(Doc)
    await repository.create(
        Doc(
            id="d1",
            note="n",
            tags={"a"},
            lines=[Address(city="Malmö")],
            address=Address(city="Malmö"),
            points={"a": 1},
            data={"nested": {"list": [1, {"x": {1, 2}}]}},
            anything=[[1]],
            parts=[{"a": [1]}],
            json={"a": [1.5]},
        )
    )
    return repository


CHANGES: dict[str, Any] = {
    "title": lambda doc: setattr(doc, "title", "u"),
    "note": lambda doc: setattr(doc, "note", None),
    "tags": lambda doc: doc.tags.add("b"),
    "lines": lambda doc: setattr(doc.lines[0], "city", "Lund"),
    "address": lambda doc: setattr(doc.address, "street", "B 2"),
    "points": lambda doc: doc.points.update(a=2),
    "data": lambda doc: doc.data["nested"]["list"][1]["x"].add(3),
    "anything": lambda doc: doc.anything[0].append(2),
    "parts": lambda doc: doc.parts[0]["a"].append(2),
    "json": lambda doc: doc.json["a"].append(True),
}


@pytest.mark.parametrize("written", [False, True], ids=["read", "written"])
@pytest.mark.parametrize("name", CHANGES)
async def test_a_change_writes_its_field_only(docs: dynamoxy.Repository[Doc], name: str, written: bool) -> None:
    key = Doc.id.eq("d1")
    doc = await docs.get_or_raise(key, consistent=True)
    if written:  # the instance's stored copy comes from its own write then
        await doc.save()
    assert dynamoxy.changes(doc) == []
    CHANGES[name](doc)
    expected = copy.deepcopy(doc.to_dict())
    actions = dynamoxy.changes(doc)
    assert names(actions) == [("REMOVE" if name == "note" else "SET", name)]
    # Another writer changes every other field meanwhile; its values stay.
    others = {"title": "other", "count": 9, "points": {"z": 9}, "data": {"z": 9}, "json": "z"}
    others.pop(name, None)
    await docs.patch(key, others, fields=ALL_FIELDS)
    await doc.update(*actions)
    assert doc.to_dict() == {**expected, **others}
    assert (await docs.get_or_raise(key, consistent=True)).to_dict() == doc.to_dict()
    assert dynamoxy.changes(doc) == []


async def test_changes_of_a_versioned_instance_with_unique_and_derived_fields(
    profiles: dynamoxy.Repository[Profile],
) -> None:
    profile = await profiles.get_or_raise(KEY)
    stale = await profiles.get_or_raise(KEY)
    profile.email, profile.plan = "bo@x", "gold"
    assert names(dynamoxy.changes(profile)) == [("SET", "email"), ("SET", "plan")]
    await profile.update(*dynamoxy.changes(profile), Profile.settings["seen"].set(1), condition=Profile.plan == "free")
    item = await raw(profiles, Profile.key(KEY))
    assert (item["email"], item["by_plan_pk"], item["settings"]) == ("bo@x", "PLAN#gold#eu", {"seen": 1})
    assert (await profiles.verify_unique()).ok
    stale.name = "Cy"
    with pytest.raises(dynamoxy.VersionConflictError):
        await stale.update(*dynamoxy.changes(stale))
    # By key, only what changed is written, on whatever is stored.
    merged = await profiles.update(KEY, *dynamoxy.changes(stale))
    assert (merged.name, merged.email) == ("Cy", "bo@x")


async def test_changes_in_a_transaction(client: dynamoxy.Client, docs: dynamoxy.Repository[Doc]) -> None:
    doc = await docs.get_or_raise(Doc.id.eq("d1"))
    doc.data["nested"] = 1
    async with client.transaction() as tx:
        tx.update(doc, *dynamoxy.changes(doc))
    assert (await raw(docs, {"id": "d1"}))["data"] == {"nested": 1}


async def test_what_reads_as_the_instance_holds_it_is_no_change(docs: dynamoxy.Repository[Doc]) -> None:
    # Other writers' forms of the same values, attributes that are missing, and one no field declares.
    await docs.table.put({"id": "d2", "count": Decimal("5.0"), "at": "2026-01-01T01:00:00+01:00", "note": None, "x": 1})
    doc = await docs.get_or_raise(Doc.id.eq("d2"))
    # Each read makes another token: the one this read made is no change, in copies of the instance too.
    for copied in (doc, copy.copy(doc), copy.deepcopy(doc), pickle.loads(pickle.dumps(doc))):
        with dynamoxy.use(docs.client):  # the unpickled one is bound to no repository
            assert dynamoxy.changes(copied) == []
            copied.token = "mine"
            assert names(dynamoxy.changes(copied)) == [("SET", "token")]
    doc = await docs.get_or_raise(Doc.id.eq("d2"))
    await docs.table.update({"id": "d2"}, dynamoxy.F("token").set("theirs"))
    doc.title = "u"
    await doc.update(*dynamoxy.changes(doc))
    item = await raw(docs, {"id": "d2"})
    assert (item["token"], item["title"], item["at"], item["x"]) == ("theirs", "u", "2026-01-01T01:00:00+01:00", 1)
    assert "count" in item
    assert "tags" not in item


async def test_a_value_that_cannot_be_encoded_again_can_be_cleared(docs: dynamoxy.Repository[Doc]) -> None:
    await docs.table.put({"id": "d5", "at": "0001-01-01T00:00:00+14:00", "token": "t"})
    doc = await docs.get_or_raise(Doc.id.eq("d5"))
    doc.at = None
    actions = dynamoxy.changes(doc)
    assert names(actions) == [("REMOVE", "at")]
    await doc.update(*actions)
    assert "at" not in await raw(docs, {"id": "d5"})


class Secret(Model, table="patch-secrets"):
    id: Attr[str] = partition_key()
    text: Attr[str]
    other: Attr[int] = field(default=0)

    @dynamoxy.after_load
    def decrypt(self) -> None:
        self.text = self.text.removeprefix("enc:")


async def test_what_an_after_load_hook_changes_is_no_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Secret)
    secrets = client.model(Secret)
    await secrets.table.put({"id": "1", "text": "enc:plain"})
    secret = await secrets.get_or_raise(Secret.id.eq("1"))
    assert secret.text == "plain"
    secret.other = 1
    for instance in (secret, pickle.loads(pickle.dumps(secret))):
        with dynamoxy.use(client):
            assert names(dynamoxy.changes(instance)) == [("SET", "other")]


async def test_changes_are_refused_without_a_stored_item(docs: dynamoxy.Repository[Doc]) -> None:
    with pytest.raises(ValueError, match="not loaded"):
        dynamoxy.changes(Doc(id="new"))
    partial = await docs.query(Doc.id.eq("d1")).project(Doc.title, as_model=True).first()
    assert partial is not None
    with pytest.raises(ValueError, match="projection"):
        dynamoxy.changes(partial)


async def test_keys_and_immutable_fields_cannot_change(profiles: dynamoxy.Repository[Profile]) -> None:
    profile = await profiles.get_or_raise(KEY)
    profile.tenant = "t2"
    with pytest.raises(ValueError, match="key of this instance changed"):
        dynamoxy.changes(profile)
    profile = await profiles.get_or_raise(KEY)
    profile.signup_code = "s2"
    with pytest.raises(ValueError, match="signup_code is immutable"):
        dynamoxy.changes(profile)


class Span(Model, table="patch-spans"):
    id: Attr[str] = partition_key()
    start: Attr[int]
    end: Attr[int]
    sizes: Attr[list[int]] = field(default_factory=list, max_length=2)
    days: Attr[list[datetime]] = field(default_factory=list)

    @dynamoxy.validator
    def ordered(self) -> None:
        if self.start > self.end:
            raise ValueError("start must not be after end")


async def test_changed_values_are_validated_with_the_model_validators(client: dynamoxy.Client) -> None:
    await client.create_tables(Span)
    span = await client.model(Span).create(Span(id="1", start=1, end=2))
    span.start = 3
    span.sizes += [1, 2]
    span.sizes.append(3)  # in place: no assignment validates it
    with pytest.raises(dynamoxy.ValidationError) as caught:
        dynamoxy.changes(span)
    assert [problem.path for problem in caught.value.errors] == ["sizes"]
    span.sizes = []
    with pytest.raises(dynamoxy.ValidationError, match="start must not be after end"):
        dynamoxy.changes(span)
    span.start = 1
    span.days.append("2026-01-01")  # type: ignore[arg-type]  # pyrefly: ignore[bad-argument-type]
    with pytest.raises(dynamoxy.ValidationError, match="days: "):
        dynamoxy.changes(span)


class Part(Document):
    name: Attr[str]
    part_id: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex)


class Kit(Model, table="patch-kits"):
    id: Attr[str] = partition_key()
    labels: Attr[set[str]]
    title: Attr[str] = field(default="")
    parts: Attr[list[Part]] = field(default_factory=list)

    @dynamoxy.after_load
    def noticed(self) -> None:
        for part in self.parts:
            part.name = part.name.lower()


async def test_members_that_each_read_makes_are_no_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Kit)
    kits = client.model(Kit)
    await kits.table.put({"id": "1", "labels": {"a"}, "parts": [{"name": "Bolt"}]})
    kit = await kits.get_or_raise(Kit.id.eq("1"))
    assert dynamoxy.changes(kit) == []
    await kits.update(kit, Kit.title.set("x"))  # refreshed with another id
    assert dynamoxy.changes(kit) == []
    kit.parts[0].part_id = "p1"
    assert names(dynamoxy.changes(kit)) == [("SET", "parts")]
    await kit.save()
    made = kit.parts[0].part_id
    kit.parts[0].part_id = "p2"
    await kit.save()
    kit.parts[0].part_id = made
    assert names(dynamoxy.changes(kit)) == [("SET", "parts")], "back to an earlier value is a change"


async def test_a_default_of_the_wrong_type_fails_writes_not_reads(client: dynamoxy.Client) -> None:
    class Made(Model, table="patch-made"):
        id: Attr[str] = partition_key()
        title: Attr[str] = field(default="")
        made_on: Attr[datetime] = field(default_factory=lambda: cast("datetime", datetime.now(UTC).date()))

    await client.create_tables(Made)
    mades = client.model(Made)
    await mades.table.put({"id": "1"})
    made = await mades.get_or_raise(Made.id.eq("1"))
    made.title = "x"
    with pytest.raises(dynamoxy.ValidationError, match="made_on: "):
        dynamoxy.changes(made)


async def test_an_upsert_needs_a_required_set(client: dynamoxy.Client) -> None:
    await client.create_tables(Kit)
    with pytest.raises(dynamoxy.ValidationError, match="labels: is required"):
        await client.model(Kit).patch(Kit.id.eq("2"), {"title": "x"}, upsert=True, fields=ALL_FIELDS)


async def test_values_that_cannot_be_sent_are_listed(client: dynamoxy.Client, docs: dynamoxy.Repository[Doc]) -> None:
    for body in ({"title": "\ud800", "nope": 1}, {"anything": float("nan"), "nope": 1}):
        with pytest.raises(dynamoxy.ValidationError) as caught:
            await docs.patch(Doc.id.eq("d1"), body, fields=ALL_FIELDS)
        assert [problem.path for problem in caught.value.errors] == list(body)
    with pytest.raises(dynamoxy.ValidationError, match="joined: "):
        client.model(Customer).patch_actions({"joined": "0001-01-01T00:00:00+14:00"}, fields=ALL_FIELDS)


async def test_containers_of_other_classes_are_not_shared(docs: dynamoxy.Repository[Doc]) -> None:
    counts = collections.Counter({"a": 1})
    doc = await docs.create(Doc(id="d4", data={"counts": counts}))
    assert dynamoxy.changes(doc) == []
    doc.data["counts"]["a"] += 1
    assert names(dynamoxy.changes(doc)) == [("SET", "data")]


async def test_changes_of_pydantic_models(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer)
    customers = client.model(Customer)
    await Customer.create(client, id="c1", fullName="Ada", email="ada@x", shipping={"city": "Lund"})
    customer = await customers.get_or_raise(dynamoxy.attr(Customer.customer_id).eq("c1"))
    assert dynamoxy.changes(customer) == []
    assert customer.shipping is not None
    customer.shipping.city = "Malmö"
    customer.labels.add("a")
    customer.email = "BO@x"
    assert names(dynamoxy.changes(customer)) == [("SET", "email"), ("SET", "labels"), ("SET", "shipping")]
    await customer.update(*dynamoxy.changes(customer))
    assert (await raw(customers, {"customer_id": "c1"}))["shipping"] == {"city": "Malmö"}
    assert customer.email == "bo@x"
    assert (await customers.verify_unique()).ok


async def test_a_derived_index_key_of_a_counter_follows(client: dynamoxy.Client) -> None:
    await client.create_tables(Player, Order)
    player = await client.model(Player).create(Player(player_id="p1", name="Ada"))
    player.score += 7
    await player.update(*dynamoxy.changes(player))
    assert player.rank == "SCORE#00000007"
    orders = client.model(Order)
    order = await orders.create(Order(customer_id="c", order_id="o", placed_at=datetime.now(UTC), total=Decimal(1)))
    await orders.patch(
        (Order.customer_id.eq("c"), Order.order_id.eq("o")), {"status": OrderStatus.PAID}, fields=ALL_FIELDS
    )
    assert (await order.refresh()).gsi1pk == "STATUS#paid"


async def test_an_empty_patch_settles_an_update_whose_answer_was_lost() -> None:
    client = dynamoxy.testing.memory_client(
        tables=(User,), retry=dynamoxy.RetryPolicy(max_attempts=1, base_delay=0, max_delay=0)
    )
    users = client.model(User)
    user = await users.create(User(user_id="u1", email="a@x", name="Ada"))
    dynamoxy.testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    dynamoxy.testing.inject_fault(client, operation="GetItem", error="throttling")
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await users.update(user, User.name.set("Bo"))
    assert (await users.patch(user, {}, fields=ALL_FIELDS)).name == "Bo"


@pytest.mark.parametrize("call", ["update", "save", "create", "delete"])
async def test_a_settling_write_that_fails_leaves_no_changes(call: str) -> None:
    # The write finds the lost update applied and fails after it: the instance is as it was, and so is
    # what its read made (a default the stored item lacks is not a change of the instance).
    client = dynamoxy.testing.memory_client(
        tables=(Kit,), retry=dynamoxy.RetryPolicy(max_attempts=1, base_delay=0, max_delay=0)
    )
    kits = client.model(Kit)
    await kits.table.put({"id": "1", "labels": {"a"}, "parts": [{"name": "Bolt"}]})
    kit = await kits.get_or_raise(Kit.id.eq("1"))
    dynamoxy.testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    dynamoxy.testing.inject_fault(client, operation="GetItem", error="throttling")
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await kits.update(kit, Kit.title.set("x"))
    part_id = kit.parts[0].part_id
    assert dynamoxy.changes(kit) == []

    operation = {"update": "UpdateItem", "delete": "DeleteItem"}.get(call, "PutItem")
    settled: list[dynamoxy.Event] = []
    client.on("request.outcome_settled", settled.append)

    async def fail_once_settled(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if settled and request.operation == operation:
            raise RuntimeError("cut")
        return await call_next(request)

    client.use(fail_once_settled)
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "update": lambda: kits.update(kit, Kit.title.set("y")),
        "save": lambda: kits.save(kit),
        "create": lambda: kits.create(kit),
        "delete": lambda: kits.delete(kit, condition=Kit.title != "x"),  # fails on what the lost update wrote
    }
    with pytest.raises(RuntimeError, match="cut"):
        await calls[call]()
    assert len(settled) == 1
    assert kit.parts[0].part_id == part_id
    assert dynamoxy.changes(kit) == []


# ---- rules and hooks that need the whole item ---------------------------------------------------


class Slot(PydanticModel, table="patch-slots"):
    """Pydantic rules that one value alone does not show."""

    id: Annotated[str, dynamoxy.PartitionKey()]
    start: int = pydantic.Field(alias="from")
    end: int
    password: str = ""
    note: str = ""

    @pydantic.field_validator("password")
    @classmethod
    def hashed(cls, value: str, info: pydantic.ValidationInfo) -> str:
        if value == info.data.get("id"):
            raise ValueError("must not be the id")
        return value if not value or value.startswith("hash:") else f"hash:{value}"

    @pydantic.model_validator(mode="after")
    def ordered(self) -> Slot:
        if self.end < self.start:
            raise ValueError("ends before it starts")
        return self


class VersionedSlot(Slot, table="patch-versioned-slots"):
    version: Annotated[str | None, dynamoxy.Version()] = None


class Page(Model, table="patch-pages"):
    """A validator that sets another field, and hooks that encrypt one."""

    id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    slug: Attr[str] = field(default="")
    start: Attr[int] = field(default=0)
    end: Attr[int] = field(default=9)
    secret: Attr[str | None] = field(default=None)
    sealed: Attr[str] = field(default="")
    tags: Attr[list[str]] = field(default_factory=list)

    @dynamoxy.validator
    def check(self) -> None:
        self.slug = self.name.strip().lower().replace(" ", "-")
        if self.end < self.start:
            raise ValueError("ends before it starts")

    @dynamoxy.before_save
    def encrypt(self) -> None:
        nonce = uuid.uuid4().hex  # another text each time
        self.secret = f"enc:{nonce}:{self.secret}" if self.secret is not None else None
        self.sealed = f"enc:{nonce}:{self.name}/{self.start}"

    @dynamoxy.after_load
    def decrypt(self) -> None:
        self.secret = self.secret.split(":", 2)[2] if self.secret is not None else None
        self.sealed = self.sealed.split(":", 2)[2] if self.sealed else ""


def meanwhile(client: dynamoxy.Client, write: Callable[[], Awaitable[Any]], times: int = 1) -> list[str]:
    """Another writer writes right before the next ``times`` updates of the client."""
    sent: list[str] = []
    busy = False

    async def before(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal busy, times
        if not busy:
            sent.append(request.operation)
            if request.operation in ("UpdateItem", "TransactWriteItems") and times:
                times -= 1
                busy = True
                try:
                    await write()
                finally:
                    busy = False
        return await call_next(request)

    client.use(before)
    return sent


@pytest.mark.parametrize("model", [Slot, VersionedSlot])
@pytest.mark.parametrize("by", ["key", "instance"])
async def test_a_patch_never_stores_an_item_that_its_pydantic_model_refuses(
    client: dynamoxy.Client, model: type[Any], by: str
) -> None:
    await client.create_tables(model)
    slots = client.model(model)
    key = dynamoxy.attr(model.id).eq("1")
    created = await slots.create(model(**{"id": "1", "from": 1, "end": 2}))
    target = key if by == "key" else created
    before = await raw(slots, {"id": "1"})
    for body, path, message in (
        ({"end": 0}, "__model__", "ends before it starts"),
        ({"from": 5}, "__model__", "ends before it starts"),
        ({"password": "1", "note": "x"}, "password", "must not be the id"),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=message) as caught:
            await slots.patch(target, body, fields=ALL_FIELDS)
        assert not isinstance(caught.value, dynamoxy.ItemDecodeError)
        assert [problem.path for problem in caught.value.errors] == [path]
    assert await raw(slots, {"id": "1"}) == before
    # Both together fit, although neither does with what is stored.
    patched = await slots.patch(target, {"from": 5, "end": 6, "password": "pw"}, fields=ALL_FIELDS)
    assert (patched.start, patched.end, patched.password) == (5, 6, "hash:pw")
    item = await raw(slots, {"id": "1"})
    assert item["password"] == "hash:pw", "the validator that takes a ValidationInfo ran"
    assert await slots.get(key) == patched
    assert (await slots.patch(target, {}, fields=ALL_FIELDS)).end == 6


async def test_the_validated_item_is_the_one_that_is_written(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot, VersionedSlot, Page)
    for model in (Slot, VersionedSlot):
        slots: Any = client.model(model)
        key = dynamoxy.attr(model.id).eq("1")
        await slots.create(model(**{"id": "1", "from": 1, "end": 9}))

        async def move(slots: Any = slots, key: Any = key) -> None:
            await slots.update(key, dynamoxy.attr(Slot.start).set(8), dynamoxy.attr(Slot.note).set("theirs"))

        sent = meanwhile(client, move)
        with pytest.raises(dynamoxy.ValidationError, match="ends before it starts"):
            await slots.patch(key, {"end": 5}, fields=ALL_FIELDS)
        assert sent == ["GetItem", "UpdateItem", "GetItem"]
        assert (await slots.get_or_raise(key)).end == 9
        await slots.update(key, dynamoxy.attr(Slot.start).set(1))
        meanwhile(client, move)
        patched = await slots.patch(key, {"end": 10}, fields=ALL_FIELDS)
        assert (patched.start, patched.end, patched.note) == (8, 10, "theirs"), "made again on the changed item"


class UniqueSlot(Slot, table="patch-unique-slots"):
    email: Annotated[str, dynamoxy.Unique()]


async def test_a_patch_with_rules_that_runs_as_a_transaction(client: dynamoxy.Client) -> None:
    await client.create_tables(UniqueSlot)
    slots = client.model(UniqueSlot)
    key = dynamoxy.attr(UniqueSlot.id).eq("1")
    for number in ("1", "2"):
        await slots.create(UniqueSlot(**{"id": number, "from": 1, "end": 9, "email": f"{number}@x"}))  # type: ignore[arg-type]

    async def move() -> None:
        await slots.update(key, dynamoxy.attr(UniqueSlot.start).set(8))

    meanwhile(client, move)
    with pytest.raises(dynamoxy.ValidationError, match="ends before it starts"):
        await slots.patch(key, {"end": 5, "email": "new@x"}, fields=ALL_FIELDS)
    meanwhile(client, move)
    assert (await slots.patch(key, {"end": 10, "email": "new@x"}, fields=ALL_FIELDS)).start == 8
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await slots.patch(key, {"email": "2@x"}, fields=ALL_FIELDS)
    assert (await slots.verify_unique()).ok


async def test_a_writer_that_leaves_the_version_is_seen(client: dynamoxy.Client) -> None:
    await client.create_tables(VersionedSlot)
    slots = client.model(VersionedSlot)
    slot = await slots.create(VersionedSlot(**{"id": "1", "from": 1, "end": 9}))  # type: ignore[arg-type]

    async def other_tool() -> None:
        await slots.table.update({"id": "1"}, dynamoxy.F("start").set(8))

    meanwhile(client, other_tool)
    with pytest.raises(dynamoxy.ValidationError, match="ends before it starts"):
        await slots.patch(slot, {"end": 5}, fields=ALL_FIELDS)


async def test_conditions_and_missing_items_of_a_patch_with_rules(client: dynamoxy.Client) -> None:
    await client.create_tables(VersionedSlot)
    slots = client.model(VersionedSlot)
    key = dynamoxy.attr(VersionedSlot.id).eq("1")
    end = dynamoxy.attr(VersionedSlot.end)
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await slots.patch(key, {"end": 3}, fields=ALL_FIELDS)
    with pytest.raises(dynamoxy.ValidationError, match="ends before it starts"):
        await slots.patch(key, {"from": 5, "end": 3}, fields=ALL_FIELDS, upsert=True)
    created = await slots.patch(key, {"from": 1, "end": 3, "password": "x"}, fields=ALL_FIELDS, upsert=True)
    assert (created.start, created.end, created.password, created.note) == (1, 3, "hash:x", "")
    stale = await slots.get_or_raise(key)
    assert (await slots.patch(key, {"from": 1, "end": 4}, fields=ALL_FIELDS, upsert=True, condition=end == 3)).end == 4
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await slots.patch(key, {"end": 5}, fields=ALL_FIELDS, condition=end == 3)
    assert not isinstance(caught.value, dynamoxy.VersionConflictError)
    with pytest.raises(dynamoxy.VersionConflictError):
        await slots.patch(stale, {"end": 5}, fields=ALL_FIELDS)

    async def delete() -> None:
        await slots.delete(key)

    meanwhile(client, delete)
    recreated = await slots.patch(key, {"from": 2, "end": 7}, fields=ALL_FIELDS, upsert=True)
    assert (recreated.start, recreated.end, recreated.password) == (2, 7, "")
    meanwhile(client, delete)
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await slots.patch(key, {"end": 8}, fields=ALL_FIELDS)


async def test_writers_that_never_stop_end_a_patch(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot)
    slots = client.model(Slot)
    key = dynamoxy.attr(Slot.id).eq("1")
    await slots.create(Slot(**{"id": "1", "from": 1, "end": 9}))  # type: ignore[arg-type]
    count = 0

    async def write() -> None:
        nonlocal count
        count += 1
        await slots.table.update({"id": "1"}, dynamoxy.F("note").set(str(count)))

    meanwhile(client, write, times=1000)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await slots.patch(key, {"end": 10}, fields=ALL_FIELDS)
    assert count < 20


async def test_an_item_that_does_not_read_is_no_error_of_the_body(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot)
    slots = client.model(Slot)
    await slots.table.put({"id": "1", "start": 5, "end": 1})
    with pytest.raises(dynamoxy.ItemDecodeError):
        await slots.patch(dynamoxy.attr(Slot.id).eq("1"), {"note": "x"}, fields=ALL_FIELDS)
    assert "note" not in await raw(slots, {"id": "1"})


async def test_a_patch_with_a_token_and_rules_applies_once(client: dynamoxy.Client) -> None:
    await client.create_tables(VersionedSlot)
    slots = client.model(VersionedSlot)
    key = dynamoxy.attr(VersionedSlot.id).eq("1")
    await slots.create(VersionedSlot(**{"id": "1", "from": 1, "end": 9}))  # type: ignore[arg-type]
    token = uuid.uuid4().hex  # DynamoDB's tokens are the account's, not the table's
    first = await slots.patch(key, {"end": 5}, fields=ALL_FIELDS, token=token)
    again = await slots.patch(key, {"end": 5}, fields=ALL_FIELDS, token=token)
    assert (first.end, first.version) == (5, again.version)


@pytest.mark.parametrize("how", ["patch by key", "patch", "changes", "save"])
async def test_what_validators_and_hooks_store(client: dynamoxy.Client, how: str) -> None:
    """``patch()`` and ``changes()`` store what ``save()`` does, and only the fields that changed."""
    await client.create_tables(Page)
    pages = client.model(Page)
    key = Page.id.eq("1")
    await pages.create(Page(id="1", name="First", secret=None))
    before = await raw(pages, {"id": "1"})
    page = await pages.get_or_raise(key)
    assert dynamoxy.changes(page) == []

    async def change(**values: Any) -> list[tuple[str, str]]:
        if how.startswith("patch"):
            await pages.patch(key if how == "patch by key" else page, values, fields=ALL_FIELDS)
            return []
        for name, value in values.items():
            setattr(page, name, value)
        if how == "save":
            await page.save()
            await page.refresh(consistent=True)
            return []
        actions = dynamoxy.changes(page)
        assert names(dynamoxy.changes(page)) == names(actions), "the first call has them all"
        await page.update(*actions)
        return names(actions)

    written = await change(secret="s3cret")
    assert written in ([], [("SET", "secret")])
    item = await raw(pages, {"id": "1"})
    assert item["secret"].startswith("enc:")
    assert item["secret"].endswith(":s3cret")
    if how != "save":
        assert item["sealed"] == before["sealed"], "encrypted anew, but the same text: left alone"
    written = await change(name="Second Page")
    assert written in ([], [("SET", "name"), ("SET", "slug"), ("SET", "sealed")])
    after = await raw(pages, {"id": "1"})
    assert (after["name"], after["slug"]) == ("Second Page", "second-page")
    assert after["sealed"].endswith(":Second Page/0")
    if how != "save":
        assert after["secret"] == item["secret"]
        assert page.secret == "s3cret" or how == "patch by key"
    with pytest.raises(dynamoxy.ValidationError, match="ends before it starts"):
        await change(end=-1)
    page = await pages.get_or_raise(key, consistent=True)
    assert (page.secret, page.sealed, page.end) == ("s3cret", "Second Page/0", 9)
    await change(secret=None)
    assert "secret" not in await raw(pages, {"id": "1"})


async def test_an_error_after_the_write_does_not_write_again(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot, UniqueSlot)
    cases: list[tuple[Any, dict[str, Any]]] = [(Slot, {}), (UniqueSlot, {"email": "1@x"})]
    for model, values in cases:
        slots: Any = client.model(model)
        slot = await slots.create(model(**{"id": "1", "from": 1, "end": 9, **values}))
        calls: list[int] = []

        async def fail(
            instance: Slot,
            context: dynamoxy.HookContext,
            slots: Any = slots,
            calls: list[int] = calls,
            model: Any = model,
        ) -> None:
            if type(instance) is model:
                calls.append(instance.end)
                await slots.table.update({"id": "1"}, dynamoxy.F("note").set("x"), condition=dynamoxy.F("no").exists())

        client.hook("after_update", model)(fail)
        bodies: list[dict[str, Any]] = [{"end": 8}, {"end": 7, "email": "2@x"}][: 1 + len(values)]
        for body in bodies:
            for token in (None, uuid.uuid4().hex):
                calls.clear()
                with pytest.raises(dynamoxy.AfterHookError) as caught:
                    await slots.patch(slot, body, fields=ALL_FIELDS, token=token)
                assert isinstance(caught.value.error, dynamoxy.ConditionalCheckFailedError)
                assert calls == [body["end"]]
                assert (await raw(slots, {"id": "1"}))["end"] == body["end"]


class Coded(Model, table="patch-coded"):
    """A hook that fills an immutable field once."""

    id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    code: Attr[str | None] = field(default=None, immutable=True)
    handle: Attr[str | None] = field(default=None, immutable=True, unique=True)

    @dynamoxy.before_save
    def fill(self) -> None:
        self.code = self.code or uuid.uuid4().hex
        self.handle = self.handle or f"@{self.id}"


@pytest.mark.parametrize("how", ["key", "instance", "changes"])
async def test_a_hook_may_fill_an_immutable_field_once(client: dynamoxy.Client, how: str) -> None:
    await client.create_tables(Coded)
    coded = client.model(Coded)
    key = Coded.id.eq("1")
    await coded.table.put({"id": "1", "title": "old"})  # stored before the field existed

    async def change(title: str) -> Coded:
        instance = await coded.get_or_raise(key, consistent=True)
        if how == "changes":
            instance.title = title
            return await instance.update(*dynamoxy.changes(instance))
        return await coded.patch(key if how == "key" else instance, {"title": title}, fields=ALL_FIELDS)

    first = await change("a")
    assert first.code
    assert first.handle == "@1"
    second = await change("b")
    assert (second.title, second.code, second.handle) == ("b", first.code, "@1")
    stale = await coded.get_or_raise(key, consistent=True)
    created = await coded.patch(Coded.id.eq("2"), {"title": "c"}, fields=ALL_FIELDS, upsert=True)
    assert created.code
    assert (await coded.patch(Coded.id.eq("2"), {"title": "d"}, fields=ALL_FIELDS)).code == created.code
    assert (await coded.verify_unique()).ok
    with pytest.raises(dynamoxy.ValidationError, match="code: is immutable"):
        await coded.patch(stale, {"code": "mine"}, fields=ALL_FIELDS)
    with pytest.raises(ValueError, match="immutable"):
        await stale.update(Coded.code.set("mine"))


async def test_changes_gives_an_immutable_field_its_first_value(client: dynamoxy.Client) -> None:
    class Plain(Model, table="patch-first-value"):
        id: Attr[str] = partition_key()
        code: Attr[str | None] = field(default=None, immutable=True)

    await client.create_tables(Plain)
    plain = client.model(Plain)
    one = await plain.create(Plain(id="1"))
    one.code = "a"
    one = await one.update(*dynamoxy.changes(one))
    assert (await raw(plain, {"id": "1"}))["code"] == "a"
    one.code = "b"
    with pytest.raises(ValueError, match="immutable"):
        dynamoxy.changes(one)


async def test_the_first_value_of_an_immutable_field_is_kept(client: dynamoxy.Client) -> None:
    await client.create_tables(Coded)
    coded = client.model(Coded)
    await coded.table.put({"id": "1"})
    instance = await coded.get_or_raise(Coded.id.eq("1"), consistent=True)
    instance.title = "a"
    actions = dynamoxy.changes(instance)
    await coded.table.update({"id": "1"}, dynamoxy.F("code").set("theirs"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await coded.update(Coded.id.eq("1"), *actions)
    assert (await raw(coded, {"id": "1"}))["code"] == "theirs"


async def test_a_stale_instance_does_not_refuse_what_the_item_accepts(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot, VersionedSlot)
    slots, versioned = client.model(Slot), client.model(VersionedSlot)
    slot = await slots.create(Slot(**{"id": "1", "from": 5, "end": 9}))  # type: ignore[arg-type]
    held = await versioned.create(VersionedSlot(**{"id": "1", "from": 5, "end": 9}))  # type: ignore[arg-type]
    for repository, model in ((slots, Slot), (versioned, VersionedSlot)):
        others: Any = repository
        await others.update(dynamoxy.attr(model.id).eq("1"), dynamoxy.attr(Slot.start).set(1))
    assert (await slots.patch(slot, {"end": 3}, fields=ALL_FIELDS)).end == 3
    with pytest.raises(dynamoxy.VersionConflictError, match="expected version"):
        await versioned.patch(held, {"end": 3}, fields=ALL_FIELDS)
    await versioned.delete(dynamoxy.attr(VersionedSlot.id).eq("1"))
    with pytest.raises(dynamoxy.VersionConflictError, match="was deleted"):
        await versioned.patch(held, {"end": 3}, fields=ALL_FIELDS)


async def test_an_upsert_by_key_stores_what_validators_and_hooks_make(client: dynamoxy.Client) -> None:
    await client.create_tables(Page)
    pages = client.model(Page)
    created = await pages.patch(Page.id.eq("2"), {"name": "New One"}, fields=ALL_FIELDS, upsert=True)
    assert (created.slug, created.sealed, created.end) == ("new-one", "New One/0", 9)
    item = await raw(pages, {"id": "2"})
    assert (item["slug"], item["end"]) == ("new-one", 9)
    assert item["sealed"].startswith("enc:")


async def test_client_hooks_of_a_save_run_for_patches_and_changes(
    client: dynamoxy.Client, docs: dynamoxy.Repository[Doc]
) -> None:
    contexts: list[str] = []

    @client.hook("before_save", Doc)
    def upper(doc: Doc, context: dynamoxy.HookContext) -> None:
        contexts.append(context.operation)
        doc.title = doc.title.upper()

    assert (await docs.patch(Doc.id.eq("d1"), {"title": "a"}, fields=ALL_FIELDS)).title == "A"
    doc = await docs.get_or_raise(Doc.id.eq("d1"), consistent=True)
    doc.title = "b"
    await doc.update(*dynamoxy.changes(doc))
    assert (doc.title, contexts) == ("B", ["update", "update"])

    @client.hook("before_save", Doc)
    async def later(doc: Doc, context: dynamoxy.HookContext) -> None:
        doc.title += "!"

    assert (await docs.patch(Doc.id.eq("d1"), {"title": "c"}, fields=ALL_FIELDS)).title == "C!"
    doc.title = "d"
    with pytest.raises(TypeError, match="asynchronous"):
        dynamoxy.changes(doc)


async def test_actions_made_without_the_item_are_refused_where_rules_need_it(client: dynamoxy.Client) -> None:
    for model in (Slot, Page):
        with pytest.raises(TypeError, match=r"tx\.save\(\) it"):
            client.model(model).patch_actions({}, fields=ALL_FIELDS)


def test_which_models_need_the_whole_item() -> None:
    class Plain(PydanticModel, table="patch-plain"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        name: Annotated[str, pydantic.AfterValidator(str.strip)] = ""
        nested: Shipping | None = None
        _cache: int = pydantic.PrivateAttr(default=0)

    class Before(Plain, table="patch-before"):
        @pydantic.model_validator(mode="before")
        @classmethod
        def check(cls, data: Any) -> Any:
            return data

    class Wrapped(Plain, table="patch-wrapped"):
        @pydantic.model_validator(mode="wrap")
        @classmethod
        def check(cls, data: Any, handler: Any) -> Any:
            return handler(data)

    class PostInit(Plain, table="patch-post-init"):
        @override
        def model_post_init(self, context: Any) -> None:
            assert self.name != "x"

    class Info(Plain, table="patch-info"):
        other: Annotated[list[Annotated[str, pydantic.AfterValidator(lambda value, info: value)]], "x"] = []  # noqa: RUF012

    class Recursive(PydanticModel, table="patch-recursive"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        tree: Tree | None = None

    found = {model.__name__: schema_of(model).validates_whole for model in (Plain, Before, Wrapped, PostInit, Info)}
    assert found == {"Plain": False, "Before": True, "Wrapped": True, "PostInit": True, "Info": True}
    assert not schema_of(Recursive).validates_whole
    assert not schema_of(Customer).validates_whole
    assert not schema_of(Profile).validates_whole
    assert schema_of(Page).validates_whole


class Tree(pydantic.BaseModel):
    children: list[Tree] = []


@settings(max_examples=40, deadline=None, derandomize=True, suppress_health_check=[HealthCheck.too_slow])
@given(
    bodies=st.lists(
        st.dictionaries(st.sampled_from(["from", "end", "password", "note"]), st.integers(0, 4), min_size=1),
        min_size=2,
        max_size=6,
    ),
    versioned=st.booleans(),
)
def test_concurrent_patches_leave_an_item_that_reads(bodies: list[dict[str, Any]], versioned: bool) -> None:
    async def run() -> None:
        model: type[Any] = VersionedSlot if versioned else Slot
        client = dynamoxy.testing.memory_client(tables=(model,))
        slots = client.model(model)
        key = dynamoxy.attr(model.id).eq("1")
        await slots.create(model(**{"id": "1", "from": 1, "end": 2}))
        texts = [{name: value if name in ("from", "end") else str(value) for name, value in b.items()} for b in bodies]
        results = await asyncio.gather(
            *(slots.patch(key, body, fields=ALL_FIELDS) for body in texts), return_exceptions=True
        )
        for result in results:
            if isinstance(result, BaseException):
                assert isinstance(result, (dynamoxy.ValidationError, dynamoxy.ConditionalCheckFailedError)), result
                assert not isinstance(result, dynamoxy.ItemDecodeError)
        stored = await slots.get_or_raise(key)
        assert stored.start <= stored.end
        assert not stored.password or stored.password.startswith("hash:")

    asyncio.run(run())


# ---- what the values hold -------------------------------------------------------------------


async def test_a_list_that_looks_like_a_number_is_a_change(docs: dynamoxy.Repository[Doc]) -> None:
    await docs.patch(Doc.id.eq("d1"), {"anything": 5}, fields=ALL_FIELDS)
    doc = await docs.get_or_raise(Doc.id.eq("d1"), consistent=True)
    doc.anything = ["N", "5"]
    await doc.update(*dynamoxy.changes(doc))
    assert (await raw(docs, {"id": "d1"}))["anything"] == ["N", "5"]


class Sizes(Document):
    sizes: Attr[list[int]] = field(default_factory=list)


class Box(Model, table="patch-boxes"):
    id: Attr[str] = partition_key()
    inner: Attr[Sizes]


async def test_an_invalid_value_inside_a_nested_document_names_its_field(client: dynamoxy.Client) -> None:
    await client.create_tables(Box)
    box = await client.model(Box).create(Box(id="1", inner=Sizes(sizes=[1])))
    box.inner.sizes.append(cast("int", "x"))
    with pytest.raises(dynamoxy.ValidationError, match=r"inner: .*sizes: ") as caught:
        dynamoxy.changes(box)
    assert not isinstance(caught.value, dynamoxy.ItemDecodeError)
    assert "stored" not in str(caught.value)


def test_long_messages_are_cut() -> None:
    customers = dynamoxy.testing.memory_client().model(Customer)
    with pytest.raises(dynamoxy.ValidationError) as caught:
        customers.patch_actions({"labels": [{}] * 20_000, "x": 1}, fields=ALL_FIELDS)
    assert len(str(caught.value)) < 1_000
    assert max(len(problem.message) for problem in caught.value.errors) < 400
    with pytest.raises(dynamoxy.ValidationError) as caught:
        customers.patch_actions({f"n{number}" * 100: 1 for number in range(5_000)}, fields=ALL_FIELDS)
    assert len(str(caught.value)) < 4_000
    assert "and 4980 more" in str(caught.value)
    assert len(caught.value.errors) == 5_000


async def test_a_body_changed_after_the_call_changes_nothing(
    client: dynamoxy.Client, docs: dynamoxy.Repository[Doc]
) -> None:
    body: dict[str, Any] = {"data": {"a": {"b": 1}}, "json": {"a": [1]}, "anything": [[1]]}
    async with client.transaction() as tx:
        tx.update(Doc.id.eq("d1"), *docs.patch_actions(body, fields=ALL_FIELDS))
        body["data"]["a"]["b"] = 2
        body["json"]["a"].append(2)
        body["anything"][0].append(2)
    item = await raw(docs, {"id": "d1"})
    assert (item["data"], item["json"], item["anything"]) == ({"a": {"b": 1}}, {"a": [1]}, [[1]])


async def test_the_fields_a_call_may_change_are_named(profiles: dynamoxy.Repository[Profile]) -> None:
    calls: Any = profiles
    with pytest.raises(TypeError, match="fields"):
        await calls.patch(KEY, {"name": "Bo"})
    with pytest.raises(TypeError, match="fields"):
        calls.patch_actions({"name": "Bo"})


def must_be_json(value: dict[str, Any]) -> dict[str, Any]:
    if any(isinstance(entry, Decimal) for entry in value.values()):
        raise ValueError("must be JSON")
    return value


def not_none(value: set[str] | None) -> set[str] | None:
    if value is None:
        raise ValueError("must have a value")
    return value


class ReadBack(PydanticModel, table="patch-read-back"):
    """Fields that read another value than was written, which pydantic then validates."""

    id: Annotated[str, dynamoxy.PartitionKey()]
    meta: Annotated[dict[str, Any], pydantic.AfterValidator(must_be_json)] = pydantic.Field(default_factory=dict)
    expires: Annotated[datetime | None, dynamoxy.TTL(), pydantic.Field(gt=datetime(2030, 1, 1, tzinfo=UTC))] = None
    tags: Annotated[set[str] | None, pydantic.AfterValidator(not_none)] = pydantic.Field(default_factory=lambda: {"a"})
    name: Annotated[str, pydantic.Field(max_length=5), pydantic.AfterValidator(lambda text: f"{text}!")] = "ab"


@pytest.mark.parametrize(
    ("body", "what"),
    [
        ({"meta": {"x": 1.5}}, "must be JSON"),
        ({"expires": "2030-01-01T00:00:00.5Z"}, "greater than"),
        ({"tags": []}, "must have a value"),
        ({"name": "12345"}, "at most 5"),
    ],
)
async def test_a_value_is_validated_as_it_reads_back(client: dynamoxy.Client, body: dict[str, Any], what: str) -> None:
    await client.create_tables(ReadBack)
    items = client.model(ReadBack)
    key = dynamoxy.attr(ReadBack.id).eq("1")
    created = await items.create(ReadBack(id="1"))
    sent = requests(client)
    for upsert in (False, True):
        with pytest.raises(dynamoxy.ValidationError, match=f"could not be read back once stored: .*{what}") as caught:
            await items.patch(key, body, fields=ALL_FIELDS, upsert=upsert)
        assert [problem.path for problem in caught.value.errors] == list(body)
    with pytest.raises(dynamoxy.ValidationError, match=what):
        items.patch_actions(body, fields=ALL_FIELDS)
    assert sent == []
    if "meta" in body:
        created.meta["x"] = 1.5
        with pytest.raises(dynamoxy.ValidationError, match=what):
            dynamoxy.changes(created)
    good = {"meta": {"x": 1}, "expires": "2030-01-01T00:00:01.5Z", "tags": ["b"], "name": "abc"}
    patched = await items.patch(key, good, fields=ALL_FIELDS)
    assert patched == await items.get(key, consistent=True)


class WholeReadBack(PydanticModel, table="patch-read-back-whole"):
    """The same, where a rule of the whole item (or a hook) has the item validated."""

    id: Annotated[str, dynamoxy.PartitionKey()]
    name: str = ""
    meta: Annotated[dict[str, Any], pydantic.AfterValidator(must_be_json)] = pydantic.Field(default_factory=dict)

    @dynamoxy.before_save
    def note(self) -> None:
        if self.name == "half":
            self.meta = {"x": 0.5}


async def test_what_a_hook_sets_is_validated_as_it_reads_back(client: dynamoxy.Client) -> None:
    await client.create_tables(WholeReadBack)
    items = client.model(WholeReadBack)
    await items.create(WholeReadBack(id="1"))
    key = dynamoxy.attr(WholeReadBack.id).eq("1")
    with pytest.raises(dynamoxy.ValidationError, match="must be JSON"):
        await items.patch(key, {"name": "half"}, fields=ALL_FIELDS)
    assert (await items.get_or_raise(key, consistent=True)).name == ""


class NonceCodec(dynamoxy.Codec[Any]):
    """Another stored text for the same value each time, as encryption with a nonce gives."""

    dynamo_type = "S"

    @override
    def encode(self, value: Any) -> Any:
        return f"{uuid.uuid4().hex}:{value}"

    @override
    def decode(self, value: Any) -> Any:
        return value.split(":", 1)[1]


class Sealed(Model, table="patch-sealed"):
    id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    ssn: Attr[str | None] = field(default=None, codec=NonceCodec())
    first: Attr[str | None] = field(default=None, codec=NonceCodec(), immutable=True)


class HookedSealed(Sealed, table="patch-sealed-hooked"):
    @dynamoxy.before_save
    def trim(self) -> None:
        self.name = self.name.strip()


@pytest.mark.parametrize("model", [Sealed, HookedSealed])
async def test_a_codec_with_a_nonce_makes_no_changes(client: dynamoxy.Client, model: type[Sealed]) -> None:
    await client.create_tables(model)
    items = client.model(model)
    key = model.id.eq("1")
    await items.create(model(id="1", name="a", ssn="1", first="x"))
    held = await items.get_or_raise(key, consistent=True)
    assert dynamoxy.changes(held) == []
    held.name = "b"
    await items.update(key, model.ssn.set("2"))  # another writer
    await items.update(key, *dynamoxy.changes(held))
    now = await items.get_or_raise(key, consistent=True)
    assert (now.name, now.ssn, now.first) == ("b", "2", "x")
    before = await raw(items, {"id": "1"})
    await items.patch(key, {"name": "c"}, fields=ALL_FIELDS)
    after = await raw(items, {"id": "1"})
    assert (after["name"], after["ssn"], after["first"]) == ("c", before["ssn"], before["first"])
    now.ssn = "3"
    await items.update(key, *dynamoxy.changes(now))
    assert (await items.get_or_raise(key, consistent=True)).ssn == "3"


async def test_an_untouched_default_with_a_nonce_is_no_change(client: dynamoxy.Client) -> None:
    class Made(Model, table="patch-sealed-default"):
        id: Attr[str] = partition_key()
        secret: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex, codec=NonceCodec())
        tokens: Attr[list[str]] = field(default_factory=lambda: [uuid.uuid4().hex])

    await client.create_tables(Made)
    items = client.model(Made)
    await items.table.put({"id": "1"})
    held = await items.get_or_raise(Made.id.eq("1"), consistent=True)
    assert dynamoxy.changes(held) == []
    held.secret = "mine"
    await items.update(Made.id.eq("1"), *dynamoxy.changes(held))
    stored = await raw(items, {"id": "1"})
    assert stored["secret"].endswith(":mine")
    assert "tokens" not in stored


async def test_an_upsert_leaves_an_empty_immutable_set_out(client: dynamoxy.Client) -> None:
    class Labeled(Model, table="patch-immutable-set"):
        id: Attr[str] = partition_key()
        name: Attr[str] = field(default="")
        labels: Attr[set[str]] = field(default_factory=set, immutable=True)

        @dynamoxy.before_save
        def label(self) -> None:
            if self.name == "labeled":
                self.labels = self.labels or {"a"}

    await client.create_tables(Labeled)
    items = client.model(Labeled)
    key = Labeled.id.eq("1")
    created = await items.patch(key, {"name": "x"}, fields=ALL_FIELDS, upsert=True)
    assert (created.name, created.labels) == ("x", set())
    assert "labels" not in await raw(items, {"id": "1"})
    assert (await items.patch(key, {"name": "labeled"}, fields=ALL_FIELDS)).labels == {"a"}
    assert (await items.patch(key, {"name": "y"}, fields=ALL_FIELDS, upsert=True)).labels == {"a"}


async def test_what_a_hook_changes_is_checked_as_save_checks_it(client: dynamoxy.Client) -> None:
    class Coded(Model, table="patch-hook-rules"):
        id: Attr[str] = partition_key()
        name: Attr[str] = field(default="")
        slug: Attr[str] = field(default="", pattern="[a-z]*")
        note: Attr[str] = field(default="", max_length=3)

        @dynamoxy.before_save
        def make(self) -> None:
            self.slug = self.name

    await client.create_tables(Coded)
    items = client.model(Coded)
    key = Coded.id.eq("1")
    await items.table.put({"id": "1", "name": "a", "note": "older, and longer than allowed now"})
    held = await items.get_or_raise(key, consistent=True)
    with pytest.raises(dynamoxy.ValidationError, match="slug: must match the pattern"):
        await items.patch(key, {"name": "A 1"}, fields=ALL_FIELDS)
    held.name = "A 1"
    with pytest.raises(dynamoxy.ValidationError, match="slug: must match the pattern"):
        dynamoxy.changes(held)
    patched = await items.patch(key, {"name": "b"}, fields=ALL_FIELDS)
    assert (patched.name, patched.slug) == ("b", "b"), "a field that nobody changed may break a newer rule"


async def test_changes_of_an_instance_that_holds_a_lock(client: dynamoxy.Client) -> None:
    class Locked(Model, table="patch-locked"):
        id: Attr[str] = partition_key()
        tags: Attr[list[str]] = field(default_factory=list)

        @dynamoxy.before_save
        def order(self) -> None:
            self.tags.sort()

    class LockedPydantic(PydanticModel, table="patch-locked-pydantic"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        tags: list[str] = pydantic.Field(default_factory=list)
        _lock: Any = pydantic.PrivateAttr(default_factory=threading.Lock)

        @dynamoxy.before_save
        def order(self) -> None:
            assert self._lock is not None
            self.tags.sort()

    await client.create_tables(Locked, LockedPydantic)
    for model in (Locked, LockedPydantic):
        items: Any = client.model(model)
        await items.create(model(id="1"))
        held: Any = await items.get_or_raise(dynamoxy.attr(model.id).eq("1"), consistent=True)
        if model is Locked:
            held.lock = threading.Lock()
        held.tags += ["b", "a"]
        actions = dynamoxy.changes(held)
        assert held.tags == ["b", "a"], "the hook ran on a copy"
        assert (await held.update(*actions)).tags == ["a", "b"]


class Line(Model):
    sku: Attr[str]
    price: Attr[int]
    quantity: Attr[int]
    total: Attr[int] = field(default=0)


class Basket(Model, table="patch-basket"):
    """Hooks that reach the fields through a cached index, and that empty a list which is no field."""

    id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    lines: Attr[list[Line]] = field(default_factory=list)
    history: Attr[list[str]] = field(default_factory=list)

    @functools.cached_property
    def by_sku(self) -> dict[str, Line]:
        return {line.sku: line for line in self.lines}

    @functools.cached_property
    def notes(self) -> list[str]:
        return []

    @dynamoxy.before_save
    def finish(self) -> None:
        for line in self.by_sku.values():
            line.total = line.price * line.quantity
        self.history = [*self.history, *self.notes]
        self.notes.clear()


class PydanticLine(pydantic.BaseModel):
    sku: str
    price: int
    quantity: int
    total: int = 0


class PydanticBasket(PydanticModel, table="patch-basket-pydantic"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    title: str = ""
    lines: list[PydanticLine] = pydantic.Field(default_factory=list)
    history: list[str] = pydantic.Field(default_factory=list)
    _notes: list[str] = pydantic.PrivateAttr(default_factory=list)
    _lock: Any = pydantic.PrivateAttr(default=None)

    @functools.cached_property
    def by_sku(self) -> dict[str, PydanticLine]:
        return {line.sku: line for line in self.lines}

    @property
    def notes(self) -> list[str]:
        return self._notes

    @dynamoxy.before_save
    def finish(self) -> None:
        for line in self.by_sku.values():
            line.total = line.price * line.quantity
        self.history = [*self.history, *self._notes]
        self._notes.clear()


def give_lock(basket: Any) -> None:
    basket._lock = threading.Lock()


@pytest.mark.parametrize("locked", [False, True])
@pytest.mark.parametrize(("model", "line"), [(Basket, Line), (PydanticBasket, PydanticLine)])
async def test_hooks_of_changes_leave_everything_the_instance_holds_alone(
    client: dynamoxy.Client, model: type[Any], line: type[Any], locked: bool
) -> None:
    await client.create_tables(model)
    items: Any = client.model(model)
    key = dynamoxy.attr(model.id).eq("1")
    await items.create(model(id="1", lines=[line(sku="a", price=5, quantity=1)]))
    held = await items.get_or_raise(key, consistent=True)
    if locked:
        give_lock(held)
    held.by_sku["a"].quantity = 3
    held.notes.append("changed")
    actions = dynamoxy.changes(held)
    assert (held.lines[0].total, held.notes, held.history) == (5, ["changed"], [])
    assert held.by_sku["a"] is held.lines[0]
    await items.update(key, *actions)
    now = await items.get_or_raise(key, consistent=True)
    assert (now.lines[0].total, now.history) == (15, ["changed"])

    now.title = "x"
    now.notes.append("saved")
    if locked:
        give_lock(now)
    dynamoxy.changes(now)
    await now.save()
    assert (await items.get_or_raise(key, consistent=True)).history == ["changed", "saved"]


@pytest.mark.parametrize("locked", [False, True])
@pytest.mark.parametrize("model", [Basket, PydanticBasket])
async def test_an_upserting_patch_that_starts_again_keeps_what_its_hooks_consume(
    model: type[Any], locked: bool
) -> None:
    async with dynamoxy.testing.memory_client(tables=(model,)) as memory:
        items: Any = memory.model(model)
        new = model(id="1")
        new.notes.append("made")
        if locked:
            give_lock(new)
        dynamoxy.testing.inject_fault(memory, operation="UpdateItem", error="conflict", times=4)
        await items.patch(new, {"title": "t"}, fields=ALL_FIELDS, upsert=True)
        now = await items.get_or_raise(dynamoxy.attr(model.id).eq("1"), consistent=True)
        assert (now.title, now.history) == ("t", ["made"])


async def test_changes_refuses_to_share_a_container_that_cannot_be_copied(client: dynamoxy.Client) -> None:
    await client.create_tables(Basket)
    items = client.model(Basket)
    await items.create(Basket(id="1"))
    held: Any = await items.get_or_raise(Basket.id.eq("1"), consistent=True)
    held.title = "x"
    held.state = {"lock": threading.Lock(), "notes": ["a"]}
    with pytest.raises(TypeError, match=r"Basket.state cannot be copied .* in an attribute of its own"):
        dynamoxy.changes(held)
    lock = threading.Lock()
    held.state = {"notes": ["a"], "basket": held}
    held.lock = lock
    assert len(dynamoxy.changes(held)) == 1, "what refers back to the instance is copied with it"
    assert held.lock is lock


class Totals:
    """An index with a lock: it refers to the rows of the instance that made it."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.lock = threading.Lock()

    def fill(self) -> None:
        with self.lock:
            for row in self.rows:
                row["total"] = row["price"] * row["quantity"]


class Slotted:
    """The same without a ``__dict__``."""

    __slots__ = ("lock", "rows")

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.lock = threading.Lock()

    fill = Totals.fill


class Queue:
    """A buffer that is not Python's: nothing tells that it holds anything."""

    def __new__(cls, rows: list[dict[str, Any]]) -> Any:
        made: queue.SimpleQueue[Any] = queue.SimpleQueue()
        made.put(rows)
        return made


def chained(rows: list[dict[str, Any]]) -> Any:
    link: Any = types.SimpleNamespace(rows=rows, next=None)
    for _ in range(100_000):
        link = types.SimpleNamespace(rows=rows, next=link)
    return link


class Sheet(Model, table="patch-sheet"):
    id: Attr[str] = partition_key()
    title: Attr[str] = field(default="")
    rows: Attr[list[dict[str, Any]]] = field(default_factory=list)

    @dynamoxy.before_save
    def fill(self) -> None:
        use_index(self)


class PydanticSheet(PydanticModel, table="patch-sheet-pydantic"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    title: str = ""
    rows: list[dict[str, Any]] = pydantic.Field(default_factory=list)
    _index: Any = pydantic.PrivateAttr(default=None)

    @dynamoxy.before_save
    def fill(self) -> None:
        use_index(self)


def use_index(sheet: Any) -> None:
    index = getattr(sheet, "_index", None)
    if index is None:
        return
    if isinstance(index, queue.SimpleQueue):
        index = Totals(index.get())
    elif isinstance(index, types.GeneratorType):
        index = Totals(list(index))
    elif isinstance(index, types.SimpleNamespace):
        index = Totals(index.rows)
    index.fill()


@pytest.mark.parametrize("model", [Sheet, PydanticSheet])
@pytest.mark.parametrize("make", [Totals, Slotted, Queue, lambda rows: (row for row in rows), chained])
async def test_what_cannot_be_copied_and_holds_something_is_not_shared_with_hooks(
    client: dynamoxy.Client, model: type[Any], make: Callable[[Any], Any]
) -> None:
    await client.create_tables(model)
    items: Any = client.model(model)
    key = dynamoxy.attr(model.id).eq("1")
    await items.create(model(id="1", rows=[{"price": 5, "quantity": 1, "total": 5}]))
    held = await items.get_or_raise(key, consistent=True)
    held._index = make(held.rows)
    held.rows[0]["quantity"] = 3
    with pytest.raises(TypeError, match=r"_index cannot be copied .* __deepcopy__"):
        dynamoxy.changes(held)
    assert held.rows == [{"price": 5, "quantity": 3, "total": 5}]
    await held.save()  # the way that the error names: the hook has the instance itself
    assert (await items.get_or_raise(key, consistent=True)).rows[0]["total"] == 15

    new = model(id="2", rows=[{"price": 5, "quantity": 3, "total": 5}])
    new._index = make(new.rows)
    with pytest.raises(TypeError, match="_index cannot be copied"):
        await items.patch(new, {"title": "t"}, fields=ALL_FIELDS, upsert=True)
    assert new.rows[0]["total"] == 5
    assert await items.get(dynamoxy.attr(model.id).eq("2"), consistent=True) is None


@pytest.mark.parametrize("make", [threading.Lock, threading.RLock])
async def test_hooks_share_a_lock_and_a_client(client: dynamoxy.Client, make: Callable[[], Any]) -> None:
    await client.create_tables(PydanticSheet)
    seen: list[Any] = []

    class Watched(PydanticSheet, table="patch-sheet-pydantic"):
        _lock: Any = pydantic.PrivateAttr(default_factory=make)
        _client: Any = pydantic.PrivateAttr(default=None)

        @dynamoxy.before_save
        def look(self) -> None:
            seen.append((self._lock, self._client))

    items = client.model(Watched)
    await items.create(Watched(id="1"))
    held: Any = await items.get_or_raise(dynamoxy.attr(Watched.id).eq("1"), consistent=True)
    held._client = client
    held.title = "x"
    dynamoxy.changes(held)
    assert seen[-1][0] is held._lock
    assert seen[-1][1] is client


async def test_a_model_whose_copy_is_itself_is_refused(client: dynamoxy.Client) -> None:
    class Same(Model, table="patch-same"):
        id: Attr[str] = partition_key()
        name: Attr[str] = field(default="")

        def __copy__(self) -> Same:
            return self

        @dynamoxy.before_save
        def upper(self) -> None:
            self.name = self.name.upper()

    await client.create_tables(Same)
    items = client.model(Same)
    await items.create(Same(id="1"))
    held: Any = await items.get_or_raise(Same.id.eq("1"), consistent=True)
    held.lock = threading.Lock()
    held.name = "a"
    with pytest.raises(TypeError, match=r"Same.__copy__\(\) returned the instance itself"):
        dynamoxy.changes(held)
    assert held.name == "a"


async def test_a_rule_of_a_field_that_is_only_stored_anew_does_not_refuse_a_patch(client: dynamoxy.Client) -> None:
    """A list encrypted in place with a new nonce, and stored before ``max_length`` was made shorter."""

    class Sealed(Model, table="patch-sealed"):
        id: Attr[str] = partition_key()
        name: Attr[str] = field(default="")
        tags: Attr[list[str]] = field(default_factory=list, max_length=1)

        @dynamoxy.before_save
        def seal(self) -> None:
            self.tags[:] = [f"{uuid.uuid4().hex}:{tag}" for tag in self.tags]

        @dynamoxy.after_load
        def unseal(self) -> None:
            self.tags[:] = [tag.rpartition(":")[2] for tag in self.tags]

    await client.create_tables(Sealed)
    items = client.model(Sealed)
    key = Sealed.id.eq("1")
    await items.table.put({"id": "1", "name": "a", "tags": ["n:x", "n:y"]})
    assert (await items.patch(key, {"name": "b"}, fields=ALL_FIELDS)).name == "b"
    held = await items.get_or_raise(key, consistent=True)
    held.name = "c"
    assert len(dynamoxy.changes(held)) == 1
    raw = await items.table.get({"id": "1"}, consistent=True)
    assert raw is not None
    assert raw["tags"] == ["n:x", "n:y"]


async def test_an_update_of_an_item_that_does_not_decode_says_so(client: dynamoxy.Client) -> None:
    class Ranked(Model, table="patch-ranked"):
        id: Attr[str] = partition_key()
        level: Attr[int] = field(default=0)
        name: Attr[str] = field(default="")
        rank: Attr[str] = field(template="{level}#{name}")

    await client.create_tables(Ranked)
    items = client.model(Ranked)
    await items.table.put({"id": "1", "level": "secret"})
    for write in (
        lambda: items.update(Ranked.id.eq("1"), Ranked.name.set("x")),
        lambda: items.patch(Ranked.id.eq("1"), {"name": "x"}, fields=ALL_FIELDS),
    ):
        with pytest.raises(dynamoxy.ItemDecodeError, match="level: cannot decode a stored str as int") as caught:
            await write()
        assert "secret" not in str(caught.value)


class Login(Model, table="patch-login"):
    """A hook that replaces a field with another one, and one that empties a field with a default."""

    tenant: Attr[str]
    id: Attr[str] = partition_key(template="LOGIN#{tenant}")
    name: Attr[str] = field(default="")
    password: Attr[str | None] = field(default=None)
    hashed: Attr[str | None] = field(default=None)
    hint: Attr[str | None] = field(default="first pet")
    by_hint: Attr[str | None] = field(template="{tenant}#{hint}")

    @dynamoxy.before_save
    def seal(self) -> None:
        if self.password is not None:
            self.hashed, self.password, self.hint = f"hash:{self.password}", None, None


@pytest.mark.parametrize("by", ["instance", "key"])
@pytest.mark.parametrize("there", [False, True])
async def test_an_upsert_stores_nothing_that_a_hook_removed(client: dynamoxy.Client, by: str, *, there: bool) -> None:
    await client.create_tables(Login)
    logins = client.model(Login)
    if there:
        await logins.table.put({"id": "LOGIN#t", "tenant": "t", "note": "theirs"})
    instance = Login(tenant="t", password="pw" if by == "instance" else None)
    body = {"name": "Ada"} if by == "instance" else {"name": "Ada", "password": "pw"}
    target: Any = instance if by == "instance" else Login.tenant.eq("t")
    patched = await logins.patch(target, body, fields=ALL_FIELDS, upsert=True)
    item = await raw(logins, {"id": "LOGIN#t"})
    assert "password" not in item
    assert "pw" not in {value for name, value in item.items() if name != "hashed"}
    assert (patched.name, patched.password) == ("Ada", None)
    if not there:
        assert (item["hashed"], patched.hint) == ("hash:pw", None)
        assert "by_hint" not in item
    else:
        assert item["note"] == "theirs"
    assert patched == await logins.get(Login.tenant.eq("t"), consistent=True)


@pytest.mark.parametrize("model", [Slot, UniqueSlot, VersionedSlot])
@pytest.mark.parametrize("applied", [False, True])
async def test_a_creating_patch_that_was_cut_can_be_retried(
    client: dynamoxy.Client, model: type[Any], *, applied: bool
) -> None:
    await client.create_tables(model)
    slots = client.model(model)
    cuts = 0

    async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal cuts
        # (An update without an expression only settles the earlier write.)
        if cuts and (request.operation == "TransactWriteItems" or request.params.get("update_expression")):
            cuts -= 1
            if applied:
                await call_next(request)
            raise asyncio.CancelledError
        return await call_next(request)

    client.use(cut)
    key = {"email": "1@x"} if model is UniqueSlot else {}
    slot = model(**{"id": "1", "from": 1, "end": 2, **key})
    body = {"end": 5, **key}
    for end in (4, 5):  # cut twice in a row, too
        cuts = 1
        with pytest.raises(asyncio.CancelledError):
            await slots.patch(slot, {**body, "end": end}, fields=ALL_FIELDS, upsert=True)
    patched = await slots.patch(slot, body, fields=ALL_FIELDS, upsert=True)
    assert patched is slot
    assert (patched.start, patched.end) == (1, 5)
    assert await slots.get(dynamoxy.attr(model.id).eq("1"), consistent=True) == patched


async def test_the_same_conditional_patch_after_a_cut_is_done(client: dynamoxy.Client) -> None:
    await client.create_tables(Slot)
    slots = client.model(Slot)
    ran: list[int] = []
    cut = False

    @client.hook("after_update", Slot)
    def after(slot: Slot, context: dynamoxy.HookContext) -> None:
        ran.append(slot.end)

    async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal cut
        response = await call_next(request)
        if cut and request.operation == "UpdateItem":
            cut = False
            raise asyncio.CancelledError
        return response

    client.use(lose)
    slot = await slots.create(Slot(**{"id": "1", "from": 1, "end": 2}))  # type: ignore[arg-type]
    was: Any = dynamoxy.attr(Slot.end) == 2
    cut = True
    with pytest.raises(asyncio.CancelledError):
        await slots.patch(slot, {"end": 5}, fields=ALL_FIELDS, condition=was)
    assert ran == []
    sent = requests(client)
    assert await slots.patch(slot, {"end": 5}, fields=ALL_FIELDS, condition=was) is slot
    assert (slot.end, ran, sent) == (5, [5], ["GetItem"]), "it was applied, and is not applied again"
    # Another patch is a write of its own.
    cut = True
    with pytest.raises(asyncio.CancelledError):
        await slots.patch(slot, {"end": 6}, fields=ALL_FIELDS)
    assert (await slots.patch(slot, {"end": 7}, fields=ALL_FIELDS)).end == 7
    cut = True
    with pytest.raises(asyncio.CancelledError):
        await slots.patch(slot, {"end": 8}, fields=ALL_FIELDS)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await slots.patch(slot, {"end": 8}, fields=ALL_FIELDS, condition=was)


class Secretive(Model, table="patch-client-hooks"):
    id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    secret: Attr[str] = field(default="")


async def test_changes_of_an_unpickled_instance_needs_a_client(client: dynamoxy.Client) -> None:
    await client.create_tables(Secretive)
    items = client.model(Secretive)

    @client.hook("before_save", Secretive)
    def seal(item: Secretive, context: dynamoxy.HookContext) -> None:
        item.secret = f"sealed:{item.secret[::-1]}"

    @client.hook("after_load", Secretive)
    def unseal(item: Secretive, context: dynamoxy.HookContext) -> None:
        item.secret = item.secret.removeprefix("sealed:")[::-1]

    await items.create(Secretive(id="1", secret="plain"))
    loaded = await items.get_or_raise(Secretive.id.eq("1"), consistent=True)
    unpickled = pickle.loads(pickle.dumps(loaded))
    unpickled.name = "x"
    with pytest.raises(RuntimeError, match=r"not bound to a repository .* dynamoxy\.use\(client\)"):
        dynamoxy.changes(unpickled)
    with dynamoxy.use(client):
        assert [action.path.elements[0] for action in dynamoxy.changes(unpickled)] == ["name"]
        unpickled.secret = "new"
        await items.update(Secretive.id.eq("1"), *dynamoxy.changes(unpickled))
    assert (await raw(items, {"id": "1"}))["secret"] == "sealed:wen"
