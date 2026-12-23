"""Partial updates from data (``Repository.patch``) and of an instance's changes (``dynamoxy.changes``), #193."""

from __future__ import annotations

import collections
import copy
import pickle
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, cast, override

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Document, KeyTemplate, Model, PydanticModel, UpdateAction, field, partition_key, sort_key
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
        await profiles.patch(KEY, body)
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
        await docs.patch(Doc.id.eq("d1"), body)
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
            await profiles.patch(KEY, body)  # type: ignore[arg-type]

    class Body(pydantic.BaseModel):
        name: str | None = None

    with pytest.raises(TypeError, match=r"model_dump\(exclude_unset=True\)"):
        await profiles.patch(KEY, Body(name="Bo"))  # type: ignore[arg-type]


def test_names_from_the_data_are_cut_and_quoted_in_messages() -> None:
    profiles = dynamoxy.testing.memory_client().model(Profile)
    with pytest.raises(dynamoxy.ValidationError) as caught:
        profiles.patch_actions({"x" * 100_000: 1, "a\nb": 2, "address": {"city": "x", "evil": 1}, "email": ""})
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
        dynamoxy.testing.memory_client().model(Indexed).patch_actions({"group": "", "other": 1})
    assert [problem.path for problem in caught.value.errors] == ["group", "other"]
    assert caught.value.errors[0].message.startswith("must not be empty")


# ---- what is written ------------------------------------------------------------------------


async def test_a_patch_writes_as_an_update_does(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    before = await raw(profiles, Profile.key(KEY))
    patched = await profiles.patch(KEY, {"name": "Bo", "plan": "gold", "email": "bo@x", "tags": {"a"}})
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
        await profiles.patch(Profile.tenant.eq("t2"), {"email": "bo@x"})
    assert (await profiles.verify_unique()).ok


async def test_none_and_a_missing_name(profiles: dynamoxy.Repository[Profile]) -> None:
    patched = await profiles.patch(KEY, {"name": "Bo"})
    assert patched.nickname == "nick"
    assert patched.address is not None
    patched = await profiles.patch(KEY, {"nickname": None, "address": None})
    assert patched.nickname is None, "not the default"
    assert patched.address is None
    item = await raw(profiles, Profile.key(KEY))
    assert "nickname" not in item
    assert "address" not in item
    for name in ("name", "plan", "tags", "settings"):  # required, with a default, and with a factory
        with pytest.raises(dynamoxy.ValidationError, match=f"{name}: must not be None"):
            await profiles.patch(KEY, {name: None})
    assert (await profiles.patch(KEY, {"tags": {"a"}})).tags == {"a"}
    assert (await profiles.patch(KEY, {"tags": set()})).tags == set()


async def test_a_nested_object_is_replaced(profiles: dynamoxy.Repository[Profile]) -> None:
    patched = await profiles.patch(KEY, {"address": {"city": "Lund"}})
    assert patched.address == Address(city="Lund"), "not merged: the street is gone"
    assert (await raw(profiles, Profile.key(KEY)))["address"] == {"city": "Lund"}


async def test_an_instance_checks_its_version_and_is_refreshed(profiles: dynamoxy.Repository[Profile]) -> None:
    profile = await profiles.get_or_raise(KEY)
    stale = await profiles.get_or_raise(KEY)
    assert await profiles.patch(profile, {"name": "Bo"}) is profile
    assert profile.name == "Bo"
    for body in ({"name": "Cy"}, {}):
        with pytest.raises(dynamoxy.VersionConflictError):
            await profiles.patch(stale, body)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await profiles.patch(profile, {"name": "Cy"}, condition=Profile.plan == "gold")


async def test_an_empty_patch_checks_and_returns_the_item(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    before = await raw(profiles, Profile.key(KEY))
    hooks: list[str] = []
    client.hook("before_update", Profile)(lambda instance, context: hooks.append("before"))
    client.hook("after_update", Profile)(lambda instance, context: hooks.append("after"))
    profile = await profiles.get_or_raise(KEY)
    assert (await profiles.patch(KEY, {})).name == "Ada"
    assert (await profiles.patch(KEY, {}, token="t", upsert=False)).name == "Ada"
    assert (await profiles.patch(profile, {}, condition=Profile.plan == "free")) is profile
    assert await raw(profiles, Profile.key(KEY)) == before, "nothing was written: version, updated_at and _wid too"
    assert hooks == []
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await profiles.patch(KEY, {}, condition=Profile.plan == "gold")
    assert (await profiles.patch(KEY, {}, upsert=True)).name == "Ada", "it creates nothing: no field is missing"
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await profiles.patch(Profile.tenant.eq("t9"), {}, upsert=True)
    missing = PageViews.page.eq("nowhere")
    await client.create_tables(PageViews)
    for upsert in (False, True):
        with pytest.raises(dynamoxy.ItemNotFoundError):
            await client.model(PageViews).patch(missing, {}, upsert=upsert)
    assert await client.model(PageViews).get(missing) is None
    # Only a patch: a bare update() would lose what was assigned before it.
    with pytest.raises(ValueError, match="at least one action"):
        await profiles.update(profile)
    # The same values are a write as any other.
    same = await profiles.patch(KEY, {"name": "Ada"})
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
        await profiles.patch(other, {"plan": "gold"}, upsert=True)
    assert [problem.path for problem in caught.value.errors] == ["email", "name"]
    assert sent == []
    created = await profiles.patch(other, {"email": "z@x", "name": "Zoe"}, upsert=True)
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
    await audited.patch(KEY, {"name": "Bo"})
    await audited.patch(KEY, {})
    assert audited.seen == [1, 0]


async def test_a_token_applies_a_patch_once(profiles: dynamoxy.Repository[Profile]) -> None:
    first = await profiles.patch(KEY, {"name": "Bo"}, token="req-1")
    again = await profiles.patch(KEY, {"name": "Bo"}, token="req-1")
    assert first.version == again.version


async def test_actions_of_a_patch_in_a_transaction(
    client: dynamoxy.Client, profiles: dynamoxy.Repository[Profile]
) -> None:
    async with client.transaction() as tx:
        tx.update(KEY, *profiles.patch_actions({"name": "Bo", "plan": "gold", "email": "b@x"}))
    item = await raw(profiles, Profile.key(KEY))
    assert (item["name"], item["by_plan_pk"]) == ("Bo", "PLAN#gold#eu")
    assert (await profiles.verify_unique()).ok
    with pytest.raises(ValueError, match="at least one action"):
        async with client.transaction() as tx:
            tx.update(KEY, *profiles.patch_actions({}))


class Tagged(Model, table="patch-tagged"):
    """A validator whose result it would change again."""

    id: Attr[str] = partition_key()
    code: Attr[str] = field(default="", validators=(lambda value: f"{value}!",))


async def test_a_validator_runs_once_per_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Tagged)
    tagged = client.model(Tagged)
    item = await tagged.create(Tagged(id="1"))
    assert (await tagged.patch(item, {"code": "a"})).code == "a!"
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
    )
    assert (patched.full_name, patched.email, patched.age, patched.labels) == ("Bo", "bo@x", 41, {"a"})
    assert patched.shipping == Shipping(city="Lund")
    assert patched.credit == Decimal("1.50")
    assert patched.joined == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert (await raw(customers, {"customer_id": "c1"}))["labels"] == {"a"}
    assert (await customers.patch(key, {"full_name": "Cy", "age": None})).full_name == "Cy", "by Python name too"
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
        dynamoxy.testing.memory_client().model(Swapped).patch_actions({"first": "x"})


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
    await docs.patch(key, others)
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
        await client.model(Kit).patch(Kit.id.eq("2"), {"title": "x"}, upsert=True)


async def test_values_that_cannot_be_sent_are_listed(client: dynamoxy.Client, docs: dynamoxy.Repository[Doc]) -> None:
    for body in ({"title": "\ud800", "nope": 1}, {"anything": float("nan"), "nope": 1}):
        with pytest.raises(dynamoxy.ValidationError) as caught:
            await docs.patch(Doc.id.eq("d1"), body)
        assert [problem.path for problem in caught.value.errors] == list(body)
    with pytest.raises(dynamoxy.ValidationError, match="joined: "):
        client.model(Customer).patch_actions({"joined": "0001-01-01T00:00:00+14:00"})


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
    await orders.patch((Order.customer_id.eq("c"), Order.order_id.eq("o")), {"status": OrderStatus.PAID})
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
    assert (await users.patch(user, {})).name == "Bo"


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
