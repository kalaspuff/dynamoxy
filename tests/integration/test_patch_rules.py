"""What ``patch()`` and ``changes()`` do with fields that hooks and validators set, one kind of field each."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import ALL_FIELDS, Attr, Model, PydanticModel, field, partition_key, sort_key


class Entry(Model, table="patch-rules"):
    """Its hook does to a field what the name asks for."""

    tenant: Attr[str]
    pk: Attr[str] = partition_key(template="T#{tenant}")
    sk: Attr[str] = sort_key(template="ENTRY")
    name: Attr[str] = field(default="", max_length=12)
    note: Attr[str | None] = field(default=None, max_length=12)
    count: Attr[int] = field(default=0)
    by_name: Attr[str] = field(template="NAME#{name}")
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.before_save
    def act(self) -> None:
        match self.name:
            case "tenant":
                self.tenant = "other"
            case "long":
                self.name = "x" * 13
            case "type":
                self.count = "many"  # type: ignore[assignment]
            case "own type":
                self.name = {1}  # type: ignore[assignment]
            case "clear":
                self.note = None
            case "automatic":
                self.version = "mine"
                self.updated_at = datetime(2001, 1, 1, tzinfo=UTC)
            case _:
                pass


KEY = Entry.tenant.eq("t1")


@pytest.fixture
async def entries(client: dynamoxy.Client) -> dynamoxy.Repository[Entry]:
    await client.create_tables(Entry)
    repository = client.model(Entry)
    await repository.create(Entry(tenant="t1", name="first", note="kept"))
    return repository


async def raw(entries: dynamoxy.Repository[Entry]) -> dict[str, Any]:
    item = await entries.table.get({"pk": "T#t1", "sk": "ENTRY"}, consistent=True)
    assert item is not None
    return item


async def change(entries: dynamoxy.Repository[Entry], how: str, **values: Any) -> None:
    if how == "patch":
        await entries.patch(KEY, values, fields=ALL_FIELDS)
        return
    held = await entries.get_or_raise(KEY, consistent=True)
    for name, value in values.items():
        setattr(held, name, value)
    await entries.update(held, *dynamoxy.changes(held))


@pytest.mark.parametrize("how", ["patch", "changes"])
async def test_what_a_hook_sets_on_automatic_fields_is_not_stored(
    entries: dynamoxy.Repository[Entry], how: str
) -> None:
    before = await raw(entries)
    await change(entries, how, name="automatic")
    after = await raw(entries)
    assert after["by_name"] == "NAME#automatic"
    assert after["version"] not in ("mine", before["version"])
    assert not after["updated_at"].startswith("2001")
    assert after["note"] == "kept"


@pytest.mark.parametrize("how", ["patch", "changes"])
async def test_a_field_that_a_hook_clears_is_removed(entries: dynamoxy.Repository[Entry], how: str) -> None:
    await change(entries, how, name="clear")
    after = await raw(entries)
    assert after["name"] == "clear"
    assert "note" not in after


@pytest.mark.parametrize("how", ["patch", "changes"])
@pytest.mark.parametrize(
    ("name", "error"),
    [
        ("tenant", "key"),
        ("long", "name: must have at most 12"),
        ("type", "count: "),
        ("own type", "name: "),
    ],
)
async def test_what_a_hook_breaks_is_refused_with_its_field(
    entries: dynamoxy.Repository[Entry], how: str, name: str, error: str
) -> None:
    before = await raw(entries)
    with pytest.raises((dynamoxy.ValidationError, ValueError), match=error):
        await change(entries, how, name=name)
    assert await raw(entries) == before


@pytest.mark.parametrize("how", ["patch", "changes"])
async def test_what_a_hook_of_the_client_breaks_is_refused(client: dynamoxy.Client, how: str) -> None:
    """The same without a ``before_save`` of the model, whose fields a partial update writes one by one."""
    await client.create_tables(Bare)
    bare = client.model(Bare)
    await bare.create(Bare(id="1", name="a"))

    @client.hook("before_save", Bare)
    def shout(one: Bare, context: dynamoxy.HookContext) -> None:
        one.name = one.name * 10

    async def rename(value: str) -> None:
        if how == "patch":
            await bare.patch(Bare.id.eq("1"), {"name": value}, fields=ALL_FIELDS)
        else:
            held = await bare.get_or_raise(Bare.id.eq("1"), consistent=True)
            held.name = value
            await bare.update(held, *dynamoxy.changes(held))

    await rename("b")
    assert (await bare.get_or_raise(Bare.id.eq("1"), consistent=True)).name == "b" * 10
    with pytest.raises(dynamoxy.ValidationError, match="name: must have at most 12"):
        await rename("ab")


class Bare(Model, table="patch-rules-bare"):
    id: Attr[str] = partition_key()
    name: Attr[str] = field(default="", max_length=12)


class Numbered(PydanticModel, table="patch-rules-numbered"):
    """A value that only pydantic can say no to: it has to be asked about ``None`` too."""

    id: Annotated[str, dynamoxy.PartitionKey()]
    size: int = 0
    parts: dict[str, Any] = pydantic.Field(default_factory=dict)


class Loose(PydanticModel, table="patch-rules-loose"):
    """Pydantic takes any assignment of a hook: only the write finds out."""

    model_config = pydantic.ConfigDict(validate_assignment=False)

    id: Annotated[str, dynamoxy.PartitionKey()]
    name: str = ""
    count: int = 0
    note: Annotated[str | None, pydantic.Field(max_length=5)] = None

    @dynamoxy.before_save
    def act(self) -> None:
        match self.name:
            case "other's type":
                self.count = {1, "a"}  # type: ignore[assignment]
            case "own type":
                self.name = {1, "a"}  # type: ignore[assignment]
            case "no number":
                self.count = "many"  # type: ignore[assignment]
            case "too long":
                self.note = "x" * 6
            case "clear":
                self.note = None
            case _:
                pass


async def loosely(client: dynamoxy.Client, how: str, **values: Any) -> dict[str, Any]:
    loose = client.model(Loose)
    key = dynamoxy.attr(Loose.id).eq("1")
    if how == "patch":
        await loose.patch(key, values, fields=ALL_FIELDS)
    else:
        held = await loose.get_or_raise(key, consistent=True)
        for name, value in values.items():
            setattr(held, name, value)
        await loose.update(held, *dynamoxy.changes(held))
    item = await loose.table.get({"id": "1"}, consistent=True)
    assert item is not None
    return item


@pytest.mark.parametrize("how", ["patch", "changes"])
async def test_what_a_hook_sets_on_a_pydantic_model_is_checked(client: dynamoxy.Client, how: str) -> None:
    await client.create_tables(Loose)
    created = await client.model(Loose).create(Loose(id="1", name="first", note="note"))
    before = await client.model(Loose).table.get({"id": "1"}, consistent=True)
    for name, field_name in (
        ("other's type", "count"),
        ("no number", "count"),
        ("own type", "name"),
        ("too long", "note"),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=field_name):
            await loosely(client, how, name=name)
        assert await client.model(Loose).table.get({"id": "1"}, consistent=True) == before
    assert created.name == "first"
    item = await loosely(client, how, name="clear")
    assert "note" not in item
    assert (await loosely(client, how, name="done", note="new"))["note"] == "new"


@pytest.mark.parametrize("how", ["save", "patch", "changes"])
async def test_a_hook_that_changes_the_key_is_refused(client: dynamoxy.Client, how: str) -> None:
    await client.create_tables(Bare)
    bare = client.model(Bare)
    held = await bare.create(Bare(id="1", name="a"))

    @client.hook("before_save", Bare)
    def move(one: Bare, context: dynamoxy.HookContext) -> None:
        one.id = "2"

    with pytest.raises(ValueError, match="key"):  # noqa: PT012
        if how == "patch":
            await bare.patch(Bare.id.eq("1"), {"name": "b"}, fields=ALL_FIELDS)
        else:
            held.name = "b"
            await (bare.save(held) if how == "save" else bare.update(held, *dynamoxy.changes(held)))
    assert [item["name"] for item in await bare.table.scan(consistent=True).all()] == ["a"]


async def test_null_for_a_field_that_has_no_null_is_refused(client: dynamoxy.Client) -> None:
    await client.create_tables(Bare, Numbered)
    bare, numbered = client.model(Bare), client.model(Numbered)
    await bare.create(Bare(id="1", name="a"))
    await numbered.create(Numbered(id="1", size=3))
    with pytest.raises(dynamoxy.ValidationError, match=r"name: must not be None \(null\): leave it out to keep"):
        await bare.patch(Bare.id.eq("1"), {"name": None}, fields=ALL_FIELDS)
    with pytest.raises(dynamoxy.ValidationError, match="size: "):
        await numbered.patch(dynamoxy.attr(Numbered.id).eq("1"), {"size": None}, fields=ALL_FIELDS)
    assert (await bare.get_or_raise(Bare.id.eq("1"), consistent=True)).name == "a"


async def test_a_value_nested_too_deeply_names_its_field(client: dynamoxy.Client) -> None:
    await client.create_tables(Bare, Numbered)
    numbered = client.model(Numbered)
    await numbered.create(Numbered(id="1"))
    deep: dict[str, Any] = {}
    for _ in range(100_000):
        deep = {"a": deep}
    key = dynamoxy.attr(Numbered.id).eq("1")
    with pytest.raises(dynamoxy.ValidationError, match="parts: ") as caught:
        await numbered.patch(key, {"parts": deep, "nope": 1}, fields=ALL_FIELDS)
    assert [error.path for error in caught.value.errors] == ["parts", "nope"]
    while deep:  # taken apart from the outside: freeing it at once may recurse
        deep = deep["a"]
