"""Values that DynamoDB computes (a copied field, a changed list) and that a key template reads (ADR 0037, #537)."""

from __future__ import annotations

from typing import Annotated, Any

import pytest
from pydantic import Field

import dynamoxy
from dynamoxy import Attr, F, GlobalIndex, Model, PartitionKey, PydanticModel, field, partition_key
from tests.conftest import unique_name

SEPARATOR = r"must not contain '#', which separates the values of the key template '\{a\}#\{b\}'"


class Row(Model, table="rows-537"):
    by_shelf = GlobalIndex(partition_key="shelf")

    id: Attr[str] = partition_key()
    a: Attr[str] = field(default="x")
    b: Attr[str] = field(default="z")
    note: Attr[str] = field(default="")
    count: Attr[int] = field(default=0)
    tags: Attr[list[Any]] = field(default_factory=list)
    info: Attr[dict[str, Any]] = field(default_factory=dict)
    slug: Attr[str] = field(template="{a}#{b}", unique=True)
    shelf: Attr[str] = field(template="SHELF#{tags}#{info}")


class PydanticRow(PydanticModel, table="pydantic-rows-537"):
    by_shelf = GlobalIndex(partition_key="shelf")

    id: Annotated[str, PartitionKey()]
    a: str = "x"
    b: str = "z"
    note: str = ""
    count: int = 0
    tags: list[Any] = Field(default_factory=list)
    info: dict[str, Any] = Field(default_factory=dict)
    slug: Annotated[str, dynamoxy.Unique(), dynamoxy.Template("{a}#{b}")] = ""
    shelf: Annotated[str, dynamoxy.Template("SHELF#{tags}#{info}")] = ""


class Versioned(Model, table="versioned-rows-537"):
    id: Attr[str] = partition_key()
    a: Attr[str] = field(default="x")
    b: Attr[str] = field(default="z")
    note: Attr[str] = field(default="")
    slug: Attr[str] = field(template="{a}#{b}", unique=True)
    version: Attr[str] = dynamoxy.version()


both = pytest.mark.parametrize("model", [Row, PydanticRow])
KEY = {"id": "1"}


async def rows_of(client: dynamoxy.Client, model: type[Any]) -> dynamoxy.Repository[Any]:
    rows = dynamoxy.Repository(client, model)
    await rows.create_table()
    return rows


async def stored(rows: dynamoxy.Repository[Any]) -> dict[str, Any]:
    item = await rows.table.get(KEY, consistent=True)
    assert item is not None
    return item


async def write(rows: dynamoxy.Repository[Any], how: str, target: Any, *actions: Any) -> None:
    if "transaction" in how:
        async with rows.client.transaction() as tx:
            tx.update(target, *actions, model=rows.model_class, upsert="upsert" in how)
    else:
        await rows.update(target, *actions, upsert=how == "upsert")


@both
@pytest.mark.parametrize("how", ["update", "upsert", "transaction"])
@pytest.mark.parametrize("by", ["key", "instance"])
async def test_a_copied_text_with_a_separator_is_refused(
    client: dynamoxy.Client, model: type[Any], how: str, by: str
) -> None:
    rows = await rows_of(client, model)
    row = await rows.put(model(id="1", note="x#y"))
    before = await stored(rows)
    target = row if by == "instance" else KEY
    for action in (
        F("a").set(F("note")),
        F("a").set(F("nothing").if_not_exists("x#y")),
        F("a").set(F("note").if_not_exists("w")),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=rf"{model.__name__}\.a: {SEPARATOR}") as caught:
            await write(rows, how, target, action)
        assert [error.path for error in caught.value.errors] == ["a"]
        assert "x#y" not in str(caught.value), "the message names the separator, not the value"
    assert await stored(rows) == before
    # What it copies otherwise is stored, with the key made of it.
    await rows.update(KEY, F("note").set("y"))
    await write(rows, how, KEY, F("a").set(F("note")))
    item = await stored(rows)
    assert (item["a"], item["slug"]) == ("y", "y#z")
    await rows.put(model(id="2"))  # its value x#z is free again


@both
@pytest.mark.parametrize("how", ["update", "transaction"])
async def test_a_list_or_map_given_a_text_with_a_separator_is_refused(
    client: dynamoxy.Client, model: type[Any], how: str
) -> None:
    rows = await rows_of(client, model)
    await rows.put(model(id="1", note="x#y", tags=["old"], info={"k": "v"}))
    before = await stored(rows)
    for action, name in (
        (F("tags").append(["x#y"]), "tags"),
        (F("tags").prepend(["x#y"]), "tags"),
        (F("tags").append_or_create(["x#y"]), "tags"),
        (F("tags", 0).set("x#y"), "tags"),
        (F("tags", 0).set(F("note")), "tags"),
        (F("info", "k").set("x#y"), "info"),
        (F("info", "new").set(F("note")), "info"),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=rf"{name}: must not contain '#'"):
            await write(rows, how, KEY, action)
    assert await stored(rows) == before
    await write(rows, how, KEY, F("tags").append(["new"]), F("info", "k").set("w"))
    item = await stored(rows)
    row = await rows.get(dynamoxy.attr(model.id).eq("1"))
    assert row is not None
    assert (row.tags, row.info) == (["old", "new"], {"k": "w"})
    assert item["shelf"] == row.shelf
    assert "new" in item["shelf"]
    assert "w" in item["shelf"]


@both
@pytest.mark.parametrize("how", ["update", "upsert", "transaction"])
@pytest.mark.parametrize("by", ["key", "instance"])
async def test_what_was_stored_before_the_template_does_not_refuse_an_update(
    client: dynamoxy.Client, model: type[Any], how: str, by: str
) -> None:
    rows = await rows_of(client, model)
    # From before the template had its separator, with the guard of its value then.
    await rows.put(model(id="1"))
    await rows.table.update(KEY, F("a").set("x#y"), F("tags").set(["p#q"]), F("info").set({"k": "v"}))
    for number, action in enumerate(
        (
            F("count").add(1),
            F("b").set("w"),
            F("a").set_if_not_exists("new"),  # these leave the value as it is
            F("a").set(F("a")),
            F("tags").append([]),
            F("info", "k").set("w"),
        )
    ):
        target: Any = KEY
        if by == "instance":
            target = await rows.get(dynamoxy.attr(model.id).eq("1"))
        await write(rows, how, target, action, F("note").set(str(number)))
        item = await stored(rows)
        assert (item["note"], item["a"], item["tags"]) == (str(number), "x#y", ["p#q"])
    item = await stored(rows)
    assert (item["count"], item["b"], item["slug"]) == (1, "w", "x#y#w")
    # One that is replaced follows the rule.
    await write(rows, how, KEY, F("a").set("x"))
    assert (await stored(rows))["slug"] == "x#w"


@both
async def test_patches_follow_the_rule_and_leave_what_was_stored_before(
    client: dynamoxy.Client, model: type[Any]
) -> None:
    rows = await rows_of(client, model)
    await rows.put(model(id="1"))
    await rows.table.update(KEY, F("a").set("x#y"))
    for upsert in (False, True):
        with pytest.raises(dynamoxy.ValidationError, match="a: must not contain '#'"):
            await rows.patch(KEY, {"a": "p#q"}, fields=["a"], upsert=upsert)
    patched = await rows.patch(KEY, {"b": "w"}, fields=["b"])
    assert (patched.a, patched.slug) == ("x#y", "x#y#w")
    actions = rows.patch_actions({"b": "v", "note": "n#n"}, fields=["b", "note"])
    await rows.update(KEY, *actions)
    with pytest.raises(dynamoxy.ValidationError, match="a: must not contain '#'"):
        await rows.update(KEY, *rows.patch_actions({"b": "u"}, fields=["b"]), F("a").set(F("note")))
    assert (await stored(rows))["slug"] == "x#y#v"


@both
async def test_an_upsert_that_creates_the_item_follows_the_rule(client: dynamoxy.Client, model: type[Any]) -> None:
    rows = await rows_of(client, model)
    copied = F("a").set(F("note").if_not_exists("x#y"))
    for how in ("upsert", "upsert in a transaction"):
        with pytest.raises(dynamoxy.ValidationError, match=rf"a: {SEPARATOR}"):
            await write(rows, how, KEY, copied)
    assert await rows.table.get(KEY) is None
    await rows.update(KEY, F("a").set(F("note").if_not_exists("y")), upsert=True)
    assert (await stored(rows))["slug"] == "y#z"


async def test_an_upsert_checks_what_a_pydantic_instance_holds(client: dynamoxy.Client) -> None:
    """Pydantic does not know the rule: the write that stores the instance's value refuses it, as ``put()`` does."""
    rows = await rows_of(client, PydanticRow)
    row = PydanticRow(id="1", a="x#y")
    with pytest.raises(dynamoxy.ValidationError, match=rf"a: {SEPARATOR}"):
        await rows.update(row, F("note").set("n"), upsert=True)
    assert await rows.table.get(KEY) is None
    row = PydanticRow(id="1", tags=["x#y"])
    with pytest.raises(dynamoxy.ValidationError, match="tags: must not contain '#'"):
        await rows.update(row, F("note").set("n"), upsert=True)
    assert await rows.table.get(KEY) is None


@both
@pytest.mark.parametrize("how", ["upsert", "upsert in a transaction"])
async def test_an_upsert_of_a_copy_leaves_what_was_stored_before(
    client: dynamoxy.Client, model: type[Any], how: str
) -> None:
    """The copy holds what the item does: the upsert stores the value only in an item that lacks it."""
    rows = await rows_of(client, model)
    await rows.put(model(id="1"))
    await rows.table.update(KEY, F("a").set("x#y"), F("tags").set(["p#q"]), F("slug").set("x#y#z"))
    loaded = await rows.get_or_raise(dynamoxy.attr(model.id).eq("1"))
    copy = loaded.copy() if model is Row else model(id="1", a="x#y")
    await write(rows, how, copy, F("count").add(1))
    await write(rows, how, loaded, F("count").add(1))
    item = await stored(rows)
    assert (item["count"], item["a"], item["slug"], copy.a) == (2, "x#y", "x#y#z", "x#y")
    await rows.table.update(KEY, F("a").remove())
    copy = loaded.copy() if model is Row else model(id="1", a="x#y")
    with pytest.raises(dynamoxy.ValidationError, match=rf"a: {SEPARATOR}"):
        await write(rows, how, copy, F("count").add(1))
    assert "a" not in await stored(rows)


@both
@pytest.mark.parametrize("how", ["update", "upsert", "transaction"])
async def test_the_item_decides_not_an_instance_that_is_behind_it(
    client: dynamoxy.Client, model: type[Any], how: str
) -> None:
    rows = await rows_of(client, model)
    copy = F("a").set(F("note"))
    # The instance would refuse what the item allows.
    behind = await rows.put(model(id="1", note="p#q"))
    await rows.update(KEY, F("note").set("n"))
    await write(rows, how, behind, copy)
    item = await stored(rows)
    assert (item["a"], item["slug"], behind.a) == ("n", "n#z", "n")
    # The instance would allow what the item refuses.
    await rows.update(KEY, F("note").set("p#q"))
    refused: tuple[type[Exception], str] = (dynamoxy.ValidationError, rf"a: {SEPARATOR}")
    if how == "transaction":  # which is not planned again
        refused = (dynamoxy.TransactionCanceledError, "ConditionalCheckFailed")
    elif how == "upsert":  # nor is that of an instance with a unique value
        refused = (dynamoxy.ConditionalCheckFailedError, r"refresh\(\) it and retry")
    with pytest.raises(refused[0], match=refused[1]):
        await write(rows, how, behind, copy)
    item = await stored(rows)
    assert (item["a"], item["slug"]) == ("n", "n#z")


@both
@pytest.mark.parametrize("how", ["update", "transaction"])
async def test_a_key_is_made_of_the_copied_value_as_it_is_now(
    client: dynamoxy.Client, model: type[Any], how: str
) -> None:
    """Another writer changed what the action copies: the key would be made of what the instance was loaded with."""
    rows = await rows_of(client, model)
    behind = await rows.put(model(id="1", note="old"))
    await rows.update(KEY, F("note").set("new"))
    if how == "transaction":
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await write(rows, how, behind, F("a").set(F("note")))
        await rows.refresh(behind)
    await write(rows, how, behind, F("a").set(F("note")))
    item = await stored(rows)
    assert (item["a"], item["slug"], behind.slug) == ("new", "new#z", "new#z")
    # The value a field had before the same update set it is what another action copies.
    await rows.update(KEY, F("note").set("newer"))
    if how == "transaction":
        await rows.refresh(behind)
    await write(rows, how, behind, F("a").set(F("note")), F("note").set("p#q"))
    item = await stored(rows)
    assert (item["a"], item["note"], item["slug"]) == ("newer", "p#q", "newer#z")
    await rows.put(model(id="2", a="new"))  # no guard is left of a value that no item has


async def test_a_version_tells_that_the_instance_is_behind(client: dynamoxy.Client) -> None:
    rows = await rows_of(client, Versioned)
    behind = await rows.put(Versioned(id="1", note="p#q"))
    with pytest.raises(dynamoxy.ValidationError, match=rf"a: {SEPARATOR}"):
        await rows.update(behind, Versioned.a.set(Versioned.note))
    await rows.update(KEY, Versioned.note.set("n"))
    with pytest.raises(dynamoxy.VersionConflictError):
        await rows.update(behind, Versioned.a.set(Versioned.note))
    await rows.refresh(behind)
    await rows.update(behind, Versioned.a.set(Versioned.note))
    assert behind.slug == "n#z"


@both
async def test_a_repeated_update_finds_its_first_attempt(client: dynamoxy.Client, model: type[Any]) -> None:
    """Computed again on what the first attempt left, the value would be refused: the repeat changes nothing."""
    rows = await rows_of(client, model)
    await rows.put(model(id="1", note="n"))
    actions = (F("a").set(F("note")), F("note").set("p#q"))
    token = unique_name("swap")
    for _ in range(2):
        updated = await rows.update(KEY, *actions, token=token)
        assert (updated.a, updated.note, updated.slug) == ("n", "p#q", "n#z")
