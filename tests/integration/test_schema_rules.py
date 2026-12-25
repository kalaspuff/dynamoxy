"""What the schema refuses in a declaration, and rules of keys and defaults that no other test names."""

from __future__ import annotations

import copy
import datetime as dt
import pickle
from collections.abc import Callable, Mapping
from typing import Any

import pytest

import dynamoxy
from dynamoxy import (
    Attr,
    FieldValue,
    GlobalIndex,
    KeyTemplate,
    LocalIndex,
    Model,
    Projection,
    SortKeyPrefix,
    field,
    partition_key,
    testing,
)


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (lambda: KeyTemplate(""), "a key template is a non-empty string"),
        (lambda: KeyTemplate("A#{"), "invalid key template 'A#{'"),
        (lambda: KeyTemplate("A#{id!r}"), "conversions such as !r are not supported"),
        (lambda: KeyTemplate("A#{}"), r"\{\} must name a field"),
        (lambda: KeyTemplate("A#{0}"), r"\{0\} must name a field"),
        (lambda: KeyTemplate("A#{a.b}"), r"\{a.b\} must name a field"),
        (Projection.include, "needs at least one attribute"),
        (lambda: SortKeyPrefix(""), "prefix"),
        (lambda: FieldValue("", "x"), "FieldValue needs an attribute name, got ''"),
        (lambda: FieldValue("kind", ""), "FieldValue needs a non-empty value"),
    ],
)
def test_a_part_of_a_declaration_that_means_nothing_is_refused(make: Callable[[], Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        make()


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (SortKeyPrefix, "prefix"),
        (lambda one: FieldValue(one, "x"), "FieldValue needs an attribute name"),
        (lambda one: FieldValue("kind", one), "FieldValue needs a non-empty value"),
        (lambda one: GlobalIndex("by-x", partition_key="x", projection=one), "projection must be a Projection, 'ALL'"),
    ],
)
@pytest.mark.parametrize("one", [1, None, b"x"])
def test_a_part_of_a_declaration_of_another_type_is_refused(make: Callable[[Any], Any], message: str, one: Any) -> None:
    if one is None and "projection" in message:
        assert make(one) is not None, "all attributes"
        return
    with pytest.raises(ValueError, match=message):
        make(one)


def test_an_index_knows_its_model_and_says_its_name() -> None:
    class Page(Model, table="schema-rules"):
        page_id: Attr[str] = partition_key()
        lane: Attr[str] = field()
        by_lane = GlobalIndex("by-lane", partition_key=lane, projection="KEYS_ONLY")

    assert repr(Page.by_lane) == "GlobalIndex('by-lane')"
    assert (Page.by_lane.spec().name, Page.by_lane.spec().kind) == ("by-lane", "global")
    assert Page.by_lane.spec().projection == Projection.keys_only()
    with pytest.raises(TypeError, match="is not declared on a model class"):
        GlobalIndex("by-lane", partition_key="lane").spec()


def _model(fields: dict[str, Any], types: dict[str, Any] | None = None, **options: Any) -> type[Any]:
    body = {"__annotations__": {name: (types or {}).get(name, Attr[str]) for name in fields if name[:3] != "by_"}}
    return type(Model)("Broken", (Model,), {**fields, **body, "__module__": __name__}, table="broken", **options)


@pytest.mark.parametrize(
    ("declare", "message"),
    [
        (lambda: _model({"pk": partition_key(), "kind": field()}, entity="A", type_attribute="kind"), "clashes with a"),
        (
            lambda: _model({"pk": partition_key(), "a": dynamoxy.version(), "b": dynamoxy.version()}),
            "declares 2 .* at most one is allowed",
        ),
        (
            lambda: _model({"pk": partition_key(), "a": field(), "by_a": LocalIndex("by-a", sort_key="a")}),
            "local index 'by-a' needs a table with a sort key",
        ),
        (
            lambda: _model({"pk": partition_key(), "by_a": GlobalIndex("by-a", partition_key="a")}),
            "'a' is not a field",
        ),
        (
            lambda: _model({"pk": partition_key(), "by_a": GlobalIndex("by-a", partition_key="")}),
            "Broken: ",
        ),
        (
            lambda: _model(
                {"pk": partition_key(), "a": field(), "by_a": GlobalIndex("by-a", partition_key="a")},
                {"a": Attr[list[str]]},
            ),
            "Broken: ",
        ),
        (
            lambda: _model(
                {
                    "pk": partition_key(),
                    "by_a": GlobalIndex("by-a", partition_key="pk"),
                    "by_b": GlobalIndex("by-a", partition_key="pk"),
                }
            ),
            "two indexes are named 'by-a'",
        ),
        (
            lambda: _model({"pk": partition_key(), "kind": field(template="B")}, entity=FieldValue("kind", "A")),
            "Broken",
        ),
        (
            lambda: _model(
                {"pk": partition_key(), "a": field(), "kind": field(template="{a}")}, entity=FieldValue("kind", "A")
            ),
            "Broken",
        ),
    ],
)
def test_a_declaration_that_cannot_work_is_refused(declare: Callable[[], type[Any]], message: str) -> None:
    with pytest.raises(TypeError, match=message):
        dynamoxy.schema_of(declare())


class Rules(Model, table="schema-rules-bounds"):
    rule_id: Attr[str] = partition_key()
    when: Attr[Any] = field(default=None, ge=dt.date(2026, 1, 1))
    size: Attr[Any] = field(default=None, min_length=2)


def test_bounds_refuse_what_cannot_be_compared_and_pass_what_has_no_length() -> None:
    with pytest.raises(dynamoxy.ValidationError, match=r"when: must be greater than or equal to"):
        Rules(rule_id="1", when="yesterday")
    assert Rules(rule_id="1", size=5).size == 5
    with pytest.raises(dynamoxy.ValidationError, match=r"size: must have at least 2"):
        Rules(rule_id="1", size=[1])


def seen(data: Mapping[str, Any]) -> list[str]:
    return sorted(data)


class Told(Model, table="schema-rules-told"):
    told_id: Attr[str] = partition_key()
    title: Attr[str] = field(default="t")
    names: Attr[list[str]] = field(default_factory=seen)


def test_a_default_factory_is_given_the_values_of_the_fields_before_it() -> None:
    assert Told(told_id="1").names == ["title", "told_id"]


class Blob(Model, table="schema-rules-blob"):
    blob_id: Attr[str] = partition_key()
    raw: Attr[Any] = field(default="x")
    label: Attr[str] = field(template="B#{raw}")


async def test_a_binary_value_has_no_place_in_a_text_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Blob)
    with pytest.raises((ValueError, TypeError), match="raw"):
        await client.model(Blob).create(Blob(blob_id="1", raw=b"\\xff"))


@pytest.mark.parametrize("again", [copy.deepcopy, copy.copy, lambda one: pickle.loads(pickle.dumps(one))])
async def test_a_copy_of_an_instance_refused_after_a_conflict_is_refused_too(again: Callable[[Any], Any]) -> None:
    async with testing.memory_client(tables=(Told,)) as client:
        told = client.model(Told)
        one = await told.create(Told(told_id="1"))
        one.title = "mine"
        await told.update(Told.told_id.eq("1"), Told.title.set("theirs"))
        await told.update(one, Told.names.append(["x"]))
        for held in (one, again(one)):
            with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="title"):
                await told.save(held)
        assert (await told.get_or_raise(Told.told_id.eq("1"))).title == "theirs"
