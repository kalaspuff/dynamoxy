"""Update actions and conditions on paths into maps, lists and nested documents.

They are held to what the field stores, as those of a whole field are: a value of another type, or one that
the nested document refuses, would be stored and leave an item that no longer reads.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Document, F, Model, PydanticModel, field, partition_key


class Limits(Document):
    tries: Attr[int] = field(default=0, ge=0)
    label: Attr[str] = field(validators=(str.strip,))
    note: Attr[str | None] = field(default=None)
    seen: Attr[set[str]] = field(default_factory=set)
    level: Attr[int] = field(default=1, attribute_name="lvl")


class PydanticLimits(pydantic.BaseModel):
    tries: Annotated[int, pydantic.Field(ge=0)] = 0
    label: Annotated[str, pydantic.StringConstraints(strip_whitespace=True)]
    note: str | None = None
    seen: set[str] = pydantic.Field(default_factory=set)
    level: Annotated[int, dynamoxy.AttributeName("lvl")] = 1


class Job(Model, table="nested-jobs"):
    job_id: Attr[str] = partition_key()
    limits: Attr[Limits] = field(default_factory=lambda: Limits(label="a"))
    counts: Attr[dict[str, int]] = field(default_factory=dict)
    maybe: Attr[dict[str, int | None]] = field(default_factory=dict)
    names: Attr[list[str]] = field(default_factory=list)
    score: Attr[int] = field(default=0)
    by_name: Attr[dict[str, Limits]] = field(default_factory=dict)


class PydanticJob(PydanticModel, table="nested-pydantic-jobs"):
    job_id: Annotated[str, dynamoxy.PartitionKey()]
    limits: PydanticLimits = pydantic.Field(default_factory=lambda: PydanticLimits(label="a"))
    counts: dict[str, int] = pydantic.Field(default_factory=dict)
    maybe: dict[str, int | None] = pydantic.Field(default_factory=dict)
    names: list[str] = pydantic.Field(default_factory=list)
    score: int = 0
    by_name: dict[str, PydanticLimits] = pydantic.Field(default_factory=dict)


MODELS: list[Any] = [Job, PydanticJob]


def job(model: Any) -> Any:
    limits = Limits if model is Job else PydanticLimits
    return model(job_id="1", counts={"a": 1}, maybe={"a": 1}, names=["x"], by_name={"n": limits(label="b")})


def path(model: Any, name: str) -> Any:
    return dynamoxy.attr(getattr(model, name))


REFUSED: dict[str, Callable[[Any], Any]] = {
    "a text in a map of numbers": lambda model: path(model, "counts")["a"].set("x"),
    "None in a map of numbers": lambda model: path(model, "counts")["a"].set(None),
    "a fraction added to an int": lambda model: path(model, "counts")["a"].increment(0.5),
    "a fraction taken from an int": lambda model: path(model, "counts")["a"].decrement(0.5),
    "a fraction in arithmetic": lambda model: path(model, "counts")["a"].set(path(model, "counts")["a"] + 0.5),
    "a text as a default": lambda model: path(model, "counts")["b"].set_if_not_exists("x"),
    "a number in a list of texts": lambda model: path(model, "names")[0].set(5),
    "another type in a document": lambda model: path(model, "limits")["tries"].set("x"),
    "None in a document": lambda model: path(model, "limits")["tries"].set(None),
    "a constraint of a document": lambda model: path(model, "limits")["tries"].set(-1),
    "a constraint, as a default": lambda model: path(model, "limits")["tries"].set_if_not_exists(-1),
    "a constraint, below a map": lambda model: path(model, "by_name")["n"]["tries"].set(-1),
    "a number in a set of texts": lambda model: path(model, "limits")["seen"].add({1}),
    "a required field of a document": lambda model: path(model, "limits")["label"].remove(),
    "None as a document": lambda model: path(model, "by_name")["n"].set(None),
    "a text as a document": lambda model: path(model, "by_name")["n"].set("x"),
}


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("case", REFUSED)
async def test_values_that_would_not_read_back_are_refused_before_any_request(
    case: str, model: Any, client: dynamoxy.Client
) -> None:
    await client.create_tables(model)
    jobs = client.model(model)
    await jobs.create(job(model))
    key = path(model, "job_id").eq("1")
    before = await jobs.get_or_raise(key)
    with dynamoxy.collect() as usage:
        with pytest.raises(dynamoxy.ValidationError, match=f"^{model.__name__}.") as caught:
            await jobs.update(key, REFUSED[case](model))
        with pytest.raises(dynamoxy.ValidationError):
            async with client.transaction() as tx:
                tx.update(key, REFUSED[case](model))
    assert usage.calls == 0
    assert caught.value.errors
    assert await jobs.get_or_raise(key) == before


@pytest.mark.parametrize("model", MODELS)
async def test_values_that_fit_are_stored(model: Any, client: dynamoxy.Client) -> None:
    await client.create_tables(model)
    jobs = client.model(model)
    await jobs.create(job(model))
    updated = await jobs.update(
        path(model, "job_id").eq("1"),
        path(model, "counts")["a"].increment(2),
        path(model, "counts")["b"].set_if_not_exists(7),
        path(model, "maybe")["a"].set(None),
        path(model, "names")[0].set("y"),
        path(model, "limits")["tries"].set(3),
        path(model, "limits")["label"].set("  tidy "),
        path(model, "limits")["note"].set(None),
        path(model, "limits")["seen"].add({"k"}),
        path(model, "limits")["lvl"].set(4),
        path(model, "by_name")["m"].set({"label": "c"}),
    )
    assert updated == await jobs.get_or_raise(path(model, "job_id").eq("1"))
    assert (updated.counts, updated.maybe, updated.names) == ({"a": 3, "b": 7}, {"a": None}, ["y"])
    limits = updated.limits
    assert (limits.tries, limits.label, limits.note, limits.seen, limits.level) == (3, "tidy", None, {"k"}, 4)
    assert updated.by_name["m"].label == "c"
    # What a document can do without is removed, and reads as its default.
    updated = await jobs.update(updated, path(model, "limits")["tries"].remove())
    assert updated.limits.tries == 0


@pytest.mark.parametrize("model", MODELS)
def test_a_path_into_a_document_names_what_is_stored(model: Any) -> None:
    with pytest.raises(ValueError, match=r"level is stored as 'lvl', and a path names what is stored: write \['lvl'\]"):
        path(model, "limits")["level"]


@pytest.mark.parametrize("model", MODELS)
async def test_conditions_compare_with_what_is_stored(model: Any, client: dynamoxy.Client) -> None:
    await client.create_tables(model)
    jobs = client.model(model)
    await jobs.create(job(model))
    counts, maybe, names = path(model, "counts"), path(model, "maybe"), path(model, "names")
    for wrong in (
        lambda: counts["a"] == "x",
        lambda: counts["a"] > 0.5,
        lambda: counts["a"].is_in([1, "x"]),
        lambda: path(model, "by_name")["n"]["seen"].contains(1),
    ):
        with pytest.raises(dynamoxy.ValidationError):
            wrong()
    assert await jobs.scan().filter(counts["a"] == 1).count() == 1
    assert await jobs.scan().filter(maybe["a"] == None).count() == 0  # noqa: E711 - a condition
    assert await jobs.scan().filter(counts["a"] == names[0]).count() == 0  # another path: compared as stored
    # An untyped path takes what DynamoDB stores.
    assert await jobs.scan().filter(F("counts")["a"] == "x").count() == 0


UNTYPED: dict[str, tuple[str, Callable[[], Any]]] = {
    "a text in a map of numbers": ("counts", lambda: F("counts", "a").set("x")),
    "None in a map of numbers": ("counts", lambda: F("counts", "a").set(None)),
    "a text as a default": ("counts", lambda: F("counts", "b").set_if_not_exists("x")),
    "a fraction added to an int": ("counts", lambda: F("counts", "a").add(0.5)),
    "a fraction in arithmetic": ("counts", lambda: F("counts", "a").set(F("counts", "a") + 0.5)),
    "a fraction, as a default in arithmetic": (
        "counts",
        lambda: F("counts", "z").set(F("counts", "z").if_not_exists(0.5) + 1),
    ),
    "a number added to a missing text": ("limits", lambda: F("limits", "note").add(1)),
    "None for a number that has a default": ("score", lambda: F("score").set(None)),
    "None as a default of a number": ("score", lambda: F("score").set_if_not_exists(None)),
    "a number in a list of texts": ("names", lambda: F("names", 0).set(5)),
    "a number appended to it": ("names", lambda: F("names").append([5])),
    "a number put before it": ("names", lambda: F("names").prepend([5])),
    "None in a document": ("limits", lambda: F("limits", "tries").set(None)),
    "another type in a document": ("limits", lambda: F("limits", "label").set(5)),
    "a document in a map": ("by_name", lambda: F("by_name", "n").set({"label": 5})),
    "a number in a set of texts": ("limits", lambda: F("limits", "seen").add({1})),
}


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("case", UNTYPED)
async def test_untyped_paths_are_held_to_what_they_lead_to(case: str, model: Any, client: dynamoxy.Client) -> None:
    await client.create_tables(model)
    jobs = client.model(model)
    before = await jobs.create(job(model))
    name, action = UNTYPED[case]
    with dynamoxy.collect() as usage, pytest.raises(dynamoxy.ValidationError, match=f"^{model.__name__}.{name}: ") as e:
        await jobs.update(path(model, "job_id").eq("1"), action())
    assert usage.calls == 0
    assert [error.path for error in e.value.errors] == [name], "the model's field, not the document's"
    assert await jobs.get_or_raise(path(model, "job_id").eq("1")) == before


@pytest.mark.parametrize("model", MODELS)
async def test_untyped_paths_store_what_fits(model: Any, client: dynamoxy.Client) -> None:
    await client.create_tables(model)
    jobs = client.model(model)
    await jobs.create(job(model))
    updated = await jobs.update(
        path(model, "job_id").eq("1"),
        F("counts", "a").add(Decimal(2)),
        F("counts", "b").set(Decimal("7.0")),
        F("maybe", "a").set(None),
        F("names").append(("y",)),
        F("limits", "tries").set(3),
        F("limits", "note").set(None),
        F("limits", "seen").add({"k"}),
        F("limits", "unknown").set(None),
        F("by_name", "m").set({"label": "c"}),
        F("elsewhere").set({"any": {1, 2}}),
    )
    assert (updated.counts, updated.maybe, updated.names) == ({"a": 3, "b": 7}, {"a": None}, ["x", "y"])
    assert (updated.limits.tries, updated.limits.note, updated.limits.seen) == (3, None, {"k"})
    assert updated.by_name["m"].label == "c"


@pytest.mark.parametrize("model", MODELS)
async def test_what_dynamodb_has_no_type_for_is_refused(model: Any, client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ValidationError, match="cannot store a value of type datetime"):
        await client.model(model).update(path(model, "job_id").eq("1"), F("limits", "tries").set(datetime.now(UTC)))


class Payload(Model, table="nested-payloads"):
    payload_id: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    body: Attr[dynamoxy.JsonValue] = field(default_factory=dict)


async def test_untyped_paths_of_other_fields_are_held_to_them(client: dynamoxy.Client) -> None:
    await client.create_tables(Payload)
    payloads = client.model(Payload)
    await payloads.create(Payload(payload_id="1", body={"tags": 1}))
    key = Payload.payload_id.eq("1")
    for action in (F("body", "tags").set({"a"}), F("count").add(0.5), F("tags").add({1})):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Payload\.\w+: holds an invalid value"):
            await payloads.update(key, action)
    updated = await payloads.update(
        key, F("body", "tags").set(["a", None, 1.5]), F("count").add(1), F("tags").add({"a"})
    )
    assert (updated.body, updated.count, updated.tags) == ({"tags": ["a", None, 1.5]}, 1, {"a"})


class Tally(Model, table="tallies"):
    tally_id: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    label: Attr[str | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)


async def test_if_not_exists_as_an_operand_is_held_to_the_field(client: dynamoxy.Client) -> None:
    await client.create_tables(Tally)
    tallies = client.model(Tally)
    await tallies.create(Tally(tally_id="1"))
    key = Tally.tally_id.eq("1")
    for refused in (lambda: Tally.count.if_not_exists(0) + 0.5, lambda: Tally.count.if_not_exists(0) - 0.5):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Tally\.count: expected int, got float$"):
            refused()
    # As set_if_not_exists(): stored, they would be a NULL, on which later add() and delete() fail.
    for nothing in (lambda: Tally.label.if_not_exists(None), lambda: Tally.tags.if_not_exists(set())):
        with pytest.raises(ValueError, match="would store nothing: give a value"):
            nothing()
    assert (await tallies.update(key, Tally.count.set(Tally.count.if_not_exists(0) + 2))).count == 2
    assert (await tallies.update(key, Tally.count.set(Tally.count.if_not_exists(9) - 1))).count == 1


async def test_an_untyped_path_to_a_field_is_held_to_it(client: dynamoxy.Client) -> None:
    await client.create_tables(Tally)
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="1"))
    for wrong in ("text", 1.5):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Tally\.count: cannot decode a (str|float) as int$"):
            await tallies.update(tally, F("count").set(wrong))


async def test_a_changed_key_says_how_to_copy_the_instance(client: dynamoxy.Client) -> None:
    await client.create_tables(*MODELS)
    for model, method in ((Job, "copy"), (PydanticJob, "model_copy")):
        loaded = await client.model(model).create(job(model))
        loaded.job_id = "2"
        with pytest.raises(ValueError, match=rf"create\(instance\.{method}\(\.\.\.\)\)"):
            await loaded.save()
