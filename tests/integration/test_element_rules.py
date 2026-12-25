"""Pydantic's rules of what a field holds: the elements of its lists and sets, and the members of its maps.

An update may write them by their path, without the value that holds them. What it stores there is what a set of the
whole field would store, and what that refuses is refused, or the item would no longer be read (#568).
"""

# ruff: noqa: RUF012 - pydantic copies mutable defaults

from __future__ import annotations

import copy
import random
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from typing import Annotated, Any, TypedDict

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, PydanticModel, partition_key
from dynamoxy.testing import memory_client
from tests.draws import drawn, replay

Count = Annotated[int, pydantic.Field(ge=0)]
Name = Annotated[str, pydantic.StringConstraints(strip_whitespace=True, to_lower=True, max_length=3)]


def _even(value: int) -> int:
    if value % 2:
        raise ValueError("must be even")
    return value


def _tidy(value: int | str) -> int | str:
    if value == -1:
        raise ValueError("must not be -1")
    return value.lower() if isinstance(value, str) else value


def _positive(value: Any) -> Any:
    return [abs(entry) for entry in value] if isinstance(value, list) else value


def _short(value: list[int], info: pydantic.ValidationInfo) -> list[int]:
    if len(value) > 9:
        raise ValueError("too many")
    return value


class Size(TypedDict, total=False):
    width: Count
    label: Name


class Part(pydantic.BaseModel):
    counts: list[Count] = []
    names: dict[str, Name] = {}


class Keyed(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(str_max_length=3)

    values: dict[str, int] = {}


class Marked(pydantic.RootModel[list[Annotated[str, pydantic.AfterValidator(lambda value: f"t:{value}")]]]):
    pass


class Counts(pydantic.RootModel[list[Count]]):
    pass


def _few(value: Counts) -> Counts:
    if len(value.root) > 2:
        raise ValueError("too many")
    return value


class Marks(pydantic.RootModel[set[Annotated[str, pydantic.AfterValidator(lambda value: f"t:{value}")]]]):
    pass


class Labels(pydantic.RootModel[set[Name]]):
    pass


class Folder(PydanticModel, table="element-rules-folders"):
    folder_id: Annotated[str, dynamoxy.PartitionKey()]
    marked: Marked | None = None
    tags: set[Name] = set()
    marks: Marks = Marks({"a"})
    labels: Labels = Labels({"a"})
    limited: list[Annotated[Counts, pydantic.AfterValidator(_few)]] = [Counts([1])]
    by_name: dict[str, Annotated[Counts, pydantic.AfterValidator(_few)]] = {}


class Mended(pydantic.BaseModel):
    counts: list[Count] = []

    @pydantic.model_validator(mode="before")
    @classmethod
    def mend(cls, values: Any) -> Any:
        return {**values, "counts": _positive(values["counts"])} if isinstance(values, dict) else values


class Tree(pydantic.BaseModel):
    weights: list[Count] = []
    children: list[Tree] = []


class Shelf(PydanticModel, table="element-rules"):
    shelf_id: Annotated[str, dynamoxy.PartitionKey()]
    counts: list[Count] = [1]
    maybe: list[Count | None] | None = None
    sequence: Sequence[Count] = [1]
    fixed: tuple[Count, ...] = (1,)
    names: list[Name] = ["a"]
    evens: list[Annotated[int, pydantic.AfterValidator(_even)]] = [2]
    either: list[Annotated[int | str, pydantic.AfterValidator(_tidy)]] = [1]
    prices: Mapping[str, Annotated[Decimal, pydantic.Field(max_digits=3)]] = {"a": Decimal(1)}
    lists: dict[str, list[Count]] = {"a": [1]}
    keyed: Keyed = Keyed(values={"a": 1})
    tags: set[Name] = {"a"}
    size: Size = {"width": 1}
    part: Part = Part(counts=[1], names={"a": "a"})
    parts: dict[str, Part] = {"a": Part(counts=[1])}
    root: Counts = Counts([1])
    tree: Tree = Tree(children=[Tree(weights=[1])])
    renamed: Annotated[list[Count], pydantic.Field(alias="Renamed")] = [1]
    # What a set of the whole field accepts, as a validator that runs first corrects it.
    mended: Annotated[list[Count], pydantic.BeforeValidator(_positive)] = [1]
    mended_part: Mended = Mended(counts=[1])
    skipping: list[pydantic.OnErrorOmit[Count]] = [1]
    # Its validator takes a ValidationInfo and does not run on a value alone: the rules of its elements hold.
    informed: Annotated[list[Count], pydantic.AfterValidator(_short)] = [1]


class Box(Model, table="element-rules-native"):
    box_id: Attr[str] = partition_key()
    part: Attr[Part] = dynamoxy.field(default_factory=lambda: Part(counts=[1], names={"a": "a"}))
    root: Attr[Counts] = dynamoxy.field(default_factory=lambda: Counts([1]))


def at(model: Any, name: str, *steps: str | int, typed: bool) -> Any:
    path = dynamoxy.attr(getattr(model, name)) if typed else F(name)
    for step in steps:
        path = path[step]
    return path


type Case = tuple[str, tuple[str | int, ...], Callable[[Any], Any]]

REFUSED: dict[str, Case] = {
    "an element": ("counts", (0,), lambda path: path.set(-1)),
    "a default": ("counts", (4,), lambda path: path.set_if_not_exists(-1)),
    "of an optional element": ("maybe", (0,), lambda path: path.set(-1)),
    "of a Sequence": ("sequence", (0,), lambda path: path.set(-1)),
    "of a tuple": ("fixed", (0,), lambda path: path.set(-1)),
    "of a validator": ("evens", (0,), lambda path: path.set(3)),
    "of a union": ("either", (0,), lambda path: path.set(-1)),
    "after a validator with info": ("informed", (0,), lambda path: path.set(-1)),
    "of a field with an alias": ("renamed", (0,), lambda path: path.set(-1)),
    "appended": ("counts", (), lambda path: path.append([1, -1])),
    "prepended": ("counts", (), lambda path: path.prepend([-1])),
    "appended or created": ("maybe", (), lambda path: path.append_or_create([-1])),
    "a member": ("prices", ("b",), lambda path: path.set(Decimal("12.345"))),
    "a list in a map": ("lists", ("b",), lambda path: path.set([-1])),
    "in a list in a map": ("lists", ("a", 0), lambda path: path.set(-1)),
    "appended in a map": ("lists", ("a",), lambda path: path.append([-1])),
    "a key": ("keyed", ("values", "long"), lambda path: path.set(1)),
    "a set's": ("tags", (), lambda path: path.add({"long"})),
    "in a TypedDict": ("size", ("width",), lambda path: path.set(-1)),
    "in a document": ("part", ("counts", 0), lambda path: path.set(-1)),
    "a map's in a document": ("part", ("names", "b"), lambda path: path.set("long")),
    "appended in a document": ("part", ("counts",), lambda path: path.append([-1])),
    "in a document in a map": ("parts", ("a", "counts", 0), lambda path: path.set(-1)),
    "in a model that holds itself": ("tree", ("children", 0, "weights", 0), lambda path: path.set(-1)),
    "of a RootModel": ("root", (0,), lambda path: path.set(-1)),
}


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize("case", REFUSED)
async def test_what_the_whole_field_refuses_is_refused(case: str, typed: bool, client: dynamoxy.Client) -> None:
    name, steps, action = REFUSED[case]
    await client.create_tables(Shelf)
    shelves = client.model(Shelf)
    key = at(Shelf, "shelf_id", typed=True).eq("1")
    before = await shelves.create(Shelf(shelf_id="1"))
    path = at(Shelf, name, *steps, typed=typed)
    with dynamoxy.collect() as usage:
        with pytest.raises(dynamoxy.ValidationError, match=f"^Shelf.{name}: ") as caught:
            await shelves.update(key, action(path))
        with pytest.raises(dynamoxy.ValidationError):
            await shelves.update(key, action(path), upsert=True)
        with pytest.raises(dynamoxy.ValidationError):
            async with client.transaction() as tx:
                tx.update(key, action(path))
    assert usage.calls == 0
    assert [error.path for error in caught.value.errors] == [name]
    assert "long" not in str(caught.value), "neither a value nor a map's key is quoted"
    assert await shelves.get_or_raise(key) == before


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
async def test_a_native_model_holds_what_its_documents_hold_to_pydantic(typed: bool, client: dynamoxy.Client) -> None:
    await client.create_tables(Box)
    boxes = client.model(Box)
    before = await boxes.create(Box(box_id="1"))
    for action in (
        at(Box, "part", "counts", 0, typed=typed).set(-1),
        at(Box, "part", "counts", typed=typed).append([-1]),
        at(Box, "part", "names", "b", typed=typed).set("long"),
        at(Box, "root", 0, typed=typed).set(-1),
    ):
        with pytest.raises(dynamoxy.ValidationError):
            await boxes.update(Box.box_id.eq("1"), action)
    assert await boxes.get_or_raise(Box.box_id.eq("1")) == before
    after = await boxes.update(Box.box_id.eq("1"), at(Box, "part", "names", "b", typed=typed).set(" B "))
    assert after.part.names == {"a": "a", "b": "b"}


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
async def test_values_are_stored_as_a_set_of_the_whole_field_stores_them(typed: bool, client: dynamoxy.Client) -> None:
    await client.create_tables(Shelf)
    shelves = client.model(Shelf)
    key = at(Shelf, "shelf_id", typed=True).eq("1")

    def path(name: str, *steps: str | int) -> Any:
        return at(Shelf, name, *steps, typed=typed)

    await shelves.create(Shelf(shelf_id="1"))
    await shelves.update(
        key,
        path("names", 0).set(" B "),
        path("counts").append([5, 0]),
        path("tags").add({" C"}),
        path("part", "names", "b").set("D "),
        path("size", "label").set("E"),
        path("maybe").append_or_create([None, 2]),
        path("either", 0).set("F"),
        path("prices", "b").set(Decimal("1.25")),
        path("parts", "b").set({"counts": [1], "names": {"x": "g"}}),
        path("root").append([3]),
        path("evens", 1).set_if_not_exists(4),
        path("renamed", 0).set(7),
    )
    # As DynamoDB holds them, before pydantic validates them again.
    stored = await shelves.table.get({"shelf_id": "1"})
    assert stored is not None
    assert {name: stored[name] for name in ("names", "counts", "tags", "size", "maybe", "either", "root", "evens")} == {
        "names": ["b"],
        "counts": [1, 5, 0],
        "tags": {"a", "c"},
        "size": {"width": 1, "label": "e"},
        "maybe": [None, 2],
        "either": ["f"],
        "root": [1, 3],
        "evens": [2, 4],
    }
    assert stored["part"]["names"] == {"a": "a", "b": "d"}
    assert stored["parts"]["b"]["names"] == {"x": "g"}
    assert (stored["prices"]["b"], stored["renamed"]) == (Decimal("1.25"), [7])


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize("name", ["mended", "mended_part", "skipping"])
async def test_what_a_set_of_the_whole_field_accepts_is_not_refused(
    name: str, typed: bool, client: dynamoxy.Client
) -> None:
    await client.create_tables(Shelf)
    shelves = client.model(Shelf)
    key = at(Shelf, "shelf_id", typed=True).eq("1")
    await shelves.create(Shelf(shelf_id="1"))
    path = at(Shelf, name, *(("counts",) if name == "mended_part" else ()), typed=typed)
    updated = getattr(await shelves.update(key, path[0].set(-3)), name)
    assert (updated.counts if name == "mended_part" else updated) == ([] if name == "skipping" else [3])


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
async def test_a_validator_runs_once_for_a_value_appended_to_a_root_model(typed: bool, client: dynamoxy.Client) -> None:
    await client.create_tables(Folder)
    folders = client.model(Folder)
    key = at(Folder, "folder_id", typed=True).eq("1")
    folder = await folders.create(Folder(folder_id="1"))
    marked = at(Folder, "marked", typed=typed)
    await folders.update(key, marked.append_or_create(["a"]))
    await folders.update(key, marked.prepend(["b"]))
    await folder.add(marked, "c")
    marks = at(Folder, "marks", typed=typed)
    await folders.table.update({"folder_id": "1"}, F("marks").remove())
    await folders.update(key, marks.add({"d"}))
    await folder.add(marks, "e")
    stored = await folders.table.get({"folder_id": "1"})
    assert stored is not None
    assert stored["marked"] == ["t:b", "t:a", "t:c"]
    assert stored["marks"] == {"t:d", "t:e"}


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
async def test_rules_around_a_root_model_hold(typed: bool, client: dynamoxy.Client) -> None:
    await client.create_tables(Folder)
    folders = client.model(Folder)
    key = at(Folder, "folder_id", typed=True).eq("1")
    await folders.create(Folder(folder_id="1"))
    before = await folders.table.get({"folder_id": "1"})
    for action in (
        at(Folder, "limited", 0, typed=typed).set([1, 2, 3]),
        at(Folder, "limited", typed=typed).append([[1, 2, 3]]),
        at(Folder, "by_name", "b", typed=typed).set_if_not_exists([1, 2, 3]),
    ):
        with pytest.raises(dynamoxy.ValidationError, match="too many"):
            await folders.update(key, action)
    assert await folders.table.get({"folder_id": "1"}) == before
    assert (await folders.update(key, at(Folder, "limited", 0, typed=typed).set([1, 2]))).limited == [Counts([1, 2])]


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize("name", ["tags", "labels"])
async def test_a_value_is_deleted_from_a_set_as_it_was_added(name: str, typed: bool, client: dynamoxy.Client) -> None:
    await client.create_tables(Folder)
    folders = client.model(Folder)
    key = at(Folder, "folder_id", typed=True).eq("1")
    tags = at(Folder, name, typed=typed)
    await folders.create(Folder(folder_id="1", tags={"a"}))

    async def stored(action: Any) -> Any:
        await folders.update(key, action)
        item = await folders.table.get({"folder_id": "1"})
        return item and item[name]

    assert await stored(tags.add({"New"})) == {"a", "new"}
    assert await stored(tags.delete({"New"})) == {"a"}
    # Stored by another tool, or by a release that did not run the validators.
    await folders.table.put({"folder_id": "1", name: {"a", "New"}})
    with pytest.raises(dynamoxy.ValidationError):
        await folders.update(key, tags.delete(set()))
    assert await stored(tags.delete({"New"})) == {"a"}


SCALARS: list[tuple[Any, list[Any]]] = [
    (int, [-1, 0, 3]),
    (Count, [-1, 0, 3]),
    (Annotated[int, pydantic.AfterValidator(_even)], [1, 2, 4]),
    (Annotated[int, pydantic.AfterValidator(abs)], [-2, 0, 2]),
    (Name, ["A", " b ", "long", ""]),
    (Annotated[int | str, pydantic.AfterValidator(_tidy)], [-1, 1, "A"]),
    (Count | None, [None, -1, 1]),
    (Annotated[Decimal, pydantic.Field(max_digits=2)], [Decimal("1.5"), Decimal("1.25"), Decimal(-1)]),
    (Part, [{"counts": [1]}, {"counts": [-1]}, {"names": {"k": " A"}}, {"names": {"k": "long"}}]),
    (Counts, [[1], [-1], []]),
    (Size, [{"width": 1}, {"width": -1}, {"label": "A"}]),
    (Any, [1, "A"]),
]


def _type(draw: random.Random, depth: int) -> tuple[Any, Callable[[], Any]]:
    """A type that a field may hold, and what draws a value of it, valid or not."""
    if not depth:
        kind, values = draw.choice(SCALARS)
        return kind, lambda: copy.deepcopy(draw.choice(values))
    inner, value = _type(draw, draw.randrange(depth))
    if draw.random() < 0.5:
        return draw.choice([list, Sequence])[inner], lambda: [value() for _ in range(draw.randrange(3))]
    return draw.choice([dict, Mapping])[str, inner], lambda: {
        draw.choice(["a", "b", "long"]): value() for _ in range(draw.randrange(3))
    }


def _places(value: Any) -> list[tuple[tuple[str | int, ...], Any]]:
    """Every value inside ``value`` with the steps to it, itself first."""
    entries = enumerate(value) if isinstance(value, list) else value.items() if isinstance(value, dict) else ()
    return [((), value), *(((step, *steps), held) for step, one in entries for steps, held in _places(one))]


def _with(value: Any, steps: tuple[str | int, ...], change: Callable[[Any], Any]) -> Any:
    if not steps:
        return change(value)
    value = copy.copy(value)
    value[steps[0]] = _with(value[steps[0]], steps[1:], change)
    return value


async def test_a_write_by_path_does_what_a_set_of_the_whole_field_does() -> None:
    """Models drawn at random: what one refuses the other refuses, and both leave an item that reads the same."""
    draw = drawn("element rules")
    outcomes: dict[bool, int] = {True: 0, False: 0}
    for number in range(150):
        kind, value = _type(draw, draw.randrange(1, 4))
        config: Any = draw.choice([{}, {}, {"strict": True}, {"str_to_lower": True}, {"str_max_length": 3}])
        drawn_model: Any = type(PydanticModel)(
            "Drawn",
            (PydanticModel,),
            {
                "__annotations__": {"item_id": Annotated[str, dynamoxy.PartitionKey()], "held": kind},
                "__module__": __name__,
                "model_config": pydantic.ConfigDict(**config),
            },
            table=f"drawn-{number}",
        )
        async with memory_client(tables=[drawn_model]) as client:
            items = client.model(drawn_model)
            key = drawn_model.item_id.eq("1")

            async def outcome(action: Any, items: Any = items, key: Any = key, base: Any = None) -> Any:
                await items.table.put({"item_id": "1", "held": base})
                try:
                    await items.update(key, action)
                except dynamoxy.ValidationError:
                    return None
                return await items.get_or_raise(key)

            for _ in range(12):
                try:
                    await items.put(drawn_model(item_id="1", held=value()))
                except (ValueError, dynamoxy.ValidationError):
                    continue
                base = (await items.table.get({"item_id": "1"}) or {})["held"]
                steps, place = draw.choice(_places(base))
                donors = [held for at_, held in _places(value()) if [*map(type, at_)] == [*map(type, steps)]]
                if not donors:
                    continue
                given = draw.choice(donors)
                if isinstance(place, list) and isinstance(given, list) and given and draw.random() < 0.5:
                    whole, action = _with(base, steps, lambda held, given=given: held + given), "append"
                elif steps and given is not None:
                    whole, action = _with(base, steps, lambda _, given=given: given), "set"
                else:
                    continue
                expected = await outcome(F("held").set(whole), base=base)
                outcomes[expected is not None] += 1
                for path in (F("held", *steps), at(drawn_model, "held", *steps, typed=True)):
                    try:
                        update = getattr(path, action)(given)
                    except dynamoxy.ValidationError:  # a typed path refuses some values as it is given them
                        got = None
                    else:
                        got = await outcome(update, base=base)
                    assert got == expected, (
                        f"{action} at {steps} of {kind} ({config}): {given!r} in {base!r}\n"
                        f"{replay('tests/integration/test_element_rules.py')}"
                    )
    assert min(outcomes.values()) > 50, outcomes
