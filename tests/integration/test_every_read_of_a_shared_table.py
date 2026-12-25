"""Every kind of read, of the table and of each kind of index, returns the items of its model and no others.

One table holds the items of models told apart in every way there is: an entity name, a field value, a sort key
prefix, a longer prefix that starts with it, none of them, and the guard items of unique values. What a read
should return is worked out from the items created, without the library's filters and checks.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, GlobalIndex, LocalIndex, Model, Projection, field, partition_key, sort_key

TABLE = "every-read"


class Row(Model, abstract=True):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    kind: Attr[str | None] = field(default=None)
    lane: Attr[str] = field(default="l")
    rank: Attr[int] = field(default=0)
    note: Attr[str] = field(default="n")
    code: Attr[str | None] = field(default=None, unique=True)

    by_lane = GlobalIndex("by-lane", partition_key=lane, sort_key=rank)
    by_lane_sk = GlobalIndex("by-lane-sk", partition_key=lane, sort_key=sk)
    by_lane_alone = GlobalIndex("by-lane-alone", partition_key=lane)
    by_sk = GlobalIndex("by-sk", partition_key=sk, sort_key=lane)
    by_kind = GlobalIndex("by-kind", partition_key=lane, sort_key=kind)
    keys_only = GlobalIndex("keys-only", partition_key=lane, projection=Projection.keys_only())
    keys_only_sk = GlobalIndex("keys-only-sk", partition_key=lane, sort_key=sk, projection=Projection.keys_only())
    with_note = GlobalIndex("with-note", partition_key=lane, sort_key=pk, projection=Projection.include("note"))
    local = LocalIndex("local", sort_key=rank)
    local_keys = LocalIndex("local-keys", sort_key=lane, projection=Projection.keys_only())


class Named(Row, table=TABLE, entity="Named"):
    pass


class Valued(Row, table=TABLE, entity=dynamoxy.FieldValue("kind", "valued")):
    kind: Attr[str] = field(template="valued")  # type: ignore[assignment]  # pyrefly: ignore[bad-override]


class Short(Row, table=TABLE, entity=dynamoxy.SortKeyPrefix("p#")):
    pass


class Long(Row, table=TABLE, entity=dynamoxy.SortKeyPrefix("p#q#")):
    pass


class Rest(Row, table=TABLE):
    pass


MODELS: tuple[type[Row], ...] = (Named, Valued, Short, Long, Rest)
SORT_KEYS: dict[type[Row], tuple[str, str]] = {
    Named: ("a", "x"),
    Valued: ("b", "y"),
    Short: ("p#1", "p#r"),
    Long: ("p#q#1", "p#q#2"),
    Rest: ("c", "z"),
}


INDEXES = ("by_lane", "by_lane_sk", "by_lane_alone", "by_kind", "keys_only", "keys_only_sk", "with_note")
PARTIAL = {"keys_only", "keys_only_sk", "with_note"}
"""Global indexes that do not hold every field: their entries become instances by reading the items."""


def is_found_by_key(model: type[Row], row: Row) -> bool:
    """Whether a read by key finds ``row``: its own, or one that nothing tells apart from its own (ADR 0027).

    To a model with a type attribute that is an item without it, unless a sort key prefix claims it.
    """
    if model is Named:
        return type(row) in {Named, Valued, Rest}
    if model is Valued:
        return type(row) is Valued or (type(row) in {Named, Rest} and row.kind is None)
    return type(row) is model


def is_told_in_an_index(model: type[Row], row: Row) -> bool:
    """The same of an entry of an index declared without the type attributes (ADR 0012, 0028)."""
    return is_found_by_key(model, row) or (model is Rest and type(row) in {Named, Valued})


def in_lane(row: Row) -> bool:
    return row.lane == "l"


type Read = Callable[[dynamoxy.Repository[Any], type[Any]], Any]

READS: dict[str, tuple[Read, Callable[[Row], bool]]] = {
    "scan": (lambda rows, _: rows.scan(), lambda _: True),
    "scan in segments": (lambda rows, _: rows.scan().segments(3), lambda _: True),
    "scan with a filter": (lambda rows, m: rows.scan().filter(m.rank >= 1), lambda row: row.rank >= 1),
    "query": (lambda rows, m: rows.query(m.pk.eq("t1")), lambda row: row.pk == "t1"),
    "query with a filter": (
        lambda rows, m: rows.query(m.pk.eq("t1")).filter(m.rank == 1),
        lambda row: row.pk == "t1" and row.rank == 1,
    ),
    "query where": (
        lambda rows, m: rows.query(m.pk.eq("t1")).where(m.sk >= "a"),
        lambda row: row.pk == "t1" and row.sk >= "a",
    ),
    "query where the sort key begins with": (
        lambda rows, m: rows.query(m.pk.eq("t1")).where(m.sk.begins_with("p#")),
        lambda row: row.pk == "t1" and row.sk.startswith("p#"),
    ),
    "query of a local index": (
        lambda rows, m: rows.query(m.pk.eq("t1"), index=m.local),
        lambda row: row.pk == "t1",
    ),
    "query of a local index of keys": (
        lambda rows, m: rows.query(m.pk.eq("t1"), index=m.local_keys),
        lambda row: row.pk == "t1",
    ),
    "scan of a local index of keys": (lambda rows, m: rows.scan(index=m.local_keys), lambda _: True),
    "query of the sort key's index": (
        lambda rows, m: rows.query(key={"sk": SORT_KEYS[m][0]}, index=m.by_sk),
        lambda row: row.sk == SORT_KEYS[type(row)][0],
    ),
    "query of the sort key's index where": (
        lambda rows, m: rows.query(key={"sk": SORT_KEYS[m][1]}, index=m.by_sk).where(m.lane >= "l"),
        lambda row: row.sk == SORT_KEYS[type(row)][1],
    ),
    "scan of the sort key's index": (lambda rows, m: rows.scan(index=m.by_sk), lambda _: True),
    "query of the sort key's index where the lane is": (
        lambda rows, m: rows.query(m.lane.eq("l"), index=m.by_lane_sk).where(m.sk >= "a"),
        in_lane,
    ),
    "query of the kind's index where": (
        lambda rows, m: rows.query(m.lane.eq("l"), index=m.by_kind).where(m.kind >= "a"),
        lambda row: in_lane(row) and row.kind is not None,
    ),
}


def _index_reads(name: str) -> None:
    def sparse(row: Row) -> bool:
        return name != "by_kind" or row.kind is not None

    READS[f"query of {name}"] = (
        lambda rows, m: rows.query(m.lane.eq("l"), index=getattr(m, name)),
        lambda row: in_lane(row) and sparse(row),
    )
    READS[f"scan of {name}"] = (lambda rows, m: rows.scan(index=getattr(m, name)), sparse)
    if name in PARTIAL:
        for kind in ("query", "scan"):
            read, expected = READS[f"{kind} of {name}"]
            READS[f"{kind} of {name}, hydrated"] = (
                lambda rows, m, read=read: read(rows, m).hydrate(),
                expected,
            )


for _name in INDEXES:
    _index_reads(_name)


@pytest.fixture
async def rows(client: dynamoxy.Client) -> list[Row]:
    await client.create_tables(*MODELS)
    made = []
    for model in MODELS:
        for partition in ("t1", "t2"):
            for number, sort in enumerate(SORT_KEYS[model]):
                row = model(
                    pk=partition,
                    sk=sort,
                    lane="l" if partition == "t1" else "other",
                    rank=number,
                    code=f"{model.__name__}-{partition}-{number}",
                    **({"kind": "k"} if model is Rest and number else {}),
                )
                made.append(await client.model(model).create(row))
    return made


async def test_every_read_returns_the_items_of_its_model(client: dynamoxy.Client, rows: list[Row]) -> None:
    wrong = []
    for model in MODELS:
        repository = client.model(model)
        for name, (read, expected) in READS.items():
            local, partial = name.endswith("local index of keys"), any(name.endswith(f" of {i}") for i in PARTIAL)
            hydrated = name.endswith("hydrated")

            def keys(owns: Any, model: Any = model, expected: Any = expected) -> list[tuple[str, str]]:
                return sorted((row.pk, row.sk) for row in rows if owns(model, row) and expected(row))

            items = keys(is_found_by_key if local or hydrated else lambda model, row: type(row) is model)
            entries = keys(is_told_in_an_index) if local or partial or hydrated else items
            if model in {Named, Valued} and name.startswith("query of keys_only_sk"):
                # DynamoDB takes no filter on the sort key of what a query reads, nor says the type of an entry.
                entries = keys(lambda model, row: is_found_by_key(model, row) or row.sk[:2] == "p#")
            made = read(repository, model)
            answers: dict[str, tuple[Any, Any]] = {
                "count": (await made.count(), len(entries)),
                "exists": (await made.exists(), bool(entries)),
            }
            if not partial:
                found = await made.all()
                answers["all"] = (sorted((one.pk, one.sk) for one in found), items)
                answers["models"] = ({type(one) for one in found} <= {model}, True)
                answers["whole"] = (all(one.note == "n" and one.code for one in found), True)
                answers["limit"] = (len(await made.limit(1).all()), min(1, len(items)))
            projected = await made.project("pk", "sk").all()
            answers["project"] = (sorted((one["pk"], one["sk"]) for one in projected), items if hydrated else entries)
            wrong += [
                f"{model.__name__}: {what} of {name}: {got}, not {right}"
                for what, (got, right) in answers.items()
                if got != right
            ]
    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize("index", ["keys_only", "keys_only_sk", "with_note", "local_keys"])
async def test_an_index_of_keys_gives_no_model_the_items_under_the_prefix_of_another(
    client: dynamoxy.Client, index: str
) -> None:
    """Read as a ``Named``, the item was one that ``save()`` made a ``Named``: the ``Short`` was gone."""
    await client.create_tables(Named, Short)
    await client.model(Short).create(Short(pk="t1", sk="p#1", note="theirs"))
    named = client.model(Named)
    spec = getattr(Named, index)
    value = Named.pk.eq("t1") if index == "local_keys" else Named.lane.eq("l")
    assert await named.get(Named.pk.eq("t1"), Named.sk.eq("p#1")) is None
    assert await named.query(value, index=spec).hydrate().all() == []
    assert await named.scan(index=spec).hydrate().all() == []
    assert [row.note for row in await client.model(Short).scan().all()] == ["theirs"]


async def test_an_index_of_keys_gives_a_model_its_own_items_under_the_prefix_of_another(
    client: dynamoxy.Client,
) -> None:
    """The entry read says no type where it was not asked for: ``project()`` and ``exists()`` missed the item."""
    await client.create_tables(Named, Short)
    named = client.model(Named)
    await named.create(Named(pk="t1", sk="p#9"))
    for index in (Named.keys_only, Named.keys_only_sk):
        read = named.query(Named.lane.eq("l"), index=index)
        assert [row.sk for row in await read.hydrate().all()] == ["p#9"]
        assert await read.project("sk").all() == [{"sk": "p#9"}]
        assert (await read.exists(), await read.count()) == (True, 1)
