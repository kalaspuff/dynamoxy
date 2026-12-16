"""Differential fuzzing: the in-memory backend against MiniStack, operation by operation.

Applications test against the in-memory backend (``dynamoxy.testing.memory_client``), so it must
answer as DynamoDB does (AGENTS.md, golden rule 4). Hand-written parity scenarios check what their
authors thought of; this test generates the requests. Each hypothesis example is a short sequence
of DynamoDB operations at the native level (``client.call``, below model validation, with raw
expressions), which runs on a memory client and on a MiniStack client with the same tables. After
every operation the two answers must agree: the returned items, ``Count``/``ScannedCount``,
``LastEvaluatedKey`` of every page, consumed capacity, transaction cancellation reasons, the class
and code of an error, and the stored item the operation touched; at the end of the example, every
item of every table and index.

MiniStack is not DynamoDB: where it answers otherwise and the DynamoDB documentation, the
measurements of docs/parity or DynamoDB Local show the in-memory backend is right, ``QUIRKS``
names the case, with its source, and the example goes on after a read, or ends after a write
(MiniStack's table no longer follows DynamoDB's). docs/parity/README.md lists them, and the
questions nothing settles yet, which round 6 of scripts/probe_dynamodb.sh asks DynamoDB.

The normal suite runs ``EXAMPLES`` examples, derandomized: the same ones every run, so that it
cannot fail an unrelated pull request at random. ``HYPOTHESIS_PROFILE=long`` (tests/conftest.py)
runs ``HYPOTHESIS_MAX_EXAMPLES`` random ones (the property-tests job of .github/workflows/fuzz.yml
runs it weekly); add what it finds to ``EXAMPLES_FOUND``, which every run tries first.
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import re
from collections.abc import Callable, Mapping, Sequence
from decimal import Context, Decimal
from typing import Any, Literal

import pytest
from hypothesis import HealthCheck, event, example, given, note, settings
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import testing
from dynamoxy.schema import Projection
from dynamoxy.table import IndexDefinition
from tests.conftest import emulator_client, unique_name

pytestmark = pytest.mark.e2e

LONG = os.environ.get("HYPOTHESIS_PROFILE") == "long"
EXAMPLES = 100

# ---- tables ----------------------------------------------------------------------------------

#: The table of most operations: a number sort key, global indexes of each projection type and
#: local indexes (whose entries count toward an item's 400 KB, docs/parity "Size limits").
MAIN = "main"
#: A table with a binary partition key and a string sort key.
BIN = "bin"
#: A table with a partition key only.
HASH = "hash"

type KeyType = Literal["S", "N", "B"]
type ProjectionType = Literal["ALL", "KEYS_ONLY", "INCLUDE"]

INDEXES: dict[str, tuple[str, str | None, ProjectionType]] = {
    # index: (partition key, sort key, projection)
    "gsi_all": ("gk", "gs", "ALL"),
    "gsi_keys": ("gk", None, "KEYS_ONLY"),
    "gsi_inc": ("gn", "gs", "INCLUDE"),
    "lsi_all": ("pk", "ls", "ALL"),
    "lsi_inc": ("pk", "ln", "INCLUDE"),
}
INCLUDED = {"gsi_inc": ("a", "m"), "lsi_inc": ("b",)}
KEY_TYPES: dict[str, KeyType] = {"pk": "S", "sk": "N", "gk": "S", "gs": "N", "gn": "N", "ls": "S", "ln": "N"}
TABLE_KEYS: dict[str, tuple[str, str | None]] = {MAIN: ("pk", "sk"), BIN: ("pk", "sk"), HASH: ("pk", None)}


async def create_tables(client: dynamoxy.Client) -> None:
    indexes = []
    for index, (partition, sort, projection) in INDEXES.items():
        kind = "local" if index.startswith("lsi") else "global"
        indexes.append(
            IndexDefinition(
                name=index,
                kind=kind,
                partition_key=(partition, KEY_TYPES[partition]),
                sort_key=(sort, KEY_TYPES[sort]) if sort else None,
                projection=Projection(projection, INCLUDED.get(index, ())),
            )
        )
    await client.table(MAIN).create(partition_key=("pk", "S"), sort_key=("sk", "N"), indexes=indexes)
    await client.table(BIN).create(partition_key=("pk", "B"), sort_key=("sk", "S"))
    await client.table(HASH).create(partition_key=("pk", "S"))


# ---- values ----------------------------------------------------------------------------------

#: Numbers at DynamoDB's limits: 38 significant digits, exponents from -130 to +125, negative zero.
EDGE_NUMBERS = [
    Decimal("-0"),
    Decimal("0.0"),
    Decimal("0.1"),
    Decimal("-1.5E3"),
    Decimal("1E+125"),
    Decimal("-1E+125"),
    Decimal("9.9999999999999999999999999999999999999E+125"),
    Decimal("1E-130"),
    Decimal("-1E-130"),
    Decimal(99999999999999999999999999999999999999),
    Decimal(-99999999999999999999999999999999999999),
    Decimal("12345678901234567890.123456789012345678"),
    Decimal("0.00000000000000000000000000000000000001"),
]
numbers = st.one_of(st.integers(-3, 3), st.sampled_from(EDGE_NUMBERS))
strings = st.text(alphabet="abxy", max_size=3)
binaries = st.binary(max_size=2)
scalars = st.one_of(strings, numbers, binaries, st.booleans(), st.none())
sets = st.one_of(
    st.frozensets(strings, min_size=1, max_size=3),
    st.frozensets(st.integers(-3, 3), min_size=1, max_size=3),
    st.frozensets(binaries, min_size=1, max_size=2),
)
MAP_KEYS = ("x", "y", "a")
values = st.recursive(
    st.one_of(scalars, sets),
    lambda inner: st.one_of(
        st.lists(inner, max_size=3),
        st.dictionaries(st.sampled_from(MAP_KEYS), inner, max_size=3),
    ),
    max_leaves=5,
)


def nested(depth: int, leaf: Any = 1) -> Any:
    """A map ``depth`` levels deep (the map itself is level 1) ending in ``leaf``."""
    value: Any = leaf
    for _ in range(depth):
        value = {"x": value}
    return value


#: Attributes that are not keys.
ATTRIBUTES = ("a", "b", "c", "m", "l", "s")
PARTITIONS = ("p0", "p1", "p2")
SORTS = (0, 1, 2, 3)
#: Item sizes near the limits: 400 KB, and 200 KB for an item a local ALL index holds too.
BIG = (100, 204_700, 204_900, 399_000, 409_500, 409_700)


def rarely(draw: st.DrawFn, one_in: int = 20) -> bool:
    """True once in ``one_in`` draws, and False in the simplest example (what hypothesis shrinks to)."""
    return draw(st.integers(0, one_in - 1)) == one_in - 1


@st.composite
def key_values(draw: st.DrawFn, table: str) -> dict[str, Any]:
    if table == BIN:
        sort = "" if rarely(draw) else draw(st.sampled_from(["a", "b", "ab"]))
        return {"pk": draw(st.sampled_from([b"\x00", b"\x01", b"\xff"])), "sk": sort}
    key: dict[str, Any] = {"pk": draw(st.sampled_from(PARTITIONS))}
    if table == MAIN:
        key["sk"] = draw(st.sampled_from(SORTS))
    return key


@st.composite
def index_key_value(draw: st.DrawFn, name: str) -> Any:
    """Mostly a valid value of the index key; rarely an empty string or the wrong type."""
    if rarely(draw):
        return draw(st.sampled_from(["", b"\x01", True, 7, "s"]))
    if KEY_TYPES[name] == "S":
        return draw(st.sampled_from(["g0", "g1", "g2"]))
    return draw(st.sampled_from([0, 1, 2, Decimal("-0"), Decimal("1.5")]))


@st.composite
def items(draw: st.DrawFn, table: str) -> dict[str, Any]:
    item = draw(key_values(table))
    if table == MAIN:
        for name in ("gk", "gs", "gn", "ls", "ln"):
            if draw(st.integers(0, 2)):
                item[name] = draw(index_key_value(name))
    for name in draw(st.lists(st.sampled_from(ATTRIBUTES), max_size=3, unique=True)):
        item[name] = draw(values)
    if rarely(draw, 16):
        item["z"] = "x" * draw(st.sampled_from(BIG))
    if rarely(draw, 16):
        item["m"] = nested(draw(st.integers(29, 31)))
    return item


# ---- expressions -----------------------------------------------------------------------------


@dataclasses.dataclass
class Builder:
    """Collects the placeholders of one request's expressions."""

    names: dict[str, str] = dataclasses.field(default_factory=dict)
    values: dict[str, Any] = dataclasses.field(default_factory=dict)

    def name(self, name: str) -> str:
        for placeholder, known in self.names.items():
            if known == name:
                return placeholder
        placeholder = f"#n{len(self.names)}"
        self.names[placeholder] = name
        return placeholder

    def value(self, value: Any) -> str:
        placeholder = f":v{len(self.values)}"
        self.values[placeholder] = value
        return placeholder

    def path(self, path: Path) -> str:
        text = self.name(str(path[0]))
        for step in path[1:]:
            text += f"[{step}]" if isinstance(step, int) else f".{self.name(step)}"
        return text

    def arguments(self) -> dict[str, Any]:
        return {
            "expression_attribute_names": dict(self.names) or None,
            "expression_attribute_values": dict(self.values) or None,
        }


type Path = tuple[str | int, ...]
#: A node of an expression: rendered by a builder, so that placeholders are numbered per request.
type Node = Callable[[Builder], str]

ROOTS = ("a", "b", "c", "m", "l", "s", "pk", "sk", "gk", "gs", "z")


@st.composite
def paths(draw: st.DrawFn, roots: Sequence[str] = ROOTS) -> Path:
    root = draw(st.sampled_from(roots))
    steps = (
        draw(st.lists(st.one_of(st.sampled_from(MAP_KEYS), st.integers(0, 2)), max_size=2)) if rarely(draw, 3) else []
    )
    if root in KEY_TYPES and not rarely(draw):
        # A path into a key attribute is refused by DynamoDB (and read as missing by MiniStack).
        steps = []
    return (root, *steps)


def path_node(path: Path) -> Node:
    return lambda builder: builder.path(path)


def value_node(value: Any) -> Node:
    return lambda builder: builder.value(value)


operand_values = st.one_of(scalars, sets, values)


@st.composite
def operands(draw: st.DrawFn, side: str = "left") -> Node:
    """A comparison's operand: on the left mostly a path, on the right mostly a scalar value."""
    kinds = ["path", "path", "size", "value"] if side == "left" else ["value", "value", "value", "path", "size"]
    kind = draw(st.sampled_from(kinds))
    if kind == "path":
        return path_node(draw(paths()))
    if kind == "size":
        path = draw(paths())
        return lambda builder: f"size({builder.path(path)})"
    return value_node(draw(operand_values if rarely(draw, 4) else scalars))


TYPES = ("S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M", "X")


@st.composite
def conditions(draw: st.DrawFn, depth: int = 0) -> Node:
    kinds = ["compare", "between", "in", "exists", "not_exists", "type", "begins", "contains"]
    if depth < 2:
        kinds += ["and", "or", "not", "parens"]
    kind = draw(st.sampled_from(kinds))
    if kind == "compare":
        left, right = draw(operands()), draw(operands("right"))
        op = draw(st.sampled_from(["=", "<>", "<", "<=", ">", ">="]))
        return lambda b: f"{left(b)} {op} {right(b)}"
    if kind == "between":
        what, low, high = draw(operands()), draw(operands("right")), draw(operands("right"))
        return lambda b: f"{what(b)} BETWEEN {low(b)} AND {high(b)}"
    if kind == "in":
        what = draw(operands())
        choices = draw(st.lists(operands("right"), min_size=1, max_size=3))
        return lambda b: f"{what(b)} IN ({', '.join(choice(b) for choice in choices)})"
    if kind in ("exists", "not_exists"):
        path = draw(paths())
        function = "attribute_exists" if kind == "exists" else "attribute_not_exists"
        return lambda b: f"{function}({b.path(path)})"
    if kind == "type":
        path, type_ = draw(paths()), draw(st.sampled_from(TYPES))
        return lambda b: f"attribute_type({b.path(path)}, {b.value(type_)})"
    if kind in ("begins", "contains"):
        path = draw(paths())
        if rarely(draw, 4):
            operand = draw(st.one_of(value_node_strategy(), st.builds(path_node, paths())))
        else:
            operand = value_node(draw(strings if kind == "begins" else scalars))
        function = "begins_with" if kind == "begins" else "contains"
        return lambda b: f"{function}({b.path(path)}, {operand(b)})"
    if kind in ("and", "or"):
        left, right = draw(conditions(depth + 1)), draw(conditions(depth + 1))
        op = kind.upper()
        return lambda b: f"{left(b)} {op} {right(b)}"
    inner = draw(conditions(depth + 1))
    if kind == "not":
        return lambda b: f"NOT {inner(b)}"
    return lambda b: f"({inner(b)})"


def value_node_strategy() -> st.SearchStrategy[Node]:
    return st.builds(value_node, operand_values)


@st.composite
def set_operands(draw: st.DrawFn, depth: int = 0, of: str = "any") -> Node:
    """An operand of SET: mostly of the type its function takes (``of``: any, list or number)."""
    kinds = ["value", "value", "path", "if_not_exists"]
    if depth < 1 and of == "any":
        kinds += ["list_append", "plus", "minus"]
    kind = draw(st.sampled_from(kinds))
    if kind == "value":
        if of == "list" and not rarely(draw):
            return value_node(draw(st.lists(values, max_size=2)))
        if of == "number" and not rarely(draw):
            return value_node(draw(numbers))
        return draw(value_node_strategy())
    if kind == "path":
        return path_node(draw(paths()))
    if kind == "if_not_exists":
        path, default = draw(paths()), draw(set_operands(depth + 1, of))
        return lambda b: f"if_not_exists({b.path(path)}, {default(b)})"
    if kind == "list_append":
        left, right = draw(set_operands(depth + 1, "list")), draw(set_operands(depth + 1, "list"))
        return lambda b: f"list_append({left(b)}, {right(b)})"
    left, right = draw(set_operands(depth + 1, "number")), draw(set_operands(depth + 1, "number"))
    op = "+" if kind == "plus" else "-"
    return lambda b: f"{left(b)} {op} {right(b)}"


@st.composite
def updates(draw: st.DrawFn) -> Node:
    """An UpdateExpression of one to four actions in up to four clauses (repeated clauses included)."""
    actions: list[tuple[str, Node]] = []
    for _ in range(draw(st.integers(1, 4))):
        kind = draw(st.sampled_from(["SET", "SET", "REMOVE", "ADD", "DELETE"]))
        roots = ("a", "b", "c", "m", "l", "s", "gk", "gs", "ls", "z", "sk") if rarely(draw) else ATTRIBUTES
        path = draw(paths(roots)) if rarely(draw, 4) else (draw(st.sampled_from(roots)),)
        if kind == "SET":
            operand = draw(set_operands())
            actions.append((kind, lambda b, path=path, operand=operand: f"{b.path(path)} = {operand(b)}"))
        elif kind == "REMOVE":
            actions.append((kind, lambda b, path=path: b.path(path)))
        else:
            if rarely(draw):
                value = draw(scalars)
            elif kind == "ADD":
                value = draw(st.one_of(numbers, sets))
            else:
                value = draw(sets)
            actions.append((kind, lambda b, path=path, value=value: f"{b.path(path)} {b.value(value)}"))
    grouped = not rarely(draw)

    def render(b: Builder) -> str:
        if grouped:
            clauses: dict[str, list[str]] = {}
            for kind, action in actions:
                clauses.setdefault(kind, []).append(action(b))
            return " ".join(f"{kind} {', '.join(parts)}" for kind, parts in clauses.items())
        return " ".join(f"{kind} {action(b)}" for kind, action in actions)

    return render


# ---- operations ------------------------------------------------------------------------------

CAPACITY = st.sampled_from(["NONE", "TOTAL", "INDEXES"])


@dataclasses.dataclass
class Operation:
    """One DynamoDB request, rendered for a client (table names get the client's prefix)."""

    operation: str
    table: str | None
    params: Callable[[dynamoxy.Client], dict[str, Any]]
    #: The keys (table, key) it may write, read back after it.
    touches: list[tuple[str, dict[str, Any]]]
    text: str

    def __repr__(self) -> str:
        return self.text


def describe(operation: str, table: str | None, **fields: Any) -> str:
    shown = ", ".join(f"{key}={value!r}" for key, value in fields.items() if value is not None)
    return f"{operation}({table}: {shown})"


def drop_none(params: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in params.items() if value is not None}


@st.composite
def maybe_unused_value(draw: st.DrawFn) -> dict[str, Any]:
    """Rarely, a value placeholder no expression uses (DynamoDB refuses it)."""
    return {":unused": 1} if rarely(draw, 30) else {}


TABLES = st.sampled_from([MAIN, MAIN, MAIN, BIN, HASH])


@st.composite
def put_items(draw: st.DrawFn) -> Operation:
    table = draw(TABLES)
    item = draw(items(table))
    condition = draw(st.none() | conditions())
    return_values = draw(st.sampled_from(["NONE", "ALL_OLD"]))
    on_failure = draw(st.sampled_from(["NONE", "ALL_OLD"]))
    capacity = draw(CAPACITY)
    unused = draw(maybe_unused_value())
    builder = Builder()
    rendered = condition(builder) if condition else None
    names, values_ = builder.arguments().values()
    if unused:
        values_ = (values_ or {}) | unused

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(
            {
                "table_name": client.table_name(table),
                "item": item,
                "condition_expression": rendered,
                "expression_attribute_names": names,
                "expression_attribute_values": values_,
                "return_values": return_values,
                "return_values_on_condition_check_failure": on_failure,
                "return_consumed_capacity": capacity,
            }
        )

    key = {name: item[name] for name in TABLE_KEYS[table] if name}
    text = describe(
        "PutItem", table, item=short(item), condition=rendered, names=names, values=values_, rv=return_values
    )
    return Operation("PutItem", table, params, [(table, key)], text)


@st.composite
def update_items(draw: st.DrawFn) -> Operation:
    table = draw(TABLES)
    key = draw(key_values(table))
    update = draw(updates())
    condition = draw(st.none() | conditions())
    return_values = draw(st.sampled_from(["NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW"]))
    on_failure = draw(st.sampled_from(["NONE", "ALL_OLD"]))
    capacity = draw(CAPACITY)
    unused = draw(maybe_unused_value())
    builder = Builder()
    update_text = update(builder)
    condition_text = condition(builder) if condition else None
    names, values_ = builder.arguments().values()
    if unused:
        values_ = (values_ or {}) | unused

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(
            {
                "table_name": client.table_name(table),
                "key": key,
                "update_expression": update_text,
                "condition_expression": condition_text,
                "expression_attribute_names": names,
                "expression_attribute_values": values_,
                "return_values": return_values,
                "return_values_on_condition_check_failure": on_failure,
                "return_consumed_capacity": capacity,
            }
        )

    text = describe(
        "UpdateItem",
        table,
        key=key,
        update=update_text,
        condition=condition_text,
        names=names,
        values=values_,
        rv=return_values,
    )
    return Operation("UpdateItem", table, params, [(table, key)], text)


@st.composite
def deep_updates(draw: st.DrawFn) -> Operation:
    """An update that sets a map near the 32 levels DynamoDB allows inside another one."""
    key = draw(key_values(MAIN))
    depth = draw(st.integers(1, 4))
    leaf_depth = draw(st.integers(26, 31))
    path: Path = ("m", *(["x"] * depth))
    builder = Builder()
    update_text = f"SET {builder.path(path)} = {builder.value(nested(leaf_depth))}"
    names, values_ = builder.arguments().values()

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return {
            "table_name": client.table_name(MAIN),
            "key": key,
            "update_expression": update_text,
            "expression_attribute_names": names,
            "expression_attribute_values": values_,
        }

    text = describe("UpdateItem", MAIN, key=key, update=update_text, path_depth=depth, leaf_depth=leaf_depth)
    return Operation("UpdateItem", MAIN, params, [(MAIN, key)], text)


@st.composite
def delete_items(draw: st.DrawFn) -> Operation:
    table = draw(TABLES)
    key = draw(key_values(table))
    condition = draw(st.none() | conditions())
    return_values = draw(st.sampled_from(["NONE", "ALL_OLD"]))
    capacity = draw(CAPACITY)
    builder = Builder()
    rendered = condition(builder) if condition else None
    names, values_ = builder.arguments().values()

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(
            {
                "table_name": client.table_name(table),
                "key": key,
                "condition_expression": rendered,
                "expression_attribute_names": names,
                "expression_attribute_values": values_,
                "return_values": return_values,
                "return_values_on_condition_check_failure": "ALL_OLD",
                "return_consumed_capacity": capacity,
            }
        )

    text = describe("DeleteItem", table, key=key, condition=rendered, names=names, values=values_, rv=return_values)
    return Operation("DeleteItem", table, params, [(table, key)], text)


@st.composite
def projections(draw: st.DrawFn) -> list[Path]:
    """One to three paths, rarely two that overlap (which DynamoDB refuses)."""
    chosen = draw(st.lists(paths(), min_size=1, max_size=3))
    if rarely(draw):
        return chosen
    distinct: list[Path] = []
    for path in chosen:
        if not any(path[: len(other)] == other or other[: len(path)] == path for other in distinct):
            distinct.append(path)
    return distinct


@st.composite
def get_items(draw: st.DrawFn) -> Operation:
    table = draw(TABLES)
    key = draw(key_values(table))
    projection = draw(st.none() | projections())
    builder = Builder()
    rendered = ", ".join(builder.path(path) for path in projection) if projection else None
    names = builder.names or None

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(
            {
                "table_name": client.table_name(table),
                "key": key,
                "consistent_read": True,
                "projection_expression": rendered,
                "expression_attribute_names": names,
                "return_consumed_capacity": "TOTAL",
            }
        )

    return Operation(
        "GetItem", table, params, [], describe("GetItem", table, key=key, projection=rendered, names=names)
    )


SORT_OPS = ("=", "<", "<=", ">", ">=", "between", "begins_with", "<>")


@st.composite
def key_conditions(draw: st.DrawFn, table: str, index: str | None) -> Node:
    if index is None:
        partition, sort = TABLE_KEYS[table]
    else:
        partition, sort, _ = INDEXES[index]
    partition_value = draw(index_key_value(partition)) if partition != "pk" else draw(key_values(table))["pk"]
    sort_op = draw(st.none() | st.sampled_from(SORT_OPS)) if sort else None
    if sort is not None and sort_op is not None:
        if sort in KEY_TYPES and table == MAIN:
            sort_values = index_key_value(sort) if index else st.sampled_from([*SORTS, Decimal("-0"), "s"])
        else:
            sort_values = st.sampled_from(["", "a", "b", "ab"])
        first, second = draw(sort_values), draw(sort_values)
    else:
        first = second = None

    def render_condition(b: Builder) -> str:
        text = f"{b.name(partition)} = {b.value(partition_value)}"
        if sort is None or sort_op is None:
            return text
        name = b.name(sort)
        if sort_op == "between":
            return f"{text} AND {name} BETWEEN {b.value(first)} AND {b.value(second)}"
        if sort_op == "begins_with":
            return f"{text} AND begins_with({name}, {b.value(first)})"
        return f"{text} AND {name} {sort_op} {b.value(first)}"

    return render_condition


@st.composite
def reads(draw: st.DrawFn, operation: str) -> Operation:
    table = draw(TABLES)
    index = draw(st.none() | st.sampled_from(list(INDEXES))) if table == MAIN else None
    key_condition = draw(key_conditions(table, index)) if operation == "Query" else None
    filter_ = draw(st.none() | conditions())
    projection = draw(st.none() | projections())
    if rarely(draw):
        select = draw(st.sampled_from(["ALL_ATTRIBUTES", "ALL_PROJECTED_ATTRIBUTES", "COUNT", "SPECIFIC_ATTRIBUTES"]))
    elif projection:
        select = draw(st.sampled_from([None, "SPECIFIC_ATTRIBUTES"]))
    else:
        select = draw(st.sampled_from([None, "COUNT", "ALL_PROJECTED_ATTRIBUTES" if index else "ALL_ATTRIBUTES"]))
    limit = draw(st.none() | st.integers(1, 4))
    forward = draw(st.booleans())
    consistent = draw(st.booleans()) if index is None or index.startswith("lsi") else False
    capacity = draw(CAPACITY)
    builder = Builder()
    key_text = key_condition(builder) if key_condition else None
    filter_text = filter_(builder) if filter_ else None
    projection_text = ", ".join(builder.path(path) for path in projection) if projection else None
    names, values_ = builder.arguments().values()

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        params = {
            "table_name": client.table_name(table),
            "index_name": index,
            "filter_expression": filter_text,
            "projection_expression": projection_text,
            "expression_attribute_names": names,
            "expression_attribute_values": values_,
            "select": select,
            "limit": limit,
            "consistent_read": consistent,
            "return_consumed_capacity": capacity,
        }
        if operation == "Query":
            params["key_condition_expression"] = key_text
            params["scan_index_forward"] = forward
        return drop_none(params)

    text = describe(
        operation,
        table,
        index=index,
        key=key_text,
        filter=filter_text,
        projection=projection_text,
        names=names,
        values=values_,
        select=select,
        limit=limit,
        forward=forward if operation == "Query" else None,
    )
    return Operation(operation, table, params, [], text)


@st.composite
def batch_gets(draw: st.DrawFn) -> Operation:
    tables = draw(st.lists(st.sampled_from([MAIN, BIN, HASH]), min_size=1, max_size=2, unique=True))
    requests = {
        table: draw(st.lists(key_values(table), min_size=1, max_size=4, unique_by=None if rarely(draw) else repr))
        for table in tables
    }
    projection = draw(st.none() | projections())
    builder = Builder()
    rendered = ", ".join(builder.path(path) for path in projection) if projection else None

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return {
            "request_items": {
                client.table_name(table): drop_none(
                    {
                        "keys": keys,
                        "consistent_read": True,
                        "projection_expression": rendered,
                        "expression_attribute_names": builder.names or None,
                    }
                )
                for table, keys in requests.items()
            },
            "return_consumed_capacity": "TOTAL",
        }

    return Operation(
        "BatchGetItem", None, params, [], describe("BatchGetItem", None, keys=requests, projection=rendered)
    )


@st.composite
def batch_writes(draw: st.DrawFn) -> Operation:
    tables = draw(st.lists(st.sampled_from([MAIN, BIN, HASH]), min_size=1, max_size=2, unique=True))
    requests: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    touches: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    for table in tables:
        writes = []
        for _ in range(draw(st.integers(1, 4))):
            if draw(st.booleans()):
                item = draw(items(table))
                key = {name: item[name] for name in TABLE_KEYS[table] if name}
                write: tuple[str, dict[str, Any]] = ("put", item)
            else:
                key = draw(key_values(table))
                write = ("delete", key)
            if f"{table}{key!r}" in seen and not rarely(draw):
                continue
            seen.add(f"{table}{key!r}")
            writes.append(write)
            touches.append((table, key))
        requests[table] = writes

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return {
            "request_items": {client.table_name(table): writes for table, writes in requests.items()},
            "return_consumed_capacity": "TOTAL",
        }

    shown = {table: [(kind, short(item)) for kind, item in writes] for table, writes in requests.items()}
    return Operation("BatchWriteItem", None, params, touches, describe("BatchWriteItem", None, requests=shown))


@st.composite
def transact_gets(draw: st.DrawFn) -> Operation:
    gets = []
    seen: set[tuple[str, str]] = set()
    for _ in range(draw(st.integers(1, 3))):
        table = draw(TABLES)
        key = draw(key_values(table))
        if (table, repr(key)) in seen and not rarely(draw):
            continue
        seen.add((table, repr(key)))
        gets.append((table, key, draw(st.none() | projections())))

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        rendered = []
        for table, key, projection in gets:
            builder = Builder()
            text = ", ".join(builder.path(path) for path in projection) if projection else None
            rendered.append(
                drop_none(
                    {
                        "table_name": client.table_name(table),
                        "key": key,
                        "projection_expression": text,
                        "expression_attribute_names": builder.names or None,
                    }
                )
            )
        return {"transact_items": rendered, "return_consumed_capacity": "TOTAL"}

    return Operation("TransactGetItems", None, params, [], describe("TransactGetItems", None, gets=gets))


@st.composite
def transact_writes(draw: st.DrawFn) -> Operation:
    actions: list[dict[str, Any]] = []
    touches: list[tuple[str, dict[str, Any]]] = []
    seen: set[tuple[str, str]] = set()
    for _ in range(draw(st.integers(1, 3))):
        table = draw(TABLES)
        kind = draw(st.sampled_from(["put", "update", "delete", "condition_check"]))
        builder = Builder()
        action: dict[str, Any] = {"kind": kind, "table": table}
        if kind == "put":
            action["item"] = draw(items(table))
            key = {name: action["item"][name] for name in TABLE_KEYS[table] if name}
        else:
            key = action["key"] = draw(key_values(table))
        if (table, repr(key)) in seen and not rarely(draw):
            continue
        seen.add((table, repr(key)))
        if kind == "update":
            action["update_expression"] = draw(updates())(builder)
        condition = draw(conditions()) if kind == "condition_check" else draw(st.none() | conditions())
        if condition is not None:
            action["condition_expression"] = condition(builder)
        names, values_ = builder.arguments().values()
        action["expression_attribute_names"] = names
        action["expression_attribute_values"] = values_
        action["return_values_on_condition_check_failure"] = draw(st.sampled_from(["NONE", "ALL_OLD"]))
        actions.append(action)
        touches.append((table, key))

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        rendered = []
        for action in actions:
            fields = {key: value for key, value in action.items() if key != "table"}
            rendered.append(drop_none(fields | {"table_name": client.table_name(action["table"])}))
        return {"transact_items": rendered, "return_consumed_capacity": "TOTAL"}

    shown = [
        {key: short(value) if key == "item" else value for key, value in action.items() if value is not None}
        for action in actions
    ]
    return Operation("TransactWriteItems", None, params, touches, describe("TransactWriteItems", None, actions=shown))


operations = st.one_of(
    put_items(),
    put_items(),
    update_items(),
    update_items(),
    deep_updates(),
    delete_items(),
    get_items(),
    reads("Query"),
    reads("Query"),
    reads("Scan"),
    batch_gets(),
    batch_writes(),
    transact_gets(),
    transact_writes(),
)

WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "TransactWriteItems"})
METHODS = {
    "PutItem": "put_item",
    "UpdateItem": "update_item",
    "DeleteItem": "delete_item",
    "GetItem": "get_item",
    "Query": "query",
    "Scan": "scan",
    "BatchGetItem": "batch_get_item",
    "BatchWriteItem": "batch_write_item",
    "TransactGetItems": "transact_get_items",
    "TransactWriteItems": "transact_write_items",
}


def short(value: Any) -> Any:
    """``value`` with long strings and deep maps shortened, for notes."""
    if isinstance(value, str) and len(value) > 20:
        return f"<{len(value)} chars>"
    if isinstance(value, dict):
        depth, inner = 0, value
        while isinstance(inner, dict) and list(inner) == ["x"]:
            depth, inner = depth + 1, inner["x"]
        if depth > 5:
            return f"<map {depth} levels deep>"
        return {key: short(item) for key, item in value.items()}
    if isinstance(value, list):
        return [short(item) for item in value]
    return value


# ---- outcomes --------------------------------------------------------------------------------


NUMBERS = Context(prec=50, Emin=-200, Emax=200)


def canonical(value: Any) -> Any:
    """A hashable, order-insensitive form of a value, telling DynamoDB types apart."""
    if isinstance(value, bool):
        return ("BOOL", value)
    if value is None:
        return ("NULL",)
    if isinstance(value, (int, Decimal)):
        # At 50 digits: normalize() rounds to the context's precision (28 by default).
        return ("N", str(Decimal(value).normalize(NUMBERS)) if value else "0")
    if isinstance(value, str):
        return ("S", value)
    if isinstance(value, bytes):
        return ("B", value)
    if isinstance(value, (set, frozenset)):
        return ("SET", frozenset(canonical(element) for element in value))
    if isinstance(value, list):
        return ("L", tuple(canonical(element) for element in value))
    if isinstance(value, dict):
        return ("M", frozenset((key, canonical(element)) for key, element in value.items()))
    raise TypeError(f"unexpected value {value!r}")


def bag(item_list: Sequence[Mapping[str, Any]]) -> list[Any]:
    """Items as a sorted list of canonical forms (an order-insensitive comparison)."""
    return sorted((canonical(dict(item)) for item in item_list), key=repr)


@dataclasses.dataclass
class Outcome:
    """What one backend answered: the comparable output, or the error."""

    output: Any = None
    error: str | None = None
    code: str | None = None
    message: str | None = None
    reasons: list[str] | None = None

    def comparable(self) -> Any:
        if self.error is not None:
            return ("error", self.error, self.code, self.reasons)
        return ("ok", self.output)


def unprefixed(name: str, client: dynamoxy.Client) -> str:
    prefix = client.table_name("")
    return name.removeprefix(prefix)


def capacity(entry: Mapping[str, Any] | None, client: dynamoxy.Client) -> Any:
    if entry is None:
        return None
    # Only the units: DynamoDB's answers in docs/parity leave out ReadCapacityUnits and
    # WriteCapacityUnits, which the core reads as 0.
    table = entry.get("table")
    return {
        "table": unprefixed(entry["table_name"], client),
        "units": entry["capacity_units"],
        "table_units": table["capacity_units"] if table else None,
        "global": {
            name: units["capacity_units"] for name, units in (entry.get("global_secondary_indexes") or {}).items()
        },
        "local": {
            name: units["capacity_units"] for name, units in (entry.get("local_secondary_indexes") or {}).items()
        },
    }


async def perform(client: dynamoxy.Client, operation: Operation) -> Outcome:
    method = METHODS[operation.operation]
    params = operation.params(client)
    try:
        if operation.operation in ("Query", "Scan"):
            pages = []
            start = None
            for _ in range(30):
                output = await client.call(method, operation.operation, table=None, **params, exclusive_start_key=start)
                pages.append(output)
                start = output["last_evaluated_key"]
                if start is None:
                    break
            return Outcome(output=read_output(operation, pages, client))
        output = await client.call(method, operation.operation, table=None, **params)
    except dynamoxy.DynamoxyError as error:
        reasons = None
        message = str(error)
        if isinstance(error, dynamoxy.TransactionCanceledError):
            reasons = [code for code, *_ in error.reasons]
            message += "".join(f"\n  reason: {code}: {text}" for code, text, _ in error.reasons if code != "None")
        return Outcome(error=type(error).__name__, code=error.code, message=message, reasons=reasons)
    return Outcome(output=write_output(operation, output, client))


def read_output(operation: Operation, pages: list[Mapping[str, Any]], client: dynamoxy.Client) -> Any:
    """Every page of a query in order; a scan's (whose order is the backend's) as one bag."""
    if operation.operation == "Query":
        return [
            {
                "items": [canonical(item) for item in page["items"]],
                "count": page["count"],
                "scanned": page["scanned_count"],
                "last": canonical(page["last_evaluated_key"]) if page["last_evaluated_key"] else None,
                "capacity": capacity(page["consumed_capacity"], client),
            }
            for page in pages
        ]
    return {
        "items": bag([item for page in pages for item in page["items"]]),
        "count": sum(page["count"] for page in pages),
        "scanned": sum(page["scanned_count"] for page in pages),
        "pages": len(pages),
    }


def write_output(operation: Operation, output: Mapping[str, Any], client: dynamoxy.Client) -> Any:
    name = operation.operation
    if name in ("PutItem", "UpdateItem", "DeleteItem"):
        attributes = output["attributes"]
        return {
            "attributes": canonical(attributes) if attributes is not None else None,
            "capacity": capacity(output["consumed_capacity"], client),
        }
    if name == "GetItem":
        item = output["item"]
        return {
            "item": canonical(item) if item is not None else None,
            "capacity": capacity(output["consumed_capacity"], client),
        }
    if name == "BatchGetItem":
        return {
            "responses": {unprefixed(table, client): bag(found) for table, found in output["responses"].items()},
            "unprocessed": sorted(unprefixed(table, client) for table in output["unprocessed_keys"]),
            "capacity": sorted((capacity(entry, client) for entry in output["consumed_capacity"]), key=repr),
        }
    if name == "BatchWriteItem":
        return {
            "unprocessed": sorted(unprefixed(table, client) for table in output["unprocessed_items"]),
            "capacity": sorted((capacity(entry, client) for entry in output["consumed_capacity"]), key=repr),
        }
    if name == "TransactGetItems":
        return {
            "responses": [canonical(item) if item is not None else None for item in output["responses"]],
            "capacity": sorted((capacity(entry, client) for entry in output["consumed_capacity"]), key=repr),
        }
    if name == "TransactWriteItems":
        return {"capacity": sorted((capacity(entry, client) for entry in output["consumed_capacity"]), key=repr)}
    raise AssertionError(name)


def without_capacity(memory: Outcome, ministack: Outcome) -> bool:
    """Leaves consumed capacity out of the comparison where MiniStack returns none.

    DynamoDB returns it for every operation asked with ReturnConsumedCapacity (API reference);
    MiniStack leaves it out of TransactWriteItems, among others. Returns whether it did.
    """
    dropped = False
    if (
        isinstance(memory.output, dict)
        and isinstance(ministack.output, dict)
        and ministack.output.get("capacity") in (None, [])
        and memory.output.get("capacity") not in (None, [])
    ):
        memory.output["capacity"] = ministack.output["capacity"]
        dropped = True
    if isinstance(memory.output, list) and isinstance(ministack.output, list):
        for memory_page, ministack_page in zip(memory.output, ministack.output, strict=False):
            if ministack_page.get("capacity") is None and memory_page.get("capacity") is not None:
                memory_page["capacity"] = None
                dropped = True
    return dropped


# ---- MiniStack's differences -----------------------------------------------------------------


@dataclasses.dataclass
class Quirk:
    """What a quirk's case sees: the request (as sent to the in-memory backend), the items stored
    before it (in the in-memory backend, per table), and both answers."""

    operation: Operation
    request: dict[str, Any]
    before: dict[str, list[dict[str, Any]]]
    memory: Outcome
    ministack: Outcome
    #: MiniStack's items after the request, per table, where a case needs them (an item MiniStack
    #: stored that the in-memory backend refused as too large).
    after: dict[str, list[dict[str, Any]]] = dataclasses.field(default_factory=dict)

    def stored(self, table: str, key: Mapping[str, Any]) -> dict[str, Any] | None:
        """The item with ``key`` as stored before the request (in the in-memory backend)."""
        wanted = canonical(dict(key))
        for item in self.before[table]:
            if canonical({name: item.get(name) for name in key}) == wanted:
                return item
        return None

    def conditions(self) -> list[tuple[str, dict[str, str], list[dict[str, Any] | None]]]:
        """Every condition and filter expression of the request, with its names and the items it
        runs against: the stored item of a write's key (``None`` when there is none), every item
        of the table for a filter."""
        found: list[tuple[str, dict[str, str], list[dict[str, Any] | None]]] = []
        for part in [self.request, *self.request.get("transact_items", ())]:
            names = part.get("expression_attribute_names") or {}
            table = str(part.get("table_name"))
            if part.get("filter_expression"):
                found.append((part["filter_expression"], names, list(self.before.get(table, []))))
            if part.get("condition_expression"):
                key = part.get("key")
                if key is None:
                    key = {name: part["item"][name] for name in TABLE_KEYS[table] if name and name in part["item"]}
                found.append((part["condition_expression"], names, [self.stored(table, key)]))
        return found


MISSING = object()
PATH = r"#n\d+(?:\.#n\d+|\[\d+\])*"


def resolve(item: Mapping[str, Any] | None, path: str, names: Mapping[str, str]) -> Any:
    """The value at ``path`` (``#n0.#n1[2]``) of ``item``, or ``MISSING``."""
    value: Any = item if item is not None else MISSING
    for step in re.findall(r"#n\d+|\[\d+\]", path):
        if step.startswith("["):
            index = int(step[1:-1])
            value = value[index] if isinstance(value, list) and index < len(value) else MISSING
        else:
            value = value.get(names[step], MISSING) if isinstance(value, dict) else MISSING
    return value


def compares_missing(quirk: Quirk) -> bool:
    """A comparison of two paths that both name nothing in a stored item of the table held in MiniStack.

    MiniStack compares the two missing values as equal (``a = b`` holds, ``a <> b`` does not). The
    in-memory backend takes a comparison with a missing operand as false, but ``<>`` as true, as
    DynamoDB Local does.
    """
    operand = rf"(?:size\()?({PATH})\)?"
    patterns = [
        re.compile(rf"{operand} (?:=|<>|<=|>=|<|>) {operand}"),
        re.compile(rf"{operand} IN \(((?:{PATH}|:v\d+|size\({PATH}\))(?:, (?:{PATH}|:v\d+|size\({PATH}\)))*)\)"),
    ]
    for text, names, items in quirk.conditions():
        for pattern in patterns:
            for left, right in pattern.findall(text):
                others = re.findall(PATH, right)
                for item in items:
                    if resolve(item, left, names) is MISSING and any(
                        resolve(item, other, names) is MISSING for other in others
                    ):
                        return True
    return False


def adds_no_key_only_item(quirk: Quirk) -> bool:
    """An update of a missing item that leaves only its key: MiniStack adds no item, and returns none."""
    if quirk.memory.error or quirk.ministack.error:
        return False
    if quirk.operation.operation == "TransactWriteItems":
        # Its capacity counts the item MiniStack does not add.
        return any(
            action["kind"] == "update" and quirk.stored(str(action["table_name"]), action["key"]) is None
            for action in quirk.request["transact_items"]
        )
    if quirk.operation.operation != "UpdateItem":
        return False
    key = quirk.request["key"]
    return (
        quirk.stored(str(quirk.request["table_name"]), key) is None
        and quirk.memory.output["attributes"] in (canonical(key), None)
        and quirk.ministack.output["attributes"] is None
    )


def empty_projection_as_none(quirk: Quirk) -> bool:
    """A transactional read whose projection matched nothing of an item: MiniStack returns no item."""
    if quirk.operation.operation != "TransactGetItems" or quirk.memory.error or quirk.ministack.error:
        return False
    memory, ministack = quirk.memory.output["responses"], quirk.ministack.output["responses"]
    empty = canonical({})
    return len(memory) == len(ministack) and all(
        left == right or (left == empty and right is None) for left, right in zip(memory, ministack, strict=True)
    )


def refused_by_ministack(pattern: str) -> Case:
    """MiniStack refused the request with a message matching ``pattern``; the in-memory backend did not."""
    expression = re.compile(pattern)

    def matches(quirk: Quirk) -> bool:
        return (
            quirk.ministack.error is not None
            and expression.search(quirk.ministack.message or "") is not None
            and expression.search(quirk.memory.message or "") is None
        )

    return matches


def removes_under_missing_item(quirk: Quirk) -> bool:
    """REMOVE or DELETE of a nested path of an item that does not exist: MiniStack changes nothing
    (in a transaction that another action cancels, its reason for the update is None)."""
    if "document path provided in the update expression is invalid" not in (quirk.memory.message or ""):
        return False

    def missing(update: Mapping[str, Any]) -> bool:
        return update["kind"] == "update" and quirk.stored(str(update["table_name"]), update["key"]) is None

    if quirk.operation.operation == "UpdateItem":
        return (
            quirk.ministack.error is None
            and quirk.stored(str(quirk.request["table_name"]), quirk.request["key"]) is None
        )
    if quirk.operation.operation != "TransactWriteItems":
        return False
    actions = quirk.request["transact_items"]
    if quirk.ministack.error is None:
        return any(missing(action) for action in actions)
    memory, ministack = quirk.memory.reasons, quirk.ministack.reasons
    if memory is None or ministack is None or not len(memory) == len(ministack) == len(actions):
        return False
    return memory != ministack and all(
        mine == theirs or (mine == "ValidationError" and theirs == "None" and missing(action))
        for mine, theirs, action in zip(memory, ministack, actions, strict=True)
    )


def value_size(value: Any) -> int:
    """The bytes DynamoDB counts for a value (Developer Guide, "Item sizes and formats"; value/size.rs):
    a number 1 byte per two significant digits plus 1, lists and maps 3 bytes plus 1 per element."""
    if isinstance(value, str):
        return len(value.encode())
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    if isinstance(value, bool) or value is None:
        return 1
    if isinstance(value, (int, Decimal)):
        return -(-significant_digits(Decimal(value)) // 2) + 1
    if isinstance(value, (set, frozenset)):
        return sum(value_size(element) for element in value)
    if isinstance(value, list):
        return 3 + sum(1 + value_size(element) for element in value)
    if isinstance(value, dict):
        return 3 + sum(len(name.encode()) + 1 + value_size(element) for name, element in value.items())
    return 0


def significant_digits(number: Decimal) -> int:
    return max(1, len(number.normalize(NUMBERS).as_tuple().digits)) if number else 1


def item_size(item: Mapping[str, Any]) -> int:
    return sum(len(name.encode()) + value_size(value) for name, value in item.items())


def item_over_limit(table: str, item: Mapping[str, Any]) -> bool:
    """Whether ``item`` exceeds 400 KB counted with its local index entries, each the attributes
    it holds (docs/parity "Size limits", measured on DynamoDB: 204,800 bytes are the limit of an
    item an ``ALL`` local index holds, and a ``KEYS_ONLY`` entry adds its keys)."""
    size = item_size(item)
    if table == MAIN:
        for index, (_, sort, projection) in INDEXES.items():
            if not index.startswith("lsi") or sort is None or sort not in item:
                continue
            if projection == "ALL":
                size += item_size(item)
            else:
                held = {"pk", "sk", sort, *INCLUDED.get(index, ())}
                size += item_size({name: value for name, value in item.items() if name in held})
    return size > 409_600


SIZE_REFUSAL = r"Item size (to update )?has exceeded the maximum allowed size"


def too_large(quirk: Quirk) -> bool:
    """The in-memory backend refused an item over 400 KB, which MiniStack stored (or answered otherwise).

    Measured exactly: the items a request puts, and the items MiniStack holds after it at the keys
    the request wrote (what an update made of them).
    """
    if not re.search(SIZE_REFUSAL, quirk.memory.message or ""):
        return False
    parts = [quirk.request, *quirk.request.get("transact_items", ())]
    batch = quirk.request.get("request_items")
    if quirk.operation.operation == "BatchWriteItem" and batch:
        parts = [
            {"table_name": table, "item": item}
            for table, writes in batch.items()
            for kind, item in writes
            if kind == "put"
        ]
    if any("item" in part and item_over_limit(str(part.get("table_name")), part["item"]) for part in parts):
        return True
    for table, key in quirk.operation.touches:
        wanted = canonical(dict(key))
        for item in quirk.after.get(table, ()):
            if canonical({name: item.get(name) for name in key}) == wanted and item_over_limit(table, item):
                return True
    return False


def beyond_38_digits(quirk: Quirk) -> bool:
    """The in-memory backend refused arithmetic whose exact result needs more than 38 significant
    digits or lies outside 1E-130 to 1E+126, which MiniStack stored: checked over every sum and
    difference of the request's numbers and the stored item's."""
    if not re.search(r"more than 38 significant digits|Number overflow|Number underflow", quirk.memory.message or ""):
        return False
    exact = Context(prec=400, Emin=-999, Emax=999)
    numbers: list[Decimal] = []

    def collect(value: Any) -> None:
        if isinstance(value, (int, Decimal)) and not isinstance(value, bool):
            numbers.append(Decimal(value))
        elif isinstance(value, dict):
            for element in value.values():
                collect(element)
        elif isinstance(value, (list, set, frozenset)):
            for element in value:
                collect(element)

    for part in [quirk.request, *quirk.request.get("transact_items", ())]:
        collect(part.get("expression_attribute_values") or {})
        if "key" in part:
            # An update expression reads the key's attributes also of an item it creates.
            collect(part["key"])
            stored = quirk.stored(str(part.get("table_name")), part["key"]) or {}
            collect({name: value for name, value in stored.items() if name not in part["key"]})
    # Pairs of different occurrences only, since a lone number at the limit is no arithmetic past
    # it, unless an update names an operand twice (SET #n0 = #n0 + #n0).
    repeated = False
    for part in [quirk.request, *quirk.request.get("transact_items", ())]:
        operands = re.findall(r"[#:][\w.#\[\]]++(?!\s*=)", part.get("update_expression") or "")
        repeated = repeated or len(operands) != len(set(operands))
    for first, left in enumerate(numbers):
        for right in numbers[first if repeated else first + 1 :]:
            for result in (exact.add(left, right), exact.subtract(left, right), exact.subtract(right, left)):
                if not result:
                    continue
                digits = len(result.normalize(exact).as_tuple().digits)
                if digits > 38 or result.adjusted() >= 126 or result.adjusted() < -130:
                    return True
    return False


def refused_by_memory(pattern: str, *, or_other_problem: bool = False) -> Case:
    """The in-memory backend refused the request with a message matching ``pattern``; MiniStack took
    it, or with ``or_other_problem`` refused it with a ValidationException for another problem of
    the same request (one MiniStack does check, found where it does not look for this one)."""
    expression = re.compile(pattern)

    def matches(quirk: Quirk) -> bool:
        ministack_agrees = quirk.ministack.error is None or (
            or_other_problem and quirk.memory.code == quirk.ministack.code == "ValidationException"
        )
        return (
            quirk.memory.error is not None
            and ministack_agrees
            and expression.search(quirk.memory.message or "") is not None
        )

    return matches


def refused_with(pattern: str) -> Case:
    """The in-memory backend refused the request with a message matching ``pattern``; MiniStack otherwise."""
    expression = re.compile(pattern)

    def matches(quirk: Quirk) -> bool:
        return quirk.memory.error is not None and expression.search(quirk.memory.message or "") is not None

    return matches


def reasons_left_out(quirk: Quirk) -> bool:
    """A transaction cancelled with a ValidationError reason: MiniStack reports None for the other
    actions, the in-memory backend what they found (a failing condition), as DynamoDB Local does."""
    if quirk.operation.operation != "TransactWriteItems":
        return False
    memory, ministack = quirk.memory.reasons, quirk.ministack.reasons
    if memory is None or ministack is None or len(memory) != len(ministack) or "ValidationError" not in ministack:
        return False
    return all(mine == theirs or theirs == "None" for mine, theirs in zip(memory, ministack, strict=True))


def validation_placed_otherwise(quirk: Quirk) -> bool:
    """A transaction one backend refused as a whole with a ValidationError and the other cancelled
    with ValidationError reasons."""
    if quirk.operation.operation != "TransactWriteItems":
        return False
    sides = (quirk.memory, quirk.ministack)
    whole = [side for side in sides if side.error == "ValidationError"]
    # The reasons of the other actions (a failing condition) are what that side found besides.
    reasons = [side for side in sides if side.reasons is not None and "ValidationError" in side.reasons]
    return len(whole) == 1 and len(reasons) == 1 and whole[0] is not reasons[0]


def size_of_number(quirk: Quirk) -> bool:
    """A condition or filter with ``size(path)`` of a stored number: size() of a number has no
    value (Developer Guide: size takes a string, binary, set, list or map), so its comparison is
    false, as in DynamoDB Local; MiniStack gives a number a size."""
    for text, names, items in quirk.conditions():
        for path in re.findall(rf"size\(({PATH})\)", text):
            for item in items:
                value = resolve(item, path, names)
                if isinstance(value, (int, Decimal)) and not isinstance(value, bool):
                    return True
    return False


def binary_contains(quirk: Quirk) -> bool:
    """A condition or filter ``contains(path, :v)`` of a binary value in a stored binary that holds
    it: MiniStack finds it false (also b'\\x01' in b'\\x01\\x02'), DynamoDB Local true."""
    for part in [quirk.request, *quirk.request.get("transact_items", ())]:
        values = part.get("expression_attribute_values") or {}
        names = part.get("expression_attribute_names") or {}
        table = str(part.get("table_name"))
        for field, items in (("filter_expression", None), ("condition_expression", "key")):
            text = part.get(field) or ""
            for path, value in re.findall(rf"contains\(({PATH}), (:v\d+)\)", text):
                operand = values.get(value)
                if not isinstance(operand, bytes):
                    continue
                if items is None:
                    candidates = list(quirk.before.get(table, []))
                else:
                    key = part.get("key") or {
                        name: part["item"][name] for name in TABLE_KEYS[table] if name and name in part.get("item", {})
                    }
                    candidates = [quirk.stored(table, key)]
                for item in candidates:
                    stored = resolve(item, path, names)
                    if isinstance(stored, bytes) and operand in stored:
                        return True
    return False


def size_reported_first(quirk: Quirk) -> bool:
    """A request with two problems, a put over 400 KB and another the in-memory backend reports:
    MiniStack reports the size. Which DynamoDB reports first is open (#381)."""
    if not (quirk.memory.code == quirk.ministack.code == "ValidationException"):
        return False
    if quirk.memory.error == "ItemTooLargeError" or not re.search(SIZE_REFUSAL, quirk.ministack.message or ""):
        return False
    parts = [quirk.request, *quirk.request.get("transact_items", ())]
    batch = quirk.request.get("request_items")
    if quirk.operation.operation == "BatchWriteItem" and batch:
        parts = [
            {"table_name": t, "item": item} for t, writes in batch.items() for kind, item in writes if kind == "put"
        ]
    return any("item" in part and item_over_limit(str(part.get("table_name")), part["item"]) for part in parts)


INDEX_KEYS = {name for partition, sort, _ in INDEXES.values() for name in (partition, sort) if name} - {"pk"}


def index_key_checked_before_condition(quirk: Quirk) -> bool:
    """A transaction's update that sets an index key to an empty value or one of the wrong type,
    with a condition that fails: the in-memory backend cancels it with ConditionalCheckFailed, as
    DynamoDB Local does; MiniStack refuses the value first (as a whole, or as a ValidationError
    reason)."""
    if quirk.operation.operation != "TransactWriteItems" or quirk.memory.reasons is None:
        return False
    actions = quirk.request["transact_items"]
    whole = quirk.ministack.error == "ValidationError" and "secondary index key" in (quirk.ministack.message or "")
    theirs = quirk.ministack.reasons
    if not whole and (theirs is None or len(theirs) != len(actions)):
        return False
    found = False
    for number, (action, mine) in enumerate(zip(actions, quirk.memory.reasons, strict=False)):
        other = None if whole or theirs is None else theirs[number]
        if mine == other or (whole and mine == "None"):
            continue
        names = action.get("expression_attribute_names") or {}
        values = action.get("expression_attribute_values") or {}
        invalid = any(
            names.get(name) in INDEX_KEYS
            and value in values
            and (values[value] in ("", b"") or not matches_key_type(values[value], KEY_TYPES[names[name]]))
            for name, value in assigned_values(action.get("update_expression") or "")
        )
        if not (action["kind"] == "update" and action.get("condition_expression") and invalid):
            # Beside a whole refusal, another action whose own condition fails.
            if whole and mine == "ConditionalCheckFailed":
                continue
            return False
        if mine != "ConditionalCheckFailed" or other not in (None, "ValidationError"):
            return False
        found = True
    return found


def assigned_values(update: str) -> list[tuple[str, str]]:
    """(name placeholder, value placeholder) of each value a SET action may assign to a top-level
    attribute: ``SET #n0 = if_not_exists(#n1, :v0)`` gives ``("#n0", ":v0")``."""
    found = []
    for clause in re.split(r"\b(?=SET |REMOVE |ADD |DELETE )", update):
        if not clause.startswith("SET "):
            continue
        for target, value in re.findall(r"(#n\d+)\s*=\s*(.*?)(?=,\s*#n\d+(?:\.#n\d+|\[\d+\])*\s*=|$)", clause[4:]):
            found += [(target, placeholder) for placeholder in re.findall(r":v\d+", value)]
    return found


def matches_key_type(value: Any, kind: KeyType) -> bool:
    if kind == "S":
        return isinstance(value, str)
    if kind == "B":
        return isinstance(value, bytes)
    return isinstance(value, (int, Decimal)) and not isinstance(value, bool)


#: Where MiniStack 1.6 answers otherwise than DynamoDB: (what MiniStack does, what shows that
#: DynamoDB answers as the in-memory backend, the case). The first that matches names the
#: difference; docs/parity/README.md lists them. "DynamoDB Local" is LocalStack 2026.3.0's, AWS's
#: own emulator, which answered each such case as the in-memory backend does; round 6 of
#: scripts/probe_dynamodb.sh asks DynamoDB itself where nothing else settles a case.
type Case = Callable[[Quirk], bool]
QUIRKS: list[tuple[str, str, Case]] = [
    (
        "accepts an empty string or binary as a key value",
        "Developer Guide, Supported data types: key attributes cannot be empty",
        refused_by_memory(r"key attribute cannot contain an empty (string|binary) value", or_other_problem=True),
    ),
    (
        "takes values of the wrong type for an expression's operators and functions",
        "API reference, UpdateItem (ADD and DELETE take a number or a set, list_append lists, + and - numbers), "
        "docs/parity 'Expression limits', and DynamoDB Local: DynamoDB refuses them in the request",
        refused_with(r"Incorrect operand type for operator or function"),
    ),
    (
        "accepts a projection naming a path twice or a path inside another (or fails with InternalError)",
        "Developer Guide, Projection expressions: DynamoDB refuses overlapping document paths; DynamoDB Local",
        refused_with(r"Invalid ProjectionExpression: Two document paths"),
    ),
    (
        "accepts a clause given twice in an update expression, or two actions on overlapping paths",
        "Developer Guide, Update expressions: each clause once, no overlapping document paths; DynamoDB Local",
        refused_with(r"Invalid UpdateExpression: (The \"\w+\" section can only be used once|Two document paths)"),
    ),
    (
        "runs a query filter on a key attribute",
        "API reference, Query: a filter expression cannot contain partition key or sort key attributes",
        refused_by_memory(r"Filter Expression can only contain non-primary key attributes"),
    ),
    (
        "runs '<>' in a key condition",
        "Developer Guide, Key condition expressions for query: '<>' is not among the comparators",
        refused_by_memory(r"Unsupported operator in KeyConditionExpression: <>|KeyConditionExpression.*<>"),
    ),
    (
        "takes items over 400 KB, counted with their local index entries",
        "docs/parity 'Size limits' (#93): DynamoDB refuses them, measured to the byte",
        too_large,
    ),
    (
        "adds no item for an update of a missing item that leaves only its key",
        "API reference, UpdateItem: it 'adds a new item to the table if it does not already exist'; DynamoDB Local",
        adds_no_key_only_item,
    ),
    (
        "stores the result of arithmetic beyond 38 significant digits or DynamoDB's range",
        "Developer Guide, Supported data types (Number): up to 38 digits of precision, exceeding them is an exception",
        beyond_38_digits,
    ),
    (
        "takes an unknown type name in attribute_type",
        "Developer Guide, Condition expressions: attribute_type takes S, SS, N, NS, B, BS, BOOL, NULL, L or M",
        refused_with(r"Invalid attribute type name found"),
    ),
    (
        "takes a key condition value of another type than the key attribute's",
        "API reference, Query: key condition values must match the key schema's types",
        refused_with(r"Condition parameter type does not match schema type"),
    ),
    (
        "takes a condition whose first operand its other operands name again (a = a, contains(a, a))",
        "DynamoDB Local for every comparator and function; dynoxide-rs captured DynamoDB's for contains",
        refused_with(r"The first operand must be distinct from the remaining operands"),
    ),
    (
        "reads a path into a key attribute (pk.x, gk[0]) as missing",
        "DynamoDB Local: 'Key attributes must be scalars' in projections, conditions, filters and updates",
        refused_with(r"Key attributes must be scalars"),
    ),
    (
        "takes REMOVE or DELETE of a nested path of an item that does not exist",
        "DynamoDB Local refuses it as an invalid document path, as MiniStack does for an item that exists",
        removes_under_missing_item,
    ),
    (
        "takes BETWEEN with bounds in the wrong order",
        "Developer Guide, Comparison operator reference: BETWEEN requires the upper bound >= the lower bound; "
        "DynamoDB refuses it in the request",
        refused_with(r"The BETWEEN operator requires upper bound to be greater than or equal to lower bound"),
    ),
    (
        "returns no item from TransactGetItems for an item its projection matches nothing of",
        "DynamoDB Local returns an empty item, as GetItem and BatchGetItem do on every backend",
        empty_projection_as_none,
    ),
    (
        "refuses a function of an item's attribute of another type than its operand",
        "Developer Guide, Comparison operator and function reference: a function of an attribute of another "
        "type is false (DynamoDB refuses only values of the wrong type, in the request)",
        refused_by_ministack(r"Incorrect operand type for operator or function"),
    ),
    (
        "refuses an update of a key attribute only after its condition held",
        "open: dynoxide-rs refuses it first, as the in-memory backend does, but DynamoDB Local checks the "
        "condition first; round 6 of scripts/probe_dynamodb.sh",
        refused_with(r"Cannot update attribute \w+\. This attribute is part of the key"),
    ),
    (
        "reports None for a transaction's other actions once one fails validation",
        "DynamoDB Local reports each action's reason ([ValidationError, ConditionalCheckFailed]), as the in-memory "
        "backend does; API reference, TransactWriteItems: CancellationReasons holds one reason per action",
        reasons_left_out,
    ),
    (
        "places a transaction's validation error otherwise: as a whole, or as a ValidationError reason",
        "open: DynamoDB Local cancels a put of an index key of the wrong type with a reason, but refuses an update "
        "of an index key to '' or of a path it cannot follow as a whole; round 6 of scripts/probe_dynamodb.sh",
        validation_placed_otherwise,
    ),
    (
        "gives a number a size() (size(n) >= 0 is true for a number n)",
        "Developer Guide, Condition and filter expressions: size() takes a string, binary, set, list or map; "
        "DynamoDB Local finds such a comparison false, as the in-memory backend does",
        size_of_number,
    ),
    (
        "finds no binary value contains() another (contains(b'\\x01\\x02', b'\\x01') is false)",
        "API reference, Condition expressions: contains(path, operand) is true where a binary path holds the "
        "operand; DynamoDB Local finds it true, as the in-memory backend does",
        binary_contains,
    ),
    (
        "reports a put over 400 KB before the request's other problem",
        "open (#381): which of several problems of a request DynamoDB reports first; DynamoDB Local reports the "
        "size too, as it cancels an index key's type mismatch alone with a reason (the first open question)",
        size_reported_first,
    ),
    (
        "refuses a transaction's update of an index key to '' or another type before the update's condition fails",
        "DynamoDB Local cancels it with ConditionalCheckFailed when the condition fails, as the in-memory backend "
        "does (and with the index key's refusal only when it holds)",
        index_key_checked_before_condition,
    ),
    (
        "compares two missing attributes as equal (a = b holds, a <> b does not)",
        "DynamoDB Local: a comparison with a missing operand is false, but '<>' true",
        compares_missing,
    ),
]


def ministack_quirk(quirk: Quirk) -> str | None:
    """The documented reason MiniStack answers otherwise than DynamoDB here, or ``None``.

    Each case cites what shows the in-memory backend is right; docs/parity/README.md lists them.
    """
    for what, _source, matches in QUIRKS:
        if matches(quirk):
            return what
    return None


def ministack_store_quirk(quirk: Quirk, table: str, key: Mapping[str, Any], memory: Any, ministack: Any) -> str | None:
    """The documented reason MiniStack stores the item at ``key`` of ``table`` (its full name)
    otherwise after the step ``quirk`` holds, or ``None``."""
    updates = [quirk.request] if quirk.operation.operation == "UpdateItem" else []
    if quirk.operation.operation == "TransactWriteItems":
        updates = [action for action in quirk.request["transact_items"] if action["kind"] == "update"]
    updated = any(
        update["table_name"] == table and canonical(dict(update["key"])) == canonical(dict(key)) for update in updates
    )
    if updated and quirk.stored(table, key) is None and memory == canonical(dict(key)) and ministack is None:
        # API reference, UpdateItem: "Edits an existing item's attributes, or adds a new item to the
        # table if it does not already exist": also when the update only removes attributes.
        return "adds no item for an update of a missing item that leaves only its key"
    return None


# ---- the test --------------------------------------------------------------------------------


@dataclasses.dataclass
class Backends:
    runner: asyncio.Runner
    memory: dynamoxy.Client
    ministack: dynamoxy.Client
    endpoint: str

    async def clear(self) -> None:
        """Empties both backends' tables; MiniStack's are made anew when it stores items it cannot delete."""
        testing.clear(self.memory)
        await clear_ministack(self.ministack)
        if any((await raw_items(self.ministack)).values()):
            # MiniStack takes some keys of the wrong type (an update of a key attribute), which it
            # then refuses in deletes.
            await drop_ministack(self.ministack)
            self.ministack = await fresh_ministack(self.endpoint)


async def all_items(client: dynamoxy.Client) -> dict[str, list[Any]]:
    """Every item of every table, and every entry of every index."""
    stored: dict[str, list[Any]] = {}
    targets: list[tuple[str, str | None]] = [(MAIN, None), (BIN, None), (HASH, None)]
    targets += [(MAIN, index) for index in INDEXES]
    for table, index in targets:
        found: list[dict[str, Any]] = []
        start = None
        while True:
            output = await client.call(
                "scan",
                "Scan",
                **drop_none(
                    {
                        "table_name": client.table_name(table),
                        "index_name": index,
                        "consistent_read": index is None,
                        "exclusive_start_key": start,
                    }
                ),
            )
            found.extend(output["items"])
            start = output["last_evaluated_key"]
            if start is None:
                break
        stored[f"{table}/{index}" if index else table] = bag(found)
    return stored


async def raw_items(client: dynamoxy.Client) -> dict[str, list[dict[str, Any]]]:
    """Every item of every table, as stored."""
    stored: dict[str, list[dict[str, Any]]] = {}
    for table in TABLE_KEYS:
        stored[table] = []
        start = None
        while True:
            output = await client.call(
                "scan",
                "Scan",
                **drop_none(
                    {"table_name": client.table_name(table), "consistent_read": True, "exclusive_start_key": start}
                ),
            )
            stored[table] += output["items"]
            start = output["last_evaluated_key"]
            if start is None:
                break
    return stored


async def clear_ministack(client: dynamoxy.Client) -> None:
    for table, (partition, sort) in TABLE_KEYS.items():
        start = None
        keys: list[dict[str, Any]] = []
        while True:
            output = await client.call(
                "scan", "Scan", **drop_none({"table_name": client.table_name(table), "exclusive_start_key": start})
            )
            # MiniStack keeps items whose key an update removed (refused by DynamoDB): left for
            # Backends.clear() to notice.
            keys += [
                {name: item[name] for name in (partition, sort) if name}
                for item in output["items"]
                if all(name in item for name in (partition, sort) if name)
            ]
            start = output["last_evaluated_key"]
            if start is None:
                break
        if keys:
            await client.call(
                "batch_write", "BatchWriteItem", requests=[(client.table_name(table), "delete", key) for key in keys]
            )


async def get(client: dynamoxy.Client, table: str, key: Mapping[str, Any]) -> Any:
    try:
        output = await client.call(
            "get_item", "GetItem", table_name=client.table_name(table), key=dict(key), consistent_read=True
        )
    except dynamoxy.ValidationError as error:
        return ("invalid key", type(error).__name__)
    return canonical(output["item"]) if output["item"] is not None else None


async def run_example(backends: Backends, steps: list[Operation]) -> None:
    await backends.clear()
    for number, operation in enumerate(steps):
        before = await raw_items(backends.memory)
        memory = await perform(backends.memory, operation)
        ministack = await perform(backends.ministack, operation)
        if without_capacity(memory, ministack):
            event(f"MiniStack returns no consumed capacity of {operation.operation}")
        note(f"step {number}: {operation!r}\n  memory:    {memory}\n  ministack: {ministack}")
        event(f"{operation.operation}: {memory.error or 'ok'}")
        step = Quirk(operation, operation.params(backends.memory), before, memory, ministack)
        if memory.comparable() != ministack.comparable() and re.search(SIZE_REFUSAL, memory.message or ""):
            step.after = await raw_items(backends.ministack)
        if memory.comparable() != ministack.comparable():
            quirk = ministack_quirk(step)
            if quirk is not None:
                event(f"MiniStack {quirk}")
                if operation.operation in WRITES:
                    # MiniStack's table no longer follows DynamoDB's.
                    return
                continue
            raise AssertionError(
                f"the backends answer step {number} differently:\n{operation!r}\n"
                f"memory:    {memory.comparable()!r} {memory.message or ''}\n"
                f"ministack: {ministack.comparable()!r} {ministack.message or ''}"
            )
        for table, key in operation.touches:
            stored_memory = await get(backends.memory, table, key)
            stored_ministack = await get(backends.ministack, table, key)
            if stored_memory != stored_ministack and (
                quirk := ministack_store_quirk(
                    step, backends.memory.table_name(table), key, stored_memory, stored_ministack
                )
            ):
                event(f"MiniStack {quirk}")
                return
            assert stored_memory == stored_ministack, (
                f"after step {number} the backends store {key} of {table} differently:\n"
                f"memory:    {stored_memory!r}\nministack: {stored_ministack!r}"
            )
    stored_memory = await all_items(backends.memory)
    stored_ministack = await all_items(backends.ministack)
    for target in stored_memory:
        assert stored_memory[target] == stored_ministack[target], (
            f"after the example the backends store {target} differently:\n"
            f"memory:    {stored_memory[target]!r}\nministack: {stored_ministack[target]!r}"
        )


async def fresh_ministack(endpoint: str) -> dynamoxy.Client:
    client = emulator_client(endpoint, table_prefix=f"{unique_name('dx')}-")
    await create_tables(client)
    return client


async def drop_ministack(client: dynamoxy.Client) -> None:
    for table in TABLE_KEYS:
        await client.table(table).delete_table(wait=False, missing_ok=True)
    await client.close()


@pytest.fixture
def backends(emulator_endpoint: str, emulator_kind: str) -> Any:
    if emulator_kind != "ministack":
        pytest.skip("QUIRKS lists MiniStack's differences from DynamoDB, not those of another emulator")
    with asyncio.Runner() as runner:
        memory = testing.memory_client()
        runner.run(create_tables(memory))
        backends = Backends(runner, memory, runner.run(fresh_ministack(emulator_endpoint)), emulator_endpoint)
        try:
            yield backends
        finally:
            runner.run(drop_ministack(backends.ministack))
            runner.run(memory.close())


def fixed(operation: str, table: str | None, touches: list[tuple[str, dict[str, Any]]], **params: Any) -> Operation:
    """A request of an explicit example; ``table_name`` (and each transaction item's ``table``)
    names the table as in ``TABLE_KEYS``, given the client's prefix when it runs."""

    def render(client: dynamoxy.Client) -> dict[str, Any]:
        rendered = dict(params)
        if table is not None:
            rendered["table_name"] = client.table_name(table)
        if "transact_items" in params:
            rendered["transact_items"] = [
                {key: value for key, value in item.items() if key != "table"}
                | {"table_name": client.table_name(item["table"])}
                for item in params["transact_items"]
            ]
        return rendered

    return Operation(operation, table, render, touches, describe(operation, table, **params))


#: Examples that failed CI runs once (each a MiniStack difference the quirks missed at first).
EXAMPLES_FOUND = [
    # A transaction updating an index key to "" with a failing condition: MiniStack refuses it as a
    # whole, the in-memory backend cancels it with ConditionalCheckFailed, as DynamoDB Local does.
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "condition_expression": "#n1 = :v1",
                    "expression_attribute_names": {"#n0": "gk", "#n1": "a"},
                    "expression_attribute_values": {":v0": "", ":v1": ""},
                    "return_values_on_condition_check_failure": "NONE",
                }
            ],
            return_consumed_capacity="TOTAL",
        )
    ],
    # 1E+125 + sk (of the key, also for an item the update creates) needs 126 significant digits.
    [
        fixed(
            "UpdateItem",
            MAIN,
            [(MAIN, {"pk": "p0", "sk": 1})],
            key={"pk": "p0", "sk": 1},
            update_expression="SET #n0 = :v0 + #n1",
            expression_attribute_names={"#n0": "a", "#n1": "sk"},
            expression_attribute_values={":v0": Decimal("1E+125")},
            return_values="NONE",
        )
    ],
    # contains() of a binary value in a binary key (found by a long run).
    [
        fixed("PutItem", BIN, [(BIN, {"pk": b"\x01", "sk": "a"})], item={"pk": b"\x01", "sk": "a"}),
        fixed(
            "DeleteItem",
            BIN,
            [(BIN, {"pk": b"\x01", "sk": "a"})],
            key={"pk": b"\x01", "sk": "a"},
            condition_expression="contains(#n0, :v0)",
            expression_attribute_names={"#n0": "pk"},
            expression_attribute_values={":v0": b""},
        ),
    ],
    # The same with a value of the wrong type: MiniStack cancels it with a ValidationError reason.
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "condition_expression": "#n1 = :v1",
                    "expression_attribute_names": {"#n0": "gk", "#n1": "a"},
                    "expression_attribute_values": {":v0": 0, ":v1": ""},
                }
            ],
        )
    ],
    # The same beside a put that succeeds (from review): MiniStack still refuses it as a whole.
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0}), (MAIN, {"pk": "p0", "sk": 1})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "condition_expression": "#n1 = :v1",
                    "expression_attribute_names": {"#n0": "gk", "#n1": "a"},
                    "expression_attribute_values": {":v0": "", ":v1": ""},
                },
                {"kind": "put", "table": MAIN, "item": {"pk": "p0", "sk": 1}},
            ],
        )
    ],
    # The same beside a put whose own condition fails (from review).
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 1}), (MAIN, {"pk": "p0", "sk": 0})],
            transact_items=[
                {
                    "kind": "put",
                    "table": MAIN,
                    "item": {"pk": "p0", "sk": 1},
                    "condition_expression": "#n0 = :v0",
                    "expression_attribute_names": {"#n0": "a"},
                    "expression_attribute_values": {":v0": ""},
                },
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "condition_expression": "#n1 = :v1",
                    "expression_attribute_names": {"#n0": "gk", "#n1": "a"},
                    "expression_attribute_values": {":v0": "", ":v1": ""},
                },
            ],
        )
    ],
    # The same through if_not_exists() (found by a long run).
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = if_not_exists(#n1, :v0)",
                    "condition_expression": "#n1 = :v1",
                    "expression_attribute_names": {"#n0": "gk", "#n1": "a"},
                    "expression_attribute_values": {":v0": "", ":v1": ""},
                }
            ],
        )
    ],
    # An update of an index key to "" beside a put whose condition fails (found by a long run).
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0}), (MAIN, {"pk": "p0", "sk": 1})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "expression_attribute_names": {"#n0": "gk"},
                    "expression_attribute_values": {":v0": ""},
                },
                {
                    "kind": "put",
                    "table": MAIN,
                    "item": {"pk": "p0", "sk": 1},
                    "condition_expression": "#n0 = :v0",
                    "expression_attribute_names": {"#n0": "a"},
                    "expression_attribute_values": {":v0": ""},
                },
            ],
        )
    ],
    # An update of an index key to a number beside a put whose condition fails (found by a long run).
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0}), (MAIN, {"pk": "p0", "sk": 1})],
            transact_items=[
                {
                    "kind": "update",
                    "table": MAIN,
                    "key": {"pk": "p0", "sk": 0},
                    "update_expression": "SET #n0 = :v0",
                    "expression_attribute_names": {"#n0": "gk"},
                    "expression_attribute_values": {":v0": 1},
                },
                {
                    "kind": "put",
                    "table": MAIN,
                    "item": {"pk": "p0", "sk": 1},
                    "condition_expression": "#n0 = :v0",
                    "expression_attribute_names": {"#n0": "a"},
                    "expression_attribute_values": {":v0": ""},
                },
            ],
        )
    ],
    # size() of a number in a filter (found by a long run).
    [
        fixed("PutItem", MAIN, [(MAIN, {"pk": "p0", "sk": 0})], item={"pk": "p0", "sk": 0, "b": "a"}),
        fixed(
            "Scan",
            MAIN,
            [],
            filter_expression="size(#n0) > size(#n1)",
            expression_attribute_names={"#n0": "b", "#n1": "sk"},
        ),
    ],
    # An index key of the wrong type and a put over 400 KB in one transaction (found by a long run).
    [
        fixed(
            "TransactWriteItems",
            None,
            [(MAIN, {"pk": "p0", "sk": 0}), (BIN, {"pk": b"\x00", "sk": "a"})],
            transact_items=[
                {"kind": "put", "table": MAIN, "item": {"pk": "p0", "sk": 0, "gs": ""}},
                {"kind": "put", "table": BIN, "item": {"pk": b"\x00", "sk": "a", "z": "z" * 409_700}},
            ],
        )
    ],
    # 409,552 bytes, and 50 more of its entry in the INCLUDE local index: over 409,600.
    [
        fixed(
            "PutItem",
            MAIN,
            [(MAIN, {"pk": "p0", "sk": 0})],
            item={
                "pk": "p0",
                "sk": 0,
                "ln": 0,
                "a": "",
                "b": [{"x": "aa", "y": 0, "a": Decimal("9.9999999999999999999999999999999999999E+125")}],
                "z": "z" * 409_500,
            },
            return_values="NONE",
        )
    ],
]


def with_examples[T](test: T) -> T:
    for steps in EXAMPLES_FOUND:
        test = example(steps=steps)(test)  # type: ignore[assignment]
    return test


@settings(
    max_examples=settings().max_examples if LONG else EXAMPLES,
    # The normal suite runs the same examples each time, so that it cannot fail a pull request at
    # random; the weekly long run explores (and its failures become EXAMPLES_FOUND).
    derandomize=not LONG,
    database=None if not LONG else settings().database,
    deadline=None,
    suppress_health_check=[
        # The fixture's clients and tables serve every example: each starts by emptying them.
        HealthCheck.function_scoped_fixture,
        HealthCheck.too_slow,
        HealthCheck.data_too_large,
        HealthCheck.large_base_example,
    ],
)
@with_examples
@given(steps=st.lists(operations, min_size=2, max_size=10))
def test_backends_agree(backends: Backends, steps: list[Operation]) -> None:
    """Every operation of a generated sequence answers the same on the in-memory backend and MiniStack."""
    backends.runner.run(run_example(backends, steps))
