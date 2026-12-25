"""Differential fuzzing of PartiQL: the in-memory backend against MiniStack, statement by statement.

The harness is that of ``test_backend_differential.py``: generated sequences of requests run on both backends, and
every answer and the stored items must agree. Here they are ``ExecuteStatement`` (``SELECT``, ``INSERT``, ``UPDATE``,
``DELETE``), ``BatchExecuteStatement`` and ``ExecuteTransaction``, with values as parameters and as literals, indexes,
``ORDER BY``, ``RETURNING``, pages, nested paths and mistakes, among plain writes that give them items to find.
"""

from __future__ import annotations

import dataclasses
import re
import uuid
from collections.abc import Callable, Sequence
from decimal import Decimal
from typing import Any

from hypothesis import HealthCheck, event, given, note, settings
from hypothesis import strategies as st

import dynamoxy
from tests.integration import test_backend_differential as differential
from tests.integration.test_backend_differential import (
    ATTRIBUTES,
    CAPACITY,
    EXAMPLES,
    INDEXES,
    LONG,
    MAIN,
    SORTS,
    TABLE_KEYS,
    TABLES,
    Backends,
    Builder,
    Node,
    Operation,
    Outcome,
    Path,
    bag,
    canonical,
    capacity,
    conditions,
    delete_items,
    drop_none,
    failure,
    get,
    index_key_value,
    items,
    key_values,
    numbers,
    paths,
    perform,
    put_items,
    rarely,
    raw_items,
    sets,
    unprefixed,
    values,
)

backends = differential.backends

# ---- statements ------------------------------------------------------------------------------


def literal(value: Any) -> str | None:
    """``value`` as a PartiQL literal, or ``None`` when it has none (binary values)."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, Decimal)):
        return str(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, dict):
        members = [(literal(name), literal(member)) for name, member in value.items()]
        return None if any(text is None for _, text in members) else f"{{{', '.join(f'{n}: {t}' for n, t in members)}}}"
    if isinstance(value, (list, set, frozenset)):
        texts = [literal(element) for element in (value if isinstance(value, list) else sorted(value, key=repr))]
        if any(text is None for text in texts):
            return None
        joined = ", ".join(str(text) for text in texts)
        return f"[{joined}]" if isinstance(value, list) else f"<<{joined}>>"
    return None


@dataclasses.dataclass
class Text(Builder):
    """Renders the nodes of expressions as PartiQL: names as they are, values as ``?`` or literals."""

    #: Whether the next value is a literal (as far as it has one) and the next name quoted, in turn.
    literals: Sequence[bool] = (False,)
    quotes: Sequence[bool] = (True,)
    parameters: list[Any] = dataclasses.field(default_factory=list)
    _values: int = 0
    _names: int = 0

    def name(self, name: str) -> str:
        self._names += 1
        return f'"{name}"' if self.quotes[self._names % len(self.quotes)] else name

    def value(self, value: Any) -> str:
        self._values += 1
        text = literal(value) if self.literals[self._values % len(self.literals)] else None
        if text is not None:
            return text
        self.parameters.append(value)
        return "?"


@st.composite
def texts(draw: st.DrawFn) -> Text:
    flags = st.lists(st.booleans(), min_size=1, max_size=4)
    return Text(literals=draw(flags), quotes=draw(flags))


@dataclasses.dataclass
class Statement:
    """A statement: its text with ``{table}`` for the table's name, and what it names."""

    kind: str
    table: str
    text: str
    parameters: list[Any]
    #: The key a write names, or a SELECT of one item.
    key: dict[str, Any] | None = None
    index: str | None = None
    #: The key of the table or index that ``ORDER BY`` sorts by.
    ordered: tuple[str, ...] = ()
    #: Whether the rows come back in the order of the sort key of one partition.
    one_partition: bool = False

    def render(self, client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(
            {
                "statement": self.text.replace("{table}", f'"{client.table_name(self.table)}"'),
                "parameters": self.parameters or None,
            }
        )


@st.composite
def filters(draw: st.DrawFn) -> Node:
    """A condition of an expression, or one that only PartiQL has."""
    kind = draw(st.sampled_from(["expression", "expression", "expression", "is", "not_in", "not_between"]))
    if kind == "expression":
        return draw(conditions())
    path = draw(paths())
    if kind == "is":
        what = draw(st.sampled_from(["MISSING", "NOT MISSING", "NULL", "NOT NULL"]))
        return lambda b: f"{b.path(path)} IS {what}"
    first, second = draw(numbers), draw(numbers)
    if kind == "not_in":
        return lambda b: f"{b.path(path)} NOT IN [{b.value(first)}, {b.value(second)}]"
    return lambda b: f"{b.path(path)} NOT BETWEEN {b.value(first)} AND {b.value(second)}"


def key_node(key: dict[str, Any], flipped: bool = False) -> Node:
    def render(b: Builder) -> str:
        return " AND ".join(
            f"{b.value(value)} = {b.name(name)}" if flipped else f"{b.name(name)} = {b.value(value)}"
            for name, value in key.items()
        )

    return render


@st.composite
def key_filters(draw: st.DrawFn, table: str, index: str | None) -> tuple[Node, bool]:
    """What a SELECT asks of the partition and sort key; and whether it names one partition."""
    partition, sort = TABLE_KEYS[table] if index is None else INDEXES[index][:2]
    partition_values = index_key_value(partition) if partition != "pk" else key_values(table).map(lambda key: key["pk"])
    several = rarely(draw, 5)
    chosen = draw(st.lists(partition_values, min_size=1, max_size=3)) if several else [draw(partition_values)]
    sort_values: st.SearchStrategy[Any] = (
        index_key_value(sort) if index and sort else st.sampled_from(SORTS if table == MAIN else ("", "a", "b", "ab"))
    )
    op = draw(st.sampled_from([None, None, "=", "<", "<=", ">", ">=", "between", "begins_with", "<>", "in"]))
    first, second = draw(sort_values), draw(sort_values)

    def render(b: Builder) -> str:
        if several:
            text = f"{b.name(partition)} IN [{', '.join(b.value(value) for value in chosen)}]"
        else:
            text = f"{b.name(partition)} = {b.value(chosen[0])}"
        if sort is None or op is None:
            return text
        if op == "between":
            return f"{text} AND {b.name(sort)} BETWEEN {b.value(first)} AND {b.value(second)}"
        if op == "begins_with":
            return f"{text} AND begins_with({b.name(sort)}, {b.value(first)})"
        if op == "in":
            return f"{text} AND {b.name(sort)} IN [{b.value(first)}, {b.value(second)}]"
        return f"{text} AND {b.name(sort)} {op} {b.value(first)}"

    return render, len(chosen) == 1


@st.composite
def selects(draw: st.DrawFn, keyed: bool = False) -> Statement:
    """A SELECT; ``keyed`` names one item, as batches and transactions need."""
    table = draw(TABLES)
    b = draw(texts())
    index = draw(st.none() | st.sampled_from(list(INDEXES))) if table == MAIN and not keyed else None
    unique = None if rarely(draw) else lambda path: path[-1]
    columns = draw(st.none() | st.lists(paths(), min_size=1, max_size=3, unique_by=unique))
    text = f"SELECT {', '.join(b.path(path) for path in columns) if columns else '*'} FROM {{table}}"
    if index is not None:
        text += f'."{index}"'
    if keyed and not rarely(draw):
        key = draw(key_values(table))
        where = key_node(key, draw(st.booleans()))(b)
        if rarely(draw, 5):
            where += f" AND ({draw(filters())(b)})"
        return Statement("SELECT", table, f"{text} WHERE {where}", b.parameters, key)
    one_partition = False
    ordered: tuple[str, ...] = ()
    parts = []
    if draw(st.integers(0, 3)):
        node, one_partition = draw(key_filters(table, index))
        parts.append(node(b))
    if draw(st.booleans()):
        parts.append(f"({draw(filters())(b)})")
    if parts:
        text += f" WHERE {' AND '.join(parts)}"
    if rarely(draw, 4):
        partition, sort = TABLE_KEYS[table] if index is None else INDEXES[index][:2]
        names = [name for name in (partition, sort) if name]
        chosen = draw(st.lists(st.sampled_from([*names, "a"] if rarely(draw) else names), min_size=1, unique=True))
        text += " ORDER BY " + ", ".join(b.name(name) + draw(st.sampled_from(["", " ASC", " DESC"])) for name in chosen)
        ordered = tuple(names) if columns is None else ()
    return Statement("SELECT", table, text, b.parameters, None, index, ordered, one_partition)


@st.composite
def inserts(draw: st.DrawFn) -> Statement:
    table = draw(TABLES)
    b = draw(texts())
    item = draw(items(table))
    if rarely(draw, 40):
        # DynamoDB takes no parameter here.
        b.parameters.append(item)
        value = "?"
    else:
        value = "{" + ", ".join(f"'{name}': {b.value(member)}" for name, member in item.items()) + "}"
    key = {name: item[name] for name in TABLE_KEYS[table] if name}
    return Statement("INSERT", table, f"INSERT INTO {{table}} VALUE {value}", b.parameters, key)


@st.composite
def assigned(draw: st.DrawFn, path: Path) -> Node:
    """What a SET gives a path."""
    kind = draw(
        st.sampled_from(["value", "value", "value", "path", "plus", "minus", "append", "set_add", "set_delete"])
    )
    other = draw(paths()) if rarely(draw, 5) else path
    if kind == "path":
        other = draw(paths())
        return lambda b: b.path(other)
    if kind in ("plus", "minus"):
        number, op = draw(numbers), "+" if kind == "plus" else "-"
        if rarely(draw):
            number = draw(values)
        return lambda b: f"{b.path(other)} {op} {b.value(number)}"
    if kind == "append":
        added = draw(st.lists(values, max_size=2)) if not rarely(draw) else draw(values)
        if draw(st.booleans()):
            return lambda b: f"list_append({b.path(other)}, {b.value(added)})"
        return lambda b: f"list_append({b.value(added)}, {b.path(other)})"
    if kind in ("set_add", "set_delete"):
        elements = draw(sets) if not rarely(draw) else draw(values)
        return lambda b: f"{kind}({b.path(other)}, {b.value(elements)})"
    value = draw(values)
    return lambda b: b.value(value)


RETURNING = ("ALL OLD *", "ALL NEW *", "MODIFIED OLD *", "MODIFIED NEW *")


@st.composite
def write_where(draw: st.DrawFn, table: str) -> tuple[Node, dict[str, Any]]:
    key = draw(key_values(table))
    named = {name: value for name, value in key.items() if not rarely(draw)} or key
    keys = key_node(named, rarely(draw, 5))
    condition = draw(st.none() | st.none() | filters())
    joined = "OR" if rarely(draw) else "AND"
    return (lambda b: f"{keys(b)} {joined} ({condition(b)})" if condition else keys(b)), key


@st.composite
def updates(draw: st.DrawFn, returning: bool = True) -> Statement:
    table = draw(TABLES)
    b = draw(texts())
    text = "UPDATE {table}"
    for _ in range(draw(st.integers(1, 3))):
        roots = (*ATTRIBUTES, "gk", "gs", "ls", "sk") if rarely(draw, 5) else ATTRIBUTES
        path = draw(paths(roots)) if rarely(draw, 3) else (draw(st.sampled_from(roots)),)
        if draw(st.integers(0, 3)):
            target = b.path(path)
            text += f" SET {target} = {draw(assigned(path))(b)}"
        else:
            text += f" REMOVE {b.path(path)}"
    where, key = draw(write_where(table))
    text += f" WHERE {where(b)}"
    if returning and draw(st.booleans()):
        text += f" RETURNING {draw(st.sampled_from(RETURNING))}"
    return Statement("UPDATE", table, text, b.parameters, key)


@st.composite
def deletes(draw: st.DrawFn, returning: bool = True) -> Statement:
    table = draw(TABLES)
    b = draw(texts())
    where, key = draw(write_where(table))
    text = f"DELETE FROM {{table}} WHERE {where(b)}"
    if returning and draw(st.booleans()):
        text += f" RETURNING {draw(st.sampled_from(RETURNING)) if rarely(draw) else 'ALL OLD *'}"
    return Statement("DELETE", table, text, b.parameters, key)


# ---- operations ------------------------------------------------------------------------------


@dataclasses.dataclass(repr=False)
class Execution(Operation):
    """A PartiQL request, with its statements."""

    statements: list[Statement] = dataclasses.field(default_factory=list)


def touched(statements: Sequence[Statement]) -> list[tuple[str, dict[str, Any]]]:
    return [(one.table, one.key) for one in statements if one.kind != "SELECT" and one.key is not None]


@st.composite
def executions(draw: st.DrawFn) -> Execution:
    statement = draw(st.one_of(selects(), selects(), inserts(), updates(), updates(), deletes()))
    options = {
        "limit": draw(st.none() | st.integers(1, 4)) if statement.kind == "SELECT" else None,
        "consistent_read": draw(st.booleans()) or None,
        "return_consumed_capacity": draw(CAPACITY),
        "return_values_on_condition_check_failure": draw(st.sampled_from([None, "ALL_OLD"])),
    }
    if statement.index is not None and statement.index.startswith("gsi") and not rarely(draw):
        options["consistent_read"] = None

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        return drop_none(statement.render(client) | options)

    shown = ", ".join(f"{name}={value!r}" for name, value in options.items() if value not in (None, "NONE"))
    text = f"ExecuteStatement({statement.text} {statement.parameters} {shown})"
    return Execution("ExecuteStatement", statement.table, params, touched([statement]), text, statements=[statement])


@st.composite
def several(draw: st.DrawFn, operation: str) -> Execution:
    """A batch or a transaction: mostly of reads or of writes alone, of items named once."""
    writes = draw(st.booleans())
    returning = operation == "BatchExecuteStatement" or rarely(draw)
    write = st.one_of(inserts(), updates(returning), deletes(returning))
    chosen: list[Statement] = []
    seen: set[str] = set()
    for _ in range(draw(st.integers(1, 4))):
        one = draw(write if writes != rarely(draw, 30) else selects(keyed=True))
        if one.key is not None and f"{one.table}{one.key!r}" in seen and not rarely(draw):
            continue
        seen.add(f"{one.table}{one.key!r}")
        chosen.append(one)
    old = [draw(st.sampled_from([None, "ALL_OLD"])) for _ in chosen]

    def params(client: dynamoxy.Client) -> dict[str, Any]:
        rendered = [
            drop_none(one.render(client) | {"return_values_on_condition_check_failure": returned})
            for one, returned in zip(chosen, old, strict=True)
        ]
        return {"statements": rendered, "return_consumed_capacity": "TOTAL"}

    token = draw(st.sampled_from(["p1", "p1", "p2"])) if operation == "ExecuteTransaction" and rarely(draw, 3) else None
    text = f"{operation}({', '.join(f'{one.text} {one.parameters}' for one in chosen)} token={token})"
    return Execution(operation, None, params, touched(chosen), text, token=token, statements=chosen)


partiql_steps = st.one_of(
    put_items(),
    put_items(),
    delete_items(),
    executions(),
    executions(),
    executions(),
    executions(),
    several("BatchExecuteStatement"),
    several("ExecuteTransaction"),
)

#: Items to find, then statements.
partiql = st.tuples(
    st.lists(put_items(), min_size=3, max_size=8), st.lists(partiql_steps, min_size=4, max_size=14)
).map(lambda steps: [*steps[0], *steps[1]])


# ---- outcomes --------------------------------------------------------------------------------

PARTIQL = {
    "ExecuteStatement": "execute_statement",
    "BatchExecuteStatement": "batch_execute_statement",
    "ExecuteTransaction": "execute_transaction",
}


async def rows_of(client: dynamoxy.Client, statement: Statement, params: dict[str, Any]) -> Outcome:
    """What a SELECT returns, page by page, in the order it has to have."""
    found: list[Any] = []
    units: list[Any] = []
    token = None
    for _ in range(40):
        page = await client.call(
            "execute_statement", "ExecuteStatement", table=None, **drop_none(params | {"next_token": token})
        )
        limit = params.get("limit")
        assert limit is None or len(page["items"]) <= limit
        found += page["items"]
        units.append(capacity(page["consumed_capacity"], client))
        token = page["next_token"]
        if token is None:
            break
    shown = [canonical(item) for item in found]
    result: dict[str, Any] = {"items": shown if statement.one_partition and not statement.index else bag(found)}
    if statement.ordered:
        result["order"] = [canonical({name: item.get(name) for name in statement.ordered}) for item in found]
    result["capacity"] = units
    return Outcome(output=result)


async def perform_partiql(client: dynamoxy.Client, operation: Operation, example: str = "") -> Outcome:
    assert isinstance(operation, Execution)
    params = operation.params(client)
    if operation.token is not None:
        params["client_request_token"] = f"{operation.token}-{example}"
    method = PARTIQL[operation.operation]
    try:
        if operation.operation == "ExecuteStatement" and operation.statements[0].kind == "SELECT":
            return await rows_of(client, operation.statements[0], params)
        output = await client.call(method, operation.operation, table=None, **params)
    except dynamoxy.DynamoxyError as error:
        return failure(error)
    result: dict[str, Any] = {}
    if operation.operation == "ExecuteStatement":
        result["items"] = [canonical(item) for item in output["items"]]
        result["capacity"] = capacity(output["consumed_capacity"], client)
        return Outcome(output=result)
    if operation.operation == "BatchExecuteStatement":
        result["responses"] = [
            {
                "error": (one["error"][0], one["error"][2] and canonical(one["error"][2])) if one["error"] else None,
                "table": unprefixed(one["table_name"], client) if one["table_name"] else None,
                "item": canonical(one["item"]) if one["item"] is not None else None,
            }
            for one in output["responses"]
        ]
        result["messages"] = [one["error"][1] if one["error"] else None for one in output["responses"]]
    else:
        result["responses"] = [canonical(item) if item is not None else None for item in output["responses"]]
    result["capacity"] = sorted((capacity(entry, client) for entry in output["consumed_capacity"]), key=repr)
    return Outcome(output=result)


def comparable(outcome: Outcome) -> Any:
    """What has to agree: MiniStack's capacity and messages of PartiQL are its own (docs/parity)."""
    if outcome.error is None and isinstance(outcome.output, dict):
        return ("ok", {name: value for name, value in outcome.output.items() if name not in ("capacity", "messages")})
    return outcome.comparable()


# ---- MiniStack's differences -----------------------------------------------------------------


@dataclasses.dataclass
class PartiqlQuirk:
    """What a quirk's case sees: the request and both answers."""

    operation: Execution
    memory: Outcome
    ministack: Outcome

    @property
    def text(self) -> str:
        return "; ".join(statement.text for statement in self.operation.statements)


Case = Callable[[PartiqlQuirk], bool]


def messages(outcome: Outcome) -> str:
    """Every message of an answer: of the request, of a transaction's reasons, of a batch's statements."""
    if isinstance(outcome.output, dict):
        return "\n".join(message for message in outcome.output.get("messages", ()) if message)
    return outcome.message or ""


def refused_by_memory(pattern: str) -> Case:
    """The in-memory backend refused the request, or a statement of it, with a message matching ``pattern``."""
    return lambda quirk: re.search(pattern, messages(quirk.memory)) is not None


def refused_by_ministack(pattern: str, statement: str = "") -> Case:
    """MiniStack refused a request, whose text matches ``statement``, with a message matching ``pattern``."""
    return lambda quirk: (
        re.search(pattern, messages(quirk.ministack)) is not None and re.search(statement, quirk.text) is not None
    )


PATH = r"""(?:"\w+"|[a-z]\w*)(?:\."?\w+"?|\[\d+\])*"""
MISSING = re.compile(rf"IS (?:NOT )?NULL|size\(|{PATH} (?:=|<>|<|<=|>|>=|IN \(|BETWEEN) (?:{PATH})|IN \([^)]*{PATH}")


def finds_missing_attributes(quirk: PartiqlQuirk) -> bool:
    """A condition compares attributes, tests one for ``NULL`` or takes its size: what is missing is none of it."""
    answers = {None, "ConditionalCheckFailedError", "TransactionCanceledError"}
    return {quirk.memory.error, quirk.ministack.error} <= answers and MISSING.search(quirk.text) is not None


def leaves_out_reasons(quirk: PartiqlQuirk) -> bool:
    memory, ministack = quirk.memory.reasons, quirk.ministack.reasons
    if memory is None or ministack is None or len(memory) != len(ministack) or set(ministack) == {"None"}:
        return False
    return all(mine == theirs or theirs == "None" for mine, theirs in zip(memory, ministack, strict=True))


#: Where most of the rules come from that MiniStack lacks.
CAPTURED = "captured from DynamoDB by dynoxide-rs in eu-west-2 and us-east-1, October to November 2026 (docs/parity)"

QUIRKS: list[tuple[str, str, Case]] = [
    (
        "accepts an empty string or binary as a key value",
        "DynamoDB refuses it in PutItem, UpdateItem and INSERT (docs/parity, round 7, empty-key-*), and in a WHERE "
        "clause (run 6, empty_key_*)",
        refused_by_memory(r"key attribute cannot contain an empty|A value specified for a secondary index key is not"),
    ),
    (
        "takes a parameter for the whole item of an INSERT",
        "DynamoDB refuses it (docs/parity, run 6, insert_value_parameter)",
        refused_by_memory(r"Unsupported format in item expression"),
    ),
    (
        "runs reads and writes together in one batch or transaction",
        CAPTURED,
        refused_by_memory(r"Read and write requests together|does not support both read and write"),
    ),
    (
        "takes several statements of one item in a batch or transaction",
        CAPTURED,
        refused_by_memory(r"contains duplicates|cannot include multiple operations on one item"),
    ),
    (
        "takes a SELECT of a batch or transaction that asks more than the primary key",
        CAPTURED,
        refused_by_memory(r"must specify the primary key in the where clause"),
    ),
    (
        "reads overlapping keys and conditions beside a sort key's one",
        CAPTURED,
        refused_by_memory(
            r"Overlapping conditions with range keys|Multiple conditions on same key|"
            r"Key attribute's data type should match|Key value must be of type"
        ),
    ),
    (
        "checks neither the operands nor the paths of a statement before it runs",
        CAPTURED,
        refused_by_memory(
            r"Incorrect operand type for operator or function|The BETWEEN operator requires|Two document paths|"
            r"Duplicate identifiers|Invalid attribute type name|The first operand must be distinct|"
            r"Cannot update attribute|argument to SET_|An operand in the update expression|"
            r"refers to an attribute that does not exist|document path provided in the update expression is invalid"
        ),
    ),
    (
        "filters a read by key on the key again, or on attributes that the index does not hold",
        CAPTURED,
        refused_by_memory(r"does not project|Filter Expression can only contain non-primary key"),
    ),
    (
        "finds missing attributes equal to each other, NULL and of a size",
        CAPTURED,
        finds_missing_attributes,
    ),
    (
        "leaves out the reasons of the other statements of a cancelled transaction",
        CAPTURED,
        leaves_out_reasons,
    ),
    (
        "reads number literals as floating point numbers",
        "DynamoDB keeps 38 digits (its limits of numbers)",
        lambda quirk: re.search(r"\d{16}|\.\d{15}|\dE[+-]?\d", quirk.text) is not None,
    ),
    (
        "sorts by the partition key alone in ascending order",
        CAPTURED + ": each partition is read in descending order, whichever way the partition key is sorted",
        lambda quirk: (
            re.search(r'ORDER BY "?(pk|gk|gn)"?( ASC| DESC)?($|;)', quirk.text) is not None
            and quirk.memory.error is quirk.ministack.error is None
        ),
    ),
    (
        "refuses a nested path of an attribute that a global index holds",
        CAPTURED,
        refused_by_ministack(r"does not project \[[^\]]*[.\[]"),
    ),
    (
        "takes no literal set in a condition",
        "the PartiQL reference's data types",
        refused_by_ministack(r"Unsupported operation: bag"),
    ),
    (
        "applies an update before its condition",
        CAPTURED,
        lambda quirk: (
            quirk.memory.error == "ConditionalCheckFailedError"
            and re.search(r"operand in the update expression|document path provided", messages(quirk.ministack))
            is not None
        ),
    ),
    (
        "takes no IN of one value as the key of a statement in a batch or transaction",
        CAPTURED,
        refused_by_ministack(r"must specify the primary key in the where clause", r" IN \["),
    ),
    (
        "refuses a key named twice also where the statement is a scan",
        CAPTURED,
        refused_by_ministack(r"Overlapping conditions with range keys", r" IN \["),
    ),
    (
        "keeps no ClientRequestToken of a cancelled transaction, and that of one with a key of the wrong type",
        "DynamoDB does the opposite (docs/parity, rounds 7 and 8)",
        lambda quirk: "IdempotentParameterMismatchError" in (quirk.memory.error, quirk.ministack.error),
    ),
    (
        "leaves attributes that get the value they have out of RETURNING MODIFIED",
        CAPTURED + ": what the update names",
        lambda quirk: (
            re.search(r"RETURNING MODIFIED", quirk.text) is not None
            and quirk.memory.error is quirk.ministack.error is None
        ),
    ),
    (
        "takes list_append of an attribute and a value in that order alone, and once",
        "DynamoDB's PartiQL reference for UPDATE",
        refused_by_ministack(r"Unsupported operation: list_append"),
    ),
    (
        "checks the types of index keys after the condition, or not at all",
        CAPTURED,
        refused_by_memory(r"Type mismatch for Index Key"),
    ),
    (
        "stores items over 400 KB",
        "DynamoDB's documented limit",
        refused_by_memory(r"Item size (to update )?has exceeded the maximum allowed size"),
    ),
    (
        "stores the result of arithmetic beyond 38 significant digits or DynamoDB's range",
        "DynamoDB refuses it (docs/parity, rounds 6 and 7)",
        refused_by_memory(r"Number (overflow|underflow)|more than 38 significant digits"),
    ),
    (
        "sorts by one key, without the rules of ORDER BY",
        CAPTURED,
        refused_by_memory(r"ORDER BY clause"),
    ),
    (
        "takes one key in ORDER BY",
        CAPTURED,
        refused_by_ministack(r"Unexpected token after expression", r"ORDER BY [^,]+,"),
    ),
    (
        "takes no negated key in an OR beside the partition key, also where DynamoDB runs it",
        CAPTURED + ", and docs/parity, run 6, negated_key_*",
        # DynamoDB refuses NOT sk = ? beside pk = ? or pk IN [...] alone: it runs sk <> ?, and a scan with either.
        refused_by_ministack(
            r"Filter Expression can only contain non-primary key attributes", r" OR .*(<>|NOT )|(<>|NOT ).* OR "
        ),
    ),
    (
        "takes no OR beside the key of a write",
        CAPTURED,
        refused_by_ministack(r"does not contain a mandatory equality", r" OR "),
    ),
]


def ministack_quirk(quirk: PartiqlQuirk) -> str | None:
    """The documented reason MiniStack answers otherwise than DynamoDB here, or ``None``."""
    return next((what for what, _source, matches in QUIRKS if matches(quirk)), None)


# ---- the test --------------------------------------------------------------------------------


async def follow(backends: Backends, operation: Operation) -> None:
    """Gives MiniStack the items the in-memory backend stores, after an answer known to differ."""
    for table, key in operation.touches:
        stored = await get(backends.memory, table, key)
        if stored == await get(backends.ministack, table, key):
            continue
        name = backends.ministack.table_name(table)
        wanted = canonical(key)
        items_now = (await raw_items(backends.memory))[table]
        item = next((one for one in items_now if canonical({part: one[part] for part in key}) == wanted), None)
        if item is None:
            await backends.ministack.call("delete_item", "DeleteItem", table_name=name, key=key)
        else:
            await backends.ministack.call("put_item", "PutItem", table_name=name, item=item)


async def run_partiql(backends: Backends, steps: list[Operation]) -> None:
    await backends.clear()
    example = uuid.uuid4().hex[:12]
    for number, operation in enumerate(steps):
        execute = perform_partiql if isinstance(operation, Execution) else perform
        memory = await execute(backends.memory, operation, example)
        ministack = await execute(backends.ministack, operation, example)
        note(f"step {number}: {operation!r}\n  memory:    {memory}\n  ministack: {ministack}")
        event(f"{operation.operation}: {memory.error or 'ok'}")
        same = comparable(memory) == comparable(ministack)
        if same:
            for table, key in operation.touches:
                same = same and await get(backends.memory, table, key) == await get(backends.ministack, table, key)
        if same:
            continue
        # The puts and deletes in between are compared by test_backend_differential.py, with quirks of their own.
        if isinstance(operation, Execution):
            quirk = ministack_quirk(PartiqlQuirk(operation, memory, ministack))
            assert quirk is not None, (
                f"the backends answer step {number} differently, or store other items after it:\n{operation!r}\n"
                f"memory:    {comparable(memory)!r} {messages(memory)}\n"
                f"ministack: {comparable(ministack)!r} {messages(ministack)}"
            )
            event(f"MiniStack {quirk}")
        if any(value in ("", b"") for _, key in operation.touches for value in key.values()):
            # MiniStack may hold an item with an empty key now, which no request reads or deletes.
            return
        await follow(backends, operation)


@settings(
    max_examples=settings().max_examples if LONG else EXAMPLES,
    # As in test_backend_differential.py: the same examples each run of the normal suite, random ones in the long run.
    derandomize=not LONG,
    database=None if not LONG else settings().database,
    deadline=None,
    suppress_health_check=[
        HealthCheck.function_scoped_fixture,
        HealthCheck.too_slow,
        HealthCheck.data_too_large,
        HealthCheck.large_base_example,
    ],
)
@given(steps=partiql)
def test_partiql_agrees(backends: Backends, steps: list[Operation]) -> None:
    """Every statement of a generated sequence answers the same on the in-memory backend and MiniStack."""
    backends.runner.run(run_partiql(backends, steps))
