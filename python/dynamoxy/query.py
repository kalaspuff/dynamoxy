"""Queries and scans: immutable builders that read lazily, page by page.

Every builder method returns a new query, so queries can be shared and extended::

    recent = orders.query(Order.customer_id.eq("c1")).descending().limit(20)
    async for order in recent.filter(Order.total > 100):
        ...
    page = await recent.page()  # one request
    next_page = await recent.after(page.cursor).page()

``limit`` caps the number of items returned overall; ``page_size`` sets DynamoDB's ``Limit``
(items *evaluated* per request, before filters). Iteration follows ``LastEvaluatedKey`` until
done, and a read with a limit asks each request for what the limit still needs, more after pages
that filters left short. Cursors are opaque URL-safe strings; a page cut short by ``limit``
continues right after its last item, and only the items it returns are decoded.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import copy
import hashlib
import hmac
import json
import re
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self, overload, override

from dynamoxy import _core
from dynamoxy._utils import cancel_unneeded, maybe_await, number_text, request_identity, stored_identity
from dynamoxy.errors import (
    DynamoxyError,
    FieldError,
    InvalidCursorError,
    ItemDecodeError,
    ValidationError,
    validation_error,
)
from dynamoxy.events import EventKind
from dynamoxy.expressions import (
    And,
    Between,
    Compare,
    Condition,
    ExpressionBuilder,
    F,
    Function,
    In,
    Not,
    Or,
    Path,
    Value,
    and_,
    as_condition,
    attribute_roots,
    path_of,
)
from dynamoxy.results import ConsumedCapacity, Page

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence

    from dynamoxy.client import Client

__all__ = [
    "CollectionQuery",
    "CollectionScan",
    "DecodeErrorHandler",
    "Query",
    "Scan",
    "cursor_keys",
    "decode_cursor",
    "encode_cursor",
]


def encode_cursor(key: dict[str, Any] | None) -> str | None:
    """An unsealed, URL-safe cursor for a ``LastEvaluatedKey`` (``None`` stays ``None``).

    It is base64url JSON of the key: anyone can read and change it. Queries of a client with a
    ``cursor_secret`` seal their cursors instead (see :func:`cursor_keys`).
    """
    if key is None:
        return None
    return cursor_text(_key_json(key))


def _key_json(key: dict[str, Any]) -> bytes:
    wire = _core.to_wire(key, base64_binary=True)
    return json.dumps(wire, separators=(",", ":"), sort_keys=True).encode()


def cursor_text(data: bytes) -> str:
    """The URL-safe base64 text of a cursor's bytes."""
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


#: The shortest cursor secret, in bytes (UTF-8 for text): 256 bits, if the secret is random.
MIN_CURSOR_SECRET_BYTES = 32

#: HKDF's ``info`` of the key that seals cursors: other uses of the same secret get other keys.
_CURSOR_KEY_INFO = b"dynamoxy cursor key v1"


def cursor_keys(secret: str | bytes | Sequence[str | bytes]) -> tuple[bytes, ...]:
    """The keys that seal and open cursors, derived from ``Client(cursor_secret=...)``.

    Each secret gives a 32-byte key with HKDF-SHA256. The first key seals new cursors; every key
    opens them, so that a new secret can come first while cursors sealed with the old one, which
    clients still hold, keep working until it is removed.

    Raises:
        TypeError: A secret is not ``str`` or ``bytes``.
        ValueError: No secret, or one shorter than 32 bytes.
    """
    secrets = [secret] if isinstance(secret, (str, bytes)) else list(secret)
    if not secrets:
        raise ValueError("cursor_secret needs at least one secret")
    keys: list[bytes] = []
    for position, item in enumerate(secrets):
        if not isinstance(item, (str, bytes)):
            raise TypeError(f"cursor_secret takes str or bytes secrets, got {type(item).__name__} at {position}")
        material = item.encode() if isinstance(item, str) else item
        if len(material) < MIN_CURSOR_SECRET_BYTES:
            # The length only: the secret stays out of messages.
            raise ValueError(
                f"cursor_secret {position} has {len(material)} bytes; use a random secret of at least "
                f"{MIN_CURSOR_SECRET_BYTES} bytes, such as secrets.token_urlsafe(32)"
            )
        keys.append(_hkdf_sha256(material, _CURSOR_KEY_INFO))
    return tuple(keys)


def _hkdf_sha256(material: bytes, info: bytes) -> bytes:
    """32 bytes of HKDF-SHA256 (RFC 5869) without a salt: extract, then one block of expand."""
    prk = hmac.new(b"\0" * 32, material, hashlib.sha256).digest()
    return hmac.new(prk, info + b"\x01", hashlib.sha256).digest()


def _context_part(data: bytes) -> bytes:
    return len(data).to_bytes(4, "big") + data


def _seal_cursor(keys: tuple[bytes, ...], key: dict[str, Any] | None, context: bytes) -> str | None:
    """A sealed cursor of ``key``: encrypted and authenticated, bound to ``context``."""
    if key is None:
        return None
    return cursor_text(_core.seal(keys[0], context, _key_json(key)))


def _open_cursor(keys: tuple[bytes, ...], cursor: str, context: bytes) -> dict[str, Any]:
    """The key of a cursor :func:`_seal_cursor` sealed with one of ``keys`` for ``context``."""
    sealed = cursor_bytes(cursor)
    for key in keys:
        text = _core.unseal(key, context, sealed)
        if text is not None:
            return _key_of(text)
    raise cursor_error(
        "it is not a cursor this query returned (cursors are sealed with the client's cursor_secret, "
        "and continue only the query, table, index, partition and scan segment whose page returned them)"
    )


#: The longest cursor decoded: a key of a table and an index holds at most four attributes, of
#: 6 KB together; JSON escapes a 4-byte character as 12 characters, and base64url adds a third, so
#: the longest cursor of a key is about 25,000 characters.
MAX_CURSOR_LENGTH = 65_536

#: What a cursor may hold: URL-safe base64, with or without its padding. ``urlsafe_b64decode``
#: would skip other characters (and warn about ``+`` and ``/`` from Python 3.15 on).
_CURSOR_TEXT = re.compile(r"[A-Za-z0-9_-]*={0,2}")


def decode_cursor(cursor: str) -> dict[str, Any]:
    """The ``LastEvaluatedKey`` a cursor of :func:`encode_cursor` holds.

    Also the key of an unsealed cursor of one segment of a parallel scan, which records its
    segment too (see :func:`_decode_cursor`).

    Raises:
        InvalidCursorError: The cursor is not one dynamoxy produced (a cursor is input from a
            client, like a key value), or longer than any cursor of a key.
    """
    return _decode_cursor(cursor)[0]


def _encode_segment_cursor(key: dict[str, Any] | None, segment: tuple[int, int]) -> str | None:
    """An unsealed cursor of a page of one segment of a parallel scan: the key and the segment.

    ``{"key": <key>, "segment": [index, total]}``: a key's members are attribute values (JSON
    objects), never a list, so the two forms cannot be mistaken for each other.
    """
    if key is None:
        return None
    wire = _core.to_wire(key, base64_binary=True)
    return cursor_text(json.dumps({"key": wire, "segment": list(segment)}, separators=(",", ":")).encode())


def _decode_cursor(cursor: str) -> tuple[dict[str, Any], tuple[int, int] | None]:
    """The key of an unsealed cursor, and the scan segment it continues (``None``: not recorded)."""
    wire = cursor_json(cursor_bytes(cursor))
    segment: tuple[int, int] | None = None
    if set(wire) == {"key", "segment"} and isinstance(wire["segment"], list):
        recorded = wire["segment"]
        if (
            len(recorded) != 2
            or not all(type(part) is int for part in recorded)
            or not 0 <= recorded[0] < recorded[1] <= MAX_SEGMENTS
        ):
            raise cursor_error("it does not hold a segment that dynamoxy encoded")
        segment = (recorded[0], recorded[1])
        wire = wire["key"]
        if not isinstance(wire, dict):
            raise cursor_error("it does not hold a key that dynamoxy encoded")
    return _key_from_wire(wire), segment


def cursor_bytes(cursor: str, *, limit: int | None = MAX_CURSOR_LENGTH) -> bytes:
    """The bytes of a cursor's base64url text, refusing text no cursor has before decoding."""
    if not isinstance(cursor, str):
        raise cursor_error(f"a cursor is a str, got {type(cursor).__name__}")
    if limit is not None and len(cursor) > limit:
        raise cursor_error(f"longer than {limit} characters, which no key needs")
    if _CURSOR_TEXT.fullmatch(cursor) is None:
        raise cursor_error("not URL-safe base64")
    unpadded = cursor.rstrip("=")
    try:
        return base64.urlsafe_b64decode((unpadded + "=" * (-len(unpadded) % 4)).encode())
    except ValueError as error:
        raise cursor_error(str(error)) from None


def _key_of(text: bytes) -> dict[str, Any]:
    """The key in a cursor's JSON."""
    return _key_from_wire(cursor_json(text))


def cursor_json(text: bytes) -> dict[str, Any]:
    """The JSON object of a cursor."""
    try:
        wire = json.loads(text)
    except RecursionError:  # JSON nested too deeply for the parser: no cursor dynamoxy encoded
        raise cursor_error("it does not hold a key that dynamoxy encoded") from None
    except ValueError as error:
        raise cursor_error(str(error)) from None
    if not isinstance(wire, dict):
        raise cursor_error("not an object")
    return wire


def _key_from_wire(wire: dict[str, Any]) -> dict[str, Any]:
    """The key of a cursor's JSON object."""
    try:
        return _core.from_wire(wire)
    except (ValueError, TypeError, DynamoxyError):
        # Not the detail: a cursor holds key values, which stay out of messages.
        raise cursor_error("it does not hold a key that dynamoxy encoded") from None


def _identity_bytes(value: Any) -> bytes:
    """A key value as DynamoDB compares it, as bytes (``5`` and ``5.0`` give the same)."""
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return b"N" + number_text(value).encode()
    if isinstance(value, str):
        return b"S" + value.encode(errors="surrogatepass")  # a lone surrogate is refused with the request
    if isinstance(value, (bytes, bytearray, memoryview)):
        return b"B" + bytes(value)
    return b"?" + json.dumps(_core.value_to_wire(value, base64_binary=True), sort_keys=True).encode()


def _sort_order(value: Any) -> tuple[str, Any] | None:
    """A key value as DynamoDB orders it (numbers by value, text by UTF-8 bytes, binary by bytes)."""
    if isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float, Decimal)):
            return ("N", Decimal(number_text(value)))
        if isinstance(value, str):
            return ("S", value.encode())
    except (ValueError, ArithmeticError):  # no number or text DynamoDB takes: left to the request's checks
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ("B", bytes(value))
    return None


def _outside_sort_condition(condition: Condition, start: dict[str, Any]) -> bool:
    """Whether a start key's sort key value fails a query's key condition on the sort key.

    Only conditions of the shapes key conditions take (comparisons, ``between()``,
    ``begins_with()`` of a path and a value); anything else is left to DynamoDB.
    """
    if isinstance(condition, Compare) and isinstance(condition.left, Path) and isinstance(condition.right, Value):
        path, operator, bounds = condition.left, condition.operator, (condition.right.value,)
    elif isinstance(condition, Between) and isinstance(condition.operand, Path):
        if not isinstance(condition.low, Value) or not isinstance(condition.high, Value):
            return False
        path, operator, bounds = condition.operand, "between", (condition.low.value, condition.high.value)
    elif isinstance(condition, Function) and condition.name == "begins_with" and isinstance(condition.argument, Value):
        path, operator, bounds = condition.path, "begins_with", (condition.argument.value,)
    else:
        return False
    if len(path.elements) != 1 or str(path.elements[0]) not in start:
        return False
    value = _sort_order(start[str(path.elements[0])])
    orders = [_sort_order(bound) for bound in bounds]
    if value is None or any(order is None for order in orders):
        return False
    if any(order[0] != value[0] for order in orders if order is not None):
        return True  # another type than the condition's: not a key of this query
    current = value[1]
    limits = [order[1] for order in orders if order is not None]
    if operator == "begins_with":
        return value[0] == "N" or not current.startswith(limits[0])
    if operator == "between":
        return not (limits[0] <= current <= limits[1])
    checks = {
        "=": current == limits[0],
        "<": current < limits[0],
        "<=": current <= limits[0],
        ">": current > limits[0],
        ">=": current >= limits[0],
    }
    return operator in checks and not checks[operator]


def cursor_error(problem: str) -> InvalidCursorError:
    """The error of a cursor, with a field error for ``cursor`` (without its value)."""
    message = f"invalid cursor: {problem}"
    error = InvalidCursorError(message)
    error.errors = (FieldError("cursor", problem),)
    error.message = message
    return error


def _equalities(condition: Condition | None) -> list[tuple[str, Any]]:
    """The ``attribute = value`` parts of a query's key condition, in any order.

    The partition key is one of them (a query needs it), the sort key may be another. Every key a
    page of the query returns as its cursor satisfies the key condition, so it holds each of them.
    """
    parts = condition.parts if isinstance(condition, And) else (condition,) if condition is not None else ()
    found: list[tuple[str, Any]] = []
    for part in parts:
        if not isinstance(part, Compare) or part.operator != "=":
            continue
        left, right = part.left, part.right
        if isinstance(left, Path) and len(left.elements) == 1 and isinstance(right, Value):
            found.append((str(left.elements[0]), right.value))
    return found


#: The key attribute names of what a read targets (the table's key, plus the index key for index
#: reads), or an async function that looks them up (dict-level reads of any table).
type KeyNames = tuple[str, ...] | Callable[[], Awaitable[tuple[str, ...]]]


#: What a read does with a stored item that does not decode (``on_decode_error``): a sync or async
#: function of the error and the item as stored, whose result is not used.
type DecodeErrorHandler = Callable[[ItemDecodeError, dict[str, Any]], object]


def check_decode_error_handler(handler: object) -> None:
    """Refuses a handler that is not callable, before the read.

    Raises:
        TypeError: ``handler`` is not callable.
    """
    if not callable(handler):
        raise TypeError(
            f"on_decode_error takes a function of the ItemDecodeError and the stored item, got {type(handler).__name__}"
        )


def emit_decode_error(client: Client, error: ItemDecodeError, *, table: str, operation: str) -> None:
    """Emits ``item.decode_failed`` for an item a read leaves out.

    The event names the model and the fields: no values, and not the error's text, which may quote
    what a validator said about them.
    """
    kind = EventKind.ITEM_DECODE_FAILED
    if client.events.wants(kind):
        model = error.model.__name__ if error.model is not None else "item"
        names = ", ".join(dict.fromkeys(problem.path for problem in error.errors))
        client.events.emit(
            kind,
            f"{operation} of {table} left out a stored {model} that does not decode" + (f" ({names})" if names else ""),
            {"operation": operation, "table": table, "model": model, "fields": names},
        )


#: The most segments a parallel scan can have (DynamoDB's ``TotalSegments`` limit).
MAX_SEGMENTS = 1_000_000

#: How many segments of ``Scan.segments(n)`` are read at once by default.
DEFAULT_SEGMENT_CONCURRENCY = 16


class ItemCheck:
    """A check of each stored item on the client, for a condition a request cannot express.

    Reads that return only some attributes (``project()``, ``exists()``, ``count()``) read the
    attributes it names too, so that it sees what it checks.

    Args:
        attributes: The top-level attributes the check reads, which such reads ask for where the
            index holds them; ``count()`` applies only the checks whose attributes it can read.
            None for a check that passes the entries without its attribute, which an index may
            not hold: projections and counts leave those out.
        test: Whether an item passes.
    """

    __slots__ = ("attributes", "test")

    def __init__(self, attributes: tuple[str, ...], test: Callable[[dict[str, Any]], bool]) -> None:
        self.attributes: tuple[str, ...] = attributes
        self.test: Callable[[dict[str, Any]], bool] = test

    def __call__(self, item: dict[str, Any]) -> bool:
        return self.test(item)


class QueryKeys:
    """The key of what a model query reads, which ``where()`` and ``filter()`` check before any request.

    DynamoDB refuses a key condition on another attribute than the sort key, operators other
    than ``=``, ``<``, ``<=``, ``>``, ``>=``, ``BETWEEN`` and ``begins_with``, and query filters
    on the key attributes, with messages that name the wrong attribute or none: the checks name
    the field and say what to write instead.

    Attributes:
        owner: The call, for messages (``"Event.query()"``, ``"Event.query(index='by_kind')"``).
        target: What the query reads, for messages (``"the table"``, ``"index 'by_kind'"``).
        partition: The partition key attribute of what the query reads.
        sort: Its sort key attribute, or None.
        sort_type: The sort key's DynamoDB type (``"S"``, ``"N"``, ``"B"``), or None.
        names: Field names by attribute name, for messages.
        alternatives: For an attribute that is the sort key of another target with the same
            partition key (the table or an index), how to query that target instead.
        leading: The attribute of the field that a templated sort key begins with, after its constant
            text, and the template, where a range of that field is a range of the key's text (a number
            that the template does not pad is in no such order: ``10`` sorts before ``9``).
    """

    __slots__ = ("alternatives", "leading", "names", "owner", "partition", "sort", "sort_type", "target")

    def __init__(
        self,
        *,
        owner: str,
        target: str,
        partition: str,
        sort: str | None,
        sort_type: str | None,
        names: Mapping[str, str],
        alternatives: Mapping[str, str],
        leading: tuple[str, str] | None = None,
    ) -> None:
        self.owner: str = owner
        self.target: str = target
        self.partition: str = partition
        self.sort: str | None = sort
        self.sort_type: str | None = sort_type
        self.names: dict[str, str] = dict(names)
        self.alternatives: dict[str, str] = dict(alternatives)
        self.leading: tuple[str, str] | None = leading

    def name(self, attribute: str) -> str:
        """The field name of an attribute (the attribute name when no field stores it)."""
        return self.names.get(attribute, attribute)


#: The comparisons DynamoDB takes in a key condition (``<>`` is not one of them).
_KEY_COMPARISONS = frozenset({"=", "<", "<=", ">", ">="})

_NUMBER_TYPES = (int, float, Decimal)


def _reversed_bounds(low: object, high: object) -> bool:
    """Whether ``BETWEEN low AND high`` has bounds DynamoDB refuses: the lower one greater.

    Numbers compare by value, strings by their UTF-8 bytes (which is code point order, as ``str``
    compares) and binary values by their bytes. Bounds of other or mixed types are left to DynamoDB.
    """
    if not isinstance(low, Value) or not isinstance(high, Value):
        return False
    first, second = low.value, high.value
    if isinstance(first, bool) or isinstance(second, bool):
        return False
    if isinstance(first, _NUMBER_TYPES) and isinstance(second, _NUMBER_TYPES):
        try:
            return first > second
        except (TypeError, ArithmeticError):  # NaN and the like: DynamoDB's to judge
            return False
    if isinstance(first, str) and isinstance(second, str):
        return first > second
    if isinstance(first, (bytes, bytearray)) and isinstance(second, (bytes, bytearray)):
        return bytes(first) > bytes(second)
    return False


def _refused(owner: str, method: str, path: str, problem: str) -> ValidationError:
    """The error of a query refused before its request: the message names the call, ``.errors`` the field."""
    return validation_error(f"{owner}.{method}(): {problem}", [FieldError(path, problem)])


def _check_between_bounds(owner: str, method: str, condition: Condition) -> None:
    """Refuses ``between()`` with its lower bound above its upper bound, anywhere in ``condition``.

    The message leaves the bounds out: they often come from a request's parameters.
    """
    pending: list[Condition] = [condition]
    while pending:
        current = pending.pop()
        if isinstance(current, (And, Or)):
            pending.extend(current.parts)
        elif isinstance(current, Not):
            pending.append(current.inner)
        elif isinstance(current, Between) and _reversed_bounds(current.low, current.high):
            operand = current.operand
            name = str(operand.elements[0]) if isinstance(operand, Path) else "between"
            raise _refused(
                owner,
                method,
                name,
                f"between() of {name} has a lower bound greater than its upper bound, which DynamoDB refuses "
                "(BETWEEN needs low <= high): swap the bounds, or check them before the query",
            )


def _check_key_condition(owner: str, condition: Condition, keys: QueryKeys | None, taken: set[str]) -> None:
    """Refuses a ``where()`` condition that DynamoDB would refuse as a key condition, saying what to write.

    ``keys`` is the key of what a model query reads (``None`` for dict-level queries, which are
    checked for the shape of the condition only), ``taken`` the attributes the key condition
    names already.
    """
    sort = keys.sort if keys is not None else None
    sort_text = f"the sort key {keys.name(sort)}" if keys is not None and sort is not None else "the sort key"
    allowed = "=, <, <=, >, >=, between() or begins_with()"

    def refuse(path: str, problem: str) -> ValidationError:
        return _refused(owner, "where", path, problem)

    if isinstance(condition, And):
        raise refuse(
            "where",
            f"a query takes one condition on {sort_text}, not several joined with &: combine bounds with "
            "between(), and put conditions on other attributes in .filter()",
        )
    if isinstance(condition, Or):
        raise refuse(
            "where",
            f"DynamoDB's key conditions take one condition on {sort_text}, not alternatives joined with |: "
            "put them in .filter(), or run a query for each",
        )
    if isinstance(condition, Not):
        raise refuse(
            "where", f"DynamoDB's key conditions take {allowed} on {sort_text}, not a negation (~): use .filter()"
        )
    if isinstance(condition, Compare):
        operand: object = condition.left
        operator = None if condition.operator in _KEY_COMPARISONS else condition.operator
        if operator == "<>":
            operator = "<> (!=)"
        values: tuple[object, ...] = (condition.right,)
    elif isinstance(condition, Between):
        operand, operator, values = condition.operand, None, (condition.low, condition.high)
    elif isinstance(condition, In):
        operand, operator, values = condition.operand, "IN (is_in())", ()
    elif isinstance(condition, Function):
        operand = condition.path
        operator = None if condition.name == "begins_with" else f"{condition.name}()"
        values = (condition.argument,) if condition.argument is not None else ()
    else:
        return  # a hand-written condition (dynamoxy.condition()): DynamoDB checks it
    if not isinstance(operand, Path):
        raise refuse(
            "where",
            f"DynamoDB's key conditions compare {sort_text} itself ({allowed}), not size() or arithmetic: "
            "use .filter() for such conditions",
        )
    attribute = str(operand.elements[0])
    if keys is not None:
        name = keys.name(attribute)
        if attribute == keys.partition:
            raise refuse(
                name,
                f"{name} is the partition key of {keys.target}, which the query() arguments select already: "
                + (f"where() takes one condition on {sort_text}" if sort is not None else "it has no sort key"),
            )
        alternative = keys.alternatives.get(attribute)
        instead = f", or query {alternative}, whose sort key it is" if alternative else ""
        if sort is None:
            raise refuse(
                name,
                f"{keys.target} has no sort key, so where() takes no condition: filter on {name} with .filter()"
                f"{instead}",
            )
        if attribute != sort and keys.leading is not None and attribute == keys.leading[0]:
            template, key = keys.leading[1], keys.name(sort)
            start = template.partition("{")[0]
            raise refuse(
                name,
                f"{name} is a part of the sort key of {keys.target}, {key} ({template!r}), whose text DynamoDB "
                f"compares: write the condition on {key}, with the text that the key begins with, as in "
                f".where({key}.between('{start}...', '{start}...')) or .where({key}.begins_with('{start}...'))"
                f"{instead}. A .filter() on {name} would read every item that the query selects",
            )
        if attribute != sort:
            raise refuse(
                name,
                f"{name} is not the sort key of {keys.target} ({keys.name(sort)}), and DynamoDB's key conditions "
                f"take the sort key only: filter on {name} with .filter(){instead}",
            )
    elif attribute in taken:
        raise refuse(
            attribute,
            f"the key condition has a condition on {attribute} already, and DynamoDB takes one condition per key",
        )
    else:
        name = attribute
    if len(operand.elements) > 1:
        raise refuse(name, f"DynamoDB's key conditions take {sort_text} itself, not a path into it ({operand.shown()})")
    if operator is not None:
        raise refuse(
            name,
            f"DynamoDB's key conditions take {allowed} on {sort_text}, not {operator}: use .filter() for it"
            + (", or a query for each value" if operator.startswith("IN") else ""),
        )
    if not all(isinstance(value, Value) for value in values):
        raise refuse(
            name, f"DynamoDB's key conditions compare {sort_text} with values, not with attributes: use .filter()"
        )
    if isinstance(condition, Function) and keys is not None and keys.sort_type == "N":
        raise refuse(
            name,
            f"begins_with() takes a string or binary sort key, and {name} is a number: use between() or "
            "bounds (>=, <) instead",
        )


def _check_query_filter(keys: QueryKeys, condition: Condition) -> None:
    """Refuses a query filter on a key attribute of what the query reads, which DynamoDB refuses."""
    roots = attribute_roots(condition) or set()
    for attribute, role in ((keys.partition, "partition"), (keys.sort, "sort")):
        if attribute is None or attribute not in roots:
            continue
        name = keys.name(attribute)
        if role == "sort":
            problem = (
                f"{name} is the sort key of {keys.target}: put its condition in .where() "
                "(DynamoDB's query filters take attributes other than the key)"
            )
        else:
            problem = (
                f"{name} is the partition key of {keys.target}, which the query() arguments select already "
                "(DynamoDB's query filters take attributes other than the key)"
            )
        raise _refused(keys.owner, "filter", name, problem)


#: How much larger the next request gets when filters (the caller's, or those dynamoxy adds
#: itself) or checks on the client removed items from a page: a few requests then find what a
#: limit asks for.
_GROWTH = 4

#: The largest ``Limit`` a request asks for: more items than a 1 MB page holds, so the page size
#: bounds such requests, and the number still fits the request (an unsigned 32-bit integer), which
#: about 16 growing pages exceeded, and so could a large ``limit()`` or ``page_size()``.
_MAX_REQUEST_LIMIT = 1 << 20

#: The Python types of key values as stored, by DynamoDB type.
_KEY_TYPES: dict[str, tuple[type[Any], ...]] = {"S": (str,), "N": (int, float, Decimal), "B": (bytes,)}


class _Reader[T]:
    """Shared behaviour of :class:`Query` and :class:`Scan`."""

    _operation: ClassVar[str] = ""
    _method: ClassVar[str] = ""

    def __init__(
        self,
        client: Client,
        table: str,
        *,
        decode: Callable[[dict[str, Any]], T],
        model: type[Any] | None = None,
        models: tuple[type[Any], ...] = (),
        index: str | None = None,
        global_index: bool = False,
        key_condition: Condition | None = None,
        consistent: bool = False,
        hydrate: Callable[[list[dict[str, Any]], bool], Awaitable[Sequence[dict[str, Any] | None]]] | None = None,
        decode_page: Callable[[list[dict[str, Any]]], list[T]] | None = None,
        decode_partial: Callable[[frozenset[str]], Callable[[dict[str, Any]], T]] | None = None,
        key_names: KeyNames | None = None,
        auto_filter: Condition | None = None,
        auto_sort: Condition | None = None,
        explicit_sort: bool = False,
        checks: tuple[ItemCheck, ...] = (),
        where_checks: tuple[ItemCheck, ...] = (),
        projected: frozenset[str] | None = None,
        partial: bool = False,
        select_all: bool = False,
        empty: bool = False,
        keys: QueryKeys | None = None,
    ) -> None:
        self._client = client
        self._table = table
        self._decode = decode
        self._decode_page = decode_page
        # A decoder of partial instances for the attributes a projection reads (model reads).
        self._decode_partial = decode_partial
        self._as_model = False  # project(..., as_model=True)
        self._model = model
        #: The models whose items are read: the model, or those of a collection.
        self._models = (model,) if model is not None else models
        self._index = index
        self._global_index = global_index
        self._key_condition = key_condition
        self._filter: Condition | None = None
        self._projection: tuple[Path[Any], ...] = ()
        self._limit: int | None = None
        self._page_size: int | None = None
        self._forward = True
        self._check_consistent(consistent)
        self._consistent = consistent
        self._start: dict[str, Any] | None = None
        self._start_from_cursor = False  # the start key came from a cursor: client input
        self._cursor: str | None = None  # that cursor, opened again when segment() changes the read
        self._segment: tuple[int, int] | None = None
        self._segments: int | None = None
        self._concurrency = DEFAULT_SEGMENT_CONCURRENCY  # segments of segments(n) read at once
        self._hydrator = hydrate
        self._hydrate = False
        self._key_names = key_names
        # Filters dynamoxy adds (the entity type, guard items of unique values), kept apart from
        # the caller's filters, which are checked against what an index holds (see filter()).
        self._auto_filter = auto_filter
        # The sort key condition dynamoxy adds (a template's constant prefix); where() replaces it,
        # since DynamoDB takes one sort key condition per query.
        self._auto_sort = auto_sort
        self._explicit_sort = explicit_sort  # the key condition selects a sort key value already
        self._where: Condition | None = None
        self._checks = checks  # checks of every item on the client
        self._where_checks = where_checks  # checks once where() replaced the automatic condition
        # The attributes an index holds (None: every attribute): filters, and projections of a
        # global index, may name no others.
        self._projected = projected
        # A global index that does not hold every attribute of the model: its entries cannot be
        # decoded into complete instances (hydrate() or project() instead).
        self._partial = partial
        # A local index that does not hold every attribute: DynamoDB reads the rest from the table.
        self._select_all = select_all
        self._on_decode_error: DecodeErrorHandler | None = None  # see on_decode_error()
        self._prefetch = 0  # pages requested ahead of the one being read (see prefetch())
        # A query of a partition that holds no item of the model, such as a guard item's: it reads
        # nothing, and sends no request.
        self._empty = empty
        # The key of what a model query reads: where() and filter() refuse what DynamoDB would.
        self._keys = keys

    def _replace(self, **changes: Any) -> Self:
        clone = copy.copy(self)
        for name, value in changes.items():
            setattr(clone, f"_{name}", value)
        return clone

    def __repr__(self) -> str:
        target = f"{self._table}.{self._index}" if self._index else self._table
        return f"<dynamoxy.{type(self).__name__} {target}>"

    # ---- builders -------------------------------------------------------------------------

    # A model's reads take conditions of its own attributes, and untyped ones (``F("x")``).
    def filter(self, *conditions: Condition[T]) -> Self:
        """Adds a filter (AND-ed with earlier ones).

        Filters run after items are read: they reduce what is returned, not what is consumed.

        Raises:
            ValidationError: Before any request, a query filter on a key attribute of what a model
                query reads (DynamoDB refuses it: the sort key's condition goes in ``where()``),
                ``between()`` with its lower bound above its upper bound, or a query filter on
                attributes that the index being read does not hold (``KEYS_ONLY`` / ``INCLUDE``
                projections), which DynamoDB refuses.
            ValueError: A scan filter of a global index on attributes it does not hold, which
                never matches. A scan of a local index that
                returns the items it reads from the table filters them; when it counts, hydrates or
                projects only what the index holds, it raises before the request instead.
        """
        combined = self._filter
        for condition in conditions:
            checked = self._checked_condition(condition)
            assert checked is not None
            _check_between_bounds(self._owner(), "filter", checked)
            if self._keys is not None and self._operation == "Query":
                _check_query_filter(self._keys, checked)
            if self._operation == "Query" or self._global_index:
                self._check_projected(checked)
            combined = checked if combined is None else combined & checked
        return self._replace(filter=combined)

    def _checked_condition(self, condition: Condition | None) -> Condition | None:
        """``condition``, refused where it names a field that items do not store (``from_key``)."""
        if not self._models:
            return as_condition(condition)
        from dynamoxy.schema import checked_condition, schema_of

        return checked_condition(condition, [schema_of(model) for model in self._models])

    def _owner(self) -> str:
        """The call that built this read, for messages."""
        if self._keys is not None:
            return self._keys.owner
        if self._model is not None:
            return f"{self._model.__name__}.{self._method}()"
        return self._method

    def _check_projected(self, condition: Condition) -> None:
        projected = self._projected
        if projected is None:
            return
        roots = attribute_roots(condition)
        missing = sorted(roots - projected) if roots is not None else []
        if missing:
            owner = f"{self._model.__name__} index" if self._model is not None else "index"
            names = ", ".join(repr(name) for name in missing)
            problem = (
                f"{self._index!r} does not hold {names} (see its projection), and DynamoDB filters the "
                "index entries before anything else: it refuses this filter in a query, and in a scan it would never "
                "match. Query the table, add the attribute to the index with Projection.include(...), or check the "
                "items after .hydrate() in Python"
            )
            if self._operation == "Query":  # DynamoDB's ValidationException, before the request (ADR 0041)
                raise validation_error(f"{owner} {problem}", [FieldError(missing[0], problem)])
            raise ValueError(f"{owner} {problem}")

    def _check_projection(self) -> None:
        projected = self._projected
        if projected is None or not self._global_index:
            return  # a local index fetches what it does not hold from the table
        roots = {str(path.elements[0]) for path in self._projection}
        missing = sorted(roots - projected)
        if missing:
            owner = f"{self._model.__name__} index" if self._model is not None else "index"
            names = ", ".join(repr(name) for name in missing)
            problem = (
                f"{self._index!r} does not hold {names} (see its projection), and DynamoDB refuses a "
                "projection of a global index that names them: add .hydrate() to read them from the full items, "
                "project what the index holds, or add the attribute to the index with Projection.include(...)"
            )
            raise validation_error(f"{owner} {problem}", [FieldError(missing[0], problem)])

    def _check_scan_filter(self, params: dict[str, Any]) -> None:
        """Refuses a scan filter of a local index that would never match.

        The scan's filter sees the items DynamoDB reads from the table only when the request
        returns them (``Select=ALL_ATTRIBUTES``, or a projection of an attribute the index does
        not hold); otherwise (``COUNT``, ``.hydrate()``, a projection of what it holds) it sees
        the index entries, where the other attributes are missing.
        """
        projected = self._projected
        if projected is None or self._filter is None or self._global_index or self._operation != "Scan":
            return  # queries and scans of global indexes are checked in filter()
        # With .hydrate(), the projection sent names the keys alone (see _params): nothing is fetched.
        fetched = params.get("select") == "ALL_ATTRIBUTES" or (
            "projection_expression" in params
            and not self._hydrate
            and not {str(path.elements[0]) for path in self._projection} <= projected
        )
        if not fetched:
            self._check_projected(self._filter)

    def limit(self, count: int) -> Self:
        """Returns at most ``count`` items in total (iteration, ``all()``, ``count()``, ``page()``)."""
        if count < 1:
            raise ValueError(f"limit must be at least 1, got {count}")
        return self._replace(limit=count)

    def page_size(self, count: int) -> Self:
        """Evaluates at most ``count`` items per request (DynamoDB's ``Limit``)."""
        if count < 1:
            raise ValueError(f"page_size must be at least 1, got {count}")
        return self._replace(page_size=count)

    def prefetch(self, pages: int = 1) -> Self:
        """Requests up to ``pages`` pages ahead of the page being read (iteration, ``pages()``, ``all()``).

        The request for the next page starts as soon as a page arrives, before it is hydrated,
        decoded and handed over, so its round trip overlaps with that work and with what the
        caller does with the page. Pages, cursors, limits and errors stay the same: a page's
        error is raised when iteration reaches it. When iteration stops early (``break``,
        ``first()``, a limit reached), the requests ahead are cancelled, and up to ``pages``
        pages may have been read for nothing: their read capacity is consumed.

        ``page()`` and ``count()`` make their requests one by one; parallel scans
        (``segments(n)``) overlap their segments already.

        Raises:
            ValueError: ``pages`` is less than 1.
        """
        if pages < 1:
            raise ValueError(f"prefetch needs at least 1 page, got {pages}")
        return self._replace(prefetch=pages)

    def on_decode_error(self, handler: DecodeErrorHandler) -> Self:
        """Gives stored items that do not decode to ``handler``, and goes on with the read.

        Without it, the first such item raises its ``ItemDecodeError``, before any item of its page
        is returned. With it, the read leaves the item out: it emits ``item.decode_failed`` and calls
        ``handler(error, item)`` with the ``ItemDecodeError`` (``.key``, ``.errors``, ``.model``) and
        the item as stored (a dict; what the read returned of it, for a projection). The handler
        may be async; what it returns is not used, and what it raises ends the read. It is called
        when the read decodes the item, before the items of its page are returned, for one item at
        a time (one per segment in a parallel scan).

        An item left out does not count toward ``limit()``, and a page's cursor is never past an
        item that was neither returned nor given to the handler. ``count()`` and ``exists()``
        decode nothing: they count such items. So do dict-level reads and projections to dicts,
        which never fail to decode.

        Example::

            async for user in users.scan().on_decode_error(lambda error, item: broken.append(error.key)):
                ...

        Raises:
            TypeError: ``handler`` is not callable.
        """
        check_decode_error_handler(handler)
        return self._replace(on_decode_error=handler)

    def consistent(self, consistent: bool = True) -> Self:
        """Strongly consistent reads (twice the read cost), like ``consistent=True``.

        Raises:
            ValidationError: The query or scan reads a global secondary index (eventually
                consistent only), as DynamoDB would answer.
        """
        self._check_consistent(consistent)
        return self._replace(consistent=consistent)

    def _check_consistent(self, consistent: bool) -> None:
        if consistent and self._global_index:
            owner = f"{self._model.__name__} index" if self._model is not None else "index"
            problem = (
                f"{self._index!r} is a global secondary index, which does not support consistent reads: "
                "remove consistent=True, or read the table or a local index"
            )
            raise validation_error(f"{owner} {problem}", [FieldError("consistent", problem)])

    def after(self, cursor: str | dict[str, Any] | None) -> Self:
        """Continues after a cursor (``page.cursor``) or a raw ``LastEvaluatedKey``.

        Raises:
            InvalidCursorError: The cursor is not one dynamoxy produced, or it continues a query of
                another partition (checked before any request: the partition comes from the query,
                never from the cursor). A cursor whose key is outside the query's sort key
                condition (its ``where()``, or a model query's entity prefix) raises it when the
                query runs, before its first request; a key condition given to a dict-level
                ``query()`` itself is left to DynamoDB, like that query's other keys.
        """
        keys = self._client._cursor_keys
        if isinstance(cursor, str):
            if keys:
                start = _open_cursor(keys, cursor, self._cursor_context())
            else:
                start, segment = _decode_cursor(cursor)
                if segment is not None and segment != self._segment:
                    index, total = segment
                    raise cursor_error(
                        f"it continues segment {index} of a parallel scan of {total} segments, "
                        f"not {self._segment_text()}; give a cursor only to the segment whose page returned it"
                    )
        else:
            start = cursor
        if start is not None and any(
            name not in start or request_identity(start[name]) != stored_identity(value)
            for name, value in _equalities(self._key_condition)
        ):
            raise cursor_error(
                "it continues a query of another partition (or of another table or index); "
                "give a cursor only to the query whose page returned it"
            )
        return self._replace(
            start=start, start_from_cursor=isinstance(cursor, str), cursor=cursor if isinstance(cursor, str) else None
        )

    def _segment_text(self) -> str:
        """What this reads, for messages: ``segment 1 of 2`` or ``a whole scan`` / ``a query``."""
        if self._segment is not None:
            return f"segment {self._segment[0]} of {self._segment[1]}"
        return "a whole scan" if self._operation == "Scan" else "a query"

    def _cursor_context(self) -> bytes:
        """What a sealed cursor of this read is bound to.

        The operation, the table (its name in DynamoDB), the index and the equalities of the key
        condition (the partition key, and a sort key value), which no builder changes, and the
        segment of a scan of one segment (:meth:`Scan.segment`, which opens the cursor again).
        """
        parts = [b"dynamoxy cursor v1", self._operation.encode(), self._table.encode(), (self._index or "").encode()]
        for name, value in sorted(_equalities(self._key_condition), key=lambda pair: pair[0]):
            parts.append(name.encode())
            parts.append(_identity_bytes(value))
        if self._segment is not None:
            parts.append(b"segment")
            parts.append(f"{self._segment[0]}/{self._segment[1]}".encode())
        return b"".join(_context_part(part) for part in parts)

    def _encode_cursor(self, key: dict[str, Any] | None) -> str | None:
        """The cursor of a page: sealed when the client has a ``cursor_secret``."""
        keys = self._client._cursor_keys
        if keys:
            return _seal_cursor(keys, key, self._cursor_context())
        return encode_cursor(key) if self._segment is None else _encode_segment_cursor(key, self._segment)

    def _first_start(self) -> dict[str, Any] | None:
        """The start key of the first request, checked when it came from a cursor.

        A cursor's key must fit the query's sort key condition (its ``where()``, or the entity
        prefix a model query adds), sealed or not: a key outside it is another query's.

        A cursor's key holds the key attributes of what this reads and no others: checked before
        the request where they are known without one (model reads; DynamoDB refuses others too,
        with a service error). Dict-level reads would need ``DescribeTable``, which a role allowed
        to read may not be, and leave the check to DynamoDB; sealed cursors hold what this read's
        pages returned.
        """
        start = self._start
        if start is None or not self._start_from_cursor:
            return start
        sort = self._where if self._where is not None else self._auto_sort
        if self._operation == "Query" and sort is not None and _outside_sort_condition(sort, start):
            # A cursor of another query of the partition (another entity's listing, another
            # range): DynamoDB refuses it with a ValidationException that no API maps to a cursor.
            raise cursor_error(
                "its key is outside this query's sort key condition, so another query returned it; "
                "give a cursor only to the query whose page returned it"
            )
        names = self._key_names
        if self._client._cursor_keys or not isinstance(names, tuple):
            return start
        if set(start) != set(names) or not self._holds_key_values(start):
            raise cursor_error(
                "it does not hold the key attributes of what this query reads; "
                "give a cursor only to the query whose page returned it"
            )
        return start

    def _holds_key_values(self, start: Mapping[str, Any]) -> bool:
        """Whether the values of a start key are of the types that the models' key attributes store, and not empty."""
        from dynamoxy.schema import schema_of

        schemas = [schema_of(model) for model in self._models]
        for name, value in start.items():
            spec = next((schema.attributes[name] for schema in schemas if name in schema.attributes), None)
            kind = _KEY_TYPES.get(spec.codec.key_type() or "") if spec is not None else None
            if kind is not None and (not isinstance(value, kind) or value in ("", b"") or isinstance(value, bool)):
                return False
        return True

    def _with_projection(self, *paths: Path[Any] | str, as_model: bool = False) -> _Reader[Any]:
        if not paths:
            raise ValueError("project() needs at least one attribute")
        projected = tuple(path_of(path) for path in paths)
        requested = frozenset(str(path.elements[0]) for path in projected)
        if self._models:
            from dynamoxy.schema import refuse_unstored, schema_of

            refuse_unstored(requested, [schema_of(model) for model in self._models], missing=True)
        if as_model:
            if self._decode_partial is None:
                raise TypeError("project(..., as_model=True) needs a model read (repository.query / repository.scan)")
            nested = [path.shown() for path in projected if len(path.elements) > 1]
            if nested:
                raise ValueError(
                    f"project(..., as_model=True) reads whole attributes into fields, not paths into them "
                    f"({', '.join(nested)}): project the attributes, or leave out as_model=True for dicts"
                )
            # A hydrate() before or after projects the full items.
            reader = self._replace(projection=projected, decode_page=None, as_model=True)
            reader._decode = self._decode_partial(requested)
            return reader
        reader = self._replace(projection=projected, decode_page=None, as_model=False)
        reader._decode = _projection_decoder(self._model, requested)  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
        return reader

    def hydrate(self) -> Self:
        """Fetches full items for index entries that hold only some attributes.

        For ``KEYS_ONLY`` / ``INCLUDE`` projections; uses ``BatchGetItem``, strongly consistent
        when the query is. Model queries only.
        """
        if self._hydrator is None:
            raise TypeError("hydrate() needs a model query (repository.query / repository.scan)")
        return self._replace(hydrate=True)

    # ---- execution ------------------------------------------------------------------------

    def _params(
        self,
        builder: ExpressionBuilder,
        start: dict[str, Any] | None,
        limit: int | None,
        key_names: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"table_name": self._table, "consistent_read": self._consistent}
        if self._index is not None:
            params["index_name"] = self._index
        key = self._key_condition
        sort = self._where if self._where is not None else self._auto_sort
        if sort is not None:
            key = sort if key is None else key & sort
        if key is not None:
            params["key_condition_expression"] = builder.condition(key)
        filters = [condition for condition in (self._auto_filter, self._filter) if condition is not None]
        if filters:
            params["filter_expression"] = builder.condition(filters[0] if len(filters) == 1 else and_(*filters))
        if self._projection and self._hydrate and key_names:
            # The attributes come from the full items: the index entries need their keys only
            # (a global index may hold none of the attributes, and DynamoDB refuses naming them).
            params["projection_expression"] = builder.projection(tuple(F(name) for name in key_names))
        elif self._projection:
            paths = self._projection
            if key_names:
                # Key attributes too, for cursors, client checks and hydration (see _fetch_page).
                roots = {path.elements[0] for path in paths}
                paths += tuple(F(name) for name in key_names if name not in roots)
            params["projection_expression"] = builder.projection(paths)
        elif self._select_all and not self._hydrate:
            params["select"] = "ALL_ATTRIBUTES"
        if limit is not None:
            # Also for a page_size() or limit() above it: no page holds that many items anyway.
            params["limit"] = min(limit, _MAX_REQUEST_LIMIT)
        if start is not None:
            params["exclusive_start_key"] = start
        return params

    def _request_limit(self, remaining: int | None, growth: int = 1) -> int | None:
        """DynamoDB's ``Limit`` for a request that should return ``remaining`` more items.

        Without a limit, ``page_size`` (DynamoDB's own pages when it is unset). With one, what the
        limit still needs, ``growth`` times over after pages that filters or checks left short (see
        :meth:`pages`), and at most ``page_size``: a filtered read with a limit does not evaluate a
        whole page (and pay for it) to return a few items.
        """
        if remaining is None:
            return self._page_size
        wanted = min(remaining * growth, _MAX_REQUEST_LIMIT)
        return wanted if self._page_size is None else min(self._page_size, wanted)

    async def _resolve_key_names(self) -> tuple[str, ...] | None:
        names = self._key_names
        if names is None or isinstance(names, tuple):
            return names
        resolved = await names()
        self._key_names = resolved
        return resolved

    async def _fetch(self, start: dict[str, Any] | None, limit: int | None) -> Page[T]:
        """One request: its page (see :meth:`_page_of`)."""
        return await self._page_of(await self._request(start, limit))

    def _item_checks(self) -> tuple[ItemCheck, ...]:
        return self._checks + self._where_checks if self._where is not None else self._checks

    def _counted_checks(self) -> tuple[ItemCheck, ...]:
        """The checks ``count()`` applies: those whose attributes the read returns.

        A check that names no attribute passes the entries that lack the one it checks, and a
        check of an attribute the index does not hold would see none: counts leave both to
        DynamoDB (``Select=COUNT``), as its filter already selected those entries.
        """
        projected = self._projected
        return tuple(
            check
            for check in self._item_checks()
            if check.attributes and (projected is None or projected.issuperset(check.attributes))
        )

    def _checked_attributes(self, checks: tuple[ItemCheck, ...]) -> tuple[str, ...]:
        """The attributes ``checks`` read that the read can return: those the index holds.

        An index entry lacks the others, as the checks expect of entries (a type attribute that
        an index created before dynamoxy projected it does not hold); a projection that named
        one would be refused by a global index and read the item from the table for a local one.
        """
        projected = self._projected
        names = dict.fromkeys(name for check in checks for name in check.attributes)
        return tuple(name for name in names if projected is None or name in projected)

    async def _request(
        self, start: dict[str, Any] | None, limit: int | None, *, segment: tuple[int, int] | None = None
    ) -> dict[str, Any]:
        """Sends one request of the read: its output (see :meth:`_page_of`)."""
        if self._projection and not self._hydrate:
            self._check_projection()
        if self._partial and not self._hydrate and not self._projection:
            owner = self._model.__name__ if self._model is not None else "the models"
            raise ValueError(
                f"index {self._index!r} does not hold every attribute of {owner} (see its projection), so its entries "
                "are not complete items: add .hydrate() to read the full items, or .project(...) to get dicts of the "
                "attributes it holds"
            )
        builder = ExpressionBuilder()
        checks = self._item_checks()
        # A projection reads the key attributes too when a limit may cut the page (its cursor),
        # when items are checked on the client (the sort key prefix that where() replaced), for
        # hydration (the table key) and for partial instances (their keys), and the attributes
        # the checks read (hydrated items are checked whole); the decoder of dicts leaves out
        # what was not asked for.
        names = (
            await self._resolve_key_names()
            if self._projection and (self._limit is not None or checks or self._hydrate or self._as_model)
            else None
        )
        if self._projection and checks and not self._hydrate:
            names = tuple(dict.fromkeys((*(names or ()), *self._checked_attributes(checks))))
        params = self._params(builder, start, limit, names)
        self._check_scan_filter(params)
        segment = segment or self._segment
        if segment is not None:
            params["segment"], params["total_segments"] = segment
        params.update(builder.arguments())
        if self._empty:
            return {"items": [], "count": 0, "scanned_count": 0, "last_evaluated_key": None, "consumed_capacity": None}
        return await self._client.call(self._method, self._operation, table=self._table, model=self._model, **params)

    async def _page_of(self, output: dict[str, Any], keep: int | None = None) -> Page[T]:
        """The page of a request's output: hydrated, checked, cut after ``keep`` items, decoded.

        Only the items the page returns are decoded (and run ``after_load`` hooks). A page cut
        short gets the key of its last item as its cursor, so that continuing from it skips
        nothing; its counts and capacity stay those of the request.
        """
        entries, items = await self._checked(output)
        last = output["last_evaluated_key"]
        if self._on_decode_error is not None:
            # The items up to the one that fills the page: those after it, that do not decode
            # too, are left to the page that continues from the cursor.
            decoded: list[T] = []
            taken = 0
            for item in items:
                if keep is not None and len(decoded) >= keep:
                    break
                taken += 1
                await self._decode_into(decoded, item)
            if taken < len(items):
                last = await self._key_after(entries[taken - 1], last)
        else:
            if keep is not None and len(items) > keep:
                items = items[:keep]
                last = await self._key_after(entries[keep - 1], last)
            decoded = self._decoded(items)
        capacity = output["consumed_capacity"]
        return Page(
            items=decoded,
            cursor=self._encode_cursor(last),
            count=output["count"],
            scanned_count=output["scanned_count"],
            consumed_capacity=ConsumedCapacity.from_core(capacity) if capacity else None,
            last_evaluated_key=last,
        )

    async def _checked(self, output: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """The items of a request's output, hydrated and checked, and the entries read for them.

        The entries are index entries for hydrated reads of an index, else the items themselves.
        """
        checks = self._item_checks()
        if self._projection and not self._hydrate:
            # A check that names no attribute is one of whole items: the entries may lack what it looks at.
            checks = tuple(check for check in checks if check.attributes)
        entries: list[dict[str, Any]] = output["items"]
        items = entries
        if self._hydrate and self._hydrator is not None and entries:
            full = await self._hydrator(entries, self._consistent)
            pairs = [(entry, item) for entry, item in zip(entries, full, strict=True) if item is not None]
            if checks:
                pairs = [(entry, item) for entry, item in pairs if all(check(item) for check in checks)]
            entries = [entry for entry, _ in pairs]
            items = [item for _, item in pairs]
        elif checks:
            entries = items = [item for item in entries if all(check(item) for check in checks)]
        return entries, items

    def _decoded(self, items: list[dict[str, Any]]) -> list[T]:
        """Stored items decoded (model reads run ``after_load`` hooks)."""
        decode_page = self._decode_page
        return decode_page(items) if decode_page is not None else [self._decode(item) for item in items]

    async def _decode_into(self, decoded: list[T], item: dict[str, Any]) -> None:
        """Decodes ``item`` into ``decoded``, or reports it (reads with :meth:`on_decode_error`)."""
        try:
            decoded.append(self._decode(item))
        except ItemDecodeError as error:
            handler = self._on_decode_error
            if handler is None:
                raise
            failure = error
        else:
            return
        # Outside the except block: what the handler raises is not raised "during" the decode error.
        emit_decode_error(self._client, failure, table=self._table, operation=self._operation)
        await maybe_await(handler(failure, item))

    async def _key_after(self, entry: dict[str, Any], last: dict[str, Any] | None) -> dict[str, Any]:
        """The start key that continues right after ``entry``: the last item of a page cut at a limit.

        ``last`` is the request's ``LastEvaluatedKey``, whose names are the key attributes when the
        read does not know them.
        """
        names = await self._resolve_key_names()
        if not names and last is not None:
            names = tuple(last)
        key = {name: entry[name] for name in names or () if name in entry}
        if not names or len(key) != len(names):
            raise TypeError(
                "cannot tell where a page cut short by limit() ends: the key attributes of the items are unknown"
            )
        return key

    async def page(self) -> Page[T]:
        """One request (and those of ``hydrate()``): up to ``page_size`` (or ``limit``) evaluated items.

        A page can be empty while ``cursor`` is set (a filter removed every item read).
        """
        if self._segments is not None:
            raise TypeError("page() reads one segment: use .segment(index, total) instead of .segments(n)")
        limit = self._limit
        request = self._page_size if limit is None else min(self._page_size or limit, limit)
        return await self._fetch(self._first_start(), request)

    async def pages(self) -> AsyncGenerator[Page[T]]:
        """Every page, in order (stops early when ``limit`` items were returned).

        The last page is cut at the limit; its cursor continues right after its last item.
        """
        if self._segments is not None:
            raise TypeError("pages() reads one segment: use .segment(index, total) instead of .segments(n)")
        remaining = self._limit
        start = self._first_start()
        growth = 1
        ahead = _ReadAhead(self, start, remaining, self._prefetch) if self._prefetch else None
        cancelled = False
        try:
            while True:
                request = self._request_limit(remaining, growth)
                output = None
                if ahead is not None:
                    taken = await ahead.next()
                    if taken is not None and taken[0] == request:
                        output = taken[1]
                    elif taken is not None:
                        # Checks on the client removed items, so this request asks for another
                        # Limit than the page needs: the pages would differ. Read one by one.
                        await ahead.close()
                        ahead = None
                if output is None:  # no read-ahead, or it stopped: the request is made here
                    output = await self._request(start, request)
                page = await self._page_of(output, remaining)
                if remaining is not None and len(page.items) >= remaining:
                    yield page  # cut at the limit (see _page_of)
                    return
                yield page
                if remaining is not None:
                    remaining -= len(page.items)
                if page.last_evaluated_key is None:
                    return
                if len(page.items) < page.scanned_count:
                    growth = min(growth * _GROWTH, _MAX_REQUEST_LIMIT)
                start = page.last_evaluated_key
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if ahead is not None:
                await ahead.close(cancelled=cancelled)

    async def __aiter__(self) -> AsyncGenerator[T]:
        if self._segments is not None:
            async with contextlib.aclosing(self._parallel()) as parallel:
                async for item in parallel:
                    yield item
            return
        async with contextlib.aclosing(self.pages()) as pages:
            async for page in pages:
                for item in page.items:
                    yield item

    async def _parallel(self) -> AsyncGenerator[T]:
        total = self._segments
        assert total is not None
        if self._start is not None:
            raise TypeError(
                "a parallel scan reads every segment from its start: continue one segment with "
                ".segment(index, total).after(cursor) instead of .segments(n)"
            )
        # At most `concurrency` segments are read at once: each worker reads one segment to its
        # end, then takes the next one nobody read, so `total` is the scan's split, not its fan-out.
        split: int = total  # narrowed for the closures below
        workers = min(total, self._concurrency)
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue(maxsize=max(workers * 4, 16))
        limit = self._limit
        claimed = 0  # the items the segments decoded and queued: at most the limit
        segments = iter(range(total))
        stopping = False  # set by the consumer before it cancels the workers
        # What ended a worker, recorded before it is queued: when the other segments fill the
        # limit first, it sits behind the last item, or its worker waits to queue it.
        failures: list[BaseException] = []

        async def worker() -> None:
            nonlocal claimed
            try:
                for segment in segments:
                    if limit is not None and claimed >= limit:
                        break
                    await read(segment)
            except asyncio.CancelledError as error:
                if stopping:
                    # The consumer stopped: nobody reads the queue any more. A second cancel
                    # request still outstanding is another's (middleware runs in this task),
                    # made before the consumer's; one that middleware withdrew (an expired
                    # asyncio.timeout() it handles) is not counted.
                    task = asyncio.current_task()
                    if task is not None and task.cancelling() > 1:
                        failures.append(error)
                    raise
                # Anything else that cancelled this task, or a request that raised another
                # task's cancellation: the consumer raises it.
                failures.append(error)
                await queue.put(("error", error))
                return
            except BaseException as error:  # noqa: BLE001 - forwarded to the consumer
                failures.append(error)
                await queue.put(("error", error))
                return
            await queue.put(("done", None))

        async def read(segment: int) -> None:
            # The segments share the limit: each request asks for what the scan still needs, and a
            # page decodes only what the others have not taken meanwhile, so the scan decodes (and
            # runs after_load hooks for) no item it does not return.
            nonlocal claimed
            start: dict[str, Any] | None = None
            growth = 1
            while limit is None or claimed < limit:
                remaining = None if limit is None else limit - claimed
                output = await self._request(start, self._request_limit(remaining, growth), segment=(segment, split))
                _, items = await self._checked(output)
                found = len(items)
                if self._on_decode_error is None:
                    kept = items if limit is None else items[: limit - claimed]
                    claimed += len(kept)  # no await since `limit - claimed` was read: no other segment ran
                    for item in self._decoded(kept):
                        await queue.put(("item", item))
                else:
                    # One by one, claiming the items that decode: one that does not leaves its place
                    # in the limit to the next, also of another segment.
                    found = 0
                    for item in items:
                        if limit is not None and claimed >= limit:
                            break
                        decoded: list[T] = []
                        await self._decode_into(decoded, item)  # awaits nothing for an item that decodes
                        if decoded:
                            found += 1
                            claimed += 1
                            await queue.put(("item", decoded[0]))
                start = output["last_evaluated_key"]
                if start is None:
                    break
                if found < output["scanned_count"]:
                    growth = min(growth * _GROWTH, _MAX_REQUEST_LIMIT)

        tasks = [asyncio.get_running_loop().create_task(worker()) for _ in range(workers)]
        remaining = self._limit
        finished = 0
        complete = False  # the scan reached its limit
        cancelled = False
        try:
            while finished < workers:
                kind, value = await queue.get()
                if kind == "done":
                    finished += 1
                elif kind == "error":
                    raise value
                else:
                    yield value
                    if remaining is not None:
                        remaining -= 1
                        if remaining == 0 and self._on_decode_error is None:
                            complete = True
                            return
                        # With a handler, the segments end by themselves (the limit is claimed):
                        # returning would cancel a handler another segment is running.
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            stopping = True
            for task in tasks:
                cancel_unneeded(task, cancelled=cancelled)
            await asyncio.gather(*tasks, return_exceptions=True)
            # The other segments filled the limit after a segment met an error or a cancellation
            # that is not this reader's: raise it rather than drop it, as a read without
            # background tasks would have.
            if complete and failures:
                raise failures[0]

    async def first(self) -> T | None:
        """The first item, or ``None``."""
        reader = self.limit(1)
        if self._segments is not None:
            # Read to the limit, as all() does: what ended another segment before the first item
            # came (middleware that cancels or raises) is raised, not dropped, and a decode error
            # handler another segment is running is not cancelled.
            items = await reader.all()
            return items[0] if items else None
        async with contextlib.aclosing(reader.pages()) as pages:
            async for page in pages:
                if page.items:
                    return page.items[0]
        return None

    async def one(self) -> T:
        """The only item.

        Raises:
            ItemNotFoundError: Nothing matched.
            ValueError: More than one item matched.
        """
        items = [item async for item in self.limit(2)]
        if not items:
            from dynamoxy.errors import ItemNotFoundError

            raise ItemNotFoundError(f"no item matched {self!r}", model=self._model)
        if len(items) > 1:
            raise ValueError(f"more than one item matched {self!r}")
        return items[0]

    async def all(self) -> list[T]:
        """Every item (follows every page; mind the size of what you ask for)."""
        if self._segments is not None:
            return [item async for item in self]
        items: list[T] = []
        async for page in self.pages():
            items.extend(page.items)
        return items

    async def count(self) -> int:
        """The number of matching items (``Select=COUNT``; reads every page, returns no items).

        With ``limit(n)``, it counts to ``n`` and reads what that takes, as iterating does.

        DynamoDB counts what matches the key condition and the filters. A read whose items
        dynamoxy checks on the client, for a condition on a key attribute of what a query reads
        (where DynamoDB refuses filters: the prefix of a model's sort keys once ``where()``
        replaced it, the entities of a collection that mixes entity names and sort key
        prefixes), reads the keys and the attributes the checks need instead, which consumes the
        same read capacity, and counts the items that pass, as iterating it returns them.
        """
        if self._projection:
            # A count returns no attributes: a projection's names would be unused in the request.
            return await self._replace(projection=()).count()
        if self._segments is not None:
            if self._start is not None:
                raise TypeError(
                    "a parallel scan counts every segment from its start: count one segment with "
                    ".segment(index, total).after(cursor) instead of .segments(n)"
                )
            total_segments = self._segments
            segments = iter(range(total_segments))
            total = 0

            async def counter() -> None:
                # One segment after another, as iteration reads them (see _parallel).
                nonlocal total
                for segment in segments:
                    counted = await self._replace(segments=None, segment=(segment, total_segments)).count()
                    total += counted  # after the await: `total += await ...` would read total before it

            loop = asyncio.get_running_loop()
            counters = [loop.create_task(counter()) for _ in range(min(total_segments, self._concurrency))]
            cancelled = False
            try:
                await asyncio.gather(*counters)  # the first error itself, as iterating raises it
            except asyncio.CancelledError:
                cancelled = True
                raise
            finally:
                for task in counters:
                    cancel_unneeded(task, cancelled=cancelled)
                await asyncio.gather(*counters, return_exceptions=True)
            return min(total, self._limit) if self._limit is not None else total
        checks = self._counted_checks()
        # The keys and what the checks read, of each item (index entries are checked as the index
        # holds them, not hydrated); whole items where the keys are unknown.
        names = (
            tuple(dict.fromkeys((*(await self._resolve_key_names() or ()), *self._checked_attributes(checks))))
            if checks
            else ()
        )
        total = 0
        start = self._first_start()
        growth = 1
        while True:
            builder = ExpressionBuilder()
            # What the limit still needs, as iteration requests it.
            remaining = self._limit - total if self._limit is not None else None
            params = self._params(builder, start, self._request_limit(remaining, growth))
            if self._segment is not None:
                params["segment"], params["total_segments"] = self._segment
            if checks:
                params.pop("select", None)
                if names:
                    params["projection_expression"] = builder.projection(tuple(F(name) for name in names))
            else:
                params["select"] = "COUNT"
            self._check_scan_filter(params)
            if self._empty:
                return 0
            params.update(builder.arguments())
            output = await self._client.call(
                self._method, self._operation, table=self._table, model=self._model, **params
            )
            if checks:
                found = sum(1 for item in output["items"] if all(check(item) for check in checks))
            else:
                found = output["count"]
            total += found
            if found < output["scanned_count"]:
                growth = min(growth * _GROWTH, _MAX_REQUEST_LIMIT)
            if self._limit is not None and total >= self._limit:
                return self._limit
            start = output["last_evaluated_key"]
            if start is None:
                return total

    async def exists(self) -> bool:
        """Whether at least one item matches (model reads read the keys only: nothing is decoded)."""
        names = self._key_names
        if isinstance(names, tuple) and names:
            # The keys of the entries: no hydration (project() keeps a hydrate() before it).
            return await self.limit(1)._replace(hydrate=False)._with_projection(*names).first() is not None
        return await self.first() is not None


class _ReadAhead:
    """The requests of a read made ahead of the pages its reader hands over (see ``prefetch()``).

    A task sends the requests in order, each as soon as the previous answer gives its start
    key, at most ``depth`` ahead of the page the reader works on: a slot is taken for each
    request, and the reader frees one when it asks for its next page. The task stops at the
    last page, after an error (which the reader raises when it reaches it), and when the items
    returned reach the read's limit. It counts the items requests return, where the reader
    counts those left after its checks on the client (``where()`` prefixes, hydrated items
    deleted meanwhile): the reader uses an answer only when its request had the ``Limit`` the
    reader would have sent, and makes the requests itself otherwise.
    """

    def __init__(self, reader: _Reader[Any], start: dict[str, Any] | None, remaining: int | None, depth: int) -> None:
        self._outputs: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        self._slots = asyncio.Semaphore(depth + 1)  # the page being read, and those ahead of it
        self._taken = False
        self._ended = False
        self._closing = False  # set by close() before it cancels the task
        self._task = asyncio.get_running_loop().create_task(self._run(reader, start, remaining))

    async def _run(self, reader: _Reader[Any], start: dict[str, Any] | None, remaining: int | None) -> None:
        growth = 1
        try:
            while True:
                await self._slots.acquire()
                limit = reader._request_limit(remaining, growth)
                output = await reader._request(start, limit)
                self._outputs.put_nowait(("output", (limit, output)))
                last, count = output["last_evaluated_key"], len(output["items"])
                if last is None:
                    break
                if remaining is not None:
                    remaining -= count
                    if remaining <= 0:
                        break
                if count < output["scanned_count"]:
                    growth = min(growth * _GROWTH, _MAX_REQUEST_LIMIT)
                start = last
        except asyncio.CancelledError as error:
            if self._closing:
                raise  # the reader stopped
            # Anything else that cancelled this task (middleware runs in it), or a request that
            # raised another task's cancellation: the reader raises it when it reaches this page.
            self._outputs.put_nowait(("error", error))
            return
        except BaseException as error:  # noqa: BLE001 - raised by the reader when it reaches this page
            self._outputs.put_nowait(("error", error))
            return
        self._outputs.put_nowait(("end", None))

    async def next(self) -> tuple[int | None, dict[str, Any]] | None:
        """The ``Limit`` and the output of the next request, or ``None`` once the requests ahead stopped.

        Raises:
            Exception: The error of the next request.
        """
        if self._ended:
            return None
        if self._taken:
            self._slots.release()  # the reader is done with its page
        self._taken = True
        kind, value = await self._outputs.get()
        if kind == "output":
            return value
        self._ended = True
        if kind == "error":
            raise value
        return None

    async def close(self, *, cancelled: bool = False) -> None:
        """Cancels the requests ahead (``cancelled``: as their reader was)."""
        self._closing = True
        cancel_unneeded(self._task, cancelled=cancelled)
        await asyncio.gather(self._task, return_exceptions=True)


class Query[T](_Reader[T]):
    """A query of one partition (of the table or an index)."""

    _operation = "Query"
    _method = "query"

    def descending(self) -> Self:
        """Highest sort keys first (``ScanIndexForward=false``)."""
        return self._replace(forward=False)

    def ascending(self) -> Self:
        """Lowest sort keys first (the default)."""
        return self._replace(forward=True)

    def reverse(self) -> Self:
        """Reverses the sort order."""
        return self._replace(forward=not self._forward)

    def where(self, *conditions: Condition[T]) -> Self:
        """Adds the sort key condition to the key condition.

        Allowed: ``=``, ``<``, ``<=``, ``>``, ``>=``, ``between`` or ``begins_with`` on the sort key,
        one per query (DynamoDB takes one sort key condition). It replaces the ``begins_with`` that
        model queries add for templated sort keys with a constant prefix
        (``orders.query(Order.customer_id.eq("c1")).where(Order.sk.begins_with("ORDER#2026"))``).
        Conditions on other attributes go in :meth:`filter`.

        Raises:
            ValidationError: Before any request, a condition DynamoDB refuses in a key condition,
                with a message that says what to write instead: on another attribute than the
                sort key of what a model query reads (the partition key, a field that is no key,
                or the sort key of an index queried without ``index=``), with another operator
                (``is_in()``, ``!=``, ``contains()``, ``|``, ``~``, several joined with ``&``),
                ``begins_with()`` on a number, or ``between()`` with its lower bound above its
                upper bound (the bounds stay out of the message). Also when the query has a sort
                key condition already (a ``where()`` before, or a sort key value given to
                ``query()``), or several conditions are given: combine bounds with ``between()``.
                ``.errors`` holds a :class:`FieldError` for the field.
        """
        checked = [self._checked_condition(condition) for condition in conditions]
        if not checked:
            return self
        owner = self._owner()
        if len(checked) > 1 or self._where is not None or self._explicit_sort:
            raise _refused(
                owner,
                "where",
                "where",
                "a query takes one sort key condition (DynamoDB allows one): combine bounds with between(), "
                "and give either a sort key value to query() or a where() condition",
            )
        condition = checked[0]
        assert condition is not None
        taken = (attribute_roots(self._key_condition) if self._key_condition is not None else None) or set()
        _check_key_condition(owner, condition, self._keys, taken)
        _check_between_bounds(owner, "where", condition)
        return self._replace(where=condition)

    @overload
    def project(self, *paths: Path[Any] | str, as_model: Literal[False] = False) -> Query[dict[str, Any]]: ...
    @overload
    def project(self, *paths: Path[Any] | str, as_model: Literal[True]) -> Query[T]: ...
    def project(self, *paths: Path[Any] | str, as_model: bool = False) -> Query[Any]:
        """Returns only these attributes: as dicts (by field name for model queries), or as partial instances.

        With ``as_model=True`` (model queries), each item is an instance of the model that holds
        the attributes read (and the keys, always read), so its properties and methods work:
        the fields left out take what a missing attribute reads as (``None``, an empty set,
        their default), and required ones, and those whose default is made from other fields, stay
        unset (reading them raises ``AttributeError``).
        Such an instance is bound but not loaded: ``update()``, ``delete()`` and ``refresh()``
        work by the key it was read with (``update()`` and ``refresh()`` leave it complete),
        while ``create()``, ``put()``, ``save()``, upserts and ``copy()`` refuse it, since they
        would store defaults for the fields it did not read. ``after_load`` hooks do not run for
        it.

        Raises:
            ValueError: ``as_model=True`` with a path into an attribute (``Order.lines[0]``).
            TypeError: ``as_model=True`` on a read that is not of a model (``client.table(...)``).
        """
        return self._with_projection(*paths, as_model=as_model)  # type: ignore[return-value]  # ty: ignore[invalid-explicit-return]

    def _params(
        self,
        builder: ExpressionBuilder,
        start: dict[str, Any] | None,
        limit: int | None,
        key_names: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        params = super()._params(builder, start, limit, key_names)
        params["scan_index_forward"] = self._forward
        return params


class Scan[T](_Reader[T]):
    """A scan of a whole table or index."""

    _operation = "Scan"
    _method = "scan"

    def segments(self, total: int, *, concurrency: int = DEFAULT_SEGMENT_CONCURRENCY) -> Self:
        """Reads the scan as ``total`` segments, ``concurrency`` of them at once (iteration, ``all()`` and ``count()``).

        ``total`` splits the table; ``concurrency`` bounds the Scan requests in flight (one per
        segment being read), whatever ``total`` is. Choose both in code or configuration, never from
        a request: each segment costs at least one request.

        Raises:
            ValueError: ``total`` is not between 1 and 1,000,000, or ``concurrency`` is below 1.
        """
        if not 1 <= total <= MAX_SEGMENTS:
            raise ValueError(f"segments must be between 1 and {MAX_SEGMENTS}, got {total}")
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ValueError(f"concurrency must be a positive int, got {concurrency!r}")
        return self._replace(segments=total, segment=None, concurrency=concurrency)

    def segment(self, index: int, total: int) -> Self:
        """Reads one segment of a parallel scan (to spread a scan over workers).

        A page's cursor continues only this segment (``.segment(index, total).after(cursor)``): it
        records the segment, or binds it when the client seals cursors, and ``after()`` refuses it
        for another segment or a whole scan.

        Raises:
            ValueError: ``total`` is not between 1 and 1,000,000, or ``index`` not below it.
            InvalidCursorError: A cursor given to :meth:`after` before does not continue this segment.
        """
        if not 1 <= total <= MAX_SEGMENTS:
            raise ValueError(f"total segments must be between 1 and {MAX_SEGMENTS}, got {total}")
        if not 0 <= index < total:
            raise ValueError(f"segment index must be in [0, {total}), got {index}")
        reader = self._replace(segment=(index, total), segments=None)
        # The cursor is checked against the segment it now continues.
        return reader.after(self._cursor) if self._cursor is not None else reader

    @overload
    def project(self, *paths: Path[Any] | str, as_model: Literal[False] = False) -> Scan[dict[str, Any]]: ...
    @overload
    def project(self, *paths: Path[Any] | str, as_model: Literal[True]) -> Scan[T]: ...
    def project(self, *paths: Path[Any] | str, as_model: bool = False) -> Scan[Any]:
        """Returns only these attributes: as dicts (by field name for model scans), or as partial instances.

        ``as_model=True`` works as for queries (see :meth:`Query.project`): instances that hold
        the attributes read, for aggregations over many items that need the model's properties.

        Raises:
            ValueError: ``as_model=True`` with a path into an attribute.
            TypeError: ``as_model=True`` on a read that is not of a model.
        """
        return self._with_projection(*paths, as_model=as_model)  # type: ignore[return-value]  # ty: ignore[invalid-explicit-return]


class CollectionQuery[T](Query[T]):
    """A query of a collection (``client.collection(Customer, Order).query(...)``), of several models.

    Its ``filter()`` and ``where()`` take conditions of any model, and of several combined
    (``(Order.status == "paid") | (Customer.name == "Ada")``): a model's own query takes only its own.
    """

    if TYPE_CHECKING:  # Query's at runtime

        @override
        def filter(self, *conditions: Condition[Any]) -> Self: ...
        @override
        def where(self, *conditions: Condition[Any]) -> Self: ...


class CollectionScan[T](Scan[T]):
    """A scan of a collection, of several models: its ``filter()`` takes conditions of any model."""

    if TYPE_CHECKING:  # Scan's at runtime

        @override
        def filter(self, *conditions: Condition[Any]) -> Self: ...


def _projection_decoder(
    model: type[Any] | None, requested: frozenset[str]
) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """Decodes projected items, leaving out the key attributes dynamoxy added for cursors."""
    if model is None:
        return lambda item: {attribute: value for attribute, value in item.items() if attribute in requested}

    from dynamoxy.schema import schema_of

    schema = schema_of(model)

    def decode(item: dict[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for attribute, raw in item.items():
            if attribute not in requested:
                continue
            spec = schema.attributes.get(attribute)
            if spec is None:
                result[attribute] = raw
                continue
            try:
                result[spec.name] = spec.codec.decode(raw)
            except Exception:  # noqa: BLE001 - partial documents keep their raw form
                result[spec.name] = raw
        return result

    return decode
