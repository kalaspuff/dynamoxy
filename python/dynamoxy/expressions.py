"""Expressions: conditions, updates and projections, built from attributes instead of strings.

Model attributes are paths (``User.age``, ``User.address["city"]``); :func:`F` makes a path from a
name for dict-level work. Comparing a path builds a :class:`Condition`; combine conditions with
``&``, ``|`` and ``~`` (not ``and``/``or``/``not``)::

    (User.status == "active") & (User.age >= 18) & User.email.exists()
    User.tags.contains("admin") | ~User.banned.exists()

Paths also build update actions::

    User.visits.add(1)
    User.name.set("Ada")
    User.score.set(User.score + 10)
    User.nickname.remove()
    User.history.append(["login"])

Values are encoded with the attribute's codec (a ``datetime`` attribute compares ISO strings),
and every name and value becomes a placeholder, so reserved words and special characters never
need escaping. :class:`ExpressionBuilder` compiles everything for one request.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Generic, Literal, Never, Protocol, TypeVar, cast, overload, override

from dynamoxy._utils import MISSING, negated
from dynamoxy.errors import ValidationError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence
    from datetime import timedelta
    from decimal import Decimal

    from typing_extensions import TypeVar as DefaultTypeVar

_T = TypeVar("_T")
# The model a path, condition or update action belongs to (``User.visits`` is a ``Path[int, User]``):
# a model's writes and reads take only its own (ADR 0045). It defaults to ``Any``, so that
# ``Condition``, ``UpdateAction`` and ``Path[int]`` written without it (in annotations of
# applications too) mean any model's. Type parameter defaults (PEP 696) are Python 3.13 syntax and
# typing.TypeVar takes ``default=`` only from 3.13: type checkers read typing_extensions' TypeVar,
# which they all ship stubs of, and the runtime needs none. Contravariant: an action or condition
# of a model is one of its subclasses too.
if TYPE_CHECKING:
    _O = DefaultTypeVar("_O", contravariant=True, default=Any)
else:
    _O = TypeVar("_O", contravariant=True)

__all__ = [
    "Condition",
    "ExpressionBuilder",
    "F",
    "KeyValue",
    "Operand",
    "Path",
    "UpdateAction",
    "and_",
    "attr",
    "condition",
    "not_",
    "or_",
]


class ValueEncoder(Protocol):
    """What a path needs from a codec: turn a Python value into a storable value."""

    def encode(self, value: Any) -> Any:
        """Encodes ``value`` for storage."""
        ...

    def element(self) -> ValueEncoder | None:
        """The encoder of collection elements (lists and sets), if known."""
        ...

    def member(self, key: str) -> ValueEncoder | None:
        """The encoder of a map member, if known."""
        ...


def _members_are_fields(encoder: ValueEncoder) -> bool:
    """Whether ``encoder``'s map members are fields (a codec of documents; see ``Codec.members_are_fields``)."""
    check = getattr(encoder, "members_are_fields", None)
    return bool(check()) if callable(check) else False


def is_field_step(parent: ValueEncoder | None, key: str | int, encoder: ValueEncoder | None) -> bool:
    """Whether a step to ``key`` (from a value of codec ``parent`` to one of codec ``encoder``) is shown.

    A list index is shown, and so is a field of a document that its codec declares (also below a
    map's key: ``notes.<key>.city``); a map's key, or a member the codec does not know, is not.
    """
    if isinstance(key, int):
        return True
    return parent is not None and encoder is not None and _members_are_fields(parent)


class ExpressionBuilder:
    """Allocates placeholders and compiles the expressions of one request.

    Example::

        builder = ExpressionBuilder()
        condition = builder.condition(User.age >= 18)  # "#a0 >= :v0"
        builder.names  # {"#a0": "age"}
        builder.values  # {":v0": 18}
    """

    def __init__(self, *, shows: bool = False) -> None:
        #: Compiles for a message or ``repr()``, not for a request.
        self._shows = shows
        self.names: dict[str, str] = {}
        self.values: dict[str, Any] = {}
        self._name_ids: dict[str, str] = {}

    def name(self, attribute: str) -> str:
        """The placeholder for an attribute name (the same name reuses its placeholder)."""
        placeholder = self._name_ids.get(attribute)
        if placeholder is None:
            placeholder = f"#a{len(self._name_ids)}"
            self._name_ids[attribute] = placeholder
            self.names[placeholder] = attribute
        return placeholder

    def path(self, path: Path[Any]) -> str:
        """A document path with placeholders (``#a0.#a1[2]``).

        Raises:
            ValidationError: It is of a model's field that items do not store (``from_key``).
        """
        if path._field is not None and not self._shows:
            path._field.check_stored()
        elements = path._elements
        if len(elements) == 1:  # a top-level attribute (always a name)
            return self.name(elements[0])  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        parts: list[str] = []
        for element in elements:
            if isinstance(element, int):
                parts.append(f"[{element}]")
            else:
                parts.append(("." if parts else "") + self.name(element))
        return "".join(parts)

    def value(self, value: Any) -> str:
        """The placeholder for a value."""
        placeholder = f":v{len(self.values)}"
        self.values[placeholder] = value
        return placeholder

    def condition(self, condition: Condition | None) -> str | None:
        """Compiles a condition (``None`` stays ``None``)."""
        return None if condition is None else condition.compile(self)

    def update(self, actions: Sequence[UpdateAction]) -> str | None:
        """Compiles update actions into an update expression (``None`` when there are none).

        Raises:
            ValueError: Two actions write the same path, or one path is inside another.
        """
        if not actions:
            return None
        written: dict[Any, Any] = {}
        for action in actions:
            path = action.path
            other = _claim(written, path)
            if other is not None:
                raise ValueError(
                    f"two update actions write overlapping paths: {other.shown()} and {path.shown()}; "
                    "combine them into one action"
                )
        sections: dict[str, list[str]] = {"SET": [], "REMOVE": [], "ADD": [], "DELETE": []}
        for action in actions:
            sections[action.kind].append(action.compile(self))
        return " ".join(f"{kind} {', '.join(parts)}" for kind, parts in sections.items() if parts)

    def projection(self, paths: Iterable[Path[Any] | str]) -> str | None:
        """Compiles a projection expression (``None`` when empty)."""
        if isinstance(paths, str):
            raise TypeError(f"projection takes a list of attribute names, not one str: write [{paths!r}]")
        compiled = [self.path(path if isinstance(path, Path) else F(path)) for path in paths]
        return ", ".join(compiled) if compiled else None

    def raw(self, text: str, names: Mapping[str, str], values: Mapping[str, Any]) -> str:
        """Includes a hand-written expression, renaming its placeholders to avoid clashes."""

        def rename(match: re.Match[str]) -> str:
            token = match.group(0)
            if token.startswith("#"):
                if token not in names:
                    raise ValueError(f"expression {text!r} uses {token} but names= does not define it")
                return self.name(names[token])
            if token not in values:
                raise ValueError(f"expression {text!r} uses {token} but values= does not define it")
            return self.value(values[token])

        return re.sub(r"[#:][A-Za-z0-9_]+", rename, text)

    def arguments(self) -> dict[str, Any]:
        """``expression_attribute_names`` / ``expression_attribute_values`` keyword arguments."""
        arguments: dict[str, Any] = {}
        if self.names:
            arguments["expression_attribute_names"] = dict(self.names)
        if self.values:
            arguments["expression_attribute_values"] = dict(self.values)
        return arguments


def _claim(written: dict[Any, Any], path: Path[Any]) -> Path[Any] | None:
    """Adds ``path`` to the paths of an update: the first of them that overlaps it, if any.

    ``written`` holds the paths by their steps, a dict for each: an update may write as many members
    of a map as a client sent, so comparing each path with each other would block the event loop.
    A path itself is held where its last step leads.
    """
    at = written
    *steps, last = [
        # Hashed as text, with a random key: a client could choose numbers that collide.
        step if isinstance(step, str) else (str(step),)
        for step in path.elements
    ]
    for step in steps:
        at = at.setdefault(step, {})
        if isinstance(at, Path):
            return at
    if last not in at:
        at[last] = path
        return None
    found = at[last]
    while not isinstance(found, Path):  # the first path below this one
        found = next(iter(found.values()))
    return found


class Operand:
    """A value in an expression: a path, a literal, ``size()``, arithmetic or a function."""

    __slots__ = ()

    def compile(self, builder: ExpressionBuilder) -> str:
        """Renders the operand."""
        raise NotImplementedError

    def __add__(self, other: Any) -> Operand:
        return Arithmetic(self, "+", _operand(other, None))

    def __sub__(self, other: Any) -> Operand:
        return Arithmetic(self, "-", _operand(other, None))


class Value(Operand):
    """A literal value (already encoded)."""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value: Any = value

    def compile(self, builder: ExpressionBuilder) -> str:
        return builder.value(self.value)

    def __repr__(self) -> str:
        return f"Value({self.value!r})"


class ModelValue(Value):
    """A value that a pydantic ``RootModel`` has validated: its validators must not run on it again."""

    __slots__ = ()


def encoded_value(encoder: object, encoded: Any) -> Value:
    """The operand of a value that ``encoder`` has validated and encoded."""
    return (ModelValue if getattr(encoder, "by_model", False) else Value)(encoded)


class Size(Operand, Generic[_O]):  # noqa: UP046 - _O has a default (see there)
    """``size(path)``."""

    __slots__ = ("path",)

    def __init__(self, path: Path[Any]) -> None:
        self.path: Path[Any] = path

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"size({builder.path(self.path)})"

    def _compare(self, operator: str, other: Any) -> Condition:
        return Compare(self, operator, _operand(other, None))

    def __eq__(self, other: object) -> Condition[_O]:  # type: ignore[override]  # ty: ignore[incompatible-method-override]
        return self._compare("=", other)

    def __ne__(self, other: object) -> Condition[_O]:  # type: ignore[override]  # ty: ignore[incompatible-method-override]
        return self._compare("<>", other)

    def __lt__(self, other: int) -> Condition[_O]:
        return self._compare("<", other)

    def __le__(self, other: int) -> Condition[_O]:
        return self._compare("<=", other)

    def __gt__(self, other: int) -> Condition[_O]:
        return self._compare(">", other)

    def __ge__(self, other: int) -> Condition[_O]:
        return self._compare(">=", other)

    @override
    def __hash__(self) -> int:
        return object.__hash__(self)

    def between(self, low: int, high: int) -> Condition[_O]:
        """``size(path) BETWEEN low AND high``."""
        return Between(self, Value(low), Value(high))


class Arithmetic(Operand):
    """``a + b`` or ``a - b`` (``SET`` values only)."""

    __slots__ = ("left", "operator", "right")

    def __init__(self, left: Operand, operator: Literal["+", "-"], right: Operand) -> None:
        self.left: Operand = left
        self.operator = operator
        self.right: Operand = right

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"{self.left.compile(builder)} {self.operator} {self.right.compile(builder)}"


class IfNotExists(Operand):
    """``if_not_exists(path, default)`` (``SET`` values only)."""

    __slots__ = ("default", "path")

    def __init__(self, path: Path[Any], default: Operand) -> None:
        self.path: Path[Any] = path
        self.default: Operand = default

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"if_not_exists({builder.path(self.path)}, {self.default.compile(builder)})"

    # What is added to the attribute's value, or to the default, is checked as ``path + n`` checks it.
    @override
    def __add__(self, other: Any) -> Operand:
        return Arithmetic(self, "+", self.path._value(other))

    @override
    def __sub__(self, other: Any) -> Operand:
        return Arithmetic(self, "-", self.path._value(other))


class ListAppend(Operand):
    """``list_append(a, b)`` (``SET`` values only)."""

    __slots__ = ("first", "second")

    def __init__(self, first: Operand, second: Operand) -> None:
        self.first: Operand = first
        self.second: Operand = second

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"list_append({self.first.compile(builder)}, {self.second.compile(builder)})"


def stored_literals(operand: Operand | None) -> list[tuple[Any, bool]]:
    """The encoded values that a ``SET`` of ``operand`` stores as they are.

    Each with whether it is a part of the list stored (it is appended to one); appending nothing changes nothing.
    """
    if isinstance(operand, Value):
        return [(operand.value, False)]
    if isinstance(operand, IfNotExists):
        return stored_literals(operand.default)
    if isinstance(operand, ListAppend):
        parts = stored_literals(operand.first) + stored_literals(operand.second)
        return [(value, True) for value, _ in parts if value != []]
    return []


def with_literals(operand: Operand | None, change: Callable[[Any], Any], *, parts: bool) -> Operand | None:
    """``operand`` with the values that :func:`stored_literals` gives replaced by what ``change`` makes of them.

    ``parts``: they are parts of a list or set, whose elements a model has validated if it validated the part.
    """
    if parts and isinstance(operand, ModelValue):
        return operand
    if isinstance(operand, Value):
        value = change(operand.value)
        return operand if value is operand.value or value is MISSING else Value(value)
    if isinstance(operand, IfNotExists):
        return IfNotExists(operand.path, cast("Operand", with_literals(operand.default, change, parts=parts)))
    if isinstance(operand, ListAppend):
        first, second = (
            cast("Operand", with_literals(one, change, parts=parts)) for one in (operand.first, operand.second)
        )
        return ListAppend(first, second)
    return operand


def _operand(value: Any, encoder: ValueEncoder | None) -> Operand:
    if isinstance(value, Operand):
        return value
    if isinstance(value, Condition):
        raise TypeError("a condition cannot be used as a value")
    return Value(encoder.encode(value) if encoder is not None else value)


class Path(Operand, Generic[_T, _O]):  # noqa: UP046 - _O has a default (see there)
    """A document path: a top-level attribute, a map member or a list element.

    ``T`` is the Python type of the value at the path: model attributes (``User.age`` is a
    ``Path[int]``) type-check what they are compared with and assigned. Values are encoded with
    the attribute's codec. ``F("name")`` builds an untyped ``Path[Any]``.

    Example::

        F("address")["city"] == "Oslo"
        F("tags")[0].exists()
    """

    __slots__ = ("_elements", "_encoder", "_field", "_hidden")

    if not TYPE_CHECKING:
        # ``Attr[int]`` in an annotation that runs (models' annotations are read at runtime) gives
        # the owner its default, which typing.TypeVar has no ``default=`` for before Python 3.13.
        def __class_getitem__(cls, params: Any) -> Any:
            if not isinstance(params, tuple):
                params = (params, Any)
            return super().__class_getitem__(params)

    def __init__(
        self,
        *elements: str | int,
        encoder: ValueEncoder | None = None,
        hidden: tuple[int, ...] | None = None,
        field: Path[Any] | None = None,
    ) -> None:
        if not elements or not isinstance(elements[0], str):
            raise ValueError("a path starts with an attribute name")
        for element in elements:
            if isinstance(element, str) and not element:
                raise ValueError("attribute names in paths must not be empty")
            if isinstance(element, int) and (isinstance(element, bool) or element < 0):
                raise ValueError(f"list indexes must be non-negative integers, got {element!r}")
        self._elements: tuple[str | int, ...] = tuple(elements)
        self._encoder = encoder
        self._field: Path[Any] | None = field  # the model field the path is in, which errors name
        # The positions of the steps that may be keys of maps, which messages leave out (see
        # shown()); without a codec that tells, every member below the attribute.
        self._hidden: tuple[int, ...] = (
            hidden
            if hidden is not None
            else tuple(position for position, element in enumerate(elements) if position and isinstance(element, str))
        )

    @property
    def elements(self) -> tuple[str | int, ...]:
        """The steps of the path."""
        return self._elements

    @property
    def encoder(self) -> ValueEncoder | None:
        """The codec that encodes values compared with or assigned to this path."""
        return self._encoder

    def check_stored(self) -> None:
        """Refuses a model's field that items need not hold as an attribute (overridden for them)."""

    def overlaps(self, other: Path[Any]) -> bool:
        """Whether one path is the other or contains it."""
        mine, theirs = self._elements, other._elements
        if mine[0] != theirs[0]:  # most paths differ in their attribute
            return False
        shorter = min(len(mine), len(theirs))
        return mine[:shorter] == theirs[:shorter]

    def __getitem__(self, key: str | int) -> Path[Any, _O]:
        """A map member (``path["key"]``) or a list element (``path[0]``)."""
        encoder = None
        if self._encoder is not None:
            encoder = self._encoder.element() if isinstance(key, int) else self._encoder.member(key)
        hidden = self._hidden if is_field_step(self._encoder, key, encoder) else (*self._hidden, len(self._elements))
        return Path(*self._elements, key, encoder=encoder, hidden=hidden, field=self._field)

    @override
    def compile(self, builder: ExpressionBuilder) -> str:
        return builder.path(self)

    def __str__(self) -> str:
        text = ""
        for element in self._elements:
            text += f"[{element}]" if isinstance(element, int) else (f".{element}" if text else element)
        return text

    def shown(self) -> str:
        """The path as error messages show it: names of the schema, and ``<key>`` for each map member.

        The attribute and the fields of documents (``User.address.city``) are shown, and so are
        indexes of lists. Keys of maps are often data (user ids, email addresses), which messages
        leave out as they leave out values; so are members a path's codec does not know.
        A document's fields below a map's key are shown (``notes.<key>.city``).
        """
        text = ""
        for position, element in enumerate(self._elements):
            if isinstance(element, int):
                text += f"[{element}]"
            elif position in self._hidden:
                text += ".<key>"
            else:
                text += f".{element}" if text else element
        return text

    def __repr__(self) -> str:
        return f"Path({str(self)!r})"

    def __hash__(self) -> int:
        return hash(self._elements)

    def _value(self, value: Any) -> Operand:
        """``value`` validated and encoded as the codec of the path stores it.

        ``None`` is DynamoDB's ``NULL`` in conditions, whatever the codec (see :meth:`_stored`).
        """
        encoder = self._encoder
        if encoder is None or value is None or isinstance(value, (Operand, Condition)):
            return _operand(value, None)
        validate = getattr(encoder, "validate", None)  # not in the protocol: a codec may only encode
        try:
            return encoded_value(encoder, encoder.encode(validate(value) if validate is not None else value))
        except (ValueError, ValidationError) as error:
            if isinstance(error, ValidationError) and error.errors:
                raise  # it names the field of a nested document
            raise self._refused(value, error) from None

    def _stored(self, value: Any) -> Operand:
        """:meth:`_value` of a value that an update stores: ``None`` only where it reads back."""
        decode = getattr(self._encoder, "decode", None)
        if value is None and decode is not None:
            try:
                decode(None)
            except (ValueError, TypeError, ArithmeticError):
                raise self._refused(value, ValueError("must not be None: use remove()")) from None
        return self._value(value)

    def _refused(self, value: Any, error: Exception) -> Exception:
        """``error`` of encoding ``value`` for this path, with the name of the model field it is in."""
        return self._field._refused(value, error) if self._field is not None else error

    def _none_is_missing(self) -> bool:
        """Whether ``None`` means "no attribute" here (model fields), rather than DynamoDB's ``NULL``."""
        return False

    def _stores_nothing(self, operand: Operand) -> bool:
        """Whether ``operand`` is stored as no attribute here: ``None`` or an empty set of a model field.

        Such values are never stored as DynamoDB's ``NULL``, on which later ``ADD`` and ``DELETE``
        actions fail.
        """
        return isinstance(operand, Value) and operand.value is None and self._none_is_missing()

    def _amount(self, amount: Any, *, negate: bool) -> Operand:
        """The value ``increment()`` (``negate=False``) or ``decrement()`` adds."""
        operand = self._value(amount)
        if not isinstance(operand, Value):
            raise TypeError(f"{self.shown()}: increment() and decrement() take a number, not {type(amount).__name__}")
        return Value(negated(operand.value) if negate else operand.value)

    def __add__(self, other: Any) -> Operand:
        return Arithmetic(self, "+", self._value(other))

    def __sub__(self, other: Any) -> Operand:
        return Arithmetic(self, "-", self._value(other))

    # ---- key values ---------------------------------------------------------------------

    @overload
    def eq(self: Path[Decimal, _O] | Path[Decimal | None, _O], value: Decimal | int) -> KeyValue[_O]: ...
    @overload
    def eq(self, value: _T) -> KeyValue[_O]: ...
    def eq(self, value: Any) -> KeyValue[Any]:
        """The value of a key field, for reads by key: ``User.get(client, User.user_id.eq("u1"))``.

        Reads by key take one for each field of the key: the key fields themselves, or the fields
        their templates use (``Order.get(client, Order.customer_id.eq("c1"), Order.order_id.eq("o1"))``).
        Type checkers refuse a misspelled field, a value of another type and another model's
        field; the read checks the value like the field's values on writes. In ``filter()``,
        ``where()`` and ``condition=``, compare with ``==`` instead, which gives a condition.
        """
        return KeyValue(self, value)

    # ---- conditions ---------------------------------------------------------------------

    # Decimal attributes also accept ints (``Account.balance >= 100``); the overloads say so. A
    # value of another type matches no overload, and the comparison falls back to the other
    # operand's ``__eq__``: a ``bool``, which ``filter()``, ``condition=`` and ``&``/``|`` refuse.
    # ``== None`` and ``!= None`` are conditions of every model field, also one that cannot be
    # ``None``: they ask whether the item has the attribute (items another writer stored without it).
    # (No overload takes the values of a StrEnum attribute's members: written for ``Path[E]`` with
    # ``E: StrEnum``, mypy, pyrefly and ty match it for any ``Attr``, ignoring the bound.)

    @overload
    def __eq__(  # type: ignore[override]
        self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand | None
    ) -> Condition[_O]: ...
    @overload
    def __eq__(self, other: _T | Operand | None) -> Condition[_O]: ...
    def __eq__(self, other: object) -> Condition:  # type: ignore[override]  # ty: ignore[incompatible-method-override]
        operand = self._value(other)
        if self._stores_nothing(operand):
            # None or an empty set; a NULL that another writer stored reads as None too.
            return Function("attribute_not_exists", self, None) | self.is_type("NULL")
        return Compare(self, "=", operand)

    @overload
    def __ne__(  # type: ignore[override]
        self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand | None
    ) -> Condition[_O]: ...
    @overload
    def __ne__(self, other: _T | Operand | None) -> Condition[_O]: ...
    def __ne__(self, other: object) -> Condition:  # type: ignore[override]  # ty: ignore[incompatible-method-override]
        operand = self._value(other)
        if self._stores_nothing(operand):
            return Function("attribute_exists", self, None) & ~self.is_type("NULL")
        return Compare(self, "<>", operand)

    @overload
    def __lt__(self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand) -> Condition[_O]: ...
    @overload
    def __lt__(self, other: _T | Operand) -> Condition[_O]: ...
    def __lt__(self, other: Any) -> Condition:
        return Compare(self, "<", self._value(other))

    @overload
    def __le__(self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand) -> Condition[_O]: ...
    @overload
    def __le__(self, other: _T | Operand) -> Condition[_O]: ...
    def __le__(self, other: Any) -> Condition:
        return Compare(self, "<=", self._value(other))

    @overload
    def __gt__(self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand) -> Condition[_O]: ...
    @overload
    def __gt__(self, other: _T | Operand) -> Condition[_O]: ...
    def __gt__(self, other: Any) -> Condition:
        return Compare(self, ">", self._value(other))

    @overload
    def __ge__(self: Path[Decimal, _O] | Path[Decimal | None, _O], other: Decimal | int | Operand) -> Condition[_O]: ...
    @overload
    def __ge__(self, other: _T | Operand) -> Condition[_O]: ...
    def __ge__(self, other: Any) -> Condition:
        return Compare(self, ">=", self._value(other))

    @overload
    def between(
        self: Path[Decimal, _O] | Path[Decimal | None, _O], low: Decimal | int, high: Decimal | int
    ) -> Condition[_O]: ...
    @overload
    def between(self, low: _T, high: _T) -> Condition[_O]: ...
    def between(self, low: Any, high: Any) -> Condition:
        """``path BETWEEN low AND high`` (inclusive)."""
        return Between(self, self._value(low), self._value(high))

    def is_in(self, values: Iterable[_T]) -> Condition[_O]:
        """``path IN (...)`` (at most 100 values).

        Raises:
            ValueError: ``values`` is empty or has more than 100 values.
        """
        operands = [self._value(value) for value in values]
        if not operands or len(operands) > 100:
            raise ValueError(f"is_in() takes 1 to 100 values, got {len(operands)}")
        return In(self, operands)

    def begins_with(self, prefix: str | bytes) -> Condition[_O]:
        """``begins_with(path, prefix)`` (strings and binaries)."""
        return Function("begins_with", self, Value(prefix))

    def contains(self, value: Any) -> Condition[_O]:
        """``contains(path, value)``: substring, set member or list element."""
        element = self._encoder.element() if self._encoder is not None else None
        return Function("contains", self, Path(*self._elements, encoder=element, field=self._field)._value(value))

    def exists(self) -> Condition[_O]:
        """``attribute_exists(path)``."""
        return Function("attribute_exists", self, None)

    def not_exists(self) -> Condition[_O]:
        """``attribute_not_exists(path)``."""
        return Function("attribute_not_exists", self, None)

    def is_type(self, type_name: Literal["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"]) -> Condition[_O]:
        """``attribute_type(path, type)`` with a DynamoDB type descriptor."""
        return Function("attribute_type", self, Value(type_name))

    def size(self) -> Size[_O]:
        """``size(path)``, comparable with numbers (``User.tags.size() > 3``)."""
        return Size(self)

    # ---- update actions -------------------------------------------------------------------

    @overload
    def set(self: Path[Decimal, _O] | Path[Decimal | None, _O], value: Decimal | int | Operand) -> UpdateAction[_O]: ...
    @overload
    def set(self, value: _T | Operand) -> UpdateAction[_O]: ...
    def set(self, value: Any) -> UpdateAction:
        """``SET path = value`` (a value, another path or arithmetic such as ``path + 1``).

        For model fields, ``set(None)`` and ``set(set())`` remove the attribute: ``None`` and
        empty sets are not stored (as ``put()`` and ``save()`` do), never stored as DynamoDB's
        ``NULL``, and a missing attribute reads back as them.
        """
        operand = self._stored(value)
        if self._stores_nothing(operand):
            return UpdateAction("REMOVE", self, None)
        return UpdateAction("SET", self, operand)

    @overload
    def set_if_not_exists(
        self: Path[Decimal, _O] | Path[Decimal | None, _O], value: Decimal | int
    ) -> UpdateAction[_O]: ...
    @overload
    def set_if_not_exists(self, value: _T) -> UpdateAction[_O]: ...
    def set_if_not_exists(self, value: Any) -> UpdateAction:
        """``SET path = if_not_exists(path, value)``: set only when missing."""
        return UpdateAction("SET", self, self._or(value, "set_if_not_exists"))

    @overload
    def if_not_exists(self: Path[Decimal, _O] | Path[Decimal | None, _O], default: Decimal | int) -> Operand: ...
    @overload
    def if_not_exists(self, default: _T) -> Operand: ...
    def if_not_exists(self, default: Any) -> Operand:
        """``if_not_exists(path, default)`` as a value (``User.n.set(User.n.if_not_exists(0) + 1)``)."""
        return self._or(default, "if_not_exists")

    def _or(self, default: Any, method: str) -> IfNotExists:
        """``if_not_exists(path, default)``, for ``method``.

        Raises:
            ValueError: ``default`` is stored as no attribute.
        """
        operand = self._stored(default)
        if self._stores_nothing(operand):
            what = "None" if default is None else "an empty set"
            raise ValueError(f"{self.shown()}.{method}() of {what} would store nothing: give a value")
        return IfNotExists(self, operand)

    @overload
    def add(self: Path[Decimal, _O] | Path[Decimal | None, _O], value: Decimal | int) -> UpdateAction[_O]: ...
    @overload
    def add(self, value: _T) -> UpdateAction[_O]: ...
    def add(self, value: Any) -> UpdateAction:
        """``ADD path value``: adds to a number (missing counts as 0) or a set."""
        return UpdateAction("ADD", self, self._value(value))

    @overload
    def increment(self: Path[timedelta, _O] | Path[timedelta | None, _O], amount: timedelta) -> UpdateAction[_O]: ...
    @overload
    def increment(self, amount: float | Decimal = 1) -> UpdateAction[_O]: ...
    def increment(self, amount: Any = 1) -> UpdateAction:
        """Adds ``amount`` to a number attribute (missing counts as 0).

        Model fields check ``amount`` against their type (an ``int`` field takes integers, a
        ``timedelta`` field durations).
        """
        return UpdateAction("ADD", self, self._amount(amount, negate=False))

    @overload
    def decrement(self: Path[timedelta, _O] | Path[timedelta | None, _O], amount: timedelta) -> UpdateAction[_O]: ...
    @overload
    def decrement(self, amount: float | Decimal = 1) -> UpdateAction[_O]: ...
    def decrement(self, amount: Any = 1) -> UpdateAction:
        """Subtracts ``amount`` from a number attribute (missing counts as 0)."""
        return UpdateAction("ADD", self, self._amount(amount, negate=True))

    def delete(self, values: _T) -> UpdateAction[_O]:
        """``DELETE path values``: removes elements from a set."""
        operand = self._value(values)
        if isinstance(operand, ModelValue) and operand.value:  # as given too: another tool may have stored them so
            from dynamoxy.codecs import root_as_given

            operand = ModelValue({*operand.value, *root_as_given(self.encoder, values)})
        return UpdateAction("DELETE", self, operand)

    def discard(self, values: _T) -> UpdateAction[_O]:
        """Alias of :meth:`delete` (set semantics: missing elements are ignored)."""
        return self.delete(values)

    def remove(self) -> UpdateAction[_O]:
        """``REMOVE path``."""
        return UpdateAction("REMOVE", self, None)

    def append(self, values: _T) -> UpdateAction[_O]:
        """``SET path = list_append(path, values)`` (the list must exist)."""
        return UpdateAction("SET", self, ListAppend(self, self._value(values)))

    def append_or_create(self, values: _T) -> UpdateAction[_O]:
        """Appends to the list, creating it when missing."""
        return UpdateAction("SET", self, ListAppend(IfNotExists(self, Value([])), self._value(values)))

    def prepend(self, values: _T) -> UpdateAction[_O]:
        """``SET path = list_append(values, path)`` (the list must exist)."""
        return UpdateAction("SET", self, ListAppend(self._value(values), self))


class KeyValue(Generic[_O]):  # noqa: UP046 - _O has a default (see there)
    """The value of one key field, made by ``eq()``: ``User.user_id.eq("u1")``.

    Reads by key (``get()``, ``get_or_raise()``, ``exists()``, ``key()``, ``query()``,
    ``batch_get()``, :class:`dynamoxy.Get`, ...) take them in any order. ``KeyValue[User]`` is a key
    value of ``User``'s: annotate parameters that pass one on with it.
    """

    __slots__ = ("path", "value")

    def __init__(self, path: Path[Any], value: Any) -> None:
        self.path: Path[Any] = path
        self.value: Any = value

    def __repr__(self) -> str:
        return f"<key value of {self.path!r}>"  # never the value, which may be personal data


def F(name: str, *elements: str | int) -> Path[Any]:  # noqa: N802 - mirrors common query-builder APIs
    """An untyped path: ``F("address", "city")`` or ``F("address")["city"]``.

    Values compared with untyped paths are stored as given (they must be DynamoDB-compatible:
    str, int, float, Decimal, bytes, bool, None, list, dict or set). An ``update()`` of a model refuses those
    that its field would not read back.
    """
    return Path(name, *elements)


class Condition(Generic[_O]):  # noqa: UP046 - _O has a default (see there)
    """A condition: combine with ``&``, ``|`` and ``~``.

    Raises:
        TypeError: When used as a boolean (``and``/``or``/``if``), which is always a mistake.
    """

    __slots__ = ()

    def compile(self, builder: ExpressionBuilder) -> str:
        """Renders the condition."""
        raise NotImplementedError

    # Conditions of one model combine (with those of its subclasses and of untyped paths): the
    # result belongs to the most specific of them. Conditions of two unrelated models combine to a
    # ``Condition[Never]``, of no model, which only reads of several (collections) take: that
    # overload is the reflected operator's, which checkers try once ``&``/``|`` of the left operand
    # fails (pyright and mypy bind the left operand's model first, and would give a base model's
    # condition ``&`` a subclass's ``Never`` too). ``self``'s own type parameter is not used in the
    # other operand, which its variance forbids.
    def __and__[X](self: Condition[X], other: Condition[X]) -> Condition[X]:
        return And((self, _as_condition(other)))

    @overload
    def __rand__[X](self: Condition[X], other: Condition[X]) -> Condition[X]: ...
    @overload
    def __rand__(self, other: Condition[Any]) -> Condition[Never]: ...
    def __rand__(self, other: Condition[Any]) -> Condition[Any]:
        return And((_as_condition(other), self))

    def __or__[X](self: Condition[X], other: Condition[X]) -> Condition[X]:
        return Or((self, _as_condition(other)))

    @overload
    def __ror__[X](self: Condition[X], other: Condition[X]) -> Condition[X]: ...
    @overload
    def __ror__(self, other: Condition[Any]) -> Condition[Never]: ...
    def __ror__(self, other: Condition[Any]) -> Condition[Any]:
        return Or((_as_condition(other), self))

    def __invert__(self) -> Condition[_O]:
        return Not(self)

    def __bool__(self) -> bool:
        raise TypeError(
            "a dynamoxy condition cannot be used as a boolean; combine conditions with & | ~ "
            "(not `and`, `or`, `not`), and pass them to filter=/condition=/where()"
        )

    def __repr__(self) -> str:
        builder = ExpressionBuilder(shows=True)
        return f"Condition({self.compile(builder)!r}, names={builder.names!r}, values={builder.values!r})"


def _as_condition(value: object) -> Condition:
    if isinstance(value, Condition):
        return value
    if isinstance(value, KeyValue):
        path = value.path
        field = repr(path).removeprefix("<attribute ").removesuffix(">")
        raise TypeError(
            f"a key value ({field}.eq(...)) is not a condition: use == here ({field} == value); "
            "eq() gives the key of reads and writes by key"
        )
    raise TypeError(
        f"expected a dynamoxy condition, got {type(value).__name__}; "
        "did you compare two plain values instead of an attribute?"
    )


def as_condition(value: Condition | None) -> Condition | None:
    """Checks a ``condition=`` / ``filter=`` argument.

    A ``bool`` (a comparison of plain values, or with a value of another type than the field's,
    which type checkers refuse too) raises ``TypeError``.
    """
    if value is None:
        return None
    return _as_condition(value)


class Compare(Condition):
    """``a <op> b``."""

    __slots__ = ("left", "operator", "right")

    def __init__(self, left: Operand, operator: str, right: Operand) -> None:
        self.left: Operand = left
        self.operator: str = operator
        self.right: Operand = right

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"{self.left.compile(builder)} {self.operator} {self.right.compile(builder)}"


class Between(Condition):
    """``a BETWEEN low AND high``."""

    __slots__ = ("high", "low", "operand")

    def __init__(self, operand: Operand, low: Operand, high: Operand) -> None:
        self.operand: Operand = operand
        self.low: Operand = low
        self.high: Operand = high

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"{self.operand.compile(builder)} BETWEEN {self.low.compile(builder)} AND {self.high.compile(builder)}"


class In(Condition):
    """``a IN (b, c, ...)``."""

    __slots__ = ("candidates", "operand")

    def __init__(self, operand: Operand, candidates: Sequence[Operand]) -> None:
        self.operand: Operand = operand
        self.candidates: tuple[Operand, ...] = tuple(candidates)

    def compile(self, builder: ExpressionBuilder) -> str:
        values = ", ".join(candidate.compile(builder) for candidate in self.candidates)
        return f"{self.operand.compile(builder)} IN ({values})"


class Function(Condition):
    """A condition function: ``attribute_exists``, ``begins_with``, ``contains``, ..."""

    __slots__ = ("argument", "name", "path")

    def __init__(self, name: str, path: Path[Any], argument: Operand | None) -> None:
        self.name: str = name
        self.path: Path[Any] = path
        self.argument: Operand | None = argument

    def compile(self, builder: ExpressionBuilder) -> str:
        if self.argument is None:
            return f"{self.name}({builder.path(self.path)})"
        return f"{self.name}({builder.path(self.path)}, {self.argument.compile(builder)})"


def _grouped(text: str) -> str:
    """``text`` in parentheses, unless one pair encloses all of it already (``(a OR b)``).

    DynamoDB refuses redundant parentheses (``((a = :v))``), which a hand-written condition in
    parentheses of its own would get here.
    """
    text = text.strip()  # a raw condition may have surrounding whitespace (a triple-quoted string)
    if text.startswith("("):
        depth = 0
        for position, character in enumerate(text):
            if character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
                if depth == 0:
                    if position == len(text) - 1:
                        return text
                    break
    return f"({text})"


class And(Condition):
    """Every part holds."""

    __slots__ = ("parts",)

    def __init__(self, parts: Iterable[Condition]) -> None:
        flat: list[Condition] = []
        for part in parts:
            flat.extend(part.parts if isinstance(part, And) else (part,))
        self.parts: tuple[Condition, ...] = tuple(flat)

    def compile(self, builder: ExpressionBuilder) -> str:
        return " AND ".join(_grouped(part.compile(builder)) for part in self.parts)


class Or(Condition):
    """Some part holds."""

    __slots__ = ("parts",)

    def __init__(self, parts: Iterable[Condition]) -> None:
        flat: list[Condition] = []
        for part in parts:
            flat.extend(part.parts if isinstance(part, Or) else (part,))
        self.parts: tuple[Condition, ...] = tuple(flat)

    def compile(self, builder: ExpressionBuilder) -> str:
        return " OR ".join(_grouped(part.compile(builder)) for part in self.parts)


class Not(Condition):
    """The condition does not hold."""

    __slots__ = ("inner",)

    def __init__(self, inner: Condition) -> None:
        self.inner: Condition = inner

    def compile(self, builder: ExpressionBuilder) -> str:
        return f"NOT {_grouped(self.inner.compile(builder))}"


class RawCondition(Condition):
    """A hand-written condition with its own placeholders."""

    __slots__ = ("names", "text", "values")

    def __init__(self, text: str, names: Mapping[str, str], values: Mapping[str, Any]) -> None:
        self.text: str = text
        self.names: dict[str, str] = dict(names)
        self.values: dict[str, Any] = dict(values)

    def compile(self, builder: ExpressionBuilder) -> str:
        # Unparenthesized: `&`, `|` and `~` put their parts in parentheses already, and DynamoDB
        # refuses redundant ones (`((#s = :v)) AND (...)`).
        return builder.raw(self.text, self.names, self.values)


def condition(
    text: str, *, names: Mapping[str, str] | None = None, values: Mapping[str, Any] | None = None
) -> Condition:
    """A hand-written condition: ``condition("#s = :s", names={"#s": "status"}, values={":s": "x"})``.

    Placeholders are renamed when the condition is combined with others, so they never clash.
    ``text`` is trusted code: write it as a constant, never format request data into it (it
    could add ``OR`` clauses); pass request data in ``values`` (and names in ``names``).
    """
    return RawCondition(text, names or {}, values or {})


@overload
def and_[X](*conditions: Condition[X]) -> Condition[X]: ...
@overload
def and_(*conditions: Condition[Any]) -> Condition[Never]: ...
def and_(*conditions: Condition[Any]) -> Condition[Any]:
    """All conditions hold.

    Raises:
        ValueError: No condition is given.
    """
    if not conditions:
        raise ValueError("and_() needs at least one condition")
    parts = [_as_condition(item) for item in conditions]
    return parts[0] if len(parts) == 1 else And(parts)


@overload
def or_[X](*conditions: Condition[X]) -> Condition[X]: ...
@overload
def or_(*conditions: Condition[Any]) -> Condition[Never]: ...
def or_(*conditions: Condition[Any]) -> Condition[Any]:
    """Some condition holds.

    Raises:
        ValueError: No condition is given.
    """
    if not conditions:
        raise ValueError("or_() needs at least one condition")
    parts = [_as_condition(item) for item in conditions]
    return parts[0] if len(parts) == 1 else Or(parts)


def not_[X](inner: Condition[X]) -> Condition[X]:
    """The condition does not hold."""
    return Not(_as_condition(inner))


class UpdateAction(Generic[_O]):  # noqa: UP046 - _O has a default (see there)
    """One action of an update expression (``SET``, ``REMOVE``, ``ADD`` or ``DELETE``)."""

    __slots__ = ("kind", "operand", "path")

    def __init__(
        self, kind: Literal["SET", "REMOVE", "ADD", "DELETE"], path: Path[Any], operand: Operand | None
    ) -> None:
        self.kind = kind
        self.path: Path[Any] = path
        self.operand: Operand | None = operand

    def compile(self, builder: ExpressionBuilder) -> str:
        """Renders the action (without its section keyword)."""
        target = builder.path(self.path)
        if self.kind == "SET":
            assert self.operand is not None
            return f"{target} = {self.operand.compile(builder)}"
        if self.kind == "REMOVE":
            return target
        assert self.operand is not None
        return f"{target} {self.operand.compile(builder)}"

    def literal(self) -> tuple[bool, Any]:
        """``(True, value)`` when the action sets a plain value, else ``(False, None)``."""
        if self.kind == "SET" and isinstance(self.operand, Value):
            return True, self.operand.value
        return False, None

    def replaces(self) -> bool:
        """Whether the attribute's whole value is another one after it, whatever it was before."""
        if len(self.path.elements) != 1 or self.kind not in ("SET", "REMOVE"):
            return False
        if self.kind == "REMOVE" or isinstance(self.operand, Value):
            return True
        return str(self.path.elements[0]) not in operand_roots(self.operand)

    def __repr__(self) -> str:
        builder = ExpressionBuilder(shows=True)
        return (
            f"UpdateAction({self.kind} {self.compile(builder)!r}, names={builder.names!r}, values={builder.values!r})"
        )


def path_of(value: Path[Any] | str) -> Path[Any]:
    """A path from a path or an attribute name."""
    return value if isinstance(value, Path) else F(value)


def operand_roots(operand: Operand | None) -> set[str]:
    """The attributes that the value of ``operand`` is read from."""
    roots: set[str] = set()
    _operand_roots(operand, roots)
    return roots


def _operand_roots(operand: Operand | None, roots: set[str]) -> None:
    if isinstance(operand, Path):
        roots.add(str(operand.elements[0]))
    elif isinstance(operand, Size):
        roots.add(str(operand.path.elements[0]))
    elif isinstance(operand, Arithmetic):
        _operand_roots(operand.left, roots)
        _operand_roots(operand.right, roots)
    elif isinstance(operand, IfNotExists):
        roots.add(str(operand.path.elements[0]))
        _operand_roots(operand.default, roots)
    elif isinstance(operand, ListAppend):
        _operand_roots(operand.first, roots)
        _operand_roots(operand.second, roots)


#: The attribute names and placeholders of a hand-written expression: no members of a map (``a.b``) or functions.
_RAW_NAMES = re.compile(r"(?<![.\w#:])#?[A-Za-z_]\w*+(?!\s*\()")


def named_attributes(condition: Condition) -> set[str]:
    """The top-level attributes that ``condition`` names, those of its hand-written parts included.

    The words of a hand-written part that can be no attribute (``AND``) are among them.
    """
    raw: list[RawCondition] = []
    roots = _roots(condition, raw)
    for part in raw:
        if not isinstance(part, RawCondition):
            continue  # one of the library's own, or the application's
        for word in _RAW_NAMES.findall(part.text):
            roots.add(part.names.get(word, word))
    return roots


def attribute_roots(condition: Condition) -> set[str] | None:
    """The top-level attributes ``condition`` reads, or ``None`` when a hand-written part hides them."""
    hidden: list[Condition] = []
    roots = _roots(condition, hidden)
    return None if hidden else roots


def _roots(condition: Condition, hidden: list[Any]) -> set[str]:
    """The top-level attributes ``condition`` reads. Parts that do not tell theirs are added to ``hidden``."""
    roots: set[str] = set()
    pending: list[Condition] = [condition]
    while pending:
        current = pending.pop()
        if isinstance(current, Compare):
            _operand_roots(current.left, roots)
            _operand_roots(current.right, roots)
        elif isinstance(current, Between):
            for operand in (current.operand, current.low, current.high):
                _operand_roots(operand, roots)
        elif isinstance(current, In):
            _operand_roots(current.operand, roots)
            for candidate in current.candidates:
                _operand_roots(candidate, roots)
        elif isinstance(current, Function):
            roots.add(str(current.path.elements[0]))
            _operand_roots(current.argument, roots)
        elif isinstance(current, (And, Or)):
            pending.extend(current.parts)
        elif isinstance(current, Not):
            pending.append(current.inner)
        else:
            hidden.append(current)
    return roots


def attr[T](value: T) -> Path[T, object]:
    """Types an attribute of a pydantic (or plain-annotated) model as a path.

    At runtime ``User.age`` already is a path; type checkers see the annotated type (``int``).
    ``attr(User.age)`` gives them a ``Path[int]`` of any model's (``object``: checkers see no model
    in the value's type), so comparisons, key values and updates type-check::

        repo.query(...).filter(dynamoxy.attr(User.age) >= 18)

    Raises:
        TypeError: ``value`` is not an attribute of a model (a plain value was passed).
    """
    if not isinstance(value, Path):
        raise TypeError(f"attr() expects a model attribute such as User.age, got {type(value).__name__}")
    return value


def describe(value: Condition | UpdateAction) -> str:
    """A readable rendering with attribute names substituted (for debugging)."""
    builder = ExpressionBuilder(shows=True)
    text = value.compile(builder)
    for placeholder, name in reversed(builder.names.items()):  # #a10 before #a1, which it starts with
        text = text.replace(placeholder, name)
    return text
