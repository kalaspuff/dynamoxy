"""Model schemas: the one description of a model that every operation uses.

Native models (:class:`dynamoxy.Model`) and pydantic models (:class:`dynamoxy.PydanticModel`)
both produce a :class:`ModelSchema`: the fields with their codecs and DynamoDB attribute names,
the primary key (optionally built from :class:`KeyTemplate` strings for single-table design),
secondary indexes, unique attributes, versioning, timestamps, TTL, hooks and validators.

Schemas are built lazily, on first use, so models can refer to classes defined later.
"""

from __future__ import annotations

import builtins
import contextlib
import copy
import dataclasses
import enum
import functools
import itertools
import operator
import pickle
import re
import string
import sys
import threading
import typing
import weakref
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, override
from uuid import UUID

from dynamoxy import _core
from dynamoxy._ambiguity import Collision, collision
from dynamoxy._declarations import check_effects
from dynamoxy._keyparsing import KeyFormError, KeyParser, reader, refusal
from dynamoxy._utils import MISSING, count, number_text, stored_identity, strings
from dynamoxy.attributes import FieldPath
from dynamoxy.codecs import (
    _UNCHANGED,
    AnyCodec,
    BoolCodec,
    Codec,
    DateTimeCodec,
    DecimalCodec,
    DictCodec,
    DocumentCodec,
    EnumCodec,
    FloatCodec,
    IntCodec,
    JsonValueCodec,
    ListCodec,
    LiteralCodec,
    OptionalCodec,
    RefusedByPydanticError,
    RootModelCodec,
    SetCodec,
    StrCodec,
    _check_datetime_format,
    _decoder,
    _decodes_unchanged,
    _given_codec,
    _is_any,
    _optional,
    chosen_codecs,
    map_member,
    resolve_codec,
)
from dynamoxy.constraints import GUARD_PREFIX
from dynamoxy.errors import FieldError, ItemDecodeError, ValidationError, validation_error
from dynamoxy.expressions import Condition, ExpressionBuilder, KeyValue, Path, as_condition, named_attributes

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Sequence

    from dynamoxy._beside import HookMade
    from dynamoxy.client import Client
    from dynamoxy.codecs import DateTimeFormat
    from dynamoxy.repository import Repository

__all__ = [
    "FieldSpec",
    "FieldValue",
    "GlobalIndex",
    "IndexSpec",
    "KeyTemplate",
    "LocalIndex",
    "ModelSchema",
    "ModelState",
    "Projection",
    "SortKeyPrefix",
    "Throughput",
    "bound_repository",
    "schema_of",
]

type KeyRole = Literal["partition", "sort"]
#: Whether a field is read from the key: never, always, or where the item lacks the attribute.
type FromKeyMode = Literal[False, True, "if_missing"]
type AutoField = Literal["created_at", "updated_at", "version", "ttl"]
#: The automatic fields whose values dynamoxy sets on writes: they are not constructor arguments,
#: and can be ``None`` until the first write. ``ttl`` fields hold the application's values, and
#: follow their annotation as other fields do.
_SET_ON_WRITES: tuple[AutoField, ...] = ("created_at", "updated_at", "version")
type HookPoint = Literal[
    "before_save", "after_save", "before_update", "after_update", "before_delete", "after_delete", "after_load"
]

HOOK_POINTS: tuple[HookPoint, ...] = (
    "before_save",
    "after_save",
    "before_update",
    "after_update",
    "before_delete",
    "after_delete",
    "after_load",
)


class KeyTemplate:
    """A key built from other attributes: ``KeyTemplate("USER#{user_id}#ORDER#{order_id}")``.

    Placeholders name fields of the model. Values are rendered in their stored form (ISO text for
    datetimes, the value of enums), or with a format spec: ``{created_at:%Y-%m}``, ``{n:08d}``.
    The text before the first placeholder (``"USER#"``) is the template's :attr:`prefix`, which
    queries use to select the items of one entity type in a shared partition.

    The characters of the literal text that are not letters or digits (``#`` here) are the
    template's :attr:`separators`. A text value (or list or map) of a field the template reads must not contain
    them: ``order_id="5#LINE#1"`` would render ``"ORDER#5#LINE#1"``, the key of another item. Such
    values are refused with :class:`dynamoxy.ValidationError` wherever the field's values are
    checked (native models' constructors, writes, updates and keys), before any request. A layout whose values must
    hold a separator names their fields in ``allow_separators``
    (``KeyTemplate("FILE#{path}", allow_separators=["path"])``).

    A template of a key that can give two sets of values one key is refused with ``TypeError`` when the model is
    first used: ``"T{tenant_id}U{user_id}"`` renders ``T1U1U1`` for tenant ``1`` with user ``1U1`` and for tenant
    ``1U1`` with user ``1``. Put a separator between the values. Where stored keys have this form already,
    ``KeyTemplate("T{tenant_id}U{user_id}", allow_ambiguous=True)`` keeps it, and the application tells the values
    apart.

    A template is rendered. The fields declared with ``field(from_key=True)`` are also read back from the stored
    key, for items that hold the values in their keys only.

    Args:
        template: The template, with placeholders naming fields (``{user_id}``) and an optional
            format spec (``{created_at:%Y-%m}``).
        allow_separators: Fields whose values may contain the template's separators.
        allow_ambiguous: Accept the template as a key although two sets of values can have the same one.

    Raises:
        ValueError: The template is not valid, or ``allow_separators`` names a field it does not read.
    """

    def __init__(self, template: str, *, allow_separators: Iterable[str] = (), allow_ambiguous: bool = False) -> None:
        if not isinstance(template, str) or not template:
            raise ValueError("a key template is a non-empty string such as 'USER#{user_id}'")
        try:
            parsed = list(string.Formatter().parse(template))
        except ValueError as error:
            raise ValueError(f"invalid key template {template!r}: {error}") from None
        parts: list[tuple[str, str | None, str]] = []
        for literal, field_name, spec, conversion in parsed:
            if conversion:
                raise ValueError(f"invalid key template {template!r}: conversions such as !r are not supported")
            if field_name is not None and not field_name.isidentifier():
                raise ValueError(f"invalid key template {template!r}: {{{field_name}}} must name a field")
            parts.append((literal, field_name, spec or ""))
        self.template = template
        self._parts = parts
        if isinstance(allow_separators, str):
            raise ValueError(f"key template {template!r}: allow_separators is a list of field names, not a str")
        allowed = frozenset(allow_separators)
        unknown = sorted(allowed - set(self.fields))
        if unknown:
            raise ValueError(
                f"key template {template!r}: allow_separators names {', '.join(unknown)}, which it does not read"
            )
        self.allow_separators: frozenset[str] = allowed
        if not isinstance(allow_ambiguous, bool):
            raise ValueError(f"key template {template!r}: allow_ambiguous is True or False, got {allow_ambiguous!r}")
        self.allow_ambiguous: bool = allow_ambiguous
        self.separators: str = "".join(
            dict.fromkeys(char for literal, _, _ in parts for char in literal if not char.isalnum())
        )
        # What a value of the key can be: the literal texts in order, anything in place of each
        # placeholder (the texts between placeholders; see fits()).
        literals: list[str] = [""]
        for literal, name, _ in parts:
            literals[-1] += literal
            if name is not None:
                literals.append("")
        self._literals: tuple[str, ...] = tuple(literals)

    @property
    def fields(self) -> list[str]:
        """The fields the template reads, in order."""
        return [name for _, name, _ in self._parts if name is not None]

    @property
    def placeholders(self) -> list[tuple[str, str]]:
        """The field and the format spec (``""``: none) of each placeholder, in order."""
        return [(name, spec) for _, name, spec in self._parts if name is not None]

    @property
    def literals(self) -> tuple[str, ...]:
        """The texts around the placeholders: before the first one, between them, and after the last one."""
        return self._literals

    @property
    def prefix(self) -> str:
        """The constant text before the first placeholder."""
        prefix = ""
        for literal, name, _ in self._parts:
            prefix += literal
            if name is not None:
                break
        return prefix

    @property
    def is_constant(self) -> bool:
        """Whether the template has no placeholders (``"PROFILE"``)."""
        return not self.fields

    def fits(self, value: Any) -> bool:
        """Whether a stored key value (text) has the template's form: its literal text, in order.

        ``"SHOP#s1"`` fits ``"SHOP#{shop_id}"``, ``"s1"`` does not; a constant template fits only
        itself. Values that are not text are left to the field's codec.
        """
        if not isinstance(value, str):
            return True
        literals = self._literals
        if len(literals) == 1:
            return value == literals[0]
        # Linear in the length of the value: the first text starts it, the last ends it, and each
        # text between is found leftmost after the one before (which leaves the most room for the
        # rest), so that no value from a request makes it backtrack.
        first, last = literals[0], literals[-1]
        if len(value) < len(first) + len(last) or not value.startswith(first) or not value.endswith(last):
            return False
        position, end = len(first), len(value) - len(last)
        for literal in literals[1:-1]:
            found = value.find(literal, position, end)
            if found < 0:
                return False
            position = found + len(literal)
        return True

    def render(self, values: Mapping[str, Any], codecs: Mapping[str, Codec[Any]]) -> str | None:
        """The key for ``values`` (Python values by field name), or ``None`` if one is missing.

        A value is missing when it is ``None``, and when its field stores it as no attribute (an
        empty set, or a codec whose ``encode`` returns ``None``): the item has no such attribute,
        so it has no key built from it either, and stays out of sparse indexes keyed on it.

        The text is the same for a new instance and for the item read back: ``Decimal`` values
        are rendered as DynamoDB stores them (``1.5`` for ``Decimal("1.50")``), and datetimes
        formatted with a spec are formatted in UTC, as they are stored.

        Raises:
            ValidationError: A codec refuses its value; ``.errors`` names the field (see
                :meth:`ModelSchema.render_template`).
        """
        text = ""
        for literal, name, spec in self._parts:
            text += literal
            if name is None:
                continue
            value = values.get(name)
            if value is None:
                return None
            rendered = self.text(name, value, codecs.get(name), spec)
            if rendered is None:  # stored as no attribute
                return None
            text += rendered
        return text

    def text(self, name: str, value: Any, codec: Codec[Any] | None, spec: str) -> str | None:
        """The text of ``value``, of the field ``name``, in a key (``None``: it is stored as no attribute).

        Raises:
            ValidationError: The codec refuses the value (see :meth:`render`).
        """
        try:
            stored = codec.encode(value) if codec is not None else value
        except ValidationError as error:
            raise validation_error(f"{name}: {error}", [FieldError(name, str(error), value)]) from None
        if stored is None:
            return None
        if spec:
            if isinstance(value, datetime) and value.tzinfo is not None:
                value = value.astimezone(UTC)
            return format(value, spec)
        if isinstance(stored, bytes):
            raise ValueError(f"key template {self.template!r}: {name} is binary and cannot be part of a text key")
        inner = _inner_codec(codec) if codec is not None else None
        if isinstance(stored, (float, Decimal)) and isinstance(inner, (DecimalCodec, AnyCodec)):
            # The number as the field reads it back: DynamoDB stores `Decimal("1.50")` as
            # `1.5`, and a union or `Any` field decodes the stored number by its own rules.
            stored = inner.decode(_core.value_from_wire({"N": number_text(stored)}))
            if isinstance(stored, Decimal):
                return number_text(stored)
        try:
            return _text(stored)
        except ValueError as error:
            raise validation_error(f"{name}: {error}", [FieldError(name, str(error), value)]) from None

    def missing(self, values: Mapping[str, Any], codecs: Mapping[str, Codec[Any]]) -> list[str]:
        """Why :meth:`render` returns ``None`` for ``values``: a description of each missing field.

        ``"status not set"`` for a field whose value is ``None``, ``"assignee stored as no
        attribute"`` for one whose codec stores its value as no attribute.
        """
        problems: list[str] = []
        for name in dict.fromkeys(self.fields):
            value = values.get(name)
            codec = codecs.get(name)
            if value is None:
                problems.append(f"{name} not set")
            elif codec is not None and codec.encode(value) is None:
                problems.append(f"{name} stored as no attribute")
        return problems

    def __repr__(self) -> str:
        options = f", allow_separators={sorted(self.allow_separators)!r}" if self.allow_separators else ""
        if self.allow_ambiguous:
            options += ", allow_ambiguous=True"
        return f"KeyTemplate({self.template!r}{options})"


@dataclass(frozen=True, slots=True)
class Throughput:
    """Provisioned capacity of a table or global secondary index.

    Attributes:
        read: Read capacity units.
        write: Write capacity units.
    """

    read: int
    write: int

    def __post_init__(self) -> None:
        count(self.read, "Throughput.read")
        count(self.write, "Throughput.write")


@dataclass(frozen=True, slots=True)
class Projection:
    """Which attributes an index copies: ``Projection.all()``, ``.keys_only()`` or ``.include(...)``.

    Attributes:
        type: ``"ALL"``, ``"KEYS_ONLY"`` or ``"INCLUDE"``.
        attributes: Extra attributes copied with ``INCLUDE`` (Python field names or attribute names).
    """

    type: Literal["ALL", "KEYS_ONLY", "INCLUDE"] = "ALL"
    attributes: tuple[str, ...] = ()
    # The arguments of include() while one of them is a field not yet bound to its name (a field
    # of the class body that declares the index): the model's schema resolves them.
    _pending: tuple[str | FieldPath[Any], ...] = field(default=(), compare=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "attributes", strings(self.attributes, "Projection.attributes"))

    @classmethod
    def all(cls) -> Projection:
        """Every attribute (queries return full items)."""
        return cls("ALL")

    @classmethod
    def keys_only(cls) -> Projection:
        """Only the table and index keys."""
        return cls("KEYS_ONLY")

    @classmethod
    def include(cls, *attributes: str | FieldPath[Any]) -> Projection:
        """The keys plus ``attributes``.

        Fields may be given as class attributes, also those of the class body that declares the
        index (their names are resolved with the model's schema).

        Raises:
            ValueError: No attribute is given.
            TypeError: An attribute is neither a field nor a name (a builtin such as ``id``, which
                a field declared without a specifier leaves its name to in the class body).
        """
        if not attributes:
            raise ValueError("Projection.include() needs at least one attribute")
        for attribute in attributes:
            _check_field_argument(attribute, "Projection.include()", None)
        if any(not isinstance(attribute, str) and not attribute.field_name for attribute in attributes):
            return cls("INCLUDE", (), attributes)
        return cls("INCLUDE", tuple(_include_name(attribute) for attribute in attributes))

    def resolved(self) -> Projection:
        """This projection with every field given to :meth:`include` named.

        Raises:
            TypeError: A field is not declared on a model class.
        """
        if not self._pending:
            return self
        return Projection("INCLUDE", tuple(_include_name(attribute) for attribute in self._pending))


def _include_name(attribute: str | FieldPath[Any]) -> str:
    if isinstance(attribute, str):
        return attribute
    name = attribute.field_name
    if not name:
        raise TypeError(
            "Projection.include() was given a field that is not declared on a model class: "
            "pass the field name as a string"
        )
    return name


class _IndexDeclaration:
    """Shared behaviour of :class:`GlobalIndex` and :class:`LocalIndex`."""

    kind: ClassVar[Literal["global", "local"]]

    def __init__(
        self,
        name: str | None,
        *,
        partition_key: str | FieldPath[Any] | None,
        sort_key: str | FieldPath[Any] | None,
        projection: Projection | Literal["ALL", "KEYS_ONLY"] | None,
        throughput: Throughput | None,
    ) -> None:
        self.name = name
        self.partition_key = partition_key
        self.sort_key = sort_key
        if projection is None or projection == "ALL":
            self.projection = Projection.all()
        elif projection == "KEYS_ONLY":
            self.projection = Projection.keys_only()
        elif isinstance(projection, Projection):
            self.projection: Projection = projection
        else:
            raise ValueError(f"projection must be a Projection, 'ALL' or 'KEYS_ONLY', got {projection!r}")
        self.throughput = throughput
        self.owner: type[Any] | None = None

    def __set_name__(self, owner: type[Any], name: str) -> None:
        if self.name is None:
            self.name = name
        self.owner = owner
        where = f"{owner.__name__}.{name}: index {self.name!r}"
        _check_field_argument(self.partition_key, where, "partition_key")
        _check_field_argument(self.sort_key, where, "sort_key")

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"

    def spec(self) -> IndexSpec:
        """The resolved index of the owning model."""
        if self.owner is None or self.name is None:
            raise TypeError(f"{self!r} is not declared on a model class")
        return schema_of(self.owner).indexes[self.name]


def _field_name(value: str | FieldPath[Any] | None) -> str | None:
    if value is None or isinstance(value, str):
        return value
    return value.field_name


def _check_field_argument(value: object, where: str, keyword: str | None) -> None:
    """Refuses an argument that should name a field (``sort_key=``, ``Projection.include()``) but does not.

    A field declared without a specifier (``id: Attr[str]``) has no class attribute while the class
    body runs, so its name there is whatever Python finds outside the class: often a builtin
    (``id``, ``type``, ``hash``, ``format``), which would otherwise fail later with an
    ``AttributeError`` that names neither the model nor the index.

    Raises:
        TypeError: ``value`` is neither ``None``, a string nor a field (the message says to pass
            the field name as a string).
    """
    if value is None or isinstance(value, (str, FieldPath)):
        return
    argument = keyword or "an attribute"
    name = getattr(value, "__name__", None)
    if isinstance(name, str) and getattr(builtins, name, None) is value:
        suggestion = f"{keyword}={name!r}" if keyword else repr(name)
        raise TypeError(
            f"{where}: {argument} is Python's builtin {name}, not a field: a field declared without a specifier "
            f"({name}: Attr[...]) has no class attribute while the class body runs, so the name is the builtin's "
            f"there. Pass the field name as a string: {suggestion}"
        )
    raise TypeError(
        f"{where}: {argument} must be a field (a class attribute declared with a specifier) or the field's name as "
        f"a string, not {type(value).__name__}"
    )


class GlobalIndex(_IndexDeclaration):
    """A global secondary index, declared as a model class attribute.

    Example::

        class Order(dynamoxy.Model, table="orders"):
            order_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
            status: dynamoxy.Attr[str] = dynamoxy.field()
            created_at: dynamoxy.Attr[datetime] = dynamoxy.created_at()

            by_status = dynamoxy.GlobalIndex(partition_key=status, sort_key=created_at)

    The index name defaults to the class attribute name (``"by_status"``). Items without the
    index key attributes are not in the index (sparse indexes).

    Args:
        name: Index name (default: the attribute name).
        partition_key: The field (or its name) of the index partition key.
        sort_key: The field (or its name) of the index sort key.
        projection: Copied attributes (default ``Projection.all()``).
        throughput: Capacity, for provisioned tables.
    """

    kind: ClassVar[Literal["global", "local"]] = "global"

    def __init__(
        self,
        name: str | None = None,
        *,
        partition_key: str | FieldPath[Any],
        sort_key: str | FieldPath[Any] | None = None,
        projection: Projection | Literal["ALL", "KEYS_ONLY"] | None = None,
        throughput: Throughput | None = None,
    ) -> None:
        super().__init__(
            name, partition_key=partition_key, sort_key=sort_key, projection=projection, throughput=throughput
        )


class LocalIndex(_IndexDeclaration):
    """A local secondary index (same partition key as the table, another sort key).

    Local indexes can only be created with the table, allow strongly consistent reads, and
    limit each partition (item collection) to 10 GB.

    Args:
        name: Index name (default: the attribute name).
        sort_key: The field (or its name) of the index sort key.
        projection: Copied attributes (default ``Projection.all()``).
    """

    kind: ClassVar[Literal["global", "local"]] = "local"

    def __init__(
        self,
        name: str | None = None,
        *,
        sort_key: str | FieldPath[Any],
        projection: Projection | Literal["ALL", "KEYS_ONLY"] | None = None,
    ) -> None:
        super().__init__(name, partition_key=None, sort_key=sort_key, projection=projection, throughput=None)


@functools.cache
def _regex(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


@dataclass(eq=False)
class Constraints:
    """Validation constraints of a field (``None`` means unconstrained)."""

    min_length: int | None = None
    max_length: int | None = None
    pattern: str | None = None
    ge: Any = None
    gt: Any = None
    le: Any = None
    lt: Any = None

    def check(self, value: Any) -> str | None:
        """A message describing the violated constraint, or ``None``."""
        if value is None:
            return None
        min_length, max_length = self.min_length, self.max_length
        if min_length is not None or max_length is not None:
            try:
                length = len(value)
            except TypeError:
                length = None
            if length is not None:
                if min_length is not None and length < min_length:
                    return f"must have at least {min_length} characters/elements, has {length}"
                if max_length is not None and length > max_length:
                    return f"must have at most {max_length} characters/elements, has {length}"
        pattern = self.pattern
        if pattern is not None and isinstance(value, str) and _regex(pattern).fullmatch(value) is None:
            return f"must match the pattern {pattern!r}"
        ge, gt, le, lt = self.ge, self.gt, self.le, self.lt
        if ge is None and gt is None and le is None and lt is None:
            return None
        for bound, check, words in (
            (ge, operator.ge, "greater than or equal to"),
            (gt, operator.gt, "greater than"),
            (le, operator.le, "less than or equal to"),
            (lt, operator.lt, "less than"),
        ):
            if bound is not None:
                try:
                    ok = check(value, bound)
                except TypeError:
                    ok = False
                if not ok:
                    return f"must be {words} {bound!r}"
        return None


# Classes of default values that never change, so that instances can share them (and MISSING).
_SHARED_DEFAULTS: frozenset[type[Any]] = frozenset(
    {type(None), type(MISSING), bool, int, float, str, bytes, Decimal, datetime, date, time, timedelta, UUID}
)


def _text(stored: Any) -> str:
    """A stored value as a key template renders it.

    Raises:
        ValueError: It is a list or map too deep for Python to write out.
    """
    try:
        return str(stored)
    except RecursionError:
        raise ValueError("is nested too deeply") from None


#: Values whose text in a key may be anything a client sent (numbers, dates, ... have texts of their own).
_RENDERED_TEXT = (str, list, tuple, dict, set, frozenset)


@dataclass(eq=False)
class FieldSpec:
    """One field of a model, resolved.

    Attributes:
        name: The Python name.
        attribute: The DynamoDB attribute name.
        codec: Converts values to and from their stored form.
        annotation: The resolved type annotation.
        default: The default value, or ``MISSING``: of new instances, and of stored items without
            the attribute, unless the field stores a value as no attribute (see :meth:`empty`).
        default_factory: Creates the default value, or ``None``.
        default_factory_takes_data: ``default_factory`` takes the values of the fields declared
            before it (a pydantic ``Field(default_factory=lambda data: ...)``).
        role: ``"partition"`` or ``"sort"`` for primary key fields.
        template: Builds the value from other fields (derived fields are not set by hand).
        unique: Enforce uniqueness across items (see the constraints guide).
        auto: ``"created_at"``, ``"updated_at"``, ``"version"`` or ``"ttl"``.
        constraints: Length, pattern and range constraints.
        validators: Callables ``value -> value`` that raise ``ValueError``.
        outside_validator: For models whose instances validate themselves (pydantic): a callable
            ``value -> value`` that validates a value given outside an instance (keys of reads,
            values of updates) as the model validates the field, raising ``ValueError``.
        immutable: The value cannot change once the item is stored.
        repr: Shown in ``repr()``.
        description: Documentation.
        path: The class attribute (expression path) of the field.
        separators: For a field that key templates read: ``(characters, template)`` of each
            template whose separators its text values must not contain (see :class:`KeyTemplate`).
            The model's schema sets it.
        from_key: The value is read from the key, whose template has the field (ADR 0061): always
            (``True``: the field is not an attribute of the item, and writes do not store it) or
            for items without the attribute (``"if_missing"``: writes store it).
        relies_on: For a derived key: the fields whose constraints keep two items from one key (ADR 0067).
            The model's schema sets it.
    """

    name: str
    attribute: str
    codec: Codec[Any]
    annotation: Any = None
    default: Any = MISSING
    default_factory: Callable[..., Any] | None = None
    default_factory_takes_data: bool = False
    role: KeyRole | None = None
    template: KeyTemplate | None = None
    unique: bool = False
    auto: AutoField | None = None
    constraints: Constraints = field(default_factory=Constraints)
    validators: tuple[Callable[[Any], Any], ...] = ()
    outside_validator: Callable[[Any], Any] | None = None
    immutable: bool = False
    repr: bool = True
    description: str | None = None
    path: FieldPath[Any] | None = None
    separators: tuple[tuple[str, str], ...] = ()
    from_key: FromKeyMode = False
    relies_on: tuple[str, ...] = ()

    @property
    def stored(self) -> bool:
        """Whether writes store the value as an attribute (not with ``from_key=True``)."""
        return self.from_key is not True

    @property
    def has_default(self) -> bool:
        """Whether a value is supplied when none is given."""
        return self.default is not MISSING or self.default_factory is not None

    @property
    def optional(self) -> bool:
        """Whether ``None`` is an allowed value."""
        return isinstance(self.codec, OptionalCodec)

    @property
    def derived(self) -> bool:
        """Whether the value is computed (key templates)."""
        return self.template is not None

    @property
    def set_on_writes(self) -> bool:
        """Whether dynamoxy sets the value on writes (``created_at()``, ``updated_at()``, ``version()``).

        A ``ttl()`` field holds the application's value, like any field.
        """
        return self.auto in _SET_ON_WRITES

    def text_limits(self) -> Constraints:
        """The constraints that writes hold every value to: none with validators, which may change it afterwards."""
        return Constraints() if self.validators else self.constraints

    @property
    def settable_in_init(self) -> bool:
        """Whether the constructor accepts this field."""
        return self.template is None and not self.set_on_writes

    def initial(self, data: Mapping[str, Any] | None = None) -> Any:
        """The default value: a new one per call for factories, and a copy of a mutable default.

        Instances never share a mutable default (``field(default=[])``, a document), as in
        pydantic: changing the value of one instance would change it for all of them. A factory
        that takes data gets a copy of ``data``, the values of the other fields by Python name
        (``__dynamoxy_state__`` and other names that are not fields left out).
        """
        if self.default_factory is not None:
            if self.default_factory_takes_data:
                return self.default_factory({name: value for name, value in (data or {}).items() if name[:2] != "__"})
            return self.default_factory()
        default = self.default
        if default.__class__ in _SHARED_DEFAULTS or isinstance(default, enum.Enum):
            return default
        return copy.deepcopy(default)

    def empty(self) -> Any:
        """The value that this field stores as no attribute, or ``MISSING`` when there is none.

        ``None`` for fields that can be ``None``, and an empty set for set fields, since DynamoDB
        has no empty sets. A missing attribute reads back as this value, so that reads return
        what was written; fields without one read a missing attribute as their default (items
        written before the field existed). A set field that can be ``None`` stores ``None`` and
        an empty set alike, and reads both back as ``None``.
        """
        if self.optional or self.set_on_writes or self.template is not None:
            return None
        if self.codec.dynamo_type in ("SS", "NS", "BS"):
            return self.codec.decode(None)
        return MISSING

    def validate(self, value: Any) -> Any:
        """Checks a value given outside an instance: type (codec), constraints and validators.

        Pydantic models validate their fields with pydantic's validators too
        (``outside_validator``).

        Raises:
            ValueError: The value is invalid (the message says why).
        """
        value = self.check(value)
        if value is not None and self.outside_validator is not None:
            value = self.outside_validator(value)
        return value

    def check(self, value: Any) -> Any:
        """Checks a value of an instance: type (codec), constraints and validators.

        Raises:
            ValueError: The value is invalid (the message says why).
        """
        if value is None:
            if not self.optional and not self.set_on_writes and self.template is None:
                raise ValueError("must not be None")
            return None
        value = self.codec.validate(value)
        problem = self.constraints.check(value)
        if problem is not None:
            raise ValueError(problem)
        for validator in self.validators:
            value = validator(value)
        if self.separators:
            self.check_separators(value)
        return value

    def check_separators(self, value: Any) -> None:
        """Refuses a value whose text holds a separator of a key template that reads the field (ADR 0037).

        Raises:
            ValueError: The message names the separator, never the value.
        """
        codec = self.codec.inner if isinstance(self.codec, OptionalCodec) else self.codec
        document = isinstance(codec, DocumentCodec) and value is not None  # renders as the text of its map
        if not document and (not isinstance(value, _RENDERED_TEXT) or isinstance(value, enum.Enum)):
            return
        # A list or map (of an `Any` field, say) renders as its text, which holds the text inside it.
        rendered = value if isinstance(value, str) else _text(self.codec.encode(value))
        for characters, template in self.separators:
            found = [char for char in characters if char in rendered]
            if found:
                # The message names the separator, not the value (values may be personal data).
                raise ValueError(
                    f"must not contain {', '.join(map(repr, found))}, which separates the values of the key "
                    f"template {template!r}: a value holding it could render another item's key (a template "
                    "whose values must hold it names the field in KeyTemplate(..., allow_separators=...))"
                )


@dataclass(eq=False)
class IndexSpec:
    """A resolved secondary index.

    Attributes:
        name: Index name.
        kind: ``"global"`` or ``"local"``.
        partition_key: Field of the index partition key.
        sort_key: Field of the index sort key, if any.
        projection: Copied attributes.
        throughput: Capacity, for provisioned tables.
    """

    name: str
    kind: Literal["global", "local"]
    partition_key: FieldSpec
    sort_key: FieldSpec | None
    projection: Projection
    throughput: Throughput | None = None


#: ``ModelState.astray`` of most instances.
_NO_NAMES: frozenset[str] = frozenset()

#: The form of a pickled ``ModelState``: raise it when what :func:`_unpickled_state` is given changes.
_PICKLED = 1


#: What an instance held as a delete of it was called: how many writes of it had been called, and its values by field.
type _Left = tuple[int, dict[str, Any], dict[str, Any] | None]


class _Encoded(dict[str, Any]):
    """``ModelState.given`` as 0.10.0 and earlier pickled it: stored forms, by attribute (:meth:`ModelSchema.gave`)."""

    __slots__ = ()


def _unpickled_state(form: int, *values: Any) -> ModelState:
    """The state that :meth:`ModelState.__reduce__` pickled. 0.10.0 and earlier have no such function, and say so."""
    if form != _PICKLED:
        raise pickle.UnpicklingError(
            f"this instance was pickled by a later version of dynamoxy (form {form}, and this version reads "
            f"{_PICKLED}): update dynamoxy here, or read the item again"
        )
    from dynamoxy._beside import HookMade  # it needs this module

    stored, partial, given, unread, astray, read, unsure = values
    state = ModelState(stored, None, partial, given=given, unread=unread, astray=frozenset(astray))
    if read is not None and given is not None:
        state.forgotten = (None, given[0], frozenset(read))
    if unsure:
        state.beside = HookMade(None, frozenset(unsure))
    return state


@dataclass(slots=True)
class ModelState:
    """What dynamoxy knows about an instance's stored copy, and where it is stored.

    Each instance has its own state. Copies (``copy.copy``, ``copy.deepcopy``, pydantic's
    ``model_copy``) keep the repository; pickles leave it out (it holds the client), so an
    unpickled instance is loaded but not bound.

    Attributes:
        stored: The item as last read or written (stored form), or ``None`` for a new instance.
        forgotten: ``(reads, item, attributes)``: the item that the instance took its values from when it has no
            ``stored`` one, as a write was applied whose item was not read back, or it is the attributes that a
            projection read (:attr:`last`), with the names of those that it asked for (:attr:`read`).
        repository: The repository that last read or wrote the instance (``None`` until one
            did). The instance's own ``save()``, ``delete()``, ``update()``, ... use it.
        pending: The writes of the instance whose outcome is not known (cancelled, or failed, after they may have
            been sent), which its next write settles (ADR 0044), the last 20. And, in a model without a version, cut
            updates that a later write did not find, and which may still arrive (``_WritePlan.late``).
        given: ``(item, values)``: the values, by field, that came with ``item`` and are not what it says: what an
            ``after_*`` hook made of them, a default that each read makes anew (``uuid4``), and what another answer
            gave the instance. They are no changes of the application's (ADR 0066). Of the stored item it names only.
            ``(None, values)``: all that it held as its delete was called (:attr:`emptied`).
        partial: For an instance that holds only the fields a projection read
            (``project(..., as_model=True)``): the key of its item as stored, which its writes
            address (``None`` for other instances). It is not loaded, and writes of the whole item
            (``create``, ``put``, ``save``), upserts and ``copy()`` refuse it, since they would
            store defaults for the other fields; ``update()``, ``delete()`` and ``refresh()``
            work as by this key.
        calls: How many writes of the instance were called, which tells their order.
        ended: How many had been when its last answered delete was called: what they stored tells no change of a value
            that the delete left in the instance.
        loose: What the writes stored that no later call settles, made on the item that the instance holds: batch puts
            that may have been applied, and updates that were answered, and whose item could not be read.
        beside: Of a model with an ``after_load`` hook: what the load of an item gave the instance beside its
            fields, and the names there that may be of an older item than the instance is (ADR 0066).
        hooked: What the ``before_save`` hooks of its last puts changed, until one of these or a later one is answered.
        unread: Whether a write of the instance is known to have been applied, and its item could not
            be read back or did not load: the instance refuses the writes of the whole item until it is read again
            or a write answers with its item (ADR 0066).
        astray: The fields with a change that was not made from the item, and would undo what another writer stored:
            the same writes are refused as long as one of them is a change. An update that sets the field ends that,
            as does the stored value, or a read (``Repository._astray``).
        made: What an instance pickled by 0.10.0 or earlier had in place of ``given``: stored forms, by attribute.
        fell: A new object each time the instance fell behind, for the writes planned before.
        reads: Which item of a read or an update the instance became last, a new object each time: a write
            tells by it that another task's answer changed what it was made from (ADR 0066).
        sets: An object for each attribute that an answered update of the instance set, a new one each time. For
            models without a version, whose updates tell by it what others set since they were planned (ADR 0066).
        puts: How many times a batch writer queued a put of the instance.
        newest: ``(puts, item)``: an answered write of the instance, made when ``puts`` puts were queued, left this item
            (the key of one it deleted). A flush would undo it with one of those puts.
        put: ``(call, before, stored)``: the last answered put that checked no version: which call it was (``calls``),
            the version that the instance held then, and the one that it stored (without a version, its item). An
            earlier one that is answered after it does not take the instance back to its item.
        flushed: What the last flush of a batch writer made of the instance, for the writers.
    """

    stored: dict[str, Any] | None = None
    repository: Repository[Any] | None = None
    partial: dict[str, Any] | None = None
    pending: list[Any] | None = None  # copies and pickles leave it out
    # Pickles of 0.10.0 and earlier give the first six by position: no other may take their places.
    made: tuple[dict[str, Any], dict[str, Any]] | None = None
    unread: bool = False
    given: tuple[dict[str, Any] | None, dict[str, Any]] | None = None
    astray: frozenset[str] = _NO_NAMES
    reads: object = None  # copies and pickles start over
    sets: dict[str, object] | None = None  # as reads
    puts: int = 0  # as reads, and so are the two below
    newest: tuple[int, dict[str, Any]] | None = None
    flushed: Any = None
    forgotten: tuple[object, dict[str, Any], frozenset[str] | None] | None = None  # as reads
    fell: object = None  # as reads
    calls: int = 0  # as reads
    loose: list[Any] | None = None  # as reads
    put: tuple[int, Any, Any] | None = None  # as reads
    ended: int = 0  # as reads
    hooked: list[Any] | None = None  # as reads
    beside: HookMade | None = None  # pickles keep the names only

    @property
    def loaded(self) -> bool:
        """Whether the instance was read from or written to DynamoDB."""
        return self.stored is not None

    @property
    def behind(self) -> bool:
        """Whether the instance is not its item with changes made from it on top: :attr:`unread` or :attr:`astray`."""
        return self.unread or bool(self.astray)

    def caught_up(self) -> None:
        """The instance holds its item."""
        self.unread, self.astray = False, _NO_NAMES

    def forget(self) -> None:
        """The stored item is no longer the one that was read last, and what it is now is not known."""
        if self.stored is not None:
            self.stored, self.forgotten = None, (self.reads, self.stored, None)

    @property
    def last(self) -> dict[str, Any] | None:
        """The item that the instance took its values from last, also when it is forgotten."""
        if self.stored is not None:
            return self.stored
        if self.forgotten is not None:
            return self.forgotten[1] if self.forgotten[0] is self.reads else None
        return self.given[0] if self.reads is None and self.given is not None else None  # of a pickle

    @property
    def emptied(self) -> bool:
        """Whether the instance's item was deleted, by an answered delete of it: :attr:`given` holds what that left."""
        return self.given is not None and self.given[0] is None and self.last is None

    @property
    def read(self) -> frozenset[str] | None:
        """The attributes that a projection asked for, as nothing is known of the others (``None``: all)."""
        return self.forgotten[2] if self.forgotten is not None else None

    def gave(self) -> dict[str, Any]:
        """The values, by field, that came with the item the instance holds beside it (:attr:`given`)."""
        if self.given is not None and self.given[0] is self.last:
            return self.given[1]
        return _Encoded(self.made[1]) if self.made is not None and self.made[0] is self.stored else {}

    def note_write(self, item: dict[str, Any], puts: int) -> None:
        """A write that left ``item`` (its key will do) was applied, made when ``puts`` puts were queued."""
        if puts and (self.newest is None or puts >= self.newest[0]):
            self.newest = (puts, item)

    def __copy__(self) -> ModelState:
        copied = ModelState(self.stored, self.repository, self.partial, None, self.made, self.unread, self.given)
        copied.forgotten, copied.astray, copied.beside = self._left_out(), self.astray, self.beside
        return copied

    def _left_out(self) -> tuple[object, dict[str, Any], frozenset[str] | None] | None:
        """:attr:`forgotten` for a copy, whose ``reads`` start over."""
        return None if self.stored is not None or self.last is None else (None, self.last, self.read)

    def __deepcopy__(self, memo: dict[int, Any]) -> ModelState:
        return ModelState(
            copy.deepcopy(self.stored, memo),
            self.repository,
            copy.deepcopy(self.partial, memo),
            made=copy.deepcopy(self.made, memo),  # the memo keeps the stored item the same object
            given=copy.deepcopy(self.given, memo),
            unread=self.unread,
            astray=self.astray,
            forgotten=copy.deepcopy(self._left_out(), memo),
            beside=copy.deepcopy(self.beside, memo),  # the same copies as the instance has
        )

    def __reduce__(self) -> tuple[Callable[..., ModelState], tuple[Any, ...]]:
        # Without a stored item, `given` names the last one (`last`), or says that it was deleted.
        last, gave = self.last, self.gave()
        given = (last, gave) if self.emptied or (last is not None and (gave or self.stored is None)) else None
        read = sorted(self.read) if self.stored is None and self.read is not None else None
        unsure = sorted(self.beside.unsure) if self.beside is not None else []
        astray = sorted(self.astray)
        return _unpickled_state, (_PICKLED, self.stored, self.partial, given, self.unread, astray, read, unsure)


class ModelAdapter(Protocol):
    """How the schema reads, writes and creates instances of one kind of model class."""

    @property
    def gives_private(self) -> bool:
        """Whether making an instance may set its private attributes to more than their defaults."""
        ...

    def get(self, instance: Any, name: str) -> Any:
        """The value of a field (``None`` when unset)."""
        ...

    def set(self, instance: Any, name: str, value: Any) -> None:
        """Sets a field without validation (the schema validated it)."""
        ...

    def create(self, values: dict[str, Any]) -> Any:
        """A validated instance from Python values (user input)."""
        ...

    def load(self, values: dict[str, Any]) -> Any:
        """An instance from decoded stored values."""
        ...

    def state(self, instance: Any) -> ModelState | None:
        """The instance's persistence state (``None`` for classes that do not track it)."""
        ...


@dataclass(frozen=True, slots=True)
class SortKeyPrefix:
    """``entity=SortKeyPrefix("round#")``: the model's items are those whose sort key starts with ``prefix``.

    For single-table layouts that tell their rows apart by the sort key (``round#0001``,
    ``message#...``) and store no type attribute: reads of the model select its items with
    ``begins_with`` (a key condition of queries, a filter of scans), writes and keys refuse sort
    keys without the prefix, and collections and ``dynamoxy.streams.changes()`` decode each item
    into the model whose prefix it starts with. The sort key must be stored as text.

    Attributes:
        prefix: The start of every sort key of the model's items.
    """

    prefix: str

    def __post_init__(self) -> None:
        if not isinstance(self.prefix, str) or not self.prefix:
            raise ValueError(f"SortKeyPrefix needs a non-empty prefix, got {self.prefix!r}")


@dataclass(frozen=True, slots=True)
class FieldValue:
    """``entity=FieldValue("record_type", "plan")``: the model's items are those whose ``attribute`` holds ``value``.

    For single-table layouts that tell their rows apart by an attribute of their own (often an
    index key) rather than dynamoxy's ``_type``: like ``type_attribute=attribute, entity=value``,
    reads filter on it and writes store it, but the attribute may be a field of the model (so an
    index can be declared on it), which then holds the value: declare it
    ``field(template="plan")``, a derived field that nothing can set to another value.

    Attributes:
        attribute: The attribute (DynamoDB name) that holds the entity's value.
        value: The value of the model's items.
    """

    attribute: str
    value: str

    def __post_init__(self) -> None:
        if not isinstance(self.attribute, str) or not self.attribute:
            raise ValueError(f"FieldValue needs an attribute name, got {self.attribute!r}")
        if not isinstance(self.value, str) or not self.value:
            raise ValueError(f"FieldValue needs a non-empty value (text), got {self.value!r}")


@dataclass(eq=False)
class ModelOptions:
    """Class keyword options (``class User(Model, table="users", entity="User")``)."""

    table: str | None = None
    entity: str | None = None
    type_attribute: str | None = None
    abstract: bool = False
    datetime_format: DateTimeFormat = "iso"
    write_ids: bool = True
    #: ``entity=SortKeyPrefix(...)``: the prefix of the sort keys of the model's items.
    sort_key_prefix: str | None = None
    #: ``entity=FieldValue(...)``: the type attribute may be a field of the model.
    entity_field: bool = False

    def __post_init__(self) -> None:
        _check_datetime_format(self.datetime_format, "datetime_format")


#: The attribute holding the id of the write that stored an item (see ``ModelOptions.write_ids``
#: and ADR 0016): a retried write recognises its own earlier attempt by it.
WRITE_ID_ATTRIBUTE = "_wid"


_REGISTRY: dict[tuple[str, str], type[Any]] = {}
#: The type attribute of each model of ``_REGISTRY``, by the same key: ``_type``, another
#: ``type_attribute=``, or the attribute of ``entity=FieldValue(...)``.
_TYPE_ATTRIBUTES: dict[tuple[str, str], str] = {}
#: Guards _REGISTRY, _TYPE_ATTRIBUTES, _PREFIXES and _registrations: models may be declared in one
#: thread while another reads (free-threaded Python runs them at once). Readers iterate snapshots.
#: Also decides which schema of a model stays when several threads use the model first at once.
_REGISTRY_LOCK = threading.Lock()
#: Counts the registrations of models: what depends on the other models of a table (what they
#: claim of the items of a model without an entity, see :meth:`ModelSchema.rest_claims`) is
#: computed again once another model registers.
_registrations = 0


def registry_generation() -> int:
    """A number that changes whenever a model registers under its table (see :func:`register_model`)."""
    return _registrations


def models_for_table(table: str) -> dict[str, type[Any]]:
    """Models registered for a (logical) table, by entity name."""
    with _REGISTRY_LOCK:
        registered = tuple(_REGISTRY.items())
    return {entity: model for (name, entity), model in registered if name == table}


def models_of_table(table: str) -> tuple[type[Any], ...]:
    """The models of a (logical) table: by entity name, by sort key prefix, and those of neither."""
    with _REGISTRY_LOCK:
        plain = tuple(_PLAIN.get(table, ()))
    return tuple(dict.fromkeys((*models_for_table(table).values(), *prefixed_models(table).values(), *plain)))


def stores_guards(table: str) -> bool:
    """Whether a model of a (logical) table has unique fields, whose guard items are in the table too."""
    for model in models_of_table(table):
        with contextlib.suppress(Exception):  # its declaration is refused: it stores nothing
            if schema_of(model).unique_fields:
                return True
    return False


def register_entity(table: str | None, entity: str | None, model: type[Any], type_attribute: str = "_type") -> None:
    """Registers a model under its table and entity name (for decoding mixed collections)."""
    global _registrations
    if table is None or entity is None:
        return
    with _REGISTRY_LOCK:
        _REGISTRY[(table, entity)] = model
        _TYPE_ATTRIBUTES[(table, entity)] = type_attribute
        _registrations += 1


def resolve_options(
    model: type[Any],
    inherited: ModelOptions,
    *,
    table: str | None,
    entity: str | SortKeyPrefix | FieldValue | None,
    type_attribute: Any,
    abstract: bool,
    datetime_format: DateTimeFormat | None,
    write_ids: bool | None,
) -> ModelOptions:
    """The options of a model class from its class keywords and its base's (``type_attribute`` ``MISSING``: not given).

    Raises:
        TypeError: ``entity=SortKeyPrefix(...)`` or ``FieldValue(...)`` with ``type_attribute=``.
    """
    resolved_table = table if table is not None else (inherited.table if not abstract else None)
    sort_key_prefix: str | None = None
    entity_field = False
    if isinstance(entity, (SortKeyPrefix, FieldValue)):
        if type_attribute is not MISSING:
            raise TypeError(
                f"{model.__name__}: entity={entity!r} tells the model's items apart by itself: leave out "
                "type_attribute="
            )
        if isinstance(entity, SortKeyPrefix):
            sort_key_prefix, entity, type_attribute = entity.prefix, None, None
        else:
            entity_field, type_attribute, entity = True, entity.attribute, entity.value
    resolved_type_attribute = inherited.type_attribute if type_attribute is MISSING else type_attribute
    if resolved_type_attribute is None and entity is not None:
        resolved_type_attribute = "_type"
    return ModelOptions(
        table=resolved_table,
        entity=entity if entity is not None else (model.__name__ if resolved_type_attribute else None),
        type_attribute=resolved_type_attribute,
        abstract=abstract or resolved_table is None,
        datetime_format=inherited.datetime_format if datetime_format is None else datetime_format,
        write_ids=inherited.write_ids if write_ids is None else write_ids,
        sort_key_prefix=sort_key_prefix,
        entity_field=entity_field,
    )


def register_model(options: ModelOptions, model: type[Any]) -> None:
    """Registers a model class that is stored in a table under its entity name or sort key prefix."""
    if options.abstract:
        return
    register_entity(options.table, options.entity, model, options.type_attribute or "_type")
    register_prefix(options.table, options.sort_key_prefix, model)
    if options.table is not None and options.entity is None and options.sort_key_prefix is None:
        _register_plain(options.table, model)


#: The models of each table that have neither an entity name nor a sort key prefix.
_PLAIN: dict[str, weakref.WeakSet[type[Any]]] = {}


def _register_plain(table: str, model: type[Any]) -> None:
    global _registrations
    with _REGISTRY_LOCK:
        _PLAIN.setdefault(table, weakref.WeakSet()).add(model)
        _registrations += 1


_PREFIXES: dict[tuple[str, str], type[Any]] = {}


def register_prefix(table: str | None, prefix: str | None, model: type[Any]) -> None:
    """Registers a model of ``entity=SortKeyPrefix(prefix)`` under its table."""
    global _registrations
    if table is None or prefix is None:
        return
    with _REGISTRY_LOCK:
        _PREFIXES[(table, prefix)] = model
        _registrations += 1


def prefixed_models(table: str) -> dict[str, type[Any]]:
    """Models of ``entity=SortKeyPrefix(...)`` registered for a (logical) table, by prefix."""
    with _REGISTRY_LOCK:
        registered = tuple(_PREFIXES.items())
    return {prefix: model for (name, prefix), model in registered if name == table}


def model_of_prefix(prefixes: Mapping[str, type[Any]], value: Any) -> type[Any] | None:
    """The model whose prefix starts the sort key ``value`` (the longest one), or ``None``."""
    prefix = prefix_of(prefixes, value)
    return prefixes[prefix] if prefix is not None else None


def prefix_of(prefixes: Iterable[str], value: Any) -> str | None:
    """The longest of ``prefixes`` that starts the sort key ``value``, or ``None``."""
    if not isinstance(value, str):
        return None
    return max((prefix for prefix in prefixes if value.startswith(prefix)), key=len, default=None)


class EntityClaims:
    """The entities of the other models of a table, which a model without an entity leaves to them.

    So does a model of ``entity=SortKeyPrefix(...)`` with longer prefixes that start with its own
    (see :meth:`nested`).

    A model without an entity (no ``entity=``) reads as its own the items that no other model of
    its table claims (ADR 0028): an item is another model's when its type attribute holds that
    model's entity name (``entity="Admin"``, or ``entity=FieldValue(...)``), or when its sort key
    starts with that model's ``entity=SortKeyPrefix(...)``.

    Args:
        typed: For each type attribute, the models by the entity name their items store in it.
        prefixes: The models of sort key prefixes, by prefix.
    """

    __slots__ = ("prefixes", "typed")

    def __init__(self, typed: dict[str, dict[str, type[Any]]], prefixes: dict[str, type[Any]]) -> None:
        self.typed: dict[str, dict[str, type[Any]]] = typed
        self.prefixes: dict[str, type[Any]] = prefixes

    def nested(self, prefix: str) -> EntityClaims | None:
        """What the models of longer sort key prefixes that start with ``prefix`` claim (``None``: nothing)."""
        longer = {
            other: model for other, model in self.prefixes.items() if other != prefix and other.startswith(prefix)
        }
        return EntityClaims({}, longer) if longer else None

    def owner(self, item: Mapping[str, Any], sort_attribute: str | None) -> tuple[type[Any], str] | None:
        """The model that claims ``item`` (or a key), and how, for messages; ``None`` where none does.

        ``sort_attribute`` is the table's sort key, whose prefixes tell the items of
        ``entity=SortKeyPrefix(...)`` (the longest one wins).
        """
        for attribute, entities in self.typed.items():
            value = item.get(attribute)
            model = entities.get(value) if isinstance(value, str) else None
            if model is not None:
                return model, f"{attribute} is {value!r}"
        if self.prefixes and sort_attribute is not None:
            prefix = prefix_of(self.prefixes, item.get(sort_attribute))
            if prefix is not None:
                return self.prefixes[prefix], f"its sort key starts with {prefix!r}"
        return None


def table_claims(table: str, model: type[Any]) -> EntityClaims | None:
    """What the models of ``table`` other than ``model`` claim of its items (``None``: nothing).

    See :class:`EntityClaims`.
    """
    with _REGISTRY_LOCK:
        registered = tuple((key, other, _TYPE_ATTRIBUTES[key]) for key, other in _REGISTRY.items())
        prefixed = tuple(_PREFIXES.items())
    typed: dict[str, dict[str, type[Any]]] = {}
    for key, other, type_attribute in registered:
        if key[0] == table and other is not model:
            typed.setdefault(type_attribute, {})[key[1]] = other
    prefixes = {prefix: other for (name, prefix), other in prefixed if name == table and other is not model}
    return EntityClaims(typed, prefixes) if typed or prefixes else None


def _inside(error: ItemDecodeError) -> str:
    return "; ".join(str(problem) for problem in error.errors) or str(error)


def invalid_given(problem: str) -> str:
    """The message for a value the caller gave, from ``problem``: what a read says of it once it is stored."""
    return f"holds an invalid value: {problem}".replace("a stored ", "a ")


def unreadable(error: ItemDecodeError) -> str:
    """What is wrong with a value the caller gave, which a read could not decode, as the message of its error."""
    return invalid_given(_inside(error))


class ModelSchema:
    """Everything dynamoxy needs to persist one model class."""

    def __init__(
        self,
        model: type[Any],
        *,
        options: ModelOptions,
        fields: list[FieldSpec],
        index_declarations: Iterable[_IndexDeclaration],
        adapter: ModelAdapter,
        validators: list[Callable[[Any], None]],
        hooks: dict[HookPoint, list[Callable[..., Any]]],
    ) -> None:
        self.model = model
        self.options = options
        self.adapter = adapter
        self.state: Callable[[Any], ModelState | None] = adapter.state  # the persistence state of an instance
        self.validators = validators
        self.hooks = hooks
        fields = _with_separators(fields)
        self.fields: dict[str, FieldSpec] = {spec.name: spec for spec in fields}
        self.attributes: dict[str, FieldSpec] = {}
        for spec in fields:
            if spec.attribute in self.attributes:
                other = self.attributes[spec.attribute]
                raise TypeError(f"{model.__name__}: {other.name} and {spec.name} are both stored as {spec.attribute!r}")
            self.attributes[spec.attribute] = spec
        self.table: str | None = options.table
        self.entity: str | None = options.entity
        self.type_attribute: str | None = options.type_attribute
        self.sort_key_prefix: str | None = options.sort_key_prefix
        # What the other models of the table claim, for a model without a type attribute, and the
        # registry generation it was computed for (see rest_claims()).
        self._claims: tuple[int, EntityClaims | None] = (-1, None)
        if self.type_attribute is not None and self.type_attribute in self.attributes:
            if not options.entity_field:
                raise TypeError(
                    f"{model.__name__}: the type attribute {self.type_attribute!r} clashes with a field; "
                    "choose another type_attribute=, or declare the entity with "
                    f"entity=dynamoxy.FieldValue({self.type_attribute!r}, {self.entity!r})"
                )
            self._check_entity_field(self.attributes[self.type_attribute])
        partitions = [spec for spec in fields if spec.role == "partition"]
        sorts = [spec for spec in fields if spec.role == "sort"]
        self.is_table: bool = self.table is not None and not options.abstract
        # Items of the table store the id of the write that stored them (documents are not items).
        self.write_ids: bool = options.write_ids and self.is_table
        if self.write_ids and WRITE_ID_ATTRIBUTE in self.attributes:
            raise TypeError(
                f"{model.__name__}: a field is stored as {WRITE_ID_ATTRIBUTE!r}, the attribute of write ids; "
                "store it under another attribute_name=, or pass write_ids=False"
            )
        if self.is_table:
            if len(partitions) != 1:
                raise TypeError(
                    f"{model.__name__} (table {self.table!r}) needs exactly one partition key field, "
                    f"found {len(partitions)}; declare one with dynamoxy.partition_key()"
                )
            if len(sorts) > 1:
                raise TypeError(f"{model.__name__} has {len(sorts)} sort key fields; at most one is allowed")
        self.partition_key: FieldSpec | None = partitions[0] if partitions else None
        self.sort_key: FieldSpec | None = sorts[0] if sorts else None
        #: The fields that items do not hold (``from_key=True``), by the attribute they would be. They are not in
        #: :attr:`attributes`: an attribute of that name is as any other that no field declares (ADR 0014).
        self.unstored: dict[str, FieldSpec] = {}
        for spec in fields:
            if spec.from_key is not False:
                problem = refusal(f"{model.__name__}.{spec.name}", spec, self.key_fields())
                if problem is not None:
                    raise TypeError(problem)
            if not spec.stored:
                self.unstored[spec.attribute] = self.attributes.pop(spec.attribute)
        for spec in (self.partition_key, self.sort_key):
            if spec is not None and spec.codec.key_type() is None:
                raise TypeError(
                    f"{model.__name__}.{spec.name}: key attributes must be stored as text, numbers or bytes, "
                    f"not {spec.codec.describe()}"
                )
            if spec is not None and spec.optional and spec.template is None:
                raise TypeError(f"{model.__name__}.{spec.name}: key attributes cannot be optional")
        for spec in fields:
            if spec.template is not None:
                for name in spec.template.fields:
                    if name not in self.fields:
                        raise TypeError(
                            f"{model.__name__}.{spec.name}: the template {spec.template.template!r} refers to "
                            f"{name!r}, which is not a field"
                        )
                    if self.fields[name].template is not None:
                        raise TypeError(
                            f"{model.__name__}.{spec.name}: templates cannot refer to derived fields ({name})"
                        )
        if self.sort_key_prefix is not None and (self.sort_key is None or self.sort_key.codec.key_type() != "S"):
            raise TypeError(
                f"{model.__name__}: entity=SortKeyPrefix({self.sort_key_prefix!r}) tells items apart by their sort "
                "key, which the model needs, stored as text"
            )
        self.unique_fields: list[FieldSpec] = [spec for spec in fields if spec.unique]
        for spec in self.unique_fields:
            if spec.role is not None:
                raise TypeError(f"{model.__name__}.{spec.name}: key attributes are unique already; remove unique=True")
            if spec.codec.dynamo_type in _COLLECTION_TYPES:
                # The guard key is the value as text, which has no canonical form for collections
                # (a set's order depends on the hash seed of the process).
                raise TypeError(
                    f"{model.__name__}.{spec.name}: only strings, numbers, binary values and booleans can be "
                    f"unique, not {spec.codec.describe()}; remove unique=True"
                )
        self.version_field: FieldSpec | None = self._single(fields, "version")
        self.created_at_field: FieldSpec | None = self._single(fields, "created_at")
        self.updated_at_field: FieldSpec | None = self._single(fields, "updated_at")
        self.ttl_field: FieldSpec | None = self._single(fields, "ttl")
        #: What reads the ``from_key`` fields from each key attribute (none for most models).
        self.key_parsers: tuple[KeyParser, ...] = (
            tuple(
                KeyParser(f"{model.__name__}.{spec.name}", spec, self.fields)
                for spec in self.key_fields()
                if spec.template is not None and any(self.fields[name].from_key for name in spec.template.fields)
            )
            if self.is_table
            else ()
        )
        self._parse_key: Callable[[Mapping[str, Any]], dict[str, Any]] | None = (
            reader(self.key_parsers) if self.key_parsers else None
        )
        self.indexes: dict[str, IndexSpec] = {}
        for declaration in index_declarations:
            self._add_index(declaration)
        if self.is_table:
            self._refuse_ambiguous_keys()
        self.codecs: dict[str, Codec[Any]] = {spec.name: spec.codec for spec in fields}
        self._plan(fields)

    def _refuse_ambiguous_keys(self) -> None:
        """Refuses the templates of keys that two sets of values can render alike (ADR 0067).

        Of the table's key, of an index, and of unique values, which are the keys of their guards. Others are only
        stored: no item is found, kept out or replaced by their text.

        Raises:
            TypeError: The message has two such sets of values, and says what to do.
        """
        kinds = {spec.name: "key" for spec in self.key_fields()}
        for index in self.indexes.values():
            for spec in (index.partition_key, index.sort_key):
                if spec is not None:
                    kinds.setdefault(spec.name, f"key in the index {index.name!r}")
        for spec in self.unique_fields:
            kinds.setdefault(spec.name, "unique value")
        for name, kind in kinds.items():
            template = self.fields[name].template
            if template is None or template.allow_ambiguous:
                continue
            found = collision(template, self.fields)
            held: dict[str, FieldSpec] = {}
            if found is not None:
                found, held = self._held_to_limits(template, found)
            if found is None:
                self.fields[name].relies_on = self._relied_on(template, held)
                continue
            example = ""
            if found.text is not None:
                one, other = (
                    ", ".join(f"{field}={text!r}" for field, text in values.items()) for values in found.values
                )
                example = f": {found.text!r} is that of {one} and of {other}"
            where = f"between {' and '.join(found.between)}" if found.between else "between any two values"
            keep = copy.copy(template)
            keep.allow_ambiguous = True
            if kind.startswith("key in the index") and not self.fields[name].unique:  # items may share it
                left = (
                    "filter queries of the index on the fields too, as they return the items of all values with one key"
                )
            else:
                left = "make sure in your code that no two items get one key"
            raise TypeError(
                f"{self.model.__name__}.{name}: the template {template.template!r} can give two items the same "
                f"{kind}{example}. Put a separator that neither value can hold (a character that is no letter or "
                f"digit, such as '#') {where}. If stored items have keys of this form, which a separator would change, "
                f"keep it with template={keep!r}, and {left}"
            )

    def _held_to_limits(self, template: KeyTemplate, found: Collision) -> tuple[Collision | None, dict[str, FieldSpec]]:
        """What is left of ``found`` with the constraints that pydantic checks (``None``: nothing), and those fields.

        If they tell the values apart, writes run pydantic's validators of the fields that it takes: pydantic itself
        does not check what ``model_copy(update=...)`` and ``model_construct()`` put into an instance.
        """
        held = {
            name: dataclasses.replace(self.fields[name], constraints=limits(), validators=())
            for name in dict.fromkeys(template.fields)
            if (limits := getattr(self.fields[name].outside_validator, "limits", None)) is not None
        }
        if not held:
            return found, {}
        left = collision(template, {**self.fields, **held})
        if left is not None:
            return left, {}
        for name in self._relied_on(template, held):
            # Pydantic's own check, whole: these constraints are only what the text of a key depends on.
            spec = self.fields[name]
            if spec.outside_validator is not None and spec.outside_validator not in spec.validators:
                spec.validators = (*spec.validators, spec.outside_validator)
        return None, held

    def _relied_on(self, template: KeyTemplate, held: Mapping[str, FieldSpec]) -> tuple[str, ...]:
        """The fields without whose constraints ``template`` could give two items one key (``held``: of pydantic)."""
        fields = {**self.fields, **held}
        relied = []
        for name in dict.fromkeys(template.fields):
            if vars(fields[name].text_limits()) == vars(Constraints()):
                continue
            free = {**fields, name: dataclasses.replace(fields[name], constraints=Constraints())}
            if collision(template, free) is None:
                fields = free  # the key does not need this one
            else:
                relied.append(name)
        return tuple(relied)

    def _plan(self, fields: list[FieldSpec]) -> None:
        """Precomputes what every validation, encoding and decoding does (fields never change)."""
        self._key_specs: tuple[FieldSpec, ...] = tuple(self.key_fields())
        # The paths of the key fields (``User.user_id``), once a read by key is given their values.
        self._key_paths: tuple[Any, ...] | None = None
        self._key_owners_cache: dict[str, tuple[FieldSpec, str]] | None = None  # once the indexes are known
        # Datetimes stored as epoch seconds or milliseconds (TTL attributes): writes round them down
        # on the instance too, which pydantic models do not do on construction.
        self._epoch_fields: tuple[tuple[str, DateTimeCodec], ...] = tuple(
            (spec.name, codec)
            for spec in self.fields.values()
            for codec in [spec.codec.inner if isinstance(spec.codec, OptionalCodec) else spec.codec]
            if isinstance(codec, DateTimeCodec) and codec.format in ("epoch", "epoch_ms")
        )
        self._key_attributes: tuple[str, ...] = tuple(spec.attribute for spec in self._key_specs)
        self._key_attribute_set: frozenset[str] = frozenset(self._key_attributes)
        # Key fields built by a template, whose stored values given by callers must fit it.
        self._templated_keys: tuple[FieldSpec, ...] = tuple(spec for spec in self._key_specs if spec.template)
        # The fields a key template uses: part of the key, so updates cannot change them.
        self._key_template_fields: frozenset[str] = frozenset(
            name for spec in self._key_specs if spec.template is not None for name in spec.template.fields
        )
        # A hashable identity of a stored key or of the item that has it (both hold every key
        # attribute): the key values, in key order. Float keys compare as the numbers DynamoDB
        # returns (0.1 is stored and read back as Decimal("0.1")).
        attributes = self._key_attributes
        self._key_identity: Callable[[Mapping[str, Any]], Any] = (
            operator.itemgetter(*attributes) if attributes else lambda _: ()
        )
        # Number keys may hold floats where stored keys hold Decimals: a raw key a caller gives
        # ({"n": 0.1}) is the item DynamoDB returns as Decimal("0.1"). See _number_key also for
        # numbers chosen to collide.
        numbers = [spec.codec.key_type() == "N" for spec in self._key_specs]
        if any(numbers) and len(attributes) == 1:
            (only,) = attributes
            self._key_identity = lambda key: (_number_key(key[only]),)
        elif any(numbers):
            # The hash of a tuple has no random key either: pairs of plain ints can be chosen to
            # collide, unless something in front of the second one is unknown to who chooses them.
            partition, sort = attributes
            mixed = not all(numbers)
            self._key_identity = lambda key: (_number_key(key[partition], plain=mixed), _number_key(key[sort]))
        self._immutable: tuple[FieldSpec, ...] = tuple(
            spec for spec in fields if spec.immutable and spec.role is None and spec.template is None
        )
        # The attributes the model writes itself (its fields and the type attribute).
        self._stored_names: frozenset[str] = frozenset(self.attributes) | (
            {self.type_attribute} if self.type_attribute is not None else set()
        )
        self._derived: tuple[FieldSpec, ...] = tuple(spec for spec in fields if spec.template is not None)
        # (name, check of non-None values, optional) of the fields `validate` checks.
        self._validated: tuple[tuple[str, Callable[[Any], Any], bool], ...] = tuple(
            (spec.name, _value_check(spec), spec.optional)
            for spec in fields
            if spec.template is None and not spec.set_on_writes
        )
        # name -> how `_checked_key` checks the key values callers give: like `validate` does
        # (constraints and validators), or with the codec alone for derived and automatic fields,
        # whose values writes compute.
        self._read_validated = [
            spec
            for spec in fields
            if spec.outside_validator is not None
            and (spec.name in self._key_template_fields or (spec.role is not None and spec.template is None))
        ]
        self._key_checks: dict[str, Callable[[Any], Any]] = {spec.name: spec.codec.validate for spec in fields}
        self._key_checks.update(
            (name, self.fields[name].validate if self.fields[name].outside_validator is not None else check)
            for name, check, _ in self._validated
        )
        # A primary key field that only other templates read (`field(template="USER#{user_id}")`)
        # addresses its item by its own value: reads and writes by key take a stored value that
        # holds a separator, which writes of the whole item refuse (ADR 0037).
        for spec in self._key_specs:
            if spec.template is None and spec.separators:
                plain = dataclasses.replace(spec, separators=())
                self._key_checks[spec.name] = (
                    plain.validate if plain.outside_validator is not None else _value_check(plain)
                )
        # (name, attribute, encode, spec) in field order.
        self._encoders: tuple[tuple[str, str, Callable[[Any], Any], FieldSpec], ...] = tuple(
            (spec.name, spec.attribute, _encoding(spec.codec), spec) for spec in fields if spec.stored
        )
        # attribute -> (name, decode (None: values are stored as they are), type the decoder
        # returns unchanged, so values of exactly that type skip it)
        self._decoders: dict[str, tuple[str, Callable[[Any], Any] | None, type | None]] = {
            spec.attribute: (spec.name, *_decoding(spec.codec)) for spec in fields if spec.stored
        }
        # The values of a stored item's fields in one pass, or None when the item needs the slow path of
        # `_decode` (an attribute that does not decode, a required attribute missing), which reports why.
        self._values_of: Callable[[Mapping[str, Any]], dict[str, Any] | None] = _compile_decoder(
            self.model.__name__, fields, parse_key=self._parse_key
        )
        # Decoders of partial instances, by the attributes a projection read (see decode_partial).
        self._partial_decoders: dict[frozenset[str], Callable[[Mapping[str, Any]], dict[str, Any] | None]] = {}
        #: What the application may change: (name, attribute, encode, whether its values may hold both 1 and True), with
        #: the type of a list or dict instead of its ``encode`` when it is stored as it is.
        self._changeable: tuple[tuple[str, str, Callable[[Any], Any], bool], ...] = tuple(
            (name, attribute, _plain_container(spec.codec) or encode, _is_untyped(spec.codec))
            for name, attribute, encode, spec in self._encoders
            if spec.role is None and spec.template is None and not spec.set_on_writes and not spec.from_key
        )
        self._changeable_by_attribute = {field[1]: field for field in self._changeable}
        self._changeable_names = tuple(name for name, *_ in self._changeable)
        self._changeable_encoders = {name: encode for name, _, encode, _ in self._changeable}
        self._converts_stored: bool = getattr(self.adapter, "converts_stored", False)
        # Those whose values cannot change in place, with their names and attributes: one that is the very object of
        # the item is unchanged. And the others.
        whole = [_is_whole(self.fields[name].codec) for name, *_ in self._changeable]
        self._whole_fields = tuple(itertools.compress(self._changeable, whole))
        self._whole_names = tuple(name for name, *_ in self._whole_fields)
        self._whole_attributes = tuple(attribute for _, attribute, *_ in self._whole_fields)
        self._other_fields = tuple(field for field, one in zip(self._changeable, whole, strict=True) if not one)
        self._other_names = tuple(name for name, *_ in self._other_fields)
        self._load_partial: Callable[[dict[str, Any], ModelState, list[str]], Any] | None = getattr(
            self.adapter, "load_partial", None
        )
        # Fields whose default factory takes the values of the others (pydantic's `lambda data: ...`).
        self._data_factories: tuple[FieldSpec, ...] = tuple(spec for spec in fields if spec.default_factory_takes_data)
        self._load_stored: Callable[[dict[str, Any], dict[str, Any], Repository[Any] | None], Any] | None = getattr(
            self.adapter, "load_stored", None
        )
        # Fields whose default factory takes the other values, which decoding computes for items
        # without the attribute (adapters whose models do it themselves leave them out: pydantic).
        self._value_defaults: tuple[FieldSpec, ...] = (
            ()
            if getattr(self.adapter, "computes_value_defaults", False)
            else tuple(spec for spec in fields if spec.default_factory_takes_data)
        )
        # Sets an instance's fields and stored item at once (adapters whose instances take decoded
        # values as they are: native models).
        self._load_into: Callable[[Any, dict[str, Any], dict[str, Any], Repository[Any] | None], None] | None = getattr(
            self.adapter, "load_into", None
        )
        # (name, settable in the constructor, spec, check of non-None values) in field order.
        self._init_plan: tuple[tuple[str, bool, FieldSpec, Callable[[Any], Any]], ...] = tuple(
            (spec.name, spec.settable_in_init, spec, _value_check(spec)) for spec in fields
        )
        self._timestamps = self.created_at_field is not None or self.updated_at_field is not None
        # Fields dynamoxy sets on writes (empty in new instances and copies).
        self._automatic: tuple[str, ...] = tuple(spec.name for spec in fields if spec.set_on_writes)
        #: What every write sets, or renders from other fields: it does not tell which of two items is the newer one.
        self._computed_attributes: frozenset[str] = frozenset(
            (
                WRITE_ID_ATTRIBUTE,
                *(spec.attribute for spec in fields if spec.template is not None or spec is self.updated_at_field),
            )
        )
        #: Fields that a write may set on its instance and the application may assign too: ``created_at``, and epoch
        #: datetimes, which are stored in whole units.
        self._assignable: tuple[str, ...] = tuple(
            spec.name
            for spec in fields
            if spec is self.created_at_field
            or (not spec.set_on_writes and any(spec.name == name for name, _ in self._epoch_fields))
        )
        self._settable: frozenset[str] = frozenset(spec.name for spec in fields if spec.settable_in_init)
        self._dict_backed: bool = bool(getattr(self.adapter, "dict_backed", False))
        self._paths: dict[str, Path[Any]] = {}

    def automatic_time(self, spec: FieldSpec, now: datetime) -> datetime:
        """``now`` as a read of the item returns it from ``spec``, a ``created_at()`` or ``updated_at()`` field."""
        codec = spec.codec.inner if isinstance(spec.codec, OptionalCodec) else spec.codec
        now = codec.validate(now)  # whole units of an epoch format
        # A codec of the application's own may store less than its validate() keeps.
        return now if type(codec) is DateTimeCodec else codec.decode(codec.encode(now))

    def _path(self, attribute: str) -> Path[Any]:
        """The expression path of a top-level attribute (paths are immutable: one per attribute)."""
        path = self._paths.get(attribute)
        if path is None:
            path = self._paths[attribute] = Path(attribute)
        return path

    def _check_entity_field(self, spec: FieldSpec) -> None:
        """Refuses a field named by ``entity=FieldValue(...)`` that could hold another value than the entity's.

        Raises:
            TypeError: The field is not a constant template of the value.
        """
        name, value = self.model.__name__, self.entity
        constant = spec.template is not None and spec.template.is_constant and spec.template.template == value
        if not constant:
            # A field that an application could set (a default) could hold another entity's value,
            # which updates would store: only a constant template, derived and never set, holds it.
            raise TypeError(
                f"{name}.{spec.name} holds the entity's value {value!r} (entity=FieldValue(...)): declare it "
                f"field(template={value!r}), which every write stores and nothing can change"
            )

    def check_prefix(self, key: Mapping[str, Any]) -> None:
        """Refuses a key (or an item) whose sort key does not start with ``entity=SortKeyPrefix(...)``'s prefix.

        Raises:
            ValidationError: The sort key does not start with the prefix (the message names the
                prefix, not the value; ``.errors`` holds the :class:`FieldError`).
        """
        prefix = self.sort_key_prefix
        if prefix is None or self.sort_key is None:
            return
        value = key.get(self.sort_key.attribute)
        if not isinstance(value, str) or not value.startswith(prefix):
            name = self.sort_key.name
            problem = (
                f"must start with {prefix!r} (entity=SortKeyPrefix(...)): another sort key would address another "
                "entity's item"
            )
            raise validation_error(f"{self.model.__name__}.{name}: {problem}", [FieldError(name, problem, value)])

    def rest_claims(self) -> EntityClaims | None:
        """What the other models of the table claim of the items this model would read as its own.

        A model without an entity reads the items that no other model of its table claims, by an
        entity name, a ``FieldValue`` or a ``SortKeyPrefix`` (ADR 0028). A model of a sort key
        prefix (``"order#"``) leaves the items of a longer one that starts with it
        (``"order#line#"``) to that model (ADR 0025). Computed again once another model registers.

        Returns:
            ``None`` when the other models claim nothing, and for a model with a type attribute or
            not stored in a table.
        """
        if self.type_attribute is not None:
            return None
        cached = self._claims  # read for every key: without a call where it is known
        return cached[1] if cached[0] == _registrations else self._claims_of_others()

    def _claims_of_others(self) -> EntityClaims | None:
        """What the other models of the table claim, also for a model with a type attribute (of items that lack it)."""
        cached = self._claims
        generation = _registrations  # before computing: a model registered meanwhile computes again
        if cached[0] != generation:
            table = self.table
            claims = None
            if table is not None and self.is_table:
                claims = table_claims(table, self.model)
                if claims is not None and self.sort_key_prefix is not None:
                    claims = claims.nested(self.sort_key_prefix)
            cached = self._claims = (generation, claims)
        return cached[1]

    def _key_owners(self) -> dict[str, tuple[FieldSpec, str]]:
        """The key attributes of the table and its indexes: (field, what it keys) by attribute name."""
        owners = self._key_owners_cache
        if owners is None:
            owners = {spec.attribute: (spec, "the table") for spec in self._key_specs}
            for index in self.indexes.values():
                for spec in (index.partition_key, index.sort_key):
                    if spec is not None:
                        owners.setdefault(spec.attribute, (spec, f"index {index.name!r}"))
            self._key_owners_cache = owners
        return owners

    def check_key_values(self, item: Mapping[str, Any], *, reading: bool = False) -> None:
        """Refuses empty text or binary in an attribute that keys the table or one of its indexes.

        DynamoDB refuses such a value in a key attribute (``The AttributeValue for a key attribute
        cannot contain an empty string value``) after the request is sent: this says so before.

        Raises:
            ValidationError: The field, and what it keys (never the value).
        """
        owners = self._key_owners()
        for attribute, (spec, keyed) in owners.items():
            value = item.get(attribute)
            if not value and isinstance(value, (str, bytes)):
                kind = "text" if isinstance(value, str) else "binary value"
                hint = (
                    "give it a value"
                    if reading or keyed == "the table"
                    else "make the field optional: None stores no attribute, which leaves the item out of the index"
                )
                problem = (
                    f"must not be empty: it is a key attribute of {keyed}, and DynamoDB refuses an empty {kind} "
                    f"in keys ({hint})"
                )
                raise validation_error(
                    f"{self.model.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem, value)]
                )

    def check_claims(self, item: Mapping[str, Any]) -> None:
        """Refuses the key (or the item) of a write that would address another model's item or a guard item.

        A partition key value that starts with the guard items' prefix (``_unique#``) addresses
        the guard item of a unique value, which dynamoxy keeps in the same table: no model's write
        may replace, update or delete one (key values come from requests). A key of a model
        without an entity that another model's entity claims (or of a sort key prefix, that a
        longer one starting with it claims), stored, would be the other model's
        item, which reads of this model leave out. A key tells the claims of sort key prefixes
        (and of a type attribute that is a key attribute); an item, those of the type attributes
        it holds too.

        Raises:
            ValidationError: The partition key value starts with the guard items' prefix, or
                another model of the table claims the key or item (the message names the field
                and the prefix, or the other model and how, never the value; ``.errors`` holds the
                :class:`FieldError`).
        """
        self.check_key_values(item)
        partition = self.partition_key
        if partition is not None:
            value = item.get(partition.attribute)
            if isinstance(value, str) and value.startswith(GUARD_PREFIX):
                name = partition.name
                problem = (
                    f"must not start with {GUARD_PREFIX!r}: such keys address the guard items of unique values, "
                    "which dynamoxy keeps in the same table"
                )
                raise validation_error(f"{self.model.__name__}.{name}: {problem}", [FieldError(name, problem, value)])
        claims = self.rest_claims()
        if claims is None:
            return
        found = claims.owner(item, self.sort_key.attribute if self.sort_key is not None else None)
        if found is not None:
            name = self.model.__name__
            other, why = found
            problem = (
                f"an item with this key is another model's, {other.__name__} ({why}), and reads of {name} "
                f"leave such items out: give the {name} a key that no other model of the table claims"
            )
            key_field = self.sort_key if self.sort_key is not None else self.partition_key
            path = key_field.name if key_field is not None else "key"
            raise validation_error(f"{name}: {problem}", [FieldError(path, problem)])

    def _single(self, fields: list[FieldSpec], auto: AutoField) -> FieldSpec | None:
        matching = [spec for spec in fields if spec.auto == auto]
        if len(matching) > 1:
            raise TypeError(f"{self.model.__name__} declares {len(matching)} {auto} fields; at most one is allowed")
        return matching[0] if matching else None

    def _resolve_field(self, value: str | FieldPath[Any] | None, index: str, keyword: str) -> FieldSpec:
        what = f"index {index!r} {keyword.replace('_', ' ')}"
        _check_field_argument(value, f"{self.model.__name__}: index {index!r}", keyword)
        name = _field_name(value)
        if name == "":
            raise TypeError(
                f"{self.model.__name__}: {what} is a field that is not declared on a model class: pass the field "
                "name as a string"
            )
        if name is None:
            raise TypeError(f"{self.model.__name__}: {what} is required")
        spec = self.fields.get(name) or self.attributes.get(name)
        if spec is None:
            raise TypeError(f"{self.model.__name__}: {what} {name!r} is not a field")
        if spec.from_key:
            raise TypeError(
                f"{self.model.__name__}: {what} {name!r} is read from the table's key (from_key), so items need not "
                f"hold the attribute, and those without it are not in the index: declare the index on an attribute "
                f"that every item stores, such as field(template={'{' + name + '}'!r})"
            )
        if spec.codec.key_type() is None:
            kind = spec.codec.describe()
            raise TypeError(
                f"{self.model.__name__}: {what} {name!r} must be stored as text, numbers or bytes, not {kind}"
            )
        return spec

    def _resolve_projection(self, projection: Projection, index: str) -> Projection:
        try:
            resolved = projection.resolved()
        except TypeError as error:
            raise TypeError(f"{self.model.__name__}: index {index!r}: {error}") from None
        for name in resolved.attributes:
            if name in self.fields and not self.fields[name].stored:
                raise TypeError(
                    f"{self.model.__name__}: index {index!r}: Projection.include() names {name}, which items do not "
                    "store: it is read from the table's key (from_key), which every index holds; leave it out"
                )
        return resolved

    def _add_index(self, declaration: _IndexDeclaration) -> None:
        name = declaration.name
        if name is None:
            raise TypeError(f"{self.model.__name__}: an index has no name")
        if name in self.indexes:
            raise TypeError(f"{self.model.__name__}: two indexes are named {name!r}")
        if declaration.kind == "local":
            if self.partition_key is None or self.sort_key is None:
                raise TypeError(f"{self.model.__name__}: local index {name!r} needs a table with a sort key")
            partition = self.partition_key
        else:
            partition = self._resolve_field(declaration.partition_key, name, "partition_key")
        sort = None
        if declaration.sort_key is not None:
            sort = self._resolve_field(declaration.sort_key, name, "sort_key")
        self.indexes[name] = IndexSpec(
            name=name,
            kind=declaration.kind,
            partition_key=partition,
            sort_key=sort,
            projection=self._resolve_projection(declaration.projection, name),
            throughput=declaration.throughput,
        )
        self._key_owners_cache = None

    # ---- values ---------------------------------------------------------------------------

    def values(self, instance: Any) -> dict[str, Any]:
        """Python values of every field."""
        if self._dict_backed:
            stored = instance.__dict__
            return {name: stored.get(name) for name in self.fields}
        get = self.adapter.get
        return {name: get(instance, name) for name in self.fields}

    def render_derived(self, values: Mapping[str, Any]) -> dict[str, Any]:
        """Values of derived (templated) fields for ``values``."""
        return {spec.name: self.render_template(spec, values) for spec in self._derived}

    def render_template(self, spec: FieldSpec, values: Mapping[str, Any]) -> str | None:
        """The value of the templated field ``spec`` for ``values`` (see :meth:`KeyTemplate.render`).

        Raises:
            ValidationError: The codec of a field in the template refuses its value; the message
                and ``.errors`` name that field.
        """
        assert spec.template is not None
        try:
            rendered = spec.template.render(values, self.codecs)
        except ValidationError as error:
            raise validation_error(f"{self.model.__name__}.{error}", error.errors) from None
        if self.key_parsers and rendered is not None and spec.role is not None:
            self._check_readable_key({spec.attribute: rendered})
        return rendered

    def render_update(self, spec: FieldSpec, values: Mapping[str, Any]) -> str | None:
        """The value of the templated field ``spec`` for the ``values`` that an update leaves.

        Raises:
            ValidationError: As :meth:`check_relied` and :meth:`render_template`.
        """
        self.check_relied(spec, values)
        return self.render_template(spec, values)

    def check_relied(self, spec: FieldSpec, values: Mapping[str, Any]) -> None:
        """Checks those of the ``values`` that an update leaves whose constraints the key ``spec`` relies on.

        They may be computed (``add()``) or stored long ago, so no validation has seen them.

        Raises:
            ValidationError: A value breaks a constraint that keeps two items from one key.
        """
        for name in spec.relies_on:
            value = values.get(name)
            if value is None:
                continue
            try:
                self.fields[name].validate(value)
            except ValueError as error:
                raise validation_error(
                    f"{self.model.__name__}.{name}: {error} (the {spec.name} of two items could be the same otherwise)",
                    [FieldError(name, str(error), value)],
                ) from None

    def check_separators(self, names: Iterable[str], values: Mapping[str, Any]) -> None:
        """Checks those of the ``values`` in the fields ``names`` that no validation has seen for separators (ADR 0037).

        Raises:
            ValidationError: The text of a value holds a separator of a key template that reads its field.
        """
        for name in names:
            value = values.get(name)
            try:
                self.fields[name].check_separators(value)
            except ValueError as error:
                raise validation_error(
                    f"{self.model.__name__}.{name}: {error}", [FieldError(name, str(error), value)]
                ) from None

    def _check_readable_key(self, key: Mapping[str, Any]) -> None:
        """Refuses a key to write from which the ``from_key`` fields could not be read.

        Raises:
            ValidationError: The message names the key field, never the value.
        """
        for parser in self.key_parsers:
            if parser.attribute in key:
                try:
                    parser.check(key[parser.attribute])
                except KeyFormError as error:
                    raise validation_error(
                        f"{self.model.__name__}.{error.name}: {error}", [FieldError(error.name, str(error))]
                    ) from None

    def encode(self, instance: Any, *, include_type: bool = True) -> dict[str, Any]:
        """The stored form of an instance (``None`` values and empty sets are left out).

        Raises:
            ValueError: A key component is missing.
        """
        return self.encode_values(self.values(instance), include_type=include_type)

    def encode_values(self, values: Mapping[str, Any], *, include_type: bool = True) -> dict[str, Any]:
        """The stored form of field values (Python values by field name).

        Derived fields are rendered from the others.

        Raises:
            ValueError: A key component is missing.
        """
        if self._derived:
            values = {**values, **self.render_derived(values)}
        return self._encode_rendered(values, include_type=include_type)

    def _encode_rendered(self, values: Mapping[str, Any], *, include_type: bool = True) -> dict[str, Any]:
        """:meth:`encode_values` for values that already hold their derived fields."""
        item: dict[str, Any] = {}
        for name, attribute, encode, spec in self._encoders:
            value = values.get(name)
            if value is None:
                if spec.role is not None:
                    self._missing_key(spec, values)
                continue
            try:
                encoded = encode(value)
            except ValidationError as error:
                raise self._refused(spec, value, error) from None
            if encoded is not None:
                item[attribute] = encoded
        if include_type and self.type_attribute is not None and self.entity is not None:
            item[self.type_attribute] = self.entity
        return item

    @functools.cached_property
    def _documents(self) -> tuple[FieldSpec, ...]:
        return tuple(spec for spec in self.fields.values() if _holds_documents(spec.codec))

    def check_documents(self, item: Mapping[str, Any]) -> None:
        """Refuses an ``item`` to write whose nested documents could not be read back.

        They were validated when they were made, and nothing saw what changed in place inside them since
        (``box.inner.sizes.append("x")``).

        Raises:
            ValidationError: Naming every such field.
        """
        errors: list[FieldError] = []
        for spec in self._documents:
            encoded = item.get(spec.attribute)
            if encoded is not None and (problem := unreadable_document(spec.codec, encoded)) is not None:
                errors.append(FieldError(spec.name, problem))
        if errors:
            raise validation_error(
                f"{self.model.__name__} is invalid: " + "; ".join(str(problem) for problem in errors), errors
            )

    def encode_field(self, spec: FieldSpec, value: Any) -> Any:
        """``value`` of a field in its stored form.

        Raises:
            ValidationError: The codec refuses the value as it encodes it (a naive datetime in an
                instance of a nested pydantic model); the message and ``.errors`` name the field.
        """
        try:
            return spec.codec.encode(value)
        except ValidationError as error:
            raise self._refused(spec, value, error) from None

    def _refused(self, spec: FieldSpec, value: Any, error: ValidationError) -> ValidationError:
        """``error`` of encoding ``value``, with the name of its field."""
        return validation_error(
            f"{self.model.__name__}.{spec.name}: {error}", [FieldError(spec.name, str(error), value)]
        )

    def _missing_key(self, spec: FieldSpec, values: Mapping[str, Any]) -> typing.NoReturn:
        missing = spec.template.missing(values, self.codecs) if spec.template is not None else []
        detail = f" ({', '.join(missing)})" if missing else ""
        raise ValueError(f"{self.model.__name__}.{spec.name} (a key attribute) has no value{detail}")

    def decode_given(self, spec: FieldSpec, value: Any) -> Any:
        """The Python value of ``value``, the stored form of one the caller gave for ``spec``.

        Raises:
            ValidationError: It would not read back (a nested object that was changed in place, whose
                own validators refuse it, or a value of another type): the caller's mistake, not the
                stored item's.
        """
        try:
            return spec.codec.decode(value)
        except ItemDecodeError as error:
            raise self._refused(spec, value, ValidationError(unreadable(error))) from None
        except _DECODE_ERRORS:  # given through an untyped path, which does not check it
            problem = _undecodable(spec, value).message.replace("a stored ", "a ")
            raise self._refused(spec, value, ValidationError(problem)) from None

    def decode_problems(self, item: Mapping[str, Any]) -> list[FieldError]:
        """What is wrong with the attributes of ``item`` (and the key it lacks fields for), one error per field."""
        problems: list[FieldError] = []
        for attribute, raw in item.items():
            spec = self.attributes.get(attribute)
            if spec is None:
                continue
            try:
                self.decode_attributes({attribute: raw})
            except ItemDecodeError as error:  # a nested object, which says what is wrong inside it
                problems.append(FieldError(spec.name, _inside(error), raw))
            except _DECODE_ERRORS:
                problems.append(_undecodable(spec, raw))
        self._key_part(item, problems)
        return problems

    def decode_stored(self, item: Mapping[str, Any]) -> dict[str, Any]:
        """:meth:`decode_values` of an item read from the table, whose bad values are the item's fault.

        Raises:
            ItemDecodeError: An attribute does not decode, with ``.key`` and ``.errors``.
        """
        try:
            return self.decode_values(item)
        except (*_DECODE_ERRORS, ItemDecodeError):
            problems = self.decode_problems(item)
            if not problems:
                raise
        raise self.stored_error(item, problems)

    def stored_error(self, item: Mapping[str, Any], problems: Sequence[FieldError]) -> ItemDecodeError:
        """The error of a stored item with ``problems``."""
        key = self.key_values(item) if self.is_table else None
        error = ItemDecodeError(
            f"cannot decode {self.model.__name__} from a stored item{' (see .key)' if key else ''}: "
            + "; ".join(str(problem) for problem in problems),
            model=self.model,
            key=key,
        )
        error.errors = tuple(problems)
        return error

    def decode_attributes(self, attributes: Mapping[str, Any]) -> dict[str, Any]:
        """Python values by field name of some attributes of a stored item. No key is parsed.

        Errors are the codecs' own: :meth:`decode_stored` says that the item is wrong.
        """
        values: dict[str, Any] = {}
        decoders = self._decoders
        for attribute, raw in attributes.items():
            entry = decoders.get(attribute)
            if entry is not None:
                name, decode, unchanged = entry
                values[name] = raw if decode is None or raw.__class__ is unchanged else decode(raw)
        return values

    def decode_values(self, item: Mapping[str, Any]) -> dict[str, Any]:
        """:meth:`decode_attributes` of a whole stored item, with the fields that only its key holds."""
        values = self.decode_attributes(item)
        for parser in self.key_parsers:
            if parser.attribute in item and parser.needed(item):
                for name, value in parser.values(item[parser.attribute]).items():
                    if name not in values:
                        values[name] = value
        return values

    def decode(self, item: Mapping[str, Any]) -> Any:
        """An instance from a stored item.

        A missing attribute reads as ``None`` or an empty set, which are stored as no attribute
        (see :meth:`FieldSpec.empty`), and as the default in fields that can hold neither.

        Raises:
            ItemDecodeError: The item does not fit the model.
        """
        return self._decode(item, dict(item))

    def check_stored(self, item: Mapping[str, Any], *, read_with: str, guards: bool = True) -> None:
        """Refuses an item that is not this model's: a guard item, or another model's (see :meth:`other_entity`).

        Decoded as this model, another model's item would lose that model's fields, and a save would
        store it as this model. Entity names no model of the table declares (an entity renamed
        since) are this model's.

        Args:
            item: The stored item.
            read_with: How to read another model's item, with ``{model}`` for its name
                (``"{model}.from_item()"``).
            guards: Whether to refuse guard items of unique values.

        Raises:
            ItemDecodeError: The item is a guard item or another model's.
        """
        name = self.model.__name__
        partition = self.partition_key
        if guards and partition is not None:
            value = item.get(partition.attribute)
            if isinstance(value, str) and value.startswith(GUARD_PREFIX):
                raise ItemDecodeError(
                    f"cannot decode {name} from a stored item (see .key): it is the guard item of a unique value "
                    f"({partition.attribute} starts with {GUARD_PREFIX!r}), which dynamoxy stores in the same table: "
                    "skip such items (dynamoxy.constraints.is_guard(); dynamoxy.streams.changes() skips them)",
                    model=self.model,
                    key=self.key_values(item),
                )
        found = self.other_entity(item)
        if found is None:
            return
        other, why = found
        stores = (
            f"it stores another model, {other.__name__} ({why}): read it with " + read_with.format(model=other.__name__)
            if other is not None
            else f"{why}, the prefix of {name}'s items"
        )
        raise ItemDecodeError(
            f"cannot decode {name} from a stored item (see .key): {stores}", model=self.model, key=self.key_values(item)
        )

    def other_entity(self, item: Mapping[str, Any]) -> tuple[type | None, str] | None:
        """The model of the table that stores ``item`` when it is not this model's, and how the item tells.

        An item is another model's when its sort key does not start with this model's
        ``entity=SortKeyPrefix(...)`` or starts with a longer prefix of another model that starts
        with it, when its type attribute names another model of the table,
        or when it has no type attribute and another model claims it, by its sort key prefix or by
        a type attribute of its own (``FieldValue`` of another field). Entity
        names that no model of the table declares (an entity renamed since) are this model's.
        A model without an entity reads the items no other model of its table claims (see
        :meth:`rest_claims`).

        Returns:
            ``None`` for an item of this model; otherwise the other model (``None`` when no model
            of the table claims the item) and why, for messages (``"_type is 'Admin'"``).
        """
        prefix = self.sort_key_prefix
        if prefix is not None and self.sort_key is not None:
            value = item.get(self.sort_key.attribute)
            if isinstance(value, str) and not value.startswith(prefix):
                return model_of_prefix(prefixed_models(self.table or ""), value), (
                    f"its sort key does not start with {prefix!r}"
                )
        if self.type_attribute is None:
            claims = self.rest_claims()
            if claims is None:
                return None
            return claims.owner(item, self.sort_key.attribute if self.sort_key is not None else None)
        stored = item.get(self.type_attribute)
        if stored is None:
            # No type attribute: an item that another model claims in another way is that model's.
            claims = self._claims_of_others()
            sort_attribute = self.sort_key.attribute if self.sort_key is not None else None
            owner = claims.owner(item, sort_attribute) if claims is not None else None
            return owner and (owner[0], f"it has no {self.type_attribute!r} attribute, and {owner[1]}")
        if stored == self.entity or not isinstance(stored, str):
            return None
        other = models_for_table(self.table or "").get(stored)
        if other is None:
            return None
        return other, f"{self.type_attribute} is {stored!r}"

    def _decode(
        self, item: Mapping[str, Any], stored: dict[str, Any], repository: Repository[Any] | None = None
    ) -> Any:
        """:meth:`decode`, recording ``stored`` (``item`` or a copy of it) as the stored item.

        ``repository`` is the repository that read the item (``None`` for :meth:`decode`).
        """
        values = self._values_of(item)
        if values is None:
            values = self._decoded_values(item)
        try:
            if self._value_defaults:
                self._fill_value_defaults(values)  # the application's factories may raise anything
            load_stored = self._load_stored
            if load_stored is not None:
                instance = load_stored(values, stored, repository)
                if self._loads_beside:
                    self._note_loaded(instance, values)
                return instance
            instance = self.adapter.load(values)
        except ItemDecodeError:
            raise
        except Exception as cause:
            raise ItemDecodeError(
                f"cannot decode {self.model.__name__}: {cause}",
                model=self.model,
                key=self.key_values(item) if self.is_table else None,
            ) from cause
        state = self.adapter.state(instance)
        if state is not None:
            state.stored = stored
            state.repository = repository
        return instance

    def encoding(self, spec: FieldSpec) -> Callable[[Any], Any]:
        """``spec.codec.encode``, giving values that share no list, map or set with what they were given."""
        return _encoding(spec.codec)

    @functools.cached_property
    def validates_whole(self) -> bool:
        """Whether rules of the model need the whole item: ``@dynamoxy.validator`` methods, or pydantic's own."""
        return bool(self.validators) or bool(getattr(self.adapter, "validates_whole", False))

    @functools.cached_property
    def _remade(self) -> frozenset[str]:
        """The fields that may hold a default which each read makes anew, or one inside a document."""
        return frozenset(
            spec.name
            for spec in self.fields.values()
            if spec.role is None
            and spec.template is None
            and not spec.set_on_writes
            and not spec.from_key
            and (_makes_values(spec.codec, set()) or _makes_value(spec))
        )

    def unsaved(
        self,
        instance: Any,
        item: Mapping[str, Any] | None,
        given: Mapping[str, Any] | None = None,
        only: Iterable[str] | None = None,
    ) -> set[str]:
        """The fields whose value the application changed: what ``instance`` holds is not what ``item`` says (ADR 0066).

        Nor what came with it, which ``given`` holds. ``None``: the instance was made, and is compared with what an item
        without the attributes reads. ``only`` the fields of these attributes. A field that a write sets by itself, and
        one of the key, is none of them.

        An instance holds the objects of its item where they are stored as they are, so that most fields need no
        encoding. A list, set, dict or document is encoded: that alone shows what changed in it in place.

        ``instance`` may also be the values that one held, by field.
        """
        get: Callable[..., Any]
        if type(instance) is dict:
            get = instance.get
        elif self._dict_backed:
            get = instance.__dict__.get
        else:
            get = lambda name, _=None: self.adapter.get(instance, name)  # noqa: E731
        if given and type(given) is _Encoded:
            given = self._decoded(given)
        if item is None and given:  # its item was deleted: the changes are what is not as it was then
            names = given if only is None else [self.attributes[one].name for one in only if one in self.attributes]
            return {name for name in names if name in given and not self._is_same(name, get(name), given[name])}
        stored = item if item is not None else {}
        unsaved: set[str] = set()
        fields: Iterable[tuple[str, str, Callable[[Any], Any], bool]]
        if only is None:
            fields = self._other_fields
            changed = map(operator.is_not, map(get, self._whole_names), map(stored.get, self._whole_attributes))
            for other in itertools.compress(self._whole_fields, changed):
                name = other[0]
                value, was = get(name), stored.get(other[1])
                if type(value) is not type(was) or type(value) not in _ATOMS:
                    fields = (other, *fields)
                elif value != was and not (given and name in given and self._is_same(name, value, given[name])):
                    unsaved.add(name)
        else:
            fields = [self._changeable_by_attribute[name] for name in only if name in self._changeable_by_attribute]
        for name, attribute, encode, untyped in fields:
            value, was = get(name, MISSING), stored.get(attribute)
            kind = type(value)
            if encode is kind:  # a list or dict of plain values, stored as it is: != tells all
                if value == was and kind is type(was):
                    continue
            elif (value is was and kind in _ATOMS) or value is MISSING:
                continue
            try:
                encoded = None if value is None else encode(value)
                if encoded is was or (not untyped and encoded == was and type(encoded) is type(was)):
                    continue
                if item is not None and _is_stored(encoded, was, untyped=untyped):
                    continue
            except Exception:  # noqa: BLE001, S110 - codecs raise anything: no value that a read gives
                pass
            if given and name in given and self._is_same(name, value, given[name]):
                continue
            if not self._is_same(name, value, self._read(name, attribute, stored)):
                unsaved.add(name)
        return unsaved

    def differs(self, name: str, value: Any, other: Any) -> bool:
        """Whether a value of the field ``name`` is another one than ``other``, which the instance held before."""
        if _differs(value, other):
            return not self._stores_alike(name, value, other)
        return name in self._document_names and self._stores_apart(name, value, other)

    def reads_alike(self, name: str, one: Mapping[str, Any], other: Mapping[str, Any]) -> bool:
        """Whether the field ``name`` of two stored items reads as one value: a default counts as if it were stored."""
        attribute = self.fields[name].attribute
        was, now = one.get(attribute, MISSING), other.get(attribute, MISSING)
        both = was is not MISSING and now is not MISSING
        if was is now or (both and stored_identity(was) == stored_identity(now)):
            return True
        value = self._read(name, attribute, one)
        return value is not MISSING and self._is_same(name, value, self._read(name, attribute, other))

    def _is_same(self, name: str, value: Any, other: Any) -> bool:
        """Whether a value of the field ``name`` is ``other``, and of its type."""
        if not _is_same(value, other):
            return self._stores_alike(name, value, other)
        return name not in self._document_names or not self._stores_apart(name, value, other)

    def _stores_alike(self, name: str, value: Any, other: Any) -> bool:
        """Whether two values that Python says differ are stored as one: of a type without ``__eq__``, each copy is."""
        encode = self._changeable_encoders.get(name)
        if encode is None or type(value) is not type(other) or type(value) in _ATOMS or encode is type(value):
            return False
        try:
            return _is_stored(encode(value), encode(other), untyped=True)
        except Exception:  # noqa: BLE001 - codecs raise anything: no value that is stored
            return False

    @functools.cached_property
    def _document_names(self) -> frozenset[str]:
        """The fields that hold documents, whose class may leave members out of its ``__eq__`` (one of the id alone)."""
        return frozenset(spec.name for spec in self._documents)

    def _stores_apart(self, name: str, value: Any, other: Any) -> bool:
        """Whether two values that Python says are equal are stored as two. Not by a codec that never repeats itself."""
        encode = self._changeable_encoders.get(name)
        if encode is None or value is other:
            return False
        try:
            encoded = encode(value)
            return not _is_stored(encoded, encode(other), untyped=True) and _is_stored(
                encoded, encode(value), untyped=True
            )
        except Exception:  # noqa: BLE001 - codecs raise anything: Python's answer stands
            return False

    def _read(self, name: str, attribute: str, item: Mapping[str, Any]) -> Any:
        """What the field ``name`` of ``item`` reads as (``MISSING``: nothing that another read would give too)."""
        try:
            if attribute in item:
                return self.decode_attributes({attribute: item[attribute]})[name]
            spec = self.fields[name]
            if _makes_value(spec):
                return MISSING
            empty = spec.empty()
            return empty if empty is not MISSING else spec.initial() if spec.has_default else None
        except Exception:  # noqa: BLE001 - codecs and default factories raise anything
            return MISSING

    @functools.cached_property
    def _loads_beside(self) -> bool:
        """Whether an instance as read may hold other values than its item's (:meth:`_note_loaded`)."""
        return self._converts_stored or bool(self._remade)

    @functools.cached_property
    def _edited(self) -> frozenset[str]:
        """The fields whose value a pydantic model's validators may change in place before it can be compared."""
        edited: frozenset[str] = self.adapter.edited[1]  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        return edited.intersection(name for name, *_ in self._other_fields)

    @functools.cached_property
    def _loads_alike(self) -> Callable[[Mapping[str, Any], Mapping[str, Any]], bool]:
        """Whether an instance holds the values that it was made of: one expression, as each read asks it."""
        names = [repr(name) for name in self._changeable_names]
        same = " and ".join(f"(now[{name}] is was[{name}] or now[{name}] == was[{name}])" for name in names)
        return eval(f"lambda now, was: {same or True}", {"__builtins__": {}})  # type: ignore[no-any-return]  # noqa: S307

    def _note_loaded(self, instance: Any, values: Mapping[str, Any]) -> None:
        """Notes what ``instance``, just made of the decoded ``values``, holds beside its item (:meth:`note_given`).

        A default that each read makes anew, and what a model's own validation (pydantic's) made of a value: another
        one, or one that it derived. Such a function may change what it is given in place (``data["city"] = ...``,
        ``tags.sort()``): lists and documents are then compared with the item itself.
        """
        beside = self._remade
        if self._converts_stored:
            now = instance.__dict__
            try:
                same = self._loads_alike(now, values)
            except Exception:  # noqa: BLE001 - it lacks one, or an application's type does not compare
                same = False
            beside |= self._edited
            if not same:
                names = self._changeable_names
                beside = beside.union(
                    name for name in names if _differs(now.get(name, MISSING), values.get(name, MISSING))
                )
        if beside:
            self.note_given(instance, beside)

    def note_given(self, instance: Any, only: Iterable[str] | None = None) -> None:
        """Notes what ``instance``, just read, holds beside its item (``ModelState.given``): all of it was given."""
        state = self.adapter.state(instance)
        if state is None or state.last is None:
            return
        attributes = None if only is None else {self.fields[name].attribute for name in only}
        self.give(instance, self.unsaved(instance, state.last, only=attributes))

    def give(self, instance: Any, names: Iterable[str]) -> None:
        """Notes that what ``instance`` holds in the fields ``names`` is no change of the application's."""
        state = self.adapter.state(instance)
        if state is not None and (state.last is not None or state.emptied):
            values = {name: _copied(self.adapter.get(instance, name)) for name in names}
            state.given = (state.last, {**self.gave(state), **values}) if values else state.given

    def leaves(self, instance: Any, state: ModelState) -> _Left:
        """What ``instance`` holds as a delete of it is called, for :meth:`end`: the values themselves, not copies."""
        return state.calls, dict(instance.__dict__) if self._dict_backed else self.values(instance), state.last

    def end(self, instance: Any, state: ModelState, left: _Left | None = None) -> None:
        """Notes that the item of ``instance`` was deleted, by an answered delete of it.

        That ends all that it held when the delete was called (``left``; ``None``: now): only what is assigned since is
        a change (ADR 0066). A value that was changed in place before the answer counts as held then.
        """
        names, calls = self._changeable_names, state.calls
        get = instance.__dict__.get if self._dict_backed else functools.partial(self.adapter.get, instance)
        given = dict(zip(names, map(get, names), strict=True))
        if left is not None:
            calls, held, last = left
            if any(map(operator.is_not, map(held.get, names), given.values())):
                since = {name for name in names if self.differs(name, get(name), held.get(name))}
                if state.last is not None and state.last is not last:  # an answer gave the instance the others since
                    since &= self.unsaved(instance, state.last, self.gave(state))
                given |= {name: held.get(name) for name in since}
        for name in self._other_names:  # the values of the others cannot change in place
            given[name] = _copied(given[name])
        state.stored, state.forgotten, state.put, state.ended = None, None, None, calls
        state.given = (None, given)

    def gave(self, state: ModelState) -> dict[str, Any]:
        """:meth:`ModelState.gave`, with the values themselves also when an earlier version pickled them."""
        given = state.gave()
        return self._decoded(given) if type(given) is _Encoded else given

    def _decoded(self, encoded: Mapping[str, Any]) -> dict[str, Any]:
        """The values, by field, of the stored forms ``encoded`` (``None``: there is no such attribute)."""
        values: dict[str, Any] = {}
        for attribute, value in encoded.items():
            spec = self.attributes.get(attribute)
            if spec is not None:
                read = self._read(spec.name, attribute, {} if value is None else encoded)
                if read is not MISSING:
                    values[spec.name] = read
        return values

    def decode_partial(
        self, item: Mapping[str, Any], read: frozenset[str], repository: Repository[Any] | None = None
    ) -> Any:
        """A partial instance from a projection of a stored item: the fields it read, and the others' defaults.

        ``read`` holds the attribute names the projection asked for. Each field whose attribute
        the item holds reads its value; a field the projection read that the item lacks reads a
        missing attribute as :meth:`decode` does; any other field takes what a missing attribute
        reads as (``None``, an empty set, its default), and a required one stays unset (pydantic's
        ``model_construct()`` does the same). A default whose factory takes the other values is
        computed only from the values the projection read (and the defaults computed so, in field
        order), for a field it read, and stays unset otherwise. The instance is bound to
        ``repository``, not loaded,
        and marked :attr:`ModelState.partial`.

        Raises:
            ItemDecodeError: An attribute does not decode, or one the projection read is
                missing and required.
        """
        decoders = self._partial_decoders
        decoder = decoders.get(read)
        if decoder is None:
            if len(decoders) >= _PARTIAL_DECODERS:  # projections built on the fly: keep a few
                decoders.clear()
            decoder = decoders[read] = _compile_decoder(
                self.model.__name__, self.fields.values(), read, self._parse_key
            )
        values = decoder(item)
        if values is None:
            values = self._partial_values(item, read)
        load_partial = self._load_partial
        if load_partial is None:
            raise TypeError(f"{self.model.__name__} cannot be read partially")
        try:
            # A default that takes other values comes only from values the projection read (or that
            # the item lacks as a whole read would see them), never from made-up ones of the fields
            # it left out: a factory that reads one of those leaves its field unset.
            unset: list[str] = []
            if self._data_factories:
                fields = self.fields.values()
                known = {
                    spec.name: values[spec.name]
                    for spec in fields
                    if spec.name in values and (spec.attribute in read or spec.attribute in item)
                }
                for spec in self._data_factories:
                    if spec.name in values:
                        continue
                    factory = spec.default_factory
                    if spec.attribute in read and factory is not None:
                        try:
                            values[spec.name] = known[spec.name] = factory(_KnownValues(known, self.fields))
                            continue  # in field order: the next factories may read it
                        except KeyError:
                            pass
                    unset.append(spec.name)
            # What was read tells what changes; not a field that was not read, whose default says nothing.
            read_item = item if isinstance(item, dict) else dict(item)
            state = ModelState(None, repository, partial=self.key_values(item), forgotten=(None, read_item, read))
            instance = load_partial(values, state, unset)
            self._note_loaded(instance, values)
            return instance  # noqa: TRY300
        except ItemDecodeError:
            raise
        except Exception as cause:
            raise ItemDecodeError(
                f"cannot decode {self.model.__name__}: {cause}",
                model=self.model,
                key=self.key_values(item) if self.is_table else None,
            ) from cause

    def _partial_values(self, item: Mapping[str, Any], read: frozenset[str]) -> dict[str, Any]:
        """The values of a partial instance, the slow way: every problem is reported (see :meth:`decode_partial`).

        Raises:
            ItemDecodeError: An attribute does not decode, or one the projection read is
                missing and required.
        """
        values: dict[str, Any] = {}
        errors: list[FieldError] = []
        from_key = self._key_part(item, errors, read)
        for spec in self.fields.values():
            attribute = spec.attribute
            if spec.from_key and (attribute not in item or not spec.stored):
                if spec.name in from_key:
                    values[spec.name] = from_key[spec.name]
                continue
            if attribute in item:
                raw = item[attribute]
                try:
                    values[spec.name] = spec.codec.decode(raw)
                except (*_DECODE_ERRORS, ItemDecodeError):
                    errors.extend(_decode_problems(spec.codec, raw, spec.name))
                continue
            value = spec.empty()
            if value is MISSING:
                if spec.default_factory_takes_data:
                    continue  # computed from the values it reads (decode_partial), or by pydantic
                value = spec.initial()
                if value is MISSING:
                    if attribute in read:
                        errors.append(self._lacks(spec))
                    continue  # not read: unset
            values[spec.name] = value
        if errors:
            key = self.key_values(item) if self.is_table else None
            error = ItemDecodeError(
                f"cannot decode {self.model.__name__} from a projection of a stored item"
                f"{' (see .key)' if key else ''}: " + "; ".join(str(problem) for problem in errors),
                model=self.model,
                key=key,
            )
            error.errors = tuple(errors)
            raise error
        return values

    def _lacks(self, spec: FieldSpec) -> FieldError:
        """The error of a stored item without the attribute of a required field."""
        problem = f"the stored item has no {spec.attribute!r} attribute"
        if self.is_table and any(key.template and spec.name in key.template.fields for key in self.key_fields()):
            problem += " (if the item's key alone holds it, declare the field with from_key=True)"
        return FieldError(spec.name, problem)

    def _key_part(
        self, item: Mapping[str, Any], errors: list[FieldError], read: frozenset[str] | None = None
    ) -> dict[str, Any]:
        """The values of the ``from_key`` fields in the key of ``item``; what is wrong with it goes to ``errors``.

        With ``read``, the attributes a projection read, a key that does not parse is wrong only for the fields
        that the item is known to lack.
        """
        values: dict[str, Any] = {}
        for parser in self.key_parsers:
            if not parser.needed(item):
                continue
            try:
                found = parser.values(item.get(parser.attribute))
                for name in values.keys() & found.keys():
                    if values[name] != found[name]:
                        raise parser.disagrees(name)
            except KeyFormError as error:
                if read is None or parser.required(item, read):
                    errors.append(FieldError(error.name, str(error), item.get(parser.attribute)))
                continue
            values.update(found)
        return values

    def check_expression(self, condition: Condition | None) -> Condition | None:
        """:func:`checked_condition` for this model."""
        return checked_condition(condition, (self,))

    def not_stored(self, spec: FieldSpec) -> ValidationError:
        """The error of an expression that names a ``from_key`` field, which items need not store."""
        model = self.model.__name__
        keys = [key for key in self._key_specs if key.template is not None and spec.name in key.template.fields]
        some = "not every item has" if spec.stored else "items do not have"
        stored_key = f"{model}.{keys[-1].name}"
        if keys[-1].role == "sort":
            instead = f"compare the stored sort key (.where({stored_key}.begins_with(...)) or between())"
        else:
            instead = f"name the stored key ({stored_key})"
        problem = (
            f"is read from the key (from_key), and {some} it as an attribute: DynamoDB cannot compare, filter, "
            f"project or change it. Give its value to query() or a read by key ({self.key_argument(spec.name)}), "
            f"{instead}, or compare it in Python once the items are read"
        )
        return validation_error(f"{model}.{spec.name} {problem}", [FieldError(spec.name, problem)])

    def _fill_value_defaults(self, values: dict[str, Any]) -> None:
        """Sets the fields that a stored item lacks and whose default factory takes the other values.

        In field order, from the item's values (pydantic models compute them themselves, with
        their validated data).
        """
        for spec in self._value_defaults:
            if spec.name not in values:
                values[spec.name] = spec.initial(values)

    def _decoded_values(self, item: Mapping[str, Any]) -> dict[str, Any]:
        """The field values of a stored item, the slow way: every problem is reported.

        The decoder generated per model (``_values_of``) gives the same values in one pass, and
        hands items it cannot decode to this.

        Raises:
            ItemDecodeError: The item does not fit the model.
        """
        values: dict[str, Any] = {}
        errors: list[FieldError] = []
        undecoded: set[str] = set()
        decoders = self._decoders
        for attribute, raw in item.items():
            entry = decoders.get(attribute)
            if entry is None:
                continue
            name, decode, unchanged = entry
            if decode is None or raw.__class__ is unchanged:
                values[name] = raw
                continue
            try:
                values[name] = decode(raw)
            except (*_DECODE_ERRORS, ItemDecodeError):
                undecoded.add(name)
                errors.extend(_decode_problems(self.fields[name].codec, raw, name))
        if len(values) < len(self.fields):
            missing_from_key = any(spec.from_key and name not in values for name, spec in self.fields.items())
            from_key = self._key_part(item, errors) if missing_from_key else {}
            for name, spec in self.fields.items():
                if name in values or name in undecoded:  # present, but not decodable: reported above
                    continue
                if spec.from_key:
                    if name in from_key:  # otherwise the key's error says it
                        values[name] = from_key[name]
                    continue
                # None and empty sets are stored as no attribute, and read back as written; other
                # fields read their default (items written before the field existed).
                value = spec.empty()
                if value is MISSING:
                    if spec.default_factory_takes_data:
                        continue  # pydantic calls it with the validated data, in declaration order
                    value = spec.initial()
                    if value is MISSING:
                        errors.append(self._lacks(spec))
                        continue
                values[name] = value
        if errors:
            raise self.stored_error(item, errors)
        return values

    def validate(self, instance: Any) -> None:
        """Validates every field and the model validators.

        Raises:
            ValidationError: With ``.errors`` listing every problem.
        """
        errors: list[FieldError] = []
        get = instance.__dict__.get if self._dict_backed else functools.partial(self.adapter.get, instance)
        for name, check, optional in self._validated:
            value = get(name)
            if value is None:
                if not optional:
                    errors.append(FieldError(name, "is required"))
                continue
            try:
                check(value)
            except ValueError as error:
                errors.append(FieldError(name, str(error), value))
        if not errors:
            for validator in self.validators:
                try:
                    validator(instance)
                except ValueError as error:
                    errors.append(FieldError("__model__", str(error)))
        if errors:
            raise validation_error(
                f"{self.model.__name__} is invalid: " + "; ".join(str(problem) for problem in errors), errors
            )

    # ---- keys -----------------------------------------------------------------------------

    def key_fields(self) -> list[FieldSpec]:
        """The primary key fields (partition first)."""
        return [spec for spec in (self.partition_key, self.sort_key) if spec is not None]

    def key_values(self, item: Mapping[str, Any]) -> dict[str, Any]:
        """The primary key attributes of a stored item."""
        return {attribute: item[attribute] for attribute in self._key_attributes if attribute in item}

    def key_of(self, instance: Any) -> dict[str, Any]:
        """The stored primary key of an instance, as its values render it.

        Raises:
            ValueError: A key component is missing.
        """
        return self._key_from_values(self.values(instance))

    def loaded_key(self, instance: Any) -> dict[str, Any] | None:
        """The key of the item ``instance`` was loaded from, as stored, while its values still address it.

        ``None`` when the instance was not loaded, or a key field (or a field a key template
        uses) changed since. See :meth:`addresses`.

        Raises:
            ValueError: A key component is missing.
        """
        state = self.state(instance)
        if state is not None and state.partial:
            return dict(state.partial)  # read by a projection: the key as stored
        if state is None or not state.loaded or state.stored is None:
            return None
        return self.addresses(state.stored, self.key_of(instance))

    def addresses(self, stored: Mapping[str, Any], key: Mapping[str, Any]) -> dict[str, Any] | None:
        """The key of the ``stored`` item when ``key`` (rendered from field values) addresses it, else ``None``.

        Another writer may have stored a key in a form the field's codec reads but does not
        write: an upper-case UUID, a date as ``20260102``. Its instances render the canonical
        form, which addresses no item; what decodes to the same values is the same key, and
        writes use it as stored. So is what a pydantic validator, which runs on reads too, makes
        the same (``AfterValidator(str.lower)``).
        """
        stored_key = self.key_values(stored)
        expected = self.key_values(key)
        # Values of these exact types are equal when DynamoDB's are (the common case: no stored_identity).
        if stored_key == expected and all(value.__class__ in _PLAIN_KEY_TYPES for value in stored_key.values()):
            return stored_key
        if stored_identity(stored_key) == stored_identity(expected):
            return stored_key
        try:
            values = self.decode_values(stored)
            if self.adapter is not None:
                for spec in self._read_validated:
                    if values.get(spec.name) is not None:
                        values[spec.name] = spec.outside_validator(values[spec.name])  # type: ignore[misc]  # ty: ignore[not-callable]
            rendered = self._key_from_values(values)
        except (*_DECODE_ERRORS, ItemDecodeError):
            return None
        return stored_key if stored_identity(rendered) == stored_identity(expected) else None

    def _key_from_values(self, values: Mapping[str, Any]) -> dict[str, Any]:
        key: dict[str, Any] = {}
        for spec in self._key_specs:
            value = self.render_template(spec, values) if spec.template is not None else values.get(spec.name)
            if value is None:
                self._missing_key(spec, values)
            encoded = self.encode_field(spec, value)
            if encoded is not None:
                key[spec.attribute] = encoded
        self.check_prefix(key)
        return key

    def _checked_key(self, spec: FieldSpec, value: Any) -> Any:
        """A key value from the caller (or a value a key template uses), checked as writes check it.

        Constraints and validators run too, so a validator that normalizes values (``str.lower``)
        finds the item that a write stored with the normalized value.

        Raises:
            ValidationError: The value is ``None`` or invalid (the message names the field,
                ``.errors`` holds its :class:`FieldError`), as the constructor raises it.
        """
        if value is None:
            raise validation_error(
                f"{self.model.__name__}.{spec.name}: must not be None", [FieldError(spec.name, "must not be None")]
            )
        try:
            return self._key_checks[spec.name](value)
        except ValueError as error:
            raise validation_error(
                f"{self.model.__name__}.{spec.name}: {error}", [FieldError(spec.name, str(error), value)]
            ) from None

    def check_templates(self, key: Mapping[str, Any]) -> None:
        """Refuses a stored key (or key values) that its fields' key templates cannot have rendered.

        A positional key value, or one given by the key field's name, is the key as stored
        (``"SHOP#s1"``). A value without the template's form (``"s1"`` for ``"SHOP#{shop_id}"``,
        anything but ``"PROFILE"`` for a constant template) addresses no item that the model
        writes: refused, naming the fields to give instead.

        Raises:
            ValidationError: A value does not fit its template (the message names the template
                and the fields, not the value; ``.errors`` holds the :class:`FieldError`).
        """
        for spec in self._templated_keys:
            if spec.attribute in key:
                self._check_template(spec, key[spec.attribute])

    def _check_template(self, spec: FieldSpec, value: Any) -> None:
        template = spec.template
        # Index keys are left to the query: a value that no item of the model has reads nothing.
        if template is None or spec.role is None or template.fits(value):
            return
        if template.is_constant:
            problem = (
                f"must be {template.template!r}, the template's value (leave it out of the key, or pass the stored key)"
            )
        else:
            names = ", ".join(self.key_argument(name) for name in dict.fromkeys(template.fields))
            problem = (
                f"does not have the form of its template {template.template!r}: a value of "
                f"{self.model.__name__}.{spec.name} is the stored key; pass {names} to build it from the template"
            )
        raise validation_error(f"{self.model.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem, value)])

    def _key_value(self, spec: FieldSpec, kwargs: dict[str, Any], positional: list[Any], used: set[str]) -> Any:
        if spec.name in kwargs:
            used.add(spec.name)
            value = kwargs[spec.name]
            self._check_template(spec, value)
        elif spec.attribute in kwargs and spec.attribute != spec.name:
            used.add(spec.attribute)
            value = kwargs[spec.attribute]
            self._check_template(spec, value)
        elif spec.template is not None and all(name in kwargs for name in spec.template.fields):
            components = {name: self._checked_key(self.fields[name], kwargs[name]) for name in spec.template.fields}
            used.update(spec.template.fields)
            value = self.render_template(spec, components)
            if value is None:
                missing = ", ".join(spec.template.missing(components, self.codecs))
                why = (
                    "a key attribute needs a value, so no item can be written with these values"
                    if spec.role is not None
                    else f"items store no {spec.attribute!r} attribute then, and are in no index keyed on it"
                )
                problem = f"no item has this key ({missing}): {why}"
                raise validation_error(
                    f"{self.model.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem)]
                )
        elif positional:
            value = positional.pop(0)
            self._check_template(spec, value)
        else:
            needs = self.key_argument(spec.name)
            if spec.template is not None and spec.template.fields:
                needs += f" (or {', '.join(self.key_argument(name) for name in spec.template.fields)})"
            raise ValueError(f"{self.model.__name__}: the key needs {needs}")
        stored = spec.codec.encode(self._checked_key(spec, value))
        if not stored:
            self.check_key_values({spec.attribute: stored}, reading=True)
        return stored

    def key_from(self, args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, Any]:
        """The stored primary key from user arguments.

        Positional arguments are the partition and sort key values; keyword arguments name key
        fields (``pk="USER#1"``) or the fields their templates use (``user_id="1"``). Values are
        checked like the fields' values on writes (constraints and validators included), so a
        validator that normalizes (``str.lower``) gives the key that writes stored.

        Raises:
            ValueError: Arguments are missing or unexpected.
            ValidationError: A value its field refuses, or ``None`` (``.errors`` holds the field's
                error), or a key outside the model's ``SortKeyPrefix``.
        """
        if not self.is_table:
            raise TypeError(f"{self.model.__name__} is not stored in a table")
        if args and type(args[0]) is KeyValue:
            return self._key_from_fields(args, kwargs)
        for value in args:
            self.refuse_condition(value)
            if type(value) is KeyValue:
                raise TypeError(f"{self.model.__name__}: {_ONE_SHAPE}, not mixed with plain values")
        if not kwargs and len(args) == len(self._key_specs):
            # Only positional values (the common case): each key field takes the next one.
            checked = self._checked_key
            key = {
                spec.attribute: spec.codec.encode(checked(spec, value))
                for spec, value in zip(self._key_specs, args, strict=True)
            }
            if self._templated_keys:
                self.check_templates(key)
            if not all(key.values()):
                self.check_key_values(key)
            self.check_prefix(key)
            return key
        positional = list(args)
        remaining = dict(kwargs)
        used: set[str] = set()
        key = {spec.attribute: self._key_value(spec, remaining, positional, used) for spec in self.key_fields()}
        unexpected = [name for name in remaining if name not in used]
        if positional or unexpected:
            extra = [f"{len(positional)} more positional value(s)"] if positional else []
            extra += [self.key_argument(name) for name in unexpected]
            raise ValueError(f"{self.model.__name__}: unexpected key arguments {', '.join(extra)}")
        self.check_prefix(key)
        return key

    def _key_from_fields(
        self, args: tuple[Any, ...], kwargs: Mapping[str, Any], method: str | None = None
    ) -> dict[str, Any]:
        """:meth:`key_from` for values of fields (``User.user_id.eq("u1")``)."""
        if kwargs:
            raise TypeError(f"{self.model.__name__}: {_ONE_SHAPE}")
        paths = self._key_paths
        if paths is None:
            paths = self._key_paths = tuple(getattr(self.model, spec.name, None) for spec in self._key_specs)
        if len(args) == len(paths) and not self._templated_keys:
            # The key fields themselves, in order (the common case): no dict of the values by name.
            key: dict[str, Any] = {}
            for spec, path, value in zip(self._key_specs, paths, args, strict=True):
                if type(value) is not KeyValue or value.path is not path:
                    break
                key[spec.attribute] = spec.codec.encode(self._checked_key(spec, value.value))
            else:
                if not all(key.values()):
                    self.check_key_values(key)
                self.check_prefix(key)
                return key
        return self.key_from((), self.named_values(args, method))

    def named_values(self, values: Iterable[Any], method: str | None = None) -> dict[str, Any]:
        """The values of ``User.user_id.eq("u1")`` arguments by field name, not checked yet.

        ``method`` names the call in messages.

        Raises:
            TypeError: An argument is not a :class:`dynamoxy.KeyValue`.
            ValueError: A field is another model's, is part of a value, or is given twice.
        """
        named: dict[str, Any] = {}
        model = self.model
        for value in values:
            if type(value) is not KeyValue:
                self.refuse_condition(value, method)
                raise TypeError(f"{model.__name__}: {_ONE_SHAPE}, got {type(value).__name__}")
            path = value.path
            if isinstance(path, FieldPath):
                if path.model is not model and not issubclass(model, path.model):
                    raise ValueError(
                        f"{model.__name__}: {path.model.__name__}.{path.field_name} is a field of another model"
                    )
                name = path.field_name
            else:
                name = self._name_of_path(path)
            if name in named:
                raise ValueError(f"{model.__name__}: the key has two values for {name}")
            named[name] = value.value
        return named

    def _name_of_path(self, path: Path[Any]) -> str:
        """The field that an untyped path (``F("user_id")``) names by its attribute."""
        name = path.elements[0]
        if len(path.elements) != 1 or not isinstance(name, str):
            raise ValueError(f"{self.model.__name__}: a key value is a whole field's, not that of {path.shown()}")
        return next((spec.name for spec in self.fields.values() if spec.attribute == name), name)

    def read_key(self, args: tuple[Any, ...], kwargs: Mapping[str, Any], method: str) -> dict[str, Any]:
        """:meth:`key_from` for the arguments of ``method``, which takes values of fields only.

        Raises:
            TypeError: An argument is a plain value, a keyword argument or a condition.
        """
        if args and type(args[0]) is KeyValue:
            return self._key_from_fields(args, kwargs, method)
        if args or kwargs:
            self.refuse_untyped_key(args, method)
        return self.key_from((), {})  # names the values that the key needs

    def refuse_untyped_key(self, args: Iterable[Any], method: str, index: IndexSpec | None = None) -> typing.NoReturn:
        """Refuses a key that ``method`` got as plain values or keyword arguments, naming the form it takes.

        The message shows the key of ``index``, or the table's.

        Raises:
            TypeError: Always; the message is another one for a condition (``User.user_id == "u1"``).
        """
        for value in args:
            self.refuse_condition(value, method)
            if type(value) is KeyValue:
                raise TypeError(f"{self.model.__name__}: {_ONE_SHAPE}, not mixed with plain values")
        specs = self.key_fields() if index is None else [index.partition_key, index.sort_key]
        fields = [
            name
            for spec in specs
            if spec is not None
            for name in ((spec.template.fields if spec.template is not None else None) or (spec.name,))
            if spec.template is None or not spec.template.is_constant
        ]
        shape = ", ".join(self.key_argument(name) for name in dict.fromkeys(fields))
        whose = "the table's key" if index is None else f"the key of index {index.name!r}"
        raise TypeError(
            f"{self.model.__name__}: {method}() takes its key as values of fields ({whose}: {shape}), "
            "not as plain values or keyword arguments"
        )

    def refuse_condition(self, value: Any, method: str | None = None) -> None:
        """Refuses ``User.user_id == "u1"`` where ``method`` takes ``User.user_id.eq("u1")``.

        Raises:
            TypeError: ``value`` is a condition.
        """
        if isinstance(value, Condition):
            name = self.model.__name__
            raise TypeError(
                f"{name}: {f'{method}()' if method is not None else 'a key'} takes key values, not conditions: "
                f"write {name}.<field>.eq(value) instead of =="
            )

    def key_argument(self, name: str) -> str:
        """How a call gives the value of a field, for messages: ``User.user_id.eq(...)``."""
        return f"{self.model.__name__}.{name}.eq(...)"

    def index_key(self, index: IndexSpec, kwargs: Mapping[str, Any]) -> tuple[Any, dict[str, Any]]:
        """The stored partition key value of an index query from keyword arguments.

        The value is checked like the field's values on writes, as in :meth:`key_from`.

        Returns:
            The partition value and the arguments that were not used.
        """
        remaining = dict(kwargs)
        used: set[str] = set()
        value = self._key_value(index.partition_key, remaining, [], used)
        for name in used:
            remaining.pop(name, None)
        return value, remaining


def key_model(target: Any) -> type[Any] | None:
    """The model whose fields a target's key values are of: ``User`` for ``User.user_id.eq("u1")``.

    ``None`` when nothing names one: another target, or untyped paths (``F("user_id").eq("u1")``).
    Values of a model and of its base class are the model's.

    Raises:
        ValueError: The values are of two models.
    """
    found: type[Any] | None = None
    for value in target if isinstance(target, tuple) else (target,):
        if type(value) is not KeyValue or not isinstance(value.path, FieldPath):
            continue
        model = value.path.model
        if found is None or issubclass(model, found):
            found = model
        elif not issubclass(found, model):
            raise ValueError(f"the key has values of two models, {found.__name__} and {model.__name__}")
    return found


#: How reads by key are called, for the messages of calls that mix the forms.
_ONE_SHAPE = "the key is given as values of its fields only, each made by eq() on the model's attribute"

#: Key value types whose ``==`` agrees with :func:`stored_identity` (exact types: not ``bool``, ``float``).
_PLAIN_KEY_TYPES = frozenset({str, bytes, int, Decimal})

#: DynamoDB types of values that cannot be unique.
_COLLECTION_TYPES = frozenset({"SS", "NS", "BS", "L", "M"})


def _inner_codec(codec: Codec[Any]) -> Codec[Any]:
    return codec.inner if isinstance(codec, OptionalCodec) else codec


#: Integers below it hash to themselves; larger ones, and fractions, hash modulo it (``hash()`` of numbers).
_HASH_MODULUS = sys.hash_info.modulus


def _number_key(value: Any, *, plain: bool = True) -> Any:
    """A number key value in a form that is equal, and hashed, as the number DynamoDB stores is.

    Python's hash of numbers has no random key: every multiple of ``2**61 - 1`` hashes to 0, so
    key values chosen by a client could make a dict of them quadratic. Numbers that can collide
    are therefore their text, whose hash is keyed for each process; the others are plain ints
    unless ``plain`` is off.
    """
    kind = type(value)
    if kind is str:
        return value  # the other part of a key that holds a number
    if plain and kind is int and -_HASH_MODULUS < value < _HASH_MODULUS:
        return value  # the common case
    if kind is bool or not isinstance(value, (int, float, Decimal)):
        return value  # refused by the request
    try:
        text = number_text(value)
    except ValueError:
        # Likewise, but a dict holds it until then: multiples of the modulus collide out of range too.
        # hex() has no limit of digits, as the text of an int has.
        return ("N", hex(value) if isinstance(value, int) else str(value))
    if plain and "." not in text and -_HASH_MODULUS < (number := int(text)) < _HASH_MODULUS:
        return number  # equal to the plain int (Decimal("5.0"), 5.0)
    return ("N", text)


def _with_separators(fields: list[FieldSpec]) -> list[FieldSpec]:
    """``fields`` with the separators of the key templates that read each one (``FieldSpec.separators``)."""
    separators: dict[str, list[tuple[str, str]]] = {}
    for spec in fields:
        template = spec.template
        if template is None or not template.separators:
            continue
        for name in dict.fromkeys(template.fields):
            if name not in template.allow_separators:
                separators.setdefault(name, []).append((template.separators, template.template))
    if not separators:
        return fields
    return [
        dataclasses.replace(spec, separators=tuple(separators[spec.name])) if spec.name in separators else spec
        for spec in fields
    ]


def _value_check(spec: FieldSpec) -> Callable[[Any], Any]:
    """:meth:`FieldSpec.check` for values that are not ``None``.

    That is the codec's ``validate`` alone when the field has neither constraints nor validators.
    """
    constraints = spec.constraints
    bounded = (
        constraints.min_length,
        constraints.max_length,
        constraints.pattern,
        constraints.ge,
        constraints.gt,
        constraints.le,
        constraints.lt,
    )
    if spec.validators or spec.separators or any(bound is not None for bound in bounded):
        return spec.check
    return spec.codec.validate


#: Default factories that give equal values on every call: a field with one may be removed by an
#: update (see ``Repository._after_removal``). Others (``uuid4``, ``datetime.now``, the
#: application's own functions) may give another value for each read of the item.
#: Compared by identity: a factory may be a callable object that cannot be hashed.
_EMPTY_FACTORIES: tuple[Any, ...] = (list, dict, set, frozenset, tuple, str, bytes, int, float, bool, Decimal)


#: Types whose values never change in place: an instance that holds the very object of its item changed nothing.
_ATOMS = frozenset({str, int, float, bool, bytes, Decimal, type(None)})

#: The codecs that take values of these types only.
_WHOLE_CODECS = frozenset({StrCodec, IntCodec, FloatCodec, DecimalCodec, BoolCodec})


def _is_untyped(codec: Codec[Any]) -> bool:
    """Whether the values of a codec may hold a number in one place and a ``bool`` in the same one later."""
    kind = type(codec)
    if kind in (OptionalCodec, ListCodec, DictCodec):
        return _is_untyped(codec.inner)  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
    return kind is not SetCodec and codec.dynamo_type not in ("S", "N", "B", "BOOL")


def _is_whole(codec: Codec[Any]) -> bool:
    """Whether the values of a codec are ``str``, numbers and the like, which never change in place."""
    return type(codec.inner if type(codec) is OptionalCodec else codec) in _WHOLE_CODECS


def _plain_container(codec: Codec[Any]) -> type[Any] | None:
    """``list`` or ``dict`` for a codec of these whose members are stored as they are, all of one type."""
    codec = codec.inner if type(codec) is OptionalCodec else codec
    if type(codec) is ListCodec and not codec.as_tuple and type(codec.inner) in _WHOLE_CODECS:
        return list
    return dict if type(codec) is DictCodec and type(codec.inner) in _WHOLE_CODECS else None


def _is_stored(encoded: Any, stored: Any, *, untyped: bool) -> bool:
    """Whether two stored forms are one to DynamoDB.

    By ``==`` first, which is fifty times faster than ``stored_identity()`` for a large list. But ``1 == True`` in
    Python, which matters where the field takes both.
    """
    if encoded == stored and type(encoded) is type(stored) and (not untyped or repr(encoded) == repr(stored)):
        return True
    return bool(stored_identity(encoded) == stored_identity(stored))


def _is_same(value: Any, other: Any) -> bool:
    """Whether a field's value is another one (one that cannot be compared is not)."""
    try:
        return type(value) is type(other) and bool(value == other) and is_alike(value, other)
    except Exception:  # noqa: BLE001 - an application's type whose comparison fails
        return False


def _differs(value: Any, other: Any) -> bool:
    """Whether a value differs from another (one that cannot be compared differs)."""
    if value is other:
        return False
    try:
        return bool(value != other) or not is_alike(value, other)
    except Exception:  # noqa: BLE001 - an application's type whose comparison fails
        return True


def is_alike(value: Any, other: Any) -> bool:
    """Whether two equal values hold ``True`` and ``False`` in the same places: to Python, ``1 == True``."""
    kind = type(value)
    if kind is dict and type(other) is dict:
        return all(is_alike(member, other[name]) for name, member in value.items())
    if kind in (list, tuple) and type(other) in (list, tuple):
        return all(map(is_alike, value, other))
    return (kind is bool) == (type(other) is bool)


def _copied(value: Any) -> Any:
    """A deep copy of a field's value (the value itself when it cannot be copied)."""
    kind = type(value)
    if kind in _ATOMS:
        return value
    if (kind is set or kind is list) and _ATOMS.issuperset(map(type, value)):  # deepcopy() takes ten times as long
        return value.copy()
    try:
        return copy.deepcopy(value)
    except Exception:  # noqa: BLE001 - an application's type that refuses to be copied
        return value


def _makes_value(spec: FieldSpec) -> bool:
    """Whether each read of an item without the attribute may give the field another value."""
    factory = spec.default_factory
    return factory is not None and not any(factory is empty for empty in _EMPTY_FACTORIES)


def _makes_values(codec: Codec[Any], seen: set[type[Any]]) -> bool:
    """Whether documents in values of ``codec`` have such a field (``seen``: the classes looked at)."""
    if isinstance(codec, DocumentCodec):
        if codec.model in seen:
            return False
        seen.add(codec.model)
        return any(
            _makes_value(spec) or _makes_values(spec.codec, seen) for spec in schema_of(codec.model).fields.values()
        )
    inner = getattr(codec, "inner", None)
    return isinstance(inner, Codec) and _makes_values(inner, seen)


def _shares(codec: Codec[Any], *, decoding: bool = False) -> bool:
    """Whether a codec may hand on lists, maps or sets of the value it is given (to ``encode``, or ``decoding``).

    ``AnyCodec`` does, also as the codec of a collection's elements, and codecs of the application
    may. An instance would share them with the stored item it remembers, and changing one in place
    would change both, which hides the change from :func:`dynamoxy.changes`. The fields of
    documents are handled by the document's own schema.
    """
    kind = type(codec)
    if kind in (OptionalCodec, ListCodec, DictCodec):
        return _shares(codec.inner, decoding=decoding)  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
    if kind in (AnyCodec, JsonValueCodec):
        if decoding and codec.numbers == "float":  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
            return False  # converting the numbers makes new lists, maps and sets
        return not codec.allowed  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
    return kind not in _UNSHARING and codec.dynamo_type not in ("S", "N", "B", "BOOL")


#: Codec classes (exact types) whose values share nothing mutable with what they are given.
_UNSHARING = frozenset({DocumentCodec, SetCodec, EnumCodec, LiteralCodec})


def _unshared(value: Any) -> Any:
    """A stored value with plain lists, maps and sets of its own (the values in them never change).

    Each container is read in one step: another thread may change it while its values are copied.
    """
    kind = value.__class__
    if kind in _SHARED_DEFAULTS:
        return value
    if kind is dict:  # what reads give
        return {key: _unshared(element) for key, element in list(value.items())}
    if kind is list:
        return [_unshared(element) for element in list(value)]
    if isinstance(value, Mapping):  # an application's defaultdict or Counter too
        return {key: _unshared(element) for key, element in list(value.items())}
    if isinstance(value, (list, tuple)):
        return [_unshared(element) for element in list(value)]
    if isinstance(value, (set, frozenset)):
        return set(value)
    if isinstance(value, bytearray):
        return bytes(value)
    return value


def _encoding(codec: Codec[Any]) -> Callable[[Any], Any]:
    """``codec.encode``, giving values that share nothing with the instance's."""
    encode = codec.encode
    if not _shares(codec):
        return encode

    def encode_unshared(value: Any) -> Any:
        encoded = encode(value)
        try:
            return _unshared(encoded)
        except RecursionError:
            return encoded  # deeper than DynamoDB stores: the core refuses it, and says why

    return encode_unshared


def _decoding(codec: Codec[Any]) -> tuple[Callable[[Any], Any] | None, type | None]:
    """How the schema decodes a codec's values: ``(decode, unchanged type)``.

    A codec that may return parts of the stored value decodes a copy of it (see :func:`_shares`).
    ``decode`` is ``None`` for codecs that return stored values as they are; values of exactly
    the unchanged type are returned as they are by ``decode`` too (``str`` for ``StrCodec``), so
    the call is skipped for them. Only the built-in codecs are recognized (exact types: a
    subclass may decode differently).
    """
    inner = codec.inner if type(codec) is OptionalCodec else codec
    if _decodes_unchanged(inner):  # also when optional: None decodes to None
        return (_unshared, None) if _shares(inner) else (None, None)
    if _shares(inner, decoding=True):
        decode = codec.decode
        return (lambda value: decode(_unshared(value))), None
    return _decoder(codec), _UNCHANGED.get(type(inner))


#: How many decoders of partial instances a schema keeps (one per set of attributes read).
_PARTIAL_DECODERS = 64

#: What the generated decoders catch: the errors that :meth:`ModelSchema._decoded_values` reports.
#: A codec of the application's may refuse a stored value with dynamoxy's ValidationError: that says that
#: the item is wrong, not the caller's input.
_DECODE_ERRORS = (ValueError, TypeError, ArithmeticError, ValidationError)


def _undecodable(spec: FieldSpec, raw: Any) -> FieldError:
    return _undecodable_at(spec.name, spec.codec, raw)


def _undecodable_at(path: str, codec: Any, raw: Any) -> FieldError:
    # Not the codec error's text, which may quote the value (int("x"), Enum("x")): values may be
    # personal data, and messages end up in logs.
    return FieldError(path, f"cannot decode a stored {type(raw).__name__} as {codec.describe()}", raw)


def _decode_problems(codec: Any, raw: Any, path: str) -> list[FieldError]:
    """What is wrong with a stored value that ``codec`` does not decode, inside nested documents too.

    With the path of each problem: ``address.zip``, ``lines[2].quantity`` (a map's member by its position).
    """
    inner: Any = codec.inner if isinstance(codec, OptionalCodec) else codec
    try:
        codec.decode(raw)
    except ItemDecodeError as error:
        members: Iterable[tuple[str, Any]] = ()
        if isinstance(inner, ListCodec):
            members = ((f"{path}[{index}]", member) for index, member in enumerate(raw))
        elif isinstance(inner, DictCodec):
            members = ((f"{path}{map_member(position)}", raw[key]) for position, key in enumerate(raw))
        elif error.errors:
            return [FieldError(f"{path}.{problem.path}", problem.message, problem.value) for problem in error.errors]
        problems = [problem for at, member in members for problem in _decode_problems(inner.inner, member, at)]
        return problems or [FieldError(path, _inside(error), raw)]
    except _DECODE_ERRORS:
        return [_undecodable_at(path, codec, raw)]
    return []


def _compile_decoder(
    model: str,
    fields: Iterable[FieldSpec],
    read: frozenset[str] | None = None,
    parse_key: Callable[[Mapping[str, Any]], dict[str, Any]] | None = None,
) -> Callable[[Mapping[str, Any]], dict[str, Any] | None]:
    """A function that decodes the field values of a stored item in one pass, generated for ``fields``.

    It walks the fields rather than the item, and applies what :meth:`ModelSchema._decoded_values`
    does for each of them (skipping the decode function for values of its unchanged type, and the
    missing-attribute rule of :meth:`FieldSpec.empty`), with every decision taken here once instead
    of per item. It returns ``None`` for an item it cannot decode (an attribute that does not decode,
    a required attribute missing), and the slow path then reports every problem: messages and errors
    stay the same. Names are written into the source with ``repr()``, and every function and type
    is a parameter of the generated code, as dataclasses do.

    The values start as a copy of a dict of every field, in field order, that holds the value of
    each field whose missing attribute reads as a value all instances can share (``None``, an
    immutable default): a missing attribute of such a field costs one membership test, so that a
    sparse item (a projection of a wide model) decodes about as fast as one of a model that declares
    only its attributes. Fields whose missing attribute needs work of its own (a factory, a copy of
    a mutable default, an empty set) hold a placeholder that the generated code replaces.

    With ``read``, the attribute names a projection read, it decodes partial instances (see
    :meth:`ModelSchema.decode_partial`): a required field that the projection did not read is
    left out instead of failing the item.

    ``parse_key`` reads the ``from_key`` fields from the item's key: once, and only for a model that has
    such fields, whose code alone calls it.
    """
    namespace: dict[str, Any] = {"MISSING": MISSING, "_Errors": (*_DECODE_ERRORS, ItemDecodeError)}
    template: dict[str, Any] = {}
    lines = ["def values_of(item):", "    values = template.copy()", "    try:"]
    fields = tuple(fields)
    if parse_key is not None:
        namespace["parse_key"] = parse_key
        always = any(not spec.stored for spec in fields)
        lines.append(f"        parsed = {'parse_key(item)' if always else 'None'}")
    for position, spec in enumerate(fields):
        decode, unchanged = _decoding(spec.codec)
        # str's own repr: a str subclass's __repr__ never reaches the source.
        name, attribute = str.__repr__(spec.name), str.__repr__(spec.attribute)
        if parse_key is not None and not spec.stored:
            template[spec.name] = MISSING
            lines.append(f"        values[{name}] = parsed[{name}]")
            continue
        lines.append(f"        if {attribute} in item:")
        if decode is None:
            lines.append(f"            values[{name}] = item[{attribute}]")
        elif unchanged is None:
            namespace[f"d{position}"] = decode
            lines.append(f"            values[{name}] = d{position}(item[{attribute}])")
        else:
            namespace[f"d{position}"] = decode
            namespace[f"u{position}"] = unchanged
            lines += [
                f"            raw = item[{attribute}]",
                f"            values[{name}] = raw if raw.__class__ is u{position} else d{position}(raw)",
            ]
        if parse_key is not None and spec.from_key:
            template[spec.name] = MISSING
            lines += [
                "        else:",
                "            if parsed is None:",
                "                parsed = parse_key(item)",
                f"            values[{name}] = parsed[{name}]",
            ]
            continue
        # Missing attributes, as `_decoded_values` reads them (None and empty sets are stored as no
        # attribute; other fields read their default).
        missing = _missing_value(spec)
        template[spec.name] = missing
        if missing is not MISSING:
            continue  # the template's value
        empty = spec.empty()
        if empty is not MISSING:
            namespace[f"e{position}"] = spec.codec.decode  # a new empty set per item
            lines += ["        else:", f"            values[{name}] = e{position}(None)"]
        elif spec.default_factory_takes_data:
            # Pydantic calls it with the validated data, in declaration order.
            lines += ["        else:", f"            del values[{name}]"]
        elif spec.has_default:
            namespace[f"i{position}"] = spec.initial
            lines += ["        else:", f"            values[{name}] = i{position}()"]
        elif read is not None and spec.attribute not in read:
            lines += ["        else:", f"            del values[{name}]"]  # not read: unset
        else:
            lines += ["        else:", "            return None"]
    namespace["template"] = template
    lines += ["        pass", "    except _Errors:", "        return None", "    return values"]
    exec("\n".join(lines), namespace)  # noqa: S102 - generated from field names written with repr()
    function = namespace["values_of"]
    function.__qualname__ = f"{model}.values_of"
    return function


def _missing_value(spec: FieldSpec) -> Any:
    """What a missing attribute of ``spec`` reads as when every instance can share it, else ``MISSING``.

    ``None`` for fields that store it as no attribute, an empty ``frozenset`` for frozen set fields,
    and defaults of the classes :meth:`FieldSpec.initial` returns as they are (numbers, strings,
    enums, ...). Factories, copies of mutable defaults and empty (mutable) sets are new values per
    instance, and required fields have none.
    """
    empty = spec.empty()
    if empty is None:
        return None
    if empty is not MISSING:
        return empty if type(empty) is frozenset else MISSING
    if spec.default_factory is not None or spec.default is MISSING:
        return MISSING
    default = spec.default
    if default.__class__ in _SHARED_DEFAULTS or isinstance(default, enum.Enum):
        return default
    return MISSING


class _KnownValues(dict[str, Any]):
    """The values known to be an item's, for a default factory that takes values (upserts, partial reads).

    Reading another field of the model raises ``KeyError``, also with ``get()`` and ``in``: the
    factory's value would not be the one a read of the whole item computes.
    """

    def __init__(self, values: Mapping[str, Any], fields: Mapping[str, Any]) -> None:
        super().__init__(values)
        self._unknown = frozenset(fields) - self.keys()

    @override
    def get(self, key: str, default: Any = None) -> Any:  # type: ignore[override]  # ty: ignore[incompatible-method-override]
        if key in self._unknown:
            raise KeyError(key)
        return super().get(key, default)

    @override
    def __contains__(self, key: object) -> bool:
        if key in self._unknown:
            raise KeyError(key)
        return super().__contains__(key)


def _build_schema(builder: Callable[[], ModelSchema]) -> ModelSchema:
    """The schema that ``builder`` makes, also when other threads use the model's classes for the first time too.

    A build reads the classes' members, and :func:`typing.get_type_hints` does so without a copy. Without a GIL
    another thread can store the schema of the model, or of a base, in the middle of that. Each class gets its
    schema once, so a few more attempts are enough; any other error is raised again by them.
    """
    for _ in range(4):
        try:
            return builder()
        except RuntimeError as error:  # "dictionary changed size during iteration"
            if type(error) is not RuntimeError:  # a RecursionError
                raise
    return builder()


def schema_of(model: type[Any]) -> ModelSchema:
    """The schema of a model class (built on first use, then cached).

    Raises:
        TypeError: ``model`` is not a dynamoxy model, or its declaration is invalid.
    """
    cached = model.__dict__.get("__dynamoxy_schema__")
    if cached is not None:
        return cached
    builder = getattr(model, "__dynamoxy_build_schema__", None)
    if builder is None:
        if any(base.__name__ == "BaseModel" and base.__module__.startswith("pydantic") for base in model.__mro__):
            from dynamoxy._pydantic import build_plain_schema

            builder = functools.partial(build_plain_schema, model)
        else:
            raise TypeError(f"{model!r} is not a dynamoxy model (subclass dynamoxy.Model or dynamoxy.PydanticModel)")
    schema = _build_schema(builder)
    with _REGISTRY_LOCK:  # not held while a schema is built: that runs code of the application (annotations)
        existing = model.__dict__.get("__dynamoxy_schema__")
        if existing is not None:
            return existing  # of another thread, whose first use came at the same time
        type.__setattr__(model, "__dynamoxy_schema__", schema)
    return schema


def bound_repository(target: Any, model: type[Any], client: Client) -> Repository[Any] | None:
    """The repository an instance of ``model`` is bound to, when it belongs to ``client``.

    Transactions and batch writers write instances through it, so an instance stays bound to
    the repository (possibly a subclass) that read it. ``None`` for keys and unbound instances.
    """
    if not isinstance(target, model):
        return None
    state = schema_of(model).state(target)
    repository = state.repository if state is not None else None
    if repository is None or repository.client is not client or repository.model_class is not model:
        return None
    return repository


def checked_condition(condition: Condition | None, schemas: Sequence[ModelSchema]) -> Condition | None:
    """``condition``, checked by :func:`as_condition`, that names no field which items of the models do not store.

    Fields are refused wherever the expression is compiled, also where no model is known. This does so before
    anything is read, and finds the untyped names too (``F("device_id")``, ``dynamoxy.condition()``) of the
    fields declared with ``from_key=True``, which would match nothing.

    Raises:
        ValidationError: It names a field that is read from the key.
    """
    condition = as_condition(condition)
    if condition is not None and any(schema.key_parsers for schema in schemas):
        condition.compile(ExpressionBuilder())  # refuses the fields themselves (FieldPath.check_stored)
        refuse_unstored(named_attributes(condition), schemas)
    return condition


def refuse_unstored(names: Collection[str], schemas: Sequence[ModelSchema], *, missing: bool = False) -> None:
    """Refuses the names of ``from_key=True`` fields that no other of the models stores under that name.

    With ``missing``, also those of ``"if_missing"`` fields, which some items lack.

    Raises:
        ValidationError: See :meth:`ModelSchema.not_stored`.
    """
    for schema in schemas:
        if not schema.key_parsers:
            continue
        for spec in schema.fields.values():
            if not spec.from_key or spec.attribute not in names or (spec.stored and not missing):
                continue
            held = (other.attributes.get(spec.attribute) for other in schemas if other is not schema)
            if not any(other is not None and not other.from_key for other in held):
                raise schema.not_stored(spec)


def check_keys(model: type[Any], options: ModelOptions, paths: Iterable[FieldPath[Any]]) -> None:
    """Builds the schema of a model with ``from_key`` fields as its class is defined.

    Its keys must be readable without doubt, which the class definition is the place to say. A model whose annotations
    name classes declared later is checked on its first use, as the declarations of other models are.

    Raises:
        TypeError: The declaration is invalid.
    """
    if options.abstract or not any(path._options.get("from_key") for path in paths):
        return
    if hasattr(model, "__dynamoxy_fields__"):  # (pydantic resolved the annotations of its models)
        try:
            typing.get_type_hints(model, include_extras=True)
        except NameError:
            return
    schema_of(model)


def resolve_annotations(model: type[Any]) -> dict[str, Any]:
    """Type hints of a class with ``Annotated`` metadata (resolving string annotations).

    Raises:
        TypeError: An annotation refers to a name that is not defined.
    """
    try:
        return typing.get_type_hints(model, include_extras=True)
    except NameError as error:
        raise TypeError(
            f"cannot resolve the annotations of {model.__name__}: {error}; "
            "define referenced classes at module level before the model is used"
        ) from None


def _length(options: Mapping[str, Any], name: str, where: str) -> int | None:
    """A length constraint of a field, which must be a count (``None``: not given)."""
    value = options.get(name)
    return None if value is None else count(value, f"{where}: {name}", minimum=0)


def make_field(
    model: type[Any],
    name: str,
    annotation: Any,
    *,
    options: Mapping[str, Any],
    path: FieldPath[Any] | None,
    datetime_format: DateTimeFormat = "iso",
) -> FieldSpec:
    """Builds a :class:`FieldSpec` from an annotation and field options.

    ``datetime_format`` is the model's format of ``datetime`` values, used unless the field
    chooses a codec (``codec=``, ``UseCodec``, ``created_at(format=...)``).
    """
    where = f"{model.__name__}.{name}"
    template = options.get("template")
    auto = options.get("auto")
    given = options.get("codec")  # codec=, a pydantic UseCodec marker, created_at(format=...)
    chosen = chosen_codecs(annotation)
    if any(codec is not (given or chosen[0]) for codec in chosen):
        raise TypeError(
            f"{where}: is given two codecs, and only one can store its values: keep one of UseCodec(...), codec= and "
            "the format= of created_at() or updated_at()"
        )
    timestamp = auto if auto in ("created_at", "updated_at") else None
    if timestamp is not None and not chosen and (given is None or isinstance(given, DateTimeCodec)):
        _check_timestamp(annotation, where, timestamp)
    if given is not None:
        codec = _given_codec(given, annotation)
    elif timestamp is not None and not chosen:
        codec = DateTimeCodec(datetime_format)
    else:
        codec = resolve_codec(annotation, where=where, datetime_format=datetime_format)
        if timestamp is not None and datetime_format in ("epoch", "epoch_ms"):
            codec = _reading_numbers(codec, datetime_format, where, timestamp)
    if auto == "ttl":
        codec = _ttl_codec(codec, where, chosen=bool(chosen) or given is not None)
    if auto == "version":
        _check_version_codec(codec, where)
    if auto in _SET_ON_WRITES or template is not None:
        codec = _optional(codec)
    if _is_any(annotation) and options.get("default", MISSING) is None:
        codec = _optional(codec)  # Any takes None: a default of None says that it may be missing
    attribute = options.get("attribute_name") or name
    if not isinstance(attribute, str):
        raise TypeError(f"{where}: attribute_name must be a str, got {type(attribute).__name__}")
    spec = FieldSpec(
        name=name,
        # The plain text of a str subclass: the generated decoder writes names into its source.
        attribute=str.__str__(attribute),
        codec=codec,
        annotation=annotation,
        default=options.get("default", MISSING),
        default_factory=options.get("default_factory"),
        default_factory_takes_data=bool(options.get("default_factory_takes_data", False)),
        role=options.get("role"),
        template=KeyTemplate(template) if isinstance(template, str) else template,
        unique=bool(options.get("unique", False)),
        auto=auto,
        constraints=Constraints(
            min_length=_length(options, "min_length", where),
            max_length=_length(options, "max_length", where),
            pattern=options.get("pattern"),
            ge=options.get("ge"),
            gt=options.get("gt"),
            le=options.get("le"),
            lt=options.get("lt"),
        ),
        validators=tuple(options.get("validators") or ()),
        outside_validator=options.get("outside_validator"),
        immutable=bool(options.get("immutable", False)),
        repr=bool(options.get("repr", True)),
        description=options.get("description"),
        path=path,
        from_key=_from_key(options.get("from_key", False), where),
    )
    check_effects(spec, where)
    return spec


def _from_key(value: Any, where: str) -> FromKeyMode:
    if value is not True and value is not False and value != "if_missing":
        raise TypeError(f"{where}: from_key must be True, False or 'if_missing', got {value!r}")
    return value


def _check_version_codec(codec: Codec[Any], where: str) -> None:
    """Version fields hold a random token (ADR 0022): text, stored as a string."""
    from dynamoxy.codecs import StrCodec

    inner = codec.inner if isinstance(codec, OptionalCodec) else codec
    if not isinstance(inner, StrCodec):
        raise TypeError(
            f"{where}: a version() field holds a random token, which changes on every write: declare it as "
            f"Attr[str] (Annotated[str | None, Version()] in pydantic models), not {codec.describe()}"
        )


def _check_timestamp(annotation: Any, where: str, auto: str) -> None:
    """Refuses a timestamp whose annotation is another type: its value is a ``datetime``."""
    try:
        codec = resolve_codec(annotation, where=where)
    except TypeError:  # a type of datetimes that dynamoxy does not know (pydantic's AwareDatetime)
        return
    inner = codec.inner if isinstance(codec, OptionalCodec) else codec
    if not isinstance(inner, (DateTimeCodec, AnyCodec)):
        raise TypeError(
            f"{where}: {auto}() holds the time of a write, a datetime: declare it as Attr[datetime] "
            f"(Annotated[datetime | None, ...] in pydantic models), not {codec.describe()}"
        )


def _reading_numbers(codec: Codec[Any], stored: DateTimeFormat, where: str, auto: str) -> Codec[Any]:
    """The codec that a timestamp's annotation names, which also reads what 0.9.1 stored: it ignored that codec.

    Raises:
        TypeError: The numbers of the two could not be told apart.
    """
    inner = codec.inner if isinstance(codec, OptionalCodec) else codec
    if not isinstance(inner, DateTimeCodec) or inner.format == stored:
        return codec
    if inner.format in ("epoch", "epoch_ms"):
        raise TypeError(
            f"{where}: its codec stores {inner.format!r}, and dynamoxy 0.9.1 ignored it and stored the model's "
            f"{stored!r}, which would read as another time: remove the codec, or for a table without such items write "
            f"{auto}(format={inner.format!r}) (CreatedAt and UpdatedAt take it too)"
        )
    reading = inner._reading(stored)
    return OptionalCodec(reading) if isinstance(codec, OptionalCodec) else reading


def _ttl_codec(codec: Codec[Any], where: str, *, chosen: bool) -> Codec[Any]:
    """TTL attributes are epoch seconds: ``datetime`` fields switch to the epoch format.

    The field can be ``None`` (no expiry) only when its annotation says so, as with other fields. A codec that the
    field chooses stays, and must store such numbers.
    """
    optional = isinstance(codec, OptionalCodec)
    inner = codec.inner if optional else codec
    if chosen:
        if (isinstance(inner, DateTimeCodec) and inner.format != "epoch") or inner.dynamo_type != "N":
            raise TypeError(
                f"{where}: DynamoDB expires items by epoch seconds only, which the codec of this TTL field does not "
                'store: remove it (a datetime is stored as epoch seconds), or use DateTimeCodec("epoch"). A codec of '
                'your own that stores them says dynamo_type = "N"'
            )
        return codec
    if isinstance(inner, DateTimeCodec):
        epoch = DateTimeCodec("epoch")
        return OptionalCodec(epoch) if optional else epoch
    if isinstance(inner, IntCodec):
        return codec
    raise TypeError(f"{where}: a TTL field must be a datetime or an int (epoch seconds), not {codec.describe()}")


#: Base classes of models that declare no hooks or validators (``Document``, ``Model``,
#: ``BaseModel``, ...): :func:`collect_hooks` skips their attributes. The modules that define them
#: add them.
LIBRARY_BASES: set[type[Any]] = {object}


def collect_hooks(model: type[Any]) -> tuple[list[Callable[[Any], None]], dict[HookPoint, list[Callable[..., Any]]]]:
    """Validators and lifecycle hooks declared on a model class (and its bases)."""
    import inspect

    validators: list[Callable[[Any], None]] = []
    hooks: dict[HookPoint, list[Callable[..., Any]]] = {point: [] for point in HOOK_POINTS}
    # Every attribute name, base classes first; the most derived definition wins (like lookup).
    # The library's own base classes declare no hooks: only names that models define are looked
    # up (a model that redefines one of their names still has it in its own namespace).
    # Copies: another thread's first use of the model adds the schema to the class meanwhile.
    names = dict.fromkeys(
        name for klass in reversed(model.__mro__) if klass not in LIBRARY_BASES for name in vars(klass).copy()
    )
    for name in names:
        value = inspect.getattr_static(model, name)
        function = value.__func__ if isinstance(value, (classmethod, staticmethod)) else value
        for mark in getattr(function, "__dynamoxy_hooks__", None) or ():
            if mark == "validator":
                validators.append(function)
            else:
                hooks[mark].append(function)
    return validators, hooks


def _holds_documents(codec: object) -> bool:
    inner = getattr(codec, "inner", None)
    return isinstance(codec, (DocumentCodec, RootModelCodec)) or (isinstance(inner, Codec) and _holds_documents(inner))


def member_field(codec: Any, steps: Iterable[str | int]) -> FieldSpec | None:
    """The field of a nested document that ``steps`` lead to from a value of ``codec`` (``None``: to no field)."""
    return at_steps(codec, steps)[1]


def at_steps(codec: Any, steps: Iterable[str | int]) -> tuple[Any, FieldSpec | None]:
    """The codec of what ``steps`` lead to from a value of ``codec`` (``None``: unknown), and :func:`member_field`."""
    field: FieldSpec | None = None
    for step in steps:
        if codec is None:
            return None, None
        while isinstance(codec, (OptionalCodec, RootModelCodec)):
            codec = codec.inner
        document = isinstance(codec, DocumentCodec) and isinstance(step, str)
        field = schema_of(codec.model).attributes.get(step) if document else None
        codec = codec.element() if isinstance(step, int) else codec.member(step)
    return codec, field


def rules_at(spec: FieldSpec, steps: Iterable[str | int]) -> tuple[Any, Callable[[Any], Any] | None]:
    """The codec of what ``steps`` lead to from a value of ``spec``, and pydantic's validators of it.

    ``None`` for either when it is unknown, and for the validators where pydantic checks nothing.

    Raises:
        ValueError: A step is the key of a map whose keys pydantic checks, and it refuses this one.
    """
    codec: Any = spec.codec
    rules = getattr(spec.outside_validator, "rules", None)
    rules = rules(nested=False) if rules is not None else None
    for step in steps:
        while isinstance(codec, (OptionalCodec, RootModelCodec)):
            if isinstance(codec, RootModelCodec):
                rules = codec.rules
            codec = codec.inner
        if isinstance(codec, DocumentCodec):  # it validates its fields itself, whatever surrounds it
            field = schema_of(codec.model).attributes.get(step) if isinstance(step, str) else None
            rules = getattr(field.outside_validator, "rules", None) if field is not None else None
            rules = rules(nested=True) if rules is not None else None
        elif rules is not None:
            rules = rules.inside(step)
        codec = codec.element() if isinstance(step, int) else codec.member(step)
        if not isinstance(codec, Codec):
            return None, None
    return codec, rules


def unreadable_value(codec: Any, value: Any, *, part: bool = False) -> str | None:
    """Why ``codec`` could not read back a stored ``value`` (see :func:`unreadable_document`; ``None``: it can)."""
    problem = unreadable_document(codec, value, part=part)
    if problem is not None or _holds_documents(codec):
        return problem
    try:
        codec.decode(value)
    except (*_DECODE_ERRORS, ItemDecodeError):
        return invalid_given(_undecodable_at("", codec, value).message)
    return None


def unreadable_document(codec: Any, encoded: Any, *, part: bool = False) -> str | None:
    """Why ``codec`` could not read back a value it encoded, if that holds nested documents (``None``: it can).

    ``part``: the value is appended to a list, whose rules it need not keep by itself (a ``RootModel``'s).

    The text quotes no value, which may be personal data.
    """
    if not _holds_documents(codec):
        return None
    try:
        model = codec.inner if isinstance(codec, OptionalCodec) else codec
        if part and isinstance(model, RootModelCodec):
            model.check_part(encoded)
        else:
            codec.decode(encoded)
    except (ValueError, TypeError, ArithmeticError, ValidationError, ItemDecodeError) as error:
        if isinstance(error, (ValidationError, ItemDecodeError)) and error.errors:
            problem = "; ".join(map(str, error.errors)).replace("a stored ", "a ")
        else:
            told = next((one for one in (error, error.__cause__) if isinstance(one, RefusedByPydanticError)), None)
            problem = str(told) if told is not None else f"it does not read back as {codec.describe()}"
        return f"holds an invalid value: {problem}"
    return None
