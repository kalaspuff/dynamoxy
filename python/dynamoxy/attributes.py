"""Model attributes: the :class:`Attr` descriptor and the field specifiers that configure it.

Annotate each field of a :class:`dynamoxy.Model` with ``Attr[T]`` and configure it with a field
specifier::

    class User(dynamoxy.Model, table="users"):
        user_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
        email: dynamoxy.Attr[str] = dynamoxy.field(unique=True, max_length=320)
        name: dynamoxy.Attr[str] = dynamoxy.field(min_length=1)
        age: dynamoxy.Attr[int | None] = dynamoxy.field(default=None, ge=0)
        tags: dynamoxy.Attr[set[str]] = dynamoxy.field(default_factory=set)
        created_at: dynamoxy.Attr[datetime] = dynamoxy.created_at()
        version: dynamoxy.Attr[str] = dynamoxy.version()

Type checkers then know the constructor (``User(user_id=..., email=...)``), instance values
(``user.age`` is ``int | None``) and class attributes, which are typed paths for expressions
(``User.age >= 18``).

Pydantic models use the same options as ``Annotated`` markers (:class:`PartitionKey`,
:class:`Unique`, ...); see :class:`dynamoxy.PydanticModel`.
"""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, overload, override

from dynamoxy._utils import MISSING, negated
from dynamoxy.errors import FieldError, ValidationError, validation_error
from dynamoxy.expressions import _O, _T, Function, Operand, Path, Value, encoded_value, is_field_step

if TYPE_CHECKING:
    from collections.abc import Callable

    from dynamoxy.codecs import Codec, DateTimeFormat
    from dynamoxy.expressions import Condition
    from dynamoxy.schema import FieldSpec, KeyTemplate

__all__ = [
    "TTL",
    "Attr",
    "AttributeName",
    "CreatedAt",
    "FieldPath",
    "FromKey",
    "PartitionKey",
    "SortKey",
    "Unique",
    "UpdatedAt",
    "Version",
    "created_at",
    "field",
    "partition_key",
    "sort_key",
    "ttl",
    "updated_at",
    "version",
]


class FieldPath(Path[_T, _O]):
    """The class attribute of a model field: an expression path whose values use the field's codec.

    Every model class has paths of its own, also for the fields it inherits: a path encodes values
    with the schema of its class, and a subclass may store them differently (``datetime_format``).

    On pydantic models the instance value lives in the instance ``__dict__``, so this
    non-data descriptor only answers class-level access.
    """

    def __init__(self, **options: Any) -> None:
        # The attribute name is only known in __set_name__.
        self._options = options
        self._owner: type[Any] | None = None
        self._name: str = ""
        self._elements = ("?",)
        self._encoder = None
        self._field = self
        self._hidden: tuple[int, ...] = ()
        self._spec: FieldSpec | None = None

    def __set_name__(self, owner: type[Any], name: str) -> None:
        self._owner = owner
        self._name = name
        self._elements = (self._options.get("attribute_name") or name,)

    @property
    def field_name(self) -> str:
        """The Python name of the field."""
        return self._name

    @property
    def model(self) -> type[Any]:
        """The model class the path belongs to (for an inherited field, the subclass)."""
        if self._owner is None:
            raise TypeError("this attribute is not declared on a model class")
        return self._owner

    @property
    def spec(self) -> FieldSpec:
        """The resolved field (codec, attribute name, constraints, ...)."""
        spec = self._spec
        if spec is None:
            from dynamoxy.schema import schema_of

            # Schemas are built once per class and never change: remember the field.
            spec = self._spec = schema_of(self.model).fields[self._name]
        return spec

    @property
    def encoder(self) -> Codec[Any] | None:  # type: ignore[override]
        """The field's codec (resolved lazily)."""
        return self.spec.codec

    @override
    def check_stored(self) -> None:
        """Refuses a field that is read from the key (``from_key``) in an expression.

        Raises:
            ValidationError: DynamoDB cannot see the field, or not in every item; the message says what to do.
        """
        if self._options.get("from_key"):
            from dynamoxy.schema import schema_of

            raise schema_of(self.model).not_stored(self.spec)

    def _value(self, value: Any, codec: Codec[Any] | None = None) -> Any:
        """``value`` validated and encoded by ``codec`` (the field's own by default) as an operand."""
        if isinstance(value, Operand):
            return value
        if value is None:
            return Value(None)
        codec = codec or self.spec.codec
        try:
            return encoded_value(codec, codec.encode(codec.validate(value)))
        except (ValueError, ValidationError) as error:
            if isinstance(error, ValidationError) and error.errors:
                raise  # it names the field of a nested document
            raise self._refused(value, error) from None

    @override
    def _refused(self, value: Any, error: Exception) -> Exception:
        return validation_error(
            f"{self.model.__name__}.{self._name}: {error}", [FieldError(self._name, str(error), value)]
        )

    @override
    def _none_is_missing(self) -> bool:
        return True

    @override
    def _amount(self, amount: Any, *, negate: bool) -> Operand:
        where = f"{self.model.__name__}.{self._name}"
        codec = self.spec.codec
        if codec.dynamo_type not in (None, "N"):
            raise TypeError(f"{where} holds {codec.describe()} values: increment() and decrement() need a number")
        if isinstance(amount, Operand):
            raise TypeError(f"{where}: increment() and decrement() take a number, not {type(amount).__name__}")
        encoded = self._value(amount).value
        if isinstance(encoded, bool) or not isinstance(encoded, (int, float, Decimal)):
            problem = f"expected a number, got {type(amount).__name__}"
            raise validation_error(f"{where}: {problem}", [FieldError(self._name, problem, amount)])
        return Value(negated(encoded) if negate else encoded)

    def __getitem__(self, key: str | int) -> Path[Any, _O]:
        codec = self.spec.codec
        encoder = codec.element() if isinstance(key, int) else codec.member(key)
        hidden = () if is_field_step(codec, key, encoder) else (1,)
        return Path(*self._elements, key, encoder=encoder, hidden=hidden, field=self)

    @override
    def contains(self, value: Any) -> Condition[_O]:
        """``contains(path, value)``: substring, set member or list element.

        A member or element is validated and encoded as the field stores its elements
        (``Bird.seen.contains(moment)`` for a ``list[datetime]``).
        """
        element = self.spec.codec.element()
        if element is None:  # a string or binary field: a substring, as given
            return super().contains(value)
        return Function("contains", self, self._value(value, element))

    def __repr__(self) -> str:
        owner = self._owner.__name__ if self._owner is not None else "?"
        return f"<attribute {owner}.{self._name}>"

    @override
    def __hash__(self) -> int:
        return Path.__hash__(self)

    # On the class, the path of the model it is read from: ``User.visits`` is a
    # ``FieldPath[int, User]`` (an ``Attr[int, User]``), whose conditions and update actions only
    # that model (and its subclasses) take.
    @overload
    def __get__[M](self, instance: None, owner: type[M]) -> FieldPath[_T, M]: ...
    @overload
    def __get__(self, instance: object, owner: type[Any]) -> _T: ...
    def __get__(self, instance: object | None, owner: type[Any]) -> FieldPath[_T, Any] | _T:
        if instance is None:
            return self
        try:
            return instance.__dict__[self._name]
        except KeyError:
            where = f"{type(instance).__name__}.{self._name}"
            from dynamoxy.models import state_of

            state = state_of(instance)
            if state is not None and state.partial:
                raise AttributeError(
                    f"{where} was not read: the instance holds only the fields a projection read "
                    "(project(..., as_model=True)); add the field to the projection, or refresh() the instance"
                ) from None
            raise AttributeError(f"{where} is not set") from None


class Attr(FieldPath[_T, _O]):
    """A field of a :class:`dynamoxy.Model`: the value on instances, a typed path on the class.

    Annotate fields with it (``name: Attr[str] = field()``). Assigning a value validates it
    (type, constraints, validators) and raises :class:`dynamoxy.ValidationError` when invalid.
    """

    if TYPE_CHECKING:  # FieldPath's at runtime; typed here to return an Attr

        @overload
        def __get__[M](self, instance: None, owner: type[M]) -> Attr[_T, M]: ...
        @overload
        def __get__(self, instance: object, owner: type[Any]) -> _T: ...
        @override
        def __get__(self, instance: object | None, owner: type[Any]) -> Attr[_T, Any] | _T: ...

    def __set__(self, instance: object, value: _T) -> None:
        spec = self.spec
        if spec.template is not None:
            owner = type(instance).__name__
            raise AttributeError(
                f"{owner}.{self._name} is derived from {spec.template.template!r}; set its fields instead"
            )
        try:
            checked = spec.validate(value)
        except ValueError as error:
            raise validation_error(
                f"{type(instance).__name__}.{self._name}: {error}", [FieldError(self._name, str(error), value)]
            ) from None
        instance.__dict__[self._name] = checked

    def __delete__(self, instance: object) -> None:
        raise AttributeError(f"cannot delete {type(instance).__name__}.{self._name}; set it to None if it is optional")


def _options(**options: Any) -> dict[str, Any]:
    """The options that were given.

    ``MISSING`` means "not given", and so does ``None``, except for ``default`` (where ``None`` is
    a real default value).
    """
    return {
        name: value
        for name, value in options.items()
        if value is not MISSING and (value is not None or name == "default")
    }


@overload
def field(
    *,
    template: str | KeyTemplate,
    init: Literal[False] = False,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Any: ...
# A default or a default factory must fit the field's type (``x: Attr[int] = field(default="0")``
# is refused): those overloads return ``Attr[T]``, which the annotation types. A factory of the
# other fields' values has an overload of its own, which mypy, pyrefly and ty need to type a
# lambda's parameter (from a union of callables they leave it untyped); its values are
# ``object``, so the factory's result is checked against the field's type, not taken as ``Any``.
@overload
def field[T](
    *,
    default: T,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Attr[T]: ...
@overload
def field[T](
    *,
    default_factory: Callable[[], T],
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Attr[T]: ...
@overload
def field[T](
    *,
    default_factory: Callable[[dict[str, object]], T],
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Attr[T]: ...
@overload
def field(
    *,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Any: ...
def field(
    *,
    default: Any = MISSING,
    default_factory: Callable[[], Any] | Callable[[dict[str, Any]], Any] | None = None,
    template: str | KeyTemplate | None = None,
    init: bool = True,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Any:
    """Configures a field of a :class:`dynamoxy.Model`.

    Args:
        default: Value used when none is given; each instance gets its own copy of a mutable
            one (a list, a dict, a document).
        default_factory: Creates the value when none is given (``list``, ``uuid4``, ...). A
            function of one parameter gets the values of the fields declared before it, by name
            and validated, as pydantic's ``default_factory=lambda data: ...`` does
            (``lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)``); items without the
            attribute read it from their stored values the same way.
        template: Derive the value from other fields (``"STATUS#{status}"``); such fields are
            not passed to the constructor and are recomputed on every write. Typical for
            generic index keys in single-table design. Text values of the fields it reads must not
            contain its separators (``#``); a :class:`dynamoxy.KeyTemplate` with
            ``allow_separators=`` allows them.
        init: Ignored at runtime (type checkers read it); derived fields are not in ``__init__``.
        attribute_name: The DynamoDB attribute name (default: the field name).
        codec: How the value is stored (default: from the annotation, see ``dynamoxy.codecs``).
            With an ``X | None`` annotation the field stays optional: ``None`` is not stored.
        unique: No two items may have the same value (enforced with guard items in
            transactions; see the constraints guide). With ``template=``, the rendered value is
            unique: ``template=KeyTemplate("EMAIL#{tenant_id}#{email}", allow_separators=["email"])``
            makes emails, which may hold a ``#``, unique per tenant.
        from_key: For tables whose items hold the value in their key only: read it from the key, whose
            ``template=`` has the field. ``True``: the field is no attribute of the item. Writes do
            not store it, and conditions, filters, projections and updates of it are refused, as DynamoDB
            cannot see it. ``"if_missing"``: items without the attribute read the value from the key,
            and writes of the whole item store it (to move a table to stored fields). The model is
            refused with ``TypeError`` when its keys cannot be taken apart without doubt.
        min_length: Minimum length of strings, lists, sets and maps.
        max_length: Maximum length.
        pattern: Regular expression strings must match entirely.
        ge: Values must be greater than or equal to this.
        gt: Values must be greater than this.
        le: Values must be less than or equal to this.
        lt: Values must be less than this.
        validators: Callables ``value -> value`` raising ``ValueError`` for invalid values.
        immutable: Updates of the value, and writes of a loaded instance whose value changed,
            raise ``ValueError``. A ``put()`` of a new instance replaces the item, this value too.
        description: Documentation of the field.
        repr: Show the field in ``repr()``.
    """
    return _field(
        default=default,
        default_factory=default_factory,
        template=template,
        init=init,
        attribute_name=attribute_name,
        codec=codec,
        unique=unique,
        from_key=from_key,
        min_length=min_length,
        max_length=max_length,
        pattern=pattern,
        ge=ge,
        gt=gt,
        le=le,
        lt=lt,
        validators=validators,
        immutable=immutable,
        description=description,
        repr=repr,
    )


def _field(
    *,
    default: Any = MISSING,
    default_factory: Callable[[], Any] | Callable[[dict[str, Any]], Any] | None = None,
    template: str | KeyTemplate | None = None,
    init: bool = True,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    unique: bool = False,
    from_key: bool | Literal["if_missing"] = False,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    ge: Any = None,
    gt: Any = None,
    le: Any = None,
    lt: Any = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    immutable: bool = False,
    description: str | None = None,
    repr: bool = True,
) -> Any:
    """:func:`field` without its overloads, for the key specifiers that pass ``template`` and ``init``."""
    del init
    if template is not None and (default is not MISSING or default_factory is not None):
        raise TypeError("a templated field cannot have a default; its value comes from the template")
    _check_default(default, default_factory)
    return Attr(
        **_options(
            default=default,
            default_factory=default_factory,
            default_factory_takes_data=_takes_values(default_factory) or None,
            template=template,
            attribute_name=attribute_name,
            codec=codec,
            unique=unique or None,
            from_key=from_key or None,
            min_length=min_length,
            max_length=max_length,
            pattern=pattern,
            ge=ge,
            gt=gt,
            le=le,
            lt=lt,
            validators=validators or None,
            immutable=immutable or None,
            description=description,
            repr=repr,
        )
    )


@overload
def partition_key(
    *,
    template: str | KeyTemplate,
    init: Literal[False] = False,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    description: str | None = None,
) -> Any: ...
@overload
def partition_key[T](
    *,
    default: T,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Attr[T]: ...
@overload
def partition_key[T](
    *,
    default_factory: Callable[[], T],
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Attr[T]: ...
@overload
def partition_key(
    *,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Any: ...
def partition_key(
    *,
    default: Any = MISSING,
    default_factory: Callable[[], Any] | None = None,
    template: str | KeyTemplate | None = None,
    init: bool = True,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Any:
    """The partition (hash) key field. With ``template=`` it is built from other fields.

    Example::

        user_id: Attr[str] = partition_key()
        pk: Attr[str] = partition_key(template="USER#{user_id}")

    Text values of the fields a template reads must not contain its separators (``#`` here); see
    :class:`dynamoxy.KeyTemplate`.
    """
    attribute = _field(
        default=default,
        default_factory=default_factory,
        template=template,
        init=init,
        attribute_name=attribute_name,
        codec=codec,
        min_length=min_length,
        max_length=max_length,
        pattern=pattern,
        validators=validators,
        immutable=True,
        description=description,
    )
    attribute._options["role"] = "partition"
    return attribute


@overload
def sort_key(
    *,
    template: str | KeyTemplate,
    init: Literal[False] = False,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    description: str | None = None,
) -> Any: ...
@overload
def sort_key[T](
    *,
    default: T,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Attr[T]: ...
@overload
def sort_key[T](
    *,
    default_factory: Callable[[], T],
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Attr[T]: ...
@overload
def sort_key(
    *,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Any: ...
def sort_key(
    *,
    default: Any = MISSING,
    default_factory: Callable[[], Any] | None = None,
    template: str | KeyTemplate | None = None,
    init: bool = True,
    attribute_name: str | None = None,
    codec: Codec[Any] | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    validators: tuple[Callable[[Any], Any], ...] = (),
    description: str | None = None,
) -> Any:
    """The sort (range) key field. With ``template=`` it is built from other fields.

    Example::

        sk: Attr[str] = sort_key(template="ORDER#{created_at}#{order_id}")
    """
    attribute = _field(
        default=default,
        default_factory=default_factory,
        template=template,
        init=init,
        attribute_name=attribute_name,
        codec=codec,
        min_length=min_length,
        max_length=max_length,
        pattern=pattern,
        validators=validators,
        immutable=True,
        description=description,
    )
    attribute._options["role"] = "sort"
    return attribute


def _check_default(default: Any, default_factory: Any) -> None:
    if default is not MISSING and default_factory is not None:
        raise TypeError("a field cannot have both default= and default_factory=: the default would have no effect")


def _auto(
    auto: str,
    attribute_name: str | None,
    codec: Codec[Any] | None,
    default: Any = MISSING,
    description: str | None = None,
) -> Any:
    return Attr(
        **_options(auto=auto, attribute_name=attribute_name, codec=codec, default=default, description=description)
    )


def _timestamp_codec(format: DateTimeFormat | None) -> Codec[Any] | None:
    """The codec of an automatic timestamp; ``None`` uses the model's ``datetime_format``."""
    if format is None:
        return None
    from dynamoxy.codecs import DateTimeCodec

    return DateTimeCodec(format)


def created_at(
    *,
    init: Literal[False] = False,
    attribute_name: str | None = None,
    format: DateTimeFormat | None = None,
    description: str | None = None,
) -> Any:
    """A ``datetime`` set when the item is first written (not passed to the constructor).

    Args:
        init: Ignored at runtime (type checkers read it).
        attribute_name: The DynamoDB attribute name.
        format: ``"iso"`` or ``"iso_z"`` (sortable text ending in ``+00:00`` or ``Z``), ``"epoch"``
            or ``"epoch_ms"`` (numbers); default: the model's ``datetime_format``.
        description: Documentation of the field.
    """
    del init
    return _auto("created_at", attribute_name, _timestamp_codec(format), description=description)


def updated_at(
    *,
    init: Literal[False] = False,
    attribute_name: str | None = None,
    format: DateTimeFormat | None = None,
    description: str | None = None,
) -> Any:
    """A ``datetime`` set on every write (``put``, ``save``, ``update``), not passed to the constructor.

    Takes the same arguments as :func:`created_at`.
    """
    del init
    return _auto("updated_at", attribute_name, _timestamp_codec(format), description=description)


def version(*, init: Literal[False] = False, attribute_name: str | None = None, description: str | None = None) -> Any:
    """A version for optimistic locking: a random token (``str``), new on every write.

    ``save()``, ``update()`` and ``delete()`` of a loaded instance only succeed if the stored
    version is still the one it was loaded with; otherwise :class:`dynamoxy.VersionConflictError`.
    A token never repeats, so an instance loaded before the item was overwritten, or deleted and
    created again, never matches it. Declare the field ``Attr[str]``.
    """
    del init
    return _auto("version", attribute_name, None, description=description)


@overload
def ttl[T](*, default: T, attribute_name: str | None = None, description: str | None = None) -> Attr[T]: ...
@overload
def ttl[T](
    *, default_factory: Callable[[], T], attribute_name: str | None = None, description: str | None = None
) -> Attr[T]: ...
@overload
def ttl[T](
    *,
    default_factory: Callable[[dict[str, object]], T],
    attribute_name: str | None = None,
    description: str | None = None,
) -> Attr[T]: ...
@overload
def ttl(*, attribute_name: str | None = None, description: str | None = None) -> Any: ...
def ttl(
    *,
    default: Any = MISSING,
    default_factory: Callable[[], Any] | Callable[[dict[str, Any]], Any] | None = None,
    attribute_name: str | None = None,
    description: str | None = None,
) -> Any:
    """The Time to Live attribute: when DynamoDB may delete the item.

    A ``datetime`` (or ``int`` epoch seconds) after which DynamoDB deletes the item, typically
    within a few days; reads may still return it until then. The application sets it, and it
    follows its annotation like any field: it is required unless it has a default, and can be
    ``None`` (no expiry, stored as no attribute) only when declared so:
    ``expires_at: Attr[datetime | None] = ttl(default=None)``. A default can be computed from the
    fields declared before it, as with :func:`field`
    (``ttl(default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60))``); in a field
    declared without ``None`` it also fills stored items without the attribute, so that every
    item expires.

    Stored as epoch seconds. ``client.create_tables()`` and ``ensure_tables()`` enable TTL on it.
    """
    _check_default(default, default_factory)
    return Attr(
        **_options(
            auto="ttl",
            attribute_name=attribute_name,
            default=default,
            default_factory=default_factory,
            default_factory_takes_data=_takes_values(default_factory) or None,
            description=description,
        )
    )


def _takes_values(factory: Callable[..., Any] | None) -> bool:
    """Whether a default factory takes the values of the other fields: one positional parameter, no default.

    The rule of pydantic's ``default_factory``: ``list`` and ``dict`` (an optional parameter) and
    ``uuid4`` (none) take nothing.
    """
    if factory is None:
        return False
    import inspect

    try:
        parameters = list(inspect.signature(factory).parameters.values())
    except (TypeError, ValueError):  # a builtin without a signature
        return False
    positional = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    return (
        len(parameters) == 1 and parameters[0].kind in positional and parameters[0].default is inspect.Parameter.empty
    )


# ---- markers for pydantic models (Annotated[...] metadata) ----------------------------------


class PartitionKey:
    """``Annotated`` marker: the partition key of a pydantic model (``template=`` builds it)."""

    __slots__ = ("template",)

    def __init__(self, *, template: str | KeyTemplate | None = None) -> None:
        self.template: str | KeyTemplate | None = template

    def __repr__(self) -> str:
        return f"PartitionKey(template={self.template!r})"


class SortKey:
    """``Annotated`` marker: the sort key of a pydantic model (``template=`` builds it)."""

    __slots__ = ("template",)

    def __init__(self, *, template: str | KeyTemplate | None = None) -> None:
        self.template: str | KeyTemplate | None = template

    def __repr__(self) -> str:
        return f"SortKey(template={self.template!r})"


class Unique:
    """``Annotated`` marker: the attribute's values are unique across items."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "Unique()"


class AttributeName:
    """``Annotated`` marker: the DynamoDB attribute name of a field."""

    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        self.name: str = name

    def __repr__(self) -> str:
        return f"AttributeName({self.name!r})"


class Template:
    """``Annotated`` marker: the field is derived from others (``Template("STATUS#{status}")``)."""

    __slots__ = ("template",)

    def __init__(self, template: str | KeyTemplate) -> None:
        self.template: str | KeyTemplate = template

    def __repr__(self) -> str:
        return f"Template({self.template!r})"


class FromKey:
    """``Annotated`` marker: the field is read from the key, whose template has it.

    ``FromKey()`` is ``field(from_key=True)``, and ``FromKey("if_missing")`` is ``field(from_key="if_missing")``
    (see :func:`field`).
    """

    __slots__ = ("mode",)

    def __init__(self, mode: Literal[True, "if_missing"] = True) -> None:
        self.mode: Literal[True, "if_missing"] = mode

    def __repr__(self) -> str:
        return "FromKey()" if self.mode is True else f"FromKey({self.mode!r})"


class CreatedAt:
    """``Annotated`` marker: set when the item is first written (``format`` as in :func:`created_at`)."""

    __slots__ = ("format",)

    def __init__(self, format: DateTimeFormat | None = None) -> None:
        self.format = format


class UpdatedAt:
    """``Annotated`` marker: set on every write (``format`` as in :func:`created_at`)."""

    __slots__ = ("format",)

    def __init__(self, format: DateTimeFormat | None = None) -> None:
        self.format = format


class Version:
    """``Annotated`` marker: optimistic locking version, a random token (``str | None``)."""

    __slots__ = ()


class TTL:
    """``Annotated`` marker: the Time to Live attribute (epoch seconds)."""

    __slots__ = ()
