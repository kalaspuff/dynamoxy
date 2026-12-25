"""Native models: :class:`Model` (items of a table) and :class:`Document` (nested maps).

::

    from datetime import datetime

    import dynamoxy


    class Address(dynamoxy.Document):
        street: dynamoxy.Attr[str]
        city: dynamoxy.Attr[str]


    class User(dynamoxy.Model, table="users"):
        user_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
        email: dynamoxy.Attr[str] = dynamoxy.field(unique=True)
        name: dynamoxy.Attr[str]
        address: dynamoxy.Attr[Address | None] = dynamoxy.field(default=None)
        created_at: dynamoxy.Attr[datetime] = dynamoxy.created_at()

        by_email = dynamoxy.GlobalIndex(partition_key=email)

        @dynamoxy.validator
        def check_name(self) -> None:
            if self.name.strip() != self.name:
                raise ValueError("name must not start or end with spaces")

Models validate on construction and on assignment. Persistence goes through a
:class:`dynamoxy.Repository` (``client.model(User)``); model classes hold no client, so
several clients can use the same models. ``Model.create(client, ...)``,
``Model.get(client, ...)`` and ``Model.query(client, ...)`` create and read items, and an
instance that a repository read or wrote remembers that repository and can persist itself
through it::

    user = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
    same = await User.get(client, User.user_id.eq("u1"))
    found = await User.query(client, User.email.eq("ada@example.com"), index=User.by_email).first()
    user.name = "Ada Lovelace"
    await user.save()  # users.save(user), where users = client.model(User)
    await user.increment(User.visits)  # users.update(user, User.visits.increment())
    await user.delete()  # users.delete(user)

The client is optional: without one, model calls use the innermost ``dynamoxy.use(client)``
scope of the current context, else the process-wide ``dynamoxy.set_default_client(client)``::

    with dynamoxy.use(client):
        user = await User.get(User.user_id.eq("u1"))
"""

from __future__ import annotations

import copy as _copy
import dataclasses
import enum
import sys
import types
from collections.abc import Hashable
from collections.abc import Set as AbstractSet
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Never, Self, dataclass_transform, overload

from dynamoxy._declarations import check_native_markers
from dynamoxy._utils import MISSING, negated
from dynamoxy.attributes import (
    Attr,
    FieldPath,
    created_at,
    field,
    partition_key,
    sort_key,
    ttl,
    updated_at,
    version,
)
from dynamoxy.client import Client
from dynamoxy.client import _current as _current_client
from dynamoxy.errors import FieldError, ValidationError, validation_error
from dynamoxy.expressions import Arithmetic, Condition, IfNotExists, KeyValue, ListAppend, Path, UpdateAction, Value
from dynamoxy.schema import (
    _SHARED_DEFAULTS,
    LIBRARY_BASES,
    FieldValue,
    ModelOptions,
    ModelSchema,
    ModelState,
    SortKeyPrefix,
    _IndexDeclaration,
    check_keys,
    collect_hooks,
    make_field,
    register_model,
    resolve_annotations,
    resolve_options,
    schema_of,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping
    from datetime import timedelta

    from dynamoxy.codecs import Codec, DateTimeFormat
    from dynamoxy.query import DecodeErrorHandler, Query, Scan
    from dynamoxy.repository import Repository
    from dynamoxy.schema import GlobalIndex, LocalIndex

__all__ = [
    "Document",
    "Model",
    "after_delete",
    "after_load",
    "after_save",
    "after_update",
    "before_delete",
    "before_save",
    "before_update",
    "validator",
]

_STATE = "__dynamoxy_state__"


def _mark[F: Callable[..., Any]](function: F, mark: str) -> F:
    marks = getattr(function, "__dynamoxy_hooks__", ())
    function.__dynamoxy_hooks__ = (*marks, mark)  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
    return function


def validator[F: Callable[..., Any]](function: F) -> F:
    """Marks a method as a model validator: ``def check(self) -> None`` raising ``ValueError``.

    Validators run after field validation, on construction (not of a ``PydanticModel``: use pydantic's
    ``model_validator`` there) and before every write of the whole item (not an ``update()``).
    """
    return _mark(function, "validator")


def before_save[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs before the instance is written.

    It runs for put, create, save (also ``instance.save()``), batch puts and transactions, may
    change the instance, and aborts the write by raising. Updates run :func:`before_update`
    hooks instead.
    """
    return _mark(function, "before_save")


def after_save[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs after the instance was written (see :func:`before_save`).

    A dynamoxy error it raises reaches the caller as :class:`~dynamoxy.AfterHookError`, which says
    that the write was applied; other exceptions pass through as they are.
    """
    return _mark(function, "after_save")


def before_update[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs before an update of the instance.

    It runs for ``update()`` of an instance (in repositories and transactions) and for the
    instance's own ``update()``, ``add()``, ``increment()`` and ``decrement()``, and aborts the
    update by raising. The update writes its actions only: changes the hook makes to the
    instance are not stored. Updates by key have no instance and run no hooks.
    """
    return _mark(function, "before_update")


def after_update[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs after an update, on the refreshed instance.

    Its errors reach the caller as those of :func:`after_save` do.
    """
    return _mark(function, "after_update")


def before_delete[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs before the instance is deleted; raising aborts."""
    return _mark(function, "before_delete")


def after_delete[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync or async) that runs after the instance was deleted.

    Its errors reach the caller as those of :func:`after_save` do.
    """
    return _mark(function, "after_delete")


def after_load[F: Callable[..., Any]](function: F) -> F:
    """Marks a method (sync) that runs after an instance was read from DynamoDB.

    Useful to migrate old data shapes in memory.
    """
    return _mark(function, "after_load")


class NativeAdapter:
    """Reads and creates instances of native models."""

    #: Field values live in the instance ``__dict__`` (``get`` is ``__dict__.get``).
    dict_backed = True
    #: Native models have none (pydantic's: :attr:`PydanticAdapter.gives_private`).
    gives_private = False

    def __init__(self, model: type[Document]) -> None:
        self.model = model

    def get(self, instance: Any, name: str) -> Any:
        return instance.__dict__.get(name)

    def set(self, instance: Any, name: str, value: Any) -> None:
        instance.__dict__[name] = value

    def create(self, values: dict[str, Any]) -> Any:
        return self.model(**values)

    def load(self, values: dict[str, Any]) -> Any:
        instance = object.__new__(self.model)
        instance.__dict__.update(values)
        return instance

    def duplicate(self, instance: Any) -> Any:
        """A shallow copy with a state of its own, whatever ``__copy__()`` its class has."""
        return Model.__copy__(instance)

    def assign(self, instance: Any, source: Any, names: Iterable[str]) -> None:
        """Sets the fields ``names`` of ``instance`` to those of ``source`` (without validation)."""
        values = source.__dict__
        instance.__dict__.update({name: values.get(name) for name in names})

    def load_stored(self, values: dict[str, Any], stored: dict[str, Any], repository: Repository[Any] | None) -> Any:
        """``load``, recording ``stored`` as the instance's stored item read by ``repository``."""
        instance = object.__new__(self.model)
        values[_STATE] = ModelState(stored, repository)
        instance.__dict__.update(values)
        return instance

    def load_into(
        self, instance: Any, values: dict[str, Any], stored: dict[str, Any], repository: Repository[Any] | None
    ) -> None:
        """Sets the fields of ``instance`` to decoded ``values`` (every field), with ``stored`` as its stored item."""
        attributes = instance.__dict__
        attributes.update(values)
        state = attributes.get(_STATE)
        if state is None:
            attributes[_STATE] = ModelState(stored, repository)
        else:
            state.stored = stored
            state.reads = object()
            state.repository = repository
            state.partial = None
            state.caught_up()

    def load_partial(self, values: dict[str, Any], state: ModelState, unset: list[str]) -> Any:
        """An instance of the fields a projection read (``values``), with ``state`` as its state.

        ``unset`` names fields left out of ``values`` on purpose (they stay unset here anyway).
        """
        del unset
        instance = object.__new__(self.model)
        values[_STATE] = state
        instance.__dict__.update(values)
        return instance

    def state(self, instance: Any) -> ModelState | None:
        state = instance.__dict__.get(_STATE)
        if state is None:
            state = ModelState()
            instance.__dict__[_STATE] = state
        return state


@dataclass_transform(
    kw_only_default=True,
    # Functions only: with a class among them, type checkers may treat index declarations
    # (``by_email = GlobalIndex(...)``) as fields.
    field_specifiers=(field, partition_key, sort_key, created_at, updated_at, version, ttl),
)
class Document:
    """A structured value stored as a map (``M``): nested in models, never a table item itself.

    Fields are declared exactly like :class:`Model` fields. The ``datetime_format`` class keyword
    works as on :class:`Model`; a document does not take it from the model it is nested in.
    """

    __dynamoxy_fields__: ClassVar[dict[str, FieldPath[Any]]] = {}
    __dynamoxy_options__: ClassVar[ModelOptions] = ModelOptions(abstract=True)

    def __init_subclass__(cls, *, datetime_format: DateTimeFormat | None = None, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if datetime_format is not None:
            cls.__dynamoxy_options__ = dataclasses.replace(cls.__dynamoxy_options__, datetime_format=datetime_format)
        cls._collect_fields()

    @classmethod
    def _collect_fields(cls) -> None:
        fields: dict[str, FieldPath[Any]] = {}
        for base in reversed(cls.__mro__[1:]):
            fields.update(base.__dict__.get("__dynamoxy_fields__", {}))
        for name, annotation in own_annotations(cls).items():
            if name.startswith("_") or _is_class_var(annotation):
                continue
            if name in _reserved_names(cls):
                raise TypeError(
                    f"{cls.__name__}.{name}: the name is part of the model API ({name}); name the field "
                    f"differently and keep the stored name with attribute_name={name!r}"
                )
            value = cls.__dict__.get(name, MISSING)
            if isinstance(value, FieldPath):
                attribute = value
            else:
                # `name: Attr[int]` without a specifier, or a plain default value.
                attribute = Attr(**({} if value is MISSING else {"default": value}))
                setattr(cls, name, attribute)
                attribute.__set_name__(cls, name)
            fields[name] = attribute
        for name, attribute in list(fields.items()):
            if name not in cls.__dict__:
                # An inherited field gets a path of this class: a path encodes values with the schema
                # of its class, and a subclass may store them differently (datetime_format).
                inherited = type(attribute)(**attribute._options)
                setattr(cls, name, inherited)
                inherited.__set_name__(cls, name)
                fields[name] = inherited
        cls.__dynamoxy_fields__ = fields

    @classmethod
    def __dynamoxy_build_schema__(cls) -> ModelSchema:
        hints = resolve_annotations(cls)
        options = cls.__dynamoxy_options__
        specs = []
        for name, attribute in cls.__dynamoxy_fields__.items():
            annotation = _unwrap_attr(hints.get(name, Any))
            check_native_markers(annotation, f"{cls.__name__}.{name}")
            specs.append(
                make_field(
                    cls,
                    name,
                    annotation,
                    options=attribute._options,
                    path=attribute,
                    datetime_format=options.datetime_format,
                )
            )
        validators, hooks = collect_hooks(cls)
        declarations = [value for value in _class_values(cls) if isinstance(value, _IndexDeclaration)]
        return ModelSchema(
            cls,
            options=options,
            fields=specs,
            index_declarations=declarations,
            adapter=NativeAdapter(cls),
            validators=validators,
            hooks=hooks,
        )

    def __init__(self, *positional: Any, **values: Any) -> None:
        schema = schema_of(type(self))
        if positional:
            # Python's own message names Document.__init__ and the count only.
            fields = ", ".join(
                f"{name}=..." for name in [name for name in schema.fields if name in schema._settable][:3]
            )
            raise TypeError(
                f"{type(self).__name__}() takes its fields as keyword arguments ({fields}), "
                f"not {len(positional)} positional argument{'s' if len(positional) > 1 else ''}"
            )
        errors: list[FieldError] = []
        settable = schema._settable
        for name in values:
            if name not in settable:
                if name not in schema.fields:
                    raise TypeError(f"{type(self).__name__}() got an unexpected keyword argument {name!r}")
                raise TypeError(f"{type(self).__name__}.{name} is set automatically; do not pass it to the constructor")
        stored = self.__dict__
        for name, settable_in_init, spec, check in schema._init_plan:
            if name in values:
                value = values[name]
            elif not settable_in_init:
                stored[name] = None
                continue
            elif spec.default_factory_takes_data:
                if errors:
                    continue  # the values before it are incomplete, and the constructor raises anyway
                try:
                    value = spec.initial(stored)  # the values of the fields before it, validated
                except ValueError as error:
                    errors.append(FieldError(name, str(error)))
                    continue
            else:
                value = spec.initial()
                if value is MISSING:
                    errors.append(FieldError(name, "is required"))
                    continue
            try:
                stored[name] = spec.validate(value) if value is None else check(value)
            except ValueError as error:
                errors.append(FieldError(name, str(error), value))
        if errors:
            raise validation_error(
                f"{type(self).__name__} is invalid: " + "; ".join(str(problem) for problem in errors), errors
            )
        for check in schema.validators:
            try:
                check(self)
            except ValueError as error:
                raise validation_error(
                    f"{type(self).__name__} is invalid: {error}", [FieldError("__model__", str(error))]
                ) from None

    def __repr__(self) -> str:
        schema = schema_of(type(self))
        parts = ", ".join(
            f"{spec.name}={self.__dict__.get(spec.name)!r}" for spec in schema.fields.values() if spec.repr
        )
        return f"{type(self).__name__}({parts})"

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        schema = schema_of(type(self))
        return all(self.__dict__.get(name) == other.__dict__.get(name) for name in schema.fields)

    __hash__: ClassVar[None] = None  # type: ignore[assignment]  # models are mutable

    def to_dict(self) -> dict[str, Any]:
        """The field values by Python name (nested documents become dicts too)."""
        result: dict[str, Any] = {}
        for name in schema_of(type(self)).fields:
            value = self.__dict__.get(name)
            result[name] = _plain(value)
        return result

    def to_item(self) -> dict[str, Any]:
        """The stored form (attribute names, encoded values, derived keys, type attribute)."""
        return schema_of(type(self)).encode(self)

    @classmethod
    def from_item(cls, item: Mapping[str, Any]) -> Self:
        """An instance from a stored item (the inverse of :meth:`to_item`).

        The instance is not bound to a repository: ``client.model(User).from_item(item)`` returns
        one that is (and runs ``after_load`` hooks).

        Raises:
            ItemDecodeError: The item does not fit the model, is a guard item of a unique value, or
                is another model's (its type attribute names another model of the table).
        """
        schema = schema_of(cls)
        schema.check_stored(item, read_with="{model}.from_item()")
        return schema.decode(item)

    def validate(self) -> None:
        """Validates every field and the model validators.

        Raises:
            ValidationError: With ``.errors`` listing every problem.
        """
        schema_of(type(self)).validate(self)

    def copy(self, **changes: Any) -> Self:
        """A new, unsaved instance with the same values and some fields changed (validated).

        Automatic fields (``created_at``, ``updated_at``, ``version``) start empty, as in a
        constructed instance, so saving the copy behaves like saving a new instance: a versioned
        copy gets a version of its own, and its ``save()`` fails if the key exists. Pass them in
        ``changes`` to keep them (``item.copy(created_at=item.created_at)``). ``copy.copy()`` and
        ``copy.deepcopy()`` make exact duplicates instead.

        Raises:
            TypeError: ``changes`` names something that is not a field.
            ValueError: The instance holds only the fields a projection read.
            ValidationError: A changed value is invalid.
        """
        schema = schema_of(type(self))
        unknown = [name for name in changes if name not in schema.fields]
        if unknown:
            raise TypeError(f"{type(self).__name__}.copy() got unexpected field(s) {', '.join(map(repr, unknown))}")
        state = self.__dict__.get(_STATE)
        if state is not None and state.partial:
            raise ValueError(
                f"{type(self).__name__}.copy(): this instance holds only the fields a projection read "
                "(project(..., as_model=True)), so a copy would hold made-up values of the others: refresh() it "
                "first"
            )
        clone = object.__new__(type(self))
        memo: dict[int, Any] = {id(self): clone}
        clone.__dict__.update({name: _deep(value, memo) for name, value in self.__dict__.items() if name != _STATE})
        for name in schema._automatic:
            clone.__dict__[name] = None
        for name, value in changes.items():
            setattr(clone, name, value)
        return clone

    def __copy__(self) -> Self:
        # A shallow duplicate with a persistence state of its own: writing one of them must not
        # change what the other knows about its stored item.
        clone = object.__new__(type(self))
        clone.__dict__.update(self.__dict__)
        state = self.__dict__.get(_STATE)
        if state is not None:
            clone.__dict__[_STATE] = _copy.copy(state)
        return clone

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        # Values that never change (strings, numbers, datetimes, enum members, ...) are shared, as
        # deepcopy() would return them anyway, without its machinery for each one.
        clone = object.__new__(type(self))
        memo[id(self)] = clone
        clone.__dict__.update({name: _deep(value, memo) for name, value in self.__dict__.items()})
        return clone

    def __replace__(self, **changes: Any) -> Self:
        """``copy.replace(item, **changes)``: a duplicate of the instance with some fields changed.

        Like ``copy.copy(item)``, the duplicate is shallow (lists, sets, maps and documents are
        shared with the instance) and keeps what the instance knows about its stored item and the
        repository it is bound to: ``save()`` of a duplicate of a loaded instance replaces the item
        it mirrors (checking its version), as ``dataclasses.replace()`` code that saves the result
        expects. The result is validated as constructing it would be: each change like an
        assignment, then the model validators, which see every change at once. :meth:`copy` makes
        a new, unsaved instance instead, for writing a new item.

        Example::

            paid = copy.replace(order, status="paid")  # Python 3.13+; order.__replace__(...) before
            await paid.save()

        Raises:
            TypeError: ``changes`` names something that is not a field, or a derived (templated)
                field.
            ValueError: The instance holds only the fields a projection read
                (``project(..., as_model=True)``), which validating the result would need.
            ValidationError: Changed values are invalid (``.errors`` lists every problem), or a
                model validator refuses the result.
        """
        _refuse_partial_copy(self)
        clone = _copy.copy(self)
        clone.__dict__.update(_replacements(self, changes))
        for check in schema_of(type(self)).validators:
            try:
                check(clone)
            except ValueError as error:
                raise validation_error(
                    f"{type(self).__name__} is invalid: {error}", [FieldError("__model__", str(error))]
                ) from None
        return clone


def _deep(value: Any, memo: dict[int, Any]) -> Any:
    """``copy.deepcopy(value, memo)``, returning values of classes that never change as they are."""
    if value.__class__ in _SHARED_DEFAULTS or isinstance(value, enum.Enum):
        return value
    return _copy.deepcopy(value, memo)


def state_of(instance: Any) -> ModelState | None:
    """The persistence state of a native instance (in its ``__dict__``) or a pydantic one (in a slot), if it has any."""
    try:
        return object.__getattribute__(instance, _STATE)  # not getattr(): pydantic would look at extra values
    except AttributeError:
        return None


def _refuse_partial_copy(instance: Any) -> None:
    """Refuses ``copy.replace()`` of an instance that holds only the fields a projection read.

    Its model validators (pydantic's validation too) would need the fields it did not read.

    Raises:
        ValueError: The instance is partial.
    """
    state = state_of(instance)
    if state is not None and state.partial:
        raise ValueError(
            f"copy.replace() of a {type(instance).__name__}: this instance holds only the fields a projection read "
            "(project(..., as_model=True)), and validating a changed instance needs the others: refresh() it "
            "first, or assign the fields (or update() it) instead"
        )


def _replacements(instance: Any, changes: Mapping[str, Any]) -> dict[str, Any]:
    """The validated values of ``changes``, for ``copy.replace(instance, **changes)`` (by Python name).

    Raises:
        TypeError: A change names something that is not a field, or a derived field.
        ValidationError: Values are invalid (every problem is listed).
    """
    model = type(instance)
    schema = schema_of(model)
    unknown = [name for name in changes if name not in schema.fields]
    if unknown:
        raise TypeError(f"copy.replace() of a {model.__name__} got unexpected field(s) {', '.join(map(repr, unknown))}")
    checked: dict[str, Any] = {}
    errors: list[FieldError] = []
    for name, value in changes.items():
        spec = schema.fields[name]
        if spec.template is not None:
            raise TypeError(
                f"copy.replace() of a {model.__name__}: {name} is derived from {spec.template.template!r}; "
                "change the fields it uses instead"
            )
        try:
            checked[name] = spec.validate(value)
        except ValueError as error:
            errors.append(FieldError(name, str(error), value))
    if errors:
        raise validation_error(f"{model.__name__} is invalid: " + "; ".join(str(problem) for problem in errors), errors)
    return checked


def own_annotations(cls: type[Any]) -> dict[str, Any]:
    """The annotations a class itself declares, without evaluating them.

    Python 3.14 evaluates annotations lazily (PEP 649); forward references must not fail here.
    """
    if sys.version_info >= (3, 14):
        import annotationlib

        return dict(annotationlib.get_annotations(cls, format=annotationlib.Format.FORWARDREF))
    import inspect

    return dict(inspect.get_annotations(cls))


def _is_class_var(annotation: Any) -> bool:
    import typing

    if isinstance(annotation, str):
        return annotation.replace("typing.", "").startswith("ClassVar")
    forward = getattr(annotation, "__forward_arg__", None)
    if isinstance(forward, str):
        return forward.replace("typing.", "").startswith("ClassVar")
    return annotation is typing.ClassVar or typing.get_origin(annotation) is typing.ClassVar


def _plain(value: Any) -> Any:
    if isinstance(value, Document):
        return value.to_dict()
    if isinstance(value, list):
        return [_plain(element) for element in value]
    if type(value) is tuple:
        return tuple(_plain(element) for element in value)
    if isinstance(value, dict):
        return {key: _plain(element) for key, element in value.items()}
    return value


def _unwrap_attr(annotation: Any) -> Any:
    """``Attr[X]`` / ``FieldPath[X]`` → ``X`` (other annotations unchanged)."""
    import typing

    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        base, *metadata = typing.get_args(annotation)
        return typing.Annotated[_unwrap_attr(base), *metadata]  # pyrefly: ignore[invalid-annotation]
    if isinstance(origin, type) and issubclass(origin, FieldPath):
        return typing.get_args(annotation)[0]  # Attr[T, Owner]: the owner is for type checkers
    if typing.get_origin(annotation) is typing.ClassVar:
        return annotation
    return annotation


def _class_values(cls: type[Any]) -> list[Any]:
    values: dict[str, Any] = {}
    for klass in reversed(cls.__mro__):
        values.update(vars(klass).copy())  # at once: another thread may store the schema meanwhile
    return list(values.values())


#: Paths of sets and lists of ``E`` (for the overloads of ``add``).
#: ``O`` is the model the path belongs to (``Self`` in the methods of instances).
type _SetPath[E, O] = Path[set[E], O] | Path[frozenset[E], O] | Path[set[E] | None, O] | Path[frozenset[E] | None, O]
type _ListPath[E, O] = (
    Path[list[E], O] | Path[tuple[E, ...], O] | Path[list[E] | None, O] | Path[tuple[E, ...] | None, O]
)
type _Condition[O] = Condition[O] | None


async def _create_from_values(model: Any, /, *args: Any, **kwargs: Any) -> Any:
    """Builds an instance from field values and writes it as a new item.

    ``await User.create(client, user_id="u1", name="Ada")`` is
    ``await client.model(User).create(User(user_id="u1", name="Ada"))``: the values are
    validated like constructor arguments, the write fails if the key exists, and the
    instance returned is stored and bound to ``client.model(User)``, so its ``save()``,
    ``update()``, ``delete()``, ... work. ``before_save`` and ``after_save`` hooks run.
    An instance built already is written with ``await instance.create(client)``.

    The client comes first and positionally, so a field may be named ``client``. Without one,
    ``await User.create(user_id="u1", name="Ada")`` uses the current client
    (:func:`dynamoxy.use`, else :func:`dynamoxy.set_default_client`).

    Example::

        ada = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
        await ada.increment(User.visits)

    Raises:
        ItemAlreadyExistsError: An item with the same key exists.
        UniqueConstraintError: A unique value is taken.
        ValidationError: A value is invalid (pydantic's for ``PydanticModel``), before any I/O.
        TypeError: Before any I/O: a value is positional or not a settable field, or the model
            is not stored in a table.
        RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
    """
    if not args:
        repository = _default_model(model, "create")
    elif isinstance(args[0], Client):
        repository = args[0].model(model)
        args = args[1:]
    else:  # field values are keywords: a first positional argument can only be the client
        raise TypeError(
            f"{model.__name__}.create() takes a dynamoxy.Client first, got {type(args[0]).__name__}: "
            + _usage(model, "create")
        )
    if args:
        raise TypeError(
            f"{model.__name__}.create() takes field values as keyword arguments, got {len(args)} positional: "
            + _usage(model, "create")
        )
    return await repository.create(model(**kwargs))


async def _create_instance(instance: Any, client: Any = MISSING, /) -> Any:
    """Writes this instance as a new item (``client.model(type(instance)).create(instance)``).

    ``await User(user_id="u1", name="Ada").create(client)`` is ``await User.create(client,
    user_id="u1", name="Ada")`` for an instance built already: the write fails if the key
    exists, the instance gets its automatic fields (versions, timestamps) and is bound to
    ``client.model(User)``, so its ``save()``, ``update()``, ``delete()``, ... work.
    ``before_save`` and ``after_save`` hooks run. It returns the instance itself.

    Example::

        ada = User(user_id="u1", email="ada@example.com", name="Ada")
        await ada.create(client)
        await ada.increment(User.visits)

    Without a client, ``await ada.create()`` uses the current client (:func:`dynamoxy.use`,
    else :func:`dynamoxy.set_default_client`).

    Raises:
        ItemAlreadyExistsError: An item with the same key exists.
        UniqueConstraintError: A unique value is taken.
        ValidationError: The instance is invalid, before any I/O.
        TypeError: ``client`` is not a ``dynamoxy.Client``, or the model is not stored in a
            table, before any I/O.
        RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
    """
    model = type(instance)
    if client is MISSING:
        return await _default_model(model, "create").create(instance)
    if not isinstance(client, Client):
        raise TypeError(
            f"{model.__name__}.create() of an instance takes a dynamoxy.Client, got {type(client).__name__}: "
            "`await instance.create(client)`"
        )
    return await client.model(model).create(instance)


class _CreateMethod:
    """``create`` of models: ``Model.create(client, **fields)`` on the class, ``instance.create(client)``.

    Type checkers see the overloads in ``_Persistence`` instead (they type the class form with
    the model's constructor, which a descriptor's ``__get__`` cannot do for mypy).
    """

    __slots__ = ()

    def __get__(self, instance: Any, owner: Any = None, /) -> Any:
        if instance is None:
            return types.MethodType(_create_from_values, owner)
        return types.MethodType(_create_instance, instance)


class _Persistence:
    """Persistence methods of models (:class:`Model` and ``PydanticModel``).

    ``Model.create(client, ...)``, ``instance.create(client)``, ``Model.get(client, ...)``,
    ``Model.get_or_raise(client, ...)``, ``Model.exists(client, ...)``,
    ``Model.batch_get(client, keys)``, ``Model.query(client, ...)`` and ``Model.scan(client)`` go
    through ``client.model(Model)``.
    The client is optional: without one they use the current client, the innermost
    :func:`dynamoxy.use` scope's, else the process-wide :func:`dynamoxy.set_default_client`, and
    raise ``RuntimeError`` before any I/O when there is none.
    An instance remembers the repository that last read or wrote it, next to the stored copy;
    the instance methods call that repository's public methods (``save``,
    ``update``, ``delete``, ``refresh``), so they behave exactly like them (validation, hooks,
    versions, unique guards, automatic and derived fields) and go through the overrides of
    repository subclasses. Instances no repository read or wrote (new ones, ``copy()``,
    unpickled ones) are not bound: their methods go through ``client.model(Model)`` of the
    current client, which binds them, and raise ``RuntimeError`` before any I/O when there is
    none.
    """

    __slots__ = ()

    if TYPE_CHECKING:
        # `cls` is typed as the constructor, so type checkers check the field values of
        # `Model.create(client, ...)` and `Model.create(...)` like those of `Model(...)`: names,
        # types and required fields. The last two forms are `instance.create(client)` and
        # `instance.create()`, which take no values.
        @overload
        @classmethod
        async def create[**P, M](cls: Callable[P, M], client: Client, /, *args: P.args, **kwargs: P.kwargs) -> M: ...
        @overload
        @classmethod
        async def create[**P, M](cls: Callable[P, M], /, *args: P.args, **kwargs: P.kwargs) -> M: ...
        @overload
        @classmethod
        async def create[M](cls: type[M], client: Client, /) -> M: ...
        @overload
        @classmethod
        async def create[M](cls: type[M], /) -> M: ...
        @classmethod
        async def create(cls, /, *args: Any, **kwargs: Any) -> Any:
            """``Model.create([client], **fields)`` or ``instance.create([client])``: writes a new item."""
    else:
        create = _CreateMethod()

    @overload
    @classmethod
    async def get(cls, client: Client, key: Mapping[str, Any], /, *, consistent: bool = False) -> Self | None: ...
    @overload
    @classmethod
    async def get(cls, client: Client, /, *key: KeyValue[Self], consistent: bool = False) -> Self | None: ...
    @overload
    @classmethod
    async def get(cls, key: Mapping[str, Any], /, *, consistent: bool = False) -> Self | None: ...
    @overload
    @classmethod
    async def get(cls, /, *key: KeyValue[Self], consistent: bool = False) -> Self | None: ...
    @classmethod
    async def get(cls, /, *key: Any, consistent: bool = False, **key_values: Any) -> Self | None:
        """The item with this key, or ``None`` (``client.model(Model).get``).

        The key is given as for ``Repository.get``: a value for each key field, or for each field
        their templates use (``User.user_id.eq("u1")``), or one stored key (``{"user_id": "Ada"}``,
        used as it is).
        ``consistent=True`` reads with strong consistency. The instance returned is bound to
        ``client.model(Model)``, so its
        ``save()``, ``update()``, ``delete()``, ... work.

        The client is optional: a first positional argument that is a ``dynamoxy.Client`` is
        the client (a key value never is one); without it, the current client is used
        (:func:`dynamoxy.use`, else :func:`dynamoxy.set_default_client`).

        Example::

            user = await User.get(client, User.user_id.eq("u1"))
            order = await Order.get(client, Order.customer_id.eq("c1"), Order.order_id.eq("o1"), consistent=True)
            with dynamoxy.use(client):
                user = await User.get(User.user_id.eq("u1"))

        Raises:
            ValueError: The key arguments are incomplete or unexpected, before any I/O.
            ValidationError: A key value its field refuses, or ``None``, before any I/O.
            TypeError: The model is not stored in a table, before any I/O.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        if key and isinstance(key[0], Client):
            return await key[0].model(cls).get(*key[1:], consistent=consistent, **key_values)
        return await _default_model(cls, "get").get(*key, consistent=consistent, **key_values)

    @overload
    @classmethod
    async def get_or_raise(cls, client: Client, key: Mapping[str, Any], /, *, consistent: bool = False) -> Self: ...
    @overload
    @classmethod
    async def get_or_raise(cls, client: Client, /, *key: KeyValue[Self], consistent: bool = False) -> Self: ...
    @overload
    @classmethod
    async def get_or_raise(cls, key: Mapping[str, Any], /, *, consistent: bool = False) -> Self: ...
    @overload
    @classmethod
    async def get_or_raise(cls, /, *key: KeyValue[Self], consistent: bool = False) -> Self: ...
    @classmethod
    async def get_or_raise(cls, /, *key: Any, consistent: bool = False, **key_values: Any) -> Self:
        """The item with this key (``client.model(Model).get_or_raise``), given and read as for :meth:`get`.

        Example::

            user = await User.get_or_raise(client, User.user_id.eq("u1"))
            with dynamoxy.use(client):
                user = await User.get_or_raise(User.user_id.eq("u1"))

        Raises:
            ItemNotFoundError: No item of this model has this key.
            ValueError: The key arguments are incomplete or unexpected, before any I/O.
            ValidationError: A key value its field refuses, or ``None``, before any I/O.
            TypeError: The model is not stored in a table, before any I/O.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        if key and isinstance(key[0], Client):
            return await key[0].model(cls).get_or_raise(*key[1:], consistent=consistent, **key_values)
        return await _default_model(cls, "get_or_raise").get_or_raise(*key, consistent=consistent, **key_values)

    @overload
    @classmethod
    async def exists(cls, client: Client, key: Mapping[str, Any], /, *, consistent: bool = False) -> bool: ...
    @overload
    @classmethod
    async def exists(cls, client: Client, /, *key: KeyValue[Self], consistent: bool = False) -> bool: ...
    @overload
    @classmethod
    async def exists(cls, key: Mapping[str, Any], /, *, consistent: bool = False) -> bool: ...
    @overload
    @classmethod
    async def exists(cls, /, *key: KeyValue[Self], consistent: bool = False) -> bool: ...
    @classmethod
    async def exists(cls, /, *key: Any, consistent: bool = False, **key_values: Any) -> bool:
        """Whether an item of this model has this key (``client.model(Model).exists``), given as for :meth:`get`.

        Example::

            taken = await User.exists(client, User.user_id.eq("u1"))
            with dynamoxy.use(client):
                taken = await User.exists(User.user_id.eq("u1"))

        Raises:
            ValueError: The key arguments are incomplete or unexpected, before any I/O.
            ValidationError: A key value its field refuses, or ``None``, before any I/O.
            TypeError: The model is not stored in a table, before any I/O.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        if key and isinstance(key[0], Client):
            return await key[0].model(cls).exists(*key[1:], consistent=consistent, **key_values)
        return await _default_model(cls, "exists").exists(*key, consistent=consistent, **key_values)

    @overload
    @classmethod
    async def batch_get(
        cls,
        client: Client,
        keys: Iterable[KeyValue[Self] | tuple[KeyValue[Self], ...] | Mapping[str, Any]],
        /,
        *,
        consistent: bool = False,
        on_decode_error: DecodeErrorHandler | None = None,
    ) -> list[Self]: ...
    @overload
    @classmethod
    async def batch_get(
        cls,
        keys: Iterable[KeyValue[Self] | tuple[KeyValue[Self], ...] | Mapping[str, Any]],
        /,
        *,
        consistent: bool = False,
        on_decode_error: DecodeErrorHandler | None = None,
    ) -> list[Self]: ...
    @classmethod
    async def batch_get(
        cls,
        client: Any,
        keys: Any = MISSING,
        /,
        *,
        consistent: bool = False,
        on_decode_error: DecodeErrorHandler | None = None,
    ) -> list[Self]:
        """Reads many items by key (``client.model(Model).batch_get``): missing keys are skipped.

        The instances come in the order of ``keys``, which are given as for
        ``Repository.batch_get``: values of the key field (``User.user_id.eq("u1")``), tuples of
        them for keys of several fields, or stored keys (``User.key(...)``).

        Example::

            users = await User.batch_get(client, [User.user_id.eq(user_id) for user_id in ("u1", "u2")])
            with dynamoxy.use(client):
                orders = await Order.batch_get([(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))])

        ``on_decode_error`` is given the stored items that do not decode, instead of raising the
        first one's ``ItemDecodeError`` (``Repository.batch_get``).

        Raises:
            ItemDecodeError: A stored item does not decode, and there is no ``on_decode_error``.
            ValidationError: A key value its field refuses, or ``None``, before any I/O.
            TypeError: ``client`` is not a ``dynamoxy.Client``, the keys are missing, or the model
                is not stored in a table, before any I/O.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        if keys is MISSING:
            client, keys = MISSING, client
            if isinstance(keys, Client):
                raise TypeError(
                    f"{cls.__name__}.batch_get() takes the keys after the client: " + _usage(cls, "batch_get")
                )
        return await _model_on(cls, client, "batch_get").batch_get(
            keys, consistent=consistent, on_decode_error=on_decode_error
        )

    @overload
    @classmethod
    def query(
        cls,
        client: Client,
        /,
        *values: KeyValue[Self],
        index: str | GlobalIndex | LocalIndex | None = None,
        consistent: bool = False,
        key: Mapping[str, Any] | None = None,
    ) -> Query[Self]: ...
    @overload
    @classmethod
    def query(
        cls,
        /,
        *values: KeyValue[Self],
        index: str | GlobalIndex | LocalIndex | None = None,
        consistent: bool = False,
        key: Mapping[str, Any] | None = None,
    ) -> Query[Self]: ...
    @classmethod
    def query(
        cls,
        /,
        *values: Any,
        index: str | GlobalIndex | LocalIndex | None = None,
        consistent: bool = False,
        key: Mapping[str, Any] | Any = None,  # also the value of a key attribute stored as "key"
        **key_values: Any,
    ) -> Query[Self]:
        """Items of one partition of the table or of an index (``client.model(Model).query``).

        ``values`` give the partition (and sort) key as values of fields
        (``Order.customer_id.eq("c1")``); ``key`` gives them as stored, by attribute name, used as
        they are (see ``Repository.query``).

        It returns the immutable :class:`dynamoxy.Query` of ``Repository.query``, and reads
        nothing yet: refine it with ``where()``, ``filter()``, ``descending()``, ``limit()``, ...
        and read it with ``async for``, ``all()``, ``first()``, ``page()``, ... The instances it
        reads are bound to ``client.model(Model)``. Without a client, the current client is
        used (:func:`dynamoxy.use`, else :func:`dynamoxy.set_default_client`), when ``query``
        is called.

        Example::

            recent = await Order.query(client, Order.customer_id.eq("c1")).descending().limit(10).all()
            ada = await User.query(client, User.email.eq("ada@example.com"), index=User.by_email).first()
            with dynamoxy.use(client):
                recent = await Order.query(Order.customer_id.eq("c1")).descending().limit(10).all()

        Raises:
            ValueError: The index or the key arguments are unknown or incomplete.
            ValidationError: A key value its field refuses, or ``None``.
            TypeError: ``client`` is not a ``dynamoxy.Client``, or the model is not stored in a
                table.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        client: Any = MISSING
        if values and not isinstance(values[0], (KeyValue, Condition)):  # query() refuses a condition
            client, values = values[0], values[1:]
        repository = _model_on(cls, client, "query")
        return repository.query(*values, index=index, consistent=consistent, key=key, **key_values)

    @overload
    @classmethod
    def scan(
        cls, client: Client, /, *, index: str | GlobalIndex | LocalIndex | None = None, consistent: bool = False
    ) -> Scan[Self]: ...
    @overload
    @classmethod
    def scan(
        cls, /, *, index: str | GlobalIndex | LocalIndex | None = None, consistent: bool = False
    ) -> Scan[Self]: ...
    @classmethod
    def scan(
        cls, client: Any = MISSING, /, *, index: str | GlobalIndex | LocalIndex | None = None, consistent: bool = False
    ) -> Scan[Self]:
        """Every item of the model, in the table or an index (``client.model(Model).scan``).

        It returns the immutable :class:`dynamoxy.Scan` of ``Repository.scan``, and reads
        nothing yet: refine it with ``filter()``, ``segments(n)``, ``limit()``, ... and read it
        with ``async for``, ``all()``, ``first()``, ``page()``, ``count()``, ... The instances it
        reads are bound to ``client.model(Model)``. A scan reads the whole table (every model
        stored in it), so prefer ``query`` where a key is known. Without a client, the current
        client is used (:func:`dynamoxy.use`, else :func:`dynamoxy.set_default_client`), when
        ``scan`` is called.

        Example::

            rich = await Customer.scan(client).filter(dynamoxy.attr(Customer.credit) > 10).all()
            async for user in User.scan(client, index=User.by_email):
                ...

        Raises:
            ValueError: The index is unknown.
            ValidationError: ``consistent=True`` targets a global secondary index.
            TypeError: ``client`` is not a ``dynamoxy.Client``, or the model is not stored in a
                table.
            RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
        """
        return _model_on(cls, client, "scan").scan(index=index, consistent=consistent)

    async def save(self, *, condition: Condition[Self] | None = None) -> Self:
        """Writes the instance: creates the item, or replaces the stored one (``repository.save``).

        For models with a ``version()`` field, the write only succeeds if the stored item is
        still the one this instance was loaded with.

        Example::

            customer = await customers.get_or_raise(Customer.customer_id.eq("c1"))
            customer.name = "Ada"
            await customer.save()

        Raises:
            VersionConflictError: The stored version differs (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold.
            UniqueConstraintError: A unique value is taken.
            ValidationError: The instance is invalid.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        return await _repository_of(self, "save", "save").save(self, condition=condition)

    async def delete(self, *, condition: Condition[Self] | None = None, token: str | None = None) -> Self | None:
        """Deletes the item (``repository.delete``).

        The instance is no longer loaded afterwards, but stays bound to the repository. ``token``
        is an idempotency key of the application's, which makes a repeat of the delete with it
        succeed (``repository.delete``).

        Returns:
            The item as it was stored (a new instance), or ``None`` when nothing was stored (and
            always with ``token``).

        Raises:
            VersionConflictError: The item changed since it was loaded (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold.
            ValueError: The key of the instance changed since it was loaded.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        repository = _repository_of(self, "delete", "delete")
        if token is None:  # repositories that override delete() without token= keep working
            return await repository.delete(self, condition=condition)
        return await repository.delete(self, condition=condition, token=token)

    async def update(
        self,
        *actions: UpdateAction[Self],
        condition: Condition[Self] | None = None,
        upsert: bool = False,
        token: str | None = None,
    ) -> Self:
        """Applies update actions atomically and refreshes the instance (``repository.update``).

        What was assigned to other fields and not saved stays in the instance, for the next ``save()``.

        ``token`` is an idempotency key of the application's: the update with the same token again
        is not applied twice (``repository.update``).

        Example::

            await order.update(Order.status.set("paid"), Order.events.append_or_create(["paid"]))

        Raises:
            ItemNotFoundError: The item no longer exists (unless ``upsert``).
            VersionConflictError: The item changed since it was loaded (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold, or an action changes a part of a value that was
                changed in the instance and not saved (a ``VersionConflictError`` for versioned models).
            ValueError: An action targets a key, immutable or derived attribute, or the key of
                the instance changed since it was loaded (see ``update``).
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        repository = _repository_of(self, "update", "update")
        if token is None:  # repositories that override update() without token= keep working
            return await repository.update(self, *actions, condition=condition, upsert=upsert)
        return await repository.update(self, *actions, condition=condition, upsert=upsert, token=token)

    # Overloads let type checkers check the value against the attribute: elements for sets and
    # lists, numbers of the attribute's type otherwise. Nested paths (``Path[Any]``) accept any.

    @overload
    async def add[E](
        self, path: _SetPath[E, Self], value: E | AbstractSet[E], *, condition: _Condition[Self] = None
    ) -> Self: ...
    @overload
    async def add[E](self, path: _ListPath[E, Self], value: E, *, condition: _Condition[Self] = None) -> Self: ...
    @overload
    async def add(
        self, path: Path[int, Self] | Path[int | None, Self], value: int, *, condition: _Condition[Self] = None
    ) -> Self: ...
    @overload
    async def add(
        self, path: Path[float, Self] | Path[float | None, Self], value: float, *, condition: _Condition[Self] = None
    ) -> Self: ...
    @overload
    async def add(
        self,
        path: Path[Decimal, Self] | Path[Decimal | None, Self],
        value: Decimal | int,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    @overload
    async def add(
        self,
        path: Path[timedelta, Self] | Path[timedelta | None, Self],
        value: timedelta,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    async def add(self, path: Path[Any], value: Any, *, condition: Condition | None = None) -> Self:
        """Adds ``value`` atomically: to a number, as an element of a set, or at the end of a list.

        ``path`` is a field (``Player.score``) or a nested path (``Player.stats["wins"]``). Sets
        take one element or a set of elements; lists take one element and are created when
        missing; missing numbers count as 0. The value is validated with the field's type
        before any I/O. The instance is refreshed with the stored result.

        Example::

            await player.add(Player.badges, "first-win")
            await player.add(Player.history, "won")
            await player.add(Player.coins, Decimal("2.5"))

        Raises:
            TypeError: ``path`` holds neither numbers, sets nor lists, or is not a field of this model.
            ValueError: ``value`` is an empty set.
            ValidationError: ``value`` does not fit the attribute.
            VersionConflictError: The item changed since it was loaded (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        repository = _repository_of(self, "add", "update")
        return await repository.update(self, _add_action(self, path, value), condition=condition)

    @overload
    async def increment(
        self, path: Path[int, Self] | Path[int | None, Self], amount: int = 1, *, condition: _Condition[Self] = None
    ) -> Self: ...
    @overload
    async def increment(
        self,
        path: Path[float, Self] | Path[float | None, Self],
        amount: float = 1,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    @overload
    async def increment(
        self,
        path: Path[Decimal, Self] | Path[Decimal | None, Self],
        amount: Decimal | int = 1,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    @overload
    async def increment(
        self,
        path: Path[timedelta, Self] | Path[timedelta | None, Self],
        amount: timedelta,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    async def increment(
        self, path: Path[Any], amount: float | Decimal | timedelta = 1, *, condition: Condition | None = None
    ) -> Self:
        """Adds ``amount`` (default 1) to a number atomically; a missing number counts as 0.

        Works on fields (``Player.score``) and nested paths (``Player.stats["wins"]``). DynamoDB
        does the arithmetic, so constraints such as ``ge=0`` cannot be checked locally: guard
        the change with a condition (``condition=Player.score >= 1``) when they matter.

        Example::

            await page.increment(Page.views)
            await player.increment(Player.stats["wins"], 2)

        Raises:
            TypeError: ``path`` does not hold numbers, or is not a field of this model.
            ValidationError: ``amount`` does not fit the attribute (``0.5`` for an ``int``).
            VersionConflictError: The item changed since it was loaded (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        repository = _repository_of(self, "increment", "update")
        return await repository.update(self, _number_action(self, "increment", path, amount), condition=condition)

    @overload
    async def decrement(
        self, path: Path[int, Self] | Path[int | None, Self], amount: int = 1, *, condition: _Condition[Self] = None
    ) -> Self: ...
    @overload
    async def decrement(
        self,
        path: Path[float, Self] | Path[float | None, Self],
        amount: float = 1,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    @overload
    async def decrement(
        self,
        path: Path[Decimal, Self] | Path[Decimal | None, Self],
        amount: Decimal | int = 1,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    @overload
    async def decrement(
        self,
        path: Path[timedelta, Self] | Path[timedelta | None, Self],
        amount: timedelta,
        *,
        condition: _Condition[Self] = None,
    ) -> Self: ...
    async def decrement(
        self, path: Path[Any], amount: float | Decimal | timedelta = 1, *, condition: Condition | None = None
    ) -> Self:
        """Subtracts ``amount`` (default 1) from a number atomically (see :meth:`increment`).

        Example::

            await account.decrement(Account.credits, 10, condition=Account.credits >= 10)

        Raises:
            TypeError: ``path`` does not hold numbers, or is not a field of this model.
            ValidationError: ``amount`` does not fit the attribute.
            VersionConflictError: The item changed since it was loaded (versioned models).
            ConditionalCheckFailedError: ``condition`` did not hold.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        repository = _repository_of(self, "decrement", "update")
        return await repository.update(self, _number_action(self, "decrement", path, amount), condition=condition)

    async def refresh(self, *, consistent: bool = True) -> Self:
        """Reloads the instance in place from DynamoDB (``repository.refresh``).

        It reloads the item it was loaded from, also when a key field changed since. What was changed in the
        instance and not saved is gone.

        Raises:
            ItemNotFoundError: The item no longer exists.
            RuntimeError: The instance is not bound to a repository, and no client is set.
        """
        return await _repository_of(self, "refresh", "refresh").refresh(self, consistent=consistent)


#: How the classmethods of models are called, for the messages of wrong calls.
_USAGE = {
    "create": "`await {name}.create(client, field=value, ...)`; to write an instance, `await instance.create(client)`",
    "get": "`await {name}.get(client, {name}.<key field>.eq(value), ...)`",
    "get_or_raise": "`await {name}.get_or_raise(client, {name}.<key field>.eq(value), ...)`",
    "exists": "`await {name}.exists(client, {name}.<key field>.eq(value), ...)`",
    "batch_get": "`await {name}.batch_get(client, [<key>, ...])`",
    "query": "`{name}.query(client, {name}.<partition key field>.eq(value), ...)`",
    "scan": "`{name}.scan(client)`",
}

#: Where the client of model calls without one comes from, for the messages of calls without one.
_SET_CLIENT = "set one with `with dynamoxy.use(client):` or `dynamoxy.set_default_client(client)`"


def _usage(model: type[Any], method: str) -> str:
    return _USAGE[method].format(name=model.__name__)


def _model_on[M](model: type[M], client: Any, method: str) -> Repository[M]:
    """``client.model(model)``, for the classmethod ``method`` of ``model`` (the current client when missing).

    Raises:
        TypeError: ``client`` is not a ``dynamoxy.Client``, or the model is not stored in a
            table.
        RuntimeError: Before any I/O: no client is passed, and no ``dynamoxy.use()`` scope or default client is set.
    """
    if client is MISSING:
        return _default_model(model, method)
    if not isinstance(client, Client):
        raise TypeError(
            f"{model.__name__}.{method}() takes a dynamoxy.Client first, got {type(client).__name__}: "
            + _usage(model, method)
        )
    return client.model(model)


def _default_model[M](model: type[M], method: str) -> Repository[M]:
    """``client.model(model)`` of the current client, for the classmethod ``method`` called without one.

    Raises:
        RuntimeError: No ``dynamoxy.use()`` scope is active and no process-wide default is set.
        TypeError: The model is not stored in a table.
    """
    client = _current_client()
    if client is None:
        raise RuntimeError(
            f"{model.__name__}.{method}() needs a client: pass one ({_usage(model, method)}), or {_SET_CLIENT}"
        )
    return client.model(model)


def _repository_of(instance: Any, method: str, repository_method: str) -> Repository[Any]:
    """The repository an instance is bound to, else ``client.model()`` of the current client.

    Raises:
        RuntimeError: No repository read or wrote the instance, and no client is set.
    """
    state = state_of(instance)
    repository = state.repository if state is not None else None
    if repository is None:
        model = type(instance)
        client = _current_client()
        if client is not None:
            return client.model(model)
        name = model.__name__
        arguments = "item, ..." if repository_method == "update" else "item"
        raise RuntimeError(
            f"{name}.{method}(): this instance is not bound to a repository (no repository read or wrote it; "
            "new instances, copies and unpickled instances are not bound) and no client is set. Use a repository "
            f"once, for example `await client.model({name}).{repository_method}({arguments})`, which binds the "
            f"instance, or {_SET_CLIENT}"
        )
    return repository


def _target(instance: Any, path: Path[Any], method: str) -> tuple[str, Codec[Any] | None]:
    """A description of ``path`` for messages, and the codec of its values (``None`` when unknown).

    Raises:
        TypeError: ``path`` is not a path, or a field of another model (also of a sibling class that
            inherits the same field: each class has paths of its own).
    """
    model = type(instance)
    if not isinstance(path, Path):
        raise TypeError(
            f"{model.__name__}.{method}() takes an attribute path such as {model.__name__}.<field>, "
            f"got {type(path).__name__}"
        )
    if isinstance(path, FieldPath) and not issubclass(model, path.model):
        problem = f"{path.model.__name__}.{path.field_name} is not a field of {model.__name__}"
        if path.field_name in schema_of(model).fields:
            problem += f": use {model.__name__}.{path.field_name}"
        raise TypeError(problem)
    root, *rest = path.elements
    spec = schema_of(model).attributes.get(str(root))
    from dynamoxy.expressions import is_field_step

    codec: Codec[Any] | None = spec.codec if spec is not None else None
    where = spec.name if spec is not None else str(root)
    for element in rest:
        parent = codec
        if codec is not None:
            codec = codec.element() if isinstance(element, int) else codec.member(element)
        # A document's field is named (as Path.shown() names it); a map's key, or a key the
        # document does not declare, is data (a user id, an email), left out as values are.
        if isinstance(element, int):
            where += f"[{element}]"
        else:
            where += f".{element}" if is_field_step(parent, element, codec) else ".<key>"
    return f"{model.__name__}.{where}", codec


def _checked(where: str, codec: Codec[Any] | None, value: Any, hint: str = "") -> Any:
    """``value`` validated and encoded with ``codec`` (unchanged without one).

    Raises:
        ValidationError: ``value`` does not fit (the message starts with ``hint``).
    """
    if codec is None:
        return value
    try:
        return codec.encode(codec.validate(value))
    except (ValueError, ValidationError) as error:
        if isinstance(error, ValidationError) and error.errors:
            raise  # it names the field of a nested document
        raise _invalid(where, f"{hint}{error}", value) from None


def _invalid(where: str, problem: str, value: Any) -> ValidationError:
    return validation_error(f"{where}: {problem}", [FieldError(where.partition(".")[2], problem, value)])


def _number(where: str, codec: Codec[Any] | None, amount: Any) -> float | Decimal:
    """The stored form of a number to add to ``where``.

    Raises:
        ValidationError: ``amount`` is not a number the attribute accepts.
    """
    encoded = _checked(where, codec, amount)
    if isinstance(encoded, bool) or not isinstance(encoded, (int, float, Decimal)):
        raise _invalid(where, f"expected a number, got {type(amount).__name__}", amount)
    return encoded


def _add_number(path: Path[Any], amount: float | Decimal) -> UpdateAction:
    if len(path.elements) == 1:
        return UpdateAction("ADD", path, Value(amount))
    # DynamoDB documents ADD for top-level attributes; SET with if_not_exists works at any depth.
    return UpdateAction("SET", path, Arithmetic(IfNotExists(path, Value(0)), "+", Value(amount)))


def _number_action(instance: Any, method: str, path: Path[Any], amount: Any) -> UpdateAction:
    """The action of ``increment()`` (or ``decrement()``) of ``path`` by ``amount``.

    Raises:
        TypeError: ``path`` does not hold numbers.
        ValidationError: ``amount`` does not fit the attribute.
    """
    where, codec = _target(instance, path, method)
    if codec is not None and codec.dynamo_type not in (None, "N"):
        raise TypeError(f"{where} holds {codec.describe()} values: {method}() needs a number attribute")
    encoded = _number(where, codec, amount)
    return _add_number(path, negated(encoded) if method == "decrement" else encoded)


def _add_action(instance: Any, path: Path[Any], value: Any) -> UpdateAction:
    """The action of ``add(path, value)``: by the attribute's type, or the value's when it is unknown.

    Raises:
        TypeError: The attribute holds neither numbers, sets nor lists.
        ValueError: An empty set.
        ValidationError: ``value`` does not fit the attribute.
    """
    where, codec = _target(instance, path, "add")
    kind = codec.dynamo_type if codec is not None else None
    if kind is None:  # untyped (Any, or not a field): numbers and sets, as DynamoDB's ADD
        if isinstance(value, AbstractSet):
            kind = "SS"
        elif isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
            kind = "N"
        else:
            raise TypeError(
                f"{where} has no known type, so add() takes a number or a set; append to a list with "
                f"update({type(instance).__name__}.<path>.append_or_create([...]))"
            )
    if kind == "N":
        return _add_number(path, _number(where, codec, value))
    if kind in ("SS", "NS", "BS"):
        if isinstance(value, AbstractSet):
            elements = set(value)
        elif isinstance(value, Hashable):
            elements = {value}
        else:
            message = f"add() takes one element or a set of elements, got {type(value).__name__}"
            raise _invalid(where, message, value)
        if not elements:
            raise ValueError(f"{where}: add() needs at least one element to add to a set")
        return UpdateAction("ADD", path, Value(_checked(where, codec, elements)))
    if kind == "L":
        element_codec = codec.element() if codec is not None else None
        element = _checked(where, element_codec, value, "add() appends one element: ")
        return UpdateAction("SET", path, ListAppend(IfNotExists(path, Value([])), Value([element])))
    assert codec is not None
    raise TypeError(f"{where} holds {codec.describe()} values: add() works on numbers, sets and lists")


class Model(Document, _Persistence):
    """A DynamoDB item type. Declare its table with class keywords.

    Args (class keywords):
        table: The (logical) table name. Several models may share one table (single-table
            design); the client maps logical names to physical ones (``table_prefix=``).
        entity: The entity name written to the type attribute, so mixed query results can be
            decoded into the right model (default: the class name when ``type_attribute`` is set).
            For an existing layout without a type attribute, ``dynamoxy.SortKeyPrefix("round#")``
            tells the model's items apart by the start of their sort key, and
            ``dynamoxy.FieldValue("record_type", "plan")`` by an attribute of their own, which may
            be a field (an index key).
        type_attribute: The attribute holding the entity name (``"_type"`` by default with an
            ``entity``, which needs one; else ``None``: none is stored, and models that share the table mix).
        abstract: A base class with shared fields, not a table item type itself.
        datetime_format: How ``datetime`` fields (also in lists, sets and maps, and automatic
            timestamps) are stored unless they choose a codec: ``"iso"``
            (``2026-10-13T08:48:47.966937+00:00``, the default), ``"iso_z"``
            (``2026-10-13T08:48:47.966937Z``), ``"epoch"`` or ``"epoch_ms"``. Inherited.
        write_ids: Store the id of each write in ``_wid`` (the default), so that a write whose
            attempt may have been applied (a timeout) recognises it instead of raising
            ``WriteOutcomeUnknownError``. Inherited.

    Example::

        class Order(dynamoxy.Model, table="app", entity="Order"):
            pk: dynamoxy.Attr[str] = dynamoxy.partition_key(template="CUSTOMER#{customer_id}")
            sk: dynamoxy.Attr[str] = dynamoxy.sort_key(template="ORDER#{order_id}")
            customer_id: dynamoxy.Attr[str]
            order_id: dynamoxy.Attr[str]
    """

    __dynamoxy_options__: ClassVar[ModelOptions] = ModelOptions(abstract=True)

    def __init_subclass__(
        cls,
        *,
        table: str | None = None,
        entity: str | SortKeyPrefix | FieldValue | None = None,
        type_attribute: str | None = MISSING,
        abstract: bool = False,
        datetime_format: DateTimeFormat | None = None,
        write_ids: bool | None = None,
        **kwargs: Any,
    ) -> None:
        cls.__dynamoxy_options__ = resolve_options(
            cls,
            cls.__dynamoxy_options__,
            table=table,
            entity=entity,
            type_attribute=type_attribute,
            abstract=abstract,
            datetime_format=datetime_format,
            write_ids=write_ids,
        )
        super().__init_subclass__(**kwargs)
        check_keys(cls, cls.__dynamoxy_options__, cls.__dynamoxy_fields__.values())
        register_model(cls.__dynamoxy_options__, cls)

    def primary_key(self) -> dict[str, Any]:
        """The stored primary key of this instance (attribute names to stored values).

        For an instance loaded from an item, it is the item's key as stored, while no key field
        changed.

        Raises:
            ValueError: A key component is not set.
        """
        schema = schema_of(type(self))
        return schema.loaded_key(self) or schema.key_of(self)

    @classmethod
    def key(cls, *key: KeyValue[Self], **key_values: Never) -> dict[str, Any]:
        """A stored primary key: ``User.key(User.user_id.eq("u1"))``.

        Give a value for each key field, or for each field their templates use
        (``Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))``).

        Raises:
            ValueError: Arguments are missing or unexpected.
            ValidationError: A value its field refuses, or ``None``.
        """
        return schema_of(cls).read_key(key, key_values, "key")

    @property
    def is_loaded(self) -> bool:
        """Whether this instance was read from or written to DynamoDB."""
        state = self.__dict__.get(_STATE)
        return state is not None and state.loaded


def _api_names(*classes: type[Any]) -> frozenset[str]:
    return frozenset(name for cls in classes for name in vars(cls) if not name.startswith("_"))


LIBRARY_BASES.update((Document, Model, _Persistence))

#: Names of the document and model APIs, which fields must not shadow.
_DOCUMENT_API = _api_names(Document)
_MODEL_API = _api_names(Document, Model, _Persistence)


def _reserved_names(cls: type[Any]) -> frozenset[str]:
    return _MODEL_API if issubclass(cls, Model) else _DOCUMENT_API
