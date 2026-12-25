"""Pydantic models as dynamoxy models (``pip install dynamoxy[pydantic]``).

::

    from typing import Annotated, ClassVar

    import dynamoxy


    class User(dynamoxy.PydanticModel, table="users"):
        user_id: Annotated[str, dynamoxy.PartitionKey()]
        email: Annotated[str, dynamoxy.Unique()]
        name: str
        age: int | None = None

        by_email: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="email")

Pydantic validates the data; dynamoxy adds the table mapping. Field options are ``Annotated``
markers: :class:`dynamoxy.PartitionKey`, :class:`dynamoxy.SortKey`, :class:`dynamoxy.Unique`,
:class:`dynamoxy.AttributeName`, :class:`dynamoxy.Template`, :class:`dynamoxy.CreatedAt`,
:class:`dynamoxy.UpdatedAt`, :class:`dynamoxy.Version`, :class:`dynamoxy.TTL` and
:class:`dynamoxy.UseCodec`. Class attributes are expression paths at runtime (``User.age >= 18``);
wrap them in :func:`dynamoxy.attr` for static typing (``dynamoxy.attr(User.age) >= 18``).

Plain ``pydantic.BaseModel`` classes can be nested in any model; they are stored as maps.
"""

from __future__ import annotations

import copy
import functools
import threading
import types
import typing
import warnings
from collections.abc import Mapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, ClassVar, Never, Self, cast, overload, override

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    PydanticDeprecatedSince20,
    PydanticUndefinedAnnotation,
    RootModel,
)
from pydantic import ValidationError as PydanticValidationError
from pydantic._internal._model_construction import ModelMetaclass, init_private_attributes
from pydantic_core import PydanticUndefined, SchemaError, SchemaValidator

from dynamoxy._ambiguity import UNREAD
from dynamoxy._declarations import check_pydantic_markers
from dynamoxy._utils import MISSING
from dynamoxy.attributes import (
    TTL,
    AttributeName,
    CreatedAt,
    FieldPath,
    FromKey,
    PartitionKey,
    SortKey,
    Template,
    Unique,
    UpdatedAt,
    Version,
)
from dynamoxy.codecs import DateTimeCodec, RefusedByPydanticError, UseCodec
from dynamoxy.errors import FieldError
from dynamoxy.models import _STATE, _Persistence, _refuse_partial_copy, state_of
from dynamoxy.schema import (
    LIBRARY_BASES,
    Constraints,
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
    resolve_options,
    schema_of,
)

if TYPE_CHECKING:
    from pydantic import AliasPath
    from pydantic.fields import FieldInfo
    from pydantic_core import CoreSchema

    from dynamoxy.codecs import DateTimeFormat
    from dynamoxy.expressions import KeyValue
    from dynamoxy.repository import Repository

__all__ = ["PydanticModel", "build_plain_schema"]


class PydanticAdapter:
    """Reads and creates instances of pydantic models."""

    #: Field values live in the instance ``__dict__`` (``get`` is ``__dict__.get``).
    dict_backed = True
    #: Pydantic validates what an item holds: its validators may make other values of it.
    converts_stored = True

    def __init__(self, model: type[BaseModel]) -> None:
        """An adapter of ``model``.

        Raises:
            TypeError: A field's validation alias is a path, under which decoding could not give
                pydantic the field's value (see :func:`_input_keys`).
        """
        self.model = model
        # Plain pydantic models (nested documents) have no persistence state.
        self._tracks_state = issubclass(model, PydanticModel)
        # The fields that pydantic reads under another key than their name (their alias), by name:
        # decoded values come by field name, and pydantic would ignore them under it.
        self._renamed = {name: key for name, key in _input_keys(model).items() if key != name}
        self._crossed = _crossed_fields(model) is not None
        self._constructs_by_name = _constructs_by_name(model)
        #: The names of the fields by the aliases that pydantic reads them from.
        self.aliases: dict[str, tuple[str, ...]] = _aliases(model)
        #: The fields whose assignment pydantic refuses (``Field(frozen=True)``).
        self.frozen = frozenset(name for name, info in model.model_fields.items() if info.frozen)

    def get(self, instance: Any, name: str) -> Any:
        return instance.__dict__.get(name)

    def set(self, instance: Any, name: str, value: Any) -> None:
        instance.__dict__[name] = value
        instance.__pydantic_fields_set__.add(name)

    #: Pydantic computes defaults from data itself (``default_factory=lambda data: ...``).
    computes_value_defaults = True

    def create(self, values: dict[str, Any]) -> Any:
        """An instance from an application's mapping, which pydantic reads as its input (aliases)."""
        try:
            return self.model.model_validate(values)
        except PydanticValidationError as error:
            raise _without_inputs(error, self.model) from None

    @functools.cached_property
    def gives_private(self) -> bool:
        """Whether an instance's private attributes may hold more than their defaults once it is made."""
        model = self.model
        return (
            model.model_post_init not in (BaseModel.model_post_init, init_private_attributes)
            or bool(model.__pydantic_custom_init__)
            or bool(model.__pydantic_decorators__.model_validators)
        )

    @functools.cached_property
    def validates_whole(self) -> bool:
        """Whether pydantic validates more than each field's value alone: what ``_FieldValidator`` leaves out."""
        model = self.model
        if model.model_post_init not in (BaseModel.model_post_init, init_private_attributes):
            return True  # the application's: it may refuse an instance
        try:
            return _has_whole_rules(model)
        except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout: unknown
            return True

    @functools.cached_property
    def informed(self) -> frozenset[str]:
        """The fields with a validator that takes a ``ValidationInfo``: it may need the other fields."""
        try:
            fields = _model_node(self.model)[1]["fields"]
            return frozenset(name for name, field in fields.items() if _takes_info(field["schema"]))
        except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
            return frozenset()

    def replaced(self, instance: Any, values: Mapping[str, Any]) -> tuple[Any, list[FieldError]]:
        """A copy of ``instance`` with new ``values``, given as pydantic's input, validated as a whole.

        Returns:
            The copy, and no errors; or ``None`` and every problem, by the names of the fields
            (``__model__`` for the model's own rules).
        """
        current = instance.__dict__
        merged = {
            name: values[name] if name in values else current.get(name)
            for name in self.model.model_fields
            if name in values or name in current
        }
        validated, errors = self._validated(merged)
        if errors:
            return None, errors
        clone = copy.copy(instance)
        clone.__dict__.update({name: validated.__dict__[name] for name in self.model.model_fields})
        object.__setattr__(clone, "__pydantic_fields_set__", instance.__pydantic_fields_set__ | values.keys())
        return clone, []

    def _validated(self, values: dict[str, Any]) -> tuple[Any, list[FieldError]]:
        try:
            return self.validator.validate_python(self._inputs(values)), []
        except PydanticValidationError as error:
            problems = error.errors(include_url=False)
        names = {key: name for name, key in _input_keys(self.model).items()}
        fields = self.model.model_fields
        errors: list[FieldError] = []
        for problem in problems:
            loc = problem["loc"]
            name = names.get(loc[0]) if loc and isinstance(loc[0], str) else None
            if name is None:
                errors.append(FieldError("__model__", problem["msg"]))
                continue
            inside = _location(fields[name].annotation, loc[1:])
            message = f"{inside}: {problem['msg']}" if inside else problem["msg"]
            errors.append(FieldError(name, message, values.get(name)))
        return None, errors

    @property
    def validator(self) -> SchemaValidator:
        """The validator of the model's instances from field values, under the keys of :func:`_input_keys`."""
        return self._name_validator if self._crossed else cast("SchemaValidator", self.model.__pydantic_validator__)

    @functools.cached_property
    def _name_validator(self) -> SchemaValidator:
        return _name_validator(self.model)

    def _inputs(self, values: dict[str, Any]) -> dict[str, Any]:
        """Decoded ``values`` (by field name) under the keys pydantic reads them from."""
        renamed = self._renamed
        if not renamed:
            return values
        return {renamed.get(name, name): value for name, value in values.items()}

    def load(self, values: dict[str, Any]) -> Any:
        """An instance from decoded values, by field name."""
        try:
            if self._crossed:
                return self._name_validator.validate_python(values)
            return self.model.model_validate(self._inputs(values))
        except PydanticValidationError as error:
            raise _without_inputs(error, self.model) from None

    def load_stored(self, values: dict[str, Any], stored: dict[str, Any], repository: Repository[Any] | None) -> Any:
        """``load``, recording ``stored`` as the instance's stored item read by ``repository``.

        One step per item: pydantic's validator builds the instance, and its state goes straight
        into its slot (where :meth:`state` finds it).

        Raises:
            ValueError: Pydantic refused the values (the message leaves out the input values).
        """
        try:
            validator = self._name_validator if self._crossed else self.model.__pydantic_validator__
            inputs = self._inputs(values)
            if inputs is values and self.edited[0]:
                inputs = dict(values)
            instance = validator.validate_python(inputs)
        except PydanticValidationError as error:
            raise _without_inputs(error, self.model) from None
        if self._tracks_state:
            _set_state(instance, ModelState(stored, repository))
        return instance

    @functools.cached_property
    def edited(self) -> tuple[bool, frozenset[str]]:
        """What the model's validators may change in the values that they are given.

        Whether that is the ``dict`` of them all, and the fields whose value may change in place. A function that runs
        after pydantic's own validation gets a new list, and the given object only where pydantic takes any.
        """
        schema: Any = self.model.__pydantic_core_schema__
        shared = _kinds(schema.get("definitions"))
        whole: set[str] = set()
        while schema.get("type") != "model-fields":
            whole |= _kinds({name: value for name, value in schema.items() if name not in ("schema", "definitions")})
            schema = schema.get("schema")
            if schema is None:
                return True, frozenset(self.model.model_fields)
        if "input" in whole:
            return True, frozenset(self.model.model_fields)
        found: set[str] = set()
        for name, one in schema["fields"].items():
            kinds = _kinds(one["schema"]) | shared
            if "input" in kinds or ("object" in kinds and "result" in kinds | whole):
                found.add(name)
        return False, frozenset(found)

    def load_partial(self, values: dict[str, Any], state: ModelState, unset: list[str]) -> Any:
        """An instance of the fields a projection read, built as ``model_construct()`` builds one.

        Fields left out get their defaults, and required ones stay unset; the values are decoded
        stored values, which are not validated again. The fields of ``unset`` stay unset too: their
        default factories take other values, which ``model_construct()`` would call with the values
        read so far (or the defaults of fields the projection left out).
        """
        construct = self._construct if self._constructs_by_name else self.model.model_construct
        instance = construct(**values, **dict.fromkeys(unset))
        for name in unset:
            instance.__dict__.pop(name, None)
            instance.__pydantic_fields_set__.discard(name)
        if self._tracks_state:
            _set_state(instance, state)
        return instance

    def _construct(self, **values: Any) -> Any:
        """``model_construct()`` of values by field name, which pydantic's own looks for under the aliases first."""
        model = self.model
        fields: dict[str, Any] = {}
        for name, info in model.model_fields.items():
            if name in values:
                fields[name] = values[name]
            elif not info.is_required():
                fields[name] = info.get_default(call_default_factory=True)
        instance = model.__new__(model)
        object.__setattr__(instance, "__dict__", fields)
        object.__setattr__(instance, "__pydantic_fields_set__", set(values))
        object.__setattr__(instance, "__pydantic_extra__", {} if model.model_config.get("extra") == "allow" else None)
        object.__setattr__(instance, "__pydantic_private__", None)
        if model.model_post_init is not BaseModel.model_post_init:
            instance.model_post_init(None)
        return instance

    def state(self, instance: Any) -> ModelState | None:
        if not isinstance(instance, PydanticModel):
            return None
        # In a slot (see PydanticModel), and not as a pydantic private attribute, which == compares.
        state = state_of(instance)
        if state is None:
            state = ModelState()
            _set_state(instance, state)
        return state


#: The types of pydantic's core schemas that make a new object of what they are given, or take values that never change.
_REMAKING = frozenset(
    {"none", "bool", "int", "float", "decimal", "str", "bytes", "date", "time", "datetime", "timedelta"}
    | {"literal", "enum", "uuid", "url", "multi-host-url", "list", "tuple", "set", "frozenset", "dict"}
    | {"nullable", "default", "union", "tagged-union", "chain", "lax-or-strict", "json-or-python", "model-field"}
    | {"no-info", "with-info"}
)


def _kinds(schema: Any) -> set[str]:
    """Which functions a part of pydantic's core schema has: of the ``"input"``, or of the ``"result"``.

    And ``"object"`` when it may take what it is given as it is.
    """
    kinds: set[str] = set()
    parts = [schema]
    while parts:
        part = parts.pop()
        if isinstance(part, dict):
            kind = part.get("type")
            if kind in ("function-before", "function-wrap", "function-plain"):
                kinds.add("input")
            elif kind == "function-after" or part.get("post_init") or part.get("custom_init"):
                kinds.add("result")
            if isinstance(kind, str) and kind != "function-after" and kind not in _REMAKING:
                kinds.add("object")
            parts += [value for name, value in part.items() if name not in ("serialization", "metadata", "function")]
        elif isinstance(part, (list, tuple)):
            parts += part
    return kinds


def _takes_names(model: type[BaseModel]) -> bool:
    """Whether the model's configuration lets pydantic read its fields by name."""
    return bool(model.model_config.get("populate_by_name") or model.model_config.get("validate_by_name"))


def _input_keys(model: type[BaseModel]) -> dict[str, str]:
    """The key pydantic's validator reads each field from, by Python name: the name, or its alias.

    A model takes its fields by name only when its configuration says so (``populate_by_name``,
    ``validate_by_name``); otherwise a field with an alias (its own, or one of the model's
    ``alias_generator``) takes the alias, and one with ``AliasChoices`` its first string choice.
    A model whose aliases name its own fields takes names too (see :func:`_crossed_fields`).

    Raises:
        TypeError: A field's validation alias is a path, which no flat key gives, or pydantic would read a
            field from another one's key and the model has an ``__init__()`` of its own.
    """
    if _takes_names(model):
        return {name: name for name in model.model_fields}
    keys: dict[str, str] = {}
    for name, info in model.model_fields.items():
        aliases = _lookups(info)
        key = next((alias for alias in aliases if isinstance(alias, str)), None)
        if key is None and aliases:
            raise TypeError(
                f"{model.__name__}.{name}: its validation alias is a path ({info.validation_alias!r}), which dynamoxy "
                "cannot give a value: use a string alias, or set populate_by_name=True in the model's configuration"
            )
        keys[name] = name if key is None else key
    return {name: name for name in keys} if _crossed_fields(model) else keys


def _crossed_fields(model: type[BaseModel]) -> tuple[str, str] | None:
    """A field that pydantic could read with the stored value of another, and that other: ``None`` for most models.

    Pydantic looks for the aliases of a field before its name. When an alias is, or a path starts at,
    the key of another field, it takes that field's value for this one, or does when this one has none.
    Such a model is read by name with a validator of its own (:func:`_name_validator`).

    Raises:
        TypeError: The model has an ``__init__()`` of its own, which pydantic's validation calls with the
            aliases in force, and a field would never be read with its own value.
    """
    custom_init = getattr(model, "__pydantic_custom_init__", False)
    if custom_init and model.model_config.get("validate_by_alias") is False:
        return None
    by_name = _takes_names(model)
    fields = {name: _lookups(info) for name, info in model.model_fields.items()}
    keys = {
        name: name if by_name else next((alias for alias in aliases if isinstance(alias, str)), name)
        for name, aliases in fields.items()
    }
    owners = {key: name for name, key in keys.items()}
    for name, aliases in fields.items():
        key = keys[name]
        other = owners[key] if owners[key] != name else None  # two fields have the same key
        before = True  # whether the aliases so far come before the field's own key
        for alias in aliases if other is None else ():
            if alias == key:
                before = False
                continue
            other = owners.get(alias if isinstance(alias, str) else str(alias.path[0]))
            if other is not None:
                break
        if other is None:
            continue
        if not custom_init:
            return name, other
        if before:
            raise TypeError(
                f"{model.__name__}.{name}: pydantic would read it with the stored value of {other}, which its alias "
                f"names: give it another alias, or {model.__name__} no __init__() of its own"
            )
    return None


#: Held while a class is marked as incomplete (see :func:`_name_validator`).
_INCOMPLETE = threading.Lock()


def _name_validator(model: type[BaseModel]) -> SchemaValidator:
    """The model's validator with its fields read by name alone; models within it keep their aliases."""
    definitions: list[Any] = []

    def renamed(node: Any) -> Any:
        node = dict(node)
        if node["type"] == "definitions":
            definitions.extend(node["definitions"])
        elif node["type"] == "definition-ref":  # a copy: a model within the model may refer to it too
            node = renamed(next(entry for entry in definitions if entry.get("ref") == node["schema_ref"]))
            node.pop("ref", None)
            return node
        if node["type"] == "model-fields":
            node["fields"] = {
                name: {key: value for key, value in field.items() if key != "validation_alias"}
                for name, field in node["fields"].items()
            }
        else:
            node["schema"] = renamed(node["schema"])
        return node

    schema = cast("CoreSchema", renamed(model.__pydantic_core_schema__))
    config = _model_node(model)[0].get("config")  # the title of its errors, and whether they show the input
    with _INCOMPLETE:
        # Of a complete class, pydantic would take the validator it has, with the aliases.
        complete = model.__pydantic_complete__
        model.__pydantic_complete__ = False
        try:
            return SchemaValidator(schema, config)
        finally:
            model.__pydantic_complete__ = complete


def _constructs_by_name(model: type[BaseModel]) -> bool:
    """Whether ``model_construct()`` could take one field's value for another, as an alias names that field."""
    fields = model.model_fields
    return any(
        (alias != name and alias in fields) if isinstance(alias, str) else alias.path[0] in fields
        for name, info in fields.items()
        for alias in (*_lookups(info), info.alias)
        if alias is not None
    )


def _lookups(info: FieldInfo) -> list[str | AliasPath]:
    """The aliases under which pydantic's validator looks for a field, in its order."""
    alias = info.validation_alias if info.validation_alias is not None else info.alias
    if alias is None:
        return []
    return list(alias.choices) if isinstance(alias, AliasChoices) else [alias]


def _aliases(model: type[BaseModel]) -> dict[str, tuple[str, ...]]:
    """The fields that each alias names in pydantic's input: a string alias, or a string of ``AliasChoices``."""
    aliases: dict[str, tuple[str, ...]] = {}
    for name, info in model.model_fields.items():
        alias = info.validation_alias if info.validation_alias is not None else info.alias
        choices = alias.choices if isinstance(alias, AliasChoices) else [alias]
        for choice in choices:
            if isinstance(choice, str) and name not in aliases.get(choice, ()):
                aliases[choice] = (*aliases.get(choice, ()), name)
    return aliases


def _without_inputs(error: PydanticValidationError, model: type[BaseModel]) -> ValueError:
    """``error`` as a ``ValueError`` whose message leaves out the input values.

    Pydantic quotes the input in its messages; dynamoxy's messages never include values, which
    may be personal data and end up in logs.
    """
    root: Any = model
    if issubclass(model, RootModel):  # its errors are located in the root value
        root = model.model_fields["root"].annotation
    problems = "; ".join(
        f"{_location(root, problem['loc']) or '__model__'}: {problem['msg']}"
        for problem in error.errors(include_url=False)
    )
    return RefusedByPydanticError(f"{error.title}: {problems}")


def _location(annotation: Any, loc: tuple[int | str, ...]) -> str:
    """Pydantic's location of a problem (``loc``), with the keys of maps left out.

    ``("scores", "ada@example.com")`` of a ``dict[str, int]`` field reads ``scores.<key>``: map
    keys are often data (user ids, email addresses), which dynamoxy's messages leave out as they
    leave out values. The parts are followed through the annotations from ``annotation`` (a model
    or a field's type): field names and aliases of models, indexes of sequences and tuples, and
    the tags pydantic gives the members of unions it tried (a model's name, a discriminator's
    value, a type) are shown; map keys, and anything after a part the annotations do not explain,
    are ``<key>``.
    """
    text = ""
    for part in loc:
        annotation = _unwrapped(annotation)
        if isinstance(part, int):
            text += f"[{part}]"
            arguments = typing.get_args(annotation)
            if typing.get_origin(annotation) is tuple and Ellipsis not in arguments:
                annotation = arguments[part] if part < len(arguments) else None
            else:
                annotation = arguments[0] if len(arguments) == 1 or Ellipsis in arguments else None
            continue
        if _is_union(annotation):
            # The member pydantic tried: a tag of the schema (a class name, a discriminator's value).
            text += f".{part}" if text else part
            annotation = _union_member(annotation, part)
            continue
        if isinstance(annotation, type) and issubclass(annotation, BaseModel):
            fields = annotation.model_fields
            name = part if part in fields else next((key for key, info in fields.items() if part in _names(info)), None)
            if name is not None:
                text += f".{part}" if text else part
                annotation = fields[name].annotation
                continue
        origin = typing.get_origin(annotation)
        arguments = typing.get_args(annotation)
        text += ".<key>"
        annotation = (
            arguments[1] if isinstance(origin, type) and issubclass(origin, Mapping) and len(arguments) == 2 else None
        )
    return text


def _is_union(annotation: Any) -> bool:
    origin = typing.get_origin(annotation)
    return origin is typing.Union or origin is types.UnionType


def _union_member(annotation: Any, tag: str) -> Any:
    """The member of a union that pydantic's ``tag`` names: by class name, or by a discriminator's value."""
    members = [_unwrapped(member) for member in typing.get_args(annotation)]
    for member in members:
        if getattr(member, "__name__", None) == tag:
            return member
    for member in members:
        if isinstance(member, type) and issubclass(member, BaseModel):
            for info in member.model_fields.values():
                literal = _unwrapped(info.annotation)
                if typing.get_origin(literal) is typing.Literal and tag in typing.get_args(literal):
                    return member
    return None


def _names(info: FieldInfo) -> set[str]:
    """The names under which pydantic may locate a field's problems: its alias and validation aliases."""
    names = {info.alias} if isinstance(info.alias, str) else set()
    alias = info.validation_alias
    if isinstance(alias, str):
        names.add(alias)
    elif isinstance(alias, AliasChoices):
        names.update(choice for choice in alias.choices if isinstance(choice, str))
    return names


def _unwrapped(annotation: Any) -> Any:
    """``annotation`` without ``Annotated`` and ``| None``."""
    while True:
        if typing.get_origin(annotation) is typing.Annotated:
            annotation = typing.get_args(annotation)[0]
            continue
        origin = typing.get_origin(annotation)
        if origin is typing.Union or origin is types.UnionType:
            members = [member for member in typing.get_args(annotation) if member is not type(None)]
            if len(members) == 1:
                annotation = members[0]
                continue
        return annotation


#: Whether pydantic is building a ``PydanticModel`` class in this context (see ``_ModelMetaclass``).
_BUILDING: ContextVar[bool] = ContextVar("dynamoxy_pydantic_building", default=False)


class _ModelMetaclass(ModelMetaclass):
    """Pydantic's metaclass, with the field paths of base classes hidden while it builds a class.

    Pydantic reads ``getattr(cls, name)`` for every field while it collects the fields of a new
    class, inherited ones included, and takes what it finds as the field's default (and warns that
    a redeclared field "shadows an attribute in parent"). The class attributes of fields are
    dynamoxy's paths, so a subclass of a ``PydanticModel`` would get the base's paths as defaults,
    and its required inherited fields would become optional. While a class is built, paths answer
    class access with ``AttributeError``, as the deleted class attributes of a plain pydantic
    model do, so pydantic copies the fields of the base, as it does for plain models.
    """

    def __new__(mcs, *args: Any, **kwargs: Any) -> type[Any]:
        token = _BUILDING.set(True)
        try:
            return super().__new__(mcs, *args, **kwargs)
        finally:
            _BUILDING.reset(token)


if TYPE_CHECKING:
    # Type checkers see pydantic's own metaclass: they apply its ``dataclass_transform`` (which
    # they apply only to classes of that very metaclass, not of a subclass), and pydantic's mypy
    # plugin, which replaces that transform for classes of that metaclass alone, reads
    # ``PydanticModel`` classes as the pydantic models they are (inherited fields included).
    _Metaclass = ModelMetaclass
else:
    _Metaclass = _ModelMetaclass


class _PydanticFieldPath[T](FieldPath[T]):
    """The class attribute of a ``PydanticModel`` field (hidden while pydantic builds a class)."""

    @overload
    def __get__(self, instance: None, owner: type[Any]) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type[Any]) -> T: ...
    @override
    def __get__(self, instance: object | None, owner: type[Any]) -> Self | T:
        if instance is None and _BUILDING.get():
            raise AttributeError(self.field_name)
        return super().__get__(instance, owner)


class _CopyMethod(property):
    """``PydanticModel.copy``, hidden while pydantic builds a class.

    Pydantic knows its own ``copy()`` and does not take it for the default of a field ``copy: str``: this one it
    would. A property, since it refuses other attributes without an annotation.
    """

    @override
    def __get__(self, instance: Any, owner: type[Any] | None = None) -> Any:
        if instance is None and _BUILDING.get():
            raise AttributeError("copy")
        function: Any = self.fget
        return function if instance is None else function.__get__(instance, owner)


#: The options of a field that its path needs before the schema is built.
_PATH_OPTIONS = frozenset({"attribute_name", "from_key"})


def _field_options(info: FieldInfo, model: type[Any], name: str) -> dict[str, Any]:
    """The options that pydantic's own settings and dynamoxy's markers give the field ``name``.

    Raises:
        TypeError: Two markers say different things, or one has no effect where it stands.
    """
    where = f"{model.__name__}.{name}"
    check_pydantic_markers(info.metadata, info.annotation, info.default, where)
    options: dict[str, Any] = {}
    if info.default is not PydanticUndefined:
        options["default"] = info.default
    if info.default_factory is not None:
        options["default_factory"] = info.default_factory
        # pydantic 2.10 and later: a factory may take the validated data of the fields before it.
        takes_data = getattr(info, "default_factory_takes_validated_data", None)
        if takes_data is None:
            takes_data = getattr(info, "default_factory_takes_data", False)
        options["default_factory_takes_data"] = bool(takes_data)
    if info.description:
        options["description"] = info.description
    given_by: dict[str, Any] = {}

    def give(option: str, value: Any, marker: Any) -> None:
        other = given_by.setdefault(option, marker)
        if other is not marker and options[option] is not value and (option == "codec" or options[option] != value):
            names = " and ".join(dict.fromkeys(type(one).__name__ for one in (other, marker)))
            raise TypeError(
                f"{where}: {names} markers contradict each other about its {option}, and one would have no effect"
            )
        options[option] = value

    for marker in info.metadata:
        if isinstance(marker, (PartitionKey, SortKey)):
            give("role", "partition" if isinstance(marker, PartitionKey) else "sort", marker)
            if marker.template is not None:
                give("template", marker.template, marker)
        elif isinstance(marker, Unique):
            options["unique"] = True
        elif isinstance(marker, AttributeName):
            give("attribute_name", marker.name, marker)
        elif isinstance(marker, Template):
            give("template", marker.template, marker)
        elif isinstance(marker, FromKey):
            give("from_key", marker.mode, marker)
        elif isinstance(marker, (CreatedAt, UpdatedAt)):
            give("auto", "created_at" if isinstance(marker, CreatedAt) else "updated_at", marker)
            if marker.format is not None:  # otherwise the model's datetime_format
                give("codec", DateTimeCodec(marker.format), marker)
        elif isinstance(marker, Version):
            give("auto", "version", marker)
        elif isinstance(marker, TTL):
            give("auto", "ttl", marker)
        elif isinstance(marker, UseCodec):
            give("codec", marker.codec, marker)
    if "template" in options and "auto" in options:
        raise TypeError(
            f"{where}: a field with a template cannot be {type(given_by['auto']).__name__}() too: its value is made of "
            "other fields"
        )
    if options.get("role") is not None:
        options["immutable"] = True
    return options


def _resolve_annotations(model: type[BaseModel]) -> None:
    """Resolves annotations that name classes declared after the model (``shipping: Address | None``).

    Pydantic leaves them unresolved until the model is rebuilt, which it does when the first
    instance is created; the schema is built earlier (``create_tables``) and needs them.
    """
    if model.__pydantic_complete__:
        return
    try:
        # The module's namespace (and the one the class was declared in), not this function's.
        model.model_rebuild(raise_errors=True, _parent_namespace_depth=0)
    except PydanticUndefinedAnnotation as error:
        raise TypeError(
            f"{model.__name__}: the annotation {error.name!r} is not defined; declare it before the model "
            f"is used, or call {model.__name__}.model_rebuild() where it is defined"
        ) from None


class _FieldValidator:
    """Validates a value of one field given outside an instance (a key of a read, a value an update sets).

    Pydantic validates instances, and has no public API that validates the value of one field.
    This runs the field's schema from the model's core schema: its type, ``Field`` constraints,
    ``Annotated`` validators and ``@field_validator``s, under the model's config. Validators that
    take a ``ValidationInfo`` are left out, since they may read other fields, which a single value
    lacks (``info.data`` is ``None``), and so are model validators. Built on first use.
    """

    __slots__ = ("_rules", "_validate", "model", "name")

    def __init__(self, model: type[BaseModel], name: str) -> None:
        self.model = model
        self.name = name
        self._validate: Any = None
        self._rules: dict[bool, _Rules | None] = {}

    def rules(self, *, nested: bool) -> _Rules | None:
        """The rules of the field's schema, to follow to those of what its value holds (``None``: unknown).

        ``nested``: the model is one of a nested document, whose own validators run when the item is read. Those that
        run before the fields may correct what a field refuses, so nothing is known then.
        """
        if nested not in self._rules:
            self._rules[nested] = _field_rules(self.model, self.name, nested=nested)
        return self._rules[nested]

    def __call__(self, value: Any) -> Any:
        validate = self._validate
        if validate is None:
            try:
                validate = _field_validation(self.model, self.name)
            except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
                validate = None
            validate = self._validate = validate or _unchanged
        try:
            return validate(value)
        except PydanticValidationError as error:
            raise ValueError(_problems(error, self.model.model_fields[self.name].annotation)) from None

    def limits(self) -> Constraints:
        """The constraints that pydantic checks of every value of the field, where they are all that it does.

        None when a validator or a setting may change the value after them, or assignments are not validated. Not
        the ``pattern``: it is of Rust's syntax, which nothing here reads.
        """
        none = Constraints()
        try:
            node, fields, _ = _model_node(self.model)
            schema = fields["fields"][self.name]["schema"]
        except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
            return none
        config = {**self.model.model_config, **(node.get("config") or {})}
        changes = ("str_to_lower", "str_to_upper", "str_strip_whitespace")
        if not config.get("validate_assignment") or any(map(config.get, changes)):
            return none
        while schema["type"] in ("default", "nullable"):
            schema = schema["schema"]
        given = {key: value for key, value in schema.items() if key in _LIMITS and value is not None}
        if schema["type"] not in ("str", "int", "float", "decimal") or schema.keys() - given.keys() - _NO_CHANGE:
            return none
        if "pattern" in given:
            given["pattern"] = UNREAD
        return Constraints(**given)


def _problems(error: PydanticValidationError, annotation: Any) -> str:
    """What pydantic refused of a value of ``annotation``.

    Without the input, which pydantic's messages quote (values may be personal data), and without
    map keys (see :func:`_location`).
    """
    return "; ".join(
        f"{_location(annotation, problem['loc'])}: {problem['msg']}" if problem["loc"] else problem["msg"]
        for problem in error.errors(include_url=False)
    )


_LIMITS = frozenset({"min_length", "max_length", "pattern", "ge", "gt", "le", "lt"})
#: Keys of a core schema that change no value.
_NO_CHANGE = frozenset({"type", "strict", "metadata", "ref", "serialization", "max_digits", "decimal_places"})


def _unchanged(value: Any) -> Any:
    return value


class _InfoValidatorError(Exception):
    """A field's schema is a plain validator that takes a ``ValidationInfo`` (it cannot be left out)."""


def _model_node(model: type[BaseModel]) -> tuple[Any, Any, list[Any]]:
    """The core schemas of a model and of its fields, without its model validators, and the definitions they use.

    Raises:
        KeyError: The core schema has another layout.
    """
    definitions: list[Any] = []
    validators = ("function-before", "function-after", "function-wrap")
    node: Any = model.__pydantic_core_schema__
    while node["type"] != "model":
        if node["type"] == "definitions":
            definitions.extend(node["definitions"])
        elif node["type"] == "definition-ref":
            reference = node["schema_ref"]
            node = next(entry for entry in definitions if entry.get("ref") == reference)
            continue
        elif node["type"] not in validators:
            raise KeyError(node["type"])
        node = node["schema"]
    fields = node["schema"]
    while fields["type"] in validators:
        fields = fields["schema"]  # model validators of mode="before" (and root validators)
    if fields["type"] != "model-fields":
        raise KeyError(fields["type"])
    return node, fields, definitions


def _field_validation(model: type[BaseModel], name: str) -> Any:
    """``validate_python`` of a validator of the field's core schema, or ``None`` if there is none."""
    node, fields, definitions = _model_node(model)
    try:
        schema = _without_info_validators(fields["fields"][name]["schema"])
    except _InfoValidatorError:
        return None
    if definitions:
        schema = {"type": "definitions", "schema": schema, "definitions": definitions}
    return SchemaValidator(cast("CoreSchema", schema), node.get("config")).validate_python


class _Rules:
    """What pydantic checks of a value inside a field: an element of a list or set, or a member of a map.

    Updates write such values by their path, without the value that holds them. Each step to one gives rules of its own
    (:meth:`inside`), kept with those it was made from, and the validator of a schema is built on first use.
    """

    __slots__ = ("_annotation", "_config", "_definitions", "_inside", "_keys", "_nested", "_node", "_validate")

    def __init__(self, node: Any, config: Any, definitions: list[Any], annotation: Any, *, nested: bool) -> None:
        self._node = node
        self._config = config
        self._definitions = definitions
        self._annotation = annotation
        self._nested = nested
        self._validate: Any = None
        self._keys: _Rules | None = None  # those of the keys, of a map
        #: By the name of a field of a TypedDict; None: whatever else it holds. Filled on first use.
        self._inside: dict[str | None, _Rules | None] | None = None

    def inside(self, step: str | int) -> _Rules | None:
        """The rules of what ``step`` leads to (``None``: unknown, so that nothing can be said of it).

        Raises:
            ValueError: It is the key of a map that refuses it.
        """
        inside = self._inside
        if inside is None:
            try:
                inside = self._inside = self._follow()
            except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
                inside = self._inside = {}
        if isinstance(step, int):
            return inside.get(None) if self._keys is None else None
        if self._keys is None:
            return inside.get(step)
        self._keys(step)
        return inside.get(None)

    def _follow(self) -> dict[str | None, _Rules | None]:
        node = _container(self._node, self._definitions, self._config)
        if node is None:
            return {}
        kind = node["type"]
        if kind == "typed-dict":
            config = node.get("config") or self._config
            return {
                name: self._of(field["schema"], None, config)
                for name, field in node["fields"].items()
                if field.get("validation_alias") is None
            }
        if kind == "dict":
            self._keys = self._of(node.get("keys_schema") or {"type": "any"}, str)
            return {None: self._of(node.get("values_schema") or {"type": "any"}, _held(self._annotation))}
        if kind not in ("list", "set", "frozenset", "tuple"):
            return {}
        schema: Any = node.get("items_schema") or {"type": "any"}
        if kind == "tuple":
            if len(schema) != 1 or node.get("variadic_item_index") != 0:
                return {}
            schema = schema[0]
        return {None: self._of(schema, _held(self._annotation))}

    def _of(self, node: Any, annotation: Any, config: Any = None) -> _Rules:
        return _Rules(node, config or self._config, self._definitions, annotation, nested=self._nested)

    def __call__(self, value: Any) -> Any:
        """``value`` as the validators return it.

        Raises:
            ValueError: They refuse it.
        """
        if self._validate is None:
            self._validate = self._build() or _unchanged
        try:
            return self._validate(value)
        except PydanticValidationError as error:
            raise ValueError(_problems(error, self._annotation)) from None

    def _build(self) -> Any:
        """``validate_python`` of the schema, or ``None`` when a value alone cannot be judged."""
        node = self._node
        while isinstance(node, dict):
            if node.get("on_error", "raise") != "raise":
                return None  # a value it refuses is left out, or replaced
            node = node.get("schema")
        if self._nested and (_takes_info(self._node) or _takes_info(self._definitions)):
            return None  # it runs when the item is read, with the other fields
        try:
            schema = _without_info_validators(self._node)
            if self._definitions:
                schema = {"type": "definitions", "schema": schema, "definitions": self._definitions}
            return SchemaValidator(cast("CoreSchema", schema), self._config).validate_python
        except (_InfoValidatorError, SchemaError, KeyError, TypeError, AttributeError):
            return None


def _container(node: Any, definitions: list[Any], config: Any = None) -> Any:
    """The core schema of a list, set or map, without what surrounds it.

    ``None`` when a validator runs before it, which may correct what an element's schema refuses.
    """
    while True:
        kind = node["type"]
        if node.get("on_error", "raise") != "raise":
            return None
        if kind in ("function-before", "function-wrap"):
            # Pydantic's own only convert the container (a Sequence).
            if not (getattr(node["function"]["function"], "__module__", None) or "").startswith("pydantic."):
                return None
            node = node["schema"]
        elif kind in ("nullable", "default", "function-after"):
            node = node["schema"]
        elif kind == "json-or-python":
            node = node["python_schema"]
        elif kind == "lax-or-strict":
            if node.get("strict", (config or {}).get("strict")):
                return None  # a strict Mapping of pydantic 2.11.0 takes any
            node = node["lax_schema"]
        elif kind == "chain":
            if any(step["type"] != "is-instance" for step in node["steps"][:-1]):
                return None
            node = node["steps"][-1]
        elif kind == "definitions":
            definitions.extend(entry for entry in node["definitions"] if entry not in definitions)
            node = node["schema"]
        elif kind == "definition-ref":
            reference = node["schema_ref"]
            node = next(entry for entry in definitions if entry.get("ref") == reference)
        else:
            return node


def _held(annotation: Any) -> Any:
    """The annotation of what a list, set or map of ``annotation`` holds (``None``: unknown)."""
    arguments = [entry for entry in typing.get_args(_unwrapped(annotation)) if entry is not Ellipsis]
    return arguments[-1] if arguments else None


def _field_rules(model: type[BaseModel], name: str, *, nested: bool) -> _Rules | None:
    try:
        node, fields, definitions = _model_node(model)
        if nested and _corrects(model.__pydantic_core_schema__, definitions):
            return None
        schema = fields["fields"][name]["schema"]
    except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
        return None
    return _Rules(schema, node.get("config"), definitions, model.model_fields[name].annotation, nested=nested)


def root_rules(model: type[BaseModel]) -> _Rules | None:
    """The rules of what a ``RootModel`` holds (``None``: unknown)."""
    definitions: list[Any] = []
    try:
        if _corrects(model.__pydantic_core_schema__, definitions):
            return None
        node = _container(model.__pydantic_core_schema__, definitions)
        return _Rules(
            node["schema"], node.get("config"), definitions, model.model_fields["root"].annotation, nested=True
        )
    except (KeyError, TypeError, AttributeError, StopIteration):  # a core schema of another layout
        return None


def _corrects(node: Any, definitions: list[Any]) -> bool:
    """Whether a model has validators that run before its fields', or an ``__init__`` of its own."""
    model = _container(node, definitions)
    if model is None or model["type"] != "model" or model.get("custom_init"):
        return True
    return not model.get("root_model") and _container(model["schema"], definitions) is None


def part_validator(model: type[BaseModel]) -> SchemaValidator:
    """A validator of a part of the list that a ``RootModel`` holds: all its rules but a ``min_length``."""
    definitions: list[Any] = []

    def shorter(node: Any) -> Any:
        if node["type"] == "definition-ref":
            return shorter(next(entry for entry in definitions if entry.get("ref") == node["schema_ref"]))
        node = {key: value for key, value in node.items() if key != "ref"}  # the definition itself keeps the name
        if node["type"] == "definitions":
            definitions.extend(node["definitions"])
        if node["type"] == "list":
            node.pop("min_length", None)
        elif isinstance(node.get("schema"), dict):  # the model, its validators, a model within it
            node["schema"] = shorter(node["schema"])
        if node["type"] == "model":
            # Of a complete class, pydantic would take the validator it has, with the min_length.
            cls = node["cls"]
            node["cls"] = type.__new__(type(cls), cls.__name__, (cls,), {"__pydantic_complete__": False})
        return node

    return SchemaValidator(cast("CoreSchema", shorter(model.__pydantic_core_schema__)))


_FUNCTIONS = ("function-before", "function-after", "function-wrap", "function-plain")


def _has_whole_rules(model: type[BaseModel]) -> bool:
    """Whether the model has model validators, an ``__init__`` of its own, or validators that take a ``ValidationInfo``.

    Nested models keep theirs where one field's value is validated: only this model's count.
    """
    definitions: list[Any] = []
    node: Any = model.__pydantic_core_schema__
    while node["type"] != "model":
        if node["type"] == "definitions":
            definitions.extend(node["definitions"])
            node = node["schema"]
        elif node["type"] == "definition-ref":
            reference = node["schema_ref"]
            node = next(entry for entry in definitions if entry.get("ref") == reference)
        else:  # a model validator, or a layout this does not know
            return True
    fields = node["schema"]
    if node.get("custom_init") or fields["type"] != "model-fields":  # function-*: mode="before"
        return True
    return any(_takes_info(field["schema"]) for field in fields["fields"].values()) or _takes_info(definitions)


def _takes_info(node: Any) -> bool:
    """Whether a field's core schema has a validator that takes a ``ValidationInfo`` (outside nested models)."""
    if isinstance(node, (list, tuple)):
        return any(_takes_info(entry) for entry in node)
    if not isinstance(node, dict) or node.get("type") == "model":
        return False
    function = node.get("function")
    if node.get("type") in _FUNCTIONS and isinstance(function, dict) and function.get("type") == "with-info":
        return True
    return any(_takes_info(value) for key, value in node.items() if key not in ("metadata", "serialization"))


def _without_info_validators(node: Any) -> Any:
    """A copy of a core schema without the validators that take a ``ValidationInfo``.

    Nested models keep theirs: they validate their own fields, with ``info.data``.

    Raises:
        _InfoValidatorError: The schema is a plain validator that takes one.
    """
    if isinstance(node, list):
        return [_without_info_validators(entry) for entry in node]
    if not isinstance(node, dict):
        return node
    kind = node.get("type")
    if kind == "model":
        return node
    function = node.get("function")
    takes_info = isinstance(function, dict) and function.get("type") == "with-info"
    if takes_info and kind in ("function-before", "function-after", "function-wrap"):
        return _without_info_validators(node["schema"])
    if takes_info and kind == "function-plain":
        raise _InfoValidatorError
    return {key: _without_info_validators(value) for key, value in node.items()}


def _build(model: type[BaseModel], options: ModelOptions) -> ModelSchema:
    _resolve_annotations(model)
    specs = []
    for name, info in model.model_fields.items():
        field_options = _field_options(info, model, name)
        field_options["outside_validator"] = _FieldValidator(model, name)
        path = model.__dict__.get(name)
        specs.append(
            make_field(
                model,
                name,
                info.annotation,
                options=field_options,
                path=path if isinstance(path, FieldPath) else None,
                datetime_format=options.datetime_format,
            )
        )
    validators, hooks = collect_hooks(model)
    declarations = []
    for klass in reversed(model.__mro__):
        # A copy: another thread's first use of the model adds the schema to the class meanwhile.
        declarations.extend(value for value in vars(klass).copy().values() if isinstance(value, _IndexDeclaration))
    unique_declarations = {declaration.name: declaration for declaration in declarations}
    return ModelSchema(
        model,
        options=options,
        fields=specs,
        index_declarations=unique_declarations.values(),
        adapter=PydanticAdapter(model),
        validators=validators,
        hooks=hooks,
    )


def build_plain_schema(model: type[BaseModel]) -> ModelSchema:
    """The schema of a plain pydantic model used as a nested document."""
    return _build(model, ModelOptions(abstract=True))


def _set_state(instance: Any, state: ModelState) -> None:
    object.__setattr__(instance, _STATE, state)  # not pydantic's, which takes any name for a field


class PydanticModel(BaseModel, _Persistence, metaclass=_Metaclass):
    """A pydantic model stored in DynamoDB. Class keywords are the same as :class:`dynamoxy.Model`'s.

    Indexes are class attributes, annotated ``ClassVar`` as pydantic expects of class attributes
    that are not fields (``by_email: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(...)``;
    pydantic's mypy plugin refuses them unannotated).
    Instances compare like any pydantic model: an instance read from DynamoDB equals a new one
    with the same values (derived fields, which a write fills in, included). Like native models,
    ``Model.create(client, ...)``,
    ``Model.get(client, ...)``, ``Model.get_or_raise(client, ...)``, ``Model.exists(client, ...)``,
    ``Model.batch_get(client, keys)``, ``Model.query(client, ...)`` and ``Model.scan(client)``
    create and read items, and
    instances that a repository read or wrote can persist themselves: ``save()``,
    ``delete()``, ``update(...)``, ``add(...)``, ``increment(...)``, ``decrement(...)`` and
    ``refresh()`` (paths as ``dynamoxy.attr(Model.field)`` for static typing). The client is
    optional, as for native models: ``dynamoxy.use(client)`` or
    ``dynamoxy.set_default_client(client)`` supply it.
    """

    model_config: ClassVar[ConfigDict] = ConfigDict(ignored_types=(_IndexDeclaration,), validate_assignment=True)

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

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        # Pydantic has collected the fields: paths answer class access again, also in subclasses' hooks.
        _BUILDING.set(False)
        super().__pydantic_init_subclass__(**kwargs)
        # A field's path replaces the class attribute of its name: refuse the names of the model API
        # (as native models do), where pydantic only warns and the method would be gone.
        taken = sorted(_MODEL_API.intersection(cls.model_fields))
        if taken:
            name = taken[0]
            raise TypeError(
                f"{cls.__name__}.{name}: the name is part of the model API ({name}); name the field differently "
                f"and keep the stored name with Annotated[..., dynamoxy.AttributeName({name!r})]"
            )
        for name, info in cls.model_fields.items():
            path = _PydanticFieldPath(
                **{key: value for key, value in _field_options(info, cls, name).items() if key in _PATH_OPTIONS}
            )
            type.__setattr__(cls, name, path)
            path.__set_name__(cls, name)
        if cls.__pydantic_complete__:  # otherwise with the schema, once the annotations resolve
            check_keys(cls, cls.__dynamoxy_options__, (vars(cls)[name] for name in cls.model_fields))
        register_model(cls.__dynamoxy_options__, cls)

    @classmethod
    def __dynamoxy_build_schema__(cls) -> ModelSchema:
        return _build(cls, cls.__dynamoxy_options__)

    if not TYPE_CHECKING:  # as pydantic does: checkers would allow any attribute
        # The persistence state (see ModelState) has a slot, outside the __dict__ where native models hold
        # it: pydantic takes all of a __dict__ for input when it validates an instance again (assignments
        # with extra="allow", revalidate_instances="always").
        __slots__ = (_STATE,)

        @_CopyMethod
        def copy(self, *, include: Any = None, **options: Any) -> Self:
            # Pydantic's deprecated copy(), which does not go through __copy__(). As long as pydantic has it, its
            # copies are loaded and partial as the instance is; one of some fields only (include=) is a new instance.
            # Pydantic's own warning names its caller, which is the next line, and Python hides it there.
            warnings.warn(
                "The `copy` method is deprecated; use `model_copy` instead.", PydanticDeprecatedSince20, stacklevel=2
            )
            clone = super().copy(include=include, **options)
            state = state_of(self)
            if state is not None and include is None:
                _set_state(clone, copy.copy(state))
            return clone

    # Copies and pickles are made by pydantic, which does not know the slot.

    @override
    def __copy__(self) -> Self:
        # model_copy() and copy.copy(): a persistence state of its own, as for native models.
        clone = super().__copy__()
        state = state_of(self)
        if state is not None:
            _set_state(clone, copy.copy(state))
        return clone

    @override
    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> Self:
        memo = {} if memo is None else memo
        clone = super().__deepcopy__(memo)
        state = state_of(self)
        if state is not None:
            _set_state(clone, copy.deepcopy(state, memo))
        return clone

    @override
    def __getstate__(self) -> dict[Any, Any]:
        state = state_of(self)
        return super().__getstate__() if state is None else {**super().__getstate__(), _STATE: state}

    @override
    def __setstate__(self, state: dict[Any, Any]) -> None:
        super().__setstate__(state)
        # Pickles of dynamoxy 0.8.1 and earlier have it in the __dict__.
        own = self.__dict__.pop(_STATE, None) or state.get(_STATE)
        if own is not None:
            _set_state(self, own)

    # pydantic defines __replace__ outside TYPE_CHECKING (checkers synthesize it from 3.13 on), so
    # ty, which checks against Python 3.12 here, finds nothing to override.
    @override
    def __replace__(self, **changes: Any) -> Self:  # ty: ignore[invalid-explicit-override]
        """``copy.replace(item, **changes)``: a duplicate with some fields changed, validated.

        As for native models (``dynamoxy.Model.__replace__``), the duplicate keeps what the
        instance knows about its stored item and its repository, so ``save()`` of it replaces the
        item it mirrors, and it keeps the private attributes and extra values too. Unlike
        pydantic's own ``__replace__`` (``model_copy(update=...)``, which validates nothing), the
        result is validated once, as constructing it from its field values would: model validators
        see every change at once, and pydantic reports every invalid value. Validation builds new
        lists, sets and dicts, unchanged fields' included; nested models are shared.

        Raises:
            TypeError: ``changes`` names something that is not a field, or a derived (templated)
                field.
            ValueError: The instance holds only the fields a projection read
                (``project(..., as_model=True)``), which validating the result would need.
            pydantic.ValidationError: The changed instance is invalid.
        """
        model = type(self)
        schema = schema_of(model)
        _refuse_partial_copy(self)
        unknown = [name for name in changes if name not in schema.fields]
        if unknown:
            raise TypeError(
                f"copy.replace() of a {model.__name__} got unexpected field(s) {', '.join(map(repr, unknown))}"
            )
        for name in changes:
            template = schema.fields[name].template
            if template is not None:
                raise TypeError(
                    f"copy.replace() of a {model.__name__}: {name} is derived from {template.template!r}; "
                    "change the fields it uses instead"
                )
        keys = _input_keys(model)
        current = self.__dict__
        validated = cast(PydanticAdapter, schema.adapter).validator.validate_python(
            {keys[name]: changes[name] if name in changes else current.get(name) for name in model.model_fields}
        )
        clone = copy.copy(self)
        clone.__dict__.update({name: validated.__dict__[name] for name in model.model_fields})
        object.__setattr__(clone, "__pydantic_fields_set__", self.__pydantic_fields_set__ | changes.keys())
        return clone

    def to_item(self) -> dict[str, Any]:
        """The stored form (attribute names, encoded values, derived keys, type attribute)."""
        return schema_of(type(self)).encode(self)

    @classmethod
    def from_item(cls, item: Mapping[str, Any]) -> Self:
        """An instance from a stored item (see :meth:`dynamoxy.Model.from_item`).

        Raises:
            ItemDecodeError: The item does not fit the model, is a guard item of a unique value, or
                is another model's (its type attribute names another model of the table).
        """
        schema = schema_of(cls)
        schema.check_stored(item, read_with="{model}.from_item()")
        return schema.decode(item)

    def primary_key(self) -> dict[str, Any]:
        """The stored primary key of this instance (see :meth:`dynamoxy.Model.primary_key`)."""
        schema = schema_of(type(self))
        return schema.loaded_key(self) or schema.key_of(self)

    @classmethod
    def key(cls, *key: KeyValue[Self], **key_values: Never) -> dict[str, Any]:
        """A stored primary key from values (see :meth:`dynamoxy.Model.key`)."""
        return schema_of(cls).read_key(key, key_values, "key")

    @property
    def is_loaded(self) -> bool:
        """Whether this instance was read from or written to DynamoDB."""
        state = state_of(self)
        return state is not None and state.loaded


#: Names of the model API (methods and properties of ``PydanticModel``), which fields cannot take.
#: Pydantic's own names (``model_*``) are pydantic's to protect.
_MODEL_API = frozenset(
    name
    for klass in (PydanticModel, _Persistence)
    for name in vars(klass)
    if not name.startswith(("_", "model_")) and name != "copy"  # pydantic's own too
)


LIBRARY_BASES.update((BaseModel, PydanticModel))
