"""Refuses markers and options of a field that would have no effect.

A ``Unique()`` that nothing reads, a second codec or a ``max_length`` of a number would leave the application
with less than its model says, without an error. Each is a ``TypeError`` that says what to write instead.
"""

from __future__ import annotations

import typing
from collections.abc import Sized
from typing import TYPE_CHECKING, Any, Literal

from dynamoxy import codecs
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

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from dynamoxy.schema import FieldSpec

__all__ = ["check_effects", "check_native_markers", "check_pydantic_markers", "without_effect_nested"]

#: What declares the same for a field of a native model.
_SPECIFIERS: dict[type[Any], str] = {
    PartitionKey: "partition_key()",
    SortKey: "sort_key()",
    Unique: "field(unique=True)",
    AttributeName: "field(attribute_name=...)",
    Template: "field(template=...)",
    FromKey: "field(from_key=...)",
    CreatedAt: "created_at()",
    UpdatedAt: "updated_at()",
    Version: "version()",
    TTL: "ttl()",
}

#: Codecs of values without a length.
_WITHOUT_LENGTH: tuple[type[Any], ...] = (
    codecs.IntCodec,
    codecs.FloatCodec,
    codecs.DecimalCodec,
    codecs.BoolCodec,
    codecs.DateTimeCodec,
    codecs.DateCodec,
    codecs.TimedeltaCodec,
    codecs.UUIDCodec,
)
#: Codecs of values that are no text either.
_WITHOUT_TEXT = (
    *_WITHOUT_LENGTH,
    codecs.BytesCodec,
    codecs.ListCodec,
    codecs.SetCodec,
    codecs.DictCodec,
    codecs.DocumentCodec,
)


def _markers(annotation: Any, seen: set[int]) -> Iterator[Any]:
    """The ``Annotated`` metadata anywhere in ``annotation``: in unions, type aliases, lists, ..."""
    if isinstance(annotation, typing.TypeAliasType):
        if id(annotation) not in seen:  # an alias may name itself (JsonValue)
            seen.add(id(annotation))
            try:
                value = annotation.__value__
            except NameError:  # it names a class declared later: the schema, built on first use, checks again
                return
            yield from _markers(value, seen)
        return
    origin = typing.get_origin(annotation)
    if origin is Literal:
        return
    arguments = typing.get_args(annotation)
    if origin is typing.Annotated:
        yield from arguments[1:]
        arguments = arguments[:1]
    elif isinstance(origin, typing.TypeAliasType):  # Alias[int]
        yield from _markers(origin, seen)
    for argument in arguments:
        yield from _markers(argument, seen)


def _check_instance(marker: Any, where: str) -> None:
    if isinstance(marker, type) and (marker in _SPECIFIERS or marker is codecs.UseCodec):
        raise TypeError(
            f"{where}: Annotated[..., {marker.__name__}] has no effect, since that is the class of the marker: "
            f"write {marker.__name__}(...)"
        )


def check_native_markers(annotation: Any, where: str) -> None:
    """Refuses the markers of pydantic models in the annotation of a native model's field.

    Raises:
        TypeError: There is one, or a marker's class.
    """
    for marker in _markers(annotation, set()):
        _check_instance(marker, where)
        specifier = _SPECIFIERS.get(type(marker))
        if specifier is not None:
            raise TypeError(
                f"{where}: {type(marker).__name__}() is a marker for pydantic models and has no effect in a "
                f"dynamoxy.Model: declare the field with {specifier}"
            )


def check_pydantic_markers(metadata: list[Any], annotation: Any, default: Any, where: str) -> None:
    """Refuses markers that do not stand at the outside of a pydantic field's annotation, and native specifiers.

    ``annotation`` is what pydantic leaves of it once it took the outer ``Annotated`` off, whose ``metadata`` it keeps.

    Raises:
        TypeError: There is one, or a marker's class.
    """
    if isinstance(default, FieldPath):
        raise TypeError(
            f"{where}: field(), partition_key(), created_at() and the like declare fields of a dynamoxy.Model and have "
            "no effect in a pydantic model: use the markers, as in Annotated[str, dynamoxy.Unique()]"
        )
    for marker in metadata:
        _check_instance(marker, where)
    for marker in _markers(annotation, set()):
        _check_instance(marker, where)
        if type(marker) in _SPECIFIERS:
            name = type(marker).__name__
            raise TypeError(
                f"{where}: {name}() has no effect inside `| None`, a list or a `type` alias: write it at the "
                f"outside of the field's annotation, as in Annotated[X | None, {name}(...)]"
            )


def check_effects(spec: FieldSpec, where: str) -> None:
    """Refuses constraints and options that nothing would check.

    Raises:
        TypeError: There is one.
    """
    constraints = spec.constraints
    given = [name for name, value in vars(constraints).items() if value is not None]
    if spec.template is not None:
        if spec.validators:
            given.append("validators")
        if spec.immutable and spec.role is None:
            given.append("immutable")
        if given:
            raise TypeError(
                f"{where}: {given[0]}= has no effect on a field with a template, whose value is made of other fields: "
                "give it to those"
            )
        return
    codec = spec.codec.inner if isinstance(spec.codec, codecs.OptionalCodec) else spec.codec
    kind = type(codec)
    # An enum has the length and the text of its class: an IntEnum has none, a StrEnum has both.
    members = codec.enum_type if isinstance(codec, codecs.EnumCodec) else str
    if (constraints.min_length is not None or constraints.max_length is not None) and (
        kind in _WITHOUT_LENGTH or not issubclass(members, Sized)
    ):
        option = "min_length" if constraints.min_length is not None else "max_length"
        raise TypeError(f"{where}: {option}= has no effect on {codec.describe()}, which has no length")
    if constraints.pattern is not None and (kind in _WITHOUT_TEXT or not issubclass(members, str)):
        raise TypeError(f"{where}: pattern= has no effect on {codec.describe()}, which is no text")


def without_effect_nested(model: Any) -> tuple[str, str] | None:
    """A field of ``model`` with an option that has no effect in objects nested in an item, and that option.

    The model of a table may be nested as the copy of one of its items, in which its own options say nothing: only
    ``from_key`` counts then, whose fields could not be read.
    """
    paths = getattr(model, "__dynamoxy_fields__", None)
    declared: Mapping[str, Mapping[str, Any]]
    if paths is not None:
        declared = {name: path._options for name, path in paths.items()}
    else:
        from dynamoxy._pydantic import _field_options

        declared = {name: _field_options(info, model, name) for name, info in model.model_fields.items()}
    options = getattr(model, "__dynamoxy_options__", None)
    own_items = options is not None and options.table is not None and not options.abstract
    for name, given in declared.items():
        if given.get("from_key"):
            return name, "from_key"
        if own_items:
            continue
        if given.get("role") is not None:
            return name, f"{given['role']}_key()"
        if given.get("auto") is not None:
            return name, f"{given['auto']}()"
        for option in ("unique", "immutable"):
            if given.get(option):
                return name, f"{option}=True"
    return None
