"""Update actions made from data (ADR 0050).

They come from a dict of field values (:meth:`dynamoxy.Repository.patch`), or from what the
application changed on an instance (:func:`dynamoxy.changes`).

Both give one ``SET`` or ``REMOVE`` per field, of the whole field. Their values were validated here:
they are :class:`CheckedSet` actions, whose validators the planner of the update does not run a second
time (a validator that normalizes a value need not give the same result for its own).

Rules that need the whole item (model validators) and ``before_save`` hooks, which may change what is
stored (encrypt a field, normalize it), cannot run on a field's value alone. For models with either, both
functions go through :func:`_as_saved`: the actions store what a ``save()`` of the changed instance would,
and an item that the model could not read back is refused.
"""

from __future__ import annotations

import copy
import enum
import threading
from collections.abc import Awaitable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple

from dynamoxy._core import from_wire, to_wire
from dynamoxy._utils import MISSING, stored_identity
from dynamoxy.errors import FieldError, ItemDecodeError, ValidationError, validation_error
from dynamoxy.expressions import Path, UpdateAction, Value
from dynamoxy.models import _current_client
from dynamoxy.schema import schema_of, unreadable

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from dynamoxy._pydantic import PydanticModel
    from dynamoxy.models import Model
    from dynamoxy.repository import Repository
    from dynamoxy.schema import FieldSpec, ModelSchema

__all__ = [
    "ALL_FIELDS",
    "CREATED",
    "EMPTY_PATCH",
    "AllFields",
    "CheckedSet",
    "FirstSet",
    "Given",
    "changes",
    "missing_for_upsert",
    "patch_actions",
    "patched_actions",
    "whole_rules",
]


class AllFields(enum.Enum):
    """The type of :data:`ALL_FIELDS`."""

    ALL_FIELDS = "ALL_FIELDS"


#: ``fields=`` of ``patch()`` and ``patch_actions()`` for data that may change every field an update can
#: change, roles, balances and expiry times (``ttl()``) included: an administrator's form, a trusted service.
ALL_FIELDS: Final[Literal[AllFields.ALL_FIELDS]] = AllFields.ALL_FIELDS

#: Set while ``patch()`` calls ``update()`` without actions, which checks the item and returns it.
#: ``update()`` refuses such a call from anyone else: ``user.name = "Ada"; await user.update()``
#: would lose the change. Not an argument, which overrides of ``update()`` would have to know.
EMPTY_PATCH: ContextVar[bool] = ContextVar("dynamoxy_empty_patch", default=False)

#: The item that a patch creates, as an instance that its ``before_save`` hooks ran on, with the first action of
#: that patch, by which the planner knows its update. What the actions leave alone is as this instance has it:
#: the caller's instance still holds what a hook removed (a password it hashed), and so do defaults.
CREATED: ContextVar[tuple[UpdateAction, Any] | None] = ContextVar("dynamoxy_created", default=None)

#: How much of a name that is no field's error messages show: it comes from the request.
_SHOWN_NAME = 64

#: How much of one problem, and how many problems, the message of an error shows. ``.errors`` has them all.
_SHOWN_PROBLEM = 300
_SHOWN_PROBLEMS = 20


class CheckedSet(UpdateAction[Any]):
    """``SET`` of a value that its field validated already."""

    __slots__ = ()

    def __init__(self, path: Path[Any], encoded: Any) -> None:
        super().__init__("SET", path, Value(encoded))


class FirstSet(CheckedSet):
    """``SET`` of an immutable field that has no value yet: the update requires that it still has none."""

    __slots__ = ()


def _refusal(schema: ModelSchema, spec: FieldSpec) -> str | None:
    """Why no partial update may change ``spec`` (``None``: it may)."""
    if spec.role is not None:
        return "is a key attribute, which cannot change"
    if spec.template is not None:
        return "is derived from other fields: change those instead"
    if spec.name in schema._key_template_fields:
        return "is part of the key (a key template uses it), which cannot change"
    if spec.set_on_writes:
        return "is set automatically"
    if spec.immutable or spec.name in getattr(schema.adapter, "frozen", ()):
        return "is immutable"
    return None


type Fields = Iterable[Path[Any, Any] | str] | Literal[AllFields.ALL_FIELDS]


def _allowed(schema: ModelSchema, fields: Fields) -> set[str]:
    """The names of ``fields``: attributes of the model (``User.name``) or Python names."""
    if fields is ALL_FIELDS:
        return set(schema.fields)
    if isinstance(fields, (str, Path)):
        raise TypeError("fields= takes several fields: fields=[User.name, User.nickname]")
    names: set[str] = set()
    for field in fields:
        if isinstance(field, Path):
            spec = schema.attributes.get(str(field.elements[0])) if len(field.elements) == 1 else None
        else:
            spec = schema.fields.get(field)
        if spec is None:
            shown = field.shown() if isinstance(field, Path) else field
            raise ValueError(f"fields={shown!r} is not a field of {schema.model.__name__}")
        names.add(spec.name)
    return names


def _shown_name(key: object) -> str:
    """A key of the data as messages name it: names that are no identifiers are quoted, and long ones cut."""
    text = key if isinstance(key, str) else f"<{type(key).__name__}>"
    short = text if len(text) <= _SHOWN_NAME else f"{text[:_SHOWN_NAME]}..."
    return short if text.isidentifier() or not isinstance(key, str) else repr(short)


def _checked(schema: ModelSchema, spec: FieldSpec, value: Any) -> Any:
    """The stored form of ``value``, validated as an assignment of the field validates it.

    Pydantic validates the value as given (it may convert it, or run ``mode="before"`` validators
    first), and dynamoxy what comes out of it. The stored form shares nothing with ``value``.

    Raises:
        ValueError: The field refuses the value.
        TypeError: A nested object names something that is not a field.
        ArithmeticError: A number or datetime overflows its type.
        ValidationError: A nested object is invalid, or DynamoDB cannot store the value or key an
            index with it.
        RecursionError: The value is nested too deeply.
    """
    if spec.outside_validator is not None:
        value = spec.outside_validator(value)
    if value is None and not spec.optional:
        raise ValueError("must not be None (null): leave it out to keep the stored value")
    encoded = schema.encoding(spec)(spec.check(value))
    if encoded is not None:
        schema.check_key_values({spec.attribute: encoded})
    _check_readable(schema, spec, encoded)
    return encoded


def _check_readable(schema: ModelSchema, spec: FieldSpec, encoded: Any) -> None:
    """Refuses a value that would not read back, although it was valid as given.

    Its stored form may read as another value (``1.5`` as a ``Decimal`` in an ``Any`` field, an empty
    set as ``None``), which pydantic validates when the item is loaded; and nothing checked one that
    was changed in place inside a nested object.

    Raises:
        ValidationError: DynamoDB cannot store the value.
        ValueError: The value does not decode, or pydantic refuses what it decodes to.
    """
    validate = spec.outside_validator
    if encoded is None:
        empty = spec.empty()
        if validate is not None and empty is not MISSING:
            _validate_read(validate, empty)
        return
    try:
        read = schema.decode_values(_as_stored({spec.attribute: encoded}))
    except ItemDecodeError as error:
        raise ValueError(unreadable(error)) from None
    if validate is not None:
        _validate_read(validate, read[spec.name])


def _as_stored(item: Mapping[str, Any]) -> dict[str, Any]:
    """``item`` as DynamoDB returns it once it is stored (numbers as ``int`` or ``Decimal``), sharing nothing with it.

    Raises:
        ValidationError: DynamoDB cannot store a value of it.
    """
    return from_wire(to_wire(item))


def _validate_read(validate: Callable[[Any], Any], value: Any) -> None:
    try:
        validate(value)
    except ValueError as error:
        raise ValueError(f"could not be read back once stored: {error}") from None


def _set_or_remove(schema: ModelSchema, spec: FieldSpec, encoded: Any, *, first: bool = False) -> UpdateAction:
    path = schema._path(spec.attribute)
    if encoded is None:
        return path.remove()
    return FirstSet(path, encoded) if first else CheckedSet(path, encoded)


def _refused(schema: ModelSchema, errors: list[FieldError]) -> ValidationError:
    """One error of every problem. What comes from the data may be long: messages are cut, and show the first."""
    errors = [
        problem
        if len(problem.message) <= _SHOWN_PROBLEM
        else FieldError(problem.path, f"{problem.message[:_SHOWN_PROBLEM]}...", problem.value)
        for problem in errors
    ]
    shown = "; ".join(str(problem) for problem in errors[:_SHOWN_PROBLEMS])
    if len(errors) > _SHOWN_PROBLEMS:
        shown += f"; and {len(errors) - _SHOWN_PROBLEMS} more (see .errors)"
    return validation_error(f"{schema.model.__name__} cannot be updated: {shown}", errors)


@dataclass(slots=True)
class Given:
    """A field that the data names: the key that named it as messages show it, its value, and the stored form."""

    shown: str
    value: Any
    encoded: Any


def patch_actions(
    schema: ModelSchema, values: Mapping[str, Any], fields: Fields
) -> tuple[list[UpdateAction], dict[str, Given]]:
    """The update actions of a dict of field values, and what it gives, by field name.

    Raises:
        ValidationError: Every name that is refused and every value that is invalid (``.errors``).
    """
    if not isinstance(values, Mapping):
        if hasattr(values, "model_dump"):
            raise TypeError(
                f"a partial update takes a dict of field values, not a {type(values).__name__}: pass "
                "body.model_dump(exclude_unset=True), which leaves out what the request did not send"
            )
        problem = f"expected an object of field values, got {type(values).__name__}"
        raise _refused(schema, [FieldError("__model__", problem, values)])
    allowed = _allowed(schema, fields)
    aliases: Mapping[str, tuple[str, ...]] = getattr(schema.adapter, "aliases", {})
    actions: list[UpdateAction] = []
    errors: list[FieldError] = []
    given: dict[str, Given] = {}
    named: dict[str, str] = {}  # by field: the key that named it, also of values that are refused
    for key, value in values.items():
        shown = _shown_name(key)
        names = {key} & schema.fields.keys() if isinstance(key, str) else set()
        names.update(aliases.get(key, ()) if isinstance(key, str) else ())
        if len(names) != 1:
            problem = (
                f"names several fields ({', '.join(sorted(names))}), by name and by alias"
                if names
                else f"is not a field of {schema.model.__name__}"
            )
            errors.append(FieldError(shown, problem, value))
            continue
        spec = schema.fields[names.pop()]
        problem = _refusal(schema, spec)
        if problem is None and spec.name not in allowed:
            problem = "cannot be changed here"
        if problem is None and spec.name in named:
            problem = f"names the same field as {named[spec.name]}"
        if problem is not None:
            errors.append(FieldError(shown, problem, value))
            continue
        named[spec.name] = shown
        try:
            encoded = _checked(schema, spec, value)
        except (ValueError, TypeError, ArithmeticError) as error:
            errors.append(FieldError(shown, str(error), value))
        except RecursionError:
            errors.append(FieldError(shown, "is nested too deeply (DynamoDB stores at most 32 levels)", value))
        except ValidationError as error:
            # A key value's error is the field's own; a nested object's names its class and members.
            own = [problem.message for problem in error.errors if problem.path == spec.name]
            errors.append(FieldError(shown, own[0] if len(error.errors) == len(own) == 1 else str(error), value))
        else:
            given[spec.name] = Given(shown, value, encoded)
            actions.append(_set_or_remove(schema, spec, encoded))
    if errors:
        raise _refused(schema, errors)
    return actions, given


def missing_for_upsert(schema: ModelSchema, known: Iterable[str]) -> ValidationError | None:
    """The error of an upsert by key whose data leaves required fields without a value, if any.

    ``update()`` raises ``ValueError`` for it, a mistake of the call: here the values are data.
    """
    known = set(known)
    errors = [
        FieldError(spec.name, "is required: the item is created when it is missing")
        for spec in schema.fields.values()
        if spec.name not in known and _refusal(schema, spec) is None and not spec.has_default and not spec.optional
    ]
    return _refused(schema, errors) if errors else None


# ---- rules and hooks that need the whole item ---------------------------------------------------


def whole_rules(repository: Repository[Any]) -> str | None:
    """What a write of single fields would skip on this model, for messages (``None``: nothing)."""
    if repository.schema.validates_whole:
        return "validators that need the whole item"
    if repository.client.hooks.has("before_save", repository.model_class):
        return "before_save hooks"
    return None


def _read(schema: ModelSchema, item: dict[str, Any], repository: Repository[Any]) -> Any:
    """What a read of ``item`` gives, ``after_load`` hooks included.

    Raises:
        ItemDecodeError: The model cannot read it.
    """
    instance = schema._decode(item, item, repository)
    repository._run_after_load(instance)
    return instance


class _Held(NamedTuple):
    """A field's value on an instance: its stored form (``None``: none), and the value where that may tell more."""

    encoded: Any
    value: Any = MISSING


def _same(encode: Callable[[Any], Any], one: _Held, other: _Held) -> bool:
    """Whether a field holds the same value in both.

    Stored forms tell, but for a codec that gives another one each time (it encrypts with a nonce):
    then the values do, by ``==``.
    """
    if stored_identity(one.encoded) == stored_identity(other.encoded):
        return True
    if one.encoded is None or other.encoded is None or type(one.value) is not type(other.value):
        return False
    if one.value is MISSING or stored_identity(encode(other.value)) == stored_identity(other.encoded):
        return False
    return bool(one.value == other.value)


#: What a copy of an instance shares with it, as neither can be copied nor holds anything a hook could change.
_LOCKS: Final = (type(threading.Lock()), type(threading.RLock()))


def _copied(schema: ModelSchema, instance: Any) -> Any:
    """A deep copy for validators and hooks, which may change it in place without changing the instance.

    A lock that is an attribute of the instance is shared with it.

    Raises:
        TypeError: Something else cannot be copied. Shared, it could lead a hook to the caller's values: an
            index of the rows with a lock of its own, a generator, a queue.
    """
    try:
        return copy.deepcopy(instance)
    except Exception:  # noqa: BLE001 - whatever an object raises that refuses to be copied
        clone = copy.copy(instance)
    if clone is instance:
        raise TypeError(
            f"{schema.model.__name__}.__copy__() returned the instance itself, and before_save hooks and validators "
            "run on a copy of it: return a new instance, or change the instance and save() it"
        )
    memo: dict[int, Any] = {id(instance): clone}
    # Cached properties and private attributes may refer to objects in the fields: one memo keeps that so.
    others = (getattr(clone, f"__pydantic_{name}__", None) or {} for name in ("extra", "private"))
    for place in (vars(clone), *others):
        for name, value in place.items():
            if isinstance(value, _LOCKS):
                continue
            try:
                place[name] = copy.deepcopy(value, memo)
            except Exception as error:
                raise TypeError(
                    f"{schema.model.__name__}.{name} cannot be copied ({type(error).__name__}: {error}), and "
                    "before_save hooks and validators run on a copy of the instance: keep a lock in an attribute of "
                    "its own on the instance, give the class of the object a __deepcopy__(), or change the instance "
                    "and save() it"
                ) from error
    return clone


def _as_made(schema: ModelSchema, spec: FieldSpec, encoded: Any) -> _Held:
    """A default that the instance's read made (``ModelState.made``), with its value."""
    if encoded is None:
        return _Held(None)
    try:
        return _Held(encoded, schema.decode_values({spec.attribute: encoded})[spec.name])
    except Exception:  # noqa: BLE001 - codecs raise anything for an invalid default
        return _Held(encoded)


def _held(schema: ModelSchema, instance: Any, item: Mapping[str, Any]) -> dict[str, _Held]:
    """The values by attribute of an instance that a read of ``item`` gave.

    A value that does not encode (an invalid default) is left out. The value itself is noted, as a copy,
    where it encodes to something else than the item holds.
    """
    held: dict[str, _Held] = {}
    for name, attribute, encode, _ in schema._encoders:
        value = schema.adapter.get(instance, name)
        try:
            encoded = None if value is None else encode(value)
            told = encoded is None or stored_identity(encoded) == stored_identity(item.get(attribute))
            held[attribute] = _Held(encoded) if told else _Held(encoded, copy.deepcopy(value))
        except Exception:  # noqa: BLE001, S112 - codecs raise anything for a value of another type
            continue
    return held


def _as_saved(
    schema: ModelSchema,
    base: Mapping[str, Any],
    held: Mapping[str, _Held],
    candidate: Any,
    named: Mapping[str, str],
    repository: Repository[Any],
) -> list[UpdateAction]:
    """The actions that store ``candidate`` over the item ``base``, once its ``before_save`` hooks ran.

    They write the fields of ``named`` (with how messages call them), and those that the hooks or the
    validators changed with them (a slug made from the name). ``held`` is what the instance held before:
    a field that a hook only stores in another form each time (encrypted with a new nonce) reads back as
    that, and is left alone.

    Raises:
        ValidationError: A validator refuses the result, or the model could not read it back.
    """
    errors: list[FieldError] = []
    for check in schema.validators:
        try:
            check(candidate)
        except ValueError as error:
            errors.append(FieldError("__model__", str(error)))
    if errors:
        raise _refused(schema, errors)
    item = dict(base)
    encodings: dict[str, tuple[FieldSpec, Callable[[Any], Any], Any, Any]] = {}
    for name, attribute, encode, spec in schema._encoders:
        if spec.role is not None or spec.template is not None or spec.auto in ("updated_at", "version"):
            continue
        value = schema.adapter.get(candidate, name)
        try:
            encoded = None if value is None else encode(value)
            if name in named and value is not None:
                spec.check(value)
        except Exception as error:  # noqa: BLE001 - a hook set anything
            if name in named or attribute in held:
                errors.append(FieldError(named.get(name, name), str(error), value))
            continue
        encodings[attribute] = spec, encode, encoded, value
        if encoded is None:
            item.pop(attribute, None)
        else:
            item[attribute] = encoded
    if errors:
        raise _refused(schema, errors)
    try:
        back = _held(schema, _read(schema, _as_stored(item), repository), item)
    except ItemDecodeError as error:
        problems = [FieldError(named.get(problem.path, problem.path), problem.message) for problem in error.errors]
        raise _refused(
            schema, problems or [FieldError("__model__", f"the model could not read the item back: {error}")]
        ) from None
    actions: list[UpdateAction] = []
    for attribute, (spec, encode, encoded, value) in encodings.items():
        if spec.name not in named and (
            attribute not in back or attribute not in held or _same(encode, back[attribute], held[attribute])
        ):
            continue
        first = spec.immutable and base.get(attribute) is None  # filled once, as save() may
        if first and encoded is None:
            continue  # an empty set: there is nothing to store, and nothing stored
        if spec.name not in named and value is not None:
            try:
                spec.check(value)  # what a hook or a validator changed, as save() checks it
            except Exception as error:  # noqa: BLE001 - a hook set anything
                errors.append(FieldError(spec.name, str(error), value))
                continue
        actions.append(_set_or_remove(schema, spec, encoded, first=first))
    if errors:
        raise _refused(schema, errors)
    return actions


async def patched_actions(
    repository: Repository[Any],
    target: Any,
    given: Mapping[str, Given],
    base: dict[str, Any] | None,
) -> tuple[list[UpdateAction], Any]:
    """The actions of a patch for a model with rules or hooks of the whole item, and the changed instance.

    They are made for the item ``base``, as loading it, assigning the values and saving it would store them:
    ``after_load`` hooks, every validator on the changed instance, ``before_save`` hooks. ``None`` for ``base``:
    the patch creates the item.

    Raises:
        ItemDecodeError: The model cannot read the item as it is stored.
        ValidationError: The model refuses the changed item (``.errors``, by the names in the data).
    """
    schema = repository.schema
    instance = repository._own(target)
    if base is not None:
        loaded = _read(schema, copy.deepcopy(base), repository)
    elif instance is not None:
        loaded = _copied(schema, instance)  # an upsert creates the item with its other values
    else:
        loaded = None
    held = _held(schema, loaded, base) if base is not None else {}
    named = {name: entry.shown for name, entry in given.items()}
    # New values for each attempt: validators and hooks may change them in place.
    problems: list[FieldError]
    if getattr(schema.adapter, "replaced", None) is not None:
        adapter: Any = schema.adapter
        values = {name: copy.deepcopy(entry.value) for name, entry in given.items()}
        if loaded is not None:
            candidate, problems = adapter.replaced(loaded, values)
        else:
            candidate, problems = adapter.constructed({**_key_values(repository, target), **values})
        if problems:
            raise _refused(
                schema, [FieldError(named.get(one.path, one.path), one.message, one.value) for one in problems]
            )
    else:
        values = {
            name: schema.fields[name].codec.decode(None)
            if entry.encoded is None
            else schema.decode_values({schema.fields[name].attribute: copy.deepcopy(entry.encoded)})[name]
            for name, entry in given.items()
        }
        if loaded is not None:
            candidate = loaded
            for name, value in values.items():
                schema.adapter.set(candidate, name, value)
        else:
            made = {spec.name: _initial(spec) for spec in schema.fields.values() if not spec.default_factory_takes_data}
            made.update(_key_values(repository, target))
            made.update(values)
            schema._fill_value_defaults(made)
            candidate = schema.adapter.load(made)
    hooks = repository.client.hooks
    if hooks.has("before_save", repository.model_class):
        await hooks.run("before_save", candidate, repository._context("update"))
    if base is None:
        # Every field is new: the defaults that the validators and hooks saw are the ones stored.
        for spec in schema.fields.values():
            given_by_key = spec.name in schema._key_template_fields
            if not given_by_key and not spec.set_on_writes and schema.adapter.get(candidate, spec.name) is not None:
                named.setdefault(spec.name, spec.name)
    item = base if base is not None else repository._write_key(target)
    return _as_saved(schema, item, held, candidate, named, repository), candidate


def _key_values(repository: Repository[Any], target: Any) -> dict[str, Any]:
    """The field values that a key gives."""
    return {**repository._key_field_values(target), **repository._field_values_of(target)}


def _initial(spec: FieldSpec) -> Any:
    """The value of a field that nothing gives, in a new native instance."""
    if spec.set_on_writes or spec.template is not None:
        return None
    value = spec.initial()
    return None if value is MISSING else value


# ---- the changes of an instance -----------------------------------------------------------------


def changes[M: Model | PydanticModel](instance: M) -> list[UpdateAction[M]]:
    """The update actions that make the stored item hold what the application changed on ``instance``.

    For partial updates of a large item, or of one that others write too::

        user = await users.get_or_raise(User.user_id.eq("u1"))
        user.name = "Ada"
        user.tags.add("vip")
        if changed := dynamoxy.changes(user):
            await user.update(*changed)  # SET name, tags: the other fields are not written

    A field counts as changed when its value is not the one that a read of the item as loaded
    gives, also when a list, set, dict or nested model was changed in place. Each action sets (or
    removes) the whole field; fields that did not change are not written, so what other writers
    did to them stays. ``created_at``, ``updated_at``, ``version`` and derived attributes follow
    in the update itself. The list is empty when nothing changed.

    The actions store what ``save()`` would: changed values are validated, model validators
    included, and the ``before_save`` hooks run, on a copy of the instance. What they change with
    the fields the application changed (an encrypted field, a slug made from the name) is
    included.

    Raises:
        RuntimeError: The instance is not bound to a repository (it was unpickled), and no client is set
            (``dynamoxy.use()``): the client's hooks are unknown.
        ValueError: The instance was not loaded (it has no stored item to compare with, or holds
            only the fields a projection read), or its key or the stored value of an immutable field changed.
        ValidationError: A changed value is invalid (``.errors`` lists every problem), or the model
            could not read the result back.
        TypeError: The model has an asynchronous ``before_save`` hook, which this function cannot
            run: ``save()`` or ``patch()`` can.
    """
    schema = schema_of(type(instance))
    name = schema.model.__name__
    state = schema.state(instance)
    if state is None or state.stored is None:
        raise ValueError(
            f"dynamoxy.changes() of a {name}: this instance holds only the fields a projection read "
            "(project(..., as_model=True)): name the changes in update(...), or refresh() it before changing it"
            if state is not None and state.partial
            else f"dynamoxy.changes() of a {name} that was not loaded: there is no stored item to compare it with; "
            "create() or save() it"
        )
    repository = state.repository
    if repository is None:
        client = _current_client()
        if client is None:
            raise RuntimeError(
                f"dynamoxy.changes() of a {name}: this instance is not bound to a repository (unpickled, or made by "
                "from_item()), so the hooks of its client are unknown, and one may encrypt or decrypt a field: call it "
                "inside `with dynamoxy.use(client):`, or set the client once with dynamoxy.set_default_client(client)"
            )
        repository = client.model(type(instance))
    stored = state.stored
    if schema.addresses(stored, schema.key_of(instance)) is None:
        raise ValueError(
            f"{name}: the key of this instance changed since it was loaded, and DynamoDB cannot change keys: write "
            "the new item from a copy (create(instance.copy())) and delete the old one"
        )
    # Defaults that each read makes anew (uuid4) are compared with those that this instance's read made.
    made = state.made[1] if state.made is not None and state.made[0] is stored else {}
    as_read: dict[str, _Held] | None = None
    actions: list[UpdateAction[M]] = []
    named: dict[str, str] = {}
    held_values: dict[str, _Held] = {}
    errors: list[FieldError] = []
    for field, attribute, encode, spec in schema._encoders:
        if spec.role is not None or spec.template is not None or spec.auto in ("updated_at", "version"):
            continue
        held = schema.adapter.get(instance, field)
        try:
            value = None if held is None else encode(held)
        except Exception as error:  # noqa: BLE001 - a codec given a value (changed in place) of another type
            try:
                spec.validate(held)
            except (ValueError, TypeError, ValidationError) as refused:
                errors.append(FieldError(field, str(refused), held))
            else:
                errors.append(FieldError(field, f"cannot be stored: {error}", held))
            continue
        held_values[attribute] = now = _Held(value, held)
        identity = stored_identity(value)
        if identity == stored_identity(stored.get(attribute)):
            continue
        if attribute in made and _same(encode, now, _as_made(schema, spec, made[attribute])):
            continue
        if as_read is None:
            try:
                as_read = _held(schema, _read(schema, stored, repository), stored)
            except ItemDecodeError:
                as_read = {}  # converted by the application: everything it holds is a change
        # (An attribute that as_read lacks could not be read: the instance's value is a change, None too.)
        same = attribute in as_read and _same(encode, now, as_read[attribute])
        if same or (value is None and spec.set_on_writes):
            continue
        first = spec.immutable and stored.get(attribute) is None
        if spec.immutable and not first:
            raise ValueError(f"{name}.{spec.name} is immutable: an update cannot change it")
        try:
            spec.validate(held)
            _check_readable(schema, spec, value)
        except (ValueError, TypeError, ValidationError) as error:
            errors.append(FieldError(field, str(error), held))
            continue
        named[field] = field
        actions.append(_set_or_remove(schema, spec, value, first=first))
    if errors:
        raise _refused(schema, errors)
    hooked = repository.client.hooks.has("before_save", type(instance))
    if not actions or not (hooked or schema.validates_whole):
        return actions
    candidate = _copied(schema, instance)
    if hooked:
        _run_before_save(schema, candidate, repository)
    return _as_saved(schema, stored, held_values, candidate, named, repository)


def _run_before_save(schema: ModelSchema, instance: Any, repository: Repository[Any]) -> None:
    """Runs the ``before_save`` hooks as ``save()`` does.

    Raises:
        TypeError: One of them is asynchronous.
    """
    calls: list[Any] = [lambda hook=hook: hook(instance) for hook in schema.hooks.get("before_save", ())]
    context = repository._context("update")
    calls += [
        lambda hook=hook: hook(instance, context)
        for hook in repository.client.hooks.matching("before_save", type(instance))
    ]
    for call in calls:
        result = call()
        if isinstance(result, Awaitable):
            close = getattr(result, "close", None)
            if close is not None:
                close()
            raise TypeError(
                f"dynamoxy.changes() of a {schema.model.__name__}: a before_save hook is asynchronous, and what it "
                "stores is only known once it ran: save() the instance, or patch() the item"
            )
