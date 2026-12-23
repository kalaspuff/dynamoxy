"""Update actions made from data (ADR 0050).

They come from a dict of field values (:meth:`dynamoxy.Repository.patch`), or from what the
application changed on an instance (:func:`dynamoxy.changes`).

Both give one ``SET`` or ``REMOVE`` per field, of the whole field. Their values were validated here,
once: they are :class:`CheckedSet` actions, whose validators the planner of the update does not run
a second time (a validator that normalizes a value need not give the same result for its own).
"""

from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from dynamoxy._core import to_wire
from dynamoxy._utils import stored_identity
from dynamoxy.errors import FieldError, ItemDecodeError, ValidationError, validation_error
from dynamoxy.expressions import Path, UpdateAction, Value
from dynamoxy.schema import schema_of

if TYPE_CHECKING:
    from collections.abc import Iterable

    from dynamoxy._pydantic import PydanticModel
    from dynamoxy.models import Model
    from dynamoxy.schema import FieldSpec, ModelSchema, ModelState

__all__ = ["EMPTY_PATCH", "CheckedSet", "changes", "missing_for_upsert", "patch_actions"]

#: Set while ``patch()`` calls ``update()`` without actions, which checks the item and returns it.
#: ``update()`` refuses such a call from anyone else: ``user.name = "Ada"; await user.update()``
#: would lose the change. Not an argument, which overrides of ``update()`` would have to know.
EMPTY_PATCH: ContextVar[bool] = ContextVar("dynamoxy_empty_patch", default=False)

#: How much of a name that is no field's error messages show: it comes from the request.
_SHOWN_NAME = 64


class CheckedSet(UpdateAction[Any]):
    """``SET`` of a value that its field validated already."""

    __slots__ = ()

    def __init__(self, path: Path[Any], encoded: Any) -> None:
        super().__init__("SET", path, Value(encoded))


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


def _allowed(schema: ModelSchema, fields: Iterable[Path[Any, Any] | str]) -> set[str]:
    """The names of ``fields``: attributes of the model (``User.name``) or Python names."""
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
    first), and dynamoxy what comes out of it.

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
    encoded = spec.codec.encode(spec.check(value))
    if encoded is not None:
        schema.check_key_values({spec.attribute: encoded})
        to_wire({spec.attribute: encoded})  # what cannot be sent is refused here, by its field's name
    return encoded


def _set_or_remove(schema: ModelSchema, spec: FieldSpec, encoded: Any) -> UpdateAction:
    path = schema._path(spec.attribute)
    return path.remove() if encoded is None else CheckedSet(path, encoded)


def _refused(schema: ModelSchema, errors: list[FieldError]) -> ValidationError:
    return validation_error(
        f"{schema.model.__name__} cannot be updated: " + "; ".join(str(problem) for problem in errors), errors
    )


def patch_actions(
    schema: ModelSchema, values: Mapping[str, Any], fields: Iterable[Path[Any, Any] | str] | None = None
) -> tuple[list[UpdateAction], set[str]]:
    """The update actions of a dict of field values, and the names of the fields they set.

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
    allowed = _allowed(schema, fields) if fields is not None else None
    aliases: Mapping[str, tuple[str, ...]] = getattr(schema.adapter, "aliases", {})
    actions: list[UpdateAction] = []
    errors: list[FieldError] = []
    given: dict[str, str] = {}  # by field: the key that named it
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
        if problem is None and allowed is not None and spec.name not in allowed:
            problem = "cannot be changed here"
        if problem is None and spec.name in given:
            problem = f"names the same field as {given[spec.name]}"
        if problem is not None:
            errors.append(FieldError(shown, problem, value))
            continue
        given[spec.name] = shown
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
            actions.append(_set_or_remove(schema, spec, encoded))
    if errors:
        raise _refused(schema, errors)
    return actions, set(given)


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


def _as_read(schema: ModelSchema, state: ModelState) -> dict[str, Any]:
    """The stored form of the values that a read of the stored item gives, ``after_load`` hooks included.

    It differs from the stored item where a read does: another text of the same datetime, a default
    of an attribute that is missing, what a pydantic validator or an ``after_load`` hook changes
    (a hook that decrypts a field, whose plain text must not look like a change).
    """
    assert state.stored is not None
    try:
        instance = schema.decode(state.stored)
    except ItemDecodeError:
        return {}  # converted by the application: everything it holds is a change
    if state.repository is not None:
        state.repository._run_after_load(instance)
    else:
        for hook in schema.hooks.get("after_load", ()):
            hook(instance)
    read: dict[str, Any] = {}
    for name, attribute, encode, _ in schema._encoders:
        value = schema.adapter.get(instance, name)
        try:
            read[attribute] = None if value is None else encode(value)
        except Exception:  # noqa: BLE001, S112 - an invalid default: the instance holds one too, which changes() reports
            continue
    return read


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

    Changed values are validated as ``save()`` validates them, model validators included. The
    ``before_save`` hooks do not run: the update runs its own.

    Raises:
        ValueError: The instance was not loaded (it has no stored item to compare with, or holds
            only the fields a projection read), or its key or an immutable field changed.
        ValidationError: A changed value is invalid (``.errors`` lists every problem).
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
    stored = state.stored
    if schema.addresses(stored, schema.key_of(instance)) is None:
        raise ValueError(
            f"{name}: the key of this instance changed since it was loaded, and DynamoDB cannot change keys: write "
            "the new item from a copy (create(instance.copy())) and delete the old one"
        )
    # Defaults that each read makes anew (uuid4) are compared with those that this instance's read made.
    made = state.made[1] if state.made is not None and state.made[0] is stored else {}
    as_read: dict[str, Any] | None = None
    actions: list[UpdateAction[M]] = []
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
        identity = stored_identity(value)
        if identity == stored_identity(stored.get(attribute)):
            continue
        if attribute in made and identity == stored_identity(made[attribute]):
            continue
        if as_read is None:
            as_read = _as_read(schema, state)
        # (An attribute that as_read lacks could not be read: the instance's value is a change, None too.)
        same = attribute in as_read and identity == stored_identity(as_read[attribute])
        if same or (value is None and spec.set_on_writes):
            continue
        if spec.immutable:
            raise ValueError(f"{name}.{spec.name} is immutable: an update cannot change it")
        try:
            spec.validate(held)
        except (ValueError, TypeError, ValidationError) as error:
            errors.append(FieldError(field, str(error), held))
            continue
        actions.append(_set_or_remove(schema, spec, value))
    if actions and not errors:  # model validators read valid values, as in save()
        for check in schema.validators:
            try:
                check(instance)
            except ValueError as error:
                errors.append(FieldError("__model__", str(error)))
    if errors:
        raise _refused(schema, errors)
    return actions
