"""Changing one stored item by reading it, changing what was read and writing the difference (ADR 0057).

:class:`Edit` is what :meth:`dynamoxy.Repository.patch`, for a model with rules or hooks of the whole item, and
:meth:`dynamoxy.Repository.rewrite`, for each item, have in common: the item is given to a function, which
returns the instance to ``save()``, and a write that met another writer's starts over from the item as
stored then.

That ``save()`` is an ordinary one, hooks and overrides included, whose ``condition`` is that the item is still the
one that was read (:class:`Unchanged`). By it the repository also knows what was read, and writes only the
attributes that differ. An overridden ``save()`` may use the condition for any other write as well.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import random
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import stored_identity
from dynamoxy.errors import (
    ConditionalCheckFailedError,
    DynamoxyError,
    ItemAlreadyExistsError,
    TransactionCanceledError,
    TransactionConflictError,
    UniqueConstraintError,
    cancellation_reasons,
)
from dynamoxy.expressions import And, Condition, ExpressionBuilder, F, and_
from dynamoxy.schema import WRITE_ID_ATTRIBUTE

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping

    from dynamoxy.repository import Repository
    from dynamoxy.schema import ModelSchema, ModelState

__all__ = ["ATTEMPTS", "Edit", "Unchanged", "conflicts", "differences", "encoded", "render", "unchanged", "written_as"]

#: The most attributes compared to tell that an item is unchanged. DynamoDB takes 300 operators in an
#: expression: two for each attribute, and those of the caller's condition.
MAX_COMPARED = 100

#: The longest expression DynamoDB takes, in bytes.
_MAX_EXPRESSION = 4096

#: Times an item that other writers keep changing is written, each time from the item as stored
#: then, and the bounds of the random delay between them.
ATTEMPTS = 8
_BASE_DELAY = 0.005
_MAX_DELAY = 0.2


class Unchanged(Condition):
    """That an item is still the one an :class:`Edit` read, and the caller's own condition.

    A ``save()`` by the edit's repository of the very instance the edit made (:meth:`of`) writes what changed.
    For any other write, of a copy or in another table, it is a condition like others.
    """

    __slots__ = ("before", "edit", "item", "loaded", "planned", "refused", "state", "unread", "updated_at", "written")

    def __init__(
        self,
        edit: Edit[Any],
        before: dict[str, Any] | None,
        loaded: Mapping[str, Any],
        updated_at: Any,
        *,
        unread: bool = False,
    ) -> None:
        self.edit: Edit[Any] = edit
        #: What the instance says is stored, before the save.
        self.before: dict[str, Any] | None = before
        self.item: dict[str, Any] = edit.item
        self.state: ModelState | None = edit.state
        #: Attributes that are left as ``item`` has them while they would be stored so (see :meth:`Edit.run`).
        self.loaded: Mapping[str, Any] = loaded
        #: Whether ``item`` is not the one that was read, but what an instance says is stored: a request checks it.
        self.unread: bool = unread
        #: The value that ``updated_at`` keeps, if any.
        self.updated_at: Any = updated_at
        #: Whether the repository planned the save, and whether that was applied.
        self.planned: bool = False
        self.written: bool = False
        #: Whether the repository refused the save before anything was sent, as a hook had read the instance again.
        self.refused: bool = False

    @staticmethod
    def of(
        condition: Condition | None, repository: Repository[Any], state: ModelState | None, mode: str
    ) -> tuple[Unchanged | None, tuple[Condition, ...]]:
        """The edit that a write (``mode``) of the instance with ``state`` by ``repository`` is the save of, if any.

        And the conditions that an overridden ``save()`` added to the one it was given (``condition & other``).
        """
        if condition is None:  # most writes
            return None, ()
        parts = condition.parts if isinstance(condition, And) else (condition,)
        same = next((part for part in parts if isinstance(part, Unchanged)), None)
        if same is None or mode == "create" or same.written or state is None or state is not same.state:
            return None, ()
        if not repository.shares_table(same.edit.repository):
            return None, ()
        return same, tuple(part for part in parts if part is not same)

    def follow(self, item: dict[str, Any]) -> None:
        """A hook wrote or read the item through the instance, which holds ``item`` now: the save is a change of that."""
        self.before = self.item = self.edit.item = item
        self.unread = True

    def compile(self, builder: ExpressionBuilder) -> str:
        same = unchanged(self.edit.repository.schema, self.item)
        return (same if self.edit.condition is None else and_(same, self.edit.condition)).compile(builder)


class Edit[M]:
    """Reads, changes and writes one item, again from the start when another writer changed it meanwhile."""

    def __init__(
        self,
        repository: Repository[M],
        *,
        condition: Condition | None = None,
        check: Callable[[dict[str, Any]], object] | None = None,
        keep_updated_at: bool = False,
    ) -> None:
        self.repository = repository
        self.condition = condition
        #: Given the item that would be stored, before it is: it raises to refuse it.
        self.check = check
        self.keep_updated_at = keep_updated_at
        #: The state of the instance that was saved last, if any, and the item it is a change of.
        self.state: ModelState | None = None
        self.item: dict[str, Any] = {}
        #: Whether the item was written (what ``save()`` raised then came after it), and the item that left, if known.
        self.written = False
        self.left: dict[str, Any] | None = None
        #: The item was deleted (or is another model's by now): it stays so.
        self.gone = False

    async def run(
        self,
        item: dict[str, Any],
        change: Callable[[dict[str, Any]], Awaitable[tuple[M, dict[str, Any], Mapping[str, Any]] | None]],
    ) -> Exception | None:
        """Gives ``item`` (as stored) to ``change`` and saves the instance it returns.

        ``change`` returns two more: the item that its instance is a change of (the one given, unless it wrote
        the item itself), and attributes that the item holds in another form than the instance as loaded, with
        the stored form of the latter. Those are left alone unless they would be stored in a third form: nobody
        changed what an ``after_load`` hook masked. ``None``: there is nothing to save.

        Returns:
            What ``save()`` raised, unless reading the item again helps. What ``change`` raises, and a
            cancellation, is raised.
        """
        repository = self.repository
        schema = repository.schema
        key = schema.key_values(item)
        for attempt in itertools.count(1):
            self.state = None
            made = await change(item)
            if made is None:
                return None
            instance, self.item, loaded = made
            self.state = schema.state(instance)
            updated_at = schema.updated_at_field if self.keep_updated_at else None
            kept = None if updated_at is None else schema.adapter.get(instance, updated_at.name)
            if updated_at is not None and repository._elsewhere(self.state):
                with contextlib.suppress(Exception):  # the function wrote it to another table, which set a time
                    kept = schema.decode_attributes({updated_at.attribute: self.item[updated_at.attribute]})[
                        updated_at.name
                    ]
            unread = written_as(schema, self.item) != written_as(schema, item)
            same = Unchanged(self, repository._stored(instance), loaded, kept, unread=unread)
            try:
                await repository.save(instance, condition=same)
            except BaseException as error:
                self._note(same)
                if not isinstance(error, Exception):
                    raise
                if self.written or not isinstance(error, DynamoxyError) or not conflicts(error):
                    return error
                if same.refused:
                    return error  # the hook would replace the change again, and make its own writes again
                failure = error
            else:
                self._note(same)
                if self.left is None and not (same.planned and repository._stored(instance) is same.before):
                    await self._read_what_save_wrote(key)  # an overridden save() wrote in a way of its own
                return None
            if attempt > 1:
                await asyncio.sleep(random.uniform(0, min(_MAX_DELAY, _BASE_DELAY * 2**attempt)))  # noqa: S311
            now = await repository._get_raw(key)
            if now is None or repository._not_own(now):
                self.gone = True
                return None
            transient = isinstance(failure, TransactionConflictError) or "TransactionConflict" in _codes(failure)
            if not transient and stored_identity(now) == stored_identity(self.item):
                return failure  # the item is the one that was read: a condition of the caller's does not hold
            if attempt == ATTEMPTS:
                failure.add_note(
                    f"the item changed during each of {ATTEMPTS} attempts to change it. If no other writer changes it "
                    "that often, the function of rewrite(), a before_save hook or an overridden save() writes it "
                    "itself first: change the instance only (a function may also return None after writing the item "
                    "in another way)."
                )
                return failure
            item = now
        raise AssertionError("unreachable")

    def _note(self, same: Unchanged) -> None:
        """What the instance tells of the writes that the save made."""
        state = self.state
        assert state is not None
        if same.refused and not same.written:
            self.left, self.written = None, False  # what the instance holds was read or written by a hook
            return
        mine = self.repository.shares_table(state.repository)
        self.left = state.stored if mine and state.stored is not same.before and not state.behind else None
        self.written = same.written or self.left is not None or (mine and state.behind)

    async def _read_what_save_wrote(self, key: dict[str, Any]) -> None:
        """Reads the item that an overridden ``save()`` left, if it wrote it.

        Raises:
            WriteOutcomeUnknownError: The item could not be read.
        """
        try:
            now = await self.repository._get_raw(key)
        except DynamoxyError as error:
            self.written = True
            raise self.repository._applied_unread(error) from error
        if now is None or self.repository._not_own(now):
            self.gone = True
        elif stored_identity(now) != stored_identity(self.item):
            self.written, self.left = True, now


def conflicts(error: DynamoxyError) -> bool:
    """Whether a write failed because of another write of the item: reading the item again helps."""
    if isinstance(error, TransactionCanceledError):
        # (A condition that failed may be another item's: the item is found unchanged then, and the error raised.)
        return _codes(error) <= {"TransactionConflict", "ConditionalCheckFailed", "None"}
    return isinstance(error, (ConditionalCheckFailedError, TransactionConflictError)) and not isinstance(
        error, (UniqueConstraintError, ItemAlreadyExistsError)
    )


def _codes(error: DynamoxyError) -> set[str]:
    """Why a transaction was canceled (nothing for another error)."""
    if not isinstance(error, TransactionCanceledError):
        return set()
    return {reason.code for reason in cancellation_reasons(error)}


def written_as(schema: ModelSchema, item: Mapping[str, Any]) -> tuple[Any, ...]:
    """What tells the writes of an item apart: its write id, and its version."""
    version = schema.version_field
    return item.get(WRITE_ID_ATTRIBUTE), None if version is None else item.get(version.attribute)


def same_value(one: Any, other: Any) -> bool:
    """Whether two stored values are one to DynamoDB."""
    if type(one) is type(other) and isinstance(one, (str, bytes, bool, int)):  # most values, without a copy
        return one == other
    return stored_identity(one) == stored_identity(other)


def differences(
    schema: ModelSchema, base: Mapping[str, Any], item: Mapping[str, Any], *, keep_updated_at: bool = False
) -> tuple[list[str], bool]:
    """The attributes that a write of ``item`` over ``base`` changes, and whether that is worth a write.

    It is not when they are only those that every write changes: the write id, the version, ``updated_at``
    (an item that has no version or time yet gets one) and what templates make of these. With ``keep_updated_at``
    only the application changes the time.
    """
    changed = [name for name, value in item.items() if name not in base or not same_value(base[name], value)]
    changed += [name for name in base if name not in item]
    specs = (schema.version_field, None if keep_updated_at else schema.updated_at_field)
    automatic = {spec.name: spec.attribute for spec in specs if spec and base.get(spec.attribute) is not None}
    ignored = {WRITE_ID_ATTRIBUTE, *automatic.values()}
    left = [name for name in changed if name not in ignored]
    if left and automatic:
        derived = [
            spec
            for spec in schema._derived
            if spec.attribute in left
            and spec.template is not None
            and not automatic.keys().isdisjoint(spec.template.fields)
        ]
        if derived:  # as they would be rendered had the write not changed the version and the time
            try:
                before = schema.decode_values({**item, **{name: base[name] for name in automatic.values()}})
                ignored |= {
                    spec.attribute
                    for spec in derived
                    if spec.attribute in base and same_value(base[spec.attribute], schema.render_template(spec, before))
                }
            except Exception:  # noqa: BLE001, S110 - the old version or time does not decode: a change repairs it
                pass
    return changed, any(name not in ignored for name in left)


def encoded(schema: ModelSchema, instance: Any) -> dict[str, Any]:
    """The stored form, by attribute, of what ``instance`` holds (``None``: nothing), with templates rendered anew.

    A value that does not encode is left out.
    """
    values = dict(schema.values(instance))
    with contextlib.suppress(Exception):  # a value that a template cannot take
        values.update(schema.render_derived(values))
    forms: dict[str, Any] = {}
    for name, attribute, encode, _ in schema._encoders:
        with contextlib.suppress(Exception):  # codecs raise anything for an invalid value
            forms[attribute] = None if values.get(name) is None else encode(values[name])
    return forms


def unchanged(schema: ModelSchema, stored: Mapping[str, Any], first: Iterable[str] = ()) -> Condition:
    """The condition that an item is still ``stored``.

    It compares the write id (which every model write changes), the version and the time of the last update (which
    transactions and batch writes of dynamoxy before 0.9 changed without the write id), the attributes of ``first``
    (those the write changes), those of the model's fields, also the missing ones, and the other attributes
    ``stored`` has: up to :data:`MAX_COMPARED` of them, in this order. What it cannot see is an attribute no field
    declares that was added since by a write that left the write id: one that is not a model's, or any on a model with
    ``write_ids=False``. A write of the changed attributes leaves such an attribute alone. A version is one of the
    fields, and not enough by itself: applications that are not dynamoxy's do not change it.
    """
    assert schema.partition_key is not None
    unique = (spec.attribute for spec in schema.unique_fields)
    fields = schema.attributes
    told = (spec.attribute for spec in (schema.version_field, schema.updated_at_field) if spec is not None)
    names = dict.fromkeys((WRITE_ID_ATTRIBUTE, *told, *unique, *first, *fields, *stored))
    keys = schema._key_attribute_set
    parts: list[Condition] = [F(schema.partition_key.attribute).exists()]
    for name in [name for name in names if name not in keys][:MAX_COMPARED]:
        if name not in stored:
            parts.append(F(name).not_exists())
        elif stored[name] is None:
            parts.append(F(name).is_type("NULL"))
        else:
            parts.append(F(name) == stored[name])
    return and_(*parts)


def render(
    table_name: str,
    key: dict[str, Any],
    item: dict[str, Any],
    changed: Iterable[str],
    condition: Condition,
    *,
    standalone: bool = True,
) -> dict[str, Any]:
    """The operation that stores the ``changed`` attributes of ``item`` on ``condition``.

    An ``UpdateItem``, which leaves every other attribute alone; without changes, one that only checks the
    condition (in a transaction, a ``ConditionCheck``). When the changes do not fit into an expression, a put of the
    whole ``item`` on the same condition.
    """
    builder = ExpressionBuilder()
    sets = [f"{builder.name(name)} = {builder.value(item[name])}" for name in changed if name in item]
    removes = [builder.name(name) for name in changed if name not in item]
    sections = [f"{kind} {', '.join(parts)}" for kind, parts in (("SET", sets), ("REMOVE", removes)) if parts]
    expression = " ".join(sections) or None
    operation: dict[str, Any] = {"kind": "update", "key": key, "update_expression": expression}
    if expression is None and not standalone:
        operation = {"kind": "condition_check", "key": key}
    elif expression is not None and len(expression) > _MAX_EXPRESSION:
        builder = ExpressionBuilder()
        operation = {"kind": "put", "item": item}
    return {
        **operation,
        "table_name": table_name,
        "condition_expression": builder.condition(condition),
        "return_values_on_condition_check_failure": "ALL_OLD",
        **builder.arguments(),
    }
