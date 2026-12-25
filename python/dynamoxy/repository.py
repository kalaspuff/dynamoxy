"""Repositories: typed persistence for one model class.

::

    users = client.model(User)  # or a subclass with domain queries
    await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    user = await users.get(User.user_id.eq("u1"))
    await users.update(user, User.visits.add(1))
    async for user in users.query(User.email.eq("ada@example.com"), index=User.by_email):
        ...

Subclass :class:`Repository` to collect the queries of a model in one place::

    class UserRepository(dynamoxy.Repository[User]):
        async def by_email(self, email: str) -> User | None:
            return await self.query(User.email.eq(email), index=User.by_email).first()

Write semantics:

* ``create`` fails with :class:`ItemAlreadyExistsError` if the key exists.
* ``put`` replaces whatever is stored under the key.
* ``save`` is ``put`` with optimistic locking for models with a ``version()`` field: it fails
  with :class:`VersionConflictError` when the stored version is not the one the instance was
  loaded with (for new instances: when the key exists).
* ``update`` changes attributes in place (``SET``/``ADD``/``REMOVE``/``DELETE``) and returns
  the new state; the item must exist unless ``upsert=True``.
* ``patch`` is an ``update`` from a dict of field values (a PATCH request's body), which refuses
  names and values that no request may write.
* ``delete`` removes the item and returns what was deleted.

Every write maintains ``created_at``/``updated_at``/``version`` fields, derived (templated)
attributes, and unique guard items, and runs the lifecycle hooks.

Instances remember the repository that last read or wrote them, so they can persist themselves
through it: ``await user.save()`` is ``await users.save(user)``, ``await user.increment(User.visits)``
is ``await users.update(user, User.visits.increment())``, and ``delete()``, ``update(...)``,
``add(...)``, ``decrement(...)`` and ``refresh()`` work the same way, overrides of repository
subclasses included.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import functools
import hashlib
import itertools
import os
import random
import re
import types
import typing
import weakref
from collections.abc import AsyncIterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, Never, overload

from dynamoxy import _core
from dynamoxy._deleting import DeleteMany
from dynamoxy._editing import Edit, Unchanged, differences, encoded, render, same_value, unchanged
from dynamoxy._keyparsing import what_is_lost
from dynamoxy._patching import (
    EMPTY_PATCH,
    AllFields,
    CheckedSet,
    FirstSet,
    Given,
    missing_for_upsert,
    patch_actions,
    patched,
    read_back,
    whole_rules,
)
from dynamoxy._rewriting import MAX_SEGMENTS, Rewrite, decode_rewrite_cursor
from dynamoxy._utils import MISSING, maybe_await, stored_identity
from dynamoxy.client import renewed_deadline
from dynamoxy.codecs import AnyCodec, Codec, IntCodec, OptionalCodec, RootModelCodec
from dynamoxy.constraints import (
    GUARD_PREFIX,
    MissingGuard,
    OrphanedGuard,
    UniqueRepair,
    UniqueReport,
    audit,
    guard_item,
    guard_key,
    is_guard,
    key_types,
)
from dynamoxy.errors import (
    ConditionalCheckFailedError,
    DynamoxyError,
    FieldError,
    ItemAlreadyExistsError,
    ItemDecodeError,
    ItemNotFoundError,
    TransactionCanceledError,
    UniqueConstraintError,
    ValidationError,
    VersionConflictError,
    WriteOutcomeUnknownError,
    cancellation_reasons,
    check_item_size,
    condition_failed,
    item_too_large,
    unprocessed_items_error,
    validation_error,
)
from dynamoxy.events import EventKind
from dynamoxy.expressions import (
    Arithmetic,
    Condition,
    ExpressionBuilder,
    F,
    IfNotExists,
    KeyValue,
    ListAppend,
    Path,
    UpdateAction,
    Value,
    and_,
    as_condition,
    operand_roots,
    or_,
    stored_literals,
    with_literals,
)
from dynamoxy.query import (
    ItemCheck,
    Query,
    QueryKeys,
    Scan,
    check_decode_error_handler,
    cursor_error,
    emit_decode_error,
)
from dynamoxy.schema import (
    _EMPTY_FACTORIES,
    WRITE_ID_ATTRIBUTE,
    EntityClaims,
    FieldSpec,
    IndexSpec,
    ModelSchema,
    ModelState,
    _copied,
    _KnownValues,
    _makes_value,
    at_steps,
    invalid_given,
    member_field,
    prefix_of,
    prefixed_models,
    registry_generation,
    rules_at,
    schema_of,
    stores_guards,
    unreadable_document,
    unreadable_value,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Generator, Iterable, Sequence
    from collections.abc import Set as AbstractSet

    from dynamoxy._rewriting import Place
    from dynamoxy.client import Client
    from dynamoxy.query import DecodeErrorHandler
    from dynamoxy.results import RewriteResult
    from dynamoxy.schema import GlobalIndex, HookPoint, LocalIndex, _Left
    from dynamoxy.table import Table

__all__ = ["Repository"]

type WriteMode = Literal["create", "put", "save"]
#: An update expression as rendered: (expression, names, values).
type _RenderedUpdate = tuple[str | None, dict[str, str], dict[str, Any]]

# Times a write whose own conditions failed because other writers changed the item meanwhile is
# planned again (see Repository._execute_replanning), and the bounds of the random delay before
# each time after the first.
_REPLANS = 10
_REPLAN_BASE_DELAY = 0.005
_REPLAN_MAX_DELAY = 0.2

#: Native method, operation name and ``ReturnValues`` of the single operation of a plan, by kind.
_SINGLE_OPERATIONS = {
    "put": ("put_item", "PutItem", "NONE"),
    "update": ("update_item", "UpdateItem", "ALL_NEW"),
    "delete": ("delete_item", "DeleteItem", "ALL_OLD"),
}


_NO_ACTIONS = (
    "update() needs at least one action, e.g. User.visits.add(1) (dynamoxy.changes() gives none when nothing changed)"
)


def utcnow() -> datetime:
    """The current time in UTC (what ``created_at``/``updated_at`` fields receive)."""
    return datetime.now(UTC)


def new_version(seed: str | None = None) -> str:
    """A version token (64 bits as hex text) for a model's ``version()`` field.

    A new one on every write: unlike a counter, it never repeats, so an instance loaded before an
    item was overwritten (also by a ``put()`` of an instance that was not loaded) or deleted and
    created again never passes its version check (ADR 0022). Random, unless a ``seed`` derives it:
    the operations of a transaction with an idempotency token derive theirs from the token, so
    that the transaction planned again with the token sends the same request.
    """
    if seed is None:
        return os.urandom(8).hex()
    return hashlib.sha256(seed.encode()).hexdigest()[:16]


def _same_version(stored: Any, version: Any) -> bool:
    """Whether ``stored`` is the ``version`` of an update, or the one that a later attempt of it stored.

    The attempts of an update differ in the last two digits (``renewed_version`` in ``client.rs``): an
    update applied twice must not put its version back over another writer's (ADR 0022).
    """
    return isinstance(stored, str) and isinstance(version, str) and stored[:-2] == version[:-2]


def new_write_id(seed: str | None = None) -> str:
    """An id for one write (64 bits as hex text), stored in the item's ``_wid``.

    From the operating system's random source: ids of different processes never follow one
    seeded sequence (an application may seed ``random``). Unless a ``seed`` derives it: the
    operations of a transaction derive theirs from its client request token, so that the
    transaction planned again with an idempotency token sends the same request (ADR 0036).
    """
    if seed is None:
        return os.urandom(8).hex()
    return hashlib.sha256(f"wid#{seed}".encode()).hexdigest()[:16]


def _model_of_class(cls: type[Any]) -> type[Any] | None:
    """The model of a repository class, inherited too.

    It is the class's ``model``, or ``Model`` of a ``Repository[Model]`` base (also of a generic
    subclass of ``Repository``).
    """
    for klass in cls.__mro__:
        declared = klass.__dict__.get("model")
        if isinstance(declared, type):
            return declared
        for base in types.get_original_bases(klass) if "__orig_bases__" in klass.__dict__ else ():
            origin = typing.get_origin(base)
            arguments = typing.get_args(base)
            generic = isinstance(origin, type) and issubclass(origin, Repository) and len(arguments) == 1
            if generic and isinstance(arguments[0], type):
                return arguments[0]
    return None


#: Of how many values that its own writes may have left in an item an instance looks for the stored one.
_OWN_VALUES = 50

#: How many writes of an instance are kept that no later one settles.
_LOOSE_WRITES = 5
#: How many puts under way an instance knows the changes of whose hooks: of more, the first ones are not undone.
_UNDER_WAY = 100

#: How many unsettled writes an instance keeps, which its next write checks (ADR 0044, ADR 0046).
_PENDING_WRITES = 20


def _same_stored(one: Mapping[str, Any], other: Mapping[str, Any], name: str) -> bool:
    """Whether two stored items hold the same value in an attribute, or both have none."""
    if name in one and name in other:
        return same_value(one[name], other[name])
    return name not in one and name not in other


#: What an instance held when a write of the whole of it was called: ``ModelState.reads``, the values by name (not
#: copies), ``ModelState.last`` and ``ModelState.gave()``. Taken for each such step of a transaction: a plain tuple.
type _Held = tuple[object, dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]


class _Basis:
    """What an instance held as a write of it was called, and what that write stores (ADR 0066).

    An answer goes by it: which changes of the application's its item holds, and whether another item came first.
    """

    __slots__ = (
        "actions",
        "at",
        "base",
        "beside",
        "called",
        "checked",
        "exact",
        "fell",
        "found",
        "hooked",
        "item",
        "left",
        "made_on",
        "reads",
        "sets",
        "settled",
        "stores",
        "values",
    )

    def __init__(
        self,
        state: ModelState | None,
        stores: dict[str, bool] | None = None,
        values: dict[str, Any] | None = None,
        settled: tuple[_Basis, ...] = (),
        *,
        checked: bool = False,
    ) -> None:
        #: Which call of the instance it is: a later one has a higher number.
        self.at: int
        #: ``ModelState.reads``, ``fell``, ``last`` and ``sets`` then.
        self.reads: object
        self.fell: object
        self.base: dict[str, Any] | None
        self.sets: dict[str, object] | None
        if state is not None:
            state.calls = self.at = state.calls + 1
            self.reads, self.fell, self.sets = state.reads, state.fell, state.sets
            stored = state.stored
            # (Without a call for most: a batch makes one of these for each item.)
            self.base = state.last if stored is None and (state.forgotten or state.given) else stored
        else:
            self.at, self.reads, self.fell, self.base, self.sets = 0, None, None, None, None
        #: The attributes that an update sets, and whether it replaces them or changes a part. ``None``: it is a put.
        self.stores: dict[str, bool] | None = stores
        #: The actions of an update that the application gave, and those that say what a ``patch()`` of the item stores.
        self.actions: Sequence[UpdateAction] = ()
        #: The item of a put.
        self.item: dict[str, Any] | None = None
        #: What the instance of a put held, in the fields that the ``before_save`` hooks of its call changed.
        self.called: dict[str, Any] | None = None
        #: All that those hooks changed, to undo it when the put is refused.
        self.hooked: _Hooked | None = None
        #: What the instance held in the fields that an update sets, or in all of them for a put of a view, and for an
        #: upsert, which stores the others where the item lacks them. These are references, and copies once the write
        #: is kept pending: a value changed in place before that counts as stored.
        self.values: dict[str, Any] | None = values
        #: Of a put of a view, the item that it was made on, and the fields that it stored of the instance.
        self.made_on: tuple[dict[str, Any], frozenset[str]] | None = None
        #: The writes whose items this one was made on, and which the instance never took (:class:`_View`).
        self.settled: tuple[_Basis, ...] = settled
        #: Whether an update checked the version that the instance held, or that the item still had none.
        self.checked: bool = checked
        #: Whether it checked a version, so that nothing else changed in the item. That it has none does not tell so: a
        #: writer that knows of no version, such as an older release of the application, leaves none.
        self.exact: bool = False
        #: How many writes of the instance had been called when a later one found this one stored (``None``: none has).
        self.found: int | None = None
        #: The version that it leaves, if any: a later attempt of an update stores another (:func:`_same_version`).
        self.left: Any = None

    def on(self, settled: tuple[_Basis, ...]) -> _Basis:
        """This basis for the same call's write made again, on what the ``settled`` writes left."""
        basis = copy.copy(self)
        basis.settled = settled
        return basis

    def after(self, attempts: Iterable[_WritePlan]) -> _Basis:
        """This basis for a repeat of cut ``attempts`` with its token: what one of them was made on is stored."""
        settled = list(self.settled)
        for attempt in attempts:
            basis = attempt.basis
            if basis is not None and basis.reads is self.reads:
                settled += (one for one in basis.settled if not any(one is known for known in settled))
        return self if len(settled) == len(self.settled) else self.on(tuple(settled))

    def chain(self) -> list[_Basis]:
        """This one and all that it was made on, one on another: :attr:`settled` names none that a put was made on."""
        chain: list[_Basis] = [self]
        for one in chain:  # which grows
            chain += (basis for basis in one.settled if not any(basis is known for known in chain))
        return chain

    def is_exact(self) -> bool:
        """Whether its item holds no other writer's change: this write, and all it was made on, checked a version.

        Without that, or when the item had no version, which a writer that stores none leaves so, only the values tell
        (:meth:`Repository._contradicted`). A put stored its whole item.
        """
        return all(one.exact or one.stores is None for one in self.chain())

    def taken(self) -> None:
        """The instance holds its item, and only its hook was cut: a change is what differs from that item since.

        Not from what the instance held before, which the application may assign again. Nor does what this write was
        made on count any more, as its item holds that.
        """
        self.settled = ()
        if self.values is not None:
            self.values = {}

    def keep(self) -> None:
        """Copies :attr:`values`, as the write stays pending: a value that changes in place from now on is a change."""
        if self.values is not None:
            self.values = {name: _copied(value) for name, value in self.values.items()}


def note_loose(state: ModelState | None, basis: _Basis | None) -> None:
    """Notes a write that no later one settles: what was assigned since is a change, and what it stored is no other's.

    A put of a batch that may have been applied, which checks nothing (ADR 0066), or an answered update whose item was
    not read. Until the instance gets another item.
    """
    if state is not None and basis is not None and basis.base is state.last:
        earlier = [one for one in state.loose or () if one.base is basis.base and one is not basis]
        state.loose = [*earlier, basis][-_LOOSE_WRITES:]


class _View(NamedTuple):
    """The item that an earlier write of an instance left, to make a write on it while the instance stays as it is.

    A call finds that write by its item, as its answer was lost. The instance takes both items once the call's own
    write is answered, and stays as it was when that is cut or refused.
    """

    instance: Any  # of the item, with the changes that the earlier write did not store on top
    found: tuple[_WritePlan, ...]  # the earlier writes, the one whose item it is first
    values: dict[str, Any]  # what the instance held then, as copies: what changes in place from now on is a change
    made_on: tuple[dict[str, Any], frozenset[str]]  # the item, and the fields that the view has of the instance


_ABSENT: Any = object()
#: Where pydantic keeps what an instance holds beside its fields.
_PYDANTIC_BESIDE = ("__pydantic_extra__", "__pydantic_private__")


class _Beside(NamedTuple):
    """What an instance holds that is no field. Hooks may use it."""

    attributes: dict[str, Any]
    extra: dict[str, Any]  # what a pydantic model with ``extra="allow"`` was given
    private: dict[str, Any]  # pydantic's private attributes


class _Hooked:
    """What an instance held before the ``before_save`` hooks of a put ran, and what they left."""

    __slots__ = ("before", "beside", "beside_left", "called", "failed", "held", "left", "reads", "runs", "stored")

    def __init__(self, schema: ModelSchema, instance: Any) -> None:
        """Before the hooks run, which change values in place."""
        state = schema.state(instance)
        self.held: dict[str, Any] = {name: _copied(value) for name, value in schema.values(instance).items()}
        self.beside: _Beside = _beside(schema, instance)
        self.beside_left: _Beside = self.beside
        self.reads: object = state.reads if state is not None else None
        self.stored: dict[str, Any] | None = state.stored if state is not None else None
        #: The values before and after of the fields that the hooks changed.
        self.before: dict[str, Any] = {}
        #: The values that the application gave these, and the ones that hooks of other puts under way had changed.
        self.called: dict[str, Any] = {}
        self.left: dict[str, Any] = {}
        self.failed: bool = False
        self.runs: bool = True
        if state is not None:
            state.hooked = [*(state.hooked or ()), self][-_UNDER_WAY:]

    def ran(self, schema: ModelSchema, instance: Any) -> None:
        """The hooks have run: the last ones for now, whose changes are on top of those of other puts."""
        self.runs = False
        get = functools.partial(schema.adapter.get, instance)
        state = schema.state(instance)
        if self._is_current(state):  # else another task's answer or read replaced the values meanwhile
            self.before = {name: value for name, value in self.held.items() if schema.differs(name, value, get(name))}
            self.called = dict(self.before)
            for one in state.hooked or () if state is not None else ():
                if one is not self and not one.runs and one._is_current(state):
                    for name, value in one.called.items():
                        if not schema.differs(name, self.held[name], one.left[name]):
                            self.called[name] = value
        self.left = {name: _copied(get(name)) for name in self.called}
        self.beside_left = _beside(schema, instance)
        if state is not None and state.hooked and self in state.hooked:
            state.hooked = [*(one for one in state.hooked if one is not self), self]

    def _is_current(self, state: ModelState | None) -> bool:
        """Whether the instance took no other item since, by a read or the answer of another write."""
        return state is None or (state.reads is self.reads and state.stored is self.stored)

    def undo(self, schema: ModelSchema, instance: Any) -> None:
        """Puts back what the hooks changed, but for what was assigned since.

        The put was not made: made again, its hooks start from what the application gave the instance, and what they had
        made of an older value is no change that would undo another write.

        A later put of the instance sends what these hooks made, or is about to, as is one whose hooks still run: they
        are put back once it failed too.
        """
        self.failed = True
        state = schema.state(instance)
        if state is None:
            self._put_back(schema, instance)
            return
        while state.hooked and state.hooked[-1].failed and not any(one.runs for one in state.hooked):
            state.hooked.pop()._put_back(schema, instance)

    @contextlib.contextmanager
    def as_called(self, schema: ModelSchema, instance: Any) -> Generator[_Beside]:
        """``instance`` as the application had it, and what it held beside its fields, also if :meth:`undo` waits."""
        state = schema.state(instance)
        if state is None or not state.hooked or self not in state.hooked or not self._is_current(state):
            yield _beside(schema, instance)
            return
        get = functools.partial(schema.adapter.get, instance)
        made = {name: get(name) for name in self.called if not schema.differs(name, get(name), self.left[name])}
        for name in made:
            schema.adapter.set(instance, name, self.called[name])
        try:
            yield self.beside
        finally:
            for name, value in made.items():
                schema.adapter.set(instance, name, value)

    def opened(self, schema: ModelSchema, values: dict[str, Any]) -> dict[str, Any]:
        """``values`` that the instance held since, as the application had given them."""
        return {
            name: self.called[name]
            if name in self.called and not schema.differs(name, value, self.left[name])
            else value
            for name, value in values.items()
        }

    def end(self, state: ModelState | None) -> None:
        """The put was answered or cut, and stored what the hooks of the earlier ones made as well, or may have.

        Cut, it leaves what the hooks made: a value that they made once only, such as a token, may be stored.
        """
        if state is not None and state.hooked and self in state.hooked:
            state.hooked = state.hooked[state.hooked.index(self) + 1 :] or None

    def _put_back(self, schema: ModelSchema, instance: Any) -> None:
        if not self._is_current(schema.state(instance)):
            return  # its values may be newer
        for name, value in self.before.items():
            if not schema.differs(name, schema.adapter.get(instance, name), self.left[name]):
                schema.adapter.set(instance, name, _copied(value))
        for place, then, left in zip((None, *_PYDANTIC_BESIDE), self.beside, self.beside_left, strict=True):
            for name in then.keys() | left.keys():
                now = vars(instance) if place is None else getattr(instance, place)
                before, after = then.get(name, _ABSENT), left.get(name, _ABSENT)
                if before is after or now.get(name, _ABSENT) is not after:
                    continue
                if before is _ABSENT:
                    del now[name]
                else:
                    now[name] = before


def _beside(schema: ModelSchema, instance: Any) -> _Beside:
    """What ``instance`` holds beside its fields now."""
    model, state = type(instance), schema.state(instance)
    attributes = {
        name: value
        for name, value in vars(instance).items()
        if name not in schema.fields
        and (value is None or value is not state)
        and not isinstance(getattr(model, name, None), functools.cached_property)
    }
    extra, private = (dict(getattr(instance, name, None) or {}) for name in _PYDANTIC_BESIDE)
    return _Beside(attributes, extra, private)


def _why_unsure(names: Iterable[str]) -> str:
    listed = ", ".join(sorted(names))
    return (
        f"{listed}, which no field declares, differs from what the hooks made of the stored item, and nothing tells "
        "whether it was assigned since or made of an older item: refresh() the instance, assign "
        f"{listed} again and repeat this"
    )


def _share_beside(held: _Beside, seen: Any, *, whole: bool, private: bool) -> list[str]:
    """Gives ``seen``, just loaded, what an instance ``held`` beside its fields when it was called.

    ``whole``: the item of ``seen`` is all the instance's own. Otherwise what the load gave as well, by a hook, is the
    item's if both are equal. ``private``: whether the load may have given pydantic's private attributes more than
    their defaults.

    Returns:
        The names that both gave and that differ: assigned by the application, or made of an older item.
    """
    unsure = _share(held.attributes, vars(seen), given=not whole)
    for name, values, given in zip(_PYDANTIC_BESIDE, held[1:], (not whole, not whole and private), strict=True):
        if values:
            into = getattr(seen, name, None)
            if into is None:
                object.__setattr__(seen, name, into := {})
            unsure += _share(values, into, given=given)
    return unsure


def _share(values: dict[str, Any], into: dict[str, Any], *, given: bool) -> list[str]:
    """Puts ``values`` in ``into``, but for those it was ``given``. Returns the names of those that differ."""
    unsure = [name for name, value in values.items() if given and name in into and not _is_equal(value, into[name])]
    into.update({name: value for name, value in values.items() if not given or name not in into})
    return unsure


def _equal(one: Any, other: Any) -> bool | None:
    """What one plain ``==`` says, or ``None`` when it raises or gives no ``bool``, as that of an array does."""
    try:
        equal = one == other
    except Exception:  # noqa: BLE001 - of the application's class
        return None
    return equal if isinstance(equal, bool) else None


def _is_equal(one: Any, other: Any) -> bool:
    """Whether two objects of any kind are the same or say that they are equal."""
    try:
        return one is other or bool(one == other)
    except Exception:  # noqa: BLE001 - of the application's class
        return False


def _stands_alone(value: Any, instance: Any) -> bool:
    """Whether ``value`` equals a copy of it, and refers to no ``instance`` that is to be thrown away.

    A lock, or any object without ``==``, does not, nor does what holds one.
    """
    if isinstance(value, weakref.ref) or getattr(value, "__closure__", None):
        return False  # copied as they are
    met: dict[int, Any] = {}
    try:
        return bool(_equal(copy.deepcopy(value, met), value)) and id(instance) not in met
    except Exception:  # noqa: BLE001 - it cannot be copied
        return False


def _repeat_guard(write_id: str) -> Condition:
    """The condition that the item does not hold ``write_id`` yet (ADR 0046).

    Writes of a transaction with an idempotency token store ids derived from the token: a repeat
    of the transaction after DynamoDB forgot the token (10 minutes) fails it when nothing wrote
    the item since, and is settled as applied, rather than applied again.
    """
    stored = F(WRITE_ID_ATTRIBUTE)
    return stored.not_exists() | (stored != write_id)


def _and_pending(pending: Sequence[_WritePlan], write: _WritePlan) -> list[_WritePlan]:
    """``pending`` and ``write``, which was cut: the last few, without the oldest one.

    An update is not forgotten, as nothing would tell when the same one is made again (ADR 0046):
    ``write`` is left out then: it has a token, and any other is refused until the instance is read again
    (:meth:`Repository._refuse_forgetting`). Only a delete is kept beyond the limit, the latest one, which
    the same delete finds when the item is gone. Those that are only ``late`` give way first.
    """
    late = [earlier for earlier in pending if earlier.late][-_PENDING_WRITES:]
    pending = [earlier for earlier in pending if not earlier.late]
    if len(pending) >= _PENDING_WRITES and pending[0].mode == "update":
        if write.mode != "delete":
            return [*late, *pending]
        return [*late, *(earlier for earlier in pending if earlier.mode != "delete"), write]
    return [*late, *[*pending, write][-_PENDING_WRITES:]]


def _end_pending(
    state: ModelState, writes: Iterable[_WritePlan], item: dict[str, Any] | None = None, *, deleted: bool = False
) -> None:
    """``writes`` are no longer pending: an answered write of the instance knew of them, or a read came after them.

    One that is not among them stays, also another attempt with the same token: it was cut meanwhile, and only its
    own next call tells what became of it (ADR 0046). An update may still arrive, unless a version refuses it then,
    or ``item`` shows that it did, or the item is ``deleted``: the next put looks for it (``_WritePlan.late``).

    A put may be stored under what was answered. When the instance does not take that item, as it could not be read,
    what was assigned since the put stays a change (:func:`note_loose`).
    """
    if state.pending is None:
        return
    left: list[_WritePlan] = []
    for one in state.pending:
        if any(one is write for write in writes):
            if deleted or not one.may_be_late(item) or (item or {}).get(WRITE_ID_ATTRIBUTE) == one.write_id:
                if not deleted and one.basis is not None and one.basis.stores is None:
                    note_loose(state, one.basis)
                continue
            one.late = True
        left.append(one)
    state.pending = left or None


def _drop_pending(state: ModelState, writes: Sequence[_WritePlan]) -> None:
    """``writes``, and every attempt of them with one token, are done: they were found, or answered."""
    if state.pending is None:
        return
    done = [one for one in state.pending if any(one.is_same(write) for write in writes)]
    state.pending = [one for one in state.pending if one not in done] or None
    for one in done:
        for write in writes:  # another attempt, which the repeat of a write that it was made on may find stored
            if one is not write and one.is_same(write) and one.basis is not None and write.basis is not None:
                one.basis.settled = write.basis.settled
        if one.basis is not None and one.basis.stores is None:
            note_loose(state, one.basis)  # as in _end_pending()


def _own_write(pending: list[_WritePlan], item: Any) -> _WritePlan | None:
    """The earlier write of ``pending`` that stored ``item`` as it is now, if any.

    The item must be exactly the one that write stored, its write id included: a write of
    another writer that keeps the id (a copy of the item through ``client.table()``, a batch put
    of dynamoxy before 0.9; ADR 0016) changes the version or other values.
    """
    if not isinstance(item, dict) or not pending:
        return None
    written = item.get(WRITE_ID_ATTRIBUTE)
    identity = stored_identity(item)
    for write in reversed(pending):
        if write.write_id == written and write.prepared is not None and identity == stored_identity(write.prepared[0]):
            return write
    return None


class _Plan:
    """The native operations of one logical write, and how to explain their failures."""

    def __init__(self) -> None:
        self.operations: list[dict[str, Any]] = []
        self.explain: list[Any] = []

    def add(self, operation: dict[str, Any], explain: Any) -> None:
        self.operations.append(operation)
        self.explain.append(explain)


class _WritePlan:
    """A planned write of a repository: native operations, and what to do once they ran."""

    # (What few writes set is no attribute of the others: each one more costs every write.)
    #: An update or delete that requires the version of its instance (`expected`), or that the item still has none.
    checked: bool = False
    #: What the item of an upsert must have: one without it gets derived attributes made of its own values.
    kept: tuple[str, ...] = ()

    def __init__(
        self,
        repository: Repository[Any],
        plan: _Plan,
        mode: str,
        key: dict[str, Any],
        expected: Any,
        apply: Callable[[_WritePlan, dict[str, Any] | None, bool], Awaitable[None]],
        after: Any = None,
        *,
        upsert: bool = False,
        instance: Any = None,
        old: dict[str, Any] | None = None,
        prepared: tuple[dict[str, Any], dict[str, Any], str | None] | None = None,
        stale: bool = False,
        absent: bool = False,
        write_id: str | None = None,
        loaded: bool = False,
        rendered_from: dict[str, Any] | None = None,
        guarded: dict[str, Any] | None = None,
    ) -> None:
        self.repository = repository
        self.plan = plan
        self.mode = mode
        self.key = key
        self.expected = expected
        # apply(attributes, read=True): makes the instance the item the write left (attributes: what
        # it returned; None in a transaction, when an update may read the item back unless not
        # `read`). after(): runs the after_* hooks. Separate, so that a transaction makes every
        # instance final before the first hook (or read-back) can be cancelled or fail.
        # It is given the plan: a function that held it would make a cycle, for the garbage collector.
        self._apply: Callable[[_WritePlan, dict[str, Any] | None, bool], Awaitable[None]] | None = apply
        self.after = after
        self.upsert = upsert
        self.instance = instance
        self.old = old
        self.prepared = prepared
        # The guard conditions use the unique values the instance was loaded with: a failure may
        # only mean that another writer changed them since (no version, no caller's condition).
        self.stale = stale
        # The read found no item, and the write requires that there still is none: a failure that
        # returns an item means that another writer stored one since.
        self.absent = absent
        # A transaction's delete of an item the read did not find, whose operation only checks
        # that none is stored when it commits: a transaction that writes the key in another step
        # drops it (that write has its own condition), as DynamoDB allows one operation per item.
        self.checks_absence_only = False
        # The id this write stores in the item (None: the model stores none, or a delete).
        self.write_id = write_id
        # A delete of a unique model's item and its guards (a transaction) whose only conditions
        # are that the item still holds the unique values it read: when its outcome is unknown,
        # an item that is gone settles it (ADR 0036).
        self.settles_when_gone = False
        # A delete that asks only that the item is gone: no version, nor the caller's condition.
        self.unconditional = False
        # The application's idempotency token that its transaction was sent for, if any.
        self.token: str | None = None
        # Whether the instance was loaded (a save of one without a version expects no version).
        self.loaded = loaded
        # The stored values (attribute -> value, MISSING: no attribute) that the update rendered
        # derived attributes from, and requires still: a failure that returns an item with
        # others means that another writer changed them since.
        self.rendered_from = rendered_from
        # The unique values (attribute -> value, None: no attribute) of the stored item that the
        # guard conditions require still, as read or loaded: a failure that returns an item with
        # others, or none, means that another writer changed or deleted the item since.
        self.guarded = guarded
        # What its instance held when it was called, and what it stores (None: a delete, or a write by key).
        self.basis: _Basis | None = None
        # How many puts of its instance batch writers had queued when it was made (ModelState.puts).
        self.puts: int = 0
        # The writes that were pending on its instance when it was planned; once it is pending itself, their write
        # ids only, as each would keep those before it.
        self.known: list[_WritePlan] | None = None
        self.knew: frozenset[str | None] = frozenset()
        # The write was applied: what its call raises now comes after it (a read back, a hook).
        self.written: bool = False
        # The write was applied and its instance is final: what its call raises now is an after_* hook's error.
        self.applied: bool = False
        # Why the item that an update left could not be read back, when it could not.
        self.unread: Exception | None = None
        # What the instance of a delete held as it was called (ModelSchema.leaves).
        self.left: _Left | None = None
        # The item that an update left was deleted before it was read back.
        self.gone: bool = False
        # An update's result evaluated on the item its plan read (when reading it back fails).
        self.evaluated: Callable[[], dict[str, Any]] | None = None
        # An update of an instance: the call (actions, condition, upsert) and the version it stores
        # (encoded; None: the model has none), by which its next update() settles it (ADR 0044).
        self.call: tuple[tuple[UpdateAction, ...], Condition | None, bool] | None = None
        self.new_version: Any = None
        # An upsert that requires the item, as it would create it without the instance's unique values.
        self.needs_item: bool = False
        # The version an update stores, of an instance or not; one sent again stores another (_same_version).
        self.stores_version: str | None = None
        # The instance a write of an instance writes (also a put's or a delete's), on which a
        # transaction cut after it was sent keeps the write pending (ADR 0046).
        self.owner: Any = None
        # The call of the patch() that made this write from the whole item: its values and condition.
        self.patch: tuple[dict[str, Any], Condition | None] | None = None
        # A cut update that a later answer of its instance did not find: its request may still arrive.
        self.late: bool = False
        # Whether a call that asks for the same was told that it was applied: the next such call is another write.
        self.told: bool = False
        # The earlier writes of its instance that its call found stored, and on whose item it is made.
        self.found: tuple[_WritePlan, ...] = ()
        # The write id of the item that the commit of an update left, as its instance may hold another task's.
        self.shown: str | None = None

    def may_be_late(self, item: Mapping[str, Any] | None) -> bool:
        """Whether its request may still be applied, after another write was, or a read that gave ``item``.

        A version refuses it once the item has another one, which a write gives it, and a read does not.
        """
        if self.mode != "update" or self.write_id is None:
            return False
        version = self.repository.schema.version_field
        if version is None:
            return self.patch is None  # else it is refused when anything changed
        if self.checked and self.expected is None:  # the item had none
            return item is not None and item.get(version.attribute) is None
        return item is not None and _same_version(item.get(version.attribute), self.expected)

    def is_same(self, write: _WritePlan | None) -> bool:
        """Whether ``write`` is this write, or another attempt of it with its token (they store one write id)."""
        return write is self or (write is not None and self.write_id is not None and self.write_id == write.write_id)

    def outdated(self, item: dict[str, Any] | None) -> bool:
        """Whether a failed condition of the item, which returned ``item``, means the plan is outdated.

        The stored item is then no longer the one the plan was made from, and a plan made from
        the item as stored now is the write that was asked for.
        """
        if self.stale or (self.absent and item is not None):
            return True
        if self.unique_values_changed(item):
            return True
        if item is not None and any(name not in item for name in self.kept):
            return True
        rendered_from = self.rendered_from
        if rendered_from is not None and item is None and self.upsert:
            # Another writer deleted the item the derived attributes were rendered from: the
            # upsert planned again creates it.
            return True
        return (
            rendered_from is not None
            and item is not None
            and any(
                stored_identity(item.get(attribute)) != stored_identity(None if value is MISSING else value)
                for attribute, value in rendered_from.items()
            )
        )

    def unique_values_changed(self, item: dict[str, Any] | None) -> bool:
        """Whether the item, as stored now, lacks the unique values the plan's guards were made from."""
        guarded = self.guarded
        return guarded is not None and (
            item is None
            or any(stored_identity(item.get(name)) != stored_identity(value) for name, value in guarded.items())
        )

    def apply(self, attributes: dict[str, Any] | None, read: bool = True) -> Awaitable[None]:
        """Makes the instance the item that the write left (see ``__init__``)."""
        assert self._apply is not None, "its call has not ended"
        return self._apply(self, attributes, read)

    def note(self) -> None:
        """Tells its instance that the write was applied: a put that was queued before it would undo it."""
        state = self.repository.schema.state(self.owner) if self.owner is not None else None
        if state is not None:
            state.note_write(self.key, self.puts)

    async def finalize(self, attributes: dict[str, Any] | None, *, hooks: bool = True) -> None:
        """Makes the instance the item the write left, then runs the ``after_*`` hooks (unless its caller does)."""
        await self.apply(attributes)
        self.applied = True
        if hooks and self.after is not None:
            await self.after()

    def undo_hooks(self) -> None:
        """Puts back what the ``before_save`` hooks of this put changed in its instance, as it was refused."""
        if self.basis is not None and self.basis.hooked is not None and not self.written:
            self.basis.hooked.undo(self.repository.schema, self.owner)

    async def execute(self, *, hooks: bool = True) -> dict[str, Any] | None:
        """Runs the plan alone (without its ``after_*`` hooks unless ``hooks``).

        Returns the item attributes the single operation returned (``ALL_NEW`` for updates,
        ``ALL_OLD`` for deletes), or ``None`` for transactions and plans without operations.
        """
        repository = self.repository
        client = repository.client
        if not self.plan.operations:  # nothing to write: a delete of an item that is not stored
            await self.finalize(None, hooks=hooks)
            return None
        if len(self.plan.operations) == 1:
            operation = dict(self.plan.operations[0])
            kind = operation.pop("kind")
            method, name, returns = _SINGLE_OPERATIONS[kind]
            if kind == "update":  # each attempt stores a version of its own (ADR 0022)
                operation["version"] = self.stores_version
            try:
                output = await client.call(
                    method,
                    name,
                    table=repository.table_name,
                    model=repository.model_class,
                    return_values=returns,
                    **operation,
                )
            except ConditionalCheckFailedError as error:
                raise repository._conflict(self, error, error.item) from error
            except WriteOutcomeUnknownError as error:
                attributes = await self._settle(error, name)
            else:
                attributes = output["attributes"]
            self.written = True
            await self.finalize(attributes, hooks=hooks)
            return attributes
        try:
            await client.call(
                "transact_write_items",
                "TransactWriteItems",
                table=repository.table_name,
                model=repository.model_class,
                transact_items=self.plan.operations,
            )
        except TransactionCanceledError as error:
            raise repository._cancellation(self, error) from error
        except WriteOutcomeUnknownError as error:
            # The item and its guards are written together: the item holding this write's id
            # proves that the guard items were written (or deleted) too.
            attributes = await self._settle(error, "TransactWriteItems")
            self.written = True
            if attributes is not None:  # an update: the item as the consistent read found it
                await self.finalize(attributes, hooks=hooks)
                return attributes
        self.written = True
        if self.mode != "update":
            await self.finalize(None, hooks=hooks)
        return None

    async def _settle(self, error: WriteOutcomeUnknownError, operation: str) -> dict[str, Any] | None:
        """What the write returned, when the item as stored now shows that it was applied.

        An attempt that may have been applied was followed by no answer that settled it (see
        ``WriteOutcomeUnknownError``). The item DynamoDB returned to the next attempt, or a
        consistent read when it returned none, holds this write's id only if the write was applied
        (ids are random): then the write succeeded, and an update returns that item. A write that
        runs as a transaction with guard items settles the same way, by its item (ADR 0036). A
        delete of a unique model's item (``settles_when_gone``) succeeded when the item is gone.
        Otherwise ``error`` is raised with the item as stored now (another writer may have written
        after this write, or the write may still be in flight).
        """
        repository = self.repository
        if self.write_id is None and not self.settles_when_gone:
            raise error
        item = error.item
        if item is None:
            try:
                with renewed_deadline():  # the write may have been cut at a dynamoxy.deadline()
                    item = await repository._get_raw(self.key, consistent=True)
            except DynamoxyError:
                raise error from None  # the write's outcome is what matters; the read changes nothing
        if self.write_id is None:
            applied = item is None  # settles_when_gone
        else:
            applied = item is not None and item.get(WRITE_ID_ATTRIBUTE) == self.write_id
        if not applied:
            error.item = item
            raise error
        model = repository.model_class.__name__
        repository.client.events.emit(
            EventKind.REQUEST_OUTCOME_SETTLED,
            f"{operation} of {model} was applied by an earlier attempt"
            if self.write_id is not None
            else f"{operation} of {model} settled: the item and its guards are deleted",
            {"operation": operation, "table": repository.table_name, "model": model},
        )
        return item if self.plan.operations[0]["kind"] == "update" else None


class Repository[M]:
    """Typed persistence for one model class (see the module documentation).

    Args:
        client: The client.
        model: The model class (optional in subclasses of ``Repository[Model]``).
    """

    model: ClassVar[type[Any] | None] = None

    def __init__(self, client: Client, model: type[M] | None = None) -> None:
        resolved = model or _model_of_class(type(self))
        if resolved is None:
            raise TypeError(
                f"{type(self).__name__} does not know its model: pass it (Repository(client, User)) "
                "or subclass Repository[User]"
            )
        schema = schema_of(resolved)
        if not schema.is_table or schema.table is None:
            raise TypeError(f"{resolved.__name__} is not stored in a table; declare table='...' on the class")
        self.client = client
        self.model_class: type[M] = resolved
        self.schema: ModelSchema = schema
        self.table: Table = client.table(schema.table)
        self.table_name: str = self.table.physical_name

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.model_class.__name__} @ {self.table_name}>"

    # ---- helpers --------------------------------------------------------------------------

    def _context(self, operation: str) -> Any:
        return self.client.hook_context(operation, self.model_class)

    def _load(self, item: dict[str, Any], *, made: list[set[str]] | None = None) -> M:
        instance = self._decode_own(item)
        self._run_after_load(instance, made=made)
        return instance

    def _decode_own(self, item: dict[str, Any]) -> M:
        """:meth:`_load` before the ``after_load`` hooks."""
        schema = self.schema
        if schema.type_attribute is not None or schema.sort_key_prefix is not None or schema.rest_claims() is not None:
            self._check_entity(item)
        # Items come straight from responses: the instance's stored copy is the item itself.
        return schema._decode(item, item, self)

    def _run_after_load(self, instance: M, *, written: str | None = None, made: list[set[str]] | None = None) -> None:
        """``made`` is given the names of what the hooks set beside the fields, or delete there, as in ``_Beside``."""
        hooks = self.client.hooks
        if hooks.has("after_load", self.model_class):
            before = _beside(self.schema, instance) if made is not None else None
            hooks.run_sync("after_load", instance, self._context("load"), written=written)
            self.schema.note_given(instance)  # what they made of its values
            if made is not None and before is not None:
                made += (
                    {name for name in was.keys() | now.keys() if was.get(name, _ABSENT) is not now.get(name, _ABSENT)}
                    for was, now in zip(before, _beside(self.schema, instance), strict=True)
                )

    def _check_entity(self, item: dict[str, Any]) -> None:
        """Refuses an item that another model of the table stores (see :meth:`ModelSchema.other_entity`).

        Raises:
            ItemDecodeError: The item is another model's.
        """
        self.schema.check_stored(item, read_with="client.model({model})", guards=False)

    def _other_entity(self, item: dict[str, Any]) -> tuple[type | None, str] | None:
        """Whose ``item`` is when another model of the table stores it: :meth:`ModelSchema.other_entity`."""
        return self.schema.other_entity(item)

    def _not_own(self, item: dict[str, Any]) -> bool:
        """Whether ``item`` is no item of this model: a guard item of a unique value, or another model's."""
        return is_guard(self.schema, item) or self._other_entity(item) is not None

    def _found(self, item: dict[str, Any] | None) -> M | None:
        """An item read by key as an instance: ``None`` when there is none, or when it is not this model's.

        Reads by key see the items of this model only, as queries and scans do: the item of
        another entity of the table (``entity=``) is not one, and decoded as this model, its
        ``save()`` would store it as one; nor is a guard item of a unique value. A model without
        an entity leaves out the items that another model's entity claims.
        """
        if item is None or self._not_own(item):
            return None
        return self._load(item)

    def _not_found(self, key: dict[str, Any], item: dict[str, Any] | None, what: str) -> ItemNotFoundError:
        """The error of a read by ``key`` that found no item of this model (``item``: what it found instead).

        Another model's item is named, and a guard item reads as no item at all: a message that
        said so would tell that its unique value is taken.
        """
        message = f"{self.model_class.__name__} {what} (see .key)"
        other = self._other_entity(item) if item is not None and not is_guard(self.schema, item) else None
        if other is not None:
            model, why = other
            whose = f"another model's, {model.__name__}" if model is not None else "another entity's"
            message += f": the item with this key is {whose} ({why})"
        return ItemNotFoundError(message, model=self.model_class, key=key)

    def _load_written(
        self, item: dict[str, Any], operation: str, *, applied: bool = True, made: list[set[str]] | None = None
    ) -> M:
        """:meth:`_load` of the item a write returned: its errors say that the write was made.

        Not ``applied``: the call has sent nothing that was applied, and its errors are a read's. The
        item is the one an update without actions found, or the one an earlier write of the instance
        left. That write stays pending then, also when it is what the call asks for: made again, the
        call finds it, and does not write twice (ADR 0046).
        """
        if not applied:
            return self._load(item, made=made)
        try:
            instance = self._decode_own(item)
        except ItemDecodeError as error:
            problems = "; ".join(str(problem) for problem in error.errors) or str(error)
            written = ItemDecodeError(
                f"{self.model_class.__name__}: the {operation} was applied, but the item it returned does not "
                f"decode{' (see .key)' if error.key else ''}: {problems}",
                model=error.model,
                key=error.key,
            )
            written.errors = error.errors
            raise written from None
        self._run_after_load(instance, written=operation, made=made)
        return instance

    def _load_page(self, items: list[dict[str, Any]]) -> list[M]:
        if self.client.hooks.has("after_load", self.model_class):
            return [self._load(item) for item in items]
        decode = self.schema._decode
        return [decode(item, item, self) for item in items]

    def from_item(self, item: Mapping[str, Any]) -> M:
        """An instance from a stored item that this repository did not read, bound to it.

        For items from elsewhere: a DynamoDB Streams image (``dynamodb.from_wire(image)``), an
        export, a raw read of the table. Unlike :meth:`dynamoxy.Model.from_item`, the instance
        is bound to this repository, as if read through it: ``after_load`` hooks run, and
        ``save()``, ``update()`` and ``delete()`` on it write through this repository, checking its
        version against the item's.

        Example::

            user = client.model(User).from_item(dynamoxy.from_wire(record["dynamodb"]["NewImage"]))
            user.visits += 1
            await user.save()

        Raises:
            ItemDecodeError: The item does not fit the model, is a guard item of a unique value, or
                is another model's (its type attribute says so).
        """
        stored = dict(item)
        self.schema.check_stored(stored, read_with="client.model({model}).from_item()")
        return self._load(stored)

    def key(self, *key: KeyValue[M], **key_values: Never) -> dict[str, Any]:
        """The stored primary key from values: ``users.key(User.user_id.eq("u1"))``.

        Give a value for each key field, or for each field their templates use.

        Raises:
            ValueError: Arguments are missing or unexpected.
            ValidationError: A value its field refuses, or ``None``.
        """
        return self.schema.read_key(key, key_values, "key")

    def _own(self, target: Any) -> M | None:
        """``target`` when it is an instance of this repository's model, ``None`` for a key.

        Raises:
            TypeError: ``target`` is an instance of a subclass: this repository would store it as
                its own model (dropping the subclass's fields and entity type).
        """
        if not isinstance(target, self.model_class):
            return None
        if type(target) is not self.model_class:
            name, other = self.model_class.__name__, type(target).__name__
            raise TypeError(
                f"expected a {name}, got an instance of its subclass {other}, which a repository of {name} would "
                f"store as a {name}: write it through client.model({other})"
            )
        return target

    def _target_key(self, target: Any) -> dict[str, Any]:
        if self._own(target) is not None:
            state = self.schema.state(target)
            if state is not None and state.partial:
                return dict(state.partial)  # read by a projection: the key as stored
            key = self.schema.key_of(target)
            stored = self._stored(target)
            return self._check_key_unchanged(stored, key) if stored is not None else key
        if isinstance(target, tuple):
            return self.schema.key_from(target, {})
        if type(target) is not KeyValue and isinstance(target, Mapping):
            target = dict(target)
            schema = self.schema
            if target.keys() == schema._key_attribute_set and all(
                _is_stored_key_value(spec, target[spec.attribute]) for spec in schema._key_specs
            ):
                schema.check_templates(target)
                if not all(target.values()):
                    schema.check_key_values(target)
                schema.check_prefix(target)
                return target
            # Field values (a UUID, a datetime, ... where the attribute has the field's name).
            return schema.key_from((), target)
        return self.schema.key_from((target,), {})

    def _write_key(self, target: Any) -> dict[str, Any]:
        """The key a write of ``target`` addresses (see :meth:`_target_key`), refused where it is another entity's.

        A key holds no type attribute: an item that another model claims by its entity name is
        refused once the write returns it (:meth:`_load_written`), as for models with an entity.

        Raises:
            ValidationError: The model has no type attribute, and another model's sort key prefix claims the
                key: an item written there would be that model's (see
                :meth:`ModelSchema.check_claims`).
        """
        key = self._target_key(target)
        self.schema.check_claims(key)
        return key

    def _reader_options(self, spec: IndexSpec | None, *, query: bool) -> dict[str, Any]:
        """What reads of the table or of an index need to return this model's items only."""
        # Options depend on the schema (conditions are immutable) and, for a model without an
        # entity, on the other models of its table: built once per target, and again after
        # another model registers.
        cache: dict[tuple[str | None, bool], tuple[int, dict[str, Any]]] = self.schema.__dict__.setdefault(
            "_reader_options_cache", {}
        )
        key = (spec.name if spec is not None else None, query)
        generation = registry_generation()
        cached = cache.get(key)
        if cached is None or cached[0] != generation:
            cached = cache[key] = (generation, _reader_options(self.schema, spec, query=query))
        return cached[1]

    async def _get_raw(self, key: dict[str, Any], *, consistent: bool = True) -> dict[str, Any] | None:
        output = await self.client.call(
            "get_item",
            "GetItem",
            table=self.table_name,
            model=self.model_class,
            table_name=self.table_name,
            key=key,
            consistent_read=consistent,
        )
        return output["item"]

    async def _get_many(self, keys: list[dict[str, Any]]) -> dict[Any, dict[str, Any]]:
        """The stored items of ``keys`` (each given once) by key identity, read with strong consistency.

        Raises:
            UnprocessedItemsError: DynamoDB left keys unprocessed after the retries.
        """
        if not keys:
            return {}
        table = self.table_name
        output = await self.client.call(
            "batch_get",
            "BatchGetItem",
            table=table,
            model=self.model_class,
            request_items={table: {"keys": keys, "consistent_read": True}},
        )
        left = output["unprocessed_keys"].get(table)
        if left and left["keys"]:
            raise unprocessed_items_error(f"keys of {table}", [("get", key) for key in left["keys"]], output)
        identity = self.schema._key_identity
        return {identity(item): item for item in output["items"].get(table, [])}

    # ---- reads ----------------------------------------------------------------------------

    def _read_key(self, key: tuple[Any, ...], key_values: Mapping[str, Any], method: str) -> dict[str, Any]:
        """The stored key of ``get()``-like arguments: key values, or one stored key as it is.

        A stored key (a dict of the key attributes with their stored values, as ``update()`` and
        ``delete()`` take) is used as it is, so it reaches an item whose key predates a
        validator that normalizes values; a dict of field values is checked like key values.
        """
        if len(key) == 1 and not key_values and isinstance(key[0], Mapping):
            return self._target_key(key[0])
        return self.schema.read_key(key, key_values, method)

    @overload
    async def get(self, key: Mapping[str, Any], /, *, consistent: bool = False) -> M | None: ...
    @overload
    async def get(self, *key: KeyValue[M], consistent: bool = False) -> M | None: ...
    async def get(self, *key: Any, consistent: bool = False, **key_values: Any) -> M | None:
        """The item with this key, or ``None``: also when the item with this key is another model's.

        The key is given as a value for each key field, or for each field their templates use
        (``User.user_id.eq("u1")``), checked like the fields' values on writes, or as one
        stored key, used as it is (``users.get({"user_id": "Ada"})`` reaches an item stored before
        a validator lower-cased new ones).

        Reads by key see this model's items only, as queries and scans do: the item of another
        model of the table (``entity=``, such as a settings row under a well-known id among ids
        from user input), or a guard item of a unique value, is no item of this one (an
        item without an entity name, or with one that no model has, is, which queries and scans leave out). A model
        without an entity reads the items that no other model of its table claims (by an entity
        name, a ``FieldValue`` or a ``SortKeyPrefix``).

        Example::

            await users.get(User.user_id.eq("u1"))
            await orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))

        Raises:
            ValueError: The key arguments are incomplete or unexpected.
            ValidationError: A key value its field refuses, or ``None``, before any I/O.
        """
        return self._found(await self._get_raw(self._read_key(key, key_values, "get"), consistent=consistent))

    @overload
    async def get_or_raise(self, key: Mapping[str, Any], /, *, consistent: bool = False) -> M: ...
    @overload
    async def get_or_raise(self, *key: KeyValue[M], consistent: bool = False) -> M: ...
    async def get_or_raise(self, *key: Any, consistent: bool = False, **key_values: Any) -> M:
        """The item with this key (given as for :meth:`get`).

        Raises:
            ItemNotFoundError: No item of this model has this key: none at all, a guard item of a
                unique value, or another model's (the message names that model).
        """
        stored = self._read_key(key, key_values, "get_or_raise")
        item = await self._get_raw(stored, consistent=consistent)
        if item is None or self._not_own(item):
            raise self._not_found(stored, item, "does not exist")
        return self._load(item)

    @overload
    async def exists(self, key: Mapping[str, Any], /, *, consistent: bool = False) -> bool: ...
    @overload
    async def exists(self, *key: KeyValue[M], consistent: bool = False) -> bool: ...
    async def exists(self, *key: Any, consistent: bool = False, **key_values: Any) -> bool:
        """Whether an item of this model has this key (given as for :meth:`get`): not another model's or a guard."""
        item = await self._get_raw(self._read_key(key, key_values, "exists"), consistent=consistent)
        return item is not None and not self._not_own(item)

    async def refresh(self, instance: M, *, consistent: bool = True) -> M:
        """Reloads ``instance`` in place from DynamoDB.

        A loaded instance reloads the item it was loaded from, also when a key field changed. What was
        changed in the instance and not saved is gone. After a consistent read (the default), the writes
        of the instance that were cut after they were sent are no longer pending: the instance holds
        what they did, and the next put still looks for an update whose request arrives after the read.
        It also ends the refusal of ``save()``, ``put()`` and batch puts after a write that was applied
        and could not be read back. ``consistent=False`` does neither: such a read may predate those
        writes. When another task writes the instance meanwhile, the item is read again.

        Raises:
            ItemNotFoundError: The item no longer exists, or another model's item has its key now.
        """
        # A loaded instance reloads the item it was loaded from, also when a key field changed.
        self._own(instance)
        stored = self._stored(instance)
        key = self.schema.key_values(stored) if stored is not None else self._target_key(instance)
        state = self.schema.state(instance)
        pending = list(state.pending or ()) if state is not None else []
        reads = 0
        while True:
            held = (state.stored, state.pending, state.reads, state.fell) if state is not None else (None,) * 4
            item = await self._get_raw(key, consistent=consistent)
            # Another task that shares the instance wrote it meanwhile (answered, or cut): what was read may be
            # older, and older values must not replace what the instance holds. It is read again, unless the instance
            # holds just what was read (another refresh()), or once it fell behind meanwhile: then it does not hold it.
            overtaken = state is not None and (
                state.pending != held[1]
                or (state.stored != held[0] and state.stored != item)
                or (state.behind and (state.reads is not held[2] or state.fell is not held[3]))
            )
            reads += 1
            if not overtaken or reads >= _REPLANS:
                break
        if item is None or self._not_own(item):
            if consistent and state is not None and self._keeps_no_more(state):
                # No update left an item, and the instance would refuse to be written again (_refuse_forgetting).
                state.pending = [write for write in state.pending or () if write.mode != "update"] or None
            raise self._not_found(key, item, "no longer exists")
        state = self.schema.state(instance)  # its first read gives an instance one
        behind = state is not None and state.behind
        made: list[set[str]] = []
        loaded = self._load(item, made=made)
        self._renew_beside(instance, loaded, made, read=True)
        self._assign(instance, loaded, item)
        if state is not None and consistent:
            # The instance holds the item as stored now, whatever its pending writes did (ADR 0046);
            # an eventually consistent read may predate them. A write cut meanwhile stays pending: its own task
            # does not know of this read.
            _end_pending(state, pending, item)
            if overtaken and (behind or self.schema.version_field is not None):
                self._fall_behind(instance)  # other tasks kept writing it: what was read last may be older too
        elif behind:
            self._fall_behind(instance)
        return instance

    def _assign_written(self, instance: M, item: dict[str, Any], operation: str, *, applied: bool = True) -> None:
        """Sets ``instance`` to the item a write returned (``applied``: see :meth:`_load_written`).

        Decoded straight into the instance when nothing else needs to see it decoded first: no
        ``after_load`` hooks, an adapter that can (native models: pydantic models validate a new
        instance), an item of this model that decodes. Otherwise through a decoded copy, whose
        errors say that the write was made.
        """
        schema = self.schema
        state = schema.state(instance)
        if state is not None and state.loose is not None:
            state.loose = None  # they were made on another item than this one
        load_into = schema._load_into
        if load_into is not None and not self.client.hooks.has("after_load", self.model_class):
            type_attribute = schema.type_attribute
            entity = item.get(type_attribute) if type_attribute is not None else None
            if (entity is None or entity == schema.entity) and not (
                schema.rest_claims() is not None and self._other_entity(item) is not None
            ):
                values = schema._values_of(item)
                if values is not None and schema._value_defaults:
                    try:
                        schema._fill_value_defaults(values)
                    except Exception:  # noqa: BLE001 - the decoded copy below reports it
                        values = None
                if values is not None and len(values) == len(schema.fields):
                    load_into(instance, values, dict(item), self)
                    if schema._remade:
                        schema.note_given(instance, schema._remade)
                    return
        made: list[set[str]] = []
        loaded = self._load_written(item, operation, applied=applied, made=made)
        self._renew_beside(instance, loaded, made)
        self._assign(instance, loaded, item)

    def _renew_beside(self, instance: M, loaded: M, made: list[set[str]], *, read: bool = False) -> None:
        """Gives ``instance`` what ``after_load`` hooks ``made`` of the item ``loaded`` beside its fields (ADR 0066).

        It still holds the item before. An attribute that equals what the hooks make of that takes what they make of
        the new item, if this is not equal. In every other case the instance keeps its own: never does it lose what the
        application may have put there. A ``read`` drops what is not saved, and so takes what they make. What does not
        stand alone (:func:`_stands_alone`) is never taken: it may be a lock that is held, or refer to ``loaded``.
        """
        state, before = self.schema.state(instance), None
        if not made or state is None:
            return  # no such hooks
        made_before: list[set[str]] = []
        held, given = _beside(self.schema, instance), _beside(self.schema, loaded)
        for place, attribute in enumerate((None, *_PYDANTIC_BESIDE)):
            into = vars(instance) if attribute is None else getattr(instance, attribute, None)
            if into is None:
                continue
            for name in held[place].keys() | made[place]:
                mine, now = held[place].get(name, _ABSENT), given[place].get(name, _ABSENT)
                if _equal(mine, now):
                    continue
                if before is None:
                    try:
                        before = _beside(self.schema, self._load(dict(state.last or {}), made=made_before))
                    except Exception:  # noqa: BLE001 - the hook's, or the item does not decode any more
                        if not read:
                            return
                        before, made_before = _Beside({}, {}, {}), [set(), set(), set()]
                if name not in made[place] and name not in made_before[place]:
                    continue  # the application's own
                was = before[place].get(name, _ABSENT)
                if not read and not (_equal(mine, was) and _equal(was, now) is False):
                    continue
                if now is _ABSENT:
                    del into[name]
                elif _stands_alone(now, loaded):
                    into[name] = now

    def _take(
        self, instance: M, basis: _Basis, item: dict[str, Any], operation: str = "update", *, applied: bool = True
    ) -> None:
        """Makes ``instance`` the ``item`` that a write of it left, with its other changes on top (ADR 0066).

        ``basis`` is that write's, or the call's that found it stored. The changes are those that the write did not
        store (:meth:`_kept`); an instance that was never read nor written has none, but an address. ``applied``:
        whether this call wrote it, as in :meth:`_assign_written`.

        Tasks that share an instance get their answers in any order. With a version, the instance takes the item with
        its version whole, unless it holds a newer one (:meth:`_holds_newer`), and the changes go on top when it follows
        from the item that they were made on. Without one,
        an answer that comes after that of another write is taken as it is when it holds what changed in the
        instance since this write was called: then it is the newer item. Otherwise the instance takes over what this
        update set, and keeps the rest. When both changed one attribute, nothing tells which value is the later one:
        the instance is behind its item until it is read again.
        A change that would undo what another writer stored in its field (:meth:`_contradicted`) is noted as astray.
        """
        schema = self.schema
        state = schema.state(instance)
        if state is None:
            self._assign_written(instance, item, operation, applied=applied)
            return
        now, base = state.last, basis.base
        kept = self._kept(instance, basis)
        #: Changes that are not of this item: another writer changed the same fields, for one.
        astray = {name for name in state.astray if name in kept} if state.astray else set[str]()
        if schema.version_field is not None:
            if self._holds_newer(instance, basis, item):
                if self._is_undecided(state, basis):
                    self._leave_undecided(instance, basis)
                else:
                    self._end_changes(instance, basis)
                return
            # A write with a token that was made before checks nothing, and another writer may have written the item
            # until a transaction's was read: then it holds another version than the one that this write stored.
            version = item.get(schema.version_field.attribute)
            chain = basis.chain()
            its_own = basis.stores is None or (
                (basis.left is None or _same_version(version, basis.left))
                and all(one.checked or one.stores is None for one in chain)
            )
            follows = state.reads is basis.reads and its_own
            if now is not None and kept and not follows:
                for name in kept:
                    attribute = schema.fields[name].attribute
                    # Of a projection, nothing is known of the fields that it left out: no answer can contradict them.
                    known = not state.partial or state.read is None or attribute in state.read
                    if known and not schema.reads_alike(name, now, item):
                        astray.add(name)
            elif now is not None and kept and not basis.is_exact():
                # The item had no version, which another writer that stores none left so.
                astray |= self._contradicted(instance, kept, item, chain)
            elif (
                now is None
                and kept
                and not self._is_its_own((*self._pending_bases(state), basis, *basis.settled), item)
            ):  # assigned since a cut put, which need not have made this item
                astray |= kept.keys()
        else:
            mine: Collection[str] = basis.stores or ()
            if basis.settled:
                mine = {*mine, *(name for one in basis.settled for name in one.stores or ())}
            sets, before = state.sets or {}, basis.sets or {}
            if mine:
                state.sets = {**sets, **dict.fromkeys(mine, object())}
            if state.behind and state.fell is not basis.fell:
                # It fell behind since: this item need not hold what the other write left. Nor need that of an
                # update that is still to be answered hold what this one set.
                self._end_changes(instance, basis)
                self._fall_behind(instance)
                return
            if now is not None and now is not base:
                computed = schema._computed_attributes
                changed = {
                    name
                    for name in now.keys() | item.keys()
                    if name not in computed
                    and not _same_stored(now, item, name)
                    and (
                        sets.get(name) is not before.get(name)
                        or (base is not None and not _same_stored(now, base, name))
                    )
                }
                puts = basis.stores is None or any(one.stores is None for one in basis.settled)
                if state.behind or (changed and (puts or not changed.isdisjoint(mine))):
                    # As changed, for the answers still to come.
                    self._end_changes(instance, basis)
                    given = state.gave()
                    state.stored, state.reads = dict(now), object()
                    state.given = (state.stored, given)
                    self._fall_behind(instance)
                    return
                if changed:
                    others = {name: value for name, value in now.items() if name not in mine}
                    item = others | {name: value for name, value in item.items() if name in mine}
            if kept:
                astray |= self._contradicted(instance, kept, item, (basis, *basis.settled))
        if kept and (state.pending or state.loose):
            kept = self._as_assigned(state, kept, item)
        self._assign_written(instance, item, operation, applied=applied)
        for name, value in kept.items():
            schema.adapter.set(instance, name, value)
        if astray:
            astray &= schema.unsaved(instance, item, state.gave())
        if astray and not state.partial:  # that refuses the same writes already
            state.astray, state.fell = frozenset(astray), object()

    def _holds_newer(self, instance: M, basis: _Basis, item: Mapping[str, Any]) -> bool:
        """Whether ``instance`` was given an item since that is newer than the ``item`` that a write of it left.

        The write checked its version: its item came right after the one that the instance held then, or right after
        that of a cut write which had checked that one. So any other item, which a ``put()`` stored or a read showed,
        came after them all, and so did a delete. If the instance took this one back, its next ``put()``, which checks
        nothing, would undo the newer one. A put among them checked nothing: :meth:`_is_undecided` tells.
        """
        state, field = self.schema.state(instance), self.schema.version_field
        if field is None or state is None:
            return False
        version = item.get(field.attribute)
        chain = basis.chain()
        base = (basis.base or {}).get(field.attribute)
        if not _same_version(version, basis.left):
            return False
        if not all(
            (one.checked or one.stores is None) and (one.base or {}).get(field.attribute) == base for one in chain
        ):
            return False
        if state.behind and state.fell is not basis.fell:
            return True  # a later write was applied and not read
        if state.last is None:
            return basis.base is not None  # it was deleted since
        now = state.last.get(field.attribute)
        return now not in (None, base) and not any(_same_version(now, one.left) for one in chain)

    def _is_undecided(self, state: ModelState, basis: _Basis) -> bool:
        """Whether the item of an instance that :meth:`_holds_newer` may be older than what the write of ``basis`` left.

        A ``put()`` stored it that was called before this write, and on another item than this one: the one that this
        write was made on came between the two calls, so that the put was applied before that one, or after this write.

        Or this write, or one that it was made on, is a put itself, which may have replaced any item: only a put that
        was called once that one was found stored came after it.
        """
        field = self.schema.version_field
        if field is None:
            return False
        called, made_on, left = state.put or (0, None, None)
        by_put = left is not None and state.last is not None and state.last.get(field.attribute) == left
        for one in basis.chain():
            if one.stores is None and not one.checked and not (by_put and one.found is not None and called > one.found):
                return True
        return by_put and called < basis.at and (basis.base or {}).get(field.attribute) != made_on

    def _leave_undecided(self, instance: M, basis: _Basis) -> None:
        """Ends the changes that the write of ``basis`` stored: nothing tells whether ``instance`` holds its item."""
        self._end_changes(instance, basis)
        self._fall_behind(instance)

    def _contradicted(
        self, instance: M, names: Iterable[str], item: dict[str, Any], bases: Iterable[_Basis] = ()
    ) -> set[str]:
        """The changes ``names`` of ``instance`` that would replace a value of another writer's in ``item``.

        The application never saw that value: it is neither the one that the instance was given last, nor one that its
        own writes may have stored (the pending ones, and ``bases``), nor the change itself. Without a version nothing
        else tells it, and a ``save()`` would undo an answered write.
        """
        schema = self.schema
        state = schema.state(instance)
        assert state is not None
        base = state.last
        found = {
            name
            for name in names
            if (base is None or not schema.reads_alike(name, base, item))
            and (not state.partial or state.read is None or schema.fields[name].attribute in state.read)
        }
        if not found:
            return found
        found &= schema.unsaved(instance, item, only={schema.fields[name].attribute for name in found})
        own = sorted({id(one): one for one in (*self._pending_bases(state), *bases)}.values(), key=lambda one: one.at)
        return {name for name in found if not self._may_have_stored(own, base, item, schema.fields[name].attribute)}

    def _may_have_stored(
        self, own: Iterable[_Basis], base: dict[str, Any] | None, item: dict[str, Any], attribute: str
    ) -> bool:
        """Whether some of the writes ``own``, made on ``base`` one after another, store what ``item`` holds there.

        Also when nothing is known of the attribute: the instance was never read, and none of them stores it whole.
        A put on the item that an earlier write left (:class:`_View`) stores the values of that item with its own, and
        some may be another writer's. Whose they are is judged by that item: a ``before_save`` hook may have made
        others of them, as of the instance's own.
        """
        held, known = [base] if base is not None else [], base is not None
        for one in own:
            if one.stores is None:
                known = True
                on, names = one.made_on or (None, frozenset[str]())
                if (
                    on is None
                    or any(self.schema.fields[name].attribute == attribute for name in names)
                    or any(_same_stored(earlier, on, attribute) for earlier in held)
                ):
                    held.append(one.item or {})
            elif attribute in one.stores:
                actions = [action for action in one.actions if str(action.path.elements[0]) == attribute]
                for before in held[:_OWN_VALUES] or ([{}] if one.stores[attribute] else []):
                    with contextlib.suppress(DynamoxyError):  # it does not apply to this one
                        held.append(self._evaluate(before, actions))
        return any(_same_stored(one, item, attribute) for one in held) or not (held or known)

    def _kept(self, instance: M, basis: _Basis, *, address: bool = True) -> dict[str, Any]:
        """The application's changes that a write did not store, by field: they go on top of the item that it left.

        A put stored its item. An update stored the attributes that it sets, unless they were assigned again since it
        was called. So did the writes that it was made on, whose items ``instance`` never took. The item may hold other
        writes that were cut as well: what was assigned since one of them is a change. What a read or another task's
        answer gave the instance since is none.

        Of an instance that no read nor put gave an item, an update knows the key only: it is an ``address``, and has
        no changes. Once its item was deleted, the changes are what was assigned since. A put stores the values of both
        all the same.
        """
        schema = self.schema
        state = schema.state(instance)
        assert state is not None
        last, get = state.last, schema.adapter.get
        if (
            last is not None
            and not state.pending
            and not state.loose
            and not basis.settled
            and basis.stores is not None
        ):
            # Most updates: what is below, for this one write.
            unsaved = schema.unsaved(instance, last, state.gave())
            later = set()
            for name, value in (basis.values or {}).items():
                now = get(instance, name)
                if now is not value and schema.differs(name, now, value) and (basis.base is last or name in unsaved):
                    later.add(name)
            if not unsaved:
                return {name: get(instance, name) for name in later} if later else {}
            kept = (unsaved - self._stores(basis)) | later
            return {name: get(instance, name) for name in schema.fields if name in kept}
        stored = (basis, *basis.settled)
        known = {id(one) for one in stored}
        maybe = [one for one in self._pending_bases(state) if id(one) not in known]
        emptied = address and state.emptied
        address = address and last is None and not emptied and all(one.stores is not None for one in stored)
        if address and all(one.stores is not None for one in maybe):
            return {}
        unsaved = schema.unsaved(instance, last, state.gave() if emptied or last is not None else None)
        kept = set() if address else set(unsaved)
        for one in sorted((*stored, *maybe), key=lambda one: one.at):  # the last write of a field decides
            later = self._later(instance, state, one)
            if one.base is not last or (emptied and one.at <= state.ended):  # what another item gave it is no change
                later &= unsaved
            kept |= later
            if id(one) in known:
                kept -= self._stores(one) - later
        return {name: get(instance, name) for name in schema.fields if name in kept}

    def _later(self, instance: M, state: ModelState, basis: _Basis) -> set[str]:
        """The fields that were assigned since the write of ``basis`` was called, of those that it may have stored.

        They are changes, also a value that is what the instance was read with: the item may hold the write's.
        """
        get = functools.partial(self.schema.adapter.get, instance)
        then = basis.values or {}
        later = set(then)
        if basis.stores is None:
            later = self.schema.unsaved(instance, basis.item, state.gave() if basis.item is state.last else None)
            then = then or basis.called or {}
        later = {name for name in later if name not in then or self.schema.differs(name, get(name), then[name])}
        # What the hooks of a cut put made of a value assigns nothing.
        if later and (state.pending or state.loose):
            for one in self._pending_bases(state):
                hooked = one.called or {}
                later -= {
                    name
                    for name in later & hooked.keys() & then.keys()
                    if not self.schema.differs(name, hooked[name], then[name])
                    and self._is_stored_in(one.item or {}, name, get(name))
                }
        return later

    def _stores(self, basis: _Basis) -> AbstractSet[str]:
        """The fields that the write of ``basis`` stores for sure, if it was applied."""
        if basis.stores is None:
            return self.schema.fields.keys()
        stores, fields = basis.stores, self.schema.fields
        return {name for name in basis.values or () if fields[name].attribute in stores}

    def _reassigned(self, instance: M) -> set[str]:
        """The fields that were assigned since a cut write that may have stored them (:meth:`_later`)."""
        state = self.schema.state(instance)
        if state is None or (state.pending is None and state.loose is None):
            return set()
        maybe = [one for one in self._pending_bases(state) if one.base is state.last and one.at > state.ended]
        return {name for one in maybe for name in self._later(instance, state, one)}

    def _end_changes(self, instance: M, basis: _Basis) -> None:
        """Ends the changes that an answered write stored or replaced, when ``instance`` does not take its item."""
        state = self.schema.state(instance)
        if state is not None and state.last is not None:
            unsaved = self.schema.unsaved(instance, state.last, state.gave())
            if unsaved:
                self.schema.give(instance, unsaved - self._kept(instance, basis, address=False).keys())

    def _assign(self, instance: M, source: M, item: dict[str, Any]) -> None:
        adapter = self.schema.adapter
        assign = getattr(adapter, "assign", None)
        if assign is not None:
            assign(instance, source, self.schema.fields)
        else:
            for name in self.schema.fields:
                adapter.set(instance, name, adapter.get(source, name))
        state = self.schema.state(instance)
        if state is not None:
            state.stored = dict(item)
            state.reads = object()
            state.repository = self
            state.partial = None
            state.caught_up()
            read = self.schema.state(source)
            state.given = (state.stored, read.given[1]) if read is not None and read.given is not None else None

    def _partial_decoder(self, read: frozenset[str]) -> Callable[[dict[str, Any]], M]:
        """How ``project(..., as_model=True)`` decodes items: partial instances bound to this repository."""
        decode_partial = self.schema.decode_partial
        return lambda item: decode_partial(item, read, self)

    def query(
        self,
        *values: KeyValue[M],
        index: str | GlobalIndex | LocalIndex | None = None,
        consistent: bool = False,
        key: Mapping[str, Any] | None = None,
        **key_values: Never,
    ) -> Query[M]:
        """Items of one partition of the table or of an index.

        ``values`` give the partition key (its field, or the fields its template uses:
        ``Order.customer_id.eq("c1")``) and optionally the sort key, checked like the fields'
        values on writes. ``key``
        gives them as stored instead, by attribute name, used as they are
        (``key={"email": "Ada@Example.com"}`` reaches entries stored before a validator
        lower-cased new ones). Without a sort key value, a templated sort key with
        a constant prefix (``"ORDER#{order_id}"``) restricts the query to this model's items.
        Add sort key conditions with ``.where()`` and filters with ``.filter()``.
        ``consistent=True`` reads with strong consistency (twice the read cost), which global
        secondary indexes do not support. Entries of a global index that does not hold every
        field (``KEYS_ONLY``, ``INCLUDE``) are read with ``.hydrate()`` (full items) or
        ``.project(...)`` (dicts); other reads of them raise ``ValueError`` before any request.
        A query of a guard item's partition (a unique value's) reads nothing, without a request,
        and so does a query of an index keyed on the type attribute (``entity=FieldValue``) with
        another entity's value: that partition holds no item of the model. A query of a model
        without an entity leaves out the items another model of the table claims, and a model of a
        sort key prefix those of a longer prefix that starts with it, checking the prefixes on
        the client where the key condition reads the sort key.

        Example::

            orders.query(Order.customer_id.eq("c1")).where(Order.sk.begins_with("ORDER#2024")).descending()
            users.query(User.email.eq("ada@example.com"), index=User.by_email).first()
            orders.query(Order.customer_id.eq("c1"), consistent=True)  # reflects every write that succeeded

        Raises:
            ValueError: The index or the key arguments are unknown or incomplete, or ``key`` holds
                a value that is not a stored key value.
            ValidationError: A key value is refused, or ``consistent=True`` targets a global
                secondary index (DynamoDB's answer, before the request).
        """
        spec = self._index(index)
        partition_spec = spec.partition_key if spec is not None else self.schema.partition_key
        sort_spec = spec.sort_key if spec is not None else self.schema.sort_key
        assert partition_spec is not None
        if key_values or (key is not None and not isinstance(key, Mapping)):  # key="k1" may name a field
            if values:
                raise TypeError(f"{self.model_class.__name__}.query(): give the key as values of fields only")
            self.schema.refuse_untyped_key((), "query", spec)
        named: Mapping[str, Any] = self.schema.named_values(values, "query")
        if key is not None:
            if named:
                raise ValueError(
                    f"{self.model_class.__name__}.query() takes the key as field values or as stored (key=), not both"
                )
            remaining = self._stored_query_key(spec, partition_spec, sort_spec, key)
            partition_value = remaining.pop(partition_spec.attribute)
        else:
            try:
                if spec is None:
                    partition_value, remaining = self._partition_value(partition_spec, named)
                else:
                    partition_value, remaining = self.schema.index_key(spec, named)
            except ValueError as error:
                raise ValueError(f"{error}{self._target_hint(spec, named)}") from None
        condition: Condition = F(partition_spec.attribute) == partition_value
        automatic: Condition | None = None
        explicit = False
        if sort_spec is not None and key is not None and sort_spec.attribute in remaining:
            condition = condition & (F(sort_spec.attribute) == remaining.pop(sort_spec.attribute))
            explicit = True
        elif sort_spec is not None:
            sort_condition, is_automatic, remaining = self._sort_condition(sort_spec, remaining, named)
            if is_automatic:
                automatic = sort_condition
            elif sort_condition is not None:
                condition = condition & sort_condition
                explicit = True
        if remaining:
            raise ValueError(
                f"{self.model_class.__name__}.query(): unexpected arguments {', '.join(sorted(remaining))}"
            )
        prefix = self.schema.sort_key_prefix
        table_sort = self.schema.sort_key
        reads_table_sort = (
            sort_spec is not None and table_sort is not None and sort_spec.attribute == table_sort.attribute
        )
        if prefix is not None and not explicit and reads_table_sort:
            # The model's items in the partition (entity=SortKeyPrefix): a template's longer prefix
            # selects them already.
            assert sort_spec is not None
            template = sort_spec.template
            if template is None or not template.prefix.startswith(prefix):
                automatic = F(sort_spec.attribute).begins_with(prefix)
        options: dict[str, Any] = self._reader_options(spec, query=True)
        empty = guard_partition(self.schema, partition_spec.attribute, partition_value)
        type_attribute = self.schema.type_attribute
        if type_attribute is not None and partition_spec.attribute == type_attribute:
            # Keyed on the type attribute (entity=FieldValue): each partition holds the items of one
            # entity, the model's or another's (none of the model's items).
            empty = empty or partition_value != self.schema.entity
        elif explicit and sort_spec is not None and sort_spec.attribute == type_attribute:
            # A sort key value of the type attribute, which may be another entity's.
            options = dict(options, checks=(*options.get("checks", ()), *options.get("where_checks", ())))
        return Query(
            self.client,
            self.table_name,
            decode=self._load,
            model=self.model_class,
            index=spec.name if spec is not None else None,
            global_index=spec is not None and spec.kind == "global",
            key_condition=condition,
            consistent=consistent,
            hydrate=self._hydrate,
            decode_page=self._load_page,
            decode_partial=self._partial_decoder,
            auto_sort=automatic,
            explicit_sort=explicit,
            empty=empty,
            **options,
        )

    def _target_hint(self, spec: IndexSpec | None, key_values: Mapping[str, Any]) -> str:
        """For key arguments that miss the partition key of what a query reads: the target they fit.

        ``users.query(User.email.eq(...))`` gives the partition key of the index ``by_email``, not the
        table's: the hint says to add ``index=User.by_email`` (or to leave ``index=`` out).
        """
        schema = self.schema
        targets: list[tuple[IndexSpec | None, FieldSpec | None]] = [
            (None, schema.partition_key),
            *((index, index.partition_key) for index in schema.indexes.values()),
        ]
        for target, partition in targets:
            if target is spec or partition is None:
                continue
            fields = partition.template.fields if partition.template is not None else ()
            if not ({partition.name, partition.attribute} & key_values.keys()) and not (
                fields and all(name in key_values for name in fields)
            ):
                continue
            given = ", ".join(schema.key_argument(name) for name in (fields or (partition.name,)))
            if target is None:
                return f"; {given} gives the table's partition key: query the table, without index="
            argument = index_argument(schema, target)
            return f"; {given} gives the partition key of index {target.name!r}: query it with {argument}"
        return ""

    def _stored_query_key(
        self, spec: IndexSpec | None, partition: FieldSpec, sort: FieldSpec | None, key: Mapping[str, Any]
    ) -> dict[str, Any]:
        """The values of ``query(key=...)``, by attribute name: the partition key, and the sort key if given.

        Raises:
            ValueError: An attribute is not a key of what the query reads, the partition key is
                missing, or a value is not a stored key value (``S``, ``N`` or ``B``).
        """
        model = self.model_class.__name__
        target = f"index {spec.name!r}" if spec is not None else "the table"
        names = [partition.attribute] + ([sort.attribute] if sort is not None else [])
        unknown = sorted(name for name in key if name not in names)
        if unknown or partition.attribute not in key:
            expected = " and optionally ".join(repr(name) for name in names)
            raise ValueError(
                f"{model}.query(key=...) of {target} takes its key attributes as stored, {expected}; got "
                f"{', '.join(repr(name) for name in key) or 'none'}"
            )
        for name, value in key.items():
            field = partition if name == partition.attribute else sort
            assert field is not None
            if not _is_stored_key_value(field, value):
                raise ValueError(
                    f"{model}.query(key=...): {name!r} must hold its stored value ({field.codec.key_type()}), not "
                    f"{type(value).__name__}: give field values as {self.schema.key_argument(field.name)} instead"
                )
            self.schema._check_template(field, value)
        self.schema.check_key_values(key, reading=True)
        table_sort = self.schema.sort_key
        if table_sort is not None and table_sort.attribute in key:
            self.schema.check_prefix(key)  # another entity's item otherwise
        return dict(key)

    def _index(self, index: str | GlobalIndex | LocalIndex | None) -> IndexSpec | None:
        if index is None:
            return None
        name = index if isinstance(index, str) else index.name
        spec = self.schema.indexes.get(name or "")
        if spec is None:
            known = ", ".join(self.schema.indexes) or "none"
            raise ValueError(f"{self.model_class.__name__} has no index {name!r} (indexes: {known})")
        return spec

    def _partition_value(self, spec: FieldSpec, key_values: Mapping[str, Any]) -> tuple[Any, dict[str, Any]]:
        remaining = dict(key_values)
        used: set[str] = set()
        value = self.schema._key_value(spec, remaining, [], used)
        for name in used:
            remaining.pop(name, None)
        return value, remaining

    def _sort_condition(
        self, spec: FieldSpec, remaining: dict[str, Any], arguments: Mapping[str, Any]
    ) -> tuple[Condition | None, bool, dict[str, Any]]:
        """The sort key condition of a query, whether dynamoxy added it, and the unused arguments.

        A sort key value among the arguments selects it, and so do values of every field of its
        template, some of which the partition key may use too (``"ORG#{org_id}"`` and
        ``"MEMBER#{org_id}#{user_id}"``), as long as one of them is not the partition key's
        (``remaining`` holds the arguments the partition key left, ``arguments`` all of them).
        Otherwise a template's constant prefix (``"ORDER#{order_id}"``) or a constant template
        restricts the query to this model's items.
        """
        template = spec.template
        names = {spec.name, spec.attribute}
        fields = template.fields if template is not None else ()
        if names & remaining.keys() or (
            fields and all(name in arguments for name in fields) and any(name in remaining for name in fields)
        ):
            value, unused = self._partition_value(spec, arguments)
            table_sort = self.schema.sort_key
            if table_sort is not None and spec.attribute == table_sort.attribute:
                self.schema.check_prefix({spec.attribute: value})  # another entity's item otherwise
            return F(spec.attribute) == value, False, {name: remaining[name] for name in remaining if name in unused}
        if template is not None and template.prefix and not template.is_constant:
            return F(spec.attribute).begins_with(template.prefix), True, remaining
        if template is not None and template.is_constant:
            return F(spec.attribute) == template.template, True, remaining
        return None, False, remaining

    async def _hydrate(self, items: list[dict[str, Any]], consistent: bool) -> list[dict[str, Any] | None]:
        """The full items of index entries, in order (``None`` for items deleted meanwhile)."""
        keys = [self.schema.key_values(item) for item in items]
        full = await self.table.batch_get(keys, consistent=consistent)
        identity = self.schema._key_identity
        by_key = {identity(item): item for item in full}
        return [by_key.get(identity(key)) for key in keys]

    def scan(self, *, index: str | GlobalIndex | LocalIndex | None = None, consistent: bool = False) -> Scan[M]:
        """Every item of this model, in the table or an index.

        Other models' items are left out (for a model without an entity, the items that another
        model of the table claims), and so are guard items of unique values.
        Combine with ``.filter()``, ``.segments(n)`` for parallel scans and ``.limit()``.
        ``consistent=True`` reads with strong consistency (not on global secondary indexes).

        Raises:
            ValueError: The index is unknown.
            ValidationError: ``consistent=True`` targets a global secondary index.
        """
        spec = self._index(index)
        return Scan(
            self.client,
            self.table_name,
            decode=self._load,
            model=self.model_class,
            index=spec.name if spec is not None else None,
            global_index=spec is not None and spec.kind == "global",
            consistent=consistent,
            hydrate=self._hydrate,
            decode_page=self._load_page,
            decode_partial=self._partial_decoder,
            **self._reader_options(spec, query=False),
        )

    async def count(
        self,
        *values: KeyValue[M],
        index: str | GlobalIndex | LocalIndex | None = None,
        consistent: bool = False,
        key: Mapping[str, Any] = MISSING,
        **key_values: Never,
    ) -> int:
        """Items in a partition (``query`` arguments), or of the whole model without arguments."""
        if values or key is not MISSING or key_values:
            # A key of None is one the caller lacks: query() refuses it, rather than count everything.
            stored = None if key is MISSING else key
            return await self.query(*values, index=index, consistent=consistent, key=stored, **key_values).count()
        return await self.scan(index=index, consistent=consistent).count()

    async def batch_get(
        self,
        keys: Iterable[KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any]],
        *,
        consistent: bool = False,
        on_decode_error: DecodeErrorHandler | None = None,
    ) -> list[M]:
        """Reads many items by key; missing keys are skipped and order follows ``keys``.

        A key given more than once is read and decoded once: the list holds the same instance in each of its places.
        Keys are values of the key field (``User.user_id.eq("u1")``), tuples of them for keys of
        several fields, or stored keys (``User.key(...)``). Keys
        whose item is another model's, or a guard item, are skipped as missing (see :meth:`get`).

        ``on_decode_error`` is given each stored item that does not decode, once, with its
        ``ItemDecodeError``, and the other items are returned (see
        :meth:`dynamoxy.query.Query.on_decode_error`).

        Raises:
            ItemDecodeError: A stored item does not decode, and there is no ``on_decode_error``.
            UnprocessedItemsError: DynamoDB left keys unprocessed after the retries. No item was
                decoded, and ``on_decode_error`` not called: for the items that were read, make a
                call for each 100 keys, and handle the error of each.
        """
        if on_decode_error is not None:
            check_decode_error_handler(on_decode_error)
        keys = list(keys)
        for key in keys:
            first = key[0] if isinstance(key, tuple) and key else key
            if type(first) is not KeyValue and not isinstance(first, (Mapping, self.model_class)):
                self.schema.refuse_untyped_key((first,), "batch_get")
        stored = [self._target_key(key) for key in keys]
        identity = self.schema._key_identity
        unique: dict[Any, dict[str, Any]] = {}
        for key in stored:
            unique.setdefault(identity(key), key)
        if not unique:
            return []
        output = await self.client.call(
            "batch_get",
            "BatchGetItem",
            table=self.table_name,
            model=self.model_class,
            request_items={self.table_name: {"keys": list(unique.values()), "consistent_read": consistent}},
        )
        pending = output["unprocessed_keys"].get(self.table_name)
        if pending and pending["keys"]:
            raise unprocessed_items_error(
                f"keys of {self.table_name}", [("get", key) for key in pending["keys"]], output
            )
        found = {identity(item): item for item in output["items"].get(self.table_name, [])}
        result: list[M] = []
        # One instance for each key: a list of keys from a request may repeat one key of a large item many times.
        instances: dict[Any, M | None] = {}
        for key in stored:
            known = identity(key)
            if known in instances:
                instance = instances[known]
                if instance is not None:
                    result.append(instance)
                continue
            instances[known] = None  # an item that does not decode is reported once
            item = found.get(known)
            try:
                instance = self._found(item)
            except ItemDecodeError as error:
                if on_decode_error is None:
                    raise
                failure = error
            else:
                if instance is not None:
                    instances[known] = instance
                    result.append(instance)
                continue
            assert item is not None
            emit_decode_error(self.client, failure, table=self.table_name, operation="BatchGetItem")
            await maybe_await(on_decode_error(failure, item))
        return result

    # ---- writes ---------------------------------------------------------------------------
    #
    # Every write is planned first (validation, automatic fields, conditions, guard items) and
    # then executed: one native call when the plan has one operation, a transaction otherwise.
    # Transactions (`client.transaction()`) execute the plans of several writes together.

    def _prepare(
        self,
        instance: M,
        mode: str,
        *,
        version_seed: str | None = None,
        write_seed: str | None = None,
        edited: Unchanged | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], str | None]:
        """Validates and computes the stored item. Returns (item, changes to apply, expected version).

        Except for creates, the item keeps the attributes of the loaded item that no field declares.
        It holds a new write id, also in a batch; in a transaction, the one its ``write_seed`` derives.
        """
        schema = self.schema
        if self._own(instance) is None:
            raise TypeError(f"expected a {self.model_class.__name__}, got {type(instance).__name__}")
        self._refuse_partial(instance, f"{mode}()")
        schema.validate(instance)
        values = schema.values(instance)
        changes: dict[str, Any] = {}
        if schema._timestamps:
            now = self.client._utcnow()
            if schema.created_at_field is not None and values.get(schema.created_at_field.name) is None:
                changes[schema.created_at_field.name] = schema.automatic_time(schema.created_at_field, now)
            updated_at = schema.updated_at_field
            if updated_at is not None:
                kept = edited.updated_at if edited is not None else None
                changes[updated_at.name] = schema.automatic_time(updated_at, now) if kept is None else kept
        expected: str | None = None
        if schema.version_field is not None:
            expected = values.get(schema.version_field.name)
            changes[schema.version_field.name] = new_version(version_seed)
        values.update(changes)
        if schema._derived:
            derived = schema.render_derived(values)
            values.update(derived)
            changes.update(derived)
        for name, codec in schema._epoch_fields:
            value = values.get(name)
            if value is not None and (stored := codec.validate(value)) is not value:
                changes[name] = stored  # the instance holds what a read returns
        item = schema._encode_rendered(values)
        schema.check_documents(item)
        schema.check_prefix(item)
        schema.check_claims(item)
        if mode != "create":
            stored = self._stored(instance)
            if edited is not None and self._elsewhere(schema.state(instance)):
                stored = edited.item  # it was written to another table since, whose item it holds
            if stored is not None:
                kept = self._check_unchanged(stored, item)  # what changes no value stays as stored
                item.update(kept)
                if schema._derived:
                    # Derived key fields of the instance hold the key as stored too.
                    fields = schema.fields
                    changes.update(
                        (name, value)
                        for name, value in schema.decode_attributes(kept).items()
                        if fields[name].template is not None
                    )
                item = self._with_undeclared(stored, item)
        if schema.write_ids:
            # Replaces the id of the write that stored the loaded item.
            item[WRITE_ID_ATTRIBUTE] = new_write_id(write_seed)
        check_item_size(item, f"a {self.model_class.__name__} item")
        return item, changes, expected

    def _check_readable(self, spec: FieldSpec, codec: object, encoded: Any, *, part: bool = False) -> None:
        """Refuses a value that an update stores in ``spec`` and that cannot be read back (:func:`unreadable_document`).

        Raises:
            ValidationError: It holds a nested document with an invalid value, changed in place.
        """
        problem = unreadable_document(codec, encoded, part=part)
        if problem is not None:
            raise validation_error(
                f"{self.model_class.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem)]
            )

    def _check_untyped(self, spec: FieldSpec, action: UpdateAction) -> None:
        """Refuses what an ``action`` on an untyped path (``F("limits", "tries")``) stores and ``spec`` does not read.

        A typed path has checked its values itself, and the caller checks a whole field's value.

        Raises:
            ValidationError: A value is not of the type of what the path leads to.
        """
        operand = action.operand
        if (
            action.kind == "ADD"
            and type(operand) is Value
            and type(operand.value) is int
            and type(spec.codec) is IntCodec
        ):
            return  # the common case, which nothing refuses (a path into a number leads nowhere)
        steps = action.path.elements[1:]
        codec, _ = at_steps(spec.codec, steps)
        if codec is None or not isinstance(codec, Codec):
            return
        amounts: list[Any] = []  # numbers added
        values: list[tuple[Any, bool]] = []
        if action.kind == "SET":
            given = operand.default if isinstance(operand, IfNotExists) else operand
            nothing = isinstance(given, Value) and given.value is None  # a NULL is stored, not removed
            if steps or nothing or isinstance(operand, ListAppend):
                values = stored_literals(operand)
            if isinstance(operand, Arithmetic):
                amounts = [value for part in (operand.left, operand.right) for value, _ in stored_literals(part)]
        elif action.kind == "ADD" and isinstance(operand, Value):
            if isinstance(operand.value, (set, frozenset)):
                values = [(operand.value, False)]
            else:
                amounts = [operand.value]
        checks: list[tuple[Any, Any, bool]] = [(codec, value, part) for value, part in values]
        inner = codec
        while isinstance(inner, (OptionalCodec, RootModelCodec)):
            inner = inner.inner
        # Only the type of an amount is checked: the rules of a RootModel are for the sum.
        if isinstance(inner, (IntCodec, AnyCodec)) or inner.dynamo_type not in (None, "N"):
            checks += [(inner, amount, False) for amount in amounts]
        for reads, value, part in checks:
            stored = _as_stored(value)
            if stored is MISSING:
                continue  # said when the request is built
            problem = unreadable_value(reads, stored, part=part)
            if problem is not None:
                at = f" (at {action.path.shown()})" if steps else ""
                raise validation_error(
                    f"{self.model_class.__name__}.{spec.name}: {problem}{at}",
                    [FieldError(spec.name, f"{problem}{at}", value)],
                )

    def _checked_member(self, spec: FieldSpec, action: UpdateAction) -> UpdateAction:
        """``action`` on a path into ``spec``, checked by the field of a nested document that it writes, if any.

        A value set outright must satisfy that field (and is stored as its validators return it), and
        a field that every document needs cannot be removed: the item would not read back.

        Raises:
            ValidationError: The field refuses the value, or its removal.
        """
        member = member_field(spec.codec, action.path.elements[1:])
        if member is None:
            return action
        operand = action.operand
        default = isinstance(operand, IfNotExists)
        given = operand.default if isinstance(operand, IfNotExists) else operand
        problem: str | None = None
        value: Any = None
        if action.kind == "REMOVE":
            if member.empty() is MISSING and not member.has_default:
                problem = "is required and cannot be removed: set a value instead"
        elif action.kind == "SET" and isinstance(given, Value) and given.value is not None:
            value = given.value if action.path._encoder is not None else _as_stored(given.value)
            if value is MISSING:
                return action  # said when the request is built
            value = member.codec.decode(value)
            try:
                checked = member.validate(value)
            except ValueError as error:
                problem = f"holds an invalid value: {error}"
            else:
                if checked is not value and checked != value:
                    stored = Value(member.codec.encode(checked))
                    return UpdateAction("SET", action.path, IfNotExists(action.path, stored) if default else stored)
        if problem is None:
            return action
        problem = f"{problem} (at {action.path.shown()})"
        raise validation_error(
            f"{self.model_class.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem, value)]
        )

    def _checked_part(self, spec: FieldSpec, action: UpdateAction) -> UpdateAction:
        """``action``, with what it stores inside ``spec`` checked as pydantic checks it in a value of the whole field.

        That is an element of a list, a member of a map, and what is appended to a list or added to a set. They are
        stored as pydantic's validators return them. (:meth:`_checked_member` checks fields of nested documents.)
        What is deleted from a set is deleted both as given and as they return it, so that ``delete()`` of a value
        undoes its ``add()``, and values stored without the validators can go too.

        Raises:
            ValidationError: Pydantic refuses the value, or the key of the member.
        """
        operand = action.operand
        steps = action.path.elements[1:]
        if action.kind == "SET":
            several = isinstance(operand, ListAppend)
            if not several and (not steps or member_field(spec.codec, steps) is not None):
                return action
        elif isinstance(operand, Value) and isinstance(operand.value, (set, frozenset)):  # ADD or DELETE
            several = True
        else:
            return action
        given: Any = None
        try:
            codec, rules = rules_at(spec, (*steps, 0) if several else steps)
            if codec is None or rules is None:
                return action

            def checked(value: Any, codec: Codec[Any] = codec, rules: Callable[[Any], Any] = rules) -> Any:
                nonlocal given
                given = value
                decoded = codec.decode(value)
                result = rules(decoded)
                return value if result is decoded or result == decoded else codec.encode(result)

            def literal(value: Any) -> Any:
                if action.path.encoder is None:
                    value = _as_stored(value)
                if value is MISSING:
                    return value  # said when the request is built
                if action.kind == "DELETE":
                    also = set(value)
                    for element in value:
                        with contextlib.suppress(ValueError, TypeError, ArithmeticError):  # no element is stored so
                            also.add(checked(element))
                    return also
                return type(value)(map(checked, value)) if several else checked(value)

            return UpdateAction(action.kind, action.path, with_literals(operand, literal, parts=several))
        except ValueError as error:
            if action.kind == "DELETE":
                return action
            problem = f"holds an invalid value: {error} (at {action.path.shown()})"
        raise validation_error(
            f"{self.model_class.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem, given)]
        )

    def _check_default(self, spec: FieldSpec, action: UpdateAction) -> None:
        """Checks the value ``set_if_not_exists()`` would store as a value set outright is checked.

        Raises:
            ValidationError: The field refuses the value (a separator of a key template it feeds,
                a constraint).
        """
        operand = action.operand
        if not (action.kind == "SET" and isinstance(operand, IfNotExists) and isinstance(operand.default, Value)):
            return
        value = operand.default.value
        if value is None:
            return
        decoded = self.schema.decode_given(spec, value)
        try:
            spec.validate(decoded)
        except ValueError as error:
            model = self.model_class.__name__
            raise validation_error(
                f"{model}.{spec.name}: {error}", [FieldError(spec.name, str(error), decoded)]
            ) from None

    def _refuse_partial(self, instance: M, operation: str) -> None:
        """Refuses a write of the whole item from an instance known not to hold the item's values.

        Raises:
            ValueError: The instance is partial (``project(..., as_model=True)``).
            ConditionalCheckFailedError: It is behind its item (``ModelState.behind``; with a version a
                ``VersionConflictError``, which the check of its old version would raise).
        """
        state = self.schema.state(instance) if isinstance(instance, self.model_class) else None
        if state is not None and state.partial:
            raise ValueError(
                f"{self.model_class.__name__}.{operation}: this instance holds only the fields a projection read "
                "(project(..., as_model=True)), and writing it would store defaults for the others: change it "
                "with update(...), or read the whole item (refresh()) first"
            )
        if state is not None and state.unread and operation != "create()":  # which replaces nothing
            raise self._not_sent(
                instance,
                operation,
                "an earlier write of this instance was applied, and its item could not be read back or did not "
                "load, or two tasks changed the same attribute through this instance at once, or another task's answer "
                "replaced what a save() that waited was called with, so that the instance "
                "may not hold what is stored, or what was assigned to it: refresh() "
                "it (with a consistent read, the default), change it again and repeat this",
            )
        if state is not None and state.astray and operation != "create()":
            names = self._astray(instance, state)
            if names:
                raise self._not_sent(instance, operation, self._why_astray(names))

    def _astray(self, instance: M, state: ModelState) -> frozenset[str]:
        """The changes of ``instance`` that would undo another writer's (``ModelState.astray``).

        One that was given the stored value is no change: assigned again from now on, it was made from that.
        """
        if state.astray:
            state.astray &= self.schema.unsaved(instance, state.last, state.gave())
        return state.astray

    @staticmethod
    def _why_astray(names: Iterable[str]) -> str:
        return (
            f"{', '.join(sorted(names))} was changed in the instance and is not saved, and the change was not made "
            "from the stored item: another writer changed it since, and this would undo that write: set it with an "
            "update(), which stores it whatever the item holds, or refresh() the instance, which drops every change "
            "that is not saved, change it again and repeat this"
        )

    def _refuse_forgetting(self, instance: M, operation: str, write_seed: str | None = None) -> None:
        """Refuses a write that would make ``instance`` forget a cut update, were it cut as well (ADR 0046).

        Nothing would notice that the forgotten one was applied: the same update made again would count twice,
        and a put would take it back. Not another attempt of a pending write with its token (``write_seed``).

        Raises:
            ConditionalCheckFailedError: It keeps as many pending writes as it can, the oldest of them
                an update (with a version a ``VersionConflictError``).
        """
        state = self.schema.state(instance)
        if state is None or not self._keeps_no_more(state):
            return
        pending = [write for write in state.pending or () if not write.late]
        if write_seed is not None and any(write.write_id == new_write_id(write_seed) for write in pending):
            return
        raise self._not_sent(
            instance,
            operation,
            f"the last {len(pending)} writes of this instance were cut after they were sent, and it "
            "keeps no more of them: refresh() it (with a consistent read, the default), which shows what they did, "
            "before you write it again",
        )

    @staticmethod
    def _keeps_no_more(state: ModelState) -> bool:
        """Whether an instance keeps as many pending writes as it can, the oldest of them an update."""
        if state.pending is None or len(state.pending) < _PENDING_WRITES:
            return False
        pending = [write for write in state.pending if not write.late]
        return len(pending) >= _PENDING_WRITES and pending[0].mode == "update"

    def _held(self, instance: M) -> _Held:
        """What ``instance`` holds now: the values themselves, not copies."""
        schema = self.schema
        state = schema.state(instance)
        values = dict(instance.__dict__) if schema._dict_backed else schema.values(instance)
        return (None, values, None, None) if state is None else (state.reads, values, state.last, state.gave())

    def _refuse_replaced(self, instance: M, operation: str, held: _Held, edited: Unchanged | None = None) -> None:
        """Refuses to write ``instance`` when another task's answer replaced what was assigned to it before the call.

        ``held`` is what it held at the call, which waited since: for a ``before_save`` hook, or for the steps of the
        transaction before this one. A ``refresh()`` drops the changes, and an update may set the same field: the write
        would be answered though it stores nothing of these values. What a hook or a task assigned since, in place of
        them, is the application's own. ``edited``: it is the save of a patch() or rewrite(), whose instance is its
        own: only a hook replaced the values, and nothing is behind.

        Raises:
            ConditionalCheckFailedError: An assigned value is gone (with a version a ``VersionConflictError``). The
                instance refuses to be saved until it is read again: the same call made again would lose it too.
        """
        schema = self.schema
        state = schema.state(instance)
        reads, called, item, given = held
        if state is None or state.reads is reads:
            return
        lost = schema.unsaved(called, item, given)
        if lost:
            lost -= schema.unsaved(instance, state.last, state.gave())
        names = sorted(name for name in lost if schema.differs(name, called[name], schema.adapter.get(instance, name)))
        if not names:
            if edited is not None and state.stored is not None and not state.behind:
                edited.follow(state.stored)
            return
        if edited is None:
            self._fall_behind(instance)
        else:
            edited.refused = True
        raise self._not_sent(
            instance,
            operation,
            "while it waited, an update() or refresh() of this instance (of another task, or of a before_save hook) "
            f"replaced what was assigned to {', '.join(names)}, so that it would not be stored: refresh() the "
            "instance, change it again and repeat this",
        )

    def _not_sent(self, instance: M, operation: str, why: str) -> ConditionalCheckFailedError:
        """The error of a write that is refused before any request, until ``instance`` is read again."""
        name, version = self.model_class.__name__, self.schema.version_field
        message = f"{name}.{operation} was not sent: {why}"
        key = self._write_key(instance)
        if version is not None:
            held = self.schema.adapter.get(instance, version.name)
            return VersionConflictError(message, model=self.model_class, key=key, expected_version=held)
        return condition_failed(message, None, key)

    def _with_undeclared(self, stored: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        """``item`` with the attributes of the ``stored`` item (same key) that no field declares.

        A newer version of the application (during a rolling deploy) or another service may have
        written them: a write of the item as loaded keeps them, and ``update(F(name).remove())``
        removes one.
        """
        declared = self.schema._stored_names
        undeclared = {name: value for name, value in stored.items() if name not in declared}
        return {**undeclared, **item} if undeclared else item

    def shares_table(self, other: Repository[Any] | None) -> bool:
        """Whether ``other`` reads and writes the same table by the same client."""
        return other is not None and self.client is other.client and self.table_name == other.table_name

    def _elsewhere(self, state: ModelState | None) -> bool:
        """Whether an instance was read or written last in another table (an unbound one was not)."""
        return state is not None and state.repository is not None and not self.shares_table(state.repository)

    def _apply(
        self,
        instance: M,
        changes: Mapping[str, Any],
        item: dict[str, Any] | None,
        basis: _Basis | None = None,
        view: _View | None = None,
        left: _Left | None = None,
    ) -> None:
        """Makes ``instance`` what a put (with its ``basis``) or a delete of it left. It holds the put's values already.

        But for ``changes``, which the write made, and for what a ``view`` holds that the put was made on. What was
        assigned since the call is a change: it is not what ``item`` says. ``left``: what it held as the delete was
        called (:meth:`ModelSchema.leaves`).

        When another task's answer gave the instance another item since the call, it keeps those values. With a
        version they belong together: with this write's version, a later write would pass the check and undo this one
        (ADR 0066). Without one, it takes what this put changed (:meth:`_take_changes`).
        """
        schema = self.schema
        state = schema.state(instance)
        if basis is not None and basis.hooked is not None and state is not None:
            basis.hooked.end(state)
        if basis is not None and state is not None and item is not None:
            # When another put gave the instance its item meanwhile, one that was called earlier does not take it back:
            # the later one stored what the instance held, and so what this one did.
            older, later = state.last is not basis.base and state.reads is basis.reads, state.put
            if schema.version_field is None:  # one made on a cut update holds what the later put need not
                older = view is None and later is not None and basis.at < later[0] and later[2] is state.last
            elif older and basis.checked:
                older = self._holds_newer(instance, basis, item)
                if older and self._is_undecided(state, basis):
                    self._leave_undecided(instance, basis)
            elif older:
                older = later is not None and basis.at < later[0]
            if older:
                return
            if schema.version_field is None:
                state.put = basis.at, None, item
            elif not basis.checked:
                field = schema.version_field.attribute
                state.put = basis.at, (basis.base or {}).get(field), item.get(field)
            if state.emptied and basis.at <= state.ended:  # its item was deleted since the call, which ended the rest
                kept = self._kept(instance, basis)
                self._assign_written(instance, item, "save")
                for name, value in kept.items():
                    schema.adapter.set(instance, name, value)
                return
        overtaken = basis is not None and state is not None and state.reads is not basis.reads
        if view is not None and basis is not None and state is not None:
            overtaken = overtaken or state.last is not basis.base  # its values are not all the instance's
        if overtaken:
            assert basis is not None
            assert item is not None
            assert state is not None
            version = schema.version_field
            if version is not None or view is not None:
                if version is None or (state.last or {}).get(version.attribute) != item.get(version.attribute):
                    self._end_changes(instance, basis)
                    self._fall_behind(instance)
                return  # else it was read since, and holds this very item
            if state.last is not None:
                self._take_changes(instance, basis, item)
                return
        adapter = schema.adapter
        if view is not None:
            for name in schema.fields:
                if not schema.differs(name, adapter.get(instance, name), view.values.get(name)):
                    adapter.set(instance, name, adapter.get(view.instance, name))
            if state is not None:
                state.reads = object()  # it took values from an item, as by a read
        for name, value in changes.items():
            adapter.set(instance, name, value)
        if state is not None:
            if item is None:
                schema.end(instance, state, left)
            else:
                state.stored, state.forgotten = item, None
            state.repository = self
            if state.loose is not None:
                state.loose = None
            if (state.unread or state.astray) and (basis is None or (not overtaken and state.fell is basis.fell)):
                state.caught_up()

    def _take_changes(self, instance: M, basis: _Basis, item: dict[str, Any]) -> None:
        """Gives ``instance`` what an unversioned put changed, whose answer comes after that of another write.

        That one's item may be the newer one, and the put stored the item that it was made on: it counts as an update
        of the attributes that it changed. When both changed one, nothing tells which value is the later one.
        """
        schema = self.schema
        state = schema.state(instance)
        assert state is not None
        now, base = state.last or {}, basis.base or {}
        computed = schema._computed_attributes
        changed = [
            name for name in base.keys() | item.keys() if name not in computed and not _same_stored(item, base, name)
        ]
        behind = any(not _same_stored(now, item, name) and not _same_stored(now, base, name) for name in changed)
        merged = {name: value for name, value in now.items() if name not in changed}
        merged |= {name: item[name] for name in changed if name in item}
        kept, behind = self._kept(instance, basis), behind or state.unread
        kept = self._as_assigned(state, kept, merged)
        astray = state.astray & kept.keys()
        self._assign_written(instance, merged, "save")
        for name, value in kept.items():
            schema.adapter.set(instance, name, value)
        if astray:
            state.astray, state.fell = frozenset(astray), object()
        if behind:
            self._fall_behind(instance)

    @staticmethod
    def _guarded(old: Mapping[str, Any], specs: Iterable[FieldSpec]) -> dict[str, Any]:
        """The unique values of ``old`` that :meth:`_guard_conditions` require (``_WritePlan.guarded``)."""
        return {spec.attribute: old.get(spec.attribute) for spec in specs}

    def _guard_conditions(self, old: Mapping[str, Any], specs: Iterable[FieldSpec]) -> list[Condition]:
        """Conditions that the unique values of the stored item are still ``old``'s.

        A value ``old`` does not have may be missing or stored as DynamoDB's ``NULL`` (by another
        writer, or by ``set(None)`` of older versions), which reads as ``None`` too.
        """
        return [
            F(spec.attribute) == old[spec.attribute]
            if old.get(spec.attribute) is not None
            else F(spec.attribute).not_exists() | F(spec.attribute).is_type("NULL")
            for spec in specs
        ]

    def _plan_guards(
        self,
        plan: _Plan,
        old: Mapping[str, Any] | None,
        new: Mapping[str, Any] | None,
        key: dict[str, Any],
        specs: Iterable[FieldSpec],
    ) -> None:
        schema = self.schema
        assert schema.partition_key is not None
        for spec in specs:
            before = old.get(spec.attribute) if old is not None else None
            after = new.get(spec.attribute) if new is not None else None
            # As DynamoDB compares them: a float read back is the Decimal that was stored.
            if stored_identity(before) == stored_identity(after):
                continue
            guard = guard_item(schema, spec, after, key) if after is not None else None
            if guard is not None and before is not None:
                own = guard_key(schema, spec, before)
                if all(guard[name] == value for name, value in own.items()):
                    continue  # the number 5 and the text "5" have one guard item, which the item owns
            if before is not None:
                # Only the item's own guard: when stored data breaks the constraint (items stored
                # before the field became unique, or by other writers), another item may own it.
                builder = ExpressionBuilder()
                owned = [F("_owner", name) == value for name, value in key.items()]
                plan.add(
                    {
                        "kind": "delete",
                        "table_name": self.table_name,
                        "key": guard_key(schema, spec, before),
                        "condition_expression": builder.condition(
                            schema._path(schema.partition_key.attribute).not_exists() | and_(*owned)
                        ),
                        "return_values_on_condition_check_failure": "ALL_OLD",
                        **builder.arguments(),
                    },
                    ("owned guard", spec, before),
                )
            if guard is not None:
                builder = ExpressionBuilder()
                plan.add(
                    {
                        "kind": "put",
                        "table_name": self.table_name,
                        "item": guard,
                        "condition_expression": builder.condition(
                            schema._path(schema.partition_key.attribute).not_exists()
                        ),
                        **builder.arguments(),
                    },
                    ("guard", spec, after),
                )

    def _stored(self, instance: M) -> dict[str, Any] | None:
        """The item ``instance`` was loaded with (``None``: it was not loaded)."""
        state = self.schema.state(instance)
        return state.stored if state is not None and state.loaded else None

    def _copy_call(self) -> str:
        """How messages write the copy of an instance (``copy()`` of a pydantic model is pydantic's own)."""
        method = "model_copy" if hasattr(self.model_class, "model_copy") else "copy"
        return f"create(instance.{method}(...))"

    def _check_key_unchanged(self, stored: dict[str, Any], item: Mapping[str, Any]) -> dict[str, Any]:
        """The key of the ``stored`` item, which a write through a loaded instance (whose key is ``item``'s) addresses.

        It is the key as stored, also in a form the field's codec does not write (see
        :meth:`ModelSchema.addresses`).

        Raises:
            ValueError: The key (or a field a key template uses) changed since the instance was
                loaded.
        """
        key = self.schema.addresses(stored, item)
        if key is None:
            raise ValueError(
                f"{self.model_class.__name__}: the key of this instance changed since it was loaded, and DynamoDB "
                f"cannot change keys: write the new item from a copy ({self._copy_call()}) and delete the old one"
            )
        return key

    def _check_unchanged(self, stored: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        """Refuses a write of a loaded instance that changes its key or an immutable field.

        Returns the attributes the write keeps as stored: the key (see
        :meth:`_check_key_unchanged`), and immutable values stored in a form that decodes to the
        instance's value but that the field's codec does not write.

        Raises:
            ValueError: The key (or a field a key template uses) or an immutable value changed
                since the instance was loaded.
        """
        schema = self.schema
        name = self.model_class.__name__
        kept = self._check_key_unchanged(stored, item)
        for spec in schema._immutable:
            old = stored.get(spec.attribute)
            if old is None:
                continue
            new = item.get(spec.attribute)
            if stored_identity(old) == stored_identity(new):
                continue
            if new is None or not _same_value(spec, old, new):
                raise ValueError(f"{name}.{spec.name} is immutable: it cannot change once stored")
            kept[spec.attribute] = old
        return kept

    async def _plan_put(
        self,
        instance: M,
        mode: WriteMode,
        condition: Condition | None,
        *,
        prepared: tuple[dict[str, Any], dict[str, Any], str | None] | None = None,
        planned: _WritePlan | None = None,
        standalone: bool = False,
        version_seed: str | None = None,
        write_seed: str | None = None,
        repeat_guard: bool = False,
        view: _View | None = None,
        operation: str | None = None,
    ) -> _WritePlan:
        """Plans a put; ``prepared`` (of ``planned``) plans it again with the item as stored now.

        With a ``view`` it is made on the item of an earlier write. The ``before_save`` hooks run again then, on
        what it stores: they may encrypt a value of that item, or make one field from another. ``operation`` is what
        hooks are told that was called, if not ``mode``: a ``create()`` replaces the item of its earlier write.

        A ``standalone`` put (not part of a transaction) stores a new write id. A put in a
        transaction stores the id its ``write_seed`` derives from the transaction's token, so that
        the same transaction sent again with the same token is identical (ADR 0036); with
        ``repeat_guard`` (an idempotency token of the application's) it also requires that the
        item does not hold that id yet (ADR 0046).
        """
        ran: list[_Hooked] = []
        try:
            return await self._plan_put_steps(
                ran,
                instance,
                mode,
                condition,
                prepared=prepared,
                planned=planned,
                standalone=standalone,
                version_seed=version_seed,
                write_seed=write_seed,
                repeat_guard=repeat_guard,
                view=view,
                operation=operation,
            )
        except BaseException:  # nothing was sent
            for hooked in ran:
                hooked.undo(self.schema, instance)
            raise

    async def _plan_put_steps(
        self,
        ran: list[_Hooked],
        instance: M,
        mode: WriteMode,
        condition: Condition | None,
        *,
        prepared: tuple[dict[str, Any], dict[str, Any], str | None] | None,
        planned: _WritePlan | None,
        standalone: bool,
        version_seed: str | None,
        write_seed: str | None,
        repeat_guard: bool,
        view: _View | None,
        operation: str | None,
    ) -> _WritePlan:
        """:meth:`_plan_put`, which adds to ``ran`` what the hooks changed."""
        schema = self.schema
        hooks = self.client.hooks
        fresh = prepared is not None
        state = schema.state(instance)
        edited, added = Unchanged.of(condition, self, state, mode)
        source = instance if view is None else view.instance  # whose values it stores
        hooked: _Hooked | None = None
        # Before any await but that of the first hooks: with the values it stores. Planned again, it stores these all
        # the same.
        basis = planned.basis if planned is not None else None
        if view is not None and basis is None:
            basis = _Basis(state, values=view.values, settled=self._bases(view.found))
            basis.made_on = view.made_on
        if prepared is None:
            if view is None:  # a create() replaces nothing, and is made with the item that it found
                self._refuse_partial(instance, f"{mode}()")  # before any hook
            self._refuse_forgetting(instance, f"{mode}()", write_seed)
            if view is not None:
                await hooks.run("before_save", source, self._context(operation or mode))
            elif hooks.has("before_save", type(instance)):
                held = self._held(instance)
                hooked = await self._run_before_save(instance, mode)
                ran.append(hooked)
                self._refuse_replaced(instance, f"{mode}()", held, edited)
            prepared = self._prepare(source, mode, version_seed=version_seed, write_seed=write_seed, edited=edited)
        if basis is None:
            basis = _Basis(state)
        if basis.item is None:
            basis.item, basis.hooked = prepared[0], hooked
            basis.called = hooked.called if hooked is not None else {}
        puts = state.puts if state is not None else 0
        if edited is not None:
            write = self._plan_changes(instance, mode, edited, added, prepared, standalone=standalone)
            write.owner, write.basis, write.call = instance, basis, ((), condition, False)
            return write
        item, changes, expected = prepared
        if schema.version_field is not None:
            basis.left = item.get(schema.version_field.attribute)
            basis.checked = mode == "save" and (bool(expected) or self._stored(source) is not None)
        key = schema.key_values(item)
        loaded = self._stored(source)
        assert schema.partition_key is not None
        partition = schema._path(schema.partition_key.attribute)
        parts: list[Condition] = []
        if mode == "create":
            parts.append(partition.not_exists())
        elif mode == "save" and schema.version_field is not None:
            version = schema._path(schema.version_field.attribute)
            if expected:
                parts.append(version == expected)
            elif loaded is not None:
                # Loaded from an item stored before the model had a version: it must still exist
                # without one (and gets its first version now).
                parts.append(self._no_version())
            else:
                parts.append(partition.not_exists())
        user_condition = schema.check_expression(condition)
        if user_condition is not None:
            parts.append(user_condition)
        write_id = item[WRITE_ID_ATTRIBUTE] if schema.write_ids else None
        if repeat_guard and write_id is not None:
            parts.append(_repeat_guard(write_id))
        known = list(state.pending or ()) if state is not None else []
        if state is not None and state.pending and schema.write_ids:
            # The condition that fails when an earlier update of the instance (cut after it was
            # sent) was applied and nothing wrote the item since: the put then settles it (in a
            # transaction, which settles nothing, the transaction is canceled), rather than
            # replace what the update did with values that never saw it (ADR 0046). A version
            # check fails then too; a put() checks none.
            parts.extend(self._not_landed(instance, state.pending, write_id, view, kept_by_puts=True))
        old: dict[str, Any] | None = None
        stale = absent = False
        guarded: dict[str, Any] | None = None
        if schema.unique_fields and mode != "create":
            if loaded is not None and not fresh:
                old = loaded
                versioned = mode == "save" and schema.version_field is not None
                stale = user_condition is None and not versioned
            else:
                old = await self._get_raw(key)
                absent = old is None
            if old is None:
                parts.append(partition.not_exists())
            else:
                parts.extend(self._guard_conditions(old, schema.unique_fields))
                guarded = self._guarded(old, schema.unique_fields)
        plan = _Plan()
        builder = ExpressionBuilder()
        plan.add(
            {
                "kind": "put",
                "table_name": self.table_name,
                "item": item,
                "condition_expression": builder.condition(and_(*parts)) if parts else None,
                "return_values_on_condition_check_failure": "ALL_OLD",
                **builder.arguments(),
            },
            ("item", mode),
        )
        if schema.unique_fields:
            self._plan_guards(plan, old, item, key, schema.unique_fields)

        async def apply(write: _WritePlan, _: dict[str, Any] | None, read: bool) -> None:
            write.note()
            self._apply(instance, changes, item, basis, view)

        async def after() -> None:
            await self._run_after("after_save", instance, operation or mode)

        write = _WritePlan(
            self,
            plan,
            mode,
            key,
            expected,
            apply,
            after,
            prepared=prepared,
            stale=stale,
            absent=absent,
            write_id=write_id,
            loaded=loaded is not None,
            guarded=guarded,
        )
        write.owner, write.puts = instance, puts
        write.basis, write.known = basis, known
        write.found = view.found if view is not None else ()
        write.call = ((), condition, False)
        return write

    @staticmethod
    def _bases(found: Iterable[_WritePlan]) -> tuple[_Basis, ...]:
        """What the writes stored that a call ``found``, for the write made on their items (``_Basis.settled``).

        From the latest put on: it stored every field, whatever came before.
        """
        settled: list[_Basis] = []
        for basis in (basis for write in found if write.basis for basis in (write.basis, *write.basis.settled)):
            settled.append(basis)
            if basis.stores is None:
                break
        return tuple(settled)

    async def _run_after(self, point: HookPoint, instance: M, operation: str) -> None:
        """Runs the ``after_*`` hooks of a write of ``instance``.

        What they assign to it (a decrypted value) is no change of the application's: the next update may replace it. A
        value that the application assigned and did not save stays a change, whatever they make of it.
        """
        hooks = self.client.hooks
        if not hooks.has(point, type(instance)):
            return
        schema, state = self.schema, self.schema.state(instance)
        if state is None:
            await hooks.run(point, instance, self._context(operation))
            return
        before = dict(instance.__dict__)
        changed = schema.unsaved(instance, state.last, state.gave())
        try:
            await hooks.run(point, instance, self._context(operation))
        finally:
            values = instance.__dict__
            made = {name for name, *_ in schema._changeable if values.get(name) is not before.get(name)}
            made |= schema.unsaved(instance, state.last, state.gave())  # in place
            made -= changed
            if made:
                schema.give(instance, made)

    def _not_landed(
        self,
        instance: M,
        pending: Iterable[_WritePlan],
        write_id: str | None,
        view: _View | None = None,
        *,
        kept_by_puts: bool = False,
    ) -> list[Condition]:
        """The condition that the item is not what a pending write of ``instance`` left which it does not show.

        That is an update, and a put made on the item of another write or of values that were assigned again since. The
        write that fails it is made again on that item. Not the one with ``write_id``:

        that one is the same write, made again with its token: its condition is :func:`_repeat_guard`, and any other
        would make it another request. Nor those of a ``view``, whose item it is.

        ``kept_by_puts``: for a put. It looks for the updates that may still arrive as well, whose changes an update
        keeps by itself; and for every pending put, once an update is pending: one may have settled the update, and its
        item holds what that one did.
        """
        own = {write_id, *(write.write_id for write in (view.found if view is not None else ())), None}
        writes = [write for write in pending if write.write_id not in own and (kept_by_puts or not write.late)]
        if kept_by_puts:
            named = writes if any(write.mode == "update" for write in writes) else []
        else:
            named = [write for write in writes if self._is_unseen(instance, write)]
        return [~F(WRITE_ID_ATTRIBUTE).is_in([write.write_id for write in named])] if named else []

    def _is_unseen(self, instance: M, write: _WritePlan) -> bool:
        """Whether the item that a pending ``write`` left, if it was applied, is not what ``instance`` holds."""
        if write.mode == "update" or (basis := write.basis) is None:
            return True
        return bool(basis.settled) or (basis.base is None and self._later_than_put(instance, basis))

    async def _refuse_landed(
        self, instance: M, pending: list[_WritePlan], write_id: str | None, view: _View | None = None
    ) -> None:
        """What :meth:`_not_landed` checks, by a read, for an update with an idempotency token.

        A condition that names pending writes would make its repeat, whose instance has others or
        none (it was read again), another request than the first. The repeat of a write that is
        pending itself (``write_id``) was checked before it was sent, and its token settles it.
        A pending one that lands between this read and the commit is not seen.

        Raises:
            ConditionalCheckFailedError: The item is what a pending write left.
        """
        if any(write.write_id == write_id for write in pending) or not self._not_landed(
            instance, pending, write_id, view
        ):
            return
        key = self._write_key(instance)
        item = await self._get_raw(key)
        found = self._found_pending(instance, item, view)
        if found is not None and self._is_unseen(instance, found):
            raise self._landed(key, item)

    def _holds_earlier(
        self, instance: M | None, item: dict[str, Any] | None, view: _View | None, write_seed: str | None
    ) -> str | None:
        """The write id of an ``item`` that a cut write left, if the condition of the next one names it.

        That is a pending write of ``instance`` whose item it does not hold, or an attempt with the same idempotency
        token (``write_seed``).
        """
        written = item.get(WRITE_ID_ATTRIBUTE) if item is not None else None
        if written is None or (write_seed is not None and written == new_write_id(write_seed)):
            return written
        found = self._found_pending(instance, item, view)
        return written if instance is not None and found is not None and self._is_unseen(instance, found) else None

    def _landed(self, key: dict[str, Any], item: dict[str, Any] | None) -> ConditionalCheckFailedError:
        """The error of a write in a transaction, as the ``item`` is what a pending write of its instance left."""
        return condition_failed(
            f"the item holds an earlier write of this {self.model_class.__name__}, which was cut after it was "
            "sent: refresh() the instance first, or update it alone, which settles that one",
            item,
            key,
            None,
        )

    async def _write(self, instance: M, mode: WriteMode, condition: Condition | None) -> M:
        """A ``create()``, ``put()`` or ``save()``.

        When its condition fails as an earlier write of the instance is stored, which was cut after it was sent, that
        one's answer has come now (ADR 0066). The call returns if it asks for the same; otherwise it is made
        again on that item, with the application's other changes, for which the ``before_save`` hooks run again.
        """
        state = self.schema.state(instance)
        if Unchanged.of(condition, self, state, mode)[0] is not None:
            assert state is not None
            return await self._write_changes(
                instance, state, await self._plan_put(instance, mode, condition, standalone=True)
            )
        view: _View | None = None
        sent: list[_WritePlan] = []
        hooked: _Hooked | None = None  # what the hooks changed, which stays while the call goes on
        made = False
        try:
            while True:
                sent = []
                try:
                    await self._put_once(instance, mode, condition, sent, view)
                except Exception as error:
                    made = bool(sent) and sent[-1].written
                    found = self._found_by(error, instance, sent, view)
                    basis = sent[-1].basis if sent else None
                    if found is None or state is None or basis is None:
                        if sent:
                            self._keep_pending(state, sent[-1], error)
                        raise
                    earlier, item = found
                    hooked = hooked or basis.hooked
                    if state.behind and state.fell is not basis.fell:
                        raise  # it fell behind meanwhile: what the earlier write left is not its item any more
                    if self._is_stored_by(sent[-1], earlier, condition):
                        made = True
                        self._emit_settled(mode)
                        self._take(instance, self._basis_of_same(basis, earlier), item, mode, applied=False)
                        await self._end_same(instance, state, earlier, sent[0].puts)
                        return instance
                    with (
                        contextlib.nullcontext() if hooked is None else hooked.as_called(self.schema, instance)
                    ) as beside:
                        self._check_values(instance, basis, earlier, item, f"{mode}()")
                        view = self._view(instance, earlier, item, mode, view, address=False, beside=beside)
                    held = {name: _copied(value) for name, value in self.schema.values(instance).items()}
                    view = view._replace(values=held)
                except BaseException as error:
                    made = bool(sent) and sent[-1].written
                    if sent:
                        self._keep_pending(state, sent[-1], error)
                    raise
                else:
                    made = True
                    if state is not None:
                        self._answered(state, sent[-1])
                    return instance
        finally:
            if hooked is not None and state is not None:
                if made:
                    hooked.end(state)
                else:
                    hooked.undo(self.schema, instance)
                    if sent and (basis := sent[-1].basis) is not None and basis.values is not None:
                        # One that was cut stays pending: made with these values, not with what the hooks had left.
                        basis.values = hooked.opened(self.schema, basis.values)

    async def _put_once(
        self, instance: M, mode: WriteMode, condition: Condition | None, sent: list[_WritePlan], view: _View | None
    ) -> None:
        """One attempt of :meth:`_write`, whose plans are added to ``sent``."""
        operation = mode
        if view is not None and mode == "create":
            # Only over the earlier write's item: a create() never replaced another writer's
            # item, also not on a model whose save() has no condition of its own.
            own = F(WRITE_ID_ATTRIBUTE) == view.found[0].write_id
            mode, condition = "save", own if condition is None else condition & own
        write = await self._plan_put(instance, mode, condition, standalone=True, view=view, operation=operation)
        sent.append(write)
        # Another writer changed the unique values since the instance was loaded: the guards are
        # planned again from the item as stored now (the write itself is unchanged).
        await self._execute_replanning(
            sent,
            lambda: self._plan_put(
                instance,
                mode,
                condition,
                prepared=write.prepared,
                planned=write,
                standalone=True,
                view=view,
                operation=operation,
            ),
            settled=lambda item: self._found_in(sent[-1].known or (), item, view) is not None,
        )

    def _is_stored_by(self, write: _WritePlan, earlier: _WritePlan, condition: Condition | None) -> bool:
        """Whether an ``earlier`` put, found stored, is what the call of ``write`` asks for: its values and condition.

        Not when a value that the item lacks was assigned since another cut write that held a different one.
        A ``create()`` asks for its values only: its first attempt may have been refused for another reason.
        """
        basis, call = earlier.basis, write.basis
        if earlier.mode == "update" or earlier.late or earlier.call is None or basis is None or call is None:
            return False
        if write.mode != "create" and not self._same_update(earlier.call, ((), condition, False)):
            return False
        ours, theirs, then = call.item or {}, basis.item or {}, basis.values or {}
        lacks = [(name, key) for name, key, *_ in self.schema._changeable if not _same_stored(ours, theirs, key)]
        if not lacks:
            return True
        # It was made on another write's item, with the same values.
        reassigned = self._reassigned(write.owner)
        return all(
            name in then and name not in reassigned and _same_stored(ours, self._encoded(name, then[name]), key)
            for name, key in lacks
        )

    def _encoded(self, name: str, value: Any) -> dict[str, Any]:
        """The stored form of the ``value`` of a field, by attribute: nothing for one that is stored so."""
        spec = self.schema.fields[name]
        encoded = self.schema.encode_field(spec, value) if value is not None else None
        return {} if encoded is None else {spec.attribute: encoded}

    def _is_stored_in(self, item: Mapping[str, Any], name: str, value: Any) -> bool:
        """Whether ``item`` holds the ``value`` of a field: not one that cannot be stored."""
        try:
            return _same_stored(self._encoded(name, value), item, self.schema.fields[name].attribute)
        except Exception:  # noqa: BLE001 - codecs raise anything for a value changed in place
            return False

    async def _write_changes(self, instance: M, state: ModelState, write: _WritePlan) -> M:
        """Makes a write of :meth:`_plan_changes` alone.

        It never plans or settles anything again: :class:`~dynamoxy._editing.Edit` reads the item again.
        """
        if not write.plan.operations:
            return instance
        write.known = list(state.pending or ())
        try:
            await write.execute()
        except BaseException as error:
            self._keep_pending(state, write, error)
            raise
        self._answered(state, write)
        return instance

    def _plan_changes(
        self,
        instance: M,
        mode: WriteMode,
        edited: Unchanged,
        added: tuple[Condition, ...],
        prepared: tuple[dict[str, Any], dict[str, Any], str | None],
        *,
        standalone: bool,
    ) -> _WritePlan:
        """Plans the ``save()`` of an instance that ``rewrite()`` or ``patch()`` changed (ADR 0057).

        ``prepared`` as for any other ``save()``, but only the attributes that differ from the item that was
        ``edited`` are written, on condition that the stored item is still that one. Without any, there is nothing
        to send (no operations); with a condition of the caller's, or ``added`` to it, a request that only checks it.
        In a transaction, which an overridden ``save()`` may make, the item is always written.
        """
        schema = self.schema
        item, changes, expected = prepared
        base = edited.item
        conditions = [*added] if edited.edit.condition is None else [edited.edit.condition, *added]
        for name, value in edited.loaded.items():
            if stored_identity(item.get(name)) == stored_identity(value):  # nobody changed it: it stays as stored
                item.pop(name, None)
                if name in base:
                    item[name] = base[name]
        if edited.edit.check is not None:
            edited.edit.check(item)
        edited.planned = True
        changed, writes = differences(schema, base, item, keep_updated_at=edited.updated_at is not None)
        writes = writes or (not standalone and bool(changed))
        if not writes:
            changed = []
        key = schema.key_values(item)
        plan = _Plan()
        if writes or conditions or edited.unread or not standalone:
            parts = [unchanged(schema, base, changed), *conditions]
            operation = render(self.table_name, key, item, changed, and_(*parts), standalone=standalone)
            plan.add(operation, ("item", mode))
        if writes and schema.unique_fields:
            self._plan_guards(plan, base, item, key, schema.unique_fields)

        async def apply(_: _WritePlan, attributes: dict[str, Any] | None, read: bool) -> None:
            if not writes:
                return
            edited.written = True
            # The attributes that others added since are in what an update returns; a transaction returns nothing.
            self._apply(instance, changes, attributes or item)

        async def after() -> None:
            if writes:
                await self._run_after("after_save", instance, mode)

        write_id = item[WRITE_ID_ATTRIBUTE] if writes and schema.write_ids else None
        return _WritePlan(
            self, plan, mode, key, expected, apply, after, prepared=prepared, write_id=write_id, loaded=True
        )

    def _found_pending(self, instance: M | None, item: Any, view: _View | None = None) -> _WritePlan | None:
        """The pending write of ``instance`` that left ``item``, which made a write of it fail.

        Not one that the call has found already, as its ``view`` tells: the failure is the write's own then.
        """
        state = self.schema.state(instance) if instance is not None else None
        return self._found_in(list(state.pending or ()), item, view) if state is not None else None

    def _found_in(self, pending: Sequence[_WritePlan], item: Any, view: _View | None) -> _WritePlan | None:
        found = self._own_pending(list(pending), item)
        return None if found is None or (view is not None and any(found is one for one in view.found)) else found

    def _found_by(
        self, error: BaseException, instance: M | None, sent: Sequence[_WritePlan], view: _View | None
    ) -> tuple[_WritePlan, dict[str, Any]] | None:
        """:meth:`_found_pending`, and its item, for the ``error`` that a call raised, whose last write is in ``sent``.

        One that this one knew: another task that shares the instance may have settled it since, or was cut meanwhile.
        """
        item = getattr(error, "item", None)
        if item is None or not isinstance(error, ConditionalCheckFailedError | TransactionCanceledError):
            return None
        if sent and sent[-1].written:
            return None  # an error of a hook that ran after the write
        # (One that was refused by a read, before it was planned, knew all.)
        found = self._found_in(sent[-1].known or (), item, view) if sent else self._found_pending(instance, item, view)
        return None if found is None else (found, item)

    def _check_follows(self, instance: M, earlier: _WritePlan, item: dict[str, Any]) -> None:
        """Refuses to write a versioned ``instance`` on top of its ``earlier`` write, which left ``item`` stored.

        That is right while the instance holds an item that ``earlier`` was made on, or that very one, with the
        application's changes. What another task's answer gave it since may be older than what ``earlier`` replaced,
        which writing it would take back: as if ``earlier`` were not the instance's own (ADR 0066).
        Notes that ``earlier`` was found (``_Basis.found``).

        Raises:
            VersionConflictError: It holds another item.
        """
        state, basis, version = self.schema.state(instance), earlier.basis, self.schema.version_field
        if version is None or state is None or basis is None:
            return
        if basis.found is None:
            basis.found = state.calls
        if state.last is basis.base:
            return
        held = (state.last or {}).get(version.attribute)
        its_own = held in ((basis.base or {}).get(version.attribute), item.get(version.attribute))
        if held is None or not (its_own or any(_same_version(held, one.left) for one in basis.chain()[1:])):
            raise self._version_conflict(self._write_key(instance), held, item)

    async def _run_before_save(self, instance: M, operation: str) -> _Hooked:
        """Runs the ``before_save`` hooks; what they changed. An error of one leaves the instance as it was."""
        hooked = _Hooked(self.schema, instance)
        try:
            await self.client.hooks.run("before_save", instance, self._context(operation))
        except BaseException:
            hooked.ran(self.schema, instance)
            hooked.undo(self.schema, instance)
            raise
        hooked.ran(self.schema, instance)
        return hooked

    def _as_assigned(self, state: ModelState, kept: dict[str, Any], item: Mapping[str, Any]) -> dict[str, Any]:
        """The changes ``kept`` as the application made them: not what a hook made of them for a put that was cut.

        ``item`` is what the instance takes. What it holds already is no change: a read gives the value, as an
        ``after_load`` hook opens what a ``before_save`` hook sealed.
        """
        assigned = dict(kept)
        for one in self._pending_bases(state):
            for name in assigned.keys() & (one.called or {}).keys():
                if not self._is_stored_in(one.item or {}, name, kept[name]):
                    continue  # it was assigned since
                if self._is_stored_in(item, name, kept[name]):
                    del assigned[name]
                else:
                    assigned[name] = (one.called or {})[name]
        return assigned

    def _view(
        self,
        instance: M,
        earlier: _WritePlan,
        item: dict[str, Any],
        operation: str,
        view: _View | None,
        *,
        address: bool = True,
        beside: _Beside | None = None,
    ) -> _View:
        """The ``item`` that the ``earlier`` write of ``instance`` left, for the call that found it to write on.

        ``view``: of a write that the call found before. The request of the later one was still on its way then.
        ``address``: as in :meth:`_kept`. ``beside``: what ``instance`` holds
        beside its fields, for a put with ``before_save`` hooks, which run again.
        """
        schema = self.schema
        self._check_follows(instance, earlier, item)
        basis = earlier.basis
        assert basis is not None
        settled = (*basis.settled, *(self._bases(view.found) if view is not None else ()))
        kept = {
            name: _copied(value) if beside is not None else value
            for name, value in self._kept(instance, basis.on(settled), address=address).items()
        }
        self._emit_settled(operation)
        seen = self._load_written(dict(item), operation, applied=False)
        for name, value in kept.items():
            schema.adapter.set(seen, name, value)
        if beside is not None:
            # The item of a cut put is all the instance's own, unless that put was made on what a cut update left.
            whole = all(one.stores is None for one in (basis, *settled))
            private = self.client.hooks.has("after_load", type(instance)) or schema.adapter.gives_private
            unsure = _share_beside(beside, seen, whole=whole, private=private)
            if unsure:
                raise self._not_sent(instance, f"{operation}()", _why_unsure(unsure))
        held = {name: _copied(value) for name, value in schema.values(instance).items()}
        return _View(seen, (earlier, *(view.found if view is not None else ())), held, (item, frozenset(kept)))

    def _later_than_put(self, instance: M, basis: _Basis) -> bool:
        """Whether ``instance`` holds anything in its fields that the put of ``basis``, found stored, did not store."""
        state = self.schema.state(instance)
        given = state.gave() if state is not None and basis.item is state.last else None
        later = self.schema.unsaved(instance, basis.item, given)
        get = functools.partial(self.schema.adapter.get, instance)
        then = basis.values
        return any(
            then is None or name not in then or self.schema.differs(name, get(name), then[name]) for name in later
        )

    def _check_values(
        self, instance: M, called: _Basis, earlier: _WritePlan, item: dict[str, Any], operation: str
    ) -> None:
        """Refuses to put what ``instance`` holds on the ``item`` that ``earlier`` left, when that may undo something.

        Its values may not have been made from what they would replace:

        * Another writer changed a field that the instance changed too, and the item of ``earlier`` holds that value.
        * Another task's answer or read replaced them since the call: it would answer for values that it does not store.
        * The instance was never read, or its item was deleted since, and ``earlier`` is an update: with a version, its
          values were not made from the item, and the item holds a part of a value that the instance holds as well.
        * Another update was cut as well, and nothing tells whether it was applied before ``earlier``: a value that was
          assigned before it, and that it sets too, may be the older one.

        Raises:
            ConditionalCheckFailedError: With a version, a ``VersionConflictError``.
        """
        schema = self.schema
        state, basis, version = schema.state(instance), earlier.basis, schema.version_field
        assert state is not None
        assert basis is not None
        if state.reads is not called.reads:
            if version is not None:
                held = schema.adapter.get(instance, version.name)
                raise self._version_conflict(self._write_key(instance), held, item)
            self._fall_behind(instance)
            self._refuse_partial(instance, operation)
        kept = self._kept(instance, basis, address=False)
        if basis.stores is None:
            # One that was made on what a cut update left stored another writer's values with its own.
            theirs = self._contradicted(instance, kept, item, (basis, *basis.settled)) if state.last else None
            if theirs:
                raise self._not_sent(instance, operation, self._why_astray(theirs))
            return
        doubtful: set[str] = set()
        if state.last is None:
            unsaved = schema.unsaved(instance, None)
            if (
                version is not None
                and schema.unsaved(instance, item) & kept.keys()
                and not self._is_its_own(self._pending_bases(state), item)
            ):
                raise self._version_conflict(self._write_key(instance), None, item)
            whole: dict[str, bool] = {}  # by attribute: whether the last update that sets it replaced the value
            for one in itertools.takewhile(lambda one: one.stores is not None, (basis, *basis.settled)):
                whole = {**(one.stores or {}), **whole}
            doubtful = {name for name in unsaved - kept.keys() if not whole.get(schema.fields[name].attribute, True)}
            if basis.base is not None:  # the instance was given values since, and its item was deleted
                doubtful |= {name for name in unsaved if schema.fields[name].attribute in whole}
        if version is None or not basis.checked:
            attempts = [earlier, *(one for one in state.pending or () if one.is_same(earlier))]
            for write in state.pending or ():
                if write.mode != "update" or write.is_same(earlier) or write.basis is None:
                    continue
                if all(write.write_id in attempt.knew for attempt in attempts):
                    continue  # it was not the last write of the item when `earlier` was applied
                then = write.basis.values or {}
                older = {
                    name
                    for name in kept.keys() & self._stores(write.basis)
                    if not schema.differs(name, kept[name], then[name])
                }
                if older and write.call is not None:
                    with contextlib.suppress(DynamoxyError):  # unless it stores that very value, as of changes()
                        if write.patch is not None:  # one that saves the whole item has no actions
                            older = {
                                name for name in older if schema.differs(name, kept[name], write.patch[0].get(name))
                            }
                        else:
                            older &= schema.unsaved(instance, self._evaluate(state.last or {}, write.call[0]))
                doubtful |= older
        doubtful &= schema.unsaved(instance, item)
        if doubtful:
            raise self._mixed(instance, operation, doubtful, cut=True)
        if version is None or (state.last is not None and not basis.is_exact()):
            theirs = self._contradicted(instance, kept, item, (basis, *basis.settled))
            if theirs:
                raise self._not_sent(instance, operation, self._why_astray(theirs))

    @staticmethod
    def _pending_bases(state: ModelState) -> list[_Basis]:
        """What the writes stored that may be applied, with the batch puts made on the item of the instance."""
        bases = [write.basis for write in state.pending or () if write.basis is not None]
        return bases + [basis for basis in state.loose or () if basis.base is state.last]

    def _is_its_own(self, bases: Collection[_Basis], item: dict[str, Any]) -> bool:
        """Whether a put or an upsert of ``bases`` made ``item``, which an update left: with what their updates store.

        Any other item may be another writer's.
        """
        schema = self.schema
        apart = {*schema._computed_attributes, *schema._key_attributes}
        if schema.version_field is not None:
            apart.add(schema.version_field.attribute)
        updates = sorted((basis for basis in bases if basis.stores is not None), key=lambda one: one.at)
        for basis in bases:
            made, values = basis.item, basis.values or {}
            if basis.stores is not None:
                if any(name not in values for name, *_ in schema._changeable):
                    continue  # no upsert
                made = {}
                for name, value in values.items():
                    made |= self._encoded(name, value)
            assert made is not None
            if all(
                _same_stored(made, item, name) or self._may_have_stored(updates, made, item, name)
                for name in made.keys() | item.keys()
                if name not in apart
            ):
                return True
        return False

    def _mixes(
        self,
        instance: M,
        source: M,
        state: ModelState,
        actions: Sequence[UpdateAction],
        basis: _Basis,
        view: _View | None,
    ) -> set[str]:
        """The fields that an update changes a part of, or counts, while the application changed their value too.

        Such as ``user.profile.nickname = "x"`` before ``update(User.profile["city"].set("y"))``, or an assigned number
        before an ``add()``: the item would hold the one change, the instance the other, and neither is both. Not when
        the instance holds what the update makes of its item: that is one change, made in both places. ``source``, with
        its ``state``, is what the update is made on: ``instance``, or that of the ``view``.
        """
        schema, stored = self.schema, state.last
        parts = [name for name, whole in (basis.stores or {}).items() if not whole]
        if not parts:
            return set()
        if stored is None and not state.emptied:  # an address, but for what was assigned since a put that was cut
            put = view is None and any(one.stores is None for one in self._pending_bases(state))
            changed = self._reassigned(instance) if put else ()
            return {name for name in changed if schema.fields[name].attribute in parts}
        unsaved = schema.unsaved(source, stored, state.gave(), only=parts)
        if view is None and (state.pending or state.loose):
            unsaved |= {name for name in self._reassigned(instance) if schema.fields[name].attribute in parts}
        if unsaved:
            with contextlib.suppress(DynamoxyError):  # it does not apply to the item: DynamoDB says why, if it does
                unsaved &= schema.unsaved(source, self._evaluate(stored or {}, actions), only=parts)
        return unsaved

    async def _refuse_mixed(self, instance: M, mixed: set[str], view: _View | None) -> None:
        """Refuses an update for what it ``mixed`` (:meth:`_mixes`).

        A cut write of the instance may have stored its value, or replaced it: then a read tells, and the call goes on
        from the item that it finds.

        Raises:
            ConditionalCheckFailedError: With a version, a ``VersionConflictError``.
        """
        state = self.schema.state(instance)
        if state is not None and (state.pending or state.loose):
            key = self._write_key(instance)
            item = await self._get_raw(key)
            if self._found_pending(instance, item, view) is not None:
                raise self._landed(key, item)
            mixed = mixed & self.schema.unsaved(instance, item)  # else a cut write stored that very value
        if mixed:
            raise self._mixed(instance, "update()", mixed)

    def _mixed(
        self, instance: M, operation: str, fields: set[str], *, cut: bool = False
    ) -> ConditionalCheckFailedError:
        names = ", ".join(sorted(fields))
        if cut:
            why = (
                f"an update of this instance that was cut after it was sent may have changed {names}, which was "
                "changed in the instance too and is not saved, and nothing tells which value is the later one: "
                "refresh() the instance, change it again and repeat this"
            )
        else:
            why = (
                f"it changes a part of {names}, which was changed in the instance and is not saved, and the item would "
                "hold only one of the two changes: save() the instance first, or refresh() it to drop its change"
            )
        return self._not_sent(instance, operation, why)

    async def _end_same(self, instance: M, state: ModelState, earlier: _WritePlan, puts: int) -> None:
        """Ends a call that asks for what ``earlier`` did: ``instance`` holds what it left, and its hooks run.

        The next call is another write, not a retry of this one. The other pending writes may still be on
        their way, made on the item ``earlier`` left. ``puts``: ``state.puts`` as the call was made.
        """
        del instance
        state.note_write(earlier.key, puts)
        _drop_pending(state, [earlier])
        earlier.told = True
        try:
            if earlier.after is not None:
                await earlier.after()
        except Exception:
            raise  # the hook's: the caller knows that the write was made
        except BaseException:  # cut: it is made again
            earlier.told = False
            if earlier.basis is not None:
                earlier.basis.taken()
            state.pending = _and_pending(state.pending or (), earlier)
            raise

    @staticmethod
    def _answered(state: ModelState, write: _WritePlan) -> None:
        """What is still pending once ``write`` was answered: what was cut since it was planned."""
        if write.basis is not None and write.basis.hooked is not None:
            write.basis.hooked.end(state)
        if state.pending is None:
            return
        _drop_pending(state, [write, *write.found])
        item = state.stored if write.mode == "update" and write.call is not None and not write.call[0] else None
        _end_pending(state, write.known or (), item, deleted=write.mode == "delete")  # patch() of nothing: it read

    def _fall_behind(self, instance: M) -> None:
        """Notes that a write of ``instance`` was applied, and that its item could not be read back.

        Its caller knows that it was applied: one that was cut stays pending, and settles by that.
        Until the instance is read again or a write answers with its item, it refuses the writes of
        the whole of it (:meth:`_refuse_partial`), which would take that write back; one that
        holds only the fields a projection read refuses them already.
        """
        state = self.schema.state(instance)
        if state is not None and not state.partial:
            state.unread, state.fell = True, object()

    def _leave_unread(self, instance: M, basis: _Basis) -> None:
        """Notes that the write of ``basis`` was answered, and that its item could not be read or did not load.

        The changes that it stored or replaced are none any more. What it left in the item is the instance's own.
        """
        self._end_changes(instance, basis)
        self._fall_behind(instance)
        basis = copy.copy(basis)
        basis.keep()
        note_loose(self.schema.state(instance), basis)

    def _own_pending(self, pending: list[_WritePlan], item: Any) -> _WritePlan | None:
        """The latest write of ``pending`` (a put or an update, not a delete) that left ``item`` stored."""
        if not isinstance(item, dict) or not pending:
            return None
        for position in range(len(pending) - 1, -1, -1):
            write = pending[position]
            if write.mode == "update":
                found = self._own_update([write], item)
            elif write.mode != "delete":
                found = _own_write([write], item)
            else:
                found = None
            if found is not None:
                return found
        return None

    def _may_be_renamed(self, instance: M, pending: list[_WritePlan]) -> bool:
        """Whether a cut write of ``instance`` may have replaced the unique values that it was loaded with.

        Or have given its item the first version. A write that requires those values, or that the item has none, is
        canceled then, and names no version that tells that it can never be applied: its token would be refused to
        the write planned again (ADR 0056).
        """
        if not any(write.mode != "delete" for write in pending):
            return False
        field = self.schema.version_field
        if field is None:
            return bool(self.schema.unique_fields) and self._stored(instance) is not None
        return self.schema.adapter.get(instance, field.name) is None and self._no_version_yet(instance) is not None

    async def _look_for_pending(
        self, instance: M, pending: list[_WritePlan], token: str
    ) -> tuple[_WritePlan, dict[str, Any]] | None:
        """The write of ``pending`` that is stored, and its item, read before a write with ``token`` is sent.

        ``None`` also when a request with ``token`` was sent before that write: DynamoDB answers only the
        same request again, which is planned from the values that the instance was loaded with.
        """
        item = await self._get_raw(self._write_key(instance))
        found = self._own_pending(pending, item)
        if found is None or item is None:
            return None
        before = itertools.takewhile(lambda write: write is not found, pending)
        return None if any(write.token == token for write in before) else (found, item)

    def _settled_instance(self, write: _WritePlan, item: dict[str, Any] | None) -> None:
        """Makes the instance of ``write``, in a transaction found applied before, its item as stored (ADR 0046).

        ``None``: the item no longer holds the write's id (another writer wrote or deleted it
        since) or could not be read, and the instance forgets its stored copy, as after a read that
        was cut.
        """
        instance = write.owner
        state = self.schema.state(instance) if instance is not None else None
        write.note()
        if item is None:
            if state is not None:
                self._fall_behind(instance)
                state.forget()
        else:
            assert write.basis is not None
            if write.write_id is None or item.get(WRITE_ID_ATTRIBUTE) != write.write_id:
                write.basis.checked = False  # another writer's: what the instance held is not what it follows
            self._take(instance, write.basis, item, write.mode)

    def _emit_settled(self, mode: str) -> None:
        model = self.model_class.__name__
        self.client.events.emit(
            EventKind.REQUEST_OUTCOME_SETTLED,
            f"{mode}() of {model}: its earlier attempt, cancelled or failed after it was sent, was applied",
            {"operation": mode, "table": self.table_name, "model": model},
        )

    @staticmethod
    def _keep_pending(
        state: ModelState | None, write: _WritePlan, error: BaseException | None = None, *, kept: bool = False
    ) -> None:
        """Keeps ``write`` on its instance when its outcome is unknown (ADR 0044): always without an ``error``.

        An answer (a refused condition, a throttled request) says it was not applied. Writes that
        were not applied never settle anything (their ids are random); the last few are kept, since
        a retry may fail before it is sent after the first attempt was applied.
        ``kept``: also without a write id (a delete, settled by the item being gone).

        An error of a hook (``after_load`` too), or of an item that does not decode, tells the
        caller that the write was made: nothing is pending then, and the same call again is another
        write. Only one that is cut there stays pending. The instance of an update whose item it
        could not become is behind it.
        """
        if state is None:
            return
        if error is not None:
            if write.written and isinstance(error, Exception):
                if write.mode == "update" and not write.applied:
                    if write.call is not None and not write.call[0]:
                        return  # patch() without values: nothing was written, and what is pending stays so
                    if write.basis is not None:
                        write.repository._leave_unread(write.owner, write.basis)
                    else:
                        write.repository._fall_behind(write.owner)
                write.repository._answered(state, write)
                return
            if isinstance(error, DynamoxyError) and not isinstance(error, WriteOutcomeUnknownError):
                write.undo_hooks()
                return
            if not kept and write.write_id is None:
                return
        if (basis := write.basis) is not None:
            if basis.hooked is not None:
                basis.hooked.end(state)
            first = next((one.basis for one in state.pending or () if one is not write and one.is_same(write)), None)
            if (state.last or {}).get(WRITE_ID_ATTRIBUTE) == write.write_id is not None:
                basis.taken()
            elif basis.stores is not None and first is not None and first.reads is basis.reads:
                basis.values = first.values  # what was assigned since the first attempt with its token is a change
            else:
                basis.keep()
        write.knew = write.knew | {one.write_id for one in write.known or ()}
        write.found, write.known, write.evaluated = (), None, None
        if write.mode != "delete":  # else the next one, which finds the item gone, answers with it
            write._apply = None
        state.pending = _and_pending(state.pending or (), write)

    def _own_update(self, pending: list[_WritePlan], item: Any) -> _WritePlan | None:
        """The earlier update of ``pending`` that left ``item`` stored (its write id and version), if any."""
        if not isinstance(item, dict):
            return None
        version = self.schema.version_field
        for write in reversed(pending):
            if write.mode != "update" or write.write_id is None or item.get(WRITE_ID_ATTRIBUTE) != write.write_id:
                continue
            if version is None or _same_version(item.get(version.attribute), write.new_version):
                return write
        return None

    @staticmethod
    def _same_update(
        first: tuple[tuple[UpdateAction, ...], Condition | None, bool],
        second: tuple[tuple[UpdateAction, ...], Condition | None, bool],
    ) -> bool:
        """Whether two update() calls are the same: their actions and condition render alike."""

        def rendered(call: tuple[tuple[UpdateAction, ...], Condition | None, bool]) -> Any:
            actions, condition, upsert = call
            builder = ExpressionBuilder()
            expression = builder.update(list(actions))
            condition_expression = builder.condition(as_condition(condition)) if condition is not None else None
            return (
                expression,
                condition_expression,
                dict(builder.names),
                stored_identity(dict(builder.values)),
                upsert,
            )

        return rendered(first) == rendered(second)

    async def create(self, item: M, *, condition: Condition[M] | None = None) -> M:
        """Writes a new item.

        Raises:
            ItemAlreadyExistsError: An item with the same key exists.
            UniqueConstraintError: A unique value is taken.
            ValidationError: The instance is invalid.
            ValueError: ``item`` is an instance that holds only the fields a projection read
                (``project(..., as_model=True)``), which writing the whole item would replace with defaults.
        """
        return await self._write(item, "create", condition)

    async def put(self, item: M, *, condition: Condition[M] | None = None) -> M:
        """Writes an item, replacing any stored item with the same key.

        Raises:
            ConditionalCheckFailedError: ``condition`` did not hold.
            UniqueConstraintError: A unique value is taken.
            ValueError: The instance was loaded and its key or an immutable field changed since.
            ValueError: ``item`` is an instance that holds only the fields a projection read
                (``project(..., as_model=True)``), which writing the whole item would replace with defaults.
        """
        return await self._write(item, "put", condition)

    async def save(self, item: M, *, condition: Condition[M] | None = None) -> M:
        """Writes an item with optimistic locking (models with a ``version()`` field).

        Raises:
            VersionConflictError: The stored version differs from the instance's (or, for a
                new instance, the key exists).
            ConditionalCheckFailedError: ``condition`` did not hold.
            ValueError: The instance was loaded and its key or an immutable field changed since.
            ValueError: ``item`` is an instance that holds only the fields a projection read
                (``project(..., as_model=True)``), which writing the whole item would replace with defaults.
        """
        return await self._write(item, "save", condition)

    async def _plan_update(
        self,
        target: Any,
        actions: Sequence[UpdateAction],
        condition: Condition | None,
        upsert: bool,
        *,
        standalone: bool = False,
        fresh: bool = False,
        hooked: bool = False,
        version_seed: str | None = None,
        write_seed: str | None = None,
        repeat_guard: bool = False,
        view: _View | None = None,
        basis: _Basis | None = None,
    ) -> _WritePlan:
        """Plans an update; a ``standalone`` one (not part of a transaction) stores a new write id.

        One in a transaction stores the id its ``write_seed`` derives, and with ``repeat_guard``
        requires that the item does not hold it yet (see :meth:`_plan_put`).

        A ``fresh`` plan is made again, from the item as stored now (its hooks ran already), and one with a ``view``
        on the item of an earlier write; ``basis`` is that of the call's first plan then.

        Without actions (an empty :meth:`patch`), the plan changes nothing: it only requires what
        an update requires (the item, the instance's version, ``condition``), and returns the item.
        """
        schema = self.schema
        instance = self._own(target)
        actions_list = list(actions)
        changing = bool(actions_list)
        if not changing and not standalone:
            raise ValueError(_NO_ACTIONS)
        state = schema.state(instance) if instance is not None else None
        puts = state.puts if state is not None else 0
        if upsert and state is not None and state.partial:  # before any hook
            raise ValueError(
                f"{self.model_class.__name__}.update(upsert=True): this instance holds only the fields a projection "
                "read (project(..., as_model=True)), and an upsert that creates the item would store made-up "
                "values of the others: update it without upsert=, or read the whole item (refresh()) first"
            )
        if instance is not None and changing:
            self._refuse_forgetting(instance, "update()", write_seed)
        adapter = schema.adapter
        hooks = self.client.hooks
        if (
            changing
            and not fresh
            and not hooked
            and instance is not None
            and hooks.has("before_update", type(instance))
        ):
            await hooks.run("before_update", instance, self._context("update"))
        if instance is not None and basis is None:  # before any other await
            basis = self._update_basis(instance, actions, upsert=upsert)
            if not standalone:  # a value changed in place after the call is a change
                basis.keep()
        source, held = (instance, state) if view is None else (view.instance, schema.state(view.instance))
        key = self._write_key(target)
        touched: dict[str, FieldSpec] = {}
        literals: dict[str, Any] = {}
        first: list[Path[Any]] = []  # immutable attributes that get their first value
        removed: set[str] = set()  # fields whose attribute the update removes (their literal reads back)
        attributes = schema.attributes
        schema.check_expression(condition)  # before anything is read
        for position, action in enumerate(actions_list):
            elements = action.path.elements
            # (A field that items do not hold is refused below as a part of the key.)
            spec = attributes.get(str(elements[0])) or schema.unstored.get(str(elements[0]))
            if spec is None:
                continue
            if spec.role is not None or spec.template is not None:
                raise ValueError(
                    f"{self.model_class.__name__}.{spec.name} is a key or derived attribute and cannot be updated"
                )
            if spec.name in schema._key_template_fields:
                raise ValueError(
                    f"{self.model_class.__name__}.{spec.name} is part of the key (a key template uses it) and cannot "
                    f"be updated: write the new item from a copy ({self._copy_call()}) and delete the old one"
                )
            if spec.immutable:
                if not isinstance(action, FirstSet):
                    raise ValueError(f"{self.model_class.__name__}.{spec.name} is immutable")
                first.append(action.path)
            touched[spec.name] = spec
            encoder = spec.codec if len(elements) == 1 else action.path._encoder
            for value, part in stored_literals(action.operand) if action.kind == "SET" else ():
                self._check_readable(spec, encoder, value, part=part)
            if action.path._encoder is None:
                self._check_untyped(spec, action)
            if len(elements) > 1:
                actions_list[position] = self._checked_part(spec, self._checked_member(spec, action))
            else:
                is_literal, value = action.literal()
                if is_literal and value is not None:
                    literals[spec.name] = schema.decode_given(spec, value)
                elif is_literal or action.kind == "REMOVE":
                    # No attribute: the item reads back what the field reads a missing attribute as.
                    literals[spec.name] = self._after_removal(spec)
                    removed.add(spec.name)
                else:
                    self._check_default(spec, action)
                    actions_list[position] = self._checked_part(spec, action)
                    continue
                if isinstance(action, CheckedSet):
                    continue  # validated when it was made: a validator runs once per value
                # Values set outright must satisfy the field like a constructor argument would
                # (arithmetic such as add() cannot be checked locally: guard it with a condition);
                # so must the default that a removed attribute reads back as.
                try:
                    checked = spec.validate(literals[spec.name])
                except ValueError as error:
                    model = self.model_class.__name__
                    problem = (
                        "is required and cannot be removed: give the field a default (which items without the "
                        "attribute read) or make it optional"
                        if literals[spec.name] is None and spec.name in removed
                        else str(error)
                    )
                    raise validation_error(
                        f"{model}.{spec.name}: {problem}", [FieldError(spec.name, problem, literals[spec.name])]
                    ) from None
                if spec.name in removed:
                    continue  # the action stores nothing, whatever the field reads back
                literal = literals[spec.name]
                # A validator normalized it. (Not compared with itself: a signaling NaN raises.)
                if checked is not None and checked is not literal and checked != literal:
                    encoded = schema.encode_field(spec, checked)
                    if encoded is None:  # to a value stored as no attribute (an empty set)
                        literals[spec.name] = self._after_removal(spec)
                        removed.add(spec.name)
                        actions_list[position] = UpdateAction("REMOVE", action.path, None)
                    else:
                        literals[spec.name] = checked
                        actions_list[position] = UpdateAction("SET", action.path, Value(encoded))
        schema.check_key_values(
            {touched[name].attribute: value for name, value in literals.items() if name not in removed}
        )
        if instance is not None and source is not None and held is not None and changing and not fresh and basis:
            mixed = self._mixes(instance, source, held, actions, basis, view)
            if mixed:
                await self._refuse_mixed(instance, mixed, view)
        assert schema.partition_key is not None
        parts: list[Condition] = []
        if not upsert:
            parts.append(schema._path(schema.partition_key.attribute).exists())
        parts.extend(path.not_exists() | path.is_type("NULL") for path in first)
        expected: Any = None
        now: Any = self.client._utcnow() if schema._timestamps else None
        # Automatic fields the update changes: their new value, or MISSING when DynamoDB computes it.
        automatic: dict[str, Any] = {}
        stored_version: Any = None
        same_version: Condition | None = None
        if schema.version_field is not None:
            if changing:
                version = new_version(version_seed)
                field = schema.version_field
                stored_version = field.codec.encode(version)
                actions_list.append(UpdateAction("SET", schema._path(field.attribute), Value(stored_version)))
                automatic[field.name] = version
            if instance is not None:
                expected = schema.adapter.get(source, schema.version_field.name)
                if expected is not None:
                    same_version = schema._path(schema.version_field.attribute) == expected
                else:
                    same_version = self._no_version_yet(source)
                if same_version is not None:
                    parts.append(same_version)
        checked = same_version is not None
        if changing and schema.updated_at_field is not None and schema.updated_at_field.name not in touched:
            field = schema.updated_at_field
            time = schema.automatic_time(field, now)
            actions_list.append(UpdateAction("SET", schema._path(field.attribute), Value(field.codec.encode(time))))
            automatic[field.name] = time
        if upsert and schema.created_at_field is not None and schema.created_at_field.name not in touched:
            field = schema.created_at_field
            actions_list.append(
                schema._path(field.attribute).set_if_not_exists(field.codec.encode(schema.automatic_time(field, now)))
            )
            automatic[field.name] = MISSING
        completion: dict[str, Any] = {}  # what an upsert writes when it creates the item
        rendered_from: dict[str, Any] | None = None
        if upsert:
            provided = self._field_values_of(target) if instance is None else {}
            in_key = self._values_in_key(key) if instance is None else {}
            # What default factories that take data (pydantic) get: the key and the set values.
            known = {**self._key_field_values(target), **literals} if instance is None else {}
            completion_actions, completion = self._upsert_completion(source, touched, provided, known, in_key)
            actions_list.extend(completion_actions)
        # Not the stored copy of an instance behind its item: it may miss another writer's change.
        loaded = held.stored if held is not None and held.loaded and not (fresh or held.behind) else None
        stored_old = loaded
        unique_touched = [spec for spec in schema.unique_fields if spec.name in touched] if schema.unique_fields else []
        for spec in unique_touched:
            if spec.name not in literals:
                raise ValueError(
                    f"{self.model_class.__name__}.{spec.name} is unique: update it with .set(value) or .remove() so "
                    "dynamoxy can maintain its guard item"
                )
        # Values the update sets outright, automatic ones (updated_at) included.
        assigned = {**literals, **{name: value for name, value in automatic.items() if value is not MISSING}}
        changed = touched.keys() | automatic.keys()
        if held is not None and held.stored is not None:  # an upsert fills in what the item lacks
            filled = (schema.fields[name] for name in completion)
            changed |= {spec.name for spec in filled if spec.attribute not in held.stored and not spec.from_key}
        # The item and its guards existed when the instance was loaded. Any other upsert may create the item,
        # and renders every unique derived attribute, so that it writes their guards too.
        creates = upsert and not (held is not None and held.loaded)
        derived_specs = (
            [
                spec
                for spec in schema._derived
                if spec.role is None and (set(spec.template.fields) & changed or (creates and spec.unique))  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
            ]
            if schema._derived
            else []
        )
        # Values of the instance that its item may not get, but may hold already (stored before the template had its
        # separator): only the item says whether the upsert would store them. So is it for the key of an upsert by key.
        given_values: Mapping[str, Any] = completion
        unfit: list[FieldSpec] = []
        if instance is not None:
            if completion:
                unfit = self._unfit(held, completion)
        elif upsert and any(spec.separators for spec in schema._key_specs):
            given_values = self._key_field_values(key)
            unfit = [spec for spec in self._unfit(None, given_values) if spec.role is not None]
        if unfit:
            loaded = stored_old = None
            parts.extend(schema._path(spec.attribute).exists() for spec in unfit)
        # What the update computes (a copied field, a changed list): its text is only known once it is evaluated.
        # (A number's holds no separator that counts.)
        separated = (
            [
                spec
                for spec in touched.values()
                if spec.separators and spec.name not in assigned and spec.codec.dynamo_type != "N"
            ]
            if derived_specs
            else []
        )
        if (
            derived_specs
            and loaded is not None
            and (separated or any(spec.relies_on for spec in derived_specs))
            and self._breaks_keys(derived_specs, loaded, actions_list, assigned, separated)
        ):
            # Only the item says whether to refuse the update: another writer may have changed it since.
            loaded = stored_old = None
        # Unique derived attributes the update renders again: their guards move with them.
        unique_derived = [spec for spec in derived_specs if spec.unique]
        unique_touched.extend(unique_derived)
        # The upsert of a loaded instance leaves its other unique values to the item, which has their guards: it
        # must not create one without them, once another writer deleted it.
        needs_item = (
            upsert
            and not creates
            and not checked  # a version that is checked requires the item
            and held is not None
            and any(
                spec not in unique_touched
                and (
                    held.behind
                    or adapter.get(source, spec.name) is not None
                    # An item stored before the model had the field lacks the value that a new one gets.
                    or (spec.template is not None and schema.render_template(spec, schema.values(source)) is not None)
                )
                for spec in schema.unique_fields
            )
        )
        if needs_item:
            parts.append(schema._path(schema.partition_key.attribute).exists())
        by_key: dict[str, Any] = {}
        if schema._derived and (upsert or (derived_specs and stored_old is None)):
            by_key = self._known_by_key(target, source, key)
        # Derived attributes that the actions leave alone: a created item gets them. An existing one keeps its own, and
        # when one is missing (stored before the model had it), it is made of the item's values, not of those that only
        # a created item is known to have: `made_of` holds the attributes that such an item needs for that (#560).
        created: dict[str, str] = {}
        made_of: dict[str, tuple[FieldSpec, set[str]]] = {}
        if upsert and schema._derived:
            values = {**completion, **literals, **by_key}
            for spec in schema._derived:
                # (A unique one is written with its guard only: a save() of the instance writes both.)
                if spec.role is not None or spec.unique or spec in derived_specs:
                    continue
                rendered = schema.render_update(spec, values)
                if rendered is None:  # a value that is missing, or that a default factory makes from the others
                    continue
                created[spec.attribute] = rendered
                others = [schema.fields[name] for name in set(spec.template.fields) - by_key.keys()]  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
                if others:
                    filled_in = {other.attribute for other in others if other.name in completion and other.stored}
                    made_of[spec.attribute] = (spec, {spec.attribute, *filled_in})
        needs_read = (bool(unique_touched) or bool(unfit)) and stored_old is None
        # Derived attributes are rendered from the stored item: an instance that was not loaded
        # holds values that are not necessarily the stored ones.
        if derived_specs and stored_old is None:
            needs_read = needs_read or any(
                name not in assigned and name not in by_key
                for spec in derived_specs
                for name in spec.template.fields  # pyrefly: ignore[missing-attribute]  # ty: ignore[missing-union-attribute]
            )
        # An upsert whose item turns out to lack one is planned again, unless its request must stay the same.
        looks = bool(made_of) and stored_old is None and (fresh or not standalone or write_seed is not None)
        if needs_read or looks:
            stored_old = await self._get_raw(key)
            if stored_old is None and not upsert:
                raise ItemNotFoundError(
                    f"{self.model_class.__name__} does not exist (see .key)", model=self.model_class, key=key
                )
            if stored_old is None and needs_item:
                raise self._item_gone(key, None)
            schema.check_separators(
                [spec.name for spec in unfit if stored_old is None or spec.attribute not in stored_old], given_values
            )
        if made_of and stored_old is not None:
            for name, (spec, needed) in list(made_of.items()):
                if not needed <= stored_old.keys():
                    derived_specs.append(spec)
                    del created[name], made_of[name]
        if derived_specs:
            known: dict[str, Any] = {}
            given: list[str] = []  # fields of `separated` that the update gives another value
            # Changed by arithmetic, functions or in nested paths (the version is set: assigned).
            computed = changed - assigned.keys()
            fills = upsert and stored_old is not None  # the fields that the item lacks
            if fills or any(computed.intersection(spec.template.fields) for spec in derived_specs):  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
                # The new values of such fields are what the update makes of the item as last read,
                # evaluated like DynamoDB does (exact for versioned models, whose version is checked).
                # When the read found no item, the upsert creates it: the actions apply to no item
                # (an increment starts from nothing), also for an instance, whose untouched values
                # the completion actions write, not the values of the fields the actions change.
                base = stored_old if stored_old is not None else {}
                if stored_old is None:
                    known.update(completion)  # a template may read other fields too
                try:
                    evaluated = self._evaluate(base, actions_list)
                except ValidationError:
                    # An action that its field allows, refused for what is stored there (text in a number).
                    already = [problem for problem in schema.decode_problems(base) if problem.path in computed]
                    if already:
                        raise schema.stored_error(base, already) from None
                    raise
                given = _given(separated, base, evaluated)
                try:
                    known.update(schema.decode_values(evaluated))
                except Exception:
                    self._explain_evaluated(base, evaluated)
                    raise
            elif stored_old is not None:
                known.update(schema.decode_stored(stored_old))
            elif instance is not None:
                known.update(schema.values(source))
            else:
                known.update(completion)  # an upsert that creates the item writes these values
            known.update(assigned)
            if stored_old is None:
                known.update(by_key)  # a template may use them; a created item has them
            else:
                while storing := self._read_missing(source, stored_old, actions_list, derived_specs, known, now):
                    # Changes of the item like those of the caller's actions: a unique value needs its guard,
                    # and the other attributes that are made of these fields are rendered too.
                    actions_list.extend(storing.values())
                    for spec in schema.unique_fields:
                        if spec.name in storing:
                            literals[spec.name] = known[spec.name]
                            unique_touched.append(spec)
                    for spec in schema._derived:
                        if (
                            spec.role is None
                            and spec not in derived_specs
                            and not storing.keys().isdisjoint(spec.template.fields)  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
                        ):
                            derived_specs.append(spec)
                            if spec.unique:
                                unique_touched.append(spec)
            for spec in derived_specs:
                try:
                    schema.check_relied(spec, known)
                    schema.check_separators(given, known)
                except ValidationError:
                    # The item may be what an earlier attempt left, on which the same update counts twice. Then the
                    # request is only sent to find that one: the condition below cannot hold.
                    landed = self._holds_earlier(instance, stored_old, view, write_seed if repeat_guard else None)
                    if landed is None:
                        raise
                    parts.append(F(WRITE_ID_ATTRIBUTE) == landed)
                rendered = schema.render_template(spec, known)
                schema.check_key_values({spec.attribute: rendered})
                if spec.unique:
                    literals[spec.name] = rendered  # a template renders text, which its field holds as is
                path = schema._path(spec.attribute)
                actions_list.append(
                    UpdateAction("SET", path, Value(rendered)) if rendered is not None else path.remove()
                )
            if stored_old is not None and expected is None:
                # Rendered from the item as read (or loaded): the write requires that the fields it
                # took from it are unchanged, or another writer's change would leave the derived
                # attributes behind. A version that is checked already guarantees it (that there is none does not).
                rendered_from = {}
                for spec in derived_specs:
                    for name in spec.template.fields:  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
                        if name not in assigned and not schema.fields[name].from_key:  # (its key cannot change)
                            attribute = schema.fields[name].attribute
                            rendered_from[attribute] = stored_old.get(attribute, MISSING)
                # So must what an action computes such a value from (`Row.name.set(Row.title)`).
                sources = {name for spec in derived_specs for name in spec.template.fields} & computed  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
                for action in actions if sources else ():
                    target_field = attributes.get(str(action.path.elements[0]))
                    if target_field is not None and target_field.name in sources:
                        for attribute in operand_roots(action.operand):
                            rendered_from[attribute] = stored_old.get(attribute, MISSING)
                parts.extend(_unchanged_conditions(rendered_from))
        if created:
            actions_list.extend(schema._path(name).set_if_not_exists(rendered) for name, rendered in created.items())
        # The read (for unique values or derived attributes) found no item: an upsert creates it
        # only if it is still missing, since an item another writer created meanwhile has a guard
        # of its own unique value to delete, and its own values to render derived attributes from.
        absent = needs_read and stored_old is None
        # The same condition whether it found an item or not: a repeat with a token must be the same request.
        kept: list[str] = []
        if made_of and not absent and expected is None:
            kept = sorted(set().union(*(needed for _, needed in made_of.values())))
            whole = and_(*(schema._path(name).exists() for name in kept))
            parts.append(schema._path(schema.partition_key.attribute).not_exists() | whole)
        guarded: dict[str, Any] | None = None
        if unique_touched and stored_old is not None:
            parts.extend(self._guard_conditions(stored_old, unique_touched))
            guarded = self._guarded(stored_old, unique_touched)
        elif absent:
            parts.append(schema._path(schema.partition_key.attribute).not_exists())
        user_condition = schema.check_expression(condition)
        if user_condition is not None:
            parts.append(user_condition)
        # Guards of the values the instance was loaded with, and no version or caller's condition.
        stale = bool(unique_touched) and loaded is not None and not checked and user_condition is None
        storing = changing and schema.write_ids and (standalone or write_seed is not None)
        write_id = new_write_id(write_seed) if storing else None
        cut = list(state.pending or ()) if state is not None else []
        if state is not None and state.pending and instance is not None:
            if repeat_guard:
                await self._refuse_landed(instance, state.pending, write_id, view)
            else:
                # The condition that fails when an earlier update of the instance (cut after it was
                # sent) was applied and nothing wrote the item since (ADR 0044). A version check does
                # not always: an update cut in what comes after it (a hook, reading the item back)
                # may have made the instance what it left.
                parts.extend(self._not_landed(instance, state.pending, write_id, view))
        if repeat_guard and write_id is not None:
            parts.append(_repeat_guard(write_id))
        if write_id is not None:
            actions_list.append(F(WRITE_ID_ATTRIBUTE).set(write_id))
        plan = _Plan()
        builder = ExpressionBuilder()
        update_expression = builder.update(actions_list)
        # The update as rendered, for evaluating it after a transaction commits (taken before the
        # condition adds its own names and values, which the evaluator would refuse as unused).
        rendered_update: _RenderedUpdate = (update_expression, dict(builder.names), dict(builder.values))
        plan.add(
            {
                "kind": "update",
                "table_name": self.table_name,
                "key": key,
                "update_expression": update_expression,
                "condition_expression": builder.condition(and_(*parts)) if parts else None,
                "return_values_on_condition_check_failure": "ALL_OLD",
                **builder.arguments(),
            },
            ("item", "update"),
        )
        if unique_touched:
            # A removed attribute has no guard, also when the field reads it back as its default.
            new_values = {
                spec.attribute: None
                if spec.name in removed or literals[spec.name] is None
                else spec.codec.encode(literals[spec.name])
                for spec in unique_touched
            }
            self._plan_guards(plan, stored_old or {}, new_values, key, unique_touched)

        async def apply(write: _WritePlan, attributes: dict[str, Any] | None, read: bool) -> None:
            if instance is None:
                return
            if changing:
                write.note()
            if attributes is None:  # in a transaction, which returns nothing
                # The update evaluated on the item as last read is the item now only when its
                # version was checked. Otherwise another writer may have changed the item since it
                # was read (or the instance was never loaded): the instance would hold values the
                # item does not, and a versioned one would take the new version with them, so that
                # a save() of it would pass the version check and replace the other writer's values.
                # Read for this plan, it may be another version than the one that a repeated token had checked.
                field = schema.version_field
                exact = expected is not None and stored_old is not None and field is not None
                if exact and field is not None and stored_old is not None and stored_old is not loaded:
                    exact = stored_old.get(field.attribute) == field.codec.encode(expected)
                attributes = await self._refreshed_after_commit(
                    write, stored_old, instance, actions_list, rendered_update, exact=exact, read=read, view=view
                )
            if attributes is not None:
                assert write.basis is not None
                write.shown = attributes.get(WRITE_ID_ATTRIBUTE)
                self._take(instance, write.basis, attributes, applied=changing)

        async def after() -> None:
            if changing and instance is not None:
                await self._run_after("after_update", instance, "update")

        def evaluated() -> dict[str, Any]:
            # The update evaluated on the item the plan read (the key alone: none was stored).
            return self._evaluate(stored_old if stored_old is not None else dict(key), actions_list, rendered_update)

        write = _WritePlan(
            self,
            plan,
            "update",
            key,
            expected,
            apply,
            after,
            upsert=upsert,
            instance=instance,
            stale=stale,
            absent=absent,
            write_id=write_id,
            rendered_from=rendered_from or None,
            guarded=guarded,
        )
        write.evaluated = evaluated
        if checked:
            write.checked = True
        write.stores_version = stored_version
        write.needs_item = needs_item
        if kept:
            write.kept = tuple(kept)
        if instance is not None:
            write.call = (tuple(actions), condition, upsert)
            write.new_version = stored_version
            write.owner, write.puts = instance, puts
            write.basis, write.known = basis, cut
            write.found = view.found if view is not None else ()
            assert basis is not None
            # (Another task's answer may have given the instance another version since the call, which this one checks.)
            basis.checked = checked and (view is not None or state is None or state.last is basis.base)
            basis.exact = basis.checked and expected is not None
            basis.left = stored_version
            if not changing and expected is not None and schema.version_field is not None:
                basis.left = schema.version_field.codec.encode(expected)  # the item stays as it is
        return write

    def _no_version_yet(self, instance: M | None) -> Condition | None:
        """The condition that the item of ``instance``, which holds no version, still has none.

        Such an item was stored before the model had a version: each write of the model gives it one. ``None``: no item
        is known, of an instance that was made, or whose projection did not read the version.
        """
        field = self.schema.version_field
        state = self.schema.state(instance) if instance is not None else None
        if field is None or state is None:
            return None
        known = field.attribute in (state.read or ()) if state.partial else state.last is not None
        return self._no_version() if known else None

    def _no_version(self) -> Condition:
        """The condition that the item exists and has no version."""
        schema = self.schema
        assert schema.partition_key is not None
        assert schema.version_field is not None
        version = schema._path(schema.version_field.attribute)
        return schema._path(schema.partition_key.attribute).exists() & (version.not_exists() | version.is_type("NULL"))

    def _update_basis(self, instance: M, actions: Sequence[UpdateAction], *, upsert: bool) -> _Basis:
        """What ``instance`` holds as an update of it with ``actions`` is made."""
        schema = self.schema
        attributes, get = schema.attributes, schema.adapter.get
        stores: dict[str, bool] = {}
        values = {name: get(instance, name) for name, *_ in schema._changeable} if upsert else {}
        for action in actions:
            attribute = str(action.path.elements[0])
            stores[attribute] = action.replaces()
            spec = attributes.get(attribute)
            if spec is not None:
                values[spec.name] = get(instance, spec.name)
        basis = _Basis(schema.state(instance), stores, values)
        basis.actions = actions
        return basis

    def _unfit(self, held: ModelState | None, completion: Mapping[str, Any]) -> list[FieldSpec]:
        """The fields whose values in ``completion`` hold a separator of a key template, and are not those loaded."""
        schema = self.schema
        stored = (held.stored if held is not None and held.loaded else None) or {}
        unfit = []
        for name, value in completion.items():
            spec = schema.fields[name]
            if spec.separators and spec.stored:
                try:
                    spec.check_separators(value)
                except ValueError:
                    if schema.encode_field(spec, value) != stored.get(spec.attribute):
                        unfit.append(spec)
        return unfit

    def _breaks_keys(
        self,
        derived: Iterable[FieldSpec],
        stored: dict[str, Any],
        actions: Sequence[UpdateAction],
        assigned: Mapping[str, Any],
        separated: Sequence[FieldSpec],
    ) -> bool:
        """Whether ``actions`` on the ``stored`` item leave a value that a key of ``derived`` may not be made of.

        ``separated`` are the fields whose values the actions compute, and whose text may hold no separator.
        """
        try:
            evaluated = self._evaluate(stored, actions)
            values = {**self.schema.decode_values(evaluated), **assigned}
            self.schema.check_separators(_given(separated, stored, evaluated), values)
            for spec in derived:
                self.schema.check_relied(spec, values)
        except Exception:  # noqa: BLE001 - whatever it is, the plan meets it again with the item as it is now
            return True
        return False

    def _read_missing(
        self,
        source: Any,
        stored: dict[str, Any],
        actions: Sequence[UpdateAction],
        derived: Iterable[FieldSpec],
        known: dict[str, Any],
        now: Any,
    ) -> dict[str, UpdateAction]:
        """Adds to ``known`` what the ``stored`` item reads as in the fields that ``derived`` need and it lacks (#526).

        It was stored before the model had the field, or an update removed the attribute. ``save()`` renders such a
        default too. ``known`` holds the values of the item after ``actions``, by field, and ``source`` is the instance
        that the update is made from (``None``: a key).

        Returns:
            By field, the actions that store the values which another read would make anew (``uuid4``, a function of the
            application's, ``created_at``): the item would read another one than its key has. A fixed default stays
            out of the item, as an update stores what its actions name, and is read again from it.

        Raises:
            ItemDecodeError: The item lacks a required field, and has no value to render.
            ValidationError: The field refuses the value that its default factory made.
        """
        schema = self.schema
        created_at = schema.created_at_field
        names = {name for spec in derived if spec.template is not None for name in spec.template.fields}
        missing = [
            spec
            for spec in schema.fields.values()
            if spec.name in names - known.keys() and (spec is created_at or spec.empty() is MISSING)
        ]
        if not missing:  # what reads as None or an empty set has no text in a key
            return {}
        read = schema.decode(self._evaluate(stored, actions))
        state = schema.state(source) if source is not None else None
        given = schema.gave(state) if state is not None else {}
        storing: dict[str, UpdateAction] = {}
        for spec in missing:
            if spec is created_at:
                value = schema.automatic_time(spec, now)
            elif _makes_value(spec) and given.get(spec.name) is not None:  # as the instance has shown it
                value = _copied(given[spec.name])
            else:
                value = schema.adapter.get(read, spec.name)
            if spec is created_at or _makes_value(spec):
                try:
                    value = spec.validate(value)
                except ValueError as error:
                    model = self.model_class.__name__
                    raise validation_error(
                        f"{model}.{spec.name}: {error}", [FieldError(spec.name, str(error), value)]
                    ) from None
                encoded = Value(schema.encode_field(spec, value))
                storing[spec.name] = UpdateAction("SET", schema._path(spec.attribute), encoded)
            known[spec.name] = value
        return storing

    def _after_removal(self, spec: FieldSpec) -> Any:
        """What ``spec`` reads back once an update removed its attribute (``None`` when it would not decode).

        ``None`` for fields that store it as no attribute, an empty set for set fields, and the
        default for other fields that have one (items written before the field existed read the
        same); a required field has nothing, which validation then refuses.

        Raises:
            ValidationError: The field's default comes from a factory that may give another value
                for each read of the item (``uuid4``, ``datetime.now``, a function of the
                application's), or that takes the values of the other fields (pydantic), which only
                a read knows. Factories that build an empty value (``list``, ``dict``, ``set``, ...)
                give the same one every time.
        """
        empty = spec.empty()
        if empty is not MISSING:
            return empty
        if spec.default_factory_takes_data:
            self._refuse_removal(
                spec,
                "has a default factory that takes the other values, so what an item without the attribute reads "
                "is only known when it is read: set a value instead",
            )
        factory = spec.default_factory
        if factory is not None and not any(factory is empty for empty in _EMPTY_FACTORIES):
            self._refuse_removal(
                spec,
                "has a default factory, which each read of an item without the attribute calls again, and may "
                "give another value each time: set a value instead, or declare the default with default=",
            )
        return spec.initial() if spec.has_default else None

    def _refuse_removal(self, spec: FieldSpec, problem: str) -> typing.NoReturn:
        raise validation_error(f"{self.model_class.__name__}.{spec.name}: {problem}", [FieldError(spec.name, problem)])

    def _field_values_of(self, target: Any) -> dict[str, Any]:
        """Field values given as an update target.

        ``{"customer_id": "c1", "order_id": "o1"}``, or
        ``(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))``.
        """
        if (values := _key_values_of(target)) is not None:
            fields = self.schema.fields
            named = self.schema.named_values(values)
            # A key field's own value is the stored key: its template's fields are unknown.
            return {name: value for name, value in named.items() if name in fields and fields[name].role is None}
        if not isinstance(target, Mapping):
            return {}
        key_names = {spec.attribute for spec in self.schema.key_fields()}
        if set(target) == key_names:  # a stored key: the values its templates used are unknown
            return {}
        return {name: value for name, value in target.items() if name in self.schema.fields}

    def _key_field_values(self, target: Any) -> dict[str, Any]:
        """The values of the key fields without a template in a key (``{"pk": "a"}``, ``Item.pk.eq("a")``)."""
        if _key_values_of(target) is not None:
            target = self._target_key(target)
        if not isinstance(target, Mapping):
            return {}
        values: dict[str, Any] = {}
        for spec in self.schema.key_fields():
            if spec.template is None and spec.attribute in target:
                try:
                    values[spec.name] = spec.codec.decode(target[spec.attribute])
                except (ValueError, TypeError):
                    continue
        return values

    def _known_by_key(self, target: Any, source: M | None, key: dict[str, Any]) -> dict[str, Any]:
        """The values, by field, that every item stored under ``key`` has: those that ``target`` gave for it.

        A field that a template of the key formats (``{created_at:%Y-%m}``) is not one: the key says a part of it.
        """
        schema = self.schema
        values = {**self._key_field_values(key), **schema._key_part(key, [])}
        exact = {
            name
            for spec in schema._templated_keys
            if spec.template is not None and not spec.template.allow_ambiguous
            for name, form in spec.template.placeholders
            if name not in values and what_is_lost(schema.fields[name].codec, form) is None
        }
        if exact and source is not None:
            state = schema.state(source)
            if state is None or not state.partial:  # (a projection may not have read them)
                values |= {name: schema.adapter.get(source, name) for name in exact}
        elif exact:
            given = self._field_values_of(target)
            values |= {name: schema.fields[name].validate(given[name]) for name in exact & given.keys()}
        return values

    def _values_in_key(self, key: dict[str, Any]) -> dict[str, Any]:
        """The values of the ``from_key`` fields in a stored key to write.

        Raises:
            ValidationError: They cannot be read from it, or pydantic, whose models check every read, refuses one:
                the model could not read an item with this key.
        """
        if not self.schema.key_parsers:
            return {}
        problems: list[FieldError] = []
        values = self.schema._key_part(key, problems)
        for name, value in values.items():
            spec = self.schema.fields[name]
            if spec.outside_validator is not None:
                try:
                    spec.outside_validator(value)
                except ValueError as error:
                    problems.append(FieldError(name, str(error), value))
        if problems:
            raise validation_error(f"{self.model_class.__name__}.{problems[0]}", problems)
        return values

    def _upsert_completion(
        self,
        instance: M | None,
        touched: Mapping[str, FieldSpec],
        provided: Mapping[str, Any],
        known: Mapping[str, Any] | None = None,
        in_key: Mapping[str, Any] | None = None,
    ) -> tuple[list[UpdateAction], dict[str, Any]]:
        """Actions that make an item created by ``update(..., upsert=True)`` a complete model item.

        The entity type is set where the item has none, and every field the actions leave alone gets ``if_not_exists``:
        the instance's value, or for keys the given field values and the field's default.
        Existing items keep their values. Keys give no default to fields that store a value as
        no attribute (``None``, an empty set): ``if_not_exists`` would replace an existing
        item's, so a created item reads that value. Returns the actions and the Python values a
        created item gets.

        Raises:
            ValueError: Before any I/O: a required field has no value, or a unique value needs
                its guard item written by the actions.
        """
        schema = self.schema
        model = self.model_class.__name__
        actions: list[UpdateAction] = []
        values: dict[str, Any] = {}
        if (
            schema.type_attribute is not None
            and schema.entity is not None
            and schema.type_attribute not in schema.attributes
        ):
            # Only where the item has none: an existing item of another model keeps its type. A type
            # attribute that is a field (entity=FieldValue) is written as that field is.
            actions.append(schema._path(schema.type_attribute).set_if_not_exists(schema.entity))
        loaded = instance is not None and (state := schema.state(instance)) is not None and state.loaded
        missing: list[str] = []
        for spec in schema.fields.values():
            if spec.name in touched or spec.role is not None or spec.derived or spec.set_on_writes:
                continue
            if instance is not None:
                value = schema.adapter.get(instance, spec.name)
            elif spec.name in provided:
                value = spec.validate(provided[spec.name])
            elif in_key and spec.name in in_key:
                value = in_key[spec.name]  # a stored key is used as it is, and a read gives this value
            elif spec.has_default and spec.empty() is not MISSING:
                continue  # an existing item's None or empty set is no attribute either
            elif spec.default_factory_takes_data:
                # Only from values the upsert knows an item holds (the key and the values it sets),
                # not from the defaults of other fields, which if_not_exists would keep for good on
                # an existing item that stores others. The other fields raise KeyError, also when
                # the factory reads them with get() or tests them with `in`.
                assert spec.default_factory is not None
                try:
                    value = spec.default_factory(
                        _KnownValues({**(known or {}), **(in_key or {}), **provided}, schema.fields)
                    )
                except KeyError:
                    # It reads a value the upsert does not know (a default, a value set by another
                    # action, or by nothing): the item reads it from its stored values instead.
                    continue
                if value is not None:
                    try:
                        value = spec.validate(value)  # as the constructor validates it
                    except ValueError as error:
                        raise validation_error(
                            f"{model}.{spec.name}: {error}", [FieldError(spec.name, str(error), value)]
                        ) from None
            else:
                value = spec.initial({**(known or {}), **provided, **values})
            if value is MISSING or value is None:
                if value is MISSING and not spec.optional:
                    missing.append(spec.name)
                continue
            values[spec.name] = value
            if not spec.stored:
                continue
            if spec.unique:
                if loaded:  # the item and its guard existed when it was loaded
                    continue
                raise ValueError(
                    f"{model}.{spec.name} is unique: an upsert that may create the item must set it in the "
                    f"actions ({model}.{spec.name}.set(...)) so dynamoxy can write its guard item"
                )
            encoded = schema.encode_field(spec, value)
            if encoded is None or (isinstance(encoded, (set, frozenset)) and not encoded):
                continue
            self._check_readable(spec, spec.codec, encoded)
            actions.append(schema._path(spec.attribute).set_if_not_exists(encoded))
        if missing:
            names = ", ".join(missing)
            setters = ", ".join(
                f"{model}.{name}.{'set' if schema.fields[name].unique else 'set_if_not_exists'}(...)"
                for name in missing
            )
            hint = ""
            if any(spec.template is not None for spec in schema.key_fields()):
                hint = f" or pass the key as field values ({', '.join(schema.key_argument(name) for name in missing)})"
            raise ValueError(
                f"update(..., upsert=True) creates {model} when it is missing, but nothing sets the required "
                f"field(s) {names}: set them in the actions ({setters}){hint}, or create() the item first"
            )
        return actions, values

    async def _refreshed_after_commit(
        self,
        write: _WritePlan,
        stored: dict[str, Any] | None,
        instance: M,
        actions: Sequence[UpdateAction],
        rendered: _RenderedUpdate | None = None,
        *,
        exact: bool = True,
        read: bool = True,
        view: _View | None = None,
    ) -> dict[str, Any] | None:
        """The item an update (``write``) in a committed transaction left, to refresh ``instance`` with.

        The update evaluated on the item as last read; when it does not apply to that item
        (another writer changed an unversioned item since it was read: a ``list_append`` to an
        attribute the instance read as missing), or that would not be ``exact`` (a versioned
        model's update that checked no version), the item as stored now. The transaction was
        applied, so nothing here raises: when the item cannot be read (``write.unread`` says why)
        or is gone (``write.gone``), the instance forgets its stored copy, as if it had not been
        loaded, and ``None`` is returned; also when the read is cancelled (the cancellation is raised
        then) or not wanted (``read=False``). One whose item could not be read is known to be behind it.
        """
        state = self.schema.state(instance)
        # Never on the values of an instance without a stored copy, which may hold changes of the application's, or
        # this very update once another task read the item: they would pass for the item, by its version.
        if exact and stored is not None and (view is not None or state is None or not (state.partial or state.behind)):
            try:
                return self._evaluate(stored, actions, rendered)
            except DynamoxyError:
                pass
        current = None
        try:
            if read:
                with renewed_deadline():  # the commit may have been cut at a dynamoxy.deadline()
                    current = await self._get_raw(write.key)
            write.gone = read and current is None
        except Exception as error:  # noqa: BLE001 - the commit succeeded: the refresh may not fail it
            write.unread = error
            if write.basis is not None:
                self._leave_unread(instance, write.basis)
            else:
                self._fall_behind(instance)
        finally:  # also when cancelled
            if current is None and state is not None:
                state.forget()
        return current

    def _explain_evaluated(self, stored: Mapping[str, Any], evaluated: Mapping[str, Any]) -> None:
        """Raises the error of an update that makes ``evaluated``, which does not decode, of the ``stored`` item.

        Raises:
            ItemDecodeError: Fields that do not decode were stored so.
            ValidationError: The update's actions make them so, with an error for each field.
        """
        schema = self.schema
        problems = schema.decode_problems(evaluated)
        refused = {problem.path for problem in problems}
        already = [problem for problem in schema.decode_problems(stored) if problem.path in refused]
        if already:
            raise schema.stored_error(stored, already) from None
        if problems:
            errors = [FieldError(one.path, invalid_given(one.message), one.value) for one in problems]
            message = "; ".join(f"{self.model_class.__name__}.{error}" for error in errors)
            raise validation_error(message, errors) from None

    def _evaluate(
        self, item: dict[str, Any], actions: Sequence[UpdateAction], rendered: _RenderedUpdate | None = None
    ) -> dict[str, Any]:
        """``item`` (stored form) after ``actions``, evaluated by the core's evaluator like DynamoDB does.

        ``rendered`` is ``actions`` rendered already (expression, names, values), which saves
        rendering them again.

        Raises:
            ValidationError: The actions are invalid for ``item`` (DynamoDB's message).
        """
        if rendered is None:
            builder = ExpressionBuilder()
            rendered = (builder.update(actions), builder.names, builder.values)
        expression, names, values = rendered
        assert expression is not None, "updates have at least one action"
        return _core._apply_update(item, expression, names=names or None, values=values or None)

    async def update(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        /,
        *actions: UpdateAction[M],
        condition: Condition[M] | None = None,
        upsert: bool = False,
        token: str | None = None,
    ) -> M:
        """Changes attributes in place and returns the new state.

        ``target`` is an instance (its version is checked for versioned models) or a key: a value of
        the key field (``User.user_id.eq("u1")``), a tuple of them for keys of several fields, a stored
        key, or a dict of key field values (``{"customer_id": "c1", "order_id": "o1"}``).

        An instance becomes the item as stored, in place. What was assigned to its other fields and not saved stays
        on top, for the next ``save()``. Of a field that was assigned as well, an action that replaces the value wins,
        and one that depends on the stored value (``add()``, ``append()``, a nested path) is refused before the update
        is sent: ``save()`` first, or ``refresh()``, which drops unsaved changes (ADR 0066).

        With ``upsert=True`` a missing item is created. It is completed like a constructed
        instance: untouched fields get their defaults (or the instance's values) with
        ``if_not_exists``, derived keys and the entity type are written, and required fields
        without a default must be set by the actions (``User.name.set_if_not_exists("Ada")``).
        Key targets give ``X | None`` and set fields no default, since ``if_not_exists`` would
        replace an existing item's ``None`` or empty set: a created item reads those.
        An older item that lacks a derived attribute is read, and gets it made of its own values (ADR 0068).

        Example::

            user = await users.update(user, User.visits.add(1), User.name.set("Ada"))
            await users.update(User.user_id.eq("u1"), User.tags.add({"admin"}), condition=User.active == True)

        The values are the calling code's: each one that is set outright is validated alone. Rules
        of several fields (``@dynamoxy.validator``, pydantic's model validators and validators
        that take a ``ValidationInfo``) and ``before_save`` hooks do not run, so an update can
        store an item that such a rule refuses, which a pydantic model then cannot read:
        :meth:`patch` checks them, as does ``save()`` of an instance.

        ``token`` is an idempotency key of the application's (1 to 36 characters, such as the id of
        the request that asked for the write): the update runs as a transaction with that
        ``ClientRequestToken``, and the same update with the same token again (a retry after a
        timeout or a cancellation) is not applied twice. It costs twice the write units, and an
        update by key reads the item back (ADR 0046).

        Raises:
            ItemNotFoundError: The item does not exist (unless ``upsert``).
            ItemDecodeError: The item does not decode: as the update left it, or read before it (the message says
                when the update was applied).
            VersionConflictError: The instance's version is stale.
            ConditionalCheckFailedError: ``condition`` did not hold; or, with ``upsert``, the item of a
                loaded instance is gone, and the actions do not set all its unique values. Or an action changes a
                part of a value that was changed in the instance and not saved (a ``VersionConflictError`` for
                versioned models).
            UniqueConstraintError: A new unique value is taken.
            ValueError: An action targets a key, immutable or derived attribute (or a field a
                key template uses), a unique attribute is set with something other than a plain
                value, an upsert leaves a required field without a value, or the instance was
                loaded and its key changed since.
            ValueError: ``upsert=True`` with an instance that holds only the fields a projection read
                (``project(..., as_model=True)``), whose creation would store made-up values.
            ValueError: ``token`` is empty or longer than 36 characters.
            WriteOutcomeUnknownError: The update may have been applied, and no answer said whether;
                or, with ``token``, it was, and reading the item back failed (an instance then
                refuses ``save()``, ``put()`` and batch puts until it is refreshed).
            IdempotentParameterMismatchError: ``token`` was used by another request within 10
                minutes, and the item does not hold the id it derives: this update was applied and
                another writer wrote the item since, it was refused, or the token names another write
                (ADR 0056). Read the item.
        """
        if not actions:
            if not EMPTY_PATCH.get():
                raise ValueError(_NO_ACTIONS)
            return await self._update(target, (), condition, False)
        return await self._update(target, actions, condition, upsert, token)

    async def patch(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        values: Mapping[str, Any],
        /,
        *,
        fields: Iterable[Path[Any, M] | str] | Literal[AllFields.ALL_FIELDS],
        condition: Condition[M] | None = None,
        upsert: bool = False,
        token: str | None = None,
    ) -> M:
        """Sets the fields that ``values`` names and returns the new state: an update from data.

        For the body of a PATCH request, an admin form, a message: data whose names and values are
        not trusted. ``target``, ``condition``, ``upsert`` and ``token`` are :meth:`update`'s::

            await users.patch(
                User.user_id.eq("u1"), body.model_dump(exclude_unset=True), fields=[User.name, User.nickname]
            )
            await users.patch(user, {"name": "Ada", "nickname": None}, fields=[User.name, User.nickname])

        * **Names** are the fields' Python names, or a pydantic model's aliases. ``fields`` is what
          this call may change: a model also has fields that a client must not set (a role, a
          balance, an expiry time). ``fields=dynamoxy.ALL_FIELDS`` allows every field that an
          update can change. Refused in any case: names that are no fields, key fields and the
          fields key templates use, derived (templated), automatic (``created_at``,
          ``updated_at``, ``version``) and immutable ones.
        * **Values** are validated as an assignment to the field is, by pydantic for pydantic
          models. A value replaces the field's whole value: a nested object is not merged with
          the stored one.
        * **Rules of the whole item** hold: a model with ``@dynamoxy.validator`` methods, pydantic
          model validators or validators that take a ``ValidationInfo`` refuses values that do not
          fit the item as stored, and ``before_save`` hooks run on it (so that a field they encrypt
          is encrypted). A patch of such a model reads the item, assigns the values and calls :meth:`save`,
          which writes the attributes that changed, only while the item is the one that was read (ADR 0057):
          ``before_save`` and ``after_save`` hooks run, not those of an update, and an overridden ``save()``
          sees the patch. When another writer changed the item, that starts over from the item as stored
          then, a few times. When nothing changes, nothing is written. ``upsert`` and ``token`` are
          refused. Other models take one write and no read, by :meth:`update`.
        * **None** empties a field that can be ``None``, and is refused by the others, also when
          they have a default. A name left out leaves the field as it is.
        * **No values** (``{}``) write nothing: ``updated_at``, the version and the write id stay,
          and no hooks run. The item must exist (also with ``upsert``) and pass the version check
          and ``condition``, as for an update, and is returned.

        Every refused name and invalid value is reported in one error, before any request.

        Raises:
            ValidationError: ``values`` is no mapping, or names or values in it are refused, or an
                upsert by key leaves a required field without a value (``.errors`` has them all,
                by the names in ``values``), or the model's rules refuse the changed item.
                Nothing was written.
            ItemDecodeError: The model cannot read the item as it is stored, before the patch (models with rules
                or hooks of the whole item), or as the patch left it (the message says that it
                was applied): an error of the data in the table, not of ``values``.
            ConditionalCheckFailedError: ``condition`` did not hold, or other writers kept changing
                the item while the patch was made.
            ValueError: ``fields`` names something that is not a field.
            TypeError: ``upsert`` or ``token`` is given for a model with rules or hooks of the whole item.
            DynamoxyError: As :meth:`update` raises.
        """
        rules = whole_rules(self)
        if rules is not None and (upsert or token is not None):
            model = self.model_class.__name__
            what, instead = (
                ("upsert=True", "create() the item when patch() raises ItemNotFoundError")
                if upsert
                else (
                    "token=",
                    "for a retry that is applied once, load the item, assign the values and tx.save() it in "
                    "client.transaction(token=...)",
                )
            )
            raise TypeError(
                f"{model}.patch({what}): {model} has {rules}, so that its patches read the item, change it and "
                f"save() it, which takes no {what}: {instead}"
            )
        self.schema.check_expression(condition)
        actions, given = patch_actions(self.schema, values, fields, whole=rules is not None)
        if given and rules is not None:
            return await self._patch_whole(target, given, condition)
        if upsert and given and self._own(target) is None:  # without values, nothing is created
            known = given.keys() | self._field_values_of(target).keys()
            if self.schema.key_parsers:
                known |= self._values_in_key(self._target_key(target)).keys()
            missing = missing_for_upsert(self.schema, known)
            if missing is not None:
                raise missing
        # Through update(), whose overrides (auditing, tenant checks) see every patch, empty ones too.
        reset = EMPTY_PATCH.set(not actions)
        try:
            return await self.update(target, *actions, condition=condition, upsert=upsert, token=token)
        finally:
            EMPTY_PATCH.reset(reset)

    async def _patch_whole(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        given: Mapping[str, Given],
        condition: Condition[M] | None,
    ) -> M:
        """:meth:`patch` of a model whose rules or ``before_save`` hooks need the whole item (ADR 0057).

        The item is read, changed and saved as an instance of its own: ``target`` stays as it is until the
        patch is stored, and becomes the item as stored then.
        """
        schema = self.schema
        own = self._own(target)
        state = schema.state(own) if own is not None else None
        if own is not None:
            self._refuse_forgetting(own, "patch()")
        pending = list(state.pending or ()) if state is not None else []
        puts = state.puts if state is not None else 0
        version = schema.version_field
        expected = schema.adapter.get(own, version.name) if own is not None and version is not None else None
        basis: _Basis | None = None
        checked = False
        if own is not None:
            # What the patch changes, a hook's fields included, is known once it is made (_patched_basis).
            held = {name: schema.adapter.get(own, name) for name in {**given, **schema._changeable_encoders}}
            checked = expected is not None or self._no_version_yet(own) is not None
            basis = _Basis(state, {schema.fields[name].attribute: True for name in given}, held, checked=checked)
            basis.exact = expected is not None
            paths = {name: schema._path(schema.fields[name].attribute) for name in given}
            basis.actions = [
                path.remove() if given[name].encoded is None else UpdateAction("SET", path, Value(given[name].encoded))
                for name, path in paths.items()
            ]
            basis.keep()
        values = {name: _copied(entry.value) for name, entry in given.items()}  # the caller may change its own
        given = {name: Given(entry.shown, values[name], entry.encoded) for name, entry in given.items()}
        call = (values, condition)
        key = self._write_key(target)
        settled: tuple[_WritePlan, dict[str, Any]] | None = None
        found: list[_WritePlan] = []

        async def change(item: dict[str, Any]) -> tuple[M, dict[str, Any], dict[str, Any]] | None:
            nonlocal settled
            earlier = self._own_pending(pending, item)
            if earlier is not None:
                # A write of the instance that was cut left the item so (ADR 0046): this patch, which is then
                # done, or another one, on whose item the patch is made.
                if earlier.patch is not None and not earlier.late and self._same_patch(earlier.patch, call):
                    self._emit_settled("patch")
                    settled = earlier, item
                    return None
                assert own is not None
                self._check_follows(own, earlier, item)
                if not any(earlier is one for one in found):
                    found.insert(0, earlier)
                self._emit_settled("patch")
            elif version is not None and checked and item.get(version.attribute) != expected:
                raise self._version_conflict(key, expected, item)
            instance = self._load(copy.deepcopy(item))
            # Only what the patch names, and what is made of that, is stored although the item reads so already.
            loaded = encoded(schema, instance)
            for spec in schema.fields.values():
                if spec.name in given or (
                    spec.template is not None and not given.keys().isdisjoint(spec.template.fields)
                ):
                    loaded.pop(spec.attribute, None)
            return patched(schema, instance, given), item, loaded

        stored = await self._get_raw(key)
        if stored is None or self._not_own(stored):
            raise self._not_found(key, stored, "does not exist")
        edit = Edit(self, condition=condition, check=lambda item: read_back(schema, item, self))
        try:
            failure = await edit.run(stored, change)
            if failure is not None:
                raise failure  # noqa: TRY301 - handled as what it raises itself
        except BaseException:
            if own is not None and basis is not None:
                self._keep_cut_patch(own, basis, pending, found, edit, call, puts)
            raise
        if edit.gone:
            raise self._not_found(key, None, "does not exist")
        if settled is not None and own is not None and state is not None and basis is not None:
            earlier, stored = settled
            if earlier.basis is not None:  # with what its hook changed
                basis.stores = {**(earlier.basis.stores or {}), **(basis.stores or {})}
                basis.actions = earlier.basis.actions
            basis = self._patched_basis(basis, [], edit)
            self._take(own, self._basis_of_same(basis, earlier), stored, "patch", applied=False)
            await self._end_same(own, state, earlier, puts)
            return own
        left = edit.left if edit.left is not None else edit.item
        if own is None:
            return self._load_written(left, "patch", applied=edit.written)
        assert state is not None
        assert basis is not None
        if edit.written:
            state.note_write(key, puts)
        try:
            basis = self._patched_basis(basis, found, edit)
            if edit.left is None and version is not None:
                basis.left = left.get(version.attribute)  # nothing was written: the item stays as it is
            self._take(own, basis, left, "patch", applied=edit.written)
        except Exception:
            if edit.written:
                self._fall_behind(own)
            raise
        finally:
            _drop_pending(state, found)
            _end_pending(state, pending, left)
        return own

    def _patched_basis(
        self, basis: _Basis, found: list[_WritePlan], edit: Edit[M], left: dict[str, Any] | None = None
    ) -> _Basis:
        """``basis`` of a :meth:`patch`, with all that it changed: a ``before_save`` hook changes other fields too.

        ``left``: the item that it stored, if it is not the one that ``edit`` left.
        """
        basis = basis.on(self._bases(found))
        left = left if left is not None else edit.left
        stores, version = basis.stores or {}, self.schema.version_field
        if left is not None:
            if version is not None:
                basis.left = left.get(version.attribute)
            changed = [name for name in left.keys() | edit.item.keys() if not _same_stored(left, edit.item, name)]
            basis.stores = stores = {**stores, **dict.fromkeys(changed, True)}
            basis.actions = [
                UpdateAction("SET", path, Value(left[attribute])) if attribute in left else path.remove()
                for attribute, path in ((attribute, self.schema._path(attribute)) for attribute in stores)
            ]
        fields = self.schema.fields
        basis.values = {name: value for name, value in (basis.values or {}).items() if fields[name].attribute in stores}
        return basis

    def _keep_cut_patch(
        self,
        own: M,
        basis: _Basis,
        pending: list[_WritePlan],
        found: list[_WritePlan],
        edit: Edit[M],
        call: tuple[dict[str, Any], Condition | None],
        puts: int,
    ) -> None:
        """What a :meth:`patch` that raised leaves of its write on the instance ``own``.

        ``found`` are the earlier writes that it was made on, which were found stored.
        One that was applied: ``own`` holds the item it left. One whose outcome its caller does not know
        stays pending, as an update does: the same patch again finds it (ADR 0046).
        """
        state = self.schema.state(own)
        assert state is not None
        if edit.written:
            _drop_pending(state, found)
            _end_pending(state, pending, edit.left)
            state.note_write(edit.item, puts)
            taken = False
            if edit.left is not None:
                with contextlib.suppress(Exception):  # the patch's own error is raised
                    self._take(own, self._patched_basis(basis, found, edit), edit.left, "patch")
                    taken = True
            if not taken:
                self._leave_unread(own, self._patched_basis(basis, found, edit))
        cut = (edit.state.pending if edit.state is not None else None) or ()
        write = next((one for one in reversed(cut) if self.shares_table(one.repository)), None)
        if write is None:
            return

        async def after() -> None:
            await self._run_after("after_save", own, "save")

        # It left what another writer added too, which no instance knows: as an update does.
        write.mode = "update"
        version = self.schema.version_field
        if version is not None and write.prepared is not None:
            write.new_version = write.prepared[0].get(version.attribute)
        left = write.prepared[0] if write.prepared is not None else None
        write.owner, write.after, write.known = own, after, pending
        write.basis = self._patched_basis(basis, found, edit, left)
        # An update() of an overridden save() is not the whole patch: the same one again is made on its item.
        write.patch = call if write.prepared is not None else None
        self._keep_pending(state, write)

    def _same_patch(
        self, first: tuple[dict[str, Any], Condition | None], second: tuple[dict[str, Any], Condition | None]
    ) -> bool:
        """Whether two calls of :meth:`patch` give the same values, on the same condition."""
        values, others = first[0], second[0]
        return (
            values.keys() == others.keys()
            and not any(self.schema.differs(name, value, others[name]) for name, value in values.items())
            and self._same_update(((), first[1], False), ((), second[1], False))
        )

    def patch_actions(
        self,
        values: Mapping[str, Any],
        /,
        *,
        fields: Iterable[Path[Any, M] | str] | Literal[AllFields.ALL_FIELDS],
    ) -> list[UpdateAction[M]]:
        """The update actions :meth:`patch` writes for ``values``, for a transaction or with actions of your own.

        ::

            tx.update(User.user_id.eq("u1"), *users.patch_actions(body, fields=[User.name]), User.edits.add(1))

        Leave the fields that your own actions change out of ``fields``: DynamoDB refuses two actions
        on one attribute. No values give no actions, which an update refuses unless it has others.

        Raises:
            ValidationError: Names or values are refused (as :meth:`patch` raises).
            ValueError: ``fields`` names something that is not a field.
            TypeError: The model has validators that need the whole item, or ``before_save`` hooks,
                which actions made without the item would skip.
        """
        rules = whole_rules(self)
        if rules is not None:
            model = self.model_class.__name__
            raise TypeError(
                f"{model}.patch_actions(): {model} has {rules}, which update actions made without the item would "
                "skip: patch() the item, or for a transaction load it, assign the fields the request may change, and "
                "tx.save() it"
            )
        return patch_actions(self.schema, values, fields)[0]

    async def _update(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        actions: Sequence[UpdateAction],
        condition: Condition | None,
        upsert: bool,
        token: str | None = None,
    ) -> M:
        """:meth:`update`. One that finds an earlier write of its instance stored is made again on its item.

        As in :meth:`_write`: the call returns if it asks for the same as that write. Its ``before_update`` hooks run
        once.
        """
        from dynamoxy.transactions import check_token

        own = target if isinstance(target, self.model_class) else None
        state = self.schema.state(own) if own is not None else None
        pending = list(state.pending or ()) if state is not None else []
        unsettled = [write for write in pending if not write.late] if pending else pending
        puts = state.puts if state is not None else 0
        view: _View | None = None
        basis: _Basis | None = None
        found: tuple[_WritePlan, dict[str, Any]] | None = None
        looked = token is not None and own is not None and self._may_be_renamed(own, pending)
        if looked and token is not None and own is not None:
            check_token(token)
            await self.client.hooks.run("before_update", own, self._context("update"))
            basis = self._update_basis(own, actions, upsert=upsert)  # before the read
            found = await self._look_for_pending(own, pending, token)
        hooked = looked
        while True:
            if found is None:
                sent: list[_WritePlan] = []
                try:
                    loaded = await self._update_once(
                        target, actions, condition, upsert, token, sent, puts, view=view, basis=basis, hooked=hooked
                    )
                except Exception as error:
                    found = self._found_by(error, own, sent, view)
                    if found is None:
                        if sent and token is None:  # else the transaction did
                            self._keep_pending(state, sent[-1], error)
                        raise
                    basis = sent[-1].basis if sent else basis
                    hooked = True
                except BaseException as error:
                    if sent and token is None:
                        self._keep_pending(state, sent[-1], error)
                    raise
                else:
                    if state is not None and token is None:
                        self._answered(state, sent[-1])
                    return loaded if own is None else own
            assert own is not None
            assert state is not None
            (earlier, item), found = found, None
            basis = basis or self._update_basis(own, actions, upsert=upsert)
            if (
                same := self._first_attempt(unsettled, earlier, basis, (tuple(actions), condition, upsert), token)
            ) is not None:
                self._emit_settled("update")
                answers = self._basis_of_same(basis, earlier)
                if same is not earlier and earlier.basis is not None:
                    answers.settled = (earlier.basis,)  # which holds another update than this one
                self._take(own, answers, item, applied=False)
                await self._end_same(own, state, same, puts)
                return own
            view = self._view(own, earlier, item, "update", view)
            basis = basis.on(self._bases(view.found))

    def _first_attempt(
        self,
        pending: list[_WritePlan],
        found: _WritePlan,
        basis: _Basis,
        call: tuple[tuple[UpdateAction, ...], Condition | None, bool],
        token: str | None,
    ) -> _WritePlan | None:
        """The same update as this ``call``, which was cut before, when it is ``found`` stored or what that was made on.

        One that was ``pending`` at the call, though another task's read or answer ended it since, and that no other
        call was told of. Two tokens name two updates; one that is made again with a ``token`` for the first time, or
        without the one that it had, is the same.

        Not one before a write that was called between it and this call (of ``basis``), nor before a put: this call
        may be meant to change what that one stored.
        """
        chain = found.basis.chain() if found.basis is not None else []
        for one in pending:
            stored = one is found
            if not stored and one.basis is not None and any(one.basis is known for known in chain):
                since = itertools.takewhile(lambda known, first=one.basis: known is not first, chain)
                stored = all(known.stores is not None and not one.basis.at < known.at < basis.at for known in since)
            waits = stored and one.mode == "update" and not one.told and (token is None or one.token in (None, token))
            if waits and one.call is not None and self._same_update(one.call, call):
                return one
        return None

    def _basis_of_same(self, basis: _Basis, earlier: _WritePlan) -> _Basis:
        """``basis`` of a write that finds the ``earlier`` one stored, which was the same: it answers for that.

        A value that both changed a part of is a change if it was changed since the earlier call. Until then it was the
        item's, or an update of a part of it would have been refused.
        """
        fields, stores = self.schema.fields, basis.stores or {}
        basis, before = copy.copy(basis), earlier.basis
        then = before.values or {} if before is not None else {}
        basis.values = {
            name: value
            for name, value in (basis.values or {}).items()
            if stores.get(fields[name].attribute, True)
            or (name in then and not self.schema.differs(name, value, then[name]))
        }
        if before is not None:
            basis.settled = before.settled  # it was made on their items, which the instance never took
            if before.reads is basis.reads:
                basis.checked, basis.exact, basis.left = before.checked, before.exact, before.left
        return basis

    async def _update_once(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        actions: Sequence[UpdateAction],
        condition: Condition | None,
        upsert: bool,
        token: str | None,
        sent: list[_WritePlan],
        puts: int,
        *,
        view: _View | None,
        basis: _Basis | None,
        hooked: bool,
    ) -> M:
        """One attempt of :meth:`_update`, whose plans are added to ``sent``: the item that it left."""
        own = target if isinstance(target, self.model_class) else None
        if token is not None:
            return await self._update_with_token(
                target, actions, condition, upsert, token, sent, view=view, basis=basis, hooked=hooked
            )
        write = await self._plan_update(
            target, actions, condition, upsert, standalone=True, hooked=hooked, view=view, basis=basis
        )
        write.puts = puts
        sent.append(write)

        async def replan() -> _WritePlan:
            return await self._plan_update(
                target, actions, condition, upsert, standalone=True, fresh=True, view=view, basis=write.basis
            )

        # Another writer changed the unique values since the instance was loaded, created the item
        # since the upsert read it, or changed fields derived attributes are rendered from: the
        # update is planned again from the item as stored now. Not upserts of stale instances,
        # whose error says to refresh the instance: planned again after another writer deleted the
        # item, one would create it without the unique values that the instance had and the
        # actions do not set. Nor an update that finds its instance's own earlier update stored.
        last, attributes = await self._execute_replanning(
            sent,
            replan,
            refuse=lambda write: upsert and write.stale,
            settled=lambda item: self._found_in(sent[-1].known or (), item, view) is not None,
        )
        if attributes is None:  # executed as a transaction (unique attributes), which was applied
            attributes = await self._finish_transaction(last, own)
        if own is not None:
            return own
        assert attributes is not None
        loaded = self._load_written(attributes, "update", applied=bool(actions))
        if last.unread is not None or last.gone:  # evaluated on the item that the plan read
            self._fall_behind(loaded)
        return loaded

    async def _finish_transaction(self, write: _WritePlan, own: M | None) -> dict[str, Any] | None:
        """Ends an update that was applied as a transaction, which returns no item: the item it left.

        The update was applied, so a read back that fails does not fail it: the update evaluated on
        the item the plan read stands in (also when another writer deleted the item since, or the
        read is cancelled, which is raised after).
        """
        state = self.schema.state(own) if own is not None else None
        if own is not None and write.expected is not None and not (state is not None and state.behind):
            # Its version was checked: evaluated locally, as in client.transaction().
            await write.finalize(None)
            return None
        cancelled: asyncio.CancelledError | None = None
        attributes = None
        try:
            with renewed_deadline():  # the update may have been cut at a dynamoxy.deadline()
                attributes = await self._get_raw(write.key)
            write.gone = attributes is None
        except asyncio.CancelledError as error:
            cancelled = error
        except Exception as error:  # noqa: BLE001 - the transaction was applied
            write.unread = error
        if attributes is None and write.evaluated is not None:
            attributes = write.evaluated()
        if cancelled is not None:
            if attributes is not None and own is not None:
                await write.apply(attributes)  # no read: it returns at once
                write.applied = True
                if self.schema.version_field is not None:  # with it, a save() would undo what others wrote since
                    self._fall_behind(own)
            raise cancelled
        if attributes is None:
            raise ItemNotFoundError(
                f"{self.model_class.__name__} does not exist (see .key)", model=self.model_class, key=write.key
            )
        await write.apply(attributes)
        write.applied = True
        if own is not None and (write.unread is not None or write.gone):
            self._fall_behind(own)
        if write.after is not None:
            await write.after()
        return attributes

    async def _with_token(
        self,
        token: str,
        add: Callable[[Any], object],
        sent: list[_WritePlan],
        *,
        view: _View | None,
        basis: _Basis | None = None,
        hooked: bool = False,
    ) -> None:
        """Commits one write as a transaction with the idempotency ``token`` (ADR 0046).

        A cancellation that DynamoDB explains by the write's own condition raises that specific
        error (``VersionConflictError``, ``ItemNotFoundError``, ...), as the write alone would.

        DynamoDB may answer a repeat of a request that it applied before the write whose item the ``view`` is. That one
        is still stored then, and stays pending: the same call as it, made again, is that write, not another. So it
        does when the answer or the item does not come back.
        """
        from dynamoxy.transactions import Transaction, check_token

        transaction = Transaction(self.client, token=check_token(token))
        transaction._repositories[self.model_class] = self
        transaction._hooked, transaction._view, transaction._basis = hooked, view, basis
        transaction._alone, transaction._sent = True, sent
        add(transaction)
        try:
            await transaction.commit()
        except TransactionCanceledError as error:
            if error.errors:  # the first one, as the write alone raises it
                raise error.errors[0] from error
            raise
        finally:
            transaction._sent = None
        write = sent[-1]
        state = self.schema.state(write.owner) if write.owner is not None else None
        if view is not None and state is not None:
            _drop_pending(state, [one for one in view.found if one.write_id != write.shown])

    async def _update_with_token(
        self,
        target: M | KeyValue[M] | tuple[KeyValue[M], ...] | Mapping[str, Any],
        actions: Sequence[UpdateAction],
        condition: Condition | None,
        upsert: bool,
        token: str,
        sent: list[_WritePlan],
        *,
        view: _View | None = None,
        basis: _Basis | None = None,
        hooked: bool = False,
    ) -> M:
        """:meth:`update` with an idempotency ``token``: a transaction of one update (ADR 0046)."""
        model = self.model_class
        await self._with_token(
            token,
            lambda tx: tx.update(target, *actions, condition=condition, upsert=upsert, model=model),
            sent,
            view=view,
            basis=basis,
            hooked=hooked,
        )
        if isinstance(target, model):
            return target
        key = self._write_key(target)
        try:
            with renewed_deadline():  # the update may have been cut at a dynamoxy.deadline()
                item = await self._get_raw(key, consistent=True)
        except DynamoxyError as error:
            raise self._applied_unread(error) from error
        if item is None:  # deleted by another writer since
            raise ItemNotFoundError(f"{model.__name__} does not exist (see .key)", model=model, key=key)
        return self._load_written(item, "update")

    def _applied_unread(self, error: Exception) -> Exception:
        """The error of an update with a token that was applied, whose item cannot be read back.

        The read's own ``error`` would say that nothing was applied, and may be retryable.
        """
        again = "the same update with the same token returns the item" if self.schema.write_ids else "read the item"
        return self.client._outcome_unknown(
            f"the update of {self.model_class.__name__} was applied, but reading the item back failed: {error}; "
            f"{again}",
            table=self.table_name,
        )

    async def _plan_delete(
        self,
        target: Any,
        condition: Condition | None,
        *,
        fresh: bool = False,
        standalone: bool = False,
        hooked: bool = False,
        found: Any = MISSING,
        view: _View | None = None,
        left: _Left | None = None,
    ) -> _WritePlan:
        """Plans a delete; a ``fresh`` plan is made again, from the item as stored now (its hooks ran already).

        Models with unique attributes delete the guards of the stored item: the item the instance
        was loaded with, or the one a read finds. When none is stored, a ``standalone`` delete
        (not part of a transaction) has no operations, unless a condition applies (the caller's,
        or the version): then it deletes the key on condition that still no item is stored, so
        the condition holds or fails for the missing item as it does for other models. In a
        transaction it always does: the transaction must not commit when another writer stored
        the item after the read, as the delete would have deleted it then. ``found``: what the
        caller read already (``None``: no item), which spares the read of a target that was not loaded. ``view``: the
        item of an earlier write of the instance, which it deletes. ``left``: :meth:`_leaves` as the delete was called.
        """
        schema = self.schema
        instance = self._own(target)
        source = instance if view is None else view.instance
        key = self._write_key(target)
        hooks = self.client.hooks
        if not fresh and not hooked and instance is not None and hooks.has("before_delete", type(instance)):
            await self._run_before_delete(instance, "delete", left)
        parts: list[Condition] = []
        expected: Any = None
        if instance is not None and schema.version_field is not None:
            expected = schema.adapter.get(source, schema.version_field.name)
            if expected is not None:
                parts.append(schema._path(schema.version_field.attribute) == expected)
            elif (same_version := self._no_version_yet(source)) is not None:
                parts.append(same_version)
        checked = bool(parts)
        user_condition = schema.check_expression(condition)
        if user_condition is not None:
            parts.append(user_condition)
        old: dict[str, Any] | None = None
        stale = absent = False
        guarded: dict[str, Any] | None = None
        only_guards = not parts  # no version, nor the caller's condition
        if schema.unique_fields:
            loaded = self._stored(source) if source is not None and not fresh else None
            old = loaded
            if old is None:
                old = await self._get_raw(key) if found is MISSING else found
            stale = loaded is not None and not parts  # guards of the values as loaded, and nothing else

            if old is not None:
                parts.extend(self._guard_conditions(old, schema.unique_fields))
                guarded = self._guarded(old, schema.unique_fields)
            elif parts or not standalone:
                # An item stored after the read has guards that this plan does not delete.
                assert schema.partition_key is not None
                parts.append(schema._path(schema.partition_key.attribute).not_exists())
                absent = True
        plan = _Plan()
        if old is not None or absent or not schema.unique_fields:  # else nothing is stored, nor checked
            builder = ExpressionBuilder()
            plan.add(
                {
                    "kind": "delete",
                    "table_name": self.table_name,
                    "key": key,
                    "condition_expression": builder.condition(and_(*parts)) if parts else None,
                    "return_values_on_condition_check_failure": "ALL_OLD",
                    **builder.arguments(),
                },
                ("item", "delete"),
            )
        if old is not None:
            self._plan_guards(plan, old, None, key, schema.unique_fields)

        held = schema.state(instance) if instance is not None else None
        puts = held.puts if held is not None else 0
        known = list(held.pending or ()) if held is not None else []

        async def apply(write: _WritePlan, _: dict[str, Any] | None, read: bool) -> None:
            if instance is not None:
                state = schema.state(instance)
                if state is not None:
                    write.note()
                    schema.end(instance, state, write.left)
                    state.caught_up()
                    state.repository = self  # stays bound

        async def after() -> None:
            if instance is not None and hooks.has("after_delete", type(instance)):
                await self._run_after("after_delete", instance, "delete")

        write = _WritePlan(
            self, plan, "delete", key, expected, apply, after, old=old, stale=stale, absent=absent, guarded=guarded
        )
        write.owner, write.puts, write.known = instance, puts, known
        write.left = left
        if checked:
            write.checked = True
        write.found = view.found if view is not None else ()
        write.checks_absence_only = absent and len(parts) == 1
        # Its conditions require only that the item holds the unique values it read: when another
        # writer deleted the item first, the delete planned again would succeed too, so an item
        # that is gone settles an unknown outcome. A version or the caller's condition cannot be
        # told from the item that is gone: it stays unknown (ADR 0036).
        write.settles_when_gone = old is not None and only_guards and len(plan.operations) > 1
        write.unconditional = only_guards
        return write

    def _leaves(self, target: Any) -> _Left | None:
        """What an instance holds as a delete of it is called: its answer ends that (:meth:`ModelSchema.end`)."""
        instance = self._own(target)
        state = self.schema.state(instance) if instance is not None else None
        return self.schema.leaves(instance, state) if state is not None else None

    async def _run_before_delete(self, instance: M, operation: str, left: _Left | None) -> None:
        """Runs the ``before_delete`` hooks. What they assign ends with the delete, too: it is added to ``left``."""
        before = dict(instance.__dict__)
        try:
            await self.client.hooks.run("before_delete", instance, self._context(operation))
        finally:
            if left is not None:
                now = instance.__dict__
                left[1].update((name, value) for name, value in now.items() if value is not before.get(name))

    async def delete(
        self,
        target: M | Mapping[str, Any] | Any,
        /,
        *,
        condition: Condition[M] | None = None,
        token: str | None = None,
    ) -> M | None:
        """Deletes an item and returns it (``None`` when nothing was stored under the key).

        ``target`` is an instance (its version is checked for versioned models) or a key: a value
        of the key field (``User.user_id.eq("u1")``), a tuple of them for keys of several fields, a
        stored key, or plain key values, which type checkers do not check. As in DynamoDB, ``condition`` also
        applies when nothing is stored: ``User.name == "Ada"`` fails then, and
        ``User.name.not_exists()`` holds.

        ``token`` is an idempotency key of the application's (see :meth:`update`): the delete runs
        as a transaction with that ``ClientRequestToken``, so that the same delete with the same
        token again within 10 minutes succeeds rather than fail its condition on the missing item.
        A transaction returns no item: the delete returns ``None`` then (ADR 0046). A repeat that has
        become another request (a unique model's: its guard items are gone too) succeeds when the item
        is gone and there is no ``condition`` or version; with one,
        :class:`IdempotentParameterMismatchError` says that nothing tells whether this delete was
        applied or refused and another writer deleted the item (ADR 0056).

        Raises:
            VersionConflictError: The instance's version is stale.
            ConditionalCheckFailedError: ``condition`` did not hold.
            ValueError: The instance was loaded and its key changed since.
            ValueError: ``token`` is empty or longer than 36 characters.
        """
        return await self._delete(target, condition, token)

    async def _delete(
        self, target: Any, condition: Condition | None, token: str | None = None, *, planned: _WritePlan | None = None
    ) -> M | None:
        """:meth:`delete`. One that finds an earlier put or update of its instance stored deletes the item it left.

        ``planned``: the first plan, of :class:`~dynamoxy._deleting.DeleteMany`, which runs the hooks and
        settles an earlier delete itself: what is raised is then the delete's own error, and nothing is returned.
        """
        many = planned is not None
        from dynamoxy.transactions import check_token

        own = target if isinstance(target, self.model_class) else None
        state = self.schema.state(own) if own is not None else None
        left = planned.left if planned is not None else self.schema.leaves(own, state) if state is not None else None
        pending = list(state.pending or ()) if state is not None else []
        puts = state.puts if state is not None else 0
        view: _View | None = None
        found: tuple[_WritePlan, dict[str, Any]] | None = None
        hooked = token is not None and own is not None and self._may_be_renamed(own, pending)
        if hooked and token is not None and own is not None:
            check_token(token)
            await self._run_before_delete(own, "delete", left)
            found = await self._look_for_pending(own, pending, token)
        while True:
            if found is not None:
                assert own is not None
                view, found, hooked = self._view(own, *found, "delete", view), None, True
                planned = (
                    await self._plan_delete(target, condition, standalone=True, view=view, hooked=True, left=left)
                    if many
                    else None
                )
            sent: list[_WritePlan] = []
            try:
                if token is not None:
                    await self._with_token(
                        token,
                        lambda tx: tx._delete(self, target, condition, left),
                        sent,
                        view=view,
                        hooked=hooked,
                    )
                    return None
                deleted = await self._delete_once(target, condition, sent, planned, view=view, hooked=hooked, left=left)
            except Exception as error:
                found = self._found_by(error, own, sent, view)
                if found is not None:
                    # An earlier put or update of the instance, cut after it was sent, was applied
                    # (ADR 0046): the delete is made again on the item it left.
                    continue
                earlier = next(
                    (w for w in reversed((state.pending if state else None) or ()) if w.mode == "delete"), None
                )
                # A condition that failed on no item (not a transaction cancelled for another reason).
                gone = isinstance(error, ConditionalCheckFailedError) and error.item is None
                if not gone or earlier is None or state is None or many or (sent and sent[-1].written):
                    if sent and token is None:
                        self._keep_pending(state, sent[-1], error, kept=True)
                    raise
                # The instance's earlier delete, cut after it was sent, was applied (ADR 0044): the
                # item is gone, which is what this delete is for.
                stored = state.stored
                _end_pending(state, list(state.pending or ()), deleted=True)
                self._emit_settled("delete")
                earlier.puts, earlier.left = puts, left
                await earlier.finalize(None)
                return self._load_written(stored, "delete") if stored is not None and token is None else None
            except BaseException as error:
                if sent and token is None:
                    self._keep_pending(state, sent[-1], error, kept=True)
                raise
            else:
                if state is not None:
                    self._answered(state, sent[-1])
                return self._load_written(deleted, "delete") if deleted is not None and not many else None

    async def _delete_once(
        self,
        target: Any,
        condition: Condition | None,
        sent: list[_WritePlan],
        planned: _WritePlan | None,
        *,
        view: _View | None,
        hooked: bool,
        left: _Left | None,
    ) -> dict[str, Any] | None:
        """One attempt of :meth:`_delete` without a token, whose plans are added to ``sent``: the item deleted."""
        state = self.schema.state(target) if isinstance(target, self.model_class) else None
        earlier = any(write.mode == "delete" for write in (state.pending if state is not None else None) or ())
        alone = planned is None
        if planned is None:
            planned = await self._plan_delete(target, condition, standalone=True, hooked=hooked, view=view, left=left)
        sent.append(planned)
        # Another writer changed or deleted the item since the instance was loaded (or stored one
        # since the read found none): the delete is planned again from the item as stored now.
        # Not when the item is gone and an earlier delete of the instance was cut: that settles it.
        write, deleted = await self._execute_replanning(
            sent,
            lambda: self._plan_delete(target, condition, fresh=True, standalone=True, view=view, left=left),
            settled=lambda item: (
                (item is None and earlier) or self._found_in(sent[-1].known or (), item, view) is not None
            ),
            hooks=alone,
        )
        if deleted is None and len(write.plan.operations) > 1:  # transactions return no item
            return write.old
        return deleted

    async def _execute_replanning(
        self,
        sent: list[_WritePlan],
        replan: Callable[[], Awaitable[_WritePlan]],
        refuse: Callable[[_WritePlan], bool] | None = None,
        settled: Callable[[dict[str, Any] | None], bool] | None = None,
        *,
        hooks: bool = True,
    ) -> tuple[_WritePlan, dict[str, Any] | None]:
        """Executes the write of ``sent``, planned again from the item as stored now while it is outdated.

        Each new plan is added to ``sent``: the last one tells what became of the write when its call raises.

        A plan whose own conditions (the unique values or derived attributes it read) fail
        because other writers changed the item meanwhile is planned again, up to
        ``_REPLANS`` times, after a short random delay from the second time on, so that
        concurrent writers of one item (counters of a model with a key template) each get
        through. The last failure says that other writers kept changing the item.
        """
        for replans in itertools.count():
            write = sent[-1]
            try:
                write.puts = sent[0].puts  # planned again, it is the same call
                return write, await write.execute(hooks=hooks)
            except ConditionalCheckFailedError as error:
                if (
                    write.applied
                    or type(error) is not ConditionalCheckFailedError
                    or not write.outdated(error.item)
                    or (refuse is not None and refuse(write))
                    or (settled is not None and settled(error.item))
                    or replans >= _REPLANS
                ):
                    raise
            if replans:
                await asyncio.sleep(random.uniform(0, min(_REPLAN_MAX_DELAY, _REPLAN_BASE_DELAY * 2**replans)))  # noqa: S311
            sent.append(await replan())
        raise AssertionError("unreachable")

    def _conflict(self, write: _WritePlan, error: DynamoxyError, stored: dict[str, Any] | None) -> DynamoxyError:
        """The specific error for a failed condition of a planned write."""
        specific = self._specific_conflict(write, error, stored)
        if specific is not None:
            return specific
        if type(error) is ConditionalCheckFailedError and write.outdated(stored):
            # The plan's own conditions failed: other writers changed the item (explained).
            explained = self.explain_failure(("item", write.mode), stored, write, error)
            if explained is not None:
                return explained
        if isinstance(error, ConditionalCheckFailedError):
            error.key = write.key
        return error

    def _specific_conflict(
        self, write: _WritePlan, error: DynamoxyError, stored: dict[str, Any] | None
    ) -> DynamoxyError | None:
        """:meth:`_conflict` when the stored item explains the failure, else ``None``."""
        name = self.model_class.__name__
        key, expected, mode = write.key, write.expected, write.mode
        version = self.schema.version_field
        stored_version = stored.get(version.attribute) if stored is not None and version is not None else None
        if mode == "create" and stored is not None:
            return ItemAlreadyExistsError(
                f"{name} already exists (see .key)", model=self.model_class, key=key, item=stored, cause=error
            )
        if mode == "update" and stored is None and not write.upsert:
            return ItemNotFoundError(f"{name} does not exist (see .key)", model=self.model_class, key=key, cause=error)
        if write.needs_item and stored is None:
            return self._item_gone(key, error)
        if (
            version is not None
            and (mode in ("save", "update", "delete"))
            and (expected or write.checked or mode == "save")
        ):
            if stored is None and (expected or write.checked or write.loaded):
                return self._version_conflict(key, expected, None, error)
            if stored is not None and stored_version != (expected or None):
                return self._version_conflict(key, expected, stored, error)
        return None

    def _item_gone(self, key: dict[str, Any], cause: DynamoxyError | None) -> ConditionalCheckFailedError:
        """The error of an upsert of a loaded instance whose item is gone, with unique values it does not set."""
        return condition_failed(
            f"{self.model_class.__name__}: the item was deleted since the instance was loaded, and this upsert "
            "would create it without the unique values that it does not set: create() the instance instead",
            None,
            key,
            cause,
        )

    def _version_conflict(
        self, key: dict[str, Any], expected: Any, stored: dict[str, Any] | None, cause: DynamoxyError | None = None
    ) -> VersionConflictError:
        """The error of a write of an instance whose item (``stored`` now) changed or is gone since it was loaded."""
        name = self.model_class.__name__
        wanted = f"version {expected}" if expected else "no version"
        if stored is None:
            message = f"{name} was deleted after it was loaded ({wanted}; see .key)"
        else:
            version = self.schema.version_field
            held = stored.get(version.attribute) if version is not None else None
            message = f"{name} changed since it was loaded: stored version {held}, expected {wanted} (see .key)"
        return VersionConflictError(
            message, model=self.model_class, key=key, expected_version=expected, item=stored, cause=cause
        )

    def _cancellation(self, write: _WritePlan, error: TransactionCanceledError) -> DynamoxyError:
        """The specific error for a canceled transaction of one planned write (an item and its guards)."""
        for reason in cancellation_reasons(error):
            if reason.code == "ValidationError":
                # The item (with its local index entries) is over DynamoDB's 400 KB limit.
                too_large = item_too_large(reason.message, f"{write.mode} {self.model_class.__name__}", error)
                if too_large is not None:
                    return too_large
            if reason.code != "ConditionalCheckFailed" or reason.index >= len(write.plan.explain):
                continue
            explain = write.plan.explain[reason.index]
            specific = self.explain_failure(explain, reason.item, write, error)
            if specific is not None:
                return specific
        return error

    def explain_failure(
        self, explain: Any, item: dict[str, Any] | None, write: _WritePlan, cause: DynamoxyError
    ) -> DynamoxyError | None:
        """The specific error for one failed operation of a plan (``None`` when unknown)."""
        if explain is None:
            return None
        if explain[0] == "guard":
            _, spec, value = explain
            decoded = spec.codec.decode(value)
            return UniqueConstraintError(
                f"{self.model_class.__name__}.{spec.name}: the value is already used by another item (see .value)",
                model=self.model_class,
                field=spec.name,
                value=decoded,
                cause=cause,
            )
        if explain[0] == "owned guard":
            _, spec, value = explain
            owned = UniqueConstraintError(
                f"{self.model_class.__name__}.{spec.name}: the stored value's guard item belongs to another item "
                f"(see .value, and the owner's key in .item['_owner']), so this {write.mode} does not delete it; "
                "the stored data breaks the unique constraint: if the owner holds the same value, change or delete "
                "the owner first (this item's writes are refused until its guard is gone), and if it is gone or "
                "holds another value, repair_unique(skip_duplicates=True) deletes the stale guard",
                model=self.model_class,
                field=spec.name,
                value=spec.codec.decode(value),
                cause=cause,
            )
            owned.item = item
            return owned
        # The stored item explains most failures (create() of an existing key, a version conflict).
        specific = self._specific_conflict(write, cause, item)
        if specific is not None:
            return specific
        message = f"{self.model_class.__name__}: the condition of {write.mode} failed (see .key)"
        if write.stale:
            message += (
                " (the unique values stored may have changed since the instance was loaded: refresh() it and retry)"
            )
        elif write.absent and item is not None:
            message += " (another writer stored the item after it was read: retry)"
        elif write.unique_values_changed(item):
            message += (
                " (another writer changed the item's unique values after it was read: retry)"
                if item is not None
                else " (another writer deleted the item after it was read: retry)"
            )
        elif write.outdated(item):
            message += " (another writer changed the fields derived attributes are rendered from: retry)"
        failed = ConditionalCheckFailedError(message)
        failed.item = item
        failed.key = write.key
        for name in ("code", "operation", "request_id", "status_code", "attempts", "throttles", "requests", "duration"):
            value = getattr(cause, name, None)
            if value is not None:
                setattr(failed, name, value)
        return failed

    # ---- unique guards: verification and repair --------------------------------------------

    def _check_unique_model(self) -> None:
        schema = self.schema
        if not schema.unique_fields:
            raise TypeError(f"{self.model_class.__name__} has no unique attributes")
        partition = schema.partition_key
        if partition is None or partition.codec.key_type() != "S":
            raise TypeError(
                f"{self.model_class.__name__}: unique attributes need a table whose partition key is a string"
            )

    async def verify_unique(self, *, segments: int | None = None) -> UniqueReport:
        """Compares the unique values of the stored items with the guard items, in one scan.

        Guards and items disagree when items were stored before a field became ``unique=True``,
        written by other tools (or ``client.table(...)``, batches of raw items, imports and
        restores), or when the entity type or a unique field's stored name changed. The report
        lists values without a guard (``missing``), guards that the item holding their value
        does not own (``orphaned``), values that several items hold (``duplicates``) and values
        that cannot be unique (``invalid``); :meth:`repair_unique` fixes the first two.

        The scan reads the whole table with strong consistency (projected to the key, type and
        unique attributes, and the guards' owners), ``segments`` of it in parallel, and holds
        what it read in memory. Reports hold values and keys: do not log them.

        Raises:
            TypeError: The model has no unique attributes.
        """
        self._check_unique_model()
        schema = self.schema
        names = [*schema._key_attributes, *(spec.attribute for spec in schema.unique_fields), "_owner", "_attribute"]
        if schema.type_attribute is not None:
            names.append(schema.type_attribute)
        claims = schema.rest_claims()
        if claims is not None:
            names.extend(claims.typed)  # the other models' type attributes tell their items apart
        scan = self.table.scan(consistent=True).project(*dict.fromkeys(names))
        if segments is not None:
            scan = scan.segments(segments)
        return audit(schema, await scan.all())

    async def rewrite(
        self,
        transform: Callable[[M], M | Awaitable[M | None] | None],
        *,
        segments: int | None = None,
        after: str | None = None,
        max_read_units: float | None = None,
        page_size: int = 100,
        consistent: bool = False,
        keep_updated_at: bool = False,
        on_decode_error: Callable[[ItemDecodeError, dict[str, Any]], M | Awaitable[M | None] | None] | None = None,
        on_error: Callable[[Exception, M], object] | None = None,
        on_progress: Callable[[RewriteResult], object] | None = None,
    ) -> RewriteResult:
        """Rewrites the stored items of the model, for backfills and migrations.

        Scans the table and calls ``transform`` with each item: it changes and returns the instance
        to have it written with :meth:`save`, or returns ``None`` to leave the item as it is. That
        ``save()`` writes only the attributes that differ from the stored ones, and nothing (no
        ``after_save`` hooks either) when none do: the item counts as skipped.
        Every item is handled at least once: a run that continues from a cursor, and a write that met
        another writer's, give an item to ``transform`` again, so ``transform`` must recognise an
        item that needs nothing any more, and what it does to other items must bear being repeated.

        ``transform`` changes the instance and returns it, and must not write that same item in
        another way (``save()`` of the instance, an update by key, a transaction, a
        batch): its own write can look like another writer's, and it is then given the item again.
        One that has to write the item itself returns ``None``.

        Example::

            def upgrade(user: User) -> User | None:
                if user.plan is not None:
                    return None  # done already
                user.plan = "free"
                return user


            result = await users.rewrite(upgrade, segments=4, max_read_units=200, on_progress=store_cursor)

        An item is written only while it is the one that was read: its version, if it has one, the write id
        and the attributes are compared (up to 100, those that change first). An attribute that another writer
        added since, which no field declares, stays. An item that changed is read again and given to
        ``transform`` again, up to 8 times, and one that was deleted stays deleted.

        Args:
            transform: Sync or async. Return the instance given (or a ``copy.replace()`` of it).
            segments: How many segments of the table to read and write at once, 1 to 256 (1 by
                default; with ``after``, the cursor's). Each writes one item at a time.
            after: Continue from the ``cursor`` of an earlier run's :class:`RewriteResult`.
            max_read_units: The read capacity units per second the scan may consume, over all
                segments: no second takes more, except for the rest of one page (at most 1 MB, 128
                units; twice that with ``consistent``). A low limit lets fewer segments read at
                once. Items read again after a conflict, and writes, are not counted.
            page_size: Items read per request: also how many per segment may be handled again
                after a crash.
            consistent: Scan with strong consistency (twice the read units). Writes are safe without
                it; it includes items written right before the scan reached them.
            keep_updated_at: Leave ``updated_at()`` as it is stored, or as ``transform`` sets it, rather than
                set it to now. An item without one gets one.
            on_decode_error: Given each item that does not decode, with its error (see
                :meth:`dynamoxy.query.Query.on_decode_error`). It may return the item converted,
                ``repository.from_item(converted)``, which is written in place of the stored one
                (``transform`` is not called for it), or ``None``: the item counts as failed.
                Without it, such an item ends the rewrite. Convert only what you recognise: a model
                without an ``entity`` in a shared table is also given items of entity types that no
                model imported in this process declares, and a converted one is stored as this model.
                What it raises (``from_item()`` too, for an item that still does not decode) ends the
                rewrite, also with ``on_error``: return ``None`` for an item it cannot convert.
            on_error: Given what ``transform``, a hook or the write of an item raised
                (``ValidationError``, ``UniqueConstraintError``, a ``VersionConflictError`` of an
                item that kept changing, ...) and the instance: the item counts as failed and the
                rewrite goes on. An item that was written before its ``after_save`` hook raised
                counts as written. Without it, such an error ends the rewrite. Failures that are not
                the item's (throttling, the network, credentials, an unknown outcome) always do.
            on_progress: Called (sync or async) after each page that was handled, one call at a time: store
                ``.cursor`` to be able to continue after a crash. A page may hold no item of the model
                (guard items of ``unique`` fields, other models' items).

        Returns:
            The counts of this run; ``cursor`` is ``None``: the whole table was handled.

        Raises:
            InvalidCursorError: ``after`` is not a cursor of a rewrite of this model and table, or
                ``segments`` is not its number, before any request.
            ValueError: An argument is out of range, or ``max_read_units`` is given to a client with
                ``consumed_capacity="NONE"``.
            TypeError: ``transform`` or ``on_decode_error`` returned something other than the item's
                instance or ``None``.
            Exception: What ended the rewrite. Continue from the last ``on_progress`` cursor.
        """
        places = self._rewrite_places(after, segments)
        if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1:
            raise ValueError(f"page_size must be a positive int, got {page_size!r}")
        if max_read_units is not None:
            if not max_read_units > 0:
                raise ValueError(f"max_read_units must be above 0, got {max_read_units!r}")
            if self.client.consumed_capacity == "NONE":
                raise ValueError("max_read_units needs a client that asks for consumed capacity (not 'NONE')")
        return await Rewrite(
            self,
            transform,
            places=places,
            max_read_units=max_read_units,
            page_size=page_size,
            consistent=consistent,
            keep_updated_at=keep_updated_at,
            on_decode_error=on_decode_error,
            on_error=on_error,
            on_progress=on_progress,
        ).run()

    def _rewrite_places(self, after: str | None, segments: int | None) -> list[Place]:
        """Where each segment of a :meth:`rewrite` starts."""
        if segments is not None and (
            isinstance(segments, bool) or not isinstance(segments, int) or not 1 <= segments <= MAX_SEGMENTS
        ):
            raise ValueError(f"segments must be an int from 1 to {MAX_SEGMENTS}, got {segments!r}")
        if after is None:
            return [False] * (segments or 1)
        places = decode_rewrite_cursor(after, self.table_name, self.model_class.__name__)
        if segments is not None and segments != len(places):
            raise cursor_error(
                f"it continues a rewrite of {len(places)} segments, not {segments}: leave out segments= to continue it"
            )
        return places

    async def repair_unique(
        self,
        report: UniqueReport | None = None,
        *,
        dry_run: bool = False,
        skip_duplicates: bool = False,
        segments: int | None = None,
    ) -> UniqueRepair:
        """Creates missing guard items and fixes orphaned ones (``report``, or a new :meth:`verify_unique`).

        Each fix is a small transaction that holds only while the data is as the scan saw it: a
        guard is created only if it is still missing (``attribute_not_exists``) and the item
        still holds the value, so a repair cannot take a value a live writer just took; an
        orphaned guard is deleted (or given to the one item that holds its value) only while its
        owner and the owner's value are unchanged. Fixes whose conditions fail are ``skipped``:
        verify again. Repairs are idempotent. Values that several items hold cannot be repaired:
        change the data so that one item holds each. While their guard names an owner that is gone
        or holds another value, the writes of all of them are refused: ``skip_duplicates=True``
        deletes that guard first. Up to 16 fixes run at once, never two that
        touch one item (DynamoDB would cancel one with ``TransactionConflict``).

        Args:
            report: A report of :meth:`verify_unique` (scans again when ``None``).
            dry_run: List the fixes without writing anything.
            skip_duplicates: Repair the rest when values are held by several items, orphaned guards of
                those values included.
            segments: Parallel segments of the scan, when ``report`` is ``None``.

        Raises:
            TypeError: The model has no unique attributes.
            ValueError: ``report`` is of another model, or values are held by several items
                (and neither ``skip_duplicates`` nor ``dry_run`` is set); nothing is written.
            DynamoxyError: A fix failed for another reason than its conditions (throttling after
                the retries, a transport error, ...), raised as it is. Fixes that ran before or
                alongside it are applied, no other fix starts: repair again, which redoes nothing.
        """
        self._check_unique_model()
        name = self.model_class.__name__
        if report is None:
            report = await self.verify_unique(segments=segments)
        elif report.model is not self.model_class:
            raise ValueError(f"the report is of {report.model.__name__}, not {name}")
        if report.duplicates and not (skip_duplicates or dry_run):
            raise ValueError(
                f"{name}: {len(report.duplicates)} unique values are held by several items (see .duplicates of "
                "verify_unique()): change the data so that one item holds each value, or pass skip_duplicates=True "
                "to repair the rest, and to delete the stale guards that refuse such a change; nothing was written"
            )
        fixes: list[MissingGuard | OrphanedGuard] = [*report.missing, *report.orphaned]
        # A fix that did not run (cancelled, or after a failure) was not applied.
        applied: list[bool] = [dry_run] * len(fixes)
        if not dry_run:
            limit = asyncio.Semaphore(16)
            errors: list[Exception] = []
            # DynamoDB cancels one of two concurrent transactions that touch one item
            # (TransactionConflict): fixes that share an item (one with several unique values, a
            # holder or owner of several guards) run one after another, taking the locks of their
            # items in one order.
            locks: dict[str, asyncio.Lock] = {}

            async def run(index: int, fix: MissingGuard | OrphanedGuard) -> None:
                names = sorted({_lock_name(key) for key in self._unique_fix_keys(fix)})
                async with contextlib.AsyncExitStack() as held:
                    for name in names:
                        await held.enter_async_context(locks.setdefault(name, asyncio.Lock()))
                    async with limit:
                        if errors:  # after a failure, no new fix starts
                            return
                        try:
                            applied[index] = await self._apply_unique_fix(fix)
                        except Exception as error:  # noqa: BLE001 - raised below, as it is (not as a group)
                            errors.append(error)

            async with asyncio.TaskGroup() as group:
                for index, fix in enumerate(fixes):
                    group.create_task(run(index, fix))
            if errors:
                raise errors[0]
        done = [fix for fix, ok in zip(fixes, applied, strict=True) if ok]
        return UniqueRepair(
            report=report,
            dry_run=dry_run,
            created=tuple(fix for fix in done if isinstance(fix, MissingGuard)),
            deleted=tuple(fix for fix in done if isinstance(fix, OrphanedGuard) and fix.holder is None),
            reassigned=tuple(fix for fix in done if isinstance(fix, OrphanedGuard) and fix.holder is not None),
            skipped=tuple(fix for fix, ok in zip(fixes, applied, strict=True) if not ok),
            duplicates=report.duplicates,
        )

    def _holds_no_item(self, key: Mapping[str, Any]) -> Condition | None:
        """The condition that ``key`` holds no item of this model: none is stored, or another model's.

        ``None`` where no item with the key can be this model's (another model's sort key prefix
        claims it).
        """
        schema = self.schema
        assert schema.partition_key is not None
        condition: Condition = F(schema.partition_key.attribute).not_exists()
        if schema.type_attribute is not None and schema.entity is not None:
            return condition | ~(F(schema.type_attribute) == schema.entity)
        other = schema.other_entity(key)
        if other is not None and other[0] is not None:
            return None  # a key that only lacks this model's prefix may be of an item not migrated to it
        claims = schema.rest_claims()
        for attribute, entities in claims.typed.items() if claims is not None else ():
            names = sorted(entities)
            for start in range(0, len(names), 100):  # IN takes at most 100 values
                condition = condition | F(attribute).is_in(names[start : start + 100])
        return condition

    def _holds(self, attribute: str, value: Any) -> Condition:
        """The condition that an item of this model holds ``value`` (as stored) in ``attribute``."""
        schema = self.schema
        path = F(attribute)
        condition = path == value if value is not None else path.not_exists() | path.is_type("NULL")
        if schema.type_attribute is not None and schema.entity is not None:
            condition = condition & (F(schema.type_attribute) == schema.entity)
        return condition

    def _operation(self, kind: str, condition: Condition, **fields: Any) -> dict[str, Any]:
        builder = ExpressionBuilder()
        return {
            "kind": kind,
            "table_name": self.table_name,
            **fields,
            "condition_expression": builder.condition(condition),
            **builder.arguments(),
        }

    def _unique_fix_keys(self, fix: MissingGuard | OrphanedGuard) -> list[dict[str, Any]]:
        """The keys of the items the transaction of a fix touches."""
        if isinstance(fix, MissingGuard):
            return [guard_key(self.schema, self.schema.fields[fix.field], fix.stored), fix.key]
        return [key for key in (fix.key, fix.holder, fix.owner) if key is not None]

    async def _apply_unique_fix(self, fix: MissingGuard | OrphanedGuard) -> bool:
        """Applies one fix of :meth:`repair_unique`; ``False`` when the data changed since the scan."""
        schema = self.schema
        assert schema.partition_key is not None
        partition = schema.partition_key.attribute
        if isinstance(fix, MissingGuard):
            spec = schema.fields[fix.field]
            operations = [
                self._operation("put", F(partition).not_exists(), item=guard_item(schema, spec, fix.stored, fix.key)),
                self._operation("condition_check", self._holds(spec.attribute, fix.stored), key=fix.key),
            ]
        else:
            if fix.owner is not None:
                unchanged = F(partition).exists() & and_(*(F("_owner", a) == v for a, v in fix.owner.items()))
            else:  # a guard with no complete owner key, which a guard dynamoxy writes always has
                types = key_types(schema)
                incomplete = [~F("_owner", a).is_type(kind) for a, kind in types.items()]
                incomplete += [F("_owner", a).size() == 0 for a, kind in types.items() if kind != "N"]
                unchanged = F(partition).exists() & or_(*incomplete, F("_owner").size() != len(types))
            if fix.holder is None:
                operations = [self._operation("delete", unchanged, key=fix.key)]
            else:
                assert fix.field is not None
                spec = schema.fields[fix.field]
                operations = [
                    self._operation("put", unchanged, item=guard_item(schema, spec, fix.stored, fix.holder)),
                    self._operation("condition_check", self._holds(spec.attribute, fix.stored), key=fix.holder),
                ]
            if fix.owner is not None and fix.reason != "not unique":
                owner = (
                    self._holds(fix.attribute, fix.owner_value) if fix.owner_found else self._holds_no_item(fix.owner)
                )
                if owner is not None:
                    operations.append(self._operation("condition_check", owner, key=fix.owner))
        try:
            await self.client.call(
                "transact_write_items",
                "TransactWriteItems",
                table=self.table_name,
                model=self.model_class,
                transact_items=operations,
            )
        except TransactionCanceledError as error:
            codes = {reason.code for reason in cancellation_reasons(error)}
            if "ConditionalCheckFailed" in codes and codes <= {"ConditionalCheckFailed", "None"}:
                return False
            raise
        except WriteOutcomeUnknownError as error:
            await self._settle_unique_fix(fix, error)
        return True

    async def _settle_unique_fix(self, fix: MissingGuard | OrphanedGuard, error: WriteOutcomeUnknownError) -> None:
        """Returns when the guard item is as the fix leaves it; raises ``error`` otherwise.

        A fix writes guard items only, which store no write id. It is idempotent: when the guard
        is as the fix leaves it (created for, or given to, the item that holds the value, or
        deleted), what the repair asked for holds, whichever attempt or writer made it so (ADR 0036).
        """
        schema = self.schema
        if isinstance(fix, MissingGuard):
            key, owner = guard_key(schema, schema.fields[fix.field], fix.stored), fix.key
        else:
            key, owner = fix.key, fix.holder
        try:
            with renewed_deadline():
                guard = await self._get_raw(key, consistent=True)
        except DynamoxyError:
            raise error from None  # the fix's outcome is what matters; the read changes nothing
        if owner is None:
            done = guard is None
        else:
            done = guard is not None and stored_identity(guard.get("_owner")) == stored_identity(owner)
        if not done:
            error.item = guard
            raise error
        self.client.events.emit(
            EventKind.REQUEST_OUTCOME_SETTLED,
            f"TransactWriteItems of a unique repair of {self.model_class.__name__} settled: the guard item is fixed",
            {"operation": "TransactWriteItems", "table": self.table_name, "model": self.model_class.__name__},
        )

    async def batch_put(self, items: Iterable[M]) -> None:
        """Writes many items (managed ``BatchWriteItem``: unconditional, not atomic).

        A key given more than once is written once, with the last item. Only the items that were
        written update their instances and run ``after_save`` hooks.

        Raises:
            TypeError: The model has unique attributes (use ``create``/``save`` or a transaction).
            ValueError: A loaded instance's key or immutable value changed.
            ConditionalCheckFailedError: One of ``items`` does not hold what is stored, or would undo another writer's
                change (``VersionConflictError`` with a version): nothing was sent. ``refresh()`` that one.
            UnprocessedItemsError: Some writes were not made: still unprocessed after every retry
                round, or their request failed (``.error``).
            ValueError: One of ``items`` holds only the fields a projection read
                (``project(..., as_model=True)``), which writing the whole item would replace with defaults.
        """
        if self.schema.unique_fields:
            raise TypeError(
                f"{self.model_class.__name__} has unique attributes; batch writes cannot maintain them "
                "(use create/save or a transaction)"
            )
        ran: list[tuple[M, _Hooked]] = []
        try:
            prepared = await self._prepare_batch(items, ran)
        except BaseException:  # nothing was sent
            self._undo_hooks(ran)
            raise
        if not prepared:
            return
        try:
            left, output = await self._batch_write([("put", item) for _, item, *_ in prepared.values()])
        except BaseException as error:
            for instance, _, _, basis, _ in prepared.values():
                note_loose(self.schema.state(instance), basis)
            if isinstance(error, Exception):
                self._undo_hooks(ran)
            else:  # it leaves what the hooks made, as a single put that is cut does
                for instance, hooked in ran:
                    hooked.end(self.schema.state(instance))
            raise
        for identity in left:  # a request that failed may have been applied
            instance, _, _, basis, _ = prepared[identity]
            note_loose(self.schema.state(instance), basis)
        done = [entry for identity, entry in prepared.items() if identity not in left]
        if len(done) < len(ran):
            self._undo_hooks(ran, [entry[0] for entry in done])
        for instance, item, changes, basis, puts in done:
            state = self.schema.state(instance)
            if state is not None:
                state.note_write(item, puts)
            self._apply(instance, changes, item, basis)
        await self._run_hooks("after_save", [entry[0] for entry in done], "batch_put", left, output)

    async def _prepare_batch(
        self, items: Iterable[M], ran: list[tuple[M, _Hooked]]
    ) -> dict[Any, tuple[M, dict[str, Any], dict[str, Any], _Basis, int]]:
        """The puts of :meth:`batch_put` by key; adds to ``ran`` what the hooks changed."""
        # By key: DynamoDB refuses a request that writes one key twice, so the last item wins.
        prepared: dict[Any, tuple[M, dict[str, Any], dict[str, Any], _Basis, int]] = {}
        hooks = self.client.hooks
        key_identity = self.schema._key_identity
        items = list(items)
        for instance in items:  # before any hook runs
            self._refuse_partial(instance, "batch_put()")
        for instance in items:
            hooked = None
            if hooks.has("before_save", type(instance)):
                hooked = await self._run_before_save(instance, "batch_put")
                ran.append((instance, hooked))
            item, changes, _ = self._prepare(instance, "batch")
            identity = key_identity(item)
            prepared.pop(identity, None)
            state = self.schema.state(instance)
            basis = _Basis(state)
            basis.item, basis.hooked = item, hooked
            basis.called = hooked.called if hooked is not None else None
            prepared[identity] = (instance, item, changes, basis, state.puts if state is not None else 0)
        return prepared

    def _undo_hooks(self, ran: list[tuple[M, _Hooked]], written: Sequence[M] = ()) -> None:
        """Puts back what the hooks of a batch changed, but in the instances that were ``written``."""
        for instance, hooked in reversed(ran):
            if not any(instance is one for one in written):
                hooked.undo(self.schema, instance)

    async def batch_delete(self, targets: Iterable[M | Mapping[str, Any] | Any]) -> None:
        """Deletes many items by instance or key (managed ``BatchWriteItem``; not atomic).

        Raises:
            TypeError: The model has unique attributes (use :meth:`delete_many`).
            UnprocessedItemsError: Some deletes were not made: still unprocessed after every retry
                round, or their request failed (``.error``).
        """
        if self.schema.unique_fields:
            raise TypeError(
                f"{self.model_class.__name__} has unique attributes, whose guard items a batch write cannot delete "
                "with their items: use delete_many()"
            )
        targets = list(targets)
        hooks = self.client.hooks
        held = [self._leaves(target) for target in targets]
        for target, was in zip(targets, held, strict=True):
            own = self._own(target)
            if own is not None and hooks.has("before_delete", type(own)):
                await self._run_before_delete(own, "batch_delete", was)
        key_identity = self.schema._key_identity
        keys = {key_identity(key): key for key in (self._write_key(target) for target in targets)}
        if not keys:
            return
        states = [self.schema.state(target) if isinstance(target, self.model_class) else None for target in targets]
        puts = {id(state): state.puts for state in states if state is not None}
        left, output = await self._batch_write([("delete", key) for key in keys.values()])
        done = [
            (target, was)
            for target, was in zip(targets, held, strict=True)
            if isinstance(target, self.model_class) and key_identity(self._target_key(target)) not in left
        ]
        for target, was in done:
            state = self.schema.state(target)
            if state is not None:
                state.note_write(self._target_key(target), puts.get(id(state), 0))
            self._apply(target, {}, None, left=was)
        await self._run_hooks("after_delete", [target for target, _ in done], "batch_delete", left, output)

    async def delete_many(
        self, targets: Iterable[M | Mapping[str, Any] | Any] | AsyncIterable[M], *, concurrency: int = 4
    ) -> int:
        """Deletes many items as :meth:`delete` deletes each, in transactions of up to 100 operations.

        For models with unique attributes, whose items are deleted with their guard items: an item with one unique
        value takes two operations, so 50 items share a transaction. ``targets`` are instances or keys, as for
        :meth:`delete`, or a query or scan::

            deleted = await users.delete_many(users.query(User.tenant_id.eq("t1"), consistent=True))

        Each delete has the conditions of ``delete()``: the version of an instance, the unique values, the owner of
        each guard. An item that fails them is left out, and the rest of its transaction is sent again without it. So
        the items are not deleted together: some may be deleted when the call raises. Making the same call again is
        safe, also after an unknown outcome or a cancellation: what the first call deleted counts as deleted.

        ``before_delete`` and ``after_delete`` hooks run for each instance as for ``delete()``; a ``before_delete`` hook
        that raises keeps its item, which is reported. The deleted items are not decoded, and
        ``after_load`` hooks don't run (but as a query or scan given as ``targets`` reads them).
        An item given twice is deleted once, for the first of its targets.

        A model without unique attributes works too: that checks versions, which :meth:`batch_delete` does not, at twice
        its write capacity.

        Args:
            targets: All of them are read (and their keys checked) before the first delete. For more items than fit into
                memory, make a call for each of the query's ``pages()``.
            concurrency: The most transactions in flight at once.

        Returns:
            How many items are deleted: every distinct target, those under whose key nothing was stored included.

        Raises:
            ItemsNotDeletedError: Some items were not deleted: ``.failed`` has the target and the error of each.
            ValueError: A loaded instance's key changed, or ``concurrency`` is below 1; nothing was sent.
            Exception: What an ``after_delete`` hook raised (the first one), once every item was deleted.
        """
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ValueError(f"concurrency must be a positive int, got {concurrency!r}")
        given = [target async for target in targets] if isinstance(targets, AsyncIterable) else targets
        return await DeleteMany(self, given, concurrency).run()

    async def _batch_write(
        self, requests: list[tuple[str, dict[str, Any]]]
    ) -> tuple[dict[Any, tuple[str, dict[str, Any]]], dict[str, Any]]:
        """Sends a managed ``BatchWriteItem``.

        Returns:
            The unprocessed requests by key identity, and the output, which has the ``error`` of the
            request that left them, if one failed.
        """
        output = await self.client.call(
            "batch_write",
            "BatchWriteItem",
            table=self.table_name,
            model=self.model_class,
            requests=[(self.table_name, kind, item) for kind, item in requests],
        )
        key_identity = self.schema._key_identity
        left = {key_identity(item): (kind, item) for _, kind, item in output["unprocessed"]}
        return left, output

    async def _run_hooks(
        self,
        point: HookPoint,
        instances: list[M],
        operation: str,
        left: dict[Any, tuple[str, dict[str, Any]]],
        output: dict[str, Any],
    ) -> None:
        """Runs ``after_*`` hooks of written instances, then raises what failed.

        Raises:
            UnprocessedItemsError: Some requests stayed unprocessed (``left``).
            Exception: The first hook that raised (after every hook ran).
        """
        hooks = self.client.hooks
        errors: list[Exception] = []
        for instance in instances:
            if hooks.has(point, type(instance)):
                try:
                    await self._run_after(point, instance, operation)
                except Exception as error:  # noqa: BLE001 - raised once every hook ran
                    errors.append(error)
        if left:
            unprocessed = unprocessed_items_error(f"writes of {self.table_name}", list(left.values()), output)
            if errors:
                raise unprocessed from errors[0]
            raise unprocessed
        if errors:
            raise errors[0]

    # ---- table ----------------------------------------------------------------------------

    async def create_table(self, **options: Any) -> None:
        """Creates this model's table (see ``Client.create_tables`` for options)."""
        await self.client.create_tables(self.model_class, **options)


def projects_attribute(schema: ModelSchema, spec: IndexSpec, attribute: str) -> bool:
    """Whether the index ``spec`` as declared holds ``attribute`` (keys always are)."""
    projection = spec.projection
    if projection.type == "ALL" or attribute in index_key_attributes(schema, spec):
        return True
    included = (schema.fields[name].attribute if name in schema.fields else name for name in projection.attributes)
    return projection.type == "INCLUDE" and attribute in included


def projects_every_field(schema: ModelSchema, spec: IndexSpec) -> bool:
    """Whether the entries of the index ``spec`` hold every attribute of the model."""
    return all(
        projects_attribute(schema, spec, field.attribute)
        for field in schema.fields.values()
        if field.stored  # every entry holds the table's key, which the others are read from
    )


def _key_values_of(target: Any) -> tuple[Any, ...] | None:
    """The key values of a write's target (``User.user_id.eq("u1")`` or a tuple of them), ``None`` for others."""
    if type(target) is KeyValue:
        return (target,)
    if isinstance(target, tuple) and target and type(target[0]) is KeyValue:
        return target
    return None


def guard_partition(schema: ModelSchema, attribute: str, value: Any) -> bool:
    """Whether a query of ``attribute = value`` reads the partition of a guard item of a unique value.

    Guard items have partition keys of their own (``_unique#...``, see
    :func:`dynamoxy.constraints.guard_key`), so such a partition holds a guard item only, which
    reads of models never return (``from_item()`` and ``streams.changes()`` refuse and skip it too).
    """
    partition = schema.partition_key
    return (
        partition is not None
        and attribute == partition.attribute
        and isinstance(value, str)
        and value.startswith(GUARD_PREFIX)
    )


def index_argument(schema: ModelSchema, spec: IndexSpec) -> str:
    """How a query names an index: ``index=User.by_email`` (its class attribute), else ``index='name'``."""
    from dynamoxy.schema import GlobalIndex, LocalIndex

    for klass in schema.model.__mro__:
        for attribute, value in vars(klass).copy().items():  # another thread may add the schema
            if isinstance(value, (GlobalIndex, LocalIndex)) and value.name == spec.name:
                return f"index={schema.model.__name__}.{attribute}"
    return f"index={spec.name!r}"


def key_schema(schema: ModelSchema, spec: IndexSpec | None, owner: str | None = None) -> QueryKeys:
    """The key of what a query of ``schema`` (``spec``: an index, or the table) reads, for its checks.

    ``owner`` names the call in messages (a model's ``query()`` by default). Built once per
    target and owner (the schema's indexes do not change).
    """
    cache: dict[tuple[str | None, str | None], QueryKeys] = schema.__dict__.setdefault("_query_keys_cache", {})
    cache_key = (spec.name if spec is not None else None, owner)
    cached = cache.get(cache_key)
    if cached is None:
        cached = cache[cache_key] = _key_schema(schema, spec, owner)
    return cached


#: Formats of a date or time that begin with the year and go on to smaller units, in order.
_ORDERED_TIME = re.compile(r"%Y([-/]?%m([-/]?%d([T ]?%H(:?%M(:?%S(\.?%f)?)?)?Z?)?)?)?")


def _text_keeps_order(field: FieldSpec, form: str) -> bool:
    """Whether the text that a key template renders of ``field`` with the format ``form`` sorts as its values do."""
    if form == "":
        return field.codec.key_type() == "S"
    # Whole numbers with leading zeros: "d", as fractions, which refuse it, are padded to a width only.
    return re.fullmatch(r"0\d+d", form) is not None or _ORDERED_TIME.fullmatch(form) is not None


def _key_schema(schema: ModelSchema, spec: IndexSpec | None, owner: str | None) -> QueryKeys:
    partition = spec.partition_key if spec is not None else schema.partition_key
    sort = spec.sort_key if spec is not None else schema.sort_key
    assert partition is not None
    model = schema.model.__name__
    collection = owner is not None  # whose other models may render the sort key in another form
    if owner is None:
        owner = f"{model}.query({index_argument(schema, spec) if spec is not None else ''})"
    # Targets with the same partition key whose sort key is another attribute: where() on that
    # attribute is a query of one of them.
    alternatives: dict[str, str] = {}
    targets: list[tuple[IndexSpec | None, FieldSpec | None, FieldSpec | None]] = [
        (None, schema.partition_key, schema.sort_key),
        *((index, index.partition_key, index.sort_key) for index in schema.indexes.values()),
    ]
    for target, target_partition, target_sort in targets:
        if target is spec or target_sort is None or target_partition is None:
            continue
        if target_partition.attribute != partition.attribute or target_sort.attribute in alternatives:
            continue
        alternatives[target_sort.attribute] = (
            f"with {index_argument(schema, target)}" if target is not None else "the table (without index=)"
        )
    leading = None
    if not collection and sort is not None and sort.template is not None and sort.template.fields:
        first, form = sort.template.placeholders[0]
        if _text_keeps_order(schema.fields[first], form):
            leading = (schema.fields[first].attribute, sort.template.template)
    return QueryKeys(
        owner=owner,
        target=f"index {spec.name!r}" if spec is not None else "the table",
        partition=partition.attribute,
        sort=sort.attribute if sort is not None else None,
        sort_type=sort.codec.key_type() if sort is not None else None,
        names={spec_.attribute: spec_.name for spec_ in schema.fields.values()},
        alternatives=alternatives,
        leading=leading,
    )


def index_key_attributes(schema: ModelSchema, spec: IndexSpec | None) -> tuple[str, ...]:
    """The key attributes of an index entry (table key, then index key), or of a table item."""
    names = list(schema._key_attributes)
    if spec is not None:
        for field in (spec.partition_key, spec.sort_key):
            if field is not None and field.attribute not in names:
                names.append(field.attribute)
    return tuple(names)


def _lock_name(key: Mapping[str, Any]) -> str:
    """One name per item key, whatever the order of its attributes (keys hold strings, numbers, binary)."""
    return repr(sorted((name, stored_identity(value)) for name, value in key.items()))


def _as_stored(value: Any) -> Any:
    """``value`` as a read gives it once it is stored, or ``MISSING`` for one that DynamoDB has no type for."""
    try:
        return _core.value_from_wire(_core.value_to_wire(value))
    except (TypeError, ValueError, ValidationError):
        return MISSING


def _shares_table(schema: ModelSchema) -> bool:
    """Whether the table may hold guard items of other models."""
    return schema.rest_claims() is not None or (schema.table is not None and stores_guards(schema.table))


def _reader_options(schema: ModelSchema, spec: IndexSpec | None, *, query: bool) -> dict[str, Any]:
    """Keyword arguments of ``Query``/``Scan`` that keep a read to the items of one model.

    * Models with an entity type are filtered on it. An index declared without the type
      attribute (``KEYS_ONLY``, ``INCLUDE``) may not hold it - tables created before dynamoxy
      projected it into such indexes - so entries without one pass, unless another model's sort
      key prefix claims them, and the items are checked on the client once they are known
      (``hydrate()``).
    * Models with unique attributes and no entity type skip guard items, by their partition key
      prefix, and so do scans of a model without either whose table holds other models, which may
      have unique attributes. Queries of the table, of local indexes and of global indexes keyed on the table's
      partition key need no filter: they select one partition key value (and DynamoDB refuses
      filters on the key attributes of what a query reads).
    * Models without an entity leave out the items that another model's entity claims, and
      models of a sort key prefix those of a longer one that starts with it (see
      :func:`_rest_selection`).
    * Queries of templated sort keys check the prefix on the client when ``where()`` replaces
      the ``begins_with`` condition and no entity type tells the models apart.
    * Reads of an index that does not hold every field never decode its entries into instances
      (``partial``; reads of such a local index ask for every attribute instead), and filters of
      such an index, and projections of such a global index, are checked against what it holds
      (``projected``): DynamoDB refuses them otherwise.

    The filters are dynamoxy's own (``auto_filter``), kept apart from the caller's: those are
    checked against what an index holds, and these may name the type attribute of an index that
    does not hold it.
    """
    names = index_key_attributes(schema, spec)
    options: dict[str, Any] = {"key_names": names}
    if query:
        options["keys"] = key_schema(schema, spec)
    if spec is not None and not projects_every_field(schema, spec):
        # Entries of such an index are not complete items: instances decoded from them would hold
        # defaults instead of the stored values (and writing them would store the defaults).
        options["partial" if spec.kind == "global" else "select_all"] = True
    # The key attributes a query's key condition reads, which DynamoDB refuses in its filter.
    query_keys = (
        ({spec.partition_key.attribute, *([spec.sort_key.attribute] if spec.sort_key else ())})
        if spec is not None
        else set(schema._key_attributes)
    )
    type_attribute, entity = schema.type_attribute, schema.entity
    prefix, table_sort = schema.sort_key_prefix, schema.sort_key
    if type_attribute is not None and entity is not None:
        path = schema._path(type_attribute)
        if query and type_attribute in query_keys:
            # The type attribute is a key of what the query reads (entity=FieldValue), which no
            # filter may name. As the partition key, the partition value decides (see query()); as
            # the sort key, its constant template selects the entity's items until where()
            # replaces that condition, and then they are checked on the client (also where a sort
            # key value is given, see query()).
            sort_key = spec.sort_key if spec is not None else table_sort
            if sort_key is not None and sort_key.attribute == type_attribute:
                options["where_checks"] = (_entity_check(type_attribute, entity, keyed=True),)
        elif spec is None or projects_attribute(schema, spec, type_attribute):
            options["auto_filter"] = path == entity
        else:
            # What get() refuses is no item of the model either: one without a type attribute, under
            # another model's sort key prefix. Every entry holds the table's key.
            prefixes = tuple(sorted(prefixed_models(schema.table or ""))) if table_sort is not None else ()
            lacks: Condition = path.not_exists()
            if table_sort is not None and not (query and table_sort.attribute in query_keys):
                for other in prefixes:
                    lacks = lacks & ~schema._path(table_sort.attribute).begins_with(other)
            options["auto_filter"] = lacks | (path == entity)
            options["checks"] = (_entity_check(type_attribute, entity, keyed=False),)
            if table_sort is not None and prefixes:
                claimed = functools.partial(_is_typed_or_lacks_prefixes, type_attribute, table_sort.attribute, prefixes)
                options["checks"] += (ItemCheck((), claimed),)
    elif prefix is not None and table_sort is not None:
        # entity=SortKeyPrefix: a key condition selects the model's items where the query reads the
        # table's sort key as its own (see query()); elsewhere a filter, or a check on the client
        # where the query's key condition reads the attribute.
        if not query or table_sort.attribute not in query_keys:
            options["auto_filter"] = schema._path(table_sort.attribute).begins_with(prefix)
        elif spec is not None and (spec.sort_key is None or spec.sort_key.attribute != table_sort.attribute):
            options["checks"] = (_prefix_check(table_sort.attribute, prefix),)
    elif schema.partition_key is not None and (
        schema.unique_fields or (not query and schema.partition_key.codec.key_type() == "S" and _shares_table(schema))
    ):
        partition = schema.partition_key.attribute
        target_keys = (
            {spec.partition_key.attribute, *([spec.sort_key.attribute] if spec.sort_key else ())}
            if spec is not None
            else set(schema._key_attributes)
        )
        if not query or partition not in target_keys:
            options["auto_filter"] = ~schema._path(partition).begins_with(GUARD_PREFIX)
    claims = schema.rest_claims()
    if claims is not None:
        parts, checks = _rest_selection(schema, spec, claims, query_keys if query else set())
        guard = options.get("auto_filter")
        parts = [guard, *parts] if guard is not None else parts
        if parts:
            options["auto_filter"] = parts[0] if len(parts) == 1 else and_(*parts)
        if checks:
            options["checks"] = (*options.get("checks", ()), *checks)
    sort = (spec.sort_key if spec is not None else schema.sort_key) if query else None
    template = sort.template if sort is not None else None
    typed = type_attribute is not None and entity is not None
    if template is not None and template.prefix and not typed:
        if template.is_constant:
            options["where_checks"] = (_value_check(sort.attribute, template.template),)  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
        else:
            options["where_checks"] = (_prefix_check(sort.attribute, template.prefix),)  # type: ignore[union-attr]  # ty: ignore[missing-union-attribute]
    elif prefix is not None and sort is not None and table_sort is not None and sort.attribute == table_sort.attribute:
        # where() replaces the condition on the prefix: the items are checked on the client.
        options["where_checks"] = (_prefix_check(sort.attribute, prefix),)
    if spec is not None and spec.projection.type != "ALL":
        held = set(names)
        held.update(
            schema.fields[name].attribute if name in schema.fields else name for name in spec.projection.attributes
        )
        if type_attribute is not None:
            held.add(type_attribute)
        options["projected"] = frozenset(held)
    return options


def _rest_selection(
    schema: ModelSchema, spec: IndexSpec | None, claims: EntityClaims, query_keys: set[str]
) -> tuple[list[Condition], tuple[ItemCheck, ...]]:
    """The filters and checks that leave out the items that other models of the table claim.

    A model without an entity reads the items that no other model claims (ADR 0028), and a model
    of a sort key prefix those that no longer prefix starting with it claims (ADR 0025): the read
    leaves out each item whose type attribute holds another model's entity name, or whose sort
    key starts with another model's prefix. A filter says so where DynamoDB takes one, and a
    check on the client where it does not: on a key attribute of what a query reads
    (``query_keys``; a key condition cannot say "does not begin with"), and on a type attribute
    that the index may not hold (its entries pass, and ``hydrate()`` reads the items checked).
    """
    parts: list[Condition] = []
    checks: list[ItemCheck] = []
    for attribute, entities in claims.typed.items():
        names = sorted(entities)
        if attribute in query_keys or (spec is not None and not projects_attribute(schema, spec, attribute)):
            checks.append(ItemCheck((attribute,), functools.partial(_lacks_entities, attribute, frozenset(names))))
        else:
            path = schema._path(attribute)
            # IN takes at most 100 values: a NOT IN of each 100 (a table may have more models).
            for start in range(0, len(names), 100):
                chunk = names[start : start + 100]
                parts.append(~(path == chunk[0]) if len(chunk) == 1 else ~path.is_in(chunk))
    sort = schema.sort_key
    if claims.prefixes and sort is not None:
        prefixes = tuple(sorted(claims.prefixes))
        if sort.attribute in query_keys:
            checks.append(ItemCheck((sort.attribute,), functools.partial(_lacks_prefixes, sort.attribute, prefixes)))
        else:
            parts.extend(~schema._path(sort.attribute).begins_with(prefix) for prefix in prefixes)
    return parts, tuple(checks)


def _is_stored_key_value(spec: FieldSpec, value: Any) -> bool:
    """Whether ``value`` is a key attribute's stored form already (``S``, ``N`` or ``B``)."""
    kind = spec.codec.key_type()
    if kind == "S":
        return isinstance(value, str)
    if kind == "N":
        return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
    return isinstance(value, bytes)


def _unchanged_conditions(values: Mapping[str, Any]) -> list[Condition]:
    """Conditions that attributes still have the stored ``values`` (``MISSING``: no attribute).

    No attribute and DynamoDB's ``NULL`` both read as ``None``: either one holds for the other.
    """
    return [
        F(attribute).not_exists() | F(attribute).is_type("NULL")
        if value is MISSING or value is None
        else F(attribute) == value
        for attribute, value in values.items()
    ]


def _given(fields: Iterable[FieldSpec], stored: Mapping[str, Any], evaluated: Mapping[str, Any]) -> list[str]:
    """The names of the ``fields`` that hold another value in the ``evaluated`` item than in the ``stored`` one.

    What stays may have been stored before a rule for it: that must not refuse the update.
    """
    return [spec.name for spec in fields if evaluated.get(spec.attribute) != stored.get(spec.attribute)]


def _same_value(spec: FieldSpec, old: Any, new: Any) -> bool:
    """Whether two stored forms of a field decode to the same value."""
    decode = spec.codec.decode
    try:
        return bool(decode(old) == decode(new))
    except (ValueError, TypeError, ArithmeticError):
        return False


def _entity_check(attribute: str, entity: str, *, keyed: bool) -> ItemCheck:
    """Items whose ``attribute`` names ``entity``, or that lack it.

    ``keyed``: the attribute is a key of what the query reads, so every entry holds it, and
    counts check it. Otherwise the entries of an index created before dynamoxy projected the
    type attribute lack it, and pass: the check applies to the items ``hydrate()`` reads, and
    names no attribute, so that projections do not ask the index for it (a global index refuses
    that) and counts leave it to the filter DynamoDB applies.
    """
    return ItemCheck((attribute,) if keyed else (), functools.partial(_has_entity, attribute, entity))


def _prefix_check(attribute: str, prefix: str) -> ItemCheck:
    """Items whose ``attribute`` is text that starts with ``prefix``."""
    return ItemCheck((attribute,), functools.partial(_has_prefix, attribute, prefix))


def _value_check(attribute: str, expected: str) -> ItemCheck:
    """Items whose ``attribute`` is ``expected``."""
    return ItemCheck((attribute,), functools.partial(_has_value, attribute, expected))


def _has_entity(attribute: str, entity: str, item: dict[str, Any]) -> bool:
    return item.get(attribute, entity) == entity


def _lacks_entities(attribute: str, entities: frozenset[str], item: dict[str, Any]) -> bool:
    value = item.get(attribute)
    return not (isinstance(value, str) and value in entities)


def _lacks_prefixes(attribute: str, prefixes: tuple[str, ...], item: dict[str, Any]) -> bool:
    return prefix_of(prefixes, item.get(attribute)) is None


def _is_typed_or_lacks_prefixes(typed: str, attribute: str, prefixes: tuple[str, ...], item: dict[str, Any]) -> bool:
    return typed in item or _lacks_prefixes(attribute, prefixes, item)


def _has_prefix(attribute: str, prefix: str, item: dict[str, Any]) -> bool:
    value = item.get(attribute)
    return isinstance(value, str) and value.startswith(prefix)


def _has_value(attribute: str, expected: str, item: dict[str, Any]) -> bool:
    return item.get(attribute) == expected
