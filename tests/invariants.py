"""The harness of the stateful property tests (``tests/integration/test_*_invariants.py``, issue #176).

A state machine (:class:`InvariantMachine`) keeps a reference model of what its table should store,
runs one write (a :class:`Step`) or a transaction of several (an :class:`Operation`) per rule, and
compares the outcome with the step's prediction from the reference: an operation that succeeds
where it should fail, fails where it should succeed (or with another error), or leaves the table
different from the reference is a violation. A failed write must leave the table and its instances
as they were.

Each machine runs on the in-memory backend with a client and a context of its own (on one event loop,
see ``tests/loops.py``), and can make the next operation meet

* a race: another writer's write right after the first read the operation plans with (a
  middleware, as tests/integration/test_unique.py does by hand). The operation may then fail as
  the state it read says it should, changing nothing, or must act on the state after the race;
  transactions and upserts of loaded instances, which cannot plan again, may fail with their
  condition;
* a fault (``dynamoxy.testing.inject_fault``, which the store consumes in order across calls): a
  lost response, a lost response and then throttling until the attempts run out (an outcome that
  stays unknown), throttling, refused connections, a timeout or transaction conflicts. A
  ``WriteOutcomeUnknownError`` is settled by reading the table: the write was applied, or nothing
  changed. A transaction (a write with guard items, or one the test commits) that was applied must
  not leave it unknown, unless no write id can settle it (ADR 0036): it deletes items only, with a
  version or a condition;
* a cancellation of the operation's task before its n-th call to DynamoDB, or after that call
  answered (``CANCELS``). The operation raises ``CancelledError``, and the table is as before it or
  as the operation should leave it (guards consistent either way); its instances are as they were
  (a write cut before it was known to be applied), hold the values they had without their stored
  copy (a transaction's read-back cut), or match their items.

``delete_many()`` has an outcome for each item, and :meth:`InvariantMachine.attempt_many` predicts each as the
``delete()`` alone: every item is gone or as it was, with its guard items, whatever the call says of it; what it says
was deleted is gone; and what it reports was refused for the reason ``delete()`` has, or met the fault.

The normal suite runs a few examples of each machine; ``HYPOTHESIS_PROFILE=long`` (registered in
tests/conftest.py, with ``HYPOTHESIS_MAX_EXAMPLES`` examples, 2000 by default) runs thousands.
"""

from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import itertools
import os
import time
from collections.abc import Awaitable, Callable, Hashable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Protocol

import hypothesis
from hypothesis import HealthCheck, settings
from hypothesis.stateful import RuleBasedStateMachine

import dynamoxy
from dynamoxy import PydanticModel, _deleting, testing
from dynamoxy.repository import _PENDING_WRITES
from dynamoxy.schema import schema_of
from tests import loops

LONG = os.environ.get("HYPOTHESIS_PROFILE") == "long"

#: Writes: a read after the first one is no longer one the operation plans with.
WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"})
#: Cancellations of the operation's task (asyncio.timeout(), a client disconnect): before its
#: n-th call to DynamoDB is sent, or after it answered.
#: How many writes of unknown outcome an instance keeps. More in a row than any run makes: what comes
#: then (a write that would forget an update is refused) is tested in ``test_retried_writes.py``.
PENDING_WRITES = _PENDING_WRITES
CANCELS = tuple(f"cancel_{when}_call_{nth}" for when in ("before", "after") for nth in (1, 2, 3))
FAULTS = ("lose_response", "lose_then_throttle", "throttling", "refuse_connection", "timeout", "conflict", *CANCELS)


def event(value: str) -> None:
    """``hypothesis.event()``, also for a regression test that runs a machine's steps by itself."""
    if hypothesis.currently_in_test_context():
        hypothesis.event(value)


def machine_settings(examples: int) -> settings:
    """``examples`` examples in the normal suite; the profile's (thousands) with ``HYPOTHESIS_PROFILE=long``."""
    return settings(
        max_examples=settings().max_examples if LONG else examples,
        derandomize=not LONG,  # the same ones each time; the Fuzz workflow draws others
        stateful_step_count=50 if LONG else 25,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much],
    )


# ---- outcomes -------------------------------------------------------------------------------

type Reference = Mapping[Any, Any]
type Versions = dict[Hashable, str | None]


@dataclasses.dataclass(frozen=True)
class Ok:
    """The operation succeeds and the reference becomes ``after``."""

    after: Reference


@dataclasses.dataclass(frozen=True)
class Fails:
    """The operation fails with one of ``errors`` and changes nothing."""

    errors: tuple[type[BaseException], ...]
    why: str


type Outcome = Ok | Fails

STALE = Fails((dynamoxy.VersionConflictError,), "the instance is stale")
GONE = Fails((dynamoxy.VersionConflictError, dynamoxy.ItemNotFoundError), "the item was deleted after it was loaded")
MIXED = Fails(
    (dynamoxy.ConditionalCheckFailedError,),
    "an update of a part of a value that was changed in the instance and not saved",
)
PARTIAL = Fails((ValueError,), "a partial instance cannot write the whole item")
BEHIND = Fails(
    (dynamoxy.VersionConflictError,), "a field was changed in the instance, and by another writer since it was read"
)


def with_value(reference: Reference, key: Hashable, value: Any) -> dict[Any, Any]:
    """``reference`` with ``key`` set to ``value`` (``None``: removed)."""
    after = dict(reference)
    if value is None:
        after.pop(key, None)
    else:
        after[key] = value
    return after


# ---- instances and steps --------------------------------------------------------------------


def is_partial(instance: Any) -> bool:
    """Whether ``instance`` holds only the fields a projection read (``project(..., as_model=True)``)."""
    state = dynamoxy.schema_of(type(instance)).state(instance)
    return state is not None and state.partial is not None


def is_behind(instance: Any) -> set[str]:
    """Why ``instance`` refuses to be saved: ``"unread"``, and the fields whose change would undo another writer's."""
    schema = schema_of(type(instance))
    state = schema.state(instance)
    if state is None:
        return set()
    return {*state.astray & schema.unsaved(instance, state.last, state.gave()), *(["unread"] if state.unread else [])}


def loaded_item(instance: Any) -> dict[str, Any] | None:
    """The item ``instance`` was loaded with (as last read or written)."""
    state = dynamoxy.schema_of(type(instance)).state(instance)
    return state.stored if state is not None else None


@dataclasses.dataclass(frozen=True)
class Holding:
    """What an instance holds as a write of it is called (ADR 0066)."""

    now: Mapping[str, Any]  # its values, by field
    was: Mapping[str, Any]  # those of the item that it was given last (of none: what an item without them reads)
    base: dict[str, Any] | None  # that item, the object itself: another one with the same values was given since
    read: frozenset[str] | None = None  # the attributes that a projection read, for a partial instance
    left: Mapping[str, Any] | None = None  # what the delete of its item left in it, until it is given another one

    @property
    def unsaved(self) -> set[str]:
        """The fields that the application changed."""
        return {name for name, value in self.now.items() if value != self.was[name]}

    @property
    def since_deleted(self) -> set[str]:
        """The fields that were assigned since the item was deleted."""
        return {name for name, value in self.now.items() if self.left is not None and value != self.left[name]}


def as_dict(instance: Any) -> dict[str, Any]:
    if isinstance(instance, PydanticModel):
        return instance.model_dump()
    return instance.to_dict()


@dataclasses.dataclass(frozen=True)
class Pending:
    """A write of a held instance whose outcome is unknown."""

    kind: str  # put (create, put, save), update or delete
    item: dict[str, Any] | None  # the item it left stored, if it was applied (not a delete)
    call: Any = None  # an update's actions and upsert, which tell the same update again
    then: Mapping[str, Any] = dataclasses.field(default_factory=dict)  # the instance's values when it was called
    base: dict[str, Any] | None = None  # the item that the instance was given last then (``Holding.base``)
    # What a create() wrote to settle an earlier write: on condition of that write's item, which a
    # put() or save() does not have. It is another write than theirs, and they write again.
    guarded: bool = False
    # What an update set, and which of it not as a whole. ``None``: it is a put, of all that the instance held.
    sets: frozenset[str] | None = None
    partly: frozenset[str] = frozenset()
    made_on: tuple[Pending, ...] = ()  # the earlier writes of the instance, found stored, whose item it changed
    checked: bool = False  # whether an update checked the version that the instance held
    late: bool = False  # an update that a later write did not find, and which may still arrive
    token: str | None = None  # two of them name two updates

    def left(self, current: dict[str, Any] | None) -> bool:
        """Whether ``current`` is stored as this write left it, so that the instance's next write settles it.

        A put stands for the whole item. An update leaves the other attributes to other writers: its item is
        known by the write id and the version, also once another application, which leaves both, changed it (#472).
        """
        if self.kind == "delete" or self.item is None or current is None:
            return False
        if self.kind == "update":
            return all(self.item.get(name) == current.get(name) for name in ("_wid", "version"))
        return self.item == current


def family(kind: str) -> str:
    return "put" if kind in ("create", "put", "save") else kind


def writes_nothing(step: Any) -> bool:
    """Whether a step is an update without actions: an empty ``patch()``."""
    return step.kind == "update" and not step.chosen


def comparable(values: Mapping[str, Any]) -> dict[str, Any]:
    """The ``values`` of an instance by field, as they are now: a set may change in place."""
    return {name: frozenset(value) if isinstance(value, set) else value for name, value in values.items()}


@dataclasses.dataclass
class Held:
    """An instance the test holds (loaded, stale, deleted, fresh or partial)."""

    label: str
    instance: Any
    # Its writes whose outcome is unknown (cancelled after it was planned, or an unknown outcome),
    # the last PENDING_WRITES (ADR 0044). Its next write of the same kind settles one: a
    # create/put/save or an update that finds the item one left stored, a delete that finds the
    # item gone.
    pending: list[Pending] = dataclasses.field(default_factory=list)
    # Why it refuses to be saved (ADR 0066): "unread" (an update of it was answered, and cut before its item was read
    # back), and the fields with a change that was not made from its item.
    behind: set[str] = dataclasses.field(default_factory=set)
    # What an answered delete of it left in it: only what was assigned since is a change.
    left: dict[str, Any] | None = None
    ended: object = None  # that delete, as the instance notes it

    def end(self) -> None:
        """Its delete was answered."""
        self.behind, self.left = set(), comparable(self.instance.__dict__)
        self.ended = self.deleted()

    def cut_delete(self) -> None:
        """Its delete was cut: maybe in a hook, once it was answered."""
        if self.deleted() is not self.ended:
            self.end()

    def deleted(self) -> object:
        state = schema_of(type(self.instance)).state(self.instance)
        return state.given if state is not None and state.emptied else None

    @property
    def partial(self) -> bool:
        return is_partial(self.instance)

    def __repr__(self) -> str:
        return self.label


class Step(Protocol):
    """One write of one item, alone or in a transaction."""

    kind: str  # create, put, save, update, delete
    held: Held | None
    upsert: bool

    @property
    def patches(self) -> bool:
        """Whether an update is made by ``Repository.patch()``."""
        ...

    @property
    def key(self) -> Hashable: ...

    @property
    def instance(self) -> Any: ...

    def predict(self, reference: Reference, versions: Versions) -> Outcome: ...

    def run(self, machine: Any) -> Awaitable[Any]: ...

    def add_to(self, transaction: dynamoxy.Transaction, machine: Any) -> None: ...

    def stale_guards(self, reference: Reference) -> bool: ...

    def intended_guards(self, reference: Reference) -> set[str]: ...


@dataclasses.dataclass
class Operation:
    """One call: a write alone, or a transaction of several."""

    steps: list[Any]
    transaction: bool = False

    def __repr__(self) -> str:
        return f"transaction{self.steps}" if self.transaction else repr(self.steps[0])

    @property
    def kind(self) -> str:
        if self.transaction:
            return "transaction"
        step = self.steps[0]
        kind = "upsert" if step.upsert else step.kind
        if getattr(step, "partial", False):
            kind += " partial"
        return kind + (" by key" if step.held is None and step.kind in ("update", "delete") else "")

    @property
    def instances(self) -> list[Any]:
        return [step.instance for step in self.steps if step.instance is not None]

    @property
    def settles(self) -> bool:
        """Whether an applied ``TransactWriteItems`` of the operation settles its unknown outcome (ADR 0036).

        A transaction the test commits settles by the write id of an item it puts or updates; a
        write alone by the write id of its item, and a delete by its item being gone when the
        delete has no version or condition to check.
        """
        if self.transaction:
            return any(step.kind != "delete" for step in self.steps)
        step = self.steps[0]
        return step.kind != "delete" or (step.version is None and getattr(step, "condition", None) is None)

    def predict(
        self, reference: Reference, versions: Versions, valid: Callable[[Reference], bool] = lambda after: True
    ) -> Outcome:
        """The outcome of the write, or of the transaction (``valid``: whether a final state is allowed)."""
        if not self.transaction:
            return self.steps[0].predict(reference, versions)
        outcomes = [step.predict(reference, versions) for step in self.steps]
        for position, step in enumerate(self.steps):
            if step.stale_guards(reference) and isinstance(outcomes[position], Ok):
                # A write alone would read the item again and plan once more; a transaction
                # cannot, and is canceled (its error says to refresh the instance).
                outcomes[position] = Fails((), "the unique values changed since the instance was loaded")
        failed = [outcome for outcome in outcomes if isinstance(outcome, Fails)]
        errors: tuple[type[BaseException], ...] = (dynamoxy.TransactionCanceledError,)
        # Errors found while planning (before the transaction is sent) are raised as they are.
        for outcome in failed:
            errors += tuple(
                error for error in outcome.errors if not issubclass(error, dynamoxy.ConditionalCheckFailedError)
            )
        intended = [step.intended_guards(reference) for step in self.steps]
        if any(intended[i] & intended[j] for i in range(len(intended)) for j in range(i + 1, len(intended))):
            # Two of its writes would write one guard item (both take a value, or one frees a
            # value another takes): DynamoDB allows one operation per item in a transaction, and
            # dynamoxy refuses it before sending it (unless planning fails first).
            return Fails((dynamoxy.ValidationError, *errors[1:]), "two writes of one guard item")
        if failed:
            return Fails(errors, "; ".join(outcome.why for outcome in failed))
        after = dict(reference)
        for step, outcome in zip(self.steps, outcomes, strict=True):
            assert isinstance(outcome, Ok)
            if step.key in outcome.after:
                after[step.key] = outcome.after[step.key]
            else:
                after.pop(step.key, None)
        if not valid(after):
            return Fails((dynamoxy.TransactionCanceledError,), "the writes take a value twice")
        return Ok(after)


# ---- the machine ----------------------------------------------------------------------------


class InvariantMachine(RuleBasedStateMachine):
    """Runs operations against a reference model; subclasses describe the table and the steps.

    Subclasses set ``tables`` and implement :meth:`items` (the model items of the table by
    reference key, and its guard items), :meth:`value_of` (an item as the reference holds it),
    :meth:`check_store` (the table against the reference: values, guards, derived attributes),
    and :meth:`read_back` (a consistent read of a step's item through its model).
    """

    tables: ClassVar[tuple[type, ...]] = ()
    retries: ClassVar[int] = 3
    #: Whether the models have a version, created_at and updated_at to check.
    versioned: ClassVar[bool] = True
    #: Whether every model has a ``before_save`` hook, so that patches change and save the whole item (ADR 0057).
    whole: ClassVar[bool] = False

    def __init__(self) -> None:
        super().__init__()
        self.context = contextvars.copy_context()
        self.client = testing.memory_client(
            tables=self.tables,
            timeout=0.05,
            # No delays, and no retry budget: the faults decide how many attempts fail, and a
            # budget spent by earlier steps would end later calls' retries early.
            retry=dynamoxy.RetryPolicy(
                max_attempts=self.retries,
                base_delay=0,
                max_delay=0,
                throttle_base_delay=0,
                throttle_max_delay=0,
                budget=None,
            ),
            logging=dynamoxy.LoggingConfig(enabled=False),
        )
        if self.whole:
            self.client.hook("before_save")(lambda instance, context: None)
        # Timestamps from a clock that never goes back, as check_written() expects: the system's may,
        # when it is set right in between two writes.
        started, ticks = datetime.now(UTC), time.monotonic()
        self.client._utcnow = lambda: started + timedelta(seconds=time.monotonic() - ticks)
        self.reference: dict[Any, Any] = {}
        self.race: Any = None
        self.race_items: dict[Any, dict[str, Any]] = {}  # the items after the race
        self.fault: str | None = None
        self.counter = 0
        self.cancel_planned = False  # whether the last cancellation came once the write was planned
        self.cancel_answered = False  # whether it came after the write was answered, as its item was read back
        # The values a create/put/save that settles an earlier write stores, by operation (id).
        self.merged: dict[int, Any] = {}
        self.holdings: dict[int, Holding] = {}  # by step (id), as the operation was called
        self.found: dict[int, Pending] = {}  # the pending write that an operation settles, by operation (id)

    def teardown(self) -> None:
        try:
            self.run(self.client.close())
        finally:
            loops.end_tasks()

    def run[T](self, awaitable: Awaitable[T]) -> T:
        async def wrapped() -> T:
            return await awaitable

        return loops.run(wrapped(), context=self.context)

    async def scoped[T](self, awaitable: Awaitable[T]) -> T:
        """Awaits with the client as the current one (``dynamoxy.use``), for calls that pass none."""
        with dynamoxy.use(self.client):
            return await awaitable

    def label(self, what: str) -> str:
        self.counter += 1
        return f"{what}#{self.counter}"

    # ---- what subclasses describe -------------------------------------------------------------

    async def items(self) -> tuple[dict[Any, dict[str, Any]], dict[str, dict[str, Any]]]:
        raise NotImplementedError

    def value_of(self, item: dict[str, Any]) -> Any:
        raise NotImplementedError

    async def check_store(self, reference: Reference) -> None:
        raise NotImplementedError

    async def read_back(self, step: Any) -> Any:
        raise NotImplementedError

    def valid(self, reference: Reference) -> bool:
        """Whether a state is allowed (unique values held once)."""
        return True

    # ---- the stored state ---------------------------------------------------------------------

    async def actual(self) -> dict[Any, Any]:
        items, _ = await self.items()
        return {key: self.value_of(item) for key, item in items.items()}

    @staticmethod
    def versions_of(items: Mapping[Any, dict[str, Any]]) -> Versions:
        return {key: item.get("version") for key, item in items.items()}

    # ---- running operations -------------------------------------------------------------------

    def attempt(self, operation: Operation) -> None:
        self.run(self._attempt(operation))

    def predict(
        self, operation: Operation, reference: Reference, versions: Versions, *, settling: str | None = None
    ) -> Outcome:
        """The expected outcome; ``settling`` (see :meth:`settling`) when it settles an earlier write."""
        saved = [step for step in operation.steps if step.kind in ("put", "save") and step.held is not None]
        for step in saved:
            step.held.behind = self.still_behind(step)
        if any(step.held.behind for step in saved):
            predicted = operation.predict(reference, versions, self.valid)
            errors = predicted.errors if isinstance(predicted, Fails) else ()
            return Fails((*BEHIND.errors, *errors), BEHIND.why)
        if settling == "nothing":
            return Ok(dict(reference))
        if settling == "canceled":
            predicted = operation.predict(reference, versions, self.valid)
            errors = predicted.errors if isinstance(predicted, Fails) else ()
            if self.any_mixed(operation):  # it reads the item then, before the transaction is sent
                errors += MIXED.errors
            return Fails((dynamoxy.TransactionCanceledError, *errors), "a pending update of the instance was applied")
        if settling == "refused":
            predicted = operation.predict(reference, versions)
            errors = predicted.errors if isinstance(predicted, Fails) else ()
            return Fails(
                (dynamoxy.ConditionalCheckFailedError, *errors), "a pending put was applied, and changed since"
            )
        if settling == "write":
            # The instance's own earlier write is stored (ADR 0066): a put()/save(), or a create()
            # of values changed since, writes the item it left with the instance's other changes on top;
            # another update than the earlier one applies on that item, and so does a delete.
            step = operation.steps[0]
            if step.kind == "update" and self.is_mixed(step, self.viewed(step, self.found[id(operation)])):
                return MIXED
            if step.kind in ("update", "delete"):
                return dataclasses.replace(step, version=None).predict(reference, versions)
            return dataclasses.replace(step, kind="put", values=self.merged[id(operation)]).predict(reference, versions)
        predicted = operation.predict(reference, versions, self.valid)
        if self.any_mixed(operation):
            return Fails((*MIXED.errors, *(predicted.errors if isinstance(predicted, Fails) else ())), MIXED.why)
        return predicted

    @staticmethod
    def pending_holders(operation: Operation) -> list[tuple[Any, Held]]:
        """The steps whose held instance keeps an unknown outcome: of a write alone, or of a transaction (ADR 0046)."""
        if not operation.transaction and len(operation.steps) != 1:
            return []
        holders = []
        for step in operation.steps:
            if step.held is None:
                continue
            if step.kind == "delete" or schema_of(type(step.held.instance)).write_ids:
                holders.append((step, step.held))
        return holders

    @classmethod
    def pending_holder(cls, operation: Operation) -> Held | None:
        """The held instance of a write alone, which settles its pending writes."""
        if operation.transaction:
            return None
        holders = cls.pending_holders(operation)
        return holders[0][1] if holders else None

    def saves(self, step: Any) -> bool:
        """Whether a step is a ``patch()`` that saves the item, which writes nothing when nothing changes."""
        return self.whole and step.kind == "update" and step.patches and bool(step.chosen)

    def call_of(self, step: Any) -> Any:
        if self.saves(step):
            return ("patch", frozenset(step.chosen))
        return (step.chosen, step.upsert) if step.kind == "update" else None

    # ---- the rule (ADR 0066) ------------------------------------------------------------------

    def hold(self, operation: Operation) -> None:
        """Notes what the instances of ``operation`` hold as it is called."""
        self.holdings.clear()
        for step in operation.steps:
            if step.instance is None:
                continue
            state = schema_of(type(step.instance)).state(step.instance)
            base = state.last if state is not None else None
            was = self.read_as(step, base or {})
            held = comparable(step.instance.__dict__)  # without the fields that a projection left out
            now = {name: held[name] for name in was if name in held}
            read = state.read if state is not None and state.partial is not None else None
            left = step.held.left if step.held is not None and base is None else None
            self.holdings[id(step)] = Holding(now, was, base, read, left)

    def read_as(self, step: Any, item: Mapping[str, Any]) -> dict[str, Any]:
        """The values, by field, that the ``item`` of a step reads as, also when it lacks some."""
        raise NotImplementedError

    def values_from(self, step: Any, fields: Mapping[str, Any]) -> Any:
        """The item of a step as the reference model holds it, from its values by field."""
        raise NotImplementedError

    def entry_of(
        self, step: Any, *, made_on: tuple[Pending, ...] = (), item: Any = None, guarded: bool = False
    ) -> Pending:
        """The write that a step makes, as its instance keeps it pending when it is cut."""
        holding = self.holdings.get(id(step))
        sets = partly = None
        if step.kind == "update":
            sets = frozenset(action.attribute for action in step.chosen)
            partly = frozenset(action.attribute for action in step.chosen if action.changes_part)
        return Pending(
            family(step.kind),
            item,
            self.call_of(step),
            then=holding.now if holding is not None else {},
            base=holding.base if holding is not None else None,
            guarded=guarded,
            sets=sets,
            partly=partly or frozenset(),
            made_on=made_on,
            checked=getattr(step, "version", None) is not None or bool(made_on),
            token=getattr(step, "token", None),
        )

    def kept(self, step: Any, writes: Sequence[Pending], *, address: bool = True) -> dict[str, Any]:
        """The application's changes that stay in the instance of a step, on top of the item that ``writes`` left.

        Those that none of them stored: a put stores the whole item, an update what it sets, unless that was assigned
        again since it was called. An instance that was never read nor written is an ``address`` to an update. Of one
        whose item was deleted, only what was assigned since then is a change.
        """
        holding = self.holdings[id(step)]
        now, unsaved = holding.now, holding.unsaved
        if address and holding.base is None and all(write.sets is not None for write in writes):
            # But a cut put gave it values: what was assigned since is a change.
            pending = step.held.pending if step.held is not None else []
            if holding.left is None and all(entry.sets is not None or entry.kind == "delete" for entry in pending):
                return {}
            fields = holding.since_deleted
            for entry in (*(entry for entry in pending if entry.kind != "delete"), *writes):
                may = now.keys() if entry.sets is None else entry.sets & now.keys()
                later = {name for name in may if now[name] != entry.then.get(name)}
                fields = (fields | later) - (set(may) - later if entry in writes else set())
            return {name: now[name] for name in fields}
        kept, stored = set(unsaved), set[str]()
        for write in writes:
            fields = set(now) if write.sets is None else write.sets & now.keys()
            later = {name for name in fields if now[name] != write.then.get(name)}
            if write.sets is None:
                assert write.item is not None
                item = self.read_as(step, write.item)
                later = {name for name in later if now[name] != item[name]}
            if write.base is not holding.base:  # what another item gave it since is no change
                later &= unsaved
            kept |= later
            stored |= fields - later
        return {name: now[name] for name in kept - stored}

    def viewed(self, step: Any, found: Pending) -> Holding | None:
        """What the write of a step is made on when its call finds an earlier write: that one's item and the changes."""
        if id(step) not in self.holdings or found.item is None:
            return None
        item = self.read_as(step, found.item)
        return Holding(item | self.kept(step, (found, *found.made_on)), item, found.item)

    def is_mixed(self, step: Any, holding: Holding | None) -> bool:
        """Whether an update changes a part of a value that the application changed too: neither would be both.

        Not when the instance holds what the update makes of its item: that is one change, made in both places.
        """
        if step.kind != "update" or holding is None or (holding.base is None and holding.left is None):
            return False
        after = self.values_from(step, holding.was)
        for action in step.chosen:
            after = action.apply(after)
        fields = self.fields_of(after)
        changed = holding.unsaved if holding.base is not None else holding.since_deleted
        parts = {action.attribute for action in step.chosen if action.changes_part} & changed
        return any(holding.now[name] != fields[name] for name in parts)

    def any_mixed(self, operation: Operation) -> bool:
        return any(self.is_mixed(step, self.holdings.get(id(step))) for step in operation.steps)

    def refuses_landed(self, step: Any, held: Held, current: dict[str, Any] | None) -> bool:
        """Whether the condition of a write fails since ``current`` is what a pending write of its instance left.

        An update requires that no pending update did, nor a put whose item the instance does not show. A put() or
        save() requires that no pending write did once an update is pending (a put may have settled the update).
        The condition names their write ids, which another application's change of the item may leave.
        """
        written = current.get("_wid") if current is not None else None
        landed = [p for p in held.pending if p.item is not None and p.item.get("_wid") == written]
        if step.kind == "update":
            return any(not p.late and (p.kind == "update" or self.is_unseen(step, p)) for p in landed)
        return step.kind in ("put", "save") and bool(landed) and any(p.kind == "update" for p in held.pending)

    def is_unseen(self, step: Any, put: Pending) -> bool:
        """Whether the instance of a step does not show what its pending ``put`` left."""
        assert put.item is not None
        now, item = self.holdings[id(step)].now, self.read_as(step, put.item)
        later = any(now[name] not in (item[name], put.then[name]) for name in now)
        return bool(put.made_on) or (put.base is None and later)

    def settling(self, operation: Operation, items: Mapping[Any, dict[str, Any]]) -> str | None:
        """Whether the operation finds one of its instance's pending writes stored (ADR 0066).

        ``"nothing"``: it returns as the earlier write left the item (a create or save of the
        values it stored, the same update again, a delete of an item that is gone, a repeat of a write by
        key with a token that was applied); ``"write"``: it writes on the item the earlier write
        left (a create/put/save writes that item with the instance's other changes, :attr:`merged`);
        ``"refused"``: its condition names the write id of an earlier put, which cannot be settled as another
        application changed that put's item since, or its values were not made from what it would replace;
        ``None``: it finds no pending write of its own.
        """
        self.merged.pop(id(operation), None)
        self.found.pop(id(operation), None)
        if operation.transaction:
            # A transaction settles nothing: one that finds an earlier update of its instance
            # stored is canceled.
            if any(
                self.refuses_landed(step, held, items.get(step.key)) for step, held in self.pending_holders(operation)
            ):
                return "canceled"
            return None
        if getattr(operation.steps[0], "replayed", False):
            return "nothing"
        held = self.pending_holder(operation)
        if held is None:
            return None
        step = operation.steps[0]
        current = items.get(step.key)
        kind = family(step.kind)
        if kind == "delete" and current is None:
            return "nothing" if any(p.kind == "delete" for p in held.pending) else None
        matches = [p for p in held.pending if p.left(current)]
        if current is None:
            return None
        if not matches:
            return "refused" if self.refuses_landed(step, held, current) else None
        match = matches[-1]
        if (
            step.kind in ("put", "save")
            and not self.refuses_landed(step, held, current)
            and not step.stale_guards(self.reference)
            and (step.kind == "put" or step.version == current.get("version"))
        ):
            # Nothing tells it of the earlier write (as the guards of unique values that it changed
            # would): a put() checks no version, and an instance that
            # took what that write left (cut in what came after it) holds its version. Another write.
            return None
        self.found[id(operation)] = match
        if kind == "delete":
            return "write"
        if step.kind == "update":
            token = getattr(step, "token", None)
            another = None not in (match.token, token) and match.token != token
            return "nothing" if not (match.late or another) and match.call == self.call_of(step) else "write"
        now, item = self.holdings[id(step)].now, self.read_as(step, current)
        if match.sets is None and (step.kind == "create" or not match.guarded):
            if all(now[name] in (item[name], match.then[name]) for name in now):
                return "nothing"
        elif match.sets is not None and self.is_doubtful(step, held, match, item):
            self.found.pop(id(operation))
            return "refused"
        self.merged[id(operation)] = self.values_from(
            step, item | self.kept(step, (match, *match.made_on), address=False)
        )
        return "write"

    def is_doubtful(self, step: Any, held: Held, update: Pending, item: Mapping[str, Any]) -> bool:
        """Whether a put on the ``item`` that a cut update left may undo something: its values are not made from it."""
        holding = self.holdings[id(step)]
        kept = self.kept(step, (update, *update.made_on), address=False)
        differs = {name for name, value in holding.now.items() if value != item[name]}
        versioned = schema_of(type(step.instance)).version_field is not None
        doubtful: set[str] = set()
        if holding.base is None:
            if versioned and kept.keys() & differs:
                return True
            whole: dict[str, bool] = {}
            for write in itertools.takewhile(lambda one: one.sets is not None, (update, *update.made_on)):
                whole = {name: name not in write.partly for name in write.sets or ()} | whole
            doubtful = {name for name in holding.unsaved - kept.keys() if not whole.get(name, True)}
            if update.base is not None:
                doubtful |= holding.unsaved & whole.keys()
        if not versioned or not update.checked:
            # Of another update, cut after it, nothing tells whether it was applied before it.
            for later in held.pending[held.pending.index(update) + 1 :]:
                doubtful |= {name for name in kept if name in (later.sets or ()) and kept[name] == later.then[name]}
        return bool(doubtful & differs)

    def fields_of(self, values: Any) -> dict[str, Any]:
        """The fields of an item's ``values``."""
        return {field.name: getattr(values, field.name) for field in dataclasses.fields(values)}

    async def _attempt(self, operation: Operation) -> None:
        before_items, _ = await self.items()
        race, fault = self.race, self.fault
        self.race = self.fault = None
        initial = self.reference
        self.cancel_planned = self.cancel_answered = False
        self.hold(operation)
        settling = self.settling(operation, before_items)
        planned = self.predict(operation, initial, self.versions_of(before_items), settling=settling)
        raced = written = False
        remove: Callable[[], None] | None = None

        if race is not None:

            async def race_after_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
                nonlocal raced, written
                if request.operation in WRITES:
                    written = True
                response = await call_next(request)
                # After a read the operation plans with, before it writes anything.
                if request.operation == "GetItem" and not written and not raced:
                    raced = True
                    assert remove is not None
                    remove()
                    await self.run_race(race)
                return response

            remove = self.client.use(race_after_read)
        if fault is not None and fault in CANCELS:
            remove = self.client.use(self.cancelling(fault, settling))
        elif fault is not None:
            self.inject(fault)
        snapshots = [self.snapshot(instance) for instance in operation.instances]
        error: BaseException | None = None
        try:
            if operation.transaction:
                transaction = self.client.transaction()
                for step in operation.steps:
                    step.add_to(transaction, self)
                await transaction.commit()
            else:
                await operation.steps[0].run(self)
        except Exception as caught:
            error = caught
        except asyncio.CancelledError as caught:
            current = asyncio.current_task()
            assert current is not None
            current.uncancel()
            error = caught
        finally:
            if remove is not None and not raced:
                remove()
            store = self.client.store
            assert store is not None
            store.clear_faults()
        if raced:
            # The operation read before the other writer wrote: it may fail as the state it read
            # says it should (changing nothing), and otherwise must act on the state after it.
            before_items = self.race_items
            settling = self.settling(operation, before_items)
            expected = self.predict(operation, self.reference, self.versions_of(before_items), settling=settling)
            also = planned.errors if isinstance(planned, Fails) else ()
            # Nothing to write in the state it read (a delete of a missing item): it may also
            # have happened before the other writer's write.
            nothing = error is None and isinstance(planned, Ok) and planned.after == initial
            if nothing and await self.actual() == self.reference:
                expected = Ok(self.reference)
                if self.saves(operation.steps[0]):  # its instance is the item as it was before that write
                    settling = "before"
            await self.settle(
                operation,
                expected,
                error,
                raced=True,
                snapshots=snapshots,
                also=also,
                before_items=before_items,
                settled=settling,
            )
        else:
            await self.settle(
                operation,
                planned,
                error,
                fault=fault,
                snapshots=snapshots,
                before_items=before_items,
                settled=settling,
            )

    async def run_race(self, race: Any) -> None:
        """Makes the other writer's write, checks it, and moves the reference on."""
        operation, holdings = Operation([race]), self.holdings
        self.holdings = {}
        self.hold(operation)
        before_items, _ = await self.items()
        settling = self.settling(operation, before_items)
        expected = self.predict(operation, self.reference, self.versions_of(before_items), settling=settling)
        snapshots = [self.snapshot(instance) for instance in operation.instances]
        error: Exception | None = None
        try:
            await race.run(self)
        except Exception as caught:
            error = caught
        await self.settle(operation, expected, error, before_items=before_items, snapshots=snapshots, settled=settling)
        self.race_items, _ = await self.items()
        self.holdings = holdings

    # ---- delete_many() --------------------------------------------------------------------------

    def attempt_many(self, repository: Any, steps: list[Any], *, concurrency: int = 4, most: int = 100) -> None:
        """``repository.delete_many()`` of the targets of ``steps`` (deletes of distinct items).

        ``most``: the operations of a transaction, to have several of them for a few items.
        """
        limit, _deleting._MAX_OPERATIONS = _deleting._MAX_OPERATIONS, most
        try:
            self.run(self._attempt_many(repository, steps, concurrency))
        finally:
            _deleting._MAX_OPERATIONS = limit

    async def _attempt_many(self, repository: Any, steps: list[Any], concurrency: int) -> None:
        race, fault = self.race, self.fault
        self.race = self.fault = None
        before_items, _ = await self.items()
        initial = self.reference
        planned = self.predict_each(steps, before_items)
        raced = False
        racing: asyncio.Task[Any] | None = None
        written = asyncio.Event()
        remove: Callable[[], None] | None = None
        if race is not None:

            async def race_before_write(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
                nonlocal raced, racing
                if racing is asyncio.current_task():
                    return await call_next(request)  # the other writer's own
                if request.operation in WRITES and not raced:  # every item of the first request was planned
                    raced, racing = True, asyncio.current_task()
                    try:
                        await self.run_race(race)
                    finally:
                        racing = None
                        written.set()
                elif raced:  # the other transactions of the call wait, so that the race is checked by itself
                    await written.wait()
                return await call_next(request)

            remove = self.client.use(race_before_write)
        if fault is not None and fault in CANCELS:
            remove = self.client.use(self.cancelling(fault, None))
        elif fault is not None:
            self.inject(fault)
        snapshots = {step.key: self.snapshot(step.instance) for step in steps if step.instance is not None}
        error: BaseException | None = None
        deleted = 0
        try:
            deleted = await repository.delete_many([step.target() for step in steps], concurrency=concurrency)
        except (Exception, asyncio.CancelledError) as caught:
            error = caught
        finally:
            if remove is not None:
                remove()
            store = self.client.store
            assert store is not None
            store.clear_faults()
        expected = self.predict_each(steps, self.race_items) if raced else planned
        what = f"delete_many({steps}) (fault={fault}, raced={raced})"
        event(f"delete_many{' raced' if raced else ''}{' fault' if fault else ''}: {type(error).__name__}")
        reported: dict[Any, dynamoxy.FailedDelete] = {}
        if isinstance(error, dynamoxy.ItemsNotDeletedError):
            for failed in error.failed:
                (reported_step,) = [step for step in steps if self.is_target(step, failed)]
                reported[reported_step.key] = failed
            assert error.deleted == len(steps) - len(reported), f"{what}: {error!r}"
        elif isinstance(error, asyncio.CancelledError):
            assert fault in CANCELS, f"{what} was cancelled without a cancellation"
        else:
            assert error is None, f"{what} raised {error!r}"
            assert deleted == len(steps), what
        actual = await self.actual()
        after = dict(self.reference)
        for step, first, then in zip(steps, planned, expected, strict=True):
            key = step.key
            gone = key not in actual
            failure = reported.get(key)
            if gone and key in self.reference:
                assert isinstance(then, Ok), f"{what} deleted {step}: {then.why}"
                del after[key]
            unknown = failure is not None and isinstance(failure.error, dynamoxy.WriteOutcomeUnknownError)
            if failure is not None:
                refusals = tuple(e for outcome in (first, then) if isinstance(outcome, Fails) for e in outcome.errors)
                assert fault is not None or isinstance(failure.error, refusals), f"{what} reports {failure.error!r}"
                assert unknown or not gone or key not in self.reference, f"{what} deleted {step}, and reports it"
            elif not isinstance(error, asyncio.CancelledError):
                assert gone or (raced and key not in initial), f"{what} says that it deleted {step}"
                assert isinstance(then, Ok) or (raced and isinstance(first, Ok)), f"{what} should not delete {step}"
            if step.held is None:
                continue
            entry = Pending("delete", None)
            if isinstance(error, asyncio.CancelledError):
                self.keep_many(step, entry, gone=gone and key in self.reference, what=what)
                step.held.cut_delete()
            elif unknown:
                step.held.pending = [*step.held.pending, entry][-PENDING_WRITES:]
            elif failure is None:
                assert not step.instance.is_loaded, f"{what}: a deleted instance is no longer loaded"
                step.held.pending = [entry] if error is not None else []
                step.held.end()
            if failure is not None:
                assert self.snapshot(step.instance) == snapshots[key], f"{what} reports {step}, and changed it"
            assert is_behind(step.instance) == self.still_behind(step), f"{what}: may {step} be saved?"
        await self.check_store(after)
        self.reference = after

    @staticmethod
    def is_target(step: Any, failed: dynamoxy.FailedDelete) -> bool:
        """Whether ``failed`` reports ``step``."""
        if step.instance is not None:
            return failed.target is step.instance
        return repr(failed.target) == repr(step.target())

    @staticmethod
    def keep_many(step: Any, entry: Pending, *, gone: bool, what: str) -> None:
        """A delete of a held instance in a ``delete_many()`` that was cut.

        The next one has to find what the cut one deleted. Of an item that is stored, only the library knows whether
        its delete was sent.
        """
        state = schema_of(type(step.instance)).state(step.instance)
        kept = [write.mode for write in state.pending or ()] if state is not None else []
        sent = kept.count("delete") > sum(pending.kind == "delete" for pending in step.held.pending)
        assert not gone or "delete" in kept, f"{what} was cut, and {step} does not know of its delete"
        if kept == ["delete"]:  # it was told that the item is gone, which ends what was pending
            step.held.pending, step.held.behind = [entry], set()
        elif sent:
            step.held.pending = [*step.held.pending, entry][-PENDING_WRITES:]

    def predict_each(self, steps: list[Any], items: Mapping[Any, dict[str, Any]]) -> list[Outcome]:
        """What the ``delete()`` alone of each step would do."""
        outcomes = []
        for step in steps:
            operation = Operation([step])
            settling = self.settling(operation, items)
            outcomes.append(self.predict(operation, self.reference, self.versions_of(items), settling=settling))
        return outcomes

    def cancelling(self, fault: str, settling: str | None) -> dynamoxy.Middleware:
        """Middleware that cancels the operation's task before its n-th call is sent, or after it answered.

        It notes in ``cancel_planned`` whether the write was planned when it cancelled it: its
        request (or an earlier one) was a write, not a read the planning made first. The first write
        of an operation that settles an earlier one is refused, which is how it finds that one: only
        the next is its own. ``cancel_answered``: whether a write was applied and answered before.
        """
        _, when, _, nth = fault.split("_")
        target = int(nth)
        calls = sent = 0
        found = 1 if settling in ("nothing", "write") else 0
        wrote = False

        async def cancel(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal calls, sent, wrote
            calls += 1
            hit = calls == target
            if hit:
                self.cancel_planned = wrote or sent > found or request.operation in WRITES
                self.cancel_answered = wrote
            sent += request.operation in WRITES
            if hit and when == "before":
                current = asyncio.current_task()
                assert current is not None
                current.cancel()
                await asyncio.sleep(0)
            response = await call_next(request)
            wrote = wrote or request.operation in WRITES
            if hit and when == "after":
                current = asyncio.current_task()
                assert current is not None
                current.cancel()
                await asyncio.sleep(0)
            return response

        return cancel

    async def settle(self, operation: Operation, *args: Any, **options: Any) -> None:
        """Checks what ``operation`` did (:meth:`_settle`), and which instances may be saved after it."""
        await self._settle(operation, *args, **options)
        for step in operation.steps:
            if step.held is not None:
                expected, behind = self.still_behind(step), is_behind(step.instance)
                assert behind == expected, f"{step!r}: may it be saved, as {expected!r} says, not {behind!r}?"

    async def _settle(
        self,
        operation: Operation,
        expected: Outcome,
        error: BaseException | None,
        *,
        before_items: dict[Any, dict[str, Any]],
        fault: str | None = None,
        raced: bool = False,
        snapshots: list[Any] | None = None,
        also: tuple[type[BaseException], ...] = (),
        settled: str | None = None,
    ) -> None:
        """Checks what ``operation`` did against ``expected``, and moves the reference on.

        ``settled``: the operation settles its instance's own earlier write (ADR 0044, :meth:`settling`).
        """
        before = self.reference
        holders = self.pending_holders(operation)
        if settled:
            event(f"{operation.kind} settled its earlier write ({settled}): {type(error).__name__ if error else 'ok'}")
        what = f"{operation!r} (fault={fault}, raced={raced})"
        event(
            f"{operation.kind}{' raced' if raced else ''}{' fault' if fault else ''}: "
            f"{type(error).__name__ if error else 'ok'}"
        )
        if error is None:
            assert isinstance(expected, Ok), f"{what} succeeded, but should fail: {getattr(expected, 'why', '')}"
            await self.check_store(expected.after)
            self.reference = dict(expected.after)
            await self.check_written(operation, before_items, snapshots, raced=raced, settled=settled)
            for step, held in holders:
                self.end_pending(step, held, self.found.get(id(operation)), settled)
            return
        if isinstance(error, asyncio.CancelledError):
            assert fault in CANCELS, f"{what} was cancelled without a cancellation: {error!r}"
            # Cut before the write was sent, or after: applied as a whole, or not at all.
            actual = await self.actual()
            if isinstance(expected, Ok) and actual == expected.after:
                self.reference = dict(expected.after)
            else:
                assert actual == before, f"{what}: neither applied nor unchanged after a cancellation: {actual}"
            await self.check_store(self.reference)
            await self.check_cancelled(operation, snapshots, settled)
            if self.cancel_planned:
                await self.keep_pending(holders, operation, before_items, settled, before, expected)
            return
        if isinstance(error, dynamoxy.WriteOutcomeUnknownError):
            assert fault is not None, f"{what}: an unknown outcome without a fault: {error!r}"
            actual = await self.actual()
            if isinstance(expected, Ok) and actual == expected.after:
                if actual != before and error.operation == "TransactWriteItems":
                    assert not operation.settles, f"{what}: applied, and its write id should settle {error!r}"
                self.reference = dict(expected.after)
            else:
                assert actual == before, f"{what}: neither applied nor unchanged after {error!r}: {actual}"
            await self.check_store(self.reference)
            self.check_unchanged(operation, snapshots, error)
            await self.keep_pending(holders, operation, before_items, settled, before, expected)
            return
        allowed: tuple[type[BaseException], ...] = (expected.errors if isinstance(expected, Fails) else ()) + also
        for step in operation.steps:
            tolerated = getattr(step, "tolerated", None)
            if tolerated is not None:
                allowed += tolerated(before)
        if fault is not None:
            allowed += (dynamoxy.ThrottlingError, dynamoxy.TransportError)
            if fault == "conflict":  # it cancels a transaction, whose only failed reason it is
                conflict = isinstance(error, dynamoxy.TransactionCanceledError) and error.retryable
                allowed += (dynamoxy.TransactionCanceledError,) if conflict else ()
        if raced and (
            operation.transaction
            or any(step.upsert and step.held is not None for step in operation.steps)
            or any(getattr(step, "token", None) is not None for step in operation.steps)
        ):
            # A transaction cannot plan again (a write with a token is one), nor can an upsert of
            # a loaded instance: their conditions fail, and the caller retries.
            allowed += (dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError)
        if not isinstance(error, allowed):
            why = expected.why if isinstance(expected, Fails) else "it should succeed"
            raise AssertionError(f"{what} raised {error!r}; expected: {why}") from error
        await self.check_store(before)
        self.check_unchanged(operation, snapshots, error)

    def end_pending(self, step: Any, held: Held, found: Pending | None, settled: str | None) -> None:
        """What stays pending once a write of a held instance answered: nothing, but for two cases.

        One that found its call applied already wrote nothing, and the other writes may still be on
        their way. So may they after an update with a token, which may be a repeat of an
        earlier request; not a delete, since only an item that is gone tells of it.
        """
        pending = [entry for entry in held.pending if entry is not found]
        if step.kind == "delete":
            pending = []  # the item is gone
        elif getattr(step, "token", None) is not None:
            pending = [entry for entry in pending if entry.kind != "delete"]
        elif settled != "nothing":
            pending = self.late(step, pending)
        held.pending = pending

    @staticmethod
    def late(step: Any, pending: list[Pending]) -> list[Pending]:
        """What is left of ``pending`` once a later write was answered: updates that no version refuses may come."""
        schema = schema_of(type(step.instance))
        if schema.version_field is not None or not schema.write_ids:
            return []
        updates = (entry for entry in pending if entry.kind == "update" and entry.call[0] != "patch")
        return [dataclasses.replace(entry, late=True) for entry in updates]

    async def keep_pending(
        self,
        holders: list[tuple[Any, Held]],
        operation: Operation,
        before_items: Mapping[Any, dict[str, Any]],
        settled: str | None,
        before: Reference,
        expected: Outcome,
    ) -> None:
        """Writes of held instances whose outcome is unknown: their next writes may settle them.

        Also one that was applied and cut in what came after it, whose caller was not told
        (``cancel_answered``, #449). Its instance may hold what it left: what changes from then on is a
        change since the pending writes. In a transaction, an instance whose item was not read back
        does not hold it. Of the writes that were pending before, a transaction that was applied
        ends all, as does a delete with a token; an update with one, which may be a repeat of an
        earlier one, ends the deletes.
        """
        if not holders:
            return
        items, _ = await self.items()
        for step, held in holders:
            if writes_nothing(step):
                continue  # there is nothing to settle
            if self.saves(step) and isinstance(expected, Ok) and expected.after.get(step.key) == before.get(step.key):
                continue  # nor when the item holds the patch's values already
            after = items.get(step.key)
            applied = after if after != before_items.get(step.key) else None
            token = getattr(step, "token", None)
            if self.cancel_answered and step.kind == "delete" and (operation.transaction or token is not None):
                held.pending = []
            elif self.cancel_answered and operation.transaction:
                held.pending = self.late(step, held.pending)
            elif self.cancel_answered and token is not None:
                held.pending = [entry for entry in held.pending if entry.kind != "delete"]
            found = self.found.get(id(operation)) if settled == "write" else None
            entry = self.entry_of(
                step,
                item=applied,
                made_on=(found, *found.made_on) if found is not None else (),
                guarded=step.kind == "create" and settled == "write",
            )
            held.pending = [*held.pending, entry][-PENDING_WRITES:]

    def snapshot(self, instance: Any) -> Any:
        return (as_dict(instance), instance.is_loaded)

    def changes(self, operation: Operation, step: Any, settled: str | None) -> dict[str, Any]:
        """What the instance of a step that was answered holds on top of its item: the changes it did not store."""
        if step.kind != "update":
            return {}
        entry, found = self.entry_of(step), self.found.get(id(operation))
        if settled == "nothing":  # it answers for the earlier one: what that changed a part of was assigned since
            assert entry.sets is not None
            entry = dataclasses.replace(entry, sets=entry.sets - entry.partly)
        elif found is not None:
            return self.kept(step, (entry, found, *found.made_on))
        return self.kept(step, (entry,))

    def still_behind(self, step: Any) -> set[str]:
        """Why the instance of a step may not be saved now: a field that was given the stored value is no reason."""
        if not step.held.behind - {"unread"}:
            return set(step.held.behind)
        state = schema_of(type(step.instance)).state(step.instance)
        was = self.read_as(step, (state.last if state is not None else None) or {})
        now = {name: step.instance.__dict__.get(name) for name in was}
        return {name for name in step.held.behind if name == "unread" or now[name] != was[name]}

    def falls_behind(self, operation: Operation, step: Any, item: Mapping[str, Any], settled: str | None) -> set[str]:
        """The changes that an answered step leaves in its instance and that are not made from its ``item`` (ADR 0066).

        The update of an instance that holds no version checks none: another writer may have changed the field since.
        Without a version nothing ever checks it. Such a change stays one until it is replaced or stored.
        """
        if step.kind != "update":
            return set()
        now = self.read_as(step, item)
        changes = {name for name, value in self.changes(operation, step, settled).items() if value != now[name]}
        earlier = changes & step.held.behind if step.held is not None else set()
        holding = self.holdings[id(step)]
        schema = schema_of(type(step.instance))
        if holding.read is not None:
            changes = {name for name in changes if schema.fields[name].attribute in holding.read}
        if schema.version_field is None:
            return earlier | {name for name in changes if not self.is_own(step, name, now[name])}
        if holding.base is None and changes and settled is None:
            # Assigned since a cut put, which need not have made this item.
            return earlier if self.is_made_by_a_put(step, now) else earlier | changes
        if settled is not None or holding.base is None or self.entry_of(step).checked:
            return earlier
        return earlier | {name for name in changes if holding.was[name] != now[name]}

    def is_made_by_a_put(self, step: Any, now: Mapping[str, Any]) -> bool:
        """Whether a pending put left the item that a step updated, which reads as ``now``."""
        sets = {name for write in step.held.pending for name in write.sets or ()}
        sets |= self.entry_of(step).sets or set()
        puts = [self.read_as(step, write.item) for write in step.held.pending if write.sets is None and write.item]
        return any(all(put[name] == now[name] or name in sets for name in now) for put in puts)

    def is_own(self, step: Any, name: str, stored: Any) -> bool:
        """Whether a step's instance was given the ``stored`` value of a field, or a write of it may have left it."""
        holding = self.holdings[id(step)]
        values = [holding.was[name]] if holding.base is not None else []
        found = [one for write in step.held.pending for one in (*write.made_on, write)] if step.held is not None else []
        if holding.base is None and all(write.sets is not None for write in found):
            return True  # its item was deleted: nothing is known of the field
        for write in found:
            if write.sets is None:
                values.append(write.then[name])
            elif name in write.sets:
                chosen = [action for action in write.call[0] if action.attribute == name]
                for value in list(values) if name in write.partly else [None]:
                    fields = self.values_from(step, {**holding.was, name: value})
                    for action in chosen:
                        fields = action.apply(fields)
                    values.append(self.fields_of(fields)[name])
        return stored in values

    async def check_cancelled(
        self, operation: Operation, snapshots: list[Any] | None, settled: str | None = None
    ) -> None:
        """After a cancellation: each instance is as it was, forgot its stored copy, or matches its item."""
        if snapshots is None:
            return
        items, _ = await self.items()
        steps = [step for step in operation.steps if step.instance is not None]
        for step, instance, snapshot in zip(steps, operation.instances, snapshots, strict=True):
            if step.kind == "delete" and step.held is not None:
                step.held.cut_delete()
            if self.snapshot(instance) == snapshot or (as_dict(instance) == snapshot[0] and not instance.is_loaded):
                continue
            if step.kind == "delete":
                assert not instance.is_loaded, f"{operation!r} cancelled: {instance!r} changed: {snapshot}"
                if step.held is not None:
                    step.held.behind = set()
                continue
            if step.held is not None:
                step.held.behind = self.falls_behind(operation, step, items[step.key], settled)
                if step.kind == "update" and self.versioned and self.cancel_answered and not operation.transaction:
                    # It holds what the update left of the item read before, which another writer may have changed.
                    step.held.behind |= {"unread"}
            stored = await self.read_back(step)
            assert stored is not None, f"{operation!r} cancelled: {instance!r} changed, and its item is gone"
            assert as_dict(instance) == as_dict(stored) | self.changes(operation, step, settled), (
                f"{operation!r} cancelled: {instance!r} is neither as it was ({snapshot}) nor its item"
            )

    def check_unchanged(self, operation: Operation, snapshots: list[Any] | None, error: BaseException) -> None:
        if snapshots is None:
            return
        for instance, snapshot in zip(operation.instances, snapshots, strict=True):
            assert self.snapshot(instance) == snapshot, (
                f"{operation!r} raised {error!r} and changed {instance!r}: {snapshot} -> {self.snapshot(instance)}"
            )

    async def check_written(
        self,
        operation: Operation,
        before_items: dict[Any, dict[str, Any]],
        snapshots: list[Any] | None,
        *,
        raced: bool = False,
        settled: str | None = None,
    ) -> None:
        """After a success: instances match their items and unsaved changes, versions changed and timestamps moved on.

        An operation that ``settled`` its earlier write with ``"nothing"`` to write left the item as it was;
        ``"before"``: it wrote nothing, for the item that another writer changed since.
        """
        if settled == "before":
            return
        items, _ = await self.items()
        instances = iter(zip(operation.instances, snapshots or [], strict=True))
        for step in operation.steps:
            before, after = before_items.get(step.key), items.get(step.key)
            if self.versioned and after is not None and step.kind != "delete":
                # A write takes its timestamp when it is planned, from the writer's clock: another
                # writer that writes between the planning and the write (a race, or another
                # process) may store a later one first, as DynamoDB keeps no time of its own.
                if not raced:
                    assert after["created_at"] <= after["updated_at"], f"{step!r}: created after it was updated"
                if before is not None and settled == "nothing":
                    assert after == before, f"{step!r} settled its earlier write, and wrote nothing"
                elif writes_nothing(step) or (
                    self.saves(step) and before is not None and self.value_of(before) == self.value_of(after)
                ):
                    assert after == before, f"{step!r} has nothing to write, and changed the item"
                elif before is not None:
                    assert after["version"] != before["version"], f"{step!r} did not change the version"
                    if not raced:
                        assert after["updated_at"] >= before["updated_at"], f"{step!r} moved updated_at back"
                    if step.kind == "update":
                        assert after["created_at"] == before["created_at"], f"{step!r} changed created_at"
            if step.instance is None:
                continue
            instance, (snapshot, _) = next(instances)
            if step.kind == "delete":
                assert not instance.is_loaded, f"{step!r}: a deleted instance is no longer loaded"
                if step.held is not None:
                    step.held.end()
                continue
            stored = await self.read_back(step)
            assert stored is not None
            mine, theirs = as_dict(instance), as_dict(stored) | self.changes(operation, step, settled)
            assert mine == theirs, f"{step!r}: the instance {mine} differs from its item and its changes {theirs}"
            assert instance.is_loaded
            if step.held is not None:
                step.held.behind = self.falls_behind(operation, step, after, settled) if after is not None else set()
            if self.versioned and snapshot["created_at"] is not None and step.kind != "create":
                assert instance.created_at == snapshot["created_at"], f"{step!r} changed created_at"

    def inject(self, fault: str) -> None:
        client = self.client
        match fault:
            case "lose_response":
                testing.inject_fault(client, lose_response=True)
            case "lose_then_throttle":
                # The write is applied and its response lost; every later attempt is throttled,
                # so that the outcome stays unknown.
                testing.inject_fault(client, lose_response=True)
                testing.inject_fault(client, error="throttling", times=self.retries)
            case "throttling":
                testing.inject_fault(client, error="throttling", times=self.retries)
            case "refuse_connection":
                testing.inject_fault(client, refuse_connection=True, times=2)
            case "timeout":
                testing.inject_fault(client, latency=0.2)
            case "conflict":
                testing.inject_fault(client, operation="TransactWriteItems", error="conflict", times=self.retries)
