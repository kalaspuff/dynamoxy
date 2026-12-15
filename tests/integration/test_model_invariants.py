"""Stateful property tests of the repository's invariants (issue #176).

Hypothesis's rule-based state machines run random sequences of model operations on the in-memory
backend: creates, puts, saves and updates of fresh, loaded, stale and partial instances, updates
and upserts by key, conditional deletes, transactions, races (another writer's write between the
read a write plans with and the write, through a middleware, as tests/integration/test_unique.py
does by hand) and faults (lost responses, throttling, refused connections, timeouts). After every
step they compare a raw scan of the table with a reference model of what should be stored:

* the items hold exactly the values the operations that succeeded wrote (counters count every
  increment once, sets every element);
* every unique value of every item has one guard item, which that item owns, and every guard
  belongs to an item that holds its value;
* every write changes the version, keeps ``created_at`` and moves ``updated_at`` on;
* a write that raised changed nothing, and left its instances as they were; a
  ``WriteOutcomeUnknownError`` (only after a fault) is settled by reading the table before the
  reference model follows;
* an instance after a successful write equals a consistent read of its item.

Each operation predicts its outcome from the reference model: one that succeeds where it should
fail, or fails where it should succeed (or with another error), is a violation too.

The normal suite runs a few examples of each machine; ``HYPOTHESIS_PROFILE=long`` runs thousands
(the scheduled fuzzing workflow does).
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime
from typing import Annotated, Any, ClassVar

from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, rule

import dynamoxy
from dynamoxy import Attr, Model, PydanticModel, field, partition_key, testing

LONG = os.environ.get("HYPOTHESIS_PROFILE") == "long"


def machine_settings(examples: int) -> settings:
    """``examples`` examples in the normal suite; the profile's (thousands) with ``HYPOTHESIS_PROFILE=long``."""
    return settings(
        max_examples=settings.default.max_examples if LONG else examples,
        stateful_step_count=50 if LONG else 25,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much],
    )


# ---- the models -----------------------------------------------------------------------------


class Member(Model, table="invariants-members"):
    """A versioned model with two unique fields (one optional), timestamps, a counter and a set."""

    member_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    handle: Attr[str | None] = field(default=None, unique=True)
    name: Attr[str] = field(default="")
    visits: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()


class PydanticMember(PydanticModel, table="invariants-pydantic-members"):
    """The same, as a pydantic model."""

    member_id: Annotated[str, dynamoxy.PartitionKey()]
    email: Annotated[str, dynamoxy.Unique()]
    handle: Annotated[str | None, dynamoxy.Unique()] = None
    name: str = ""
    visits: int = 0
    tags: set[str] = set()  # noqa: RUF012 - pydantic copies defaults
    created_at: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    updated_at: Annotated[datetime | None, dynamoxy.UpdatedAt()] = None
    version: Annotated[str | None, dynamoxy.Version()] = None


IDS = ("m1", "m2", "m3", "m4")
EMAILS = ("a@x", "b@x", "c@x")
HANDLES = (None, "h1", "h2")
NAMES = ("", "ann", "bo")
TAGS = ("t1", "t2", "t3")
#: Writes: a read after the first one is no longer one the operation plans with.
WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"})
FAULTS = ("lose_response", "lose_then_throttle", "throttling", "refuse_connection", "timeout", "conflict")


@dataclasses.dataclass(frozen=True)
class Values:
    """What a member item stores, as the reference model knows it."""

    email: str
    handle: str | None = None
    name: str = ""
    visits: int = 0
    tags: frozenset[str] = frozenset()

    def guards(self) -> set[str]:
        """The guard keys of the unique values (without the model's name)."""
        return {f"email#{self.email}", *([f"handle#{self.handle}"] if self.handle is not None else [])}


type Reference = dict[str, Values]
type Versions = dict[str, str | None]


def values_of(member: Any) -> Values | None:
    """The values of an instance (``None`` for a partial one, which does not hold them all)."""
    if is_partial(member):
        return None
    return Values(member.email, member.handle, member.name, member.visits, frozenset(member.tags))


def is_partial(member: Any) -> bool:
    state = dynamoxy.schema_of(type(member)).state(member)
    return state is not None and state.partial is not None


def stored_values(item: dict[str, Any]) -> Values:
    tags = item.get("tags")
    return Values(
        email=item["email"],
        handle=item.get("handle"),
        name=item.get("name", ""),
        visits=int(item.get("visits", 0)),
        tags=frozenset(tags) if tags else frozenset(),
    )


def taken(reference: Reference, member_id: str, values: Values) -> bool:
    """Whether another item holds a unique value of ``values``."""
    mine = values.guards()
    return any(mine & other.guards() for other_id, other in reference.items() if other_id != member_id)


def with_values(reference: Reference, member_id: str, values: Values | None) -> Reference:
    after = dict(reference)
    if values is None:
        after.pop(member_id, None)
    else:
        after[member_id] = values
    return after


# ---- outcomes -------------------------------------------------------------------------------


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

UNIQUE_TAKEN = Fails((dynamoxy.UniqueConstraintError,), "a unique value is taken")
STALE = Fails((dynamoxy.VersionConflictError,), "the instance is stale")
GONE = Fails((dynamoxy.VersionConflictError, dynamoxy.ItemNotFoundError), "the item was deleted after it was loaded")
PARTIAL = Fails((ValueError,), "a partial instance cannot write the whole item")


# ---- update actions -------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class Action:
    """An update action, and what it does to the stored values."""

    kind: str  # set_email, set_handle, remove_handle, set_name, increment, add_tags, delete_tags
    value: Any = None

    @property
    def attribute(self) -> str:
        return {"set_email": "email", "set_name": "name", "increment": "visits"}.get(
            self.kind, "handle" if "handle" in self.kind else "tags"
        )

    def build(self, model: Any) -> dynamoxy.UpdateAction:
        match self.kind:
            case "set_email":
                return model.email.set(self.value)
            case "set_handle":
                return model.handle.set(self.value)
            case "remove_handle":
                return model.handle.remove()
            case "set_name":
                return model.name.set(self.value)
            case "increment":
                return model.visits.increment(self.value)
            case "add_tags":
                return model.tags.add(set(self.value))
            case "delete_tags":
                return model.tags.delete(set(self.value))
        raise AssertionError(self.kind)

    def apply(self, values: Values) -> Values:
        match self.kind:
            case "set_email":
                return dataclasses.replace(values, email=self.value)
            case "set_handle":
                return dataclasses.replace(values, handle=self.value)
            case "remove_handle":
                return dataclasses.replace(values, handle=None)
            case "set_name":
                return dataclasses.replace(values, name=self.value)
            case "increment":
                return dataclasses.replace(values, visits=values.visits + self.value)
            case "add_tags":
                return dataclasses.replace(values, tags=values.tags | self.value)
            case "delete_tags":
                return dataclasses.replace(values, tags=values.tags - self.value)
        raise AssertionError(self.kind)

    def __repr__(self) -> str:
        return f"{self.kind}({self.value!r})" if self.value is not None else self.kind


tag_sets = st.frozensets(st.sampled_from(TAGS), min_size=1, max_size=2)
actions = st.one_of(
    st.builds(Action, st.just("set_email"), st.sampled_from(EMAILS)),
    st.builds(Action, st.just("set_handle"), st.sampled_from(HANDLES[1:])),
    st.just(Action("remove_handle")),
    st.builds(Action, st.just("set_name"), st.sampled_from(NAMES)),
    st.builds(Action, st.just("increment"), st.integers(-2, 3)),
    st.builds(Action, st.just("add_tags"), tag_sets),
    st.builds(Action, st.just("delete_tags"), tag_sets),
)
# DynamoDB refuses two actions on one attribute (and so does dynamoxy).
action_lists = st.lists(actions, min_size=1, max_size=3, unique_by=lambda action: action.attribute)
# Upserts must set the required email, in case they create the item.
upsert_lists = st.builds(
    lambda email, rest: [Action("set_email", email), *(action for action in rest if action.attribute != "email")],
    st.sampled_from(EMAILS),
    st.lists(actions, max_size=2, unique_by=lambda action: action.attribute),
)


def apply_actions(values: Values, chosen: Iterable[Action]) -> Values:
    for action in chosen:
        values = action.apply(values)
    return values


# ---- steps ----------------------------------------------------------------------------------


@dataclasses.dataclass
class Held:
    """An instance the test holds (loaded, stale, deleted, fresh or partial)."""

    label: str
    instance: Any

    @property
    def partial(self) -> bool:
        return is_partial(self.instance)

    def __repr__(self) -> str:
        return self.label


@dataclasses.dataclass
class Step:
    """One write of one item, alone or in a transaction, and its expected outcome.

    ``held`` writes an instance; otherwise the write is by key.
    """

    kind: str  # create, put, save, update, delete
    member_id: str
    held: Held | None = None
    values: Values | None = None  # what create/put/save write (the instance's values when it is planned)
    version: str | None = None  # the instance's version when it is planned
    chosen: tuple[Action, ...] = ()
    upsert: bool = False
    condition: str | None = None  # delete: on condition that the name is this
    style: str = "repository"  # or "instance": instance methods and Model.create under dynamoxy.use()

    def __repr__(self) -> str:
        target = repr(self.held) if self.held is not None else self.member_id
        extras = [repr(list(self.chosen))] if self.chosen else []
        if self.upsert:
            extras.append("upsert=True")
        if self.condition is not None:
            extras.append(f"name == {self.condition!r}")
        if self.style != "repository":
            extras.append(f"style={self.style}")
        return f"{self.kind}({', '.join([target, *extras])})"

    @property
    def instance(self) -> Any:
        return self.held.instance if self.held is not None else None

    def predict(self, reference: Reference, versions: Versions) -> Outcome:
        """The outcome of the write alone, from the state it finds."""
        member_id, current = self.member_id, reference.get(self.member_id)
        partial = self.held is not None and self.held.partial
        if self.kind in ("create", "put", "save") and partial:
            return PARTIAL
        if self.upsert and partial:
            return Fails((ValueError,), "an upsert of a partial instance could create the item from made-up values")
        if self.kind in ("save", "update", "delete") and self.held is not None and self.version is not None:
            if current is None:
                return GONE
            if versions.get(member_id) != self.version:
                return STALE
        match self.kind:
            case "create":
                assert self.values is not None
                if current is not None:
                    return Fails((dynamoxy.ItemAlreadyExistsError, dynamoxy.UniqueConstraintError), "the item exists")
                return UNIQUE_TAKEN if taken(reference, member_id, self.values) else Ok(
                    with_values(reference, member_id, self.values)
                )
            case "put" | "save":
                assert self.values is not None
                if self.kind == "save" and self.version is None and current is not None:
                    return Fails(
                        (dynamoxy.VersionConflictError, dynamoxy.ItemAlreadyExistsError),
                        "a save of an instance without a version creates the item",
                    )
                return UNIQUE_TAKEN if taken(reference, member_id, self.values) else Ok(
                    with_values(reference, member_id, self.values)
                )
            case "update":
                if current is None:
                    if not self.upsert:
                        return Fails((dynamoxy.ItemNotFoundError,), "the item does not exist")
                    email = next(action.value for action in self.chosen if action.kind == "set_email")
                    after = apply_actions(Values(email=email), self.chosen)
                else:
                    after = apply_actions(current, self.chosen)
                return UNIQUE_TAKEN if taken(reference, member_id, after) else Ok(
                    with_values(reference, member_id, after)
                )
            case "delete":
                if self.condition is not None and (current is None or current.name != self.condition):
                    return Fails((dynamoxy.ConditionalCheckFailedError,), "the condition does not hold")
                return Ok(with_values(reference, member_id, None))
        raise AssertionError(self.kind)

    def intended_guards(self, reference: Reference) -> set[str]:
        """The guard items the step plans to write or delete, from the state it reads."""
        current = reference.get(self.member_id)
        if self.held is not None and self.held.partial and self.kind != "delete" and not self.chosen:
            return set()
        if self.kind in ("create", "put", "save"):
            after = self.values
            if self.held is not None and self.held.instance.is_loaded:
                current = self.loaded_values()
        elif self.kind == "update":
            if self.held is not None and self.held.instance.is_loaded:
                current = self.loaded_values()
            base = current
            if base is None:
                email = next((action.value for action in self.chosen if action.kind == "set_email"), None)
                if email is None:
                    return set()
                base = Values(email=email)
            after = apply_actions(base, self.chosen)
            touched = {action.attribute for action in self.chosen}
            old = {guard for guard in current.guards() if guard.split("#")[0] in touched} if current else set()
            new = {guard for guard in after.guards() if guard.split("#")[0] in touched}
            return old ^ new
        else:
            if self.held is not None and self.held.instance.is_loaded:
                current = self.loaded_values()
            after = None
        if self.kind == "create":
            current = None
        old = current.guards() if current is not None else set()
        new = after.guards() if after is not None else set()
        return old ^ new

    def stale_guards(self, reference: Reference) -> bool:
        """Whether the step plans guards from an instance's values as loaded, which the item no longer holds."""
        if self.held is None or not self.held.instance.is_loaded or self.kind == "create":
            return False
        loaded, current = self.loaded_values(), reference.get(self.member_id)
        if loaded is None:
            return False
        if self.kind == "update":
            touched = {action.attribute for action in self.chosen}
            if not touched & {"email", "handle"}:
                return False
        return current is None or (loaded.email, loaded.handle) != (current.email, current.handle)

    def loaded_values(self) -> Values | None:
        """The values the held instance was loaded with (its item as last read or written)."""
        assert self.held is not None
        state = dynamoxy.schema_of(type(self.held.instance)).state(self.held.instance)
        stored = state.stored if state is not None else None
        return stored_values(stored) if stored is not None else None

    def run(self, machine: MemberMachine) -> Awaitable[Any]:
        model, repository = machine.model, machine.repository
        instance = self.instance
        actions_built = [action.build(model) for action in self.chosen]
        condition = model.name == self.condition if self.condition is not None else None
        target = instance if instance is not None else model.key(self.member_id)
        if self.style == "instance":
            scoped = machine.scoped
            match self.kind:
                case "create":
                    return scoped(instance.create())
                case "save":
                    return scoped(instance.save())
                case "update":
                    return scoped(instance.update(*actions_built, upsert=self.upsert))
                case "delete":
                    return scoped(instance.delete(condition=condition))
        match self.kind:
            case "create":
                return repository.create(instance)
            case "put":
                return repository.put(instance)
            case "save":
                return repository.save(instance)
            case "update":
                return repository.update(target, *actions_built, upsert=self.upsert)
            case "delete":
                return repository.delete(target, condition=condition)
        raise AssertionError(self.kind)

    def add_to(self, transaction: dynamoxy.Transaction, machine: MemberMachine) -> None:
        model = machine.model
        instance = self.instance
        target = instance if instance is not None else model.key(self.member_id)
        match self.kind:
            case "create":
                transaction.create(instance)
            case "put":
                transaction.put(instance)
            case "save":
                transaction.save(instance)
            case "update":
                transaction.update(target, *(action.build(model) for action in self.chosen), upsert=self.upsert)
            case "delete":
                condition = model.name == self.condition if self.condition is not None else None
                transaction.delete(target, condition=condition, model=model)


# ---- the machine ----------------------------------------------------------------------------


@dataclasses.dataclass
class Operation:
    """One call: a write alone, or a transaction of several."""

    steps: list[Step]
    transaction: bool = False

    def __repr__(self) -> str:
        return f"transaction{self.steps}" if self.transaction else repr(self.steps[0])

    @property
    def kind(self) -> str:
        if self.transaction:
            return "transaction"
        step = self.steps[0]
        kind = "upsert" if step.upsert else step.kind
        if step.held is not None and step.held.partial:
            kind += " partial"
        return kind + (" by key" if step.held is None and step.kind in ("update", "delete") else "")

    @property
    def instances(self) -> list[Any]:
        return [step.instance for step in self.steps if step.instance is not None]

    def predict(self, reference: Reference, versions: Versions) -> Outcome:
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
            if step.member_id in outcome.after:
                after[step.member_id] = outcome.after[step.member_id]
            else:
                after.pop(step.member_id, None)
        for member_id, values in after.items():
            if taken(after, member_id, values):
                return Fails((dynamoxy.TransactionCanceledError,), "the writes take a value twice")
        return Ok(after)


class MemberMachine(RuleBasedStateMachine):
    """Members with unique emails and handles, versions, timestamps, counters and sets."""

    model: ClassVar[Any] = Member
    retries: ClassVar[int] = 3
    held = Bundle("held")

    def __init__(self) -> None:
        super().__init__()
        self.runner = asyncio.Runner()
        self.client = testing.memory_client(
            tables=(self.model,),
            timeout=0.05,
            retry=dynamoxy.RetryPolicy(max_attempts=self.retries, base_delay=0, max_delay=0),
            logging=dynamoxy.LoggingConfig(enabled=False),
        )
        self.repository = self.client.model(self.model)
        self.reference: Reference = {}
        self.race: Step | None = None
        self.race_items: dict[str, dict[str, Any]] = {}  # the items after the race
        self.fault: str | None = None
        self.counter = 0

    def teardown(self) -> None:
        try:
            self.runner.run(self.client.close())
        finally:
            self.runner.close()

    def run[T](self, awaitable: Awaitable[T]) -> T:
        async def wrapped() -> T:
            return await awaitable

        return self.runner.run(wrapped())

    async def scoped[T](self, awaitable: Awaitable[T]) -> T:
        """Awaits with the client as the current one (``dynamoxy.use``), for calls that pass none."""
        with dynamoxy.use(self.client):
            return await awaitable

    def label(self, what: str) -> str:
        self.counter += 1
        return f"{what}#{self.counter}"

    # ---- the stored state ---------------------------------------------------------------------

    async def stored(self) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        """The member items by id, and the guard items by partition key (a raw, consistent scan)."""
        items: dict[str, dict[str, Any]] = {}
        guards: dict[str, dict[str, Any]] = {}
        for item in await self.repository.table.scan(consistent=True).all():
            key = item["member_id"]
            if key.startswith("_unique#"):
                guards[key] = item
            else:
                items[key] = item
        return items, guards

    async def actual(self) -> Reference:
        items, _ = await self.stored()
        return {member_id: stored_values(item) for member_id, item in items.items()}

    async def check_store(self, reference: Reference) -> None:
        items, guards = await self.stored()
        actual = {member_id: stored_values(item) for member_id, item in items.items()}
        assert actual == reference, f"stored {actual}, expected {reference}"
        prefix = f"_unique#{self.model.__name__}#"
        expected_guards = {
            prefix + guard: member_id for member_id, values in reference.items() for guard in values.guards()
        }
        owners = {key: guard["_owner"].get("member_id") for key, guard in guards.items()}
        assert owners == expected_guards, f"guards {owners}, expected {expected_guards}"
        for item in items.values():
            assert item.get("version"), "every item has a version"

    # ---- running operations -------------------------------------------------------------------

    def attempt(self, operation: Operation) -> None:
        self.run(self._attempt(operation))

    async def _attempt(self, operation: Operation) -> None:
        before_items, _ = await self.stored()
        versions = {member_id: item.get("version") for member_id, item in before_items.items()}
        race, fault = self.race, self.fault
        self.race = self.fault = None
        initial = self.reference
        planned = operation.predict(initial, versions)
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
                    race_operation = Operation([race])
                    race_before, _ = await self.stored()
                    expected = race_operation.predict(self.reference, await self.versions())
                    race_snapshots = [self.snapshot(instance) for instance in race_operation.instances]
                    try:
                        await race.run(self)
                    except Exception as error:  # noqa: BLE001 - compared with the prediction
                        await self.settle(
                            race_operation, expected, error, before_items=race_before, snapshots=race_snapshots
                        )
                    else:
                        await self.settle(
                            race_operation, expected, None, before_items=race_before, snapshots=race_snapshots
                        )
                    self.race_items, _ = await self.stored()
                return response

            remove = self.client.use(race_after_read)
        if fault is not None:
            self.inject(fault)
        snapshots = [self.snapshot(instance) for instance in operation.instances]
        error: Exception | None = None
        try:
            if operation.transaction:
                transaction = self.client.transaction()
                for step in operation.steps:
                    step.add_to(transaction, self)
                await transaction.commit()
            else:
                await operation.steps[0].run(self)
        except Exception as caught:  # noqa: BLE001 - compared with the prediction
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
            versions = {member_id: item.get("version") for member_id, item in before_items.items()}
            expected = operation.predict(self.reference, versions)
            also = planned.errors if isinstance(planned, Fails) else ()
            if error is None and isinstance(planned, Ok) and planned.after == initial:
                # Nothing to write in the state it read (a delete of a missing item): it may
                # also have happened before the other writer's write.
                if await self.actual() == self.reference:
                    expected = Ok(self.reference)
            await self.settle(
                operation, expected, error, raced=True, snapshots=snapshots, also=also, before_items=before_items
            )
        else:
            await self.settle(operation, planned, error, fault=fault, snapshots=snapshots, before_items=before_items)

    async def versions(self) -> Versions:
        items, _ = await self.stored()
        return {member_id: item.get("version") for member_id, item in items.items()}

    async def settle(
        self,
        operation: Operation,
        expected: Outcome,
        error: Exception | None,
        *,
        before_items: dict[str, dict[str, Any]],
        fault: str | None = None,
        raced: bool = False,
        snapshots: list[Any] | None = None,
        also: tuple[type[BaseException], ...] = (),
    ) -> None:
        """Checks what ``operation`` did against ``expected``, and moves the reference on."""
        before = self.reference
        what = f"{operation!r} (fault={fault}, raced={raced})"
        event(
            f"{operation.kind}{' raced' if raced else ''}{' fault' if fault else ''}: "
            f"{type(error).__name__ if error else 'ok'}"
        )
        if error is None:
            assert isinstance(expected, Ok), f"{what} succeeded, but should fail: {getattr(expected, 'why', '')}"
            await self.check_store(expected.after)
            self.reference = expected.after
            await self.check_written(operation, before_items, snapshots, raced=raced)
            return
        if isinstance(error, dynamoxy.WriteOutcomeUnknownError):
            assert fault is not None, f"{what}: an unknown outcome without a fault: {error!r}"
            actual = await self.actual()
            if isinstance(expected, Ok) and actual == expected.after:
                self.reference = expected.after
            else:
                assert actual == before, f"{what}: neither applied nor unchanged after {error!r}: {actual}"
            await self.check_store(self.reference)
            self.check_unchanged(operation, snapshots, error)
            return
        allowed: tuple[type[BaseException], ...] = (expected.errors if isinstance(expected, Fails) else ()) + also
        if fault is not None:
            allowed += (dynamoxy.ThrottlingError, dynamoxy.TransportError, dynamoxy.TransactionConflictError)
        if raced and (operation.transaction or any(step.upsert and step.held is not None for step in operation.steps)):
            # A transaction cannot plan again, nor can an upsert of a loaded instance: their
            # conditions fail, and the caller retries.
            allowed += (dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError)
        if not isinstance(error, allowed):
            why = expected.why if isinstance(expected, Fails) else "it should succeed"
            raise AssertionError(f"{what} raised {error!r}; expected: {why}") from error
        await self.check_store(before)
        self.check_unchanged(operation, snapshots, error)

    def snapshot(self, instance: Any) -> Any:
        return (self.adapter_dict(instance), instance.is_loaded)

    @staticmethod
    def adapter_dict(instance: Any) -> dict[str, Any]:
        if isinstance(instance, PydanticModel):
            return instance.model_dump()
        return instance.to_dict()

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
        before_items: dict[str, dict[str, Any]],
        snapshots: list[Any] | None,
        *,
        raced: bool = False,
    ) -> None:
        """After a success: instances match their items, versions changed and timestamps moved on."""
        items, _ = await self.stored()
        instances = iter(zip(operation.instances, snapshots or [], strict=True))
        for step in operation.steps:
            before, after = before_items.get(step.member_id), items.get(step.member_id)
            if after is not None and step.kind != "delete":
                # A write takes its timestamp when it is planned, from the writer's clock: another
                # writer that writes between the planning and the write (a race, or another
                # process) may store a later one first, as DynamoDB keeps no time of its own.
                if not raced:
                    assert after["created_at"] <= after["updated_at"], f"{step!r}: created after it was updated"
                if before is not None:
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
                continue
            stored = await self.repository.get(step.member_id, consistent=True)
            assert stored is not None
            mine, theirs = self.adapter_dict(instance), self.adapter_dict(stored)
            assert mine == theirs, f"{step!r}: the instance {mine} differs from its item {theirs}"
            assert instance.is_loaded
            if snapshot["created_at"] is not None and step.kind != "create":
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

    # ---- rules: instances ---------------------------------------------------------------------

    def new(self, member_id: str, values: Values) -> Any:
        return self.model(
            member_id=member_id,
            email=values.email,
            handle=values.handle,
            name=values.name,
            visits=values.visits,
            tags=set(values.tags),
        )

    @rule(
        target=held,
        member_id=st.sampled_from(IDS),
        email=st.sampled_from(EMAILS),
        handle=st.sampled_from(HANDLES),
        name=st.sampled_from(NAMES),
        tags=st.frozensets(st.sampled_from(TAGS), max_size=2),
    )
    def fresh(self, member_id: str, email: str, handle: str | None, name: str, tags: frozenset[str]) -> Held:
        """An instance that was never written."""
        return Held(self.label(f"fresh {member_id}"), self.new(member_id, Values(email, handle, name, 0, tags)))

    @rule(target=held, member_id=st.sampled_from(IDS), scoped=st.booleans())
    def load(self, member_id: str, scoped: bool) -> Held:
        """A read by key (``None`` when nothing is stored: then a fresh instance)."""
        read = (
            self.scoped(self.model.get(member_id, consistent=True))
            if scoped
            else self.repository.get(member_id, consistent=True)
        )
        member = self.run(read)
        if member is None:
            assert member_id not in self.reference
            return Held(self.label(f"fresh {member_id}"), self.new(member_id, Values(EMAILS[0])))
        assert values_of(member) == self.reference[member_id]
        assert member.is_loaded
        return Held(self.label(f"loaded {member_id}"), member)

    @rule(
        target=held,
        member_id=st.sampled_from(IDS),
        fields=st.sets(st.sampled_from(("email", "handle", "name", "visits", "version")), min_size=1),
    )
    def project(self, member_id: str, fields: set[str]) -> Held:
        """A partial instance: ``project(..., as_model=True)`` of some fields."""
        query = self.repository.query(member_id=member_id).project(
            *(getattr(self.model, name) for name in sorted(fields)), as_model=True
        )
        member = self.run(query.first())
        if member is None:
            assert member_id not in self.reference
            return Held(self.label(f"fresh {member_id}"), self.new(member_id, Values(EMAILS[0])))
        expected = self.reference[member_id]
        for name in fields - {"version"}:
            assert getattr(member, name) == getattr(expected, name), name
        assert is_partial(member)
        return Held(self.label(f"partial {member_id} {sorted(fields)}"), member)

    @rule(held=held)
    def refresh(self, held: Held) -> None:
        member = held.instance
        if member.member_id not in self.reference:
            try:
                self.run(self.repository.refresh(member))
            except dynamoxy.ItemNotFoundError:
                return
            raise AssertionError("refresh() of a missing item should raise ItemNotFoundError")
        self.run(self.repository.refresh(member))
        assert values_of(member) == self.reference[member.member_id]
        stored = self.run(self.repository.get(member.member_id, consistent=True))
        assert self.adapter_dict(stored) == self.adapter_dict(member)

    @rule(held=held, email=st.sampled_from(EMAILS), handle=st.sampled_from(HANDLES), name=st.sampled_from(NAMES))
    def modify(self, held: Held, email: str, handle: str | None, name: str) -> None:
        """Changes an instance in memory, without writing it."""
        held.instance.email = email
        held.instance.handle = handle
        held.instance.name = name

    # ---- rules: writes ------------------------------------------------------------------------

    def instance_step(self, kind: str, held: Held, **options: Any) -> Step:
        instance = held.instance
        return Step(
            kind,
            instance.member_id,
            held=held,
            values=values_of(instance),
            version=instance.version,
            **options,
        )

    @rule(held=held, style=st.sampled_from(("repository", "instance")))
    def create(self, held: Held, style: str) -> None:
        self.attempt(Operation([self.instance_step("create", held, style=style)]))

    @rule(held=held)
    def put(self, held: Held) -> None:
        self.attempt(Operation([self.instance_step("put", held)]))

    @rule(held=held, style=st.sampled_from(("repository", "instance")))
    def save(self, held: Held, style: str) -> None:
        self.attempt(Operation([self.instance_step("save", held, style=style)]))

    @rule(held=held, chosen=action_lists, style=st.sampled_from(("repository", "instance")))
    def update(self, held: Held, chosen: list[Action], style: str) -> None:
        self.attempt(Operation([self.instance_step("update", held, chosen=tuple(chosen), style=style)]))

    @rule(member_id=st.sampled_from(IDS), chosen=action_lists)
    def update_by_key(self, member_id: str, chosen: list[Action]) -> None:
        self.attempt(Operation([Step("update", member_id, chosen=tuple(chosen))]))

    @rule(member_id=st.sampled_from(IDS), chosen=upsert_lists)
    def upsert_by_key(self, member_id: str, chosen: list[Action]) -> None:
        self.attempt(Operation([Step("update", member_id, chosen=tuple(chosen), upsert=True)]))

    @rule(held=held, style=st.sampled_from(("repository", "instance")))
    def delete(self, held: Held, style: str) -> None:
        self.attempt(Operation([self.instance_step("delete", held, style=style)]))

    @rule(member_id=st.sampled_from(IDS), name=st.none() | st.sampled_from(NAMES))
    def delete_by_key(self, member_id: str, name: str | None) -> None:
        self.attempt(Operation([Step("delete", member_id, condition=name)]))

    by_key_steps = st.one_of(
        st.builds(
            lambda member_id, values: Step("create", member_id, values=values),
            st.sampled_from(IDS),
            st.builds(Values, st.sampled_from(EMAILS), st.sampled_from(HANDLES), st.sampled_from(NAMES)),
        ),
        st.builds(lambda member_id, chosen: Step("update", member_id, chosen=tuple(chosen)), st.sampled_from(IDS), action_lists),
        st.builds(
            lambda member_id, chosen: Step("update", member_id, chosen=tuple(chosen), upsert=True),
            st.sampled_from(IDS),
            upsert_lists,
        ),
        st.builds(
            lambda member_id, name: Step("delete", member_id, condition=name),
            st.sampled_from(IDS),
            st.none() | st.sampled_from(NAMES),
        ),
    )

    @rule(
        steps=st.lists(by_key_steps, min_size=1, max_size=3, unique_by=lambda step: step.member_id),
        held=st.none() | held,
        kind=st.sampled_from(("save", "update", "delete", "put", "create")),
        chosen=action_lists,
    )
    def transaction(self, steps: list[Step], held: Held | None, kind: str, chosen: list[Action]) -> None:
        """Two or three writes in one transaction (one of them, maybe, of an instance)."""
        if held is not None:
            steps = [step for step in steps if step.member_id != held.instance.member_id]
            steps.append(self.instance_step(kind, held, chosen=tuple(chosen) if kind == "update" else ()))
        for step in steps:
            if step.kind == "create" and step.instance is None:
                assert step.values is not None
                step.held = Held(self.label(f"fresh {step.member_id}"), self.new(step.member_id, step.values))
        if len(steps) < 2:
            return
        self.attempt(Operation(steps, transaction=True))

    # ---- rules: interleavings and faults ------------------------------------------------------

    @rule(step=by_key_steps)
    def race_next(self, step: Step) -> None:
        """Another writer writes after the read the next operation plans with."""
        if step.kind == "create":
            assert step.values is not None
            step.held = Held(self.label(f"fresh {step.member_id}"), self.new(step.member_id, step.values))
        self.race = step
        self.fault = None

    @rule(fault=st.sampled_from(FAULTS))
    def fault_next(self, fault: str) -> None:
        """The next operation meets a fault."""
        self.fault = fault
        self.race = None

    @invariant()
    def consistent(self) -> None:
        self.run(self.check_store(self.reference))


class PydanticMemberMachine(MemberMachine):
    """The same operations on a pydantic model."""

    model = PydanticMember


TestMembers = MemberMachine.TestCase
TestMembers.settings = machine_settings(25)
TestPydanticMembers = PydanticMemberMachine.TestCase
TestPydanticMembers.settings = machine_settings(15)
