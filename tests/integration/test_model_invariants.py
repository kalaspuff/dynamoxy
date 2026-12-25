"""Stateful property tests of unique, versioned models (issue #176; tests/invariants.py is the harness).

Members have two unique fields (one optional), a version, timestamps, a counter and a set, as a
native and as a pydantic model. The machines create, put, save, update and delete fresh, loaded,
stale and partial instances (``project(..., as_model=True)``), through repositories and through
instance methods under ``dynamoxy.use()``; update, upsert and delete by key (on condition); patch by
key and through instances, and update with the changes of an instance;
commit transactions of two or three such writes; rewrite the table while another writer changes
it; and make the next write meet a race or a fault.
After every step a raw scan of the table must hold what the reference model holds:

* the items hold exactly the values the operations that succeeded wrote (the counter counts
  every increment once, the set holds every element added and not deleted);
* every unique value of every item has one guard item, which that item owns, and every guard
  belongs to an item that holds its value;
* every write changes the version, keeps ``created_at`` and moves ``updated_at`` on;
* a write that raised changed nothing, and left its instances as they were;
* an instance after a successful write equals a consistent read of its item.
"""

from __future__ import annotations

import dataclasses
import itertools
from collections.abc import Awaitable, Iterable, Iterator, Mapping
from datetime import datetime
from typing import Annotated, Any, ClassVar

import pytest
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, invariant, rule

import dynamoxy
from dynamoxy import Attr, Model, PydanticModel, field, partition_key
from dynamoxy.repository import new_write_id
from tests.invariants import (
    FAULTS,
    GONE,
    PARTIAL,
    STALE,
    Fails,
    Held,
    InvariantMachine,
    Ok,
    Operation,
    Outcome,
    Versions,
    as_dict,
    is_partial,
    loaded_item,
    machine_settings,
    with_value,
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


def values_of(member: Any) -> Values | None:
    """The values of an instance (``None`` for a partial one, which does not hold them all)."""
    if is_partial(member):
        return None
    return Values(member.email, member.handle, member.name, member.visits, frozenset(member.tags))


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
    return with_value(reference, member_id, values)  # type: ignore[return-value]


# ---- outcomes -------------------------------------------------------------------------------

UNIQUE_TAKEN = Fails((dynamoxy.UniqueConstraintError,), "a unique value is taken")


# ---- update actions -------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class Action:
    """An update action, and what it does to the stored values."""

    # set_email, set_handle, remove_handle, set_name, set_visits, set_tags, increment, add_tags, delete_tags
    kind: str
    value: Any = None

    @property
    def attribute(self) -> str:
        return {"set_email": "email", "set_name": "name", "set_visits": "visits", "increment": "visits"}.get(
            self.kind, "handle" if "handle" in self.kind else "tags"
        )

    @property
    def changes_part(self) -> bool:
        """Whether what it stores depends on the stored value."""
        return not self.kind.startswith(("set_", "remove_"))

    @property
    def data(self) -> Any:
        """The value a ``patch()`` gives the attribute (``None`` removes the handle)."""
        assert self.kind.startswith("set_") or self.kind == "remove_handle"
        return set(self.value) if self.kind == "set_tags" else self.value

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
            case "set_visits":
                return model.visits.set(self.value)
            case "set_tags":
                return model.tags.set(set(self.value))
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
            case "set_visits":
                return dataclasses.replace(values, visits=self.value)
            case "set_tags":
                return dataclasses.replace(values, tags=frozenset(self.value))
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


# What a patch() can say: values of fields, or nothing at all.
patch_lists = st.lists(
    st.one_of(
        st.builds(Action, st.just("set_email"), st.sampled_from(EMAILS)),
        st.builds(Action, st.just("set_handle"), st.sampled_from(HANDLES[1:])),
        st.just(Action("remove_handle")),
        st.builds(Action, st.just("set_name"), st.sampled_from(NAMES)),
        st.builds(Action, st.just("set_visits"), st.integers(0, 3)),
        st.builds(Action, st.just("set_tags"), st.frozensets(st.sampled_from(TAGS), max_size=2)),
    ),
    max_size=3,
    unique_by=lambda action: action.attribute,
)


def differences(before: Values, after: Values) -> tuple[Action, ...]:
    """The actions that make ``before`` ``after``, one per changed field, in field order."""
    changed = []
    for name in ("email", "handle", "name", "visits", "tags"):
        value = getattr(after, name)
        if value != getattr(before, name):
            changed.append(
                Action("remove_handle") if name == "handle" and value is None else Action(f"set_{name}", value)
            )
    return tuple(changed)


def apply_actions(values: Values, chosen: Iterable[Action]) -> Values:
    for action in chosen:
        values = action.apply(values)
    return values


# ---- steps ----------------------------------------------------------------------------------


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
    # or "instance": instance methods and Model.create under dynamoxy.use(); an update may also be a
    # "patch" (Repository.patch), or write the "changes" of its instance (dynamoxy.changes).
    style: str = "repository"
    # The instance as it was when the step was made (predictions are made after it ran too).
    partial: bool = False
    loaded: Values | None = None  # the values of the item it was loaded with
    token: str | None = None  # an update by key with an idempotency token (ADR 0046)
    replayed: bool = False  # its token was used by an update that was applied: nothing changes
    repeated: bool = False  # its token was sent before, by an update that was not applied

    def tolerated(self, reference: Reference) -> tuple[type[BaseException], ...]:
        """A repeat of an applied update: its request differs (a later timestamp) and another writer
        wrote the item since, or another writer deleted the item it reads back.

        A repeat of an update that was cancelled differs too, and DynamoDB keeps the token of a
        cancelled transaction (docs/parity, round 7, tok-other-again)."""
        if self.repeated:
            return (dynamoxy.IdempotentParameterMismatchError,)
        if not self.replayed:
            return ()
        return (dynamoxy.IdempotentParameterMismatchError, dynamoxy.ItemNotFoundError)

    def __repr__(self) -> str:
        target = repr(self.held) if self.held is not None else self.member_id
        extras = [repr(list(self.chosen))] if self.chosen else []
        if self.upsert:
            extras.append("upsert=True")
        if self.condition is not None:
            extras.append(f"name == {self.condition!r}")
        if self.token is not None:
            extras.append(f"token={self.token!r}{' (applied)' if self.replayed else ''}")
        if self.style != "repository":
            extras.append(f"style={self.style}")
        return f"{self.kind}({', '.join([target, *extras])})"

    @property
    def instance(self) -> Any:
        return self.held.instance if self.held is not None else None

    def predict(self, reference: Reference, versions: Versions) -> Outcome:
        """The outcome of the write alone, from the state it finds."""
        member_id, current = self.member_id, reference.get(self.member_id)
        partial = self.partial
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
                return (
                    UNIQUE_TAKEN
                    if taken(reference, member_id, self.values)
                    else Ok(with_values(reference, member_id, self.values))
                )
            case "put" | "save":
                assert self.values is not None
                if self.kind == "save" and self.version is None and current is not None:
                    return Fails(
                        (dynamoxy.VersionConflictError, dynamoxy.ItemAlreadyExistsError),
                        "a save of an instance without a version creates the item",
                    )
                return (
                    UNIQUE_TAKEN
                    if taken(reference, member_id, self.values)
                    else Ok(with_values(reference, member_id, self.values))
                )
            case "update":
                if current is None:
                    if not self.upsert:
                        return Fails((dynamoxy.ItemNotFoundError,), "the item does not exist")
                    email = next(action.value for action in self.chosen if action.kind == "set_email")
                    after = apply_actions(Values(email=email), self.chosen)
                else:
                    after = apply_actions(current, self.chosen)
                return (
                    UNIQUE_TAKEN if taken(reference, member_id, after) else Ok(with_values(reference, member_id, after))
                )
            case "delete":
                if self.condition is not None and (current is None or current.name != self.condition):
                    return Fails((dynamoxy.ConditionalCheckFailedError,), "the condition does not hold")
                return Ok(with_values(reference, member_id, None))
        raise AssertionError(self.kind)

    def intended_guards(self, reference: Reference) -> set[str]:
        """The guard items the step plans to write or delete, from the state it reads."""
        current = reference.get(self.member_id)
        if self.partial and self.kind != "delete" and not self.chosen:
            return set()
        if self.kind in ("create", "put", "save"):
            after = self.values
            if self.loaded is not None:
                current = self.loaded
        elif self.kind == "update":
            if self.loaded is not None and not (self.held is not None and self.held.behind):  # else it reads the item
                current = self.loaded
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
            if self.loaded is not None:
                current = self.loaded
            after = None
        if self.kind == "create":
            current = None
        old = current.guards() if current is not None else set()
        new = after.guards() if after is not None else set()
        return old ^ new

    def stale_guards(self, reference: Reference) -> bool:
        """Whether the step plans guards from an instance's values as loaded, which the item no longer holds."""
        if self.loaded is None or self.kind == "create":
            return False
        loaded, current = self.loaded, reference.get(self.member_id)
        if loaded is None:
            return False
        if self.kind == "update":
            touched = {action.attribute for action in self.chosen}
            if not touched & {"email", "handle"}:
                return False
        return current is None or (loaded.email, loaded.handle) != (current.email, current.handle)

    @property
    def key(self) -> str:
        return self.member_id

    @property
    def patches(self) -> bool:
        return self.style == "patch"

    def target(self) -> Any:
        """What a call that deletes many items is given."""
        return self.instance if self.instance is not None else (self.member_id,)

    def run(self, machine: MemberMachine) -> Awaitable[Any]:
        model, repository = machine.model, machine.repository
        instance = self.instance
        actions_built = [action.build(model) for action in self.chosen]
        condition = model.name == self.condition if self.condition is not None else None
        target = instance if instance is not None else model.key(model.member_id.eq(self.member_id))
        if self.style == "instance":
            scoped = machine.scoped
            match self.kind:
                case "create":
                    return scoped(instance.create())
                case "save":
                    return scoped(instance.save())
                case "update":
                    return scoped(instance.update(*actions_built, upsert=self.upsert, token=self.token))
                case "delete":
                    return scoped(instance.delete(condition=condition, token=self.token))
        if self.style == "patch":
            values = {action.attribute: action.data for action in self.chosen}
            return repository.patch(target, values, upsert=self.upsert, token=self.token, fields=dynamoxy.ALL_FIELDS)
        if self.style == "changes":
            changed = dynamoxy.changes(instance)
            assert [str(action.path) for action in changed] == [action.attribute for action in self.chosen]
            return repository.update(instance, *changed, token=self.token)
        match self.kind:
            case "create":
                return repository.create(instance)
            case "put":
                return repository.put(instance)
            case "save":
                return repository.save(instance)
            case "update":
                return repository.update(target, *actions_built, upsert=self.upsert, token=self.token)
            case "delete":
                return repository.delete(target, condition=condition, token=self.token)
        raise AssertionError(self.kind)

    def add_to(self, transaction: dynamoxy.Transaction, machine: MemberMachine) -> None:
        model = machine.model
        instance = self.instance
        target = instance if instance is not None else model.key(model.member_id.eq(self.member_id))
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


class MemberMachine(InvariantMachine):
    """Members with unique emails and handles, versions, timestamps, counters and sets."""

    model: ClassVar[Any] = Member
    tables = (Member,)
    held = Bundle("held")

    def __init__(self) -> None:
        super().__init__()
        self.repository = self.client.model(self.model)
        self.tokens: dict[str, bool] = {}  # by token: whether an update with it was applied
        self.last_token: Step | None = None

    async def items(self) -> tuple[dict[Any, dict[str, Any]], dict[str, dict[str, Any]]]:
        """The member items by id, and the guard items by partition key (a raw, consistent scan)."""
        items: dict[Any, dict[str, Any]] = {}
        guards: dict[str, dict[str, Any]] = {}
        for item in await self.repository.table.scan(consistent=True).all():
            key = item["member_id"]
            if key.startswith("_unique#"):
                guards[key] = item
            else:
                items[key] = item
        return items, guards

    def value_of(self, item: dict[str, Any]) -> Values:
        return stored_values(item)

    def read_as(self, step: Any, item: Mapping[str, Any]) -> dict[str, Any]:
        return self.fields_of(stored_values({"email": None, **item}))

    def values_from(self, step: Any, fields: Mapping[str, Any]) -> Values:
        return Values(**fields)

    def valid(self, reference: Any) -> bool:
        return not any(taken(reference, member_id, values) for member_id, values in reference.items())

    async def check_store(self, reference: Any) -> None:
        items, guards = await self.items()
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

    async def read_back(self, step: Any) -> Any:
        return await self.repository.get(self.model.member_id.eq(step.key), consistent=True)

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
            self.scoped(self.model.get(self.model.member_id.eq(member_id), consistent=True))
            if scoped
            else self.repository.get(self.model.member_id.eq(member_id), consistent=True)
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
        return self.projected(member_id, fields)

    def projected(self, member_id: str, fields: set[str]) -> Held:
        query = self.repository.query(self.model.member_id.eq(member_id)).project(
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

    @rule(
        target=held,
        member_id=st.sampled_from(IDS),
        fields=st.sampled_from(({"name"}, {"visits"}, {"name", "version"})),
        theirs=st.sampled_from(NAMES),
        ours=st.sampled_from(NAMES),
        saves=st.booleans(),
    )
    def update_a_projection(self, member_id: str, fields: set[str], theirs: str, ours: str, saves: bool) -> Held:
        """An update of a partial instance whose name was assigned, and perhaps changed by another writer since."""
        held = self.projected(member_id, fields)
        self.attempt(Operation([Step("update", member_id, chosen=(Action("set_name", theirs),))]))
        held.instance.name = ours
        self.attempt(Operation([self.instance_step("update", held, chosen=(Action("increment", 1),))]))
        if saves:
            self.attempt(Operation([self.instance_step("save", held)]))
        return held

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
        held.pending, held.behind = [], set()  # it holds the item as stored: nothing of its own is pending (ADR 0046)
        assert values_of(member) == self.reference[member.member_id]
        stored = self.run(self.repository.get(self.model.member_id.eq(member.member_id), consistent=True))
        assert as_dict(stored) == as_dict(member)

    @rule(held=held, email=st.sampled_from(EMAILS), handle=st.sampled_from(HANDLES), name=st.sampled_from(NAMES))
    def modify(self, held: Held, email: str, handle: str | None, name: str) -> None:
        """Changes an instance in memory, without writing it."""
        held.instance.email = email
        held.instance.handle = handle
        held.instance.name = name

    @rule(held=held, tag=st.sampled_from(TAGS), visits=st.integers(0, 3))
    def modify_in_place(self, held: Held, tag: str, visits: int) -> None:
        """Adds a tag to the set the instance holds, which no assignment sees."""
        if not held.partial:
            held.instance.tags.add(tag)
            held.instance.visits = visits

    # ---- rules: writes ------------------------------------------------------------------------

    def instance_step(self, kind: str, held: Held, **options: Any) -> Step:
        instance = held.instance
        stored = loaded_item(instance) if instance.is_loaded else None
        return Step(
            kind,
            instance.member_id,
            held=held,
            values=values_of(instance),
            version=instance.version,
            partial=is_partial(instance),
            loaded=stored_values(stored) if stored is not None else None,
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

    @rule(held=held, chosen=action_lists, style=st.sampled_from(("repository", "instance")), token=st.booleans())
    def update(self, held: Held, chosen: list[Action], style: str, token: bool) -> None:
        """An update of an instance, maybe with a new idempotency token (it settles one with no other, ADR 0046)."""
        new_token = self.label("token") if token else None
        step = self.instance_step("update", held, chosen=tuple(chosen), style=style, token=new_token)
        self.attempt(Operation([step]))

    @rule(member_id=st.sampled_from(IDS), chosen=action_lists)
    def update_by_key(self, member_id: str, chosen: list[Action]) -> None:
        self.attempt(Operation([Step("update", member_id, chosen=tuple(chosen))]))

    @rule(held=held, chosen=patch_lists, token=st.booleans())
    def patch(self, held: Held, chosen: list[Action], token: bool) -> None:
        """A partial update of an instance from a dict (maybe an empty one, which writes nothing), #193."""
        new_token = self.label("token") if token and chosen and not self.whole else None
        step = self.instance_step("update", held, chosen=tuple(chosen), style="patch", token=new_token)
        self.attempt(Operation([step]))

    @rule(member_id=st.sampled_from(IDS), chosen=patch_lists, upsert=st.booleans())
    def patch_by_key(self, member_id: str, chosen: list[Action], upsert: bool) -> None:
        upsert = upsert and not self.whole and any(action.kind == "set_email" for action in chosen)
        self.attempt(Operation([Step("update", member_id, chosen=tuple(chosen), style="patch", upsert=upsert)]))

    @rule(held=held, token=st.booleans())
    def update_changes(self, held: Held, token: bool) -> None:
        """An update with what changed on an instance since it was loaded, #193."""
        if held.partial or not held.instance.is_loaded:
            return
        step = self.instance_step("update", held, style="changes", token=self.label("token") if token else None)
        assert step.loaded is not None
        assert step.values is not None
        step.chosen = differences(step.loaded, step.values)
        if not step.chosen:
            assert dynamoxy.changes(held.instance) == []
            return
        self.attempt(Operation([step]))

    @rule(member_id=st.sampled_from(IDS), chosen=upsert_lists)
    def upsert_by_key(self, member_id: str, chosen: list[Action]) -> None:
        self.attempt(Operation([Step("update", member_id, chosen=tuple(chosen), upsert=True)]))

    @rule(held=held, style=st.sampled_from(("repository", "instance")), token=st.booleans())
    def delete(self, held: Held, style: str, token: bool) -> None:
        """A delete of an instance, maybe with a new idempotency token (it settles the same, ADR 0046)."""
        new_token = self.label("token") if token else None
        self.attempt(Operation([self.instance_step("delete", held, style=style, token=new_token)]))

    @rule(member_id=st.sampled_from(IDS), name=st.none() | st.sampled_from(NAMES))
    def delete_by_key(self, member_id: str, name: str | None) -> None:
        self.attempt(Operation([Step("delete", member_id, condition=name)]))

    @rule(
        held=st.lists(held, max_size=4),
        by_key=st.sets(st.sampled_from(IDS), max_size=3),
        concurrency=st.sampled_from((1, 3)),
        most=st.sampled_from((3, 6, 100)),
    )
    def delete_many(self, held: list[Held], by_key: set[str], concurrency: int, most: int) -> None:
        """Deletes of instances and by key, in one call (#282)."""
        steps = {member_id: Step("delete", member_id) for member_id in sorted(by_key)}
        steps |= {one.instance.member_id: self.instance_step("delete", one) for one in held}
        self.attempt_many(self.repository, list(steps.values()), concurrency=concurrency, most=most)

    by_key_steps = st.one_of(
        st.builds(
            lambda member_id, values: Step("create", member_id, values=values),
            st.sampled_from(IDS),
            st.builds(Values, st.sampled_from(EMAILS), st.sampled_from(HANDLES), st.sampled_from(NAMES)),
        ),
        st.builds(
            lambda member_id, chosen: Step("update", member_id, chosen=tuple(chosen)),
            st.sampled_from(IDS),
            action_lists,
        ),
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

    @rule(member_id=st.sampled_from(IDS), chosen=action_lists, upsert=st.booleans(), again=st.booleans())
    def update_by_key_with_token(self, member_id: str, chosen: list[Action], upsert: bool, again: bool) -> None:
        """An update by key with an idempotency token, or the last one again (a retry, ADR 0046)."""
        if upsert and not any(action.kind == "set_email" for action in chosen):
            upsert = False  # an upsert must set the unique email
        if again and self.last_token is not None:
            step = self.last_token
        else:
            step = Step("update", member_id, chosen=tuple(chosen), upsert=upsert, token=self.label("token"))
        token = step.token
        assert token is not None
        applied_before = self.tokens.get(token)
        step = dataclasses.replace(step, replayed=applied_before is True, repeated=applied_before is False)
        self.attempt(Operation([step]))
        items, _ = self.run(self.items())
        item = items.get(step.member_id)
        applied = item is not None and item.get("_wid") == new_write_id(f"{token}#0")
        self.tokens[token] = self.tokens.get(token, False) or applied
        self.last_token = step

    @rule(
        chosen=st.sets(st.sampled_from(IDS)),
        races=st.dictionaries(st.sampled_from(IDS), st.none() | action_lists, max_size=2),
        segments=st.sampled_from((1, 3)),
        page_size=st.sampled_from((1, 100)),
        strangers=st.sets(st.sampled_from(IDS)),
        lost=st.booleans(),
    )
    def rewrite(
        self,
        chosen: set[str],
        races: dict[str, list[Action] | None],
        segments: int,
        page_size: int,
        strangers: set[str],
        lost: bool,
    ) -> None:
        """A rewrite that counts a visit of some members, while another writer changes or deletes others.

        No change of the other writer is lost, also not one of an attribute that the model does not declare
        (``strangers``), and no member it deletes comes back (#194). ``lost``: the answer to a write is, and
        the write is made once (without other writers, whose writes can hide how it ended).
        """
        if lost:
            races, strangers = {}, set()
        left, met = dict(races), set(strangers)
        reference: Any = dict(self.reference)

        async def visit(member: Any) -> Any:
            nonlocal reference
            member_id = member.member_id
            if member_id in left:
                actions_left = left.pop(member_id)
                kind = "delete" if actions_left is None else "update"
                race = Step(kind, member_id, chosen=tuple(actions_left or ()))
                outcome = race.predict(reference, {})
                try:
                    await race.run(self)
                except dynamoxy.UniqueConstraintError:
                    assert isinstance(outcome, Fails)
                else:
                    assert isinstance(outcome, Ok)
                    reference = outcome.after
            if member_id in met:  # by another application, which leaves the write id
                met.remove(member_id)
                if member_id in reference:
                    await self.repository.table.update({"member_id": member_id}, dynamoxy.F("seen_by").set("them"))
                else:
                    strangers.discard(member_id)
            if member_id not in chosen:
                return None
            member.visits += 1
            return member

        read = len(reference)
        if lost:
            dynamoxy.testing.inject_fault(self.client, operation="UpdateItem", table=self.model, lose_response=True)
        result = self.run(self.repository.rewrite(visit, segments=segments, page_size=page_size))
        dynamoxy.testing.clear_faults(self.client)
        written = chosen & set(reference)
        assert (result.read, result.written, result.failed) == (read, len(written), 0)
        for member_id in written:
            values = reference[member_id]
            reference = with_values(reference, member_id, dataclasses.replace(values, visits=values.visits + 1))
        self.reference = dict(reference)
        items, _ = self.run(self.items())
        assert all("seen_by" in items[member_id] for member_id in strangers - met if member_id in items)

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
    tables = (PydanticMember,)


class RuledMemberMachine(MemberMachine):
    """The same operations on a model with a hook: ``patch()`` reads the item, changes it and saves it."""

    whole = True


class RuledPydanticMemberMachine(PydanticMemberMachine):
    """The same on a pydantic model."""

    whole = True


TestMembers = MemberMachine.TestCase
TestMembers.settings = machine_settings(25)
TestPydanticMembers = PydanticMemberMachine.TestCase
TestPydanticMembers.settings = machine_settings(15)
TestRuledMembers = RuledMemberMachine.TestCase
TestRuledMembers.settings = machine_settings(25)
TestRuledPydanticMembers = RuledPydanticMemberMachine.TestCase
TestRuledPydanticMembers.settings = machine_settings(15)


def refused_then_updated(machine: MemberMachine) -> Held:
    """The steps of #449: an update of a unique field, cut while its item is read back, on an instance never loaded."""
    values = Values("b@x", "h1")
    other = Held("other", machine.new("m3", values))
    machine.race_next(Step("create", "m3", held=other, values=values))
    held = Held("held", machine.new("m3", Values(EMAILS[0])))
    machine.attempt(Operation([machine.instance_step("save", held)]))  # refused: the other writer created the item
    assert not held.instance.is_loaded
    machine.fault_next("cancel_after_call_3")
    chosen = (Action("remove_handle"), Action("increment", 1))
    machine.attempt(Operation([machine.instance_step("update", held, chosen=chosen)]))
    assert (held.instance.handle, held.instance.visits) == (None, 1), "it took what the update left"
    return held


@pytest.fixture
def members() -> Iterator[MemberMachine]:
    machine = MemberMachine()
    yield machine
    machine.teardown()


def test_a_create_settles_an_update_cut_while_its_item_is_read_back(members: MemberMachine) -> None:
    held = refused_then_updated(members)
    before = members.reference
    members.attempt(Operation([members.instance_step("create", held)]))
    assert members.reference == before, "it wrote nothing"
    members.consistent()


def test_an_update_cut_while_its_item_is_read_back_counts_once_when_it_is_made_again(members: MemberMachine) -> None:
    held = refused_then_updated(members)
    for visits in (1, 2):  # the same call again is the cut one; a third is another
        chosen = (Action("remove_handle"), Action("increment", 1))
        members.attempt(Operation([members.instance_step("update", held, chosen=chosen)]))
        assert members.reference["m3"].visits == visits
    members.consistent()


def test_a_delete_with_a_token_ends_what_was_pending(members: MemberMachine) -> None:
    held = Held("held", members.new("m1", Values("a@x")))
    members.attempt(Operation([members.instance_step("create", held)]))
    members.fault_next("cancel_before_call_1")
    members.attempt(Operation([members.instance_step("update", held, chosen=(Action("increment", 1),))]))
    members.attempt(Operation([members.instance_step("delete", held, token="token")]))
    members.fault_next("cancel_after_call_2")  # the first reads the unique values
    members.attempt(Operation([members.instance_step("put", held)]))
    assert "m1" in members.reference, "the cut put was applied"
    members.attempt(Operation([members.instance_step("put", held)]))  # another write: no update is pending


def test_a_put_settles_an_earlier_one_that_changed_unique_values(members: MemberMachine) -> None:
    held = Held("held", members.new("m1", Values("a@x")))
    members.attempt(Operation([members.instance_step("create", held)]))
    held.instance.email = "b@x"
    members.fault_next("cancel_after_call_1")
    members.attempt(Operation([members.instance_step("put", held)]))
    members.attempt(Operation([members.instance_step("put", held)]))  # its guards tell it of the first


def seen_by_another_application(machine: MemberMachine, member_id: str) -> None:
    """Adds an attribute that the model does not declare, and leaves the write id and the version."""
    key = {"member_id": member_id}
    machine.run(machine.repository.table.update(key, dynamoxy.F("seen_by").set("them")))


def test_a_create_settles_a_cut_update_of_an_item_that_another_application_changed(members: MemberMachine) -> None:
    """The steps of #472: an update is known by its write id, as it leaves the other attributes to other writers."""
    held = members.project(fields={"email"}, member_id="m1")
    members.put(held=held)
    members.fault_next(fault="cancel_after_call_1")
    members.update(chosen=[Action("set_email", "a@x")], held=held, style="repository", token=False)
    members.rewrite(chosen=set(), lost=False, page_size=1, races={}, segments=1, strangers={"m1"})
    before = members.reference
    members.create(held=held, style="repository")
    assert members.reference == before, "it wrote nothing"
    members.consistent()


@pytest.mark.parametrize("then", ["create", "put", "save"])
@pytest.mark.parametrize("update", [Action("set_email", "b@x"), Action("increment", 1)], ids=repr)
@pytest.mark.parametrize("start", ["loaded", "never written", "of another's item"])
def test_what_was_assigned_before_a_cut_update_is_kept_or_refused(
    members: MemberMachine, start: str, update: Action, then: str
) -> None:
    """The model follows ADR 0066: the values are put on the item that the update found if they were made from it."""
    held = Held("held", members.new("m1", Values("a@x")))
    if start == "loaded":
        members.attempt(Operation([members.instance_step("create", held)]))
    elif start == "of another's item":
        other = Held("other", members.new("m1", Values("a@x", name="bo", visits=2)))
        members.attempt(Operation([members.instance_step("create", other)]))
    held.instance.name = "ann"
    held.instance.visits = 3
    members.fault_next("cancel_after_call_2" if update.kind == "set_email" else "cancel_after_call_1")
    members.attempt(Operation([members.instance_step("update", held, chosen=(update,))]))
    members.attempt(Operation([members.instance_step(then, held)]))
    members.consistent()


@pytest.mark.parametrize("applied", [(False, True), (True, False)], ids=["the second", "the first"])
def test_of_two_cut_updates_only_the_one_that_was_applied_counts(
    members: MemberMachine, applied: tuple[bool, bool]
) -> None:
    """The version tells that the other one was not: what was assigned before it is still not stored."""
    held = Held("held", members.new("m1", Values("a@x")))
    members.attempt(Operation([members.instance_step("create", held)]))
    held.instance.name = "ann"
    updates = [Action("set_name", "bo"), Action("increment", 1)]
    if applied[0]:
        updates.reverse()
    for update, sent in zip(updates, applied, strict=True):
        members.fault_next(f"cancel_{'after' if sent else 'before'}_call_1")
        members.attempt(Operation([members.instance_step("update", held, chosen=(update,))]))
    members.attempt(Operation([members.instance_step("save", held)]))
    assert members.reference["m1"].name == "ann"
    members.consistent()


def test_a_put_is_refused_when_another_application_changed_what_a_cut_one_left(members: MemberMachine) -> None:
    """Once an update is pending, a put may have settled it: the next one must not replace what it cannot settle."""
    held = Held("held", members.new("m1", Values("a@x")))
    members.attempt(Operation([members.instance_step("create", held)]))
    members.fault_next("cancel_after_call_1")
    members.attempt(Operation([members.instance_step("update", held, chosen=(Action("set_email", "b@x"),))]))
    members.fault_next("cancel_after_call_2")
    members.attempt(Operation([members.instance_step("create", held)]))
    seen_by_another_application(members, "m1")
    put = Operation([members.instance_step("put", held)])
    assert members.settling(put, members.run(members.items())[0]) == "refused"
    members.attempt(put)
    members.refresh(held)
    members.attempt(Operation([members.instance_step("put", held)]))
    members.consistent()


PAIRED: tuple[tuple[str, dict[str, Any], bool], ...] = (  # kind, options, in a transaction
    *((kind, {}, transaction) for kind in ("create", "put", "save", "delete") for transaction in (False, True)),
    *(
        ("update", {"chosen": chosen, **options}, transaction)
        for chosen in ((Action("increment", 1),), (Action("set_email", "b@x"),))
        for options, transaction in (({}, False), ({}, True), ({"token": True}, False))
    ),
    ("update", {"chosen": (Action("set_name", "bo"),), "style": "patch"}, False),
    ("delete", {"token": True}, False),
)


@pytest.mark.parametrize("machine_class", [MemberMachine, RuledMemberMachine])
@pytest.mark.parametrize("first", PAIRED, ids=lambda write: f"{write[0]}{'-tx' if write[2] else ''}")
def test_pairs_of_writes_with_a_change_of_another_application_in_between(
    machine_class: type[MemberMachine], first: tuple[str, dict[str, Any], bool]
) -> None:
    """Every cut write, then every other one twice, on the reference model (#472): enumerated, not drawn."""

    def write(machine: MemberMachine, held: Held, planned: tuple[str, dict[str, Any], bool]) -> None:
        kind, options, transaction = planned
        if "token" in options:
            options = {**options, "token": machine.label("token")}
        steps = [machine.instance_step(kind, held, **options)]
        if transaction:
            other = machine.label("other")
            values = Values(f"{other}@x")
            steps.append(Step("create", other, held=Held(other, machine.new(other, values)), values=values))
        machine.attempt(Operation(steps, transaction=transaction))

    for fault, second in itertools.product([f"cancel_after_call_{nth}" for nth in (1, 2, 3)], PAIRED):
        machine = machine_class()
        try:
            held = Held("held", machine.new("m1", Values("a@x")))
            machine.attempt(Operation([machine.instance_step("create", held)]))
            machine.fault_next(fault)
            write(machine, held, first)
            if "m1" not in machine.reference:
                continue  # deleted: there is nothing to change
            seen_by_another_application(machine, "m1")
            for _ in range(2):
                write(machine, held, second)
            machine.consistent()
        except AssertionError as error:
            raise AssertionError(f"{first} cut by {fault}, then {second}") from error
        finally:
            machine.teardown()


def another_updates(machine: MemberMachine, held: list[Held]) -> None:
    machine.attempt(Operation([Step("update", "m1", chosen=(Action("set_email", "d@x"),))]))


def another_deletes(machine: MemberMachine, held: list[Held]) -> None:
    machine.attempt(Operation([Step("delete", "m1")]))


def the_application_changes(machine: MemberMachine, held: list[Held]) -> None:
    held[0].instance.email = "e@x"


@pytest.mark.parametrize("between", [None, another_updates, another_deletes, the_application_changes])
@pytest.mark.parametrize("fault", [None, *FAULTS])
def test_delete_many_after_a_cut_one(fault: str | None, between: Any) -> None:
    """A call that met each fault, a change, and the same call twice, one of them cut (#282): enumerated, not drawn."""
    for loaded, most, concurrency, second in itertools.product(
        (True, False), (3, 100), (1, 3), (None, "lose_then_throttle", "cancel_after_call_1")
    ):
        machine = MemberMachine()
        try:
            values = {"m1": Values("a@x"), "m2": Values("b@x", "h1"), "m3": Values("c@x")}
            held = [Held(name, machine.new(name, value)) for name, value in values.items()]
            for one in held:
                machine.attempt(Operation([machine.instance_step("create", one)]))
                if not loaded:
                    one.instance = machine.new(one.label, values[one.label])
            for meets, change in ((fault, between), (second, None), (None, None)):
                if meets is not None:
                    machine.fault_next(meets)
                machine.delete_many(held=held, by_key={"m4"}, concurrency=concurrency, most=most)
                if change is not None:
                    change(machine, held)
            machine.consistent()
        except AssertionError as error:
            raise AssertionError(f"{fault}, {loaded=}, {most=}, {concurrency=}, then {second}") from error
        finally:
            machine.teardown()
