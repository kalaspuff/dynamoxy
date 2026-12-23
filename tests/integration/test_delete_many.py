"""``Repository.delete_many()``: many items and their guard items in packed transactions (ADR 0062)."""

from __future__ import annotations

import asyncio
import copy
import itertools
import pickle
import random
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, testing
from dynamoxy.constraints import guard_key


class Person(Model, table="dm-people"):
    """A tenant's person: no version, one unique value and an optional one."""

    tenant: Attr[str] = partition_key()
    person: Attr[str] = sort_key()
    email: Attr[str] = field(unique=True)
    badge: Attr[str | None] = field(default=None, unique=True)
    name: Attr[str] = field(default="")


class Member(Model, table="dm-members"):
    """The same with a version."""

    tenant: Attr[str] = partition_key()
    person: Attr[str] = sort_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


class Note(Model, table="dm-notes"):
    """No unique value."""

    note: Attr[str] = partition_key()
    text: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


@pytest.fixture
async def people(client: dynamoxy.Client) -> dynamoxy.Repository[Person]:
    await client.create_tables(Person, Member, Note)
    return client.model(Person)


@pytest.fixture
async def memory() -> Any:
    async with testing.memory_client(
        tables=(Person, Member, Note),
        retry=dynamoxy.RetryPolicy(base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0),
    ) as client:
        yield client


async def fill(repository: dynamoxy.Repository[Any], count: int, tenant: str = "t1") -> list[Any]:
    model = repository.model_class
    made = [model(tenant=tenant, person=f"p{n:04d}", email=f"{tenant}-{n}@x") for n in range(count)]
    for start in range(0, count, 50):
        async with repository.client.transaction() as tx:
            for one in made[start : start + 50]:
                tx.create(one)
    return made


async def left(repository: dynamoxy.Repository[Any]) -> list[dict[str, Any]]:
    """Every stored item, guard items included."""
    return await repository.table.scan(consistent=True).all()


def requests(client: dynamoxy.Client) -> Counter[str]:
    """Counts the calls of ``client`` from now on, by operation."""
    counted: Counter[str] = Counter()

    async def count(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        counted[request.operation] += 1
        return await call_next(request)

    client.use(count)
    return counted


def before_nth(client: dynamoxy.Client, operation: str, act: Callable[[], Awaitable[Any]], nth: int = 1) -> None:
    """Runs ``act`` once, right before the ``nth`` call of ``operation`` is sent."""
    calls = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal calls
        if request.operation == operation:
            calls += 1
            if calls == nth:
                calls += 1_000_000
                await act()
        return await call_next(request)

    client.use(middleware)


async def test_a_tenants_people_are_deleted_with_their_guards(people: dynamoxy.Repository[Person]) -> None:
    await fill(people, 130)
    kept = await people.create(Person(tenant="t2", person="p1", email="kept@x", badge="b1"))
    counted = requests(people.client)
    assert await people.delete_many(people.query(Person.tenant.eq("t1"), consistent=True)) == 130
    assert counted == {"Query": 1, "TransactWriteItems": 3}, "50 items share a transaction"
    assert len(await left(people)) == 3, "the other tenant's item and its two guard items"
    assert (await people.verify_unique()).ok
    assert await people.get(Person.tenant.eq("t2"), Person.person.eq("p1")) == kept
    await people.create(Person(tenant="t1", person="new", email="t1-1@x"))  # the value is free again


async def test_keys_are_read_together(people: dynamoxy.Repository[Person]) -> None:
    await fill(people, 60)
    counted = requests(people.client)
    keys = [(Person.tenant.eq("t1"), Person.person.eq(f"p{n:04d}")) for n in range(61)]  # the last is not stored
    assert await people.delete_many(keys) == 61
    assert counted == {"BatchGetItem": 1, "TransactWriteItems": 2}
    assert await left(people) == []
    assert await people.delete_many(keys) == 61, "nothing is stored: the same call again succeeds"
    assert counted["TransactWriteItems"] == 2


async def test_one_stale_item_does_not_keep_the_others(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    made = await fill(members, 50)
    fresh = await members.get_or_raise(Member.tenant.eq("t1"), Member.person.eq("p0007"), consistent=True)
    await members.update(fresh, Member.name.set("changed"))
    counted = requests(client)
    with pytest.raises(
        dynamoxy.ItemsNotDeletedError, match=r"1 of 50 Member items .*VersionConflictError: 1"
    ) as caught:
        await members.delete_many(made)
    error = caught.value
    assert (error.deleted, error.error, error.retryable) == (49, None, False)
    (failed,) = error.failed
    assert failed.target is made[7]
    assert failed.key == {"tenant": "t1", "person": "p0007"}
    assert isinstance(failed.error, dynamoxy.VersionConflictError)
    assert failed.error.item is not None
    assert failed.error.item["name"] == "changed"
    assert counted == {"TransactWriteItems": 2}
    assert len(await left(members)) == 2
    assert (await members.verify_unique()).ok
    # What the caller does: read what changed, decide, and delete that.
    assert await members.delete_many([await members.refresh(one.target) for one in error.failed]) == 1
    assert await left(members) == []


async def test_unversioned_items_that_changed_are_read_again(people: dynamoxy.Repository[Person]) -> None:
    made = await fill(people, 30)
    other = await people.get_or_raise(Person.tenant.eq("t1"), Person.person.eq("p0003"), consistent=True)
    await people.update(other, Person.email.set("moved@x"), Person.badge.set("b3"))
    gone = await people.get_or_raise(Person.tenant.eq("t1"), Person.person.eq("p0004"), consistent=True)
    await people.delete(gone)
    counted = requests(people.client)
    assert await people.delete_many(made) == 30
    # Refused, the other 28, and the changed one alone; both are read again.
    assert counted == {"TransactWriteItems": 3, "GetItem": 2}
    assert await left(people) == [], "with the guard items of its values as stored now"


async def test_items_that_share_a_value(people: dynamoxy.Repository[Person]) -> None:
    """Stored data that breaks the constraint: one guard item, two items, never in one transaction."""
    made = await fill(people, 3)
    await people.table.update({"tenant": "t1", "person": "p0002"}, dynamoxy.F("email").set("t1-0@x"))
    await people.table.delete(guard_key(people.schema, people.schema.fields["email"], "t1-2@x"))
    stored = await people.query(Person.tenant.eq("t1"), consistent=True).all()
    assert [one.email for one in stored] == ["t1-0@x", "t1-1@x", "t1-0@x"]
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await people.delete_many([stored[2]])  # it does not own the guard item
    assert isinstance(caught.value.failed[0].error, dynamoxy.UniqueConstraintError)
    assert await people.delete_many(stored) == 3
    assert await left(people) == []
    assert len(made) == 3


@pytest.mark.parametrize("concurrency", [1, 4])
@pytest.mark.parametrize("order", list(itertools.permutations(range(3))), ids=str)
@pytest.mark.parametrize("most", [2, 100])  # operations of a transaction: each item alone, or together
async def test_items_without_the_guard_wait_for_its_owner(
    people: dynamoxy.Repository[Person],
    monkeypatch: pytest.MonkeyPatch,
    concurrency: int,
    order: tuple[int, ...],
    most: int,
) -> None:
    """Three items hold one value, and the first owns its guard item: they are deleted in whatever order they come."""
    monkeypatch.setattr("dynamoxy._deleting._MAX_OPERATIONS", most)
    owner, *others = await fill(people, 3)
    for other in others:
        await people.table.update({"tenant": "t1", "person": other.person}, dynamoxy.F("email").set(owner.email))
        await people.table.delete(guard_key(people.schema, people.schema.fields["email"], other.email))
    stored = await people.query(Person.tenant.eq("t1"), consistent=True).all()
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:  # it ends without the owner
        await people.delete_many(stored[1:], concurrency=concurrency)
    assert [type(one.error) for one in caught.value.failed] == [dynamoxy.UniqueConstraintError] * 2
    assert await people.delete_many([stored[n] for n in order], concurrency=concurrency) == 3
    assert await left(people) == []


async def test_an_instance_with_nothing_stored_ends_as_after_delete(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    fresh, cut = (Person(tenant="t1", person=f"p{n}", email=f"{n}@x") for n in range(2))
    before_nth(memory, "TransactWriteItems", lambda: asyncio.sleep(10))
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await people.create(cut)
    state = people.schema.state(cut)
    assert state is not None
    assert state.pending, "it was cut before it was sent"
    assert await people.delete_many([fresh, cut]) == 2
    assert state.pending is None
    await fresh.save()  # through the repository that deleted it: there is no default client
    assert await people.exists(Person.tenant.eq("t1"), Person.person.eq("p0"))


async def test_hooks_run_as_for_delete(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 5)
    ran: list[tuple[str, str, str]] = []

    @memory.hook("before_delete")
    def before(person: Any, context: dynamoxy.HookContext) -> None:
        ran.append(("before", person.person, context.operation))
        if person.person == "p0002":
            raise PermissionError("keep it")

    @memory.hook("after_delete")
    async def after(person: Any, context: dynamoxy.HookContext) -> None:
        assert not person.is_loaded
        ran.append(("after", person.person, context.operation))
        if person.person == "p0003":
            raise dynamoxy.ItemNotFoundError("the hook's own")

    twin = copy.deepcopy(made[0])
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await people.delete_many([*made, made[1], twin])
    assert [(type(one.error), one.target) for one in caught.value.failed] == [(PermissionError, made[2])]
    assert isinstance(caught.value.__cause__, dynamoxy.AfterHookError)
    names = [f"p{n:04d}" for n in range(5)]
    assert ran == [("before", name, "delete") for name in names] + [
        ("after", name, "delete") for name in names if name != "p0002"
    ]
    assert not twin.is_loaded
    ran.clear()
    with pytest.raises(dynamoxy.ItemsNotDeletedError):
        await people.delete_many(made)
    assert [entry for entry in ran if entry[0] == "after"] == [], "an after hook runs once for a deleted item"


async def test_a_failed_after_hook_is_raised_once_everything_is_deleted(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 3)

    @memory.hook("after_delete")
    def after(person: Any, context: dynamoxy.HookContext) -> None:
        raise RuntimeError(person.person)

    with pytest.raises(RuntimeError, match="p0000"):
        await people.delete_many(made)
    assert await left(people) == []


async def test_a_lost_answer_is_settled(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 40)
    testing.inject_fault(memory, operation="TransactWriteItems", lose_response=True)
    assert await people.delete_many(made) == 40, "the client's retry has the same token"
    made = await fill(people, 40)
    testing.inject_fault(memory, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(memory, operation="TransactWriteItems", error="throttling", times=3)
    assert await people.delete_many(made) == 40, "the items are gone"
    assert await left(people) == []


async def test_an_unknown_outcome_of_versioned_items_is_settled_by_the_same_call(memory: dynamoxy.Client) -> None:
    members = memory.model(Member)
    made = await fill(members, 80)
    testing.inject_fault(memory, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(memory, operation="TransactWriteItems", error="throttling", times=3)
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await members.delete_many(made, concurrency=1)
    error = caught.value
    assert isinstance(error.error, dynamoxy.WriteOutcomeUnknownError)
    assert error.__cause__ is error.error
    assert (error.deleted, len(error.failed), error.retryable) == (0, 80, True)
    assert Counter(type(one.error).__name__ for one in error.failed) == {"WriteOutcomeUnknownError": 50, "NoneType": 30}
    counted = requests(memory)
    assert await members.delete_many(made) == 80
    assert counted == {"TransactWriteItems": 2}, "one is refused: its items are gone. The other deletes the rest"
    assert await left(members) == []


async def test_a_cancelled_call_is_made_again(memory: dynamoxy.Client) -> None:
    members = memory.model(Member)
    made = await fill(members, 120)
    before_nth(memory, "TransactWriteItems", lambda: asyncio.sleep(10), nth=2)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.2):
            await members.delete_many(made, concurrency=1)
    assert len(await left(members)) == 140, "the first transaction was applied"
    assert await members.delete_many(made) == 120
    assert await left(members) == []


async def test_throttling_stops_the_call_and_spares_the_budget(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 1000)
    fault = testing.inject_fault(memory, operation="TransactWriteItems", error="throttling", times=None)
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await people.delete_many(made)
    error = caught.value
    assert (error.deleted, len(error.failed), error.retryable) == (0, 1000, True)
    assert isinstance(error.error, dynamoxy.ThrottlingError)
    assert fault.triggered == 16, "four transactions, four attempts each: 60 of the budget's 500 tokens"
    fault.cancel()
    assert await people.delete_many([one.target for one in error.failed]) == 1000


async def test_conflicts_are_tried_alone(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 50)
    # The fault names the first operation of a request: four attempts with 50 items. The other 49 go through, and
    # the first item is tried alone, another four times.
    testing.inject_fault(memory, operation="TransactWriteItems", error="conflict", times=4)
    alone = testing.inject_fault(memory, operation="TransactWriteItems", error="conflict", times=4, after=1)
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await people.delete_many(made)
    assert alone.triggered == 4
    error = caught.value
    assert (error.deleted, len(error.failed), error.retryable) == (49, 1, True)
    assert isinstance(error.failed[0].error, dynamoxy.TransactionCanceledError)
    assert await people.delete_many(made) == 50
    assert await left(people) == []


async def test_a_read_that_fails_deletes_nothing(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    await fill(people, 3)
    testing.inject_fault(memory, operation="BatchGetItem", error="AccessDeniedException")
    keys = [Person.key(Person.tenant.eq("t1"), Person.person.eq(f"p{n:04d}")) for n in range(3)]
    with pytest.raises(dynamoxy.ItemsNotDeletedError, match="not tried: 3") as caught:
        await people.delete_many(keys)
    assert not caught.value.retryable
    assert [one.error for one in caught.value.failed] == [None] * 3
    testing.inject_fault(memory, operation="Query", error="AccessDeniedException")
    with pytest.raises(dynamoxy.AccessDeniedError):
        await people.delete_many(people.query(Person.tenant.eq("t1")))
    assert len(await left(people)) == 6


async def test_a_model_without_unique_values_checks_versions(people: dynamoxy.Repository[Person]) -> None:
    notes = people.client.model(Note)
    made = [Note(note=f"n{n}") for n in range(120)]
    await notes.batch_put(made)
    await notes.update(Note.note.eq("n5"), Note.text.set("changed"))
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await notes.delete_many(made)
    assert [one.target for one in caught.value.failed] == [made[5]]
    assert await notes.delete_many([Note.note.eq("n5")]) == 1
    assert await left(notes) == []


async def test_arguments_are_checked_before_any_request(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 2)
    counted = requests(memory)
    for concurrency in (0, True, 1.5):
        with pytest.raises(ValueError, match="concurrency"):
            await people.delete_many(made, concurrency=concurrency)  # type: ignore[arg-type]
    made[1].person = "other"
    with pytest.raises(ValueError, match="key of this instance changed"):
        await people.delete_many(made)
    assert await people.delete_many([]) == 0
    assert not counted
    with pytest.raises(TypeError, match="delete_many"):
        await people.batch_delete(made)
    with pytest.raises(TypeError, match="delete_many"):
        await memory.batch_writer().delete(made[0])


async def test_the_report_leaves_out_values_and_pickles(memory: dynamoxy.Client) -> None:
    members = memory.model(Member)
    made = await fill(members, 2)
    await members.update((Member.tenant.eq("t1"), Member.person.eq("p0001")), Member.name.set("x"))
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await members.delete_many(made)
    assert "p0001" not in f"{caught.value} {caught.value.failed!r}"
    loaded = pickle.loads(pickle.dumps(caught.value))
    assert loaded.failed[0].key == {"tenant": "t1", "person": "p0001"}


async def test_another_models_item_is_not_deleted(memory: dynamoxy.Client) -> None:
    class User(Model, table="dm-app", entity="User"):
        pk: Attr[str] = partition_key()
        email: Attr[str] = field(unique=True)

    class Team(Model, table="dm-app", entity="Team"):
        pk: Attr[str] = partition_key()

    await memory.create_tables(User, Team)
    await memory.model(Team).create(Team(pk="a"))
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await memory.model(User).delete_many([User.pk.eq("a")])
    assert isinstance(caught.value.failed[0].error, dynamoxy.ItemNotFoundError)
    assert await memory.model(Team).exists(Team.pk.eq("a"))


async def test_the_concurrency_is_bounded(memory: dynamoxy.Client) -> None:
    people = memory.model(Person)
    made = await fill(people, 500)
    running = most = 0

    async def watch(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal running, most
        running += 1
        most = max(most, running)
        try:
            await asyncio.sleep(0.001)
            return await call_next(request)
        finally:
            running -= 1

    memory.use(watch)
    assert await people.delete_many(made, concurrency=3) == 500
    assert most == 3


@pytest.mark.parametrize("seed", range(6))
@pytest.mark.parametrize("model", [Person, Member])
async def test_other_writers_and_cut_calls(client: dynamoxy.Client, model: Any, seed: int) -> None:
    """Whatever meets the call, on both backends: an item is gone or as it was, and the call tells which."""
    chance = random.Random(f"{model.__name__}{seed}")
    await client.create_tables(Person, Member)
    repository = client.model(model)
    made = await fill(repository, 120)
    by_key = {n for n in range(120) if chance.random() < 0.3}
    targets = [(one.tenant, one.person) if n in by_key else one for n, one in enumerate(made)]
    sent = 0
    met = ("update", "move", "delete", "lost", "cancelled")
    events = {nth: chance.choice(met) for nth in chance.sample(range(6), 3)}
    changed: set[str] = set()

    async def another_writes(event: str, n: int) -> None:
        key = (model.tenant.eq("t1"), model.person.eq(f"p{n:04d}"))
        try:
            async with client.transaction() as tx:
                if event == "delete":
                    tx.delete(key, model=model)
                elif event == "move":
                    tx.update(key, model.email.set(f"moved{n}@x"), model=model)
                else:
                    tx.update(key, model.name.set("theirs"), model=model)
        except (dynamoxy.TransactionCanceledError, dynamoxy.ItemNotFoundError):
            return  # it was deleted already
        changed.add(f"p{n:04d}")

    async def meet(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal sent
        if request.operation != "TransactWriteItems" or request.model is not model:  # not the other writer's
            return await call_next(request)
        event, sent = events.get(sent), sent + 1
        if event in ("update", "move", "delete"):
            for n in chance.sample(range(120), 3):
                await another_writes(event, n)
        response = await call_next(request)
        if event == "lost":
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        if event == "cancelled":
            raise asyncio.CancelledError
        return response

    client.use(meet)
    for _ in range(12):
        failed: tuple[dynamoxy.FailedDelete, ...] = ()
        cancelled = False
        try:
            await repository.delete_many(targets, concurrency=chance.choice((1, 4)))
        except dynamoxy.ItemsNotDeletedError as error:
            failed = error.failed
        except asyncio.CancelledError:
            cancelled = True
        assert (await repository.verify_unique()).ok, "no guard item without its item, nor an item without its own"
        stored = {item["person"] for item in await left(repository) if not item["tenant"].startswith("_unique#")}
        if cancelled:
            continue  # the same call again, with the same instances
        reported = {one.key["person"]: one.error for one in failed}
        assert stored <= set(reported), "what it does not report is gone"
        for person, error in reported.items():
            if isinstance(error, dynamoxy.VersionConflictError):
                assert person in changed, "only what another writer changed is refused"
        if not failed:
            break
        # As a caller does: read again what another writer changed, and make the same call for the rest.
        again = {person for person, error in reported.items() if isinstance(error, dynamoxy.VersionConflictError)}
        targets = [one.target for one in failed if one.key["person"] not in again]
        targets += [("t1", person) for person in sorted(again)]
    assert await left(repository) == []
