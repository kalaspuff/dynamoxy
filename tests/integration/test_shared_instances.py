"""Several tasks that write one instance at once: what one task's answer says is not another's (ADR 0066)."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import pickle
import random
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing


class Tally(Model, table="shared-tallies"):
    tally_id: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)


class RuledTally(Model, table="shared-ruled-tallies"):
    """Its patches change and save the whole item (ADR 0057)."""

    tally_id: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)

    @dynamoxy.validator
    def check(self) -> None:
        assert self.views >= 0


class VersionedTally(Model, table="shared-versioned-tallies"):
    tally_id: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


type Tallies = dynamoxy.Repository[Any]
type Write = Callable[[dynamoxy.Client, Tallies, Any], Awaitable[Any]]


@pytest.fixture
async def tables(client: dynamoxy.Client) -> None:
    await client.create_tables(Tally, RuledTally, VersionedTally)


async def held_back(client: dynamoxy.Client, first: Awaitable[Any], cut: Awaitable[Any]) -> None:
    """Runs ``first``, whose answer comes only once ``cut``, sent after it, was applied and cut."""
    arrived, answer = asyncio.Event(), asyncio.Event()
    writes = {"PutItem", "UpdateItem", "TransactWriteItems", "GetItem"}
    seen = False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal seen
        response = await call_next(request)
        if request.operation in writes and not seen:
            seen = True
            arrived.set()
            await answer.wait()
        elif request.operation in writes and asyncio.current_task() is cutting:
            asyncio.current_task().cancel()  # type: ignore[union-attr]
            await asyncio.sleep(0)
        return response

    remove = client.use(middleware)
    waiting = asyncio.ensure_future(first)
    await arrived.wait()
    cutting = asyncio.ensure_future(cut)
    with pytest.raises(asyncio.CancelledError):
        await cutting
    remove()
    answer.set()
    await waiting


async def by_update(_: dynamoxy.Client, tallies: Tallies, tally: Any) -> None:
    await tallies.update(tally, type(tally).views.add(1))


async def by_patch(_: dynamoxy.Client, tallies: Tallies, tally: Any) -> None:
    await tallies.patch(tally, {"views": 1}, fields=[type(tally).views])


async def by_token(_: dynamoxy.Client, tallies: Tallies, tally: Any) -> None:
    await tallies.update(tally, type(tally).views.add(1), token=uuid.uuid4().hex)


async def by_transaction(client: dynamoxy.Client, _: Tallies, tally: Any) -> None:
    async with client.transaction() as tx:
        tx.update(tally, type(tally).views.add(1))


async def by_save(_: dynamoxy.Client, tallies: Tallies, tally: Any) -> None:
    tally.views = 1
    await tallies.save(tally)


async def by_refresh(_: dynamoxy.Client, tallies: Tallies, tally: Any) -> None:
    await tallies.refresh(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("model", [Tally, RuledTally])
@pytest.mark.parametrize("write", [by_update, by_token, by_transaction, by_save, by_refresh])
async def test_the_answer_of_one_tasks_write_does_not_settle_another_tasks(
    client: dynamoxy.Client, model: Any, write: Write
) -> None:
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    await held_back(client, write(client, tallies, tally), tallies.update(tally, model.clicks.add(1)))

    await tallies.update(tally, model.clicks.add(1))  # the cut one again: it was applied, and is not made twice

    stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert stored.clicks == 1
    assert stored.views == (0 if write is by_refresh else 1)


async def saved(client: dynamoxy.Client, tally: Any) -> None:
    await client.model(VersionedTally).save(tally)


async def saved_in_a_transaction(client: dynamoxy.Client, tally: Any) -> None:
    async with client.transaction() as tx:
        tx.save(tally)


async def put_in_a_batch(client: dynamoxy.Client, tally: Any) -> None:
    await client.model(VersionedTally).batch_put([tally])


async def put_by_a_writer(client: dynamoxy.Client, tally: Any) -> None:
    async with client.batch_writer() as batch:
        await batch.put(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("how", ["answered", "cut before the refresh is answered", "cut after it"])
@pytest.mark.parametrize("write", [saved, saved_in_a_transaction, put_in_a_batch, put_by_a_writer])
async def test_a_refresh_that_read_before_a_write_does_not_take_the_writes_version(
    client: dynamoxy.Client, write: Callable[[dynamoxy.Client, Any], Awaitable[None]], how: str
) -> None:
    """A later save() would pass the version check, and store the values from before the first one."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    has_read, refreshed, written = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "GetItem":
            response = await call_next(request)
            has_read.set()
            if how == "cut before the refresh is answered":
                await written.wait()
            return response
        await has_read.wait()
        response = await call_next(request)
        if how != "cut before the refresh is answered":
            await refreshed.wait()
        if how != "answered":
            raise asyncio.CancelledError
        return response

    async def refresh() -> None:
        await tallies.refresh(tally)
        refreshed.set()

    remove = client.use(middleware)
    tally.clicks = 1
    writing = asyncio.ensure_future(write(client, tally))
    writing.add_done_callback(lambda _: written.set())
    await asyncio.sleep(0)
    await refresh()
    await asyncio.wait([writing])
    assert writing.cancelled() == (how != "answered")
    remove()

    tally.views = 1
    kept = write in (saved, saved_in_a_transaction)  # as pending: a refresh() that is not answered yet reads again
    if how == "answered" or not kept:
        with pytest.raises(dynamoxy.VersionConflictError):
            await tallies.save(tally)
        await tallies.refresh(tally)
        assert (tally.clicks, tally.views) == (1, 0)
        tally.views = 1
    await tallies.save(tally)  # one that was cut left the item that this one is made on, with its clicks
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.clicks, stored.views) == (tally.clicks, tally.views) == (1, 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("token", [False, True])
@pytest.mark.parametrize("again", ["while it is read back", "after the commit"])
async def test_an_update_cut_while_a_transaction_reads_its_item_back_is_not_made_twice(
    client: dynamoxy.Client, again: str, token: bool
) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    committed, reading, go_on = asyncio.Event(), asyncio.Event(), asyncio.Event()
    cuts = 2

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal cuts
        if request.operation == "GetItem" and asyncio.current_task() is commit:
            reading.set()
            await go_on.wait()
        response = await call_next(request)
        if request.operation == "TransactWriteItems":
            committed.set()
            await first_cut.wait()
        if request.operation == "UpdateItem" and cuts:
            cuts -= 1
            raise asyncio.CancelledError
        return response

    async def transact() -> None:
        async with client.transaction(token=uuid.uuid4().hex if token else None) as tx:
            tx.update(tally, Tally.views.add(1))

    async def click() -> None:
        with pytest.raises(asyncio.CancelledError):
            await tallies.update(tally, Tally.clicks.add(1))

    first_cut = asyncio.Event()
    remove = client.use(middleware)
    commit = asyncio.ensure_future(transact())
    await committed.wait()
    await click()  # while the commit is in flight
    first_cut.set()
    await reading.wait()
    if again == "while it is read back":
        cuts = 0
        await tallies.update(tally, Tally.clicks.add(1))  # the cut one again
        clicks = 1
    else:
        with pytest.raises(asyncio.CancelledError):
            await tallies.update(tally, Tally.clicks.add(10))  # another one, cut while the item is read back
        clicks = 11
    go_on.set()
    await commit
    remove()
    if again == "after the commit":
        await tallies.update(tally, Tally.clicks.add(10))
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, clicks)


async def put(client: dynamoxy.Client, tally: Any) -> None:
    await client.model(VersionedTally).put(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("write", [put, put_in_a_batch, put_by_a_writer])
async def test_puts_that_overlap_leave_an_instance_that_can_be_saved(
    client: dynamoxy.Client, write: Callable[[dynamoxy.Client, Any], Awaitable[None]]
) -> None:
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    sent = asyncio.Event()
    waiting = [asyncio.Event(), asyncio.Event()]
    turns = iter(waiting)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        mine = next(turns, None)
        response = await call_next(request)
        sent.set()
        if mine is not None:
            await mine.wait()
        return response

    remove = client.use(middleware)
    writes = []
    for clicks in (1, 2):
        sent.clear()
        tally.clicks = clicks
        writes.append(asyncio.ensure_future(write(client, tally)))
        await sent.wait()
    for turn, writing in zip(waiting, writes, strict=True):  # answered in the order they were made
        turn.set()
        await writing
    remove()
    tally.views = 1
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.clicks, stored.views) == (2, 1)


@pytest.mark.usefixtures("tables")
async def test_a_refresh_answered_after_other_tasks_writes_does_not_bring_older_values(client: dynamoxy.Client) -> None:
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    has_read, late = asyncio.Event(), asyncio.Event()
    cut = False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            has_read.set()
            await late.wait()
        elif cut:
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    refreshing = asyncio.ensure_future(tallies.refresh(tally))
    await has_read.wait()
    await tallies.patch(tally, {"views": tally.views + 1}, fields=[VersionedTally.views])
    cut = True
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(1))
    cut = False
    late.set()
    await refreshing
    assert (tally.views, tally.clicks) == (1, 1)
    await tallies.patch(tally, {"views": tally.views + 1}, fields=[VersionedTally.views])
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (2, 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("late", [by_update, by_transaction])
async def test_an_update_answered_after_another_tasks_cut_save_does_not_undo_it(
    client: dynamoxy.Client, late: Write
) -> None:
    """The instance takes the older item then, with what the save() was to store: made again, it finds itself."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))

    async def refreshed_and_saved() -> None:
        await tallies.refresh(tally)
        tally.clicks = 1
        await tallies.save(tally)

    applied, answer = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal older
        response = await call_next(request)
        if asyncio.current_task() is updating and request.operation != "GetItem":
            applied.set()
            await answer.wait()
        elif request.operation == "PutItem":
            raise asyncio.CancelledError
        elif request.operation == "GetItem" and asyncio.current_task() is updating:
            return older  # what a transaction reads back may be as old
        elif request.operation == "GetItem":
            older = response
        return response

    older: Any = None
    remove = client.use(middleware)
    updating = asyncio.ensure_future(late(client, tallies, tally))
    await applied.wait()
    with pytest.raises(asyncio.CancelledError):
        await refreshed_and_saved()
    answer.set()
    await updating
    remove()
    assert (tally.views, tally.clicks) == (1, 1)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (tally.views, tally.clicks) == (1, 1)


@pytest.mark.usefixtures("tables")
async def test_a_save_after_a_refresh_stores_what_was_assigned_when_another_task_was_cut_before_it(
    client: dynamoxy.Client,
) -> None:
    """The cut update was planned while the instance had that value already, which the refresh() took back."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    has_read, go_on = asyncio.Event(), asyncio.Event()
    cut = True

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem" and not go_on.is_set():
            has_read.set()
            await go_on.wait()
        elif request.operation == "UpdateItem" and cut:
            raise asyncio.CancelledError
        return response

    remove = client.use(middleware)
    tally.views = 1
    refreshing = asyncio.ensure_future(tallies.refresh(tally))
    await has_read.wait()
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(1))
    cut = False
    go_on.set()
    await refreshing
    remove()
    assert (tally.views, tally.clicks) == (0, 1)
    tally.views = 1
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("changed", [False, True])
async def test_refreshes_at_once_read_once_each_and_leave_an_instance_that_can_be_saved(
    client: dynamoxy.Client, changed: bool
) -> None:
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    if changed:
        await tallies.update(VersionedTally.tally_id.eq("t1"), VersionedTally.views.add(1))
    with dynamoxy.collect() as usage:
        await asyncio.gather(*(tallies.refresh(tally) for _ in range(12)))
    assert len(usage.records) == 12
    tally.clicks = 1
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (int(changed), 1)


async def test_a_put_planned_again_after_a_refresh_does_not_give_its_version_to_what_was_read() -> None:
    class Named(VersionedTally, table="shared-named-tallies"):
        name: Attr[str] = field(unique=True)

    async with testing.memory_client(tables=(Named,)) as client:
        tallies = client.model(Named)
        tally = await tallies.create(Named(tally_id="t1", name="Ada"))
        other = await tallies.get_or_raise(Named.tally_id.eq("t1"))
        sent = 0

        async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal sent
            sent += request.operation == "TransactWriteItems"
            if sent == 1 and request.operation == "TransactWriteItems":
                sent += 1
                await tallies.update(other, Named.name.set("Grace"))  # another writer: the put is planned again
                await tallies.refresh(tally)  # and another task reads the instance before that
            return await call_next(request)

        client.use(middleware)
        tally.clicks, tally.name = 1, "Joan"
        await tallies.put(tally)
        tally.views = 1
        with pytest.raises(dynamoxy.VersionConflictError):
            await tallies.save(tally)
        await tallies.refresh(tally)
        assert (tally.clicks, tally.name) == (1, "Joan")


class LabelledTally(Model, table="shared-labelled-tallies"):
    """An update of either count renders the label, and sets the time."""

    tally_id: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)
    stars: Attr[int] = field(default=0)
    label: Attr[str | None] = field(template="{views}/{clicks}")
    updated_at: Attr[datetime | None] = dynamoxy.updated_at()


async def answered_in_turns(
    client: dynamoxy.Client,
    writes: list[Callable[[], Awaitable[Any]]],
    order: Sequence[int],
    between: Callable[[int], Awaitable[Any]] | None = None,
) -> None:
    """Makes the ``writes`` in turn, all planned before the first is applied, and answers them in ``order``."""
    planned, answers = [asyncio.Event() for _ in writes], [asyncio.Event() for _ in writes]
    applied, go = [asyncio.Event() for _ in writes], [asyncio.Event() for _ in writes]
    mine: dict[Any, int] = {}

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        number = mine.get(asyncio.current_task())
        if number is None or request.operation == "GetItem":
            return await call_next(request)
        planned[number].set()
        await go[number].wait()
        response = await call_next(request)  # refused, it is planned and made again
        applied[number].set()
        await answers[number].wait()
        return response

    async def run(number: int) -> None:
        mine[asyncio.current_task()] = number
        await writes[number]()

    remove = client.use(middleware)
    tasks = [asyncio.ensure_future(run(number)) for number in range(len(writes))]
    for one in planned:
        await one.wait()
    for number in range(len(writes)):
        go[number].set()
        await applied[number].wait()
        if between is not None:
            await between(number)
    for number in order:
        answers[number].set()
        await tasks[number]
    remove()


@pytest.mark.parametrize("model", [Tally, LabelledTally])
@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
@pytest.mark.parametrize("upsert", [False, True])
async def test_a_save_after_two_updates_at_once_undoes_neither(
    client: dynamoxy.Client, model: Any, upsert: bool, order: tuple[int, int]
) -> None:
    """The answers come in any order: the later one may be of the update that was applied first."""
    await client.create_tables(model)
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    await answered_in_turns(
        client,
        [
            lambda: tallies.update(tally, model.views.add(1), upsert=upsert),
            lambda: tallies.update(tally, model.clicks.add(1), upsert=upsert),
        ],
        order,
    )
    assert (tally.views, tally.clicks) == (1, 1)
    held = (tally.label, tally.updated_at) if model is LabelledTally else None
    if model is LabelledTally:
        stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
        assert held == (stored.label, stored.updated_at) == ("1/1", stored.updated_at)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 1)
    assert dynamoxy.changes(tally) == []


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
@pytest.mark.parametrize("second", [1, -1])
async def test_updates_of_one_attribute_at_once_leave_the_instance_behind(
    client: dynamoxy.Client, second: int, order: tuple[int, int]
) -> None:
    """Nothing tells which answer is the later one, also when the attribute is back at its first value."""
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    await answered_in_turns(
        client,
        [lambda: tallies.update(tally, Tally.views.add(1)), lambda: tallies.update(tally, Tally.views.add(second))],
        order,
    )
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="two tasks changed the same attribute"):
        await tallies.save(tally)
    await tallies.refresh(tally)
    assert tally.views == 1 + second
    await tallies.save(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("ends", ["update", "refresh"])
async def test_an_instance_behind_stays_so_for_answers_of_earlier_updates(client: dynamoxy.Client, ends: str) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    one = lambda: tallies.update(tally, Tally.views.add(1))  # noqa: E731
    # Applied before the second one of views, and answered last: it holds none of that one.
    await answered_in_turns(client, [one, lambda: tallies.update(tally, Tally.clicks.add(1)), one], (0, 2, 1))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tallies.save(tally)
    if ends == "update":  # alone, it answers with the item
        await tallies.update(tally, Tally.views.add(1))
    else:
        await tallies.refresh(tally)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (2 + (ends == "update"), 1)


@pytest.mark.usefixtures("tables")
async def test_a_refresh_answered_after_an_instance_fell_behind_reads_again(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    refreshing: list[asyncio.Future[Any]] = []
    read, answer = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if refreshing and asyncio.current_task() is refreshing[0] and not read.is_set():
            read.set()
            await answer.wait()
        return response

    client.use(held)
    late_planned, first_answered = asyncio.Event(), asyncio.Event()

    async def in_turn(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "UpdateItem" and asyncio.current_task() is late:
            late_planned.set()
            await first_answered.wait()
            refreshing.append(asyncio.ensure_future(tallies.refresh(tally)))
            await read.wait()
        return await call_next(request)

    client.use(in_turn)
    late = asyncio.ensure_future(tallies.update(tally, Tally.views.add(1)))
    await late_planned.wait()
    await tallies.update(tally, Tally.views.add(1))
    first_answered.set()
    await late
    answer.set()
    await refreshing[0]
    assert tally.views == 2
    await tallies.save(tally)
    assert (await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)).views == 2


@pytest.mark.usefixtures("tables")
async def test_updates_that_set_one_attribute_to_one_value_can_be_saved(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    write = lambda: tallies.update(tally, Tally.views.set(5))  # noqa: E731
    await answered_in_turns(client, [write, write], (1, 0))
    await tallies.save(tally)
    assert (await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)).views == 5


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
async def test_the_newer_answer_also_brings_what_another_writer_changed(
    client: dynamoxy.Client, order: tuple[int, int]
) -> None:
    await client.create_tables(LabelledTally)
    tallies = client.model(LabelledTally)
    tally = await tallies.create(LabelledTally(tally_id="t1"))
    key = LabelledTally.tally_id.eq("t1")

    async def between(number: int) -> None:
        if number == 0:
            await tallies.update(key, LabelledTally.stars.add(7))

    await answered_in_turns(
        client,
        [
            lambda: tallies.update(tally, LabelledTally.views.add(1)),
            lambda: tallies.update(tally, LabelledTally.clicks.add(1)),
        ],
        order,
        between,
    )
    await tallies.save(tally)
    stored = await tallies.get_or_raise(key, consistent=True)
    assert (stored.views, stored.clicks, stored.stars, stored.label) == (1, 1, 7, "1/1")


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("last", ["update", "refresh"])
async def test_an_update_answered_while_the_instance_is_behind_is_not_hidden_by_an_older_item(
    client: dynamoxy.Client, last: str
) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    steps: dict[Any, list[asyncio.Event]] = {}

    async def in_steps(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        mine = steps.pop(asyncio.current_task(), None)
        if mine is None:
            return await call_next(request)
        planned, go, applied, answer = mine
        planned.set()
        await go.wait()
        response = await call_next(request)
        applied.set()
        await answer.wait()
        return response

    async def start(call: Callable[[], Awaitable[Any]]) -> tuple[asyncio.Event, asyncio.Event, asyncio.Event, Any]:
        """The call, planned and not sent: what sends it, tells that it was applied and answers it, and its task."""
        planned, go, applied, answer = mine = [asyncio.Event() for _ in range(4)]

        async def run() -> None:
            steps[asyncio.current_task()] = mine
            await call()

        task = asyncio.ensure_future(run())
        await planned.wait()
        return go, applied, answer, task

    client.use(in_steps)
    clicks = [await start(lambda: tallies.update(tally, Tally.clicks.add(1))) for _ in range(2)]
    views = await start(lambda: tallies.update(tally, Tally.views.add(1)))
    for go, _, answer, task in clicks:  # both change one attribute: nothing tells which answer is the later one
        go.set()
        answer.set()
        await task
    calls = {"update": lambda: tallies.update(tally, Tally.clicks.add(1)), "refresh": lambda: tallies.refresh(tally)}
    older = await start(calls[last])
    for go, applied, _, _ in (older, views):  # the older item is made without the view, and answered after it
        go.set()
        await applied.wait()
    for _, _, answer, task in (views, older):
        answer.set()
        await task
    with contextlib.suppress(dynamoxy.ConditionalCheckFailedError):  # refused until a refresh(), or right
        await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 3 if last == "update" else 2)


@pytest.mark.usefixtures("tables")
async def test_an_update_answered_after_a_save_does_not_take_the_saved_values_back(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))

    async def save() -> None:
        tally.clicks = 5
        await tallies.save(tally)

    await answered_in_turns(client, [lambda: tallies.update(tally, Tally.views.add(1)), save], (1, 0))
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 5)


@pytest.mark.parametrize("shared", [False, True])
async def test_a_save_after_updates_at_once_undoes_none_or_is_refused(shared: bool) -> None:
    """Up to three tasks, whose updates change fields of their own, or the same ones."""
    refused = 0
    for seed in range(500):
        chance = random.Random(seed)

        async def middleware(
            request: dynamoxy.Request, call_next: dynamoxy.CallNext, chance: random.Random = chance
        ) -> dynamoxy.Response:
            for _ in range(chance.randrange(4)):
                await asyncio.sleep(0)
            response = await call_next(request)
            for _ in range(chance.randrange(4)):
                await asyncio.sleep(0)
            return response

        async def count(tallies: Tallies, tally: Any, names: list[str], chance: random.Random = chance) -> None:
            for _ in range(chance.randrange(1, 3)):
                action = getattr(LabelledTally, chance.choice(names)).add(chance.choice([1, 1, -1]))
                # A transaction is not planned again when the label changed meanwhile: it is refused, and made nothing.
                refusals = dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError
                with contextlib.suppress(*refusals):
                    match chance.choice(["update", "update", "upsert", "token", "transaction", "refresh"]):
                        case "update":
                            await tallies.update(tally, action)
                        case "upsert":
                            await tallies.update(tally, action, upsert=True)
                        case "refresh":
                            await tallies.refresh(tally)
                        case "token":
                            await tallies.update(tally, action, token=f"{chance.random()}")
                        case _:
                            async with tallies.client.transaction() as tx:
                                tx.update(tally, action)

        async with testing.memory_client(
            tables=(LabelledTally,), retry=dynamoxy.RetryPolicy(max_attempts=10)
        ) as client:
            tallies: Tallies = client.model(LabelledTally)
            tally = await tallies.create(LabelledTally(tally_id="t1"))
            client.use(middleware)
            fields = ["views", "clicks", "stars"]
            await asyncio.gather(*(count(tallies, tally, fields if shared else [name]) for name in fields))
            (before,) = testing.items(client, LabelledTally)
            try:
                await tallies.save(tally)
            except dynamoxy.ConditionalCheckFailedError:
                refused += 1
                continue
            (after,) = testing.items(client, LabelledTally)
            assert [before[name] for name in fields] == [after[name] for name in fields], f"seed {seed}"
    assert (refused > 0) == shared


@pytest.mark.parametrize("block", range(4))
async def test_no_answered_write_of_a_shared_versioned_instance_is_undone(block: int) -> None:
    """Two tasks count on fields of their own of one instance, while calls are cut before and after they were sent."""
    for seed in range(block * 250, (block + 1) * 250):
        chance = random.Random(seed)

        async def middleware(
            request: dynamoxy.Request, call_next: dynamoxy.CallNext, chance: random.Random = chance
        ) -> dynamoxy.Response:
            fate = chance.random() if request.operation != "GetItem" else 1.0
            for _ in range(chance.randrange(4)):
                await asyncio.sleep(0)
            if fate < 0.1:
                raise asyncio.CancelledError
            response = await call_next(request)
            for _ in range(chance.randrange(4)):
                await asyncio.sleep(0)
            if fate < 0.35:
                raise asyncio.CancelledError
            return response

        async def count(tallies: Tallies, tally: Any, name: str, chance: random.Random = chance) -> None:
            for _ in range(3):
                kind = chance.choice(["save", "update", "transaction", "patch"])
                while True:
                    try:
                        if kind == "update":
                            await tallies.update(tally, getattr(VersionedTally, name).add(1))
                        elif kind == "patch":
                            field_path = getattr(VersionedTally, name)
                            await tallies.patch(tally, {name: getattr(tally, name) + 1}, fields=[field_path])
                        elif kind == "transaction":
                            async with tallies.client.transaction() as tx:
                                tx.update(tally, getattr(VersionedTally, name).add(1))
                        else:
                            setattr(tally, name, getattr(tally, name) + 1)
                            await tallies.save(tally)
                        break
                    except asyncio.CancelledError:
                        continue
                    except (dynamoxy.VersionConflictError, dynamoxy.TransactionCanceledError):
                        await tallies.refresh(tally)

        async with testing.memory_client(tables=(VersionedTally,)) as client:
            tallies: Tallies = client.model(VersionedTally)
            tally = await tallies.create(VersionedTally(tally_id="t1"))
            client.use(middleware)
            await asyncio.gather(count(tallies, tally, "views"), count(tallies, tally, "clicks"))
            (stored,) = testing.items(client, VersionedTally)
            assert min(stored["views"], stored["clicks"]) >= 3, f"seed {seed}: {stored}"


class NamedTally(Model, table="shared-named-tallies"):
    tally_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    clicks: Attr[int] = field(default=0)
    views: Attr[int] = field(default=0)


@pytest.mark.parametrize("model", [Tally, RuledTally, VersionedTally])
@pytest.mark.parametrize("write", [by_update, by_patch, by_token, by_transaction])
@pytest.mark.parametrize("whole", ["save", "put"])
async def test_a_save_after_a_cut_update_stores_what_was_assigned_before_the_update(
    client: dynamoxy.Client, model: Any, write: Write, whole: str
) -> None:
    """The update stored none of it: a save() that left it out would lose it, and say that it is stored."""
    await client.create_tables(model)
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    cut = True

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if cut and request.operation != "GetItem":
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    tally.clicks = 5
    with pytest.raises(asyncio.CancelledError):
        await write(client, tallies, tally)
    cut = False
    await getattr(tallies, whole)(tally)
    stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (tally.views, tally.clicks) == (1, 5)


class Profile(Model, table="shared-profiles"):
    profile_id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    clicks: Attr[int] = field(default=0)
    place: Attr[dict[str, str]] = field(default_factory=dict)
    log: Attr[list[str]] = field(default_factory=list)
    tags: Attr[set[str]] = field(default_factory=set)


class VersionedProfile(Profile, table="shared-versioned-profiles"):
    version: Attr[str] = dynamoxy.version()


PARTS: dict[str, tuple[Callable[[Any], object], Callable[[Any], Any]]] = {
    "a member": (lambda profile: profile.place.update(street="Storgatan"), lambda m: m.place["city"].set("Lund")),
    "an element": (lambda profile: profile.log.append("mine"), lambda m: m.log.append(["cut"])),
    "a tag": (lambda profile: profile.tags.add("mine"), lambda m: m.tags.add({"cut"})),
    "a number": (lambda profile: setattr(profile, "clicks", 5), lambda m: m.clicks.add(1)),
}


@pytest.mark.parametrize("model", [Profile, VersionedProfile])
@pytest.mark.parametrize("part", PARTS)
@pytest.mark.parametrize("whole", ["save", "put"])
async def test_an_update_of_a_part_of_a_changed_value_is_refused_before_it_is_sent(
    client: dynamoxy.Client, model: Any, part: str, whole: str
) -> None:
    """The instance would show one change and the item hold the other: a save() of either loses one without an error."""
    change, action = PARTS[part]
    await client.create_tables(model)
    profiles: Tallies = client.model(model)
    profile = await profiles.create(model(profile_id="p1", place={"zip": "1"}, log=["a"], tags={"a"}))
    change(profile)
    changed = copy.deepcopy(profile)
    before = await profiles.get_or_raise(model.profile_id.eq("p1"), consistent=True)
    for _ in range(2):
        with pytest.raises(
            dynamoxy.ConditionalCheckFailedError, match=r"was not sent: it changes a part of \w+, which"
        ):
            await profiles.update(profile, action(model))
    assert profile == changed
    assert await profiles.get_or_raise(model.profile_id.eq("p1"), consistent=True) == before
    await getattr(profiles, whole)(profile)
    saved = profile.copy()
    await profiles.update(profile, action(model))
    stored = await profiles.get_or_raise(model.profile_id.eq("p1"), consistent=True)
    assert stored == profile
    assert stored != saved


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("model", [Tally, RuledTally])
@pytest.mark.parametrize("write", [by_update, by_token, by_transaction])
@pytest.mark.parametrize("cut", ["as it is answered", "as its item is read back"])
async def test_a_save_after_a_cut_update_does_not_undo_it_with_another_tasks_answer(
    client: dynamoxy.Client, model: Any, write: Write, cut: str
) -> None:
    """What that answer made of the instance since the update was planned is no change of the application's."""
    if write is by_update and cut == "as its item is read back":
        pytest.skip("its answer is the item")
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    planned, go = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if asyncio.current_task() is not first:
            return await call_next(request)
        if request.operation != "GetItem":
            planned.set()
            await go.wait()
        response = await call_next(request)
        if cut == "as it is answered" or request.operation == "GetItem":
            raise asyncio.CancelledError
        return response

    remove = client.use(middleware)
    first = asyncio.ensure_future(write(client, tallies, tally))
    await planned.wait()
    await tallies.update(tally, model.views.add(1))
    go.set()
    with pytest.raises(asyncio.CancelledError):
        await first
    remove()
    assert tally.views == 1
    tally.clicks = 1
    await tallies.save(tally)
    stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (2, 1)


async def test_an_update_repeated_with_its_token_does_not_bring_older_values(client: dynamoxy.Client) -> None:
    """It answers with the item as it reads it, which another task's update may have changed by then."""
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    tally = await tallies.create(NamedTally(tally_id="t1", name="Ada"))
    token = uuid.uuid4().hex
    has_read, answer, reads = asyncio.Event(), asyncio.Event(), 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal reads
        response = await call_next(request)
        if request.operation == "GetItem" and asyncio.current_task() is repeating:
            reads += 1
            if reads == 2:  # the one that it answers with
                has_read.set()
                await answer.wait()
        return response

    await tallies.update(tally, NamedTally.name.set("Grace"), token=token)
    remove = client.use(middleware)
    repeating = asyncio.ensure_future(tallies.update(tally, NamedTally.name.set("Grace"), token=token))
    await has_read.wait()
    await tallies.update(tally, NamedTally.clicks.add(1))
    answer.set()
    await repeating
    remove()
    await tallies.save(tally)
    stored = await tallies.get_or_raise(NamedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.name, stored.clicks) == ("Grace", 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("write", [by_token, by_transaction])
async def test_an_update_of_an_instance_read_meanwhile_is_not_counted_twice(
    client: dynamoxy.Client, write: Write
) -> None:
    """The instance would hold a count that was never stored with the item's own version, and save() store it."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    fails = True

    def loaded(_instance: Any, _context: Any) -> None:
        if fails:
            raise RuntimeError("the hook's own")

    client.hook("after_load", VersionedTally)(loaded)
    with pytest.raises(RuntimeError):
        await tallies.update(tally, VersionedTally.clicks.add(1))  # applied: the instance is behind it
    fails = False
    tally.version = (await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)).version
    applied, answer = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "TransactWriteItems":
            applied.set()
            await answer.wait()
        return response

    remove = client.use(middleware)
    writing = asyncio.ensure_future(write(client, tallies, tally))
    await applied.wait()
    await tallies.refresh(tally)
    answer.set()
    await writing
    remove()
    assert (tally.views, tally.clicks) == (1, 1)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("model", [Tally, VersionedTally])
async def test_a_save_that_a_refresh_overtook_does_not_answer_without_being_made(
    client: dynamoxy.Client, model: Any
) -> None:
    """The refresh() takes back what was assigned while the save() finds an earlier write of the instance stored."""
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    cut = True
    refused, go = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        try:
            response = await call_next(request)
        except dynamoxy.ConditionalCheckFailedError:
            refused.set()
            await go.wait()
            raise
        if cut:
            raise asyncio.CancelledError
        return response

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, model.views.add(1))
    cut = False
    tally.clicks = 5
    saving = asyncio.ensure_future(tallies.save(tally))
    await refused.wait()
    await tallies.refresh(tally)
    go.set()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await saving
    remove()
    await tallies.refresh(tally)
    assert (tally.views, tally.clicks) == (1, 0)
    tally.clicks = 5
    await tallies.save(tally)


async def test_delete_many_does_not_report_an_item_that_another_task_wrote_meanwhile(client: dynamoxy.Client) -> None:
    """The instance is loaded as the others are read, and forgets its stored copy before its delete is planned."""
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    tally = await tallies.create(NamedTally(tally_id="t1", name="Ada"))
    await tallies.create(NamedTally(tally_id="t2", name="Grace"))

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "GetItem":
            raise dynamoxy.ThrottlingError("slow down")
        response = await call_next(request)
        if request.operation == "BatchGetItem":
            async with client.transaction() as tx:
                tx.update(tally, NamedTally.clicks.add(1))
            remove()
        return response

    remove = client.use(middleware)
    assert await tallies.delete_many([tally, NamedTally.tally_id.eq("t2")]) == 2
    assert await tallies.scan().consistent().all() == []


@pytest.mark.usefixtures("tables")
async def test_an_update_cut_after_settling_does_not_take_back_what_was_read_meanwhile(client: dynamoxy.Client) -> None:
    """The instance got its values from before the call again, and a save() stored them."""
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    committed, reading = False, asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal committed
        if request.operation == "GetItem" and committed and asyncio.current_task() is updating:
            reading.set()
            await asyncio.Event().wait()  # until it is cancelled
        response = await call_next(request)
        if request.operation == "UpdateItem":
            raise asyncio.CancelledError
        committed |= request.operation == "TransactWriteItems"
        return response

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.clicks.add(1))
    updating = asyncio.ensure_future(tallies.update(tally, Tally.views.add(1), token=uuid.uuid4().hex))
    await reading.wait()
    await tallies.refresh(tally)
    updating.cancel()
    with pytest.raises(asyncio.CancelledError):
        await updating
    remove()
    assert (tally.clicks, tally.views) == (1, 1)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.clicks, stored.views) == (1, 1)


async def test_an_update_found_stored_does_not_take_back_what_another_task_was_answered(
    client: dynamoxy.Client,
) -> None:
    """The item was read before the other task's update, and its answer came after that one's."""
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    tally = await tallies.create(NamedTally(tally_id="t1", name="Ada"))
    token, cut = uuid.uuid4().hex, True
    has_read, answer = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if cut and request.operation == "TransactWriteItems":
            raise asyncio.CancelledError
        if request.operation == "GetItem" and asyncio.current_task() is repeating and not has_read.is_set():
            has_read.set()
            await answer.wait()
        return response

    repeating: asyncio.Future[Any] | None = None
    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, NamedTally.name.set("Grace"), token=token)
    cut = False
    repeating = asyncio.ensure_future(tallies.update(tally, NamedTally.name.set("Grace"), token=uuid.uuid4().hex))
    await asyncio.wait_for(has_read.wait(), 10)
    await tallies.update(tally, NamedTally.clicks.add(1))
    answer.set()
    await repeating
    remove()
    assert (tally.name, tally.clicks) == ("Grace", 1)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(NamedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.name, stored.clicks) == ("Grace", 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("between", [None, 9])
async def test_a_save_after_two_cut_updates_stores_neither_ones_older_value(
    client: dynamoxy.Client, between: int | None
) -> None:
    """The second settles the first, and is what the save() finds: it still knows what the first one set."""
    tallies = client.model(Tally)
    await tallies.create(Tally(tally_id="t1"))
    tally = Tally(tally_id="t1", clicks=5)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.clicks.set(3))
    if between is not None:
        tally.clicks = between
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.views.add(1))
    remove()
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 3 if between is None else between)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("last", [by_update, by_token, by_transaction])
async def test_a_save_after_two_updates_at_once_that_were_cut_replaces_neither(
    client: dynamoxy.Client, last: Write
) -> None:
    """The item shows the last of them only, which knows nothing of the other: the save() would undo that one."""
    tallies = client.model(Tally)
    await tallies.create(Tally(tally_id="t1"))
    tally = Tally(tally_id="t1", clicks=7)
    planned, go = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if asyncio.current_task() is waiting:
            planned.set()
            await go.wait()
        response = await call_next(request)
        if request.operation in {"UpdateItem", "TransactWriteItems"}:
            raise asyncio.CancelledError
        return response

    remove = client.use(middleware)
    waiting = asyncio.ensure_future(last(client, tallies, tally))
    await asyncio.wait_for(planned.wait(), 10)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.clicks.set(3))
    go.set()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    remove()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="may have changed clicks"):
        await tallies.save(tally)
    await tallies.refresh(tally)
    assert (tally.views, tally.clicks) == (1, 3)


@pytest.mark.usefixtures("tables")
async def test_a_put_undoes_no_cut_update_of_an_item_that_was_deleted_and_created_again(
    client: dynamoxy.Client,
) -> None:
    """What the instance holds came from the item before: ``run_shared("500002969", steps=16, rate=0.45)`` of #505."""
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    planned, go = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if asyncio.current_task() is not waiting:
            return await call_next(request)
        planned.set()
        await go.wait()
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(middleware)
    waiting = asyncio.ensure_future(tallies.update(tally, Tally.clicks.add(1)))
    await asyncio.wait_for(planned.wait(), 10)
    await tallies.update(tally, Tally.clicks.add(5))
    await tallies.delete(tally)
    await tallies.create(Tally(tally_id="t1"))  # another instance
    go.set()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    remove()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="may have changed clicks"):
        await tallies.put(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert stored.clicks == 1


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("clicks", [0, 7])
async def test_what_an_instance_held_while_a_call_settled_is_no_change_of_the_applications(
    client: dynamoxy.Client, clicks: int
) -> None:
    """A call that settles an earlier write is made on its item, which the instance does not take when it is refused.

    A write of another task may be planned in between. When that write changed a part of a value that the instance was
    made with, nothing tells whether it was assigned before or since.
    """
    tallies = client.model(Tally)
    await tallies.create(Tally(tally_id="t1", clicks=5))
    tally = Tally(tally_id="t1", clicks=clicks)  # never loaded: its clicks are the default, or its own
    cut, settled, planned, go = True, asyncio.Event(), asyncio.Event(), asyncio.Event()
    attempts = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal attempts
        attempts += asyncio.current_task() is refused
        if attempts == 2 and asyncio.current_task() is refused:  # on the item that it found
            assert tally.clicks == clicks
            settled.set()
            await go.wait()
            raise dynamoxy.ThrottlingError("slow down")
        if request.operation == "TransactWriteItems":
            planned.set()
            await asyncio.wait([refused])
        response = await call_next(request)
        if cut and request.operation in {"UpdateItem", "TransactWriteItems"}:
            raise asyncio.CancelledError
        return response

    async def write() -> None:
        async with client.transaction() as tx:
            tx.update(tally, Tally.clicks.add(4) if clicks else Tally.views.add(4))

    refused: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.views.add(1))
    refused = asyncio.ensure_future(tallies.update(tally, Tally.views.add(2)))
    await asyncio.wait_for(settled.wait(), 10)
    cut = False
    await tallies.update(Tally.key(Tally.tally_id.eq("t1")), Tally.clicks.add(1))
    cut = True
    writing = asyncio.ensure_future(write())
    await asyncio.wait_for(planned.wait(), 10)
    go.set()
    with pytest.raises(dynamoxy.ThrottlingError):
        await refused
    with pytest.raises(asyncio.CancelledError):
        await writing
    remove()
    if clicks:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="may have changed clicks"):
            await tallies.save(tally)
    else:
        await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == ((1, 10) if clicks else (5, 6))


async def test_a_save_after_a_cut_update_does_not_store_an_instance_that_never_saw_the_item(
    client: dynamoxy.Client,
) -> None:
    """A version says that nothing was undone unseen: a new instance holds nothing of the item its update found."""
    await client.create_tables(VersionedTally)
    tallies = client.model(VersionedTally)
    await tallies.create(VersionedTally(tally_id="t1", clicks=25))
    tally = VersionedTally(tally_id="t1", clicks=16)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.views.add(1))
    remove()
    with pytest.raises(dynamoxy.VersionConflictError):
        await tallies.save(tally)
    await tallies.refresh(tally)
    assert (tally.views, tally.clicks) == (1, 25)


@pytest.mark.parametrize("name", ["Joan", "Grace"])
async def test_a_repeated_commit_cut_as_it_looks_for_the_first_is_settled_by_the_next_save(
    client: dynamoxy.Client, name: str
) -> None:
    """The first was applied, so the instance is a write behind its item: save() would undo it."""
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    await tallies.create(NamedTally(tally_id="t1", name="Ada"))
    tally, other = [await tallies.get_or_raise(NamedTally.tally_id.eq("t1"), consistent=True) for _ in range(2)]
    token = uuid.uuid4().hex

    async def commit(instance: NamedTally, name: str) -> None:
        async with client.transaction(token=token) as tx:
            tx.update(instance, NamedTally.clicks.add(1), NamedTally.name.set(name))

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in {"GetItem", "BatchGetItem"}:
            raise asyncio.CancelledError
        return await call_next(request)

    await commit(other, "Grace")
    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await commit(tally, name)  # it reads what the first one left
    remove()
    tally.name = "Ada L."
    if name == "Joan":  # another request with the token: the name in the item is none that this instance stored
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="another writer changed it since"):
            await tallies.save(tally)
        return
    await tallies.save(tally)
    stored = await tallies.get_or_raise(NamedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.name, stored.clicks) == ("Ada L.", 1)


@pytest.mark.parametrize("alone", [True, False], ids=["update", "transaction"])
async def test_a_repeat_with_a_forgotten_token_cut_as_it_looks_is_settled_by_the_next_save(alone: bool) -> None:
    """DynamoDB forgot the token, and the item that holds its id says that the first was applied."""
    async with testing.memory_client(tables=(Tally,)) as client:
        tallies = client.model(Tally)
        await tallies.create(Tally(tally_id="t1"))
        tally, other = [await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True) for _ in range(2)]

        async def write(instance: Tally) -> None:
            if alone:
                await tallies.update(instance, Tally.clicks.add(1), token="again")
                return
            async with client.transaction(token="again") as tx:
                tx.update(instance, Tally.clicks.add(1))

        async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation in {"GetItem", "BatchGetItem"}:
                raise asyncio.CancelledError
            return await call_next(request)

        testing.set_time(client, 1_000_000)
        await write(other)
        testing.advance_time(client, 11 * 60)
        remove = client.use(middleware)
        with pytest.raises(asyncio.CancelledError):
            await write(tally)
        remove()
        tally.views = 3
        await tallies.save(tally)
        stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
        assert (stored.clicks, stored.views) == (1, 3)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("whole", ["save", "put"])
async def test_a_save_after_a_cut_upsert_that_created_the_item_is_made(client: dynamoxy.Client, whole: str) -> None:
    """The item was made of the values of the new instance: nobody else's are replaced."""
    tallies = client.model(VersionedTally)
    tally = VersionedTally(tally_id="t1", clicks=16)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.views.add(1), upsert=True)
    remove()
    await getattr(tallies, whole)(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 16)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize(
    ("model", "earlier"),
    [
        *((Tally, how) for how in ("update", "save", "put", "patch", "batch_put", "batch_writer", "transaction")),
        (RuledTally, "patch"),
        (RuledTally, "patch whose hook raises"),
    ],
)
async def test_an_instance_behind_stays_so_when_an_earlier_write_is_answered(
    client: dynamoxy.Client, model: Any, earlier: str
) -> None:
    """The answer holds nothing of the write whose item was not read back: a save() of it undid that write."""
    tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    applied, answer = asyncio.Event(), asyncio.Event()

    async def write() -> None:
        match earlier:
            case "update":
                await tallies.update(tally, model.clicks.add(1))
            case "patch" | "patch whose hook raises":
                await tallies.patch(tally, {"clicks": 1}, fields=[model.clicks])
            case "batch_put":
                await tallies.batch_put([tally])
            case "batch_writer":
                async with client.batch_writer() as batch:
                    await batch.put(tally)
            case "transaction":
                async with client.transaction() as tx:
                    tx.save(tally)
            case _:
                await getattr(tallies, earlier)(tally)

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "GetItem" and applied.is_set():
            raise dynamoxy.ThrottlingError("slow down")
        response = await call_next(request)
        if not applied.is_set() and request.operation != "GetItem":
            applied.set()
            await answer.wait()
        return response

    async def saved(_instance: Any, _context: Any) -> None:
        raise RuntimeError("the hook's own")

    remove = client.use(middleware)
    if "raises" in earlier:
        client.hook("after_save", model)(saved)
    if earlier != "update" and "patch" not in earlier:
        tally.clicks = 1
    writing = asyncio.ensure_future(write())
    await asyncio.wait_for(applied.wait(), 10)
    await by_transaction(client, tallies, tally)
    answer.set()
    with pytest.raises(RuntimeError) if "raises" in earlier else contextlib.nullcontext():
        await writing
    remove()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await tallies.save(tally)
    await tallies.update(tally, model.clicks.add(1))
    if "raises" not in earlier:
        await tallies.save(tally)
    assert (tally.views, tally.clicks) == (1, 2)


class Waiting(Model, table="shared-waiting"):
    note_id: Attr[str] = partition_key()
    mark: Attr[int] = field(default=0)
    seen: Attr[list[str]] = field(default_factory=list)
    log: Attr[list[str]] = field(default_factory=list)


class VersionedWaiting(Waiting, table="shared-versioned-waiting"):
    version: Attr[str] = dynamoxy.version()


class Sealed(Model, table="shared-sealed"):
    """Hooks store ``secret`` reversed: what an instance holds is never what its item does."""

    note_id: Attr[str] = partition_key()
    secret: Attr[str] = field(default="dlo")
    log: Attr[list[str]] = field(default_factory=list)

    @dynamoxy.after_load
    def open(self) -> None:
        self.secret = self.secret[::-1]


class VersionedSealed(Sealed, table="shared-versioned-sealed"):
    version: Attr[str] = dynamoxy.version()


async def seal(instance: Any, _context: Any) -> None:
    instance.secret = instance.secret[::-1]


async def saved_meanwhile(
    client: dynamoxy.Client,
    model: Any,
    how: str,
    assign: Callable[[Any], None],
    other: Callable[[Tallies, Any], Awaitable[Any]],
    hook: Callable[[Any], None] = lambda _: None,
) -> tuple[Tallies, Any, Callable[[], Awaitable[None]]]:
    """A write ``how`` of a note that waits in a ``before_save`` hook while ``other`` is answered, and its outcome."""
    await client.create_tables(model)
    notes = dynamoxy.Repository(client, model)
    first, note = await notes.create(model(note_id="a")), await notes.create(model(note_id="b"))
    waiting, answered = asyncio.Event(), asyncio.Event()

    async def wait(instance: Any, _context: Any) -> None:
        if instance is (first if how.startswith("later step") else note):
            waiting.set()
            await answered.wait()
            hook(note)

    client.hook("before_save", model)(wait)
    if issubclass(model, Sealed):  # it seals after the wait, and a read opens it
        client.hook("before_save", model)(seal)
        await notes.refresh(first)
        await notes.refresh(note)

    async def write() -> None:
        if how in ("save", "put"):
            await getattr(notes, how)(note)
            return
        transaction = client.transaction()
        if how.startswith("later step"):
            transaction.save(first)
        await getattr(transaction, how.split()[-1])(note).commit()

    assign(note)
    writing = asyncio.ensure_future(write())
    await asyncio.wait_for(waiting.wait(), 10)
    await other(notes, note)
    answered.set()
    await asyncio.wait([writing])

    async def outcome() -> None:
        await writing

    return notes, note, outcome


async def another_update(notes: Tallies, note: Any) -> None:
    await notes.update(note, type(note).log.append(["x"]))


def assign_mark(note: Any) -> None:
    note.mark = 8


HOW = ["save", "put", "transaction save", "transaction put", "later step save", "later step put"]


@pytest.mark.parametrize("how", HOW)
@pytest.mark.parametrize("model", [Waiting, VersionedWaiting])
async def test_a_save_stores_its_assignments_and_an_update_that_was_answered_as_it_waited(
    client: dynamoxy.Client, model: Any, how: str
) -> None:
    def assign(note: Any) -> None:
        note.mark = 8
        note.seen.append("me")  # in place

    notes, note, outcome = await saved_meanwhile(client, model, how, assign, another_update)
    await outcome()
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert (stored.mark, stored.seen, stored.log) == (8, ["me"], ["x"])
    assert note == stored


async def another_mark(notes: Tallies, note: Any) -> None:
    await notes.update(note, type(note).mark.set(5), type(note).log.append(["x"]))


async def reads_again(notes: Tallies, note: Any) -> None:
    await another_update(notes, type(note)(note_id=note.note_id))
    await notes.refresh(note)


@pytest.mark.parametrize("how", HOW)
@pytest.mark.parametrize(
    ("other", "mark", "names"),
    [
        pytest.param(another_mark, 5, "mark", id="an update that sets it"),
        pytest.param(reads_again, 0, "mark, seen", id="refresh()"),
    ],
)
@pytest.mark.parametrize("model", [Waiting, VersionedWaiting])
async def test_a_save_whose_assignment_an_answer_replaced_as_it_waited_is_refused(
    client: dynamoxy.Client, model: Any, how: str, other: Any, mark: int, names: str
) -> None:
    def assign(note: Any) -> None:
        note.mark = 8
        note.seen.append("me")  # in place

    notes, note, outcome = await saved_meanwhile(client, model, how, assign, other)
    versioned = model is VersionedWaiting
    refused = dynamoxy.VersionConflictError if versioned else dynamoxy.ConditionalCheckFailedError
    with pytest.raises(refused, match=rf"replaced what was assigned to {names},.*refresh\(\)"):
        await outcome()
    with pytest.raises(refused):  # made again it would be answered, and store nothing of it
        await notes.save(note)
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert (stored.mark, stored.seen, stored.log) == (mark, [], ["x"])
    await notes.refresh(note)
    assign(note)
    await notes.save(note)
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert (stored.mark, stored.seen, stored.log) == (8, ["me"], ["x"])


async def both_updates(notes: Tallies, note: Any) -> None:
    await notes.update(note, type(note).mark.set(8), type(note).log.append(["x"]))


async def assigned_again(notes: Tallies, note: Any) -> None:
    await another_update(notes, note)
    note.mark = 8


def change_nothing(_note: Any) -> None:
    pass


@pytest.mark.parametrize("how", HOW)
@pytest.mark.parametrize("model", [Waiting, VersionedWaiting])
@pytest.mark.parametrize(
    ("assign", "other", "hook", "mark"),
    [
        pytest.param(change_nothing, another_update, change_nothing, 0, id="nothing assigned"),
        pytest.param(assign_mark, both_updates, change_nothing, 8, id="the same value stored"),
        pytest.param(assign_mark, assigned_again, change_nothing, 8, id="assigned again"),
        pytest.param(change_nothing, another_update, assign_mark, 8, id="assigned by the hook"),
        pytest.param(assign_mark, another_update, assign_mark, 8, id="assigned by the hook as well"),
    ],
)
async def test_a_save_that_waited_and_lost_nothing_is_made(
    client: dynamoxy.Client, model: Any, how: str, assign: Any, other: Any, hook: Any, mark: int
) -> None:
    notes, _, outcome = await saved_meanwhile(client, model, how, assign, other, hook)
    await outcome()
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert (stored.mark, stored.log) == (mark, ["x"])


class VersionedName(Model, table="shared-versioned-names"):
    name_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


async def test_a_field_assigned_while_a_put_is_planned_again_is_stored_by_the_next_save(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(VersionedName)
    names = client.model(VersionedName)
    held = await names.create(VersionedName(name_id="n1", name="first"))
    await names.update(VersionedName.name_id.eq("n1"), VersionedName.name.set("second"))  # another application
    attempts = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal attempts
        if request.operation not in ("PutItem", "TransactWriteItems"):
            return await call_next(request)
        attempts += 1
        if attempts == 1:
            try:
                return await call_next(request)  # refused: the unique value is another one, so it is planned again
            finally:
                held.clicks = 2  # another task's
        await call_next(request)
        raise asyncio.CancelledError  # applied, and cut

    remove = client.use(middleware)
    held.views = 1
    with pytest.raises(asyncio.CancelledError):
        await names.put(held)
    remove()
    assert attempts == 2
    await names.save(held)
    stored = await names.get_or_raise(VersionedName.name_id.eq("n1"), consistent=True)
    assert (stored.views, stored.clicks, stored.name) == (1, 2, "first")


@pytest.mark.parametrize("between", ["nothing", "update", "save", "save while it reads"])
async def test_a_field_assigned_while_an_update_is_planned_again_is_stored_by_the_next_save(
    client: dynamoxy.Client, between: str
) -> None:
    """The update sets that field too; ``between``: the other task's write of the instance that is answered meanwhile.

    One that it saved itself in between is no such change: the update landed after it.
    """
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    held = await tallies.create(NamedTally(tally_id="t1", name="first"))
    await tallies.update(NamedTally.tally_id.eq("t1"), NamedTally.name.set("second"))  # another application
    attempts, nested = 0, False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal attempts, nested
        if attempts == 1 and not nested and request.operation == "GetItem" and between == "save while it reads":
            nested = True
            await tallies.save(held)
            nested = False
        if nested or request.operation != "TransactWriteItems":
            return await call_next(request)
        attempts += 1
        if attempts == 1:
            try:
                return await call_next(request)  # refused: the unique value is another one, so it is planned again
            finally:
                nested = True
                if between == "update":
                    await tallies.update(held, NamedTally.views.set(7))
                held.clicks = 9  # another task's
                if between == "save":
                    await tallies.save(held)
                nested = False
        await call_next(request)
        raise asyncio.CancelledError  # applied, and cut

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(held, NamedTally.name.set("third"), NamedTally.clicks.set(5))
    remove()
    assert attempts == 2
    await tallies.save(held)
    stored = await tallies.get_or_raise(NamedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.name, stored.clicks, stored.views) == (
        "third",
        5 if between.startswith("save") else 9,
        7 if between == "update" else 0,
    )


async def test_a_save_answered_after_a_later_update_leaves_that_updates_values_as_stored(
    client: dynamoxy.Client, tables: None
) -> None:
    """They were taken for assignments then, and written over what a cut update of the instance had stored since."""
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    applied, answer, cut = asyncio.Event(), asyncio.Event(), False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "PutItem" and not applied.is_set():
            applied.set()
            await answer.wait()
        if cut and request.operation == "UpdateItem":
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    tally.views = 1
    saving = asyncio.ensure_future(tallies.save(tally))
    await asyncio.wait_for(applied.wait(), 10)
    await tallies.update(tally, Tally.clicks.add(1))
    answer.set()
    await saving
    cut = True
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, Tally.clicks.add(1))
    cut = False
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (1, 2)


@pytest.mark.parametrize("model", [Tally, VersionedTally])
@pytest.mark.parametrize("lands", [False, True])
@pytest.mark.parametrize("second", ["save", "put", "update"])
async def test_a_field_assigned_while_a_cut_write_is_settled_outlives_that_the_settling_is_cut(
    client: dynamoxy.Client, tables: None, model: Any, lands: bool, second: str
) -> None:
    tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    writes = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal writes
        if request.operation not in ("PutItem", "UpdateItem"):
            return await call_next(request)
        writes += 1
        if writes == 3:  # the call finds the update of before (its first request), and writes again
            tally.views = 9  # another task's
        if writes == 3 and not lands:
            raise asyncio.CancelledError
        response = await call_next(request)
        if writes in (1, 3):
            raise asyncio.CancelledError
        return response

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, model.clicks.add(5))
    settling = tallies.update(tally, model.clicks.add(1)) if second == "update" else getattr(tallies, second)(tally)
    with pytest.raises(asyncio.CancelledError):
        await settling
    remove()
    assert (writes, tally.views) == (3, 9)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (9, 6 if second == "update" and lands else 5)


async def test_a_field_assigned_after_a_cut_save_is_stored_though_another_cut_call_settled_in_between(
    client: dynamoxy.Client, tables: None
) -> None:
    """The cut save is still under way as another call settles an earlier update: it keeps what it was called with."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    reading, read = asyncio.Event(), asyncio.Event()
    late: list[Callable[[], Awaitable[Any]]] = []
    step = "update"

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal step
        if step == "update" and request.operation == "UpdateItem":
            await call_next(request)
            raise asyncio.CancelledError  # applied, and cut
        if step == "token" and request.operation == "GetItem" and not reading.is_set():
            reading.set()
            await read.wait()
        if step == "save" and request.operation == "PutItem":
            try:
                return await call_next(request)
            except dynamoxy.ConditionalCheckFailedError:
                step = "save again"  # it found the update, settles it and writes again
                raise
        if step == "save again" and request.operation == "PutItem":
            late.append(lambda: call_next(request))
            raise asyncio.CancelledError  # cut on its way: it arrives later
        if step == "settle" and request.operation == "TransactWriteItems":
            raise asyncio.CancelledError
        return await call_next(request)

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(5))
    step = "token"
    with_token = asyncio.ensure_future(tallies.update(tally, VersionedTally.clicks.add(1), token=str(uuid.uuid4())))
    await asyncio.wait_for(reading.wait(), 10)
    step = "save"
    with pytest.raises(asyncio.CancelledError):
        await tallies.save(tally)
    tally.views = 21
    step = "settle"
    read.set()
    with pytest.raises(asyncio.CancelledError):
        await with_token
    assert tally.views == 21
    remove()
    await late[0]()
    await tallies.save(tally)
    stored = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (21, 5)


@pytest.mark.parametrize("other", ["refresh", "update"])
async def test_a_save_answered_after_an_update_is_seen_by_a_call_that_was_applied_before_it(
    client: dynamoxy.Client, tables: None, other: str
) -> None:
    """The call's item is older than the save's, whose answer came first: the next save does not store it."""
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    save_sent, save_goes, other_applied, other_answers = (asyncio.Event() for _ in range(4))
    watched = False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal watched
        if request.operation == "PutItem" and not save_sent.is_set():
            save_sent.set()
            await save_goes.wait()
        response = await call_next(request)
        if watched and request.operation in ("GetItem", "UpdateItem"):
            watched = False
            other_applied.set()
            await other_answers.wait()
        return response

    remove = client.use(middleware)
    tally.views = 1
    saving = asyncio.ensure_future(tallies.save(tally))
    await asyncio.wait_for(save_sent.wait(), 10)
    await tallies.update(tally, Tally.clicks.add(1))
    watched = True
    second = tallies.refresh(tally) if other == "refresh" else tallies.update(tally, Tally.clicks.add(1))
    calling = asyncio.ensure_future(second)
    await asyncio.wait_for(other_applied.wait(), 10)
    save_goes.set()
    await saving
    other_answers.set()
    await calling
    remove()
    # The first save undid the updates that it did not know, and the next one stores all of it.
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert stored.views == 1
    assert stored.clicks == (2 if other == "update" else 0)  # a refresh() reads what the save left


async def test_two_calls_that_settle_one_cut_write_leave_a_versioned_instance_the_values_of_its_version(
    client: dynamoxy.Client, tables: None
) -> None:
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    held = (tally.clicks, tally.version)
    settled, deleted = asyncio.Event(), asyncio.Event()
    puts = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal puts
        if request.operation == "PutItem":
            puts += 1
            if puts == 2:  # the save found the update, and writes on top of it
                settled.set()
                await deleted.wait()
                raise asyncio.CancelledError
        if request.operation == "DeleteItem":
            await settled.wait()
        response = await call_next(request)
        if request.operation == "UpdateItem":
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(1000))
    deleting = asyncio.ensure_future(tallies.delete(tally))
    await asyncio.sleep(0)  # it is made with the version of before
    saving = asyncio.ensure_future(tallies.save(tally))
    await asyncio.wait_for(deleting, 10)
    deleted.set()
    with pytest.raises(asyncio.CancelledError):
        await saving
    assert (tally.clicks, tally.version) == held


async def test_a_cut_settling_leaves_no_version_of_a_batch_put_that_was_deleted_since(
    client: dynamoxy.Client, tables: None
) -> None:
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    before = tally.version
    settled, deleted = asyncio.Event(), asyncio.Event()
    puts = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal puts
        puts += request.operation == "PutItem"
        if request.operation == "PutItem" and puts == 2:  # the save found the update, and writes on top of it
            settled.set()
            await deleted.wait()
            raise asyncio.CancelledError
        response = await call_next(request)
        if request.operation == "UpdateItem":
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(1000))
    saving = asyncio.ensure_future(tallies.save(tally))
    await asyncio.wait_for(settled.wait(), 10)
    await tallies.batch_put([tally])
    put = tally.version
    await tallies.delete(tally)
    deleted.set()
    with pytest.raises(asyncio.CancelledError):
        await saving
    assert put != before
    assert (tally.clicks, tally.version) == (0, put)  # the item's as it was deleted


@pytest.mark.parametrize("call", ["patch", "rewrite"])
@pytest.mark.parametrize("hooked", ["refresh", "update", "update of it"])
@pytest.mark.parametrize("model", [Waiting, VersionedWaiting])
async def test_a_patch_or_rewrite_whose_change_its_hook_replaced_is_not_counted_as_written(
    client: dynamoxy.Client, model: Any, hooked: str, call: str
) -> None:
    """A ``before_save`` hook reads the instance again, or sets what the call changed: then nothing was sent.

    An update of another field leaves the change, which is stored on the item that the hook left.
    """
    await client.create_tables(model)
    notes = dynamoxy.Repository(client, model)
    note = await notes.create(model(note_id="b"))
    calls = 0

    async def hook(instance: Any, _context: Any) -> None:
        nonlocal calls
        calls += 1
        if hooked == "refresh":
            await notes.refresh(instance)
        elif hooked == "update":
            await notes.update(instance, model.log.append(["x"]))
        else:
            await notes.update(instance, model.mark.set(5))

    client.hook("before_save", model)(hook)
    errors: list[Exception] = []
    if call == "patch":
        try:
            await notes.patch(note, {"mark": 8}, fields=["mark"])
        except dynamoxy.ConditionalCheckFailedError as error:
            errors.append(error)
        state = notes.schema.state(note)
        assert state is not None
        assert not state.behind
        assert note.mark == (8 if hooked == "update" else 0)
    else:
        result = await notes.rewrite(assign_eight, on_error=lambda error, _: errors.append(error))
        assert (result.written, result.failed) == ((1, 0) if hooked == "update" else (0, 1))
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert calls == 1
    if hooked == "update":
        assert not errors
        assert (stored.mark, stored.log) == (8, ["x"])
    else:
        assert "replaced what was assigned to mark" in str(errors[0])
        assert (stored.mark, stored.log) == (5 if "of it" in hooked else 0, [])


def assign_eight(note: Any) -> Any:
    note.mark = 8
    return note


async def another_secret(notes: Tallies, note: Any) -> None:
    await notes.update(note, type(note).secret.set("rehto"), type(note).log.append(["x"]))


async def updated_and_assigned_secret(notes: Tallies, note: Any) -> None:
    await another_update(notes, note)
    note.secret = "newer"


def assign_secret(note: Any) -> None:
    note.secret = "new"


@pytest.mark.parametrize("how", HOW)
@pytest.mark.parametrize("model", [Sealed, VersionedSealed])
@pytest.mark.parametrize(
    ("assign", "other", "secret"),
    [
        pytest.param(assign_secret, another_update, "new", id="kept"),
        pytest.param(assign_secret, reads_again, None, id="replaced"),
        pytest.param(assign_secret, another_secret, None, id="replaced by another"),
        pytest.param(change_nothing, another_update, "old", id="nothing assigned"),
        pytest.param(change_nothing, another_secret, "other", id="nothing assigned and another stored"),
        pytest.param(assign_secret, updated_and_assigned_secret, "newer", id="assigned again"),
    ],
)
async def test_a_field_that_hooks_store_in_another_form_is_not_lost_as_a_save_waits(
    client: dynamoxy.Client, model: Any, how: str, assign: Any, other: Any, secret: str | None
) -> None:
    """What an ``after_load`` hook gave a field differs from the item, and is no assignment (``None``: refused)."""
    notes, _, outcome = await saved_meanwhile(client, model, how, assign, other)
    if secret is None:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="replaced what was assigned to secret,"):
            await outcome()
        return
    await outcome()
    stored = await notes.get_or_raise(model.note_id.eq("b"))
    assert (stored.secret, stored.log) == (secret, ["x"])


class CutThenSlow:
    """Cuts the first write once it was applied, and holds the answer of the next read until ``go`` is set."""

    def __init__(self) -> None:
        self.cut, self.reading, self.go = False, asyncio.Event(), asyncio.Event()

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        reads = request.operation in {"GetItem", "BatchGetItem"}
        if not self.cut and not reads:
            self.cut = True
            raise asyncio.CancelledError
        if self.cut and reads and not self.reading.is_set():
            self.reading.set()
            await self.go.wait()
        return response


@pytest.mark.usefixtures("tables")
async def test_a_repeated_patch_does_not_take_back_an_update_answered_as_it_read(client: dynamoxy.Client) -> None:
    """It finds its first attempt in what it read, which is older than what the instance holds (#507)."""
    tallies = client.model(RuledTally)
    tally = await tallies.create(RuledTally(tally_id="t1"))
    middleware = CutThenSlow()
    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.patch(tally, {"views": 7}, fields=["views"])
    repeat = asyncio.ensure_future(tallies.patch(tally, {"views": 7}, fields=["views"]))
    await asyncio.wait_for(middleware.reading.wait(), 10)
    await tallies.update(tally, RuledTally.clicks.add(1))
    middleware.go.set()
    await repeat
    await tallies.save(tally)
    stored = await tallies.get_or_raise(RuledTally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (7, 1)


async def test_a_repeated_commit_of_a_save_does_not_take_back_an_update_answered_as_it_read() -> None:
    """DynamoDB forgot the token, so the repeat reads the item to find the first commit (#507)."""
    async with testing.memory_client(tables=(Tally,)) as client:
        tallies = client.model(Tally)
        tally = await tallies.create(Tally(tally_id="t1"))
        middleware = CutThenSlow()
        client.use(middleware)

        async def commit() -> None:
            async with client.transaction(token="again") as tx:
                tx.save(tally, condition=Tally.views == 0)

        testing.set_time(client, 1_000_000)
        tally.views = 5
        with pytest.raises(asyncio.CancelledError):
            await commit()
        testing.advance_time(client, 11 * 60)
        repeat = asyncio.ensure_future(commit())
        await asyncio.wait_for(middleware.reading.wait(), 10)
        await tallies.update(tally, Tally.clicks.add(1))
        middleware.go.set()
        await repeat
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
            await tallies.save(tally)  # nothing tells which of the two items is the newer one
        stored = await tallies.refresh(tally)
        assert (stored.views, stored.clicks) == (5, 1)


class Answers:
    """Holds answers of writes that were applied, until they are let through."""

    def __init__(self, client: dynamoxy.Client) -> None:
        self.waiting: tuple[str, asyncio.Event, asyncio.Event] | None = None
        self.refused = False
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        try:
            response = await call_next(request)
        except dynamoxy.DynamoxyError:
            if self.refused:
                await self.wait(request.operation)
            raise
        if not self.refused:
            await self.wait(request.operation)
        return response

    async def wait(self, operation: str) -> None:
        if self.waiting is not None and self.waiting[0] == operation:
            (_, arrived, answer), self.waiting = self.waiting, None
            arrived.set()
            await answer.wait()

    async def hold(
        self, operation: str, call: Awaitable[Any], *, refused: bool = False
    ) -> Callable[[], Awaitable[Any]]:
        """Makes ``call``, whose request is applied (or ``refused``), and gives what lets its answer through."""
        self.refused = refused
        applied, answer = asyncio.Event(), asyncio.Event()
        self.waiting = operation, applied, answer
        calling = asyncio.ensure_future(call)
        await asyncio.wait_for(applied.wait(), 10)

        async def let() -> Any:
            answer.set()
            return await calling

        return let


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("write", ["save", "put", "tx.save"])
async def test_a_put_answered_after_a_later_update_gives_only_what_it_changed(
    client: dynamoxy.Client, write: str
) -> None:
    """The item of the update is the newer one: an answer that comes after it takes none of it back."""
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))

    async def commit() -> None:
        async with client.transaction() as tx:
            tx.save(tally)

    tally.views = 5
    put = commit() if write == "tx.save" else getattr(tallies, write)(tally)
    saved = await answers.hold("TransactWriteItems" if write == "tx.save" else "PutItem", put)
    await tallies.update(tally, Tally.clicks.add(1))
    added = await answers.hold("UpdateItem", tallies.update(tally, Tally.clicks.add(1)))
    await saved()
    assert (tally.views, tally.clicks) == (5, 1)
    assert dynamoxy.changes(tally) == []
    await added()
    assert (tally.views, tally.clicks) == (5, 2)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (5, 2)


@pytest.mark.usefixtures("tables")
async def test_a_put_answered_after_a_read_that_was_older_gives_the_value_that_it_stored(
    client: dynamoxy.Client,
) -> None:
    """The read took the assigned value from the instance, as it was not stored then. Now it is."""
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    refreshed = await answers.hold("GetItem", tallies.refresh(tally))
    tally.views = 5
    saved = await answers.hold("PutItem", tallies.save(tally))
    await refreshed()
    assert tally.views == 0
    await saved()
    assert tally.views == 5
    assert dynamoxy.changes(tally) == []
    await tallies.save(tally)
    assert (await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)).views == 5


@pytest.mark.usefixtures("tables")
async def test_a_put_and_a_read_that_changed_one_value_leave_the_instance_behind(client: dynamoxy.Client) -> None:
    """Nothing tells which value is the later one, so that the next save() must not store either."""
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 5
    saved = await answers.hold("PutItem", tallies.save(tally))
    await tallies.update(Tally.tally_id.eq("t1"), Tally.views.set(9))  # by key: the instance does not hear of it
    await tallies.refresh(tally)
    await saved()
    assert dynamoxy.changes(tally) == []
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
        await tallies.save(tally)
    await tallies.refresh(tally)
    assert tally.views == 9
    await tallies.save(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("write", ["save", "put"])
async def test_a_versioned_put_answered_after_a_newer_item_leaves_the_instance_behind(
    client: dynamoxy.Client, write: str
) -> None:
    """The instance holds an older item with values of this put's: with either version, a save() would undo a write."""
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    refreshed = await answers.hold("GetItem", tallies.refresh(tally))
    tally.views = 5
    saved = await answers.hold("PutItem", getattr(tallies, write)(tally))
    await refreshed()
    tally.views = 5
    await saved()
    assert dynamoxy.changes(tally) == []  # it stored that
    with pytest.raises(dynamoxy.VersionConflictError):
        await tallies.save(tally)
    with pytest.raises(dynamoxy.VersionConflictError):  # nor does a put(), which checks no version
        await tallies.put(tally)
    await tallies.refresh(tally)
    assert tally.views == 5
    await tallies.save(tally)


@pytest.mark.usefixtures("tables")
async def test_an_answer_that_an_instance_behind_does_not_take_ends_the_change_that_it_replaced(
    client: dynamoxy.Client,
) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 5
    saved = await answers.hold("PutItem", tallies.save(tally))
    tally.clicks = 3
    await tallies.save(tally)
    replaced = await answers.hold("UpdateItem", tallies.update(tally, Tally.clicks.set(8)))
    await saved()
    await replaced()
    await tallies.update(tally, Tally.views.add(1))
    assert tally.clicks == 8
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (6, 8)


@pytest.mark.usefixtures("tables")
async def test_what_was_assigned_before_a_late_answer_of_a_put_stays_a_change(client: dynamoxy.Client) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 5
    saved = await answers.hold("PutItem", tallies.save(tally))
    await tallies.update(tally, Tally.clicks.add(1))
    tally.views = 6
    await saved()
    assert (tally.views, tally.clicks) == (6, 1)
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (6, 1)


@pytest.mark.usefixtures("tables")
async def test_a_late_answer_of_a_put_does_not_end_that_the_instance_is_behind(client: dynamoxy.Client) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.clicks = 3
    first = await answers.hold("PutItem", tallies.save(tally))
    tally.views = 5
    second = await answers.hold("PutItem", tallies.save(tally))
    await tallies.update(Tally.tally_id.eq("t1"), Tally.views.set(9))
    await tallies.refresh(tally)
    await second()  # both changed views
    await first()  # clicks only, as the instance holds them
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
        await tallies.save(tally)
    await tallies.refresh(tally)
    assert (tally.views, tally.clicks) == (9, 3)


@pytest.mark.usefixtures("tables")
async def test_what_a_read_gave_during_an_update_is_no_change(client: dynamoxy.Client) -> None:
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    updated = await answers.hold("UpdateItem", tallies.update(tally, VersionedTally.views.set(5)))
    await tallies.update(VersionedTally.tally_id.eq("t1"), VersionedTally.views.set(9))
    await tallies.refresh(tally)
    await updated()  # its item is the older one
    assert dynamoxy.changes(tally) == []
    assert tally.views == 9
    await tallies.save(tally)
    await tallies.refresh(tally)
    assert tally.views == 9


UPDATES_OF_CLICKS: Any = pytest.mark.parametrize("how", ["update", "token", "transaction"])


async def click(client: dynamoxy.Client, tally: Any, how: str) -> None:
    clicks = type(tally).clicks.add(1)
    if how == "transaction":
        async with client.transaction() as tx:
            tx.update(tally, clicks)
    else:
        options: dict[str, Any] = {"token": uuid.uuid4().hex} if how == "token" else {}
        await client.model(type(tally)).update(tally, clicks, **options)


@pytest.mark.usefixtures("tables")
@UPDATES_OF_CLICKS
@pytest.mark.parametrize("cut", [False, True])
async def test_an_update_answered_after_a_later_put_does_not_take_it_back(
    client: dynamoxy.Client, how: str, *, cut: bool
) -> None:
    """The instance went back to the item of the update, and its next put() stored that over the first one.

    The version that the update checked tells that it was applied before the put(). So it does when the update was made
    on what a ``cut`` one had left.
    """
    if cut and how == "transaction":
        pytest.skip("a transaction settles nothing, and is refused")
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    if cut:
        await held_back_cut(client, tallies.update(tally, VersionedTally.clicks.set(5)))
    answers = Answers(client)
    clicked = await answers.hold("UpdateItem" if how == "update" else "TransactWriteItems", click(client, tally, how))
    tally.views = 7
    await tallies.put(tally)
    await clicked()
    assert tally.views == 7
    assert dynamoxy.changes(tally) == []
    await tallies.put(tally)
    await tallies.update(tally, VersionedTally.clicks.add(1))  # it holds the version that is stored
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (7, 1)


@pytest.mark.usefixtures("tables")
@UPDATES_OF_CLICKS
async def test_an_update_answered_after_a_delete_does_not_bring_the_item_back(
    client: dynamoxy.Client, how: str
) -> None:
    """The instance was loaded again, with an item that is gone, and its next update went by that one's version."""
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    clicked = await answers.hold("UpdateItem" if how == "update" else "TransactWriteItems", click(client, tally, how))
    await tallies.delete_many([VersionedTally.tally_id.eq("t1")])  # another task's
    await tallies.put(tally)
    await tallies.delete(tally)
    await clicked()
    assert not tally.is_loaded


@pytest.mark.usefixtures("tables")
async def test_an_update_answered_after_an_older_read_gives_its_item(client: dynamoxy.Client) -> None:
    """An eventually consistent read showed the item that the update was made on, as another object."""
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    older: dynamoxy.Response | None = None

    async def replica(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal older
        if request.operation == "GetItem":
            older = older or await call_next(request)
            return older
        return await call_next(request)

    remove = client.use(replica)
    await tallies.get(VersionedTally.tally_id.eq("t1"))
    clicked = await answers.hold("UpdateItem", tallies.update(tally, VersionedTally.clicks.add(1)))
    await tallies.refresh(tally)
    remove()
    assert tally.clicks == 0
    await clicked()
    assert tally.clicks == 1
    await tallies.save(tally)


@pytest.mark.usefixtures("tables")
async def test_a_repeated_token_gives_no_other_writers_values_with_its_own_version(client: dynamoxy.Client) -> None:
    """The update was evaluated on the item that its repeat read, which another writer had changed since.

    DynamoDB answers a repeated token with the first attempt's success, whatever the item is now: the instance held an
    item that was never stored.
    """
    await client.create_tables(VersionedName)
    names, token = client.model(VersionedName), uuid.uuid4().hex
    held = await names.create(VersionedName(name_id="n1", name="ann"))
    await held_back_cut(client, names.update(held, VersionedName.name.set("ann"), token=token))
    await names.delete_many([held])
    other = await names.create(VersionedName(name_id="n1", name="ann", views=7))
    await names.update(held, VersionedName.name.set("ann"), token=token)
    assert (held.views, held.version) == (7, other.version)


async def held_back_cut(client: dynamoxy.Client, call: Awaitable[Any]) -> None:
    """Makes ``call``, whose write is cut once it was applied."""

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await call
    remove()


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("first", ["put", "save"])
async def test_a_put_answered_after_a_later_one_does_not_take_it_back(client: dynamoxy.Client, first: str) -> None:
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    tally.views = 1
    written = await answers.hold("PutItem", getattr(tallies, first)(tally))
    tally.views = 2
    await tallies.put(tally)
    await written()
    assert dynamoxy.changes(tally) == []
    tally.clicks = 3
    await tallies.save(tally)  # with the version of the later one, which is stored
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (2, 3)


@pytest.mark.usefixtures("tables")
async def test_an_update_made_again_counts_once_when_another_task_reads_meanwhile(client: dynamoxy.Client) -> None:
    """The read shows an item without the first attempt, which arrives after it, and before the second one's request."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    calls = 0
    late: list[Callable[[], Awaitable[Any]]] = []
    arrived, goes_on = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal calls
        if request.operation == "UpdateItem":
            calls += 1
            if calls == 1:
                late.append(lambda: call_next(request))
                raise asyncio.CancelledError
            if calls == 2:
                arrived.set()
                await goes_on.wait()
        return await call_next(request)

    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await tallies.update(tally, VersionedTally.clicks.add(1))
    again = asyncio.create_task(tallies.update(tally, VersionedTally.clicks.add(1)))
    await asyncio.wait_for(arrived.wait(), 10)
    await tallies.refresh(tally)
    await late[0]()
    goes_on.set()
    await again
    assert tally.clicks == 1
    await tallies.update(tally, VersionedTally.clicks.add(1))  # another one
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert now.clicks == 2


@pytest.mark.usefixtures("tables")
async def test_an_answer_to_an_instance_that_fell_behind_ends_the_change_that_it_replaced(
    client: dynamoxy.Client,
) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 5
    saved = await answers.hold("PutItem", tallies.save(tally))
    await tallies.update(tally, Tally.views.set(9))
    tally.clicks = 3
    replaced = await answers.hold("UpdateItem", tallies.update(tally, Tally.clicks.set(8)))
    await saved()  # both changed views
    await replaced()
    assert dynamoxy.changes(tally) == []
    await tallies.update(tally, Tally.views.add(1))
    assert (tally.views, tally.clicks) == (10, 8)


@pytest.mark.usefixtures("tables")
async def test_values_assigned_before_and_during_an_update_stay_changes(client: dynamoxy.Client) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.clicks = 3
    updated = await answers.hold("UpdateItem", tallies.update(tally, Tally.views.set(5)))
    tally.views = 6
    await updated()
    assert (tally.views, tally.clicks) == (6, 3)
    updated = await answers.hold("UpdateItem", tallies.update(tally, Tally.views.set(5)))
    tally.views = 0
    await updated()
    tally.views = 6
    updated = await answers.hold("UpdateItem", tallies.update(tally, Tally.views.set(5)))
    tally.views = 5  # what the item held before it, and holds now
    await updated()
    assert [str(action.path) for action in dynamoxy.changes(tally)] == ["clicks"]
    await tallies.save(tally)
    stored = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (stored.views, stored.clicks) == (5, 3)


class LoggedTally(Model, table="shared-logged-tallies"):
    tally_id: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)


async def test_a_repeated_token_that_answers_for_an_earlier_write_does_not_end_the_cut_one_after_it(
    client: dynamoxy.Client,
) -> None:
    """A repeated token's call that finds a cut commit in the item: made again, that commit must not add twice.

    DynamoDB answers the call as the first one with its token. Its instance fell behind meanwhile and keeps an older
    item: that does not say that the commit was replaced.
    """
    await client.create_tables(LoggedTally)
    tallies = client.model(LoggedTally)
    tally = await tallies.create(LoggedTally(tally_id="t1"))
    waits: dict[str, tuple[str, bool]] = {"slow": ("UpdateItem", True), "late": ("TransactWriteItems", False)}
    held = {name: asyncio.Event() for name in waits}
    goes_on = {name: asyncio.Event() for name in waits}

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        task = asyncio.current_task()
        assert task is not None
        operation, answered = waits.get(task.get_name(), ("", False))
        if request.operation == operation and not answered:
            held[task.get_name()].set()
            await goes_on[task.get_name()].wait()
        response = await call_next(request)
        if request.operation == operation and answered:
            held[task.get_name()].set()
            await goes_on[task.get_name()].wait()
        if task.get_name() == "cut" and request.operation == "TransactWriteItems":
            raise asyncio.CancelledError
        return response

    client.use(middleware)

    async def click() -> None:
        await tallies.update(tally, LoggedTally.clicks.add(1), token="click")

    async def slow() -> None:
        await tallies.update(tally, LoggedTally.clicks.add(10))

    async def commit() -> None:
        async with client.transaction() as tx:
            tx.update(tally, LoggedTally.log.append(["commit"]))

    first = asyncio.create_task(slow(), name="slow")
    await asyncio.wait_for(held["slow"].wait(), 10)
    await click()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(commit(), name="cut")
    late = asyncio.create_task(click(), name="late")
    await asyncio.wait_for(held["late"].wait(), 10)
    goes_on["slow"].set()  # its answer is older than the item: the instance is behind
    await first
    goes_on["late"].set()
    await late
    with contextlib.suppress(dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError):
        await commit()
    now = await tallies.get_or_raise(LoggedTally.tally_id.eq("t1"), consistent=True)
    assert (now.clicks, now.log) == (11, ["commit"])


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("first", ["save", "put"])
@pytest.mark.parametrize("last", ["save", "put"])
async def test_a_write_made_again_does_not_take_back_an_update_answered_meanwhile(
    client: dynamoxy.Client, first: str, last: str
) -> None:
    """Its request is refused as its first attempt is stored, whose item is older than what the instance holds (#507).

    The instance went back to that one: the next put() stored it over the update, and a save() was refused. Nothing
    tells whether a put() replaced the update, as it checks no version: the instance has to be refreshed.
    """
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    tally.views = 5

    async def write() -> None:
        await getattr(tallies, first)(tally, condition=VersionedTally.views == 0)

    await held_back_cut(client, write())
    repeated = await answers.hold("PutItem", write(), refused=True)
    await tallies.update(tally, VersionedTally.clicks.add(1))
    await repeated()
    assert (tally.views, tally.clicks) == (5, 1)
    if first == "put":
        with pytest.raises(dynamoxy.VersionConflictError, match="was not sent"):
            await getattr(tallies, last)(tally)
        await tallies.refresh(tally)
    await getattr(tallies, last)(tally)
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (5, 1)


@pytest.mark.usefixtures("tables")
async def test_an_update_made_on_a_cut_put_does_not_take_back_a_later_put(client: dynamoxy.Client) -> None:
    """The later put() was called once the update had found the cut one stored: it came after both (#507)."""
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    tally.views = 1
    await held_back_cut(client, tallies.put(tally))
    updated = await answers.hold("UpdateItem", tallies.update(tally, VersionedTally.clicks.add(1)))
    tally.views = 7
    await tallies.put(tally)
    await updated()
    assert tally.views == 7
    await tallies.put(tally)
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert now.views == 7


@pytest.mark.usefixtures("tables")
async def test_an_update_made_again_counts_once_when_another_was_made_on_it_meanwhile(client: dynamoxy.Client) -> None:
    """The second attempt finds the item of an update with a token, which was made on what the first one left (#507)."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    token = uuid.uuid4().hex
    arrived, goes_on = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        task = asyncio.current_task()
        name = task.get_name() if task is not None else ""
        if name == "unsent" and request.operation == "TransactWriteItems":
            raise asyncio.CancelledError
        if name == "again" and request.operation == "UpdateItem" and not arrived.is_set():
            arrived.set()
            await goes_on.wait()
        return await call_next(request)

    async def view() -> None:
        await tallies.update(tally, VersionedTally.views.add(1), token=token)

    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(view(), name="unsent")
    await held_back_cut(client, tallies.update(tally, VersionedTally.clicks.add(1)))
    again = asyncio.create_task(click(client, tally, "update"), name="again")
    await asyncio.wait_for(arrived.wait(), 10)
    await view()
    goes_on.set()
    await again
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (1, 1)


@pytest.mark.usefixtures("tables")
async def test_a_save_answered_after_a_later_one_leaves_the_instance_as_it_is(client: dynamoxy.Client) -> None:
    """No call is cut: the save after both was refused, as the instance was behind an item that it held (#507)."""
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 1
    written = await answers.hold("PutItem", tallies.save(tally))
    await tallies.update(tally, Tally.clicks.add(1))
    tally.views = 2
    await tallies.save(tally)
    await written()
    assert (tally.views, tally.clicks) == (2, 1)
    await tallies.save(tally)
    now = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (2, 1)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("model", [Tally, VersionedTally])
@pytest.mark.parametrize("between", ["put", "update"])
async def test_an_update_made_again_after_another_cut_write_changes_what_that_one_stored(
    client: dynamoxy.Client, model: Any, between: str
) -> None:
    """It is found below the other one, but is no repeat: it was answered, and the other's value stayed."""
    tallies: Tallies = client.model(model)
    tally = await tallies.create(model(tally_id="t1"))
    await held_back_cut(client, tallies.update(tally, model.clicks.set(5)))
    if between == "put":
        tally.clicks = 9
        await held_back_cut(client, tallies.put(tally))
    else:
        await held_back_cut(client, tallies.update(tally, model.clicks.set(9)))
    tally.views = 7
    await tallies.update(tally, model.clicks.set(5))
    assert (tally.views, tally.clicks) == (7, 5)
    await tallies.save(tally)
    now = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (7, 5)


@pytest.mark.usefixtures("tables")
async def test_an_update_made_again_after_a_cut_put_does_not_take_back_a_write_answered_meanwhile(
    client: dynamoxy.Client,
) -> None:
    """The next put() stored the item of the cut one over the answered update."""
    tallies, answers = client.model(VersionedTally), Answers(client)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    await held_back_cut(client, click(client, tally, "update"))
    await held_back_cut(client, tallies.put(tally))
    again = await answers.hold("UpdateItem", click(client, tally, "update"), refused=True)
    await tallies.update(tally, VersionedTally.views.add(7))
    with contextlib.suppress(dynamoxy.VersionConflictError):
        await again()
    assert tally.views == 7
    with contextlib.suppress(dynamoxy.VersionConflictError):
        await tallies.put(tally)
    now = await tallies.get_or_raise(VersionedTally.tally_id.eq("t1"), consistent=True)
    assert now.views == 7


async def delete_it(client: dynamoxy.Client, tally: Any, how: str) -> None:
    tallies = client.model(type(tally))
    match how:
        case "delete" | "batch_delete" | "delete_many":
            await getattr(tallies, how)(tally if how == "delete" else [tally])
        case "token":
            await tallies.delete(tally, token=uuid.uuid4().hex)
        case "transaction":
            async with client.transaction() as tx:
                tx.delete(tally)
        case _:
            async with client.batch_writer() as writer:
                await writer.delete(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("how", ["delete", "delete_many", "batch_delete", "batch_writer", "token", "transaction"])
@pytest.mark.parametrize("model", [Tally, RuledTally, VersionedTally])
@pytest.mark.parametrize("cut", [True, False])
async def test_a_put_that_lands_after_a_delete_brings_no_value_of_the_deleted_item_back(
    client: dynamoxy.Client, model: Any, how: str, *, cut: bool
) -> None:
    """The next update() showed what the instance held before as changes, and the next save() stored them (#548)."""
    tallies: Tallies = client.model(model)
    await tallies.create(model(tally_id="t1", views=1))
    tally = model(tally_id="t1")
    arrived, goes_on = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if asyncio.current_task() is not late or request.operation != "PutItem":
            return await call_next(request)
        arrived.set()
        await goes_on.wait()
        response = await call_next(request)
        if cut:
            raise asyncio.CancelledError
        return response

    late = asyncio.create_task(tallies.put(tally))
    client.use(middleware)
    await asyncio.wait_for(arrived.wait(), 10)
    await tallies.update(tally, model.views.add(10))
    assert tally.views == 11
    await delete_it(client, tally, how)
    goes_on.set()
    await asyncio.wait([late])
    await tallies.patch(tally, {"clicks": 5}, fields=[model.clicks])
    assert (tally.views, tally.clicks, dynamoxy.changes(tally)) == (0, 5, [])
    await tallies.save(tally)
    now = await tallies.get_or_raise(model.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (0, 5)


COPIES: Any = pytest.mark.parametrize(
    "copied", [lambda one: one, copy.copy, copy.deepcopy, lambda one: pickle.loads(pickle.dumps(one))]
)


@COPIES
async def test_what_is_assigned_after_a_delete_stays_a_change_and_what_was_held_does_not(
    client: dynamoxy.Client, copied: Callable[[Any], Any]
) -> None:
    await client.create_tables(LoggedTally)
    tallies = client.model(LoggedTally)
    tally = await tallies.create(LoggedTally(tally_id="t1", views=7, clicks=8, log=["old"]))
    tally.views = 9
    await tallies.delete(tally)
    tally = copied(tally)
    tally.clicks = 3
    tally.log.append("new")
    await tallies.create(LoggedTally(tally_id="t1", views=1))  # another task's
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="clicks"):
        await tallies.update(tally, LoggedTally.clicks.add(1))  # it changes a part of what was assigned
    await tallies.update(tally, LoggedTally.views.add(1))
    assert (tally.views, tally.clicks, tally.log) == (2, 3, ["old", "new"])
    await tallies.save(tally)
    now = await tallies.get_or_raise(LoggedTally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks, now.log) == (2, 3, ["old", "new"])


@pytest.mark.usefixtures("tables")
async def test_what_is_assigned_while_a_batch_writer_holds_a_delete_stays_a_change(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1", views=7, clicks=8))
    async with client.batch_writer() as batch:
        await batch.delete(tally)
        tally.clicks = 3
    await tallies.create(Tally(tally_id="t1", views=1))  # another task's
    await tallies.update(tally, Tally.views.add(1))
    assert (tally.views, tally.clicks) == (2, 3)


@pytest.mark.usefixtures("tables")
async def test_what_an_answer_gives_an_instance_during_its_delete_is_no_change(client: dynamoxy.Client) -> None:
    called, goes_on = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "DeleteItem":
            called.set()
            await goes_on.wait()
        return await call_next(request)

    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1", views=7, clicks=8))
    client.use(held)
    deleting = asyncio.create_task(tallies.delete(tally))
    await called.wait()
    await tallies.update(tally, Tally.views.add(10))
    tally.clicks = 3
    goes_on.set()
    await deleting
    await tallies.create(Tally(tally_id="t1", views=1))  # another task's
    await tallies.update(tally, Tally.clicks.set(4))
    assert (tally.views, tally.clicks) == (1, 4)


@pytest.mark.parametrize("how", ["delete", "token", "delete_many", "transaction"])
@pytest.mark.parametrize("clicks", [3, 0, 8])  # another value, the default, and what is stored
@pytest.mark.parametrize("earlier", ["answered", "refused", "cut"])
async def test_what_is_assigned_during_a_delete_stays_a_change(
    client: dynamoxy.Client, how: str, clicks: int, earlier: str
) -> None:
    """Also when the delete is planned again, or finds that an earlier one, which was cut, was applied."""
    if earlier != "answered" and how in ("token", "transaction"):
        pytest.skip("such a delete is refused then")
    await client.create_tables(NamedTally)
    tallies = client.model(NamedTally)
    tally = await tallies.create(NamedTally(tally_id="t1", name="a", views=7, clicks=8))
    if clicks == 8:
        tally.clicks = 2  # not saved, and set back during the delete (#558)
    key = NamedTally.tally_id.eq("t1")
    steps = [earlier] if earlier != "answered" else []

    async def meanwhile(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation != "TransactWriteItems":
            return await call_next(request)
        step = steps.pop() if steps else None
        if step == "cut":
            await call_next(request)
            raise asyncio.CancelledError
        tally.clicks = clicks
        if step == "refused":
            await tallies.update(key, NamedTally.name.set("b"))  # another task's
        return await call_next(request)

    remove = client.use(meanwhile)
    if earlier == "cut":
        with contextlib.suppress(asyncio.CancelledError):
            await delete_it(client, tally, how)
    if how == "transaction":
        async with client.transaction() as tx:
            tx.delete(tally)
            tally.clicks = clicks
    else:
        await delete_it(client, tally, how)
    remove()
    assert not steps
    await tallies.create(NamedTally(tally_id="t1", name="c", views=1, clicks=5))  # another task's
    await tallies.update(tally, NamedTally.views.add(1))
    assert (tally.name, tally.views, tally.clicks) == ("c", 2, clicks)


@pytest.mark.usefixtures("tables")
async def test_what_a_before_delete_hook_assigns_ends_with_the_delete(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)

    def hook(tally: Tally, _context: Any) -> None:
        tally.clicks = 99

    client.hook("before_delete", Tally)(hook)
    for how in ("delete", "token", "delete_many", "transaction", "batch_delete", "batch_writer"):
        tally = await tallies.create(Tally(tally_id=how, views=7, clicks=8))
        await delete_it(client, tally, how)
        await tallies.create(Tally(tally_id=how, views=1, clicks=5))  # another task's
        await tallies.update(tally, Tally.views.add(1))
        assert (tally.views, tally.clicks) == (2, 5), how


@pytest.mark.usefixtures("tables")
async def test_a_put_after_a_delete_stores_the_whole_instance(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1", views=7))
    await tallies.delete(tally)
    tally.clicks = 3
    await tallies.save(tally)
    now = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (7, 3)


@pytest.mark.usefixtures("tables")
async def test_what_an_after_delete_hook_assigns_is_no_change(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)

    def hook(tally: Tally, _context: Any) -> None:
        tally.clicks = 99

    client.hook("after_delete", Tally)(hook)
    for how in ("delete", "transaction", "batch_delete", "batch_writer"):
        tally = await tallies.create(Tally(tally_id=how, views=7))
        await delete_it(client, tally, how)
        assert tally.clicks == 99
        await tallies.create(Tally(tally_id=how))
        await tallies.update(tally, Tally.views.add(1))
        assert (tally.views, tally.clicks) == (1, 0)


@pytest.mark.usefixtures("tables")
async def test_an_update_answered_after_a_delete_keeps_what_was_assigned_since(client: dynamoxy.Client) -> None:
    tallies, answers = client.model(Tally), Answers(client)
    tally = await tallies.create(Tally(tally_id="t1"))
    clicked = await answers.hold("UpdateItem", click(client, tally, "update"))
    await tallies.refresh(tally)
    await tallies.delete(tally)
    tally.views = 7
    await clicked()
    assert (tally.views, tally.clicks) == (7, 1)


@pytest.mark.usefixtures("tables")
async def test_a_cut_delete_changes_nothing_about_the_changes_of_its_instance(client: dynamoxy.Client) -> None:
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1"))
    tally.views = 7

    async def unsent(_request: dynamoxy.Request, _next: dynamoxy.CallNext) -> dynamoxy.Response:
        raise asyncio.CancelledError

    remove = client.use(unsent)
    with pytest.raises(asyncio.CancelledError):
        await tallies.delete(tally)
    remove()
    await tallies.update(tally, Tally.clicks.add(1))
    assert (tally.views, tally.clicks) == (7, 1)
    await tallies.save(tally)
    now = await tallies.get_or_raise(Tally.tally_id.eq("t1"), consistent=True)
    assert (now.views, now.clicks) == (7, 1)
