"""Several tasks that write one instance at once: what one task's answer says is not another's (ADR 0046)."""

from __future__ import annotations

import asyncio
import random
import uuid
from collections.abc import Awaitable, Callable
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
    if how != "cut before the refresh is answered" or not kept:
        with pytest.raises(dynamoxy.VersionConflictError):
            await tallies.save(tally)
        await tallies.refresh(tally)
        assert (tally.clicks, tally.views) == (1, 0)
    tally.views = 1
    await tallies.save(tally)


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("again", ["while it is read back", "after the commit"])
async def test_an_update_cut_while_a_transaction_reads_its_item_back_is_not_made_twice(
    client: dynamoxy.Client, again: str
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
        async with client.transaction() as tx:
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
    """The instance holds the older item then: the save() made again is refused, and does not store that."""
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
    assert (tally.views, tally.clicks) == (1, 0)

    for _ in range(2):
        with pytest.raises(dynamoxy.VersionConflictError):
            await tallies.save(tally)
    await tallies.refresh(tally)
    assert (tally.views, tally.clicks) == (1, 1)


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
