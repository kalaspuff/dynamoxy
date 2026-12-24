"""Several tasks that write one instance at once: what one task's answer says is not another's (ADR 0046)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key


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


@pytest.mark.usefixtures("tables")
@pytest.mark.parametrize("in_transaction", [False, True])
async def test_a_refresh_that_read_before_a_save_does_not_take_the_saves_version(
    client: dynamoxy.Client, in_transaction: bool
) -> None:
    """A later save() would pass the version check, and store the values from before the first one."""
    tallies = client.model(VersionedTally)
    tally = await tallies.create(VersionedTally(tally_id="t1"))
    has_read, refreshed = asyncio.Event(), asyncio.Event()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in {"PutItem", "TransactWriteItems"}:
            await has_read.wait()
            response = await call_next(request)
            await refreshed.wait()  # its answer comes after the refresh's
            return response
        response = await call_next(request)
        has_read.set()
        return response

    async def save() -> None:
        if in_transaction:
            async with client.transaction() as tx:
                tx.save(tally)
        else:
            await tallies.save(tally)

    async def refresh() -> None:
        await tallies.refresh(tally)
        refreshed.set()

    remove = client.use(middleware)
    tally.clicks = 1
    saving = asyncio.ensure_future(save())
    await asyncio.sleep(0)
    await refresh()
    await saving
    remove()

    tally.views = 1
    with pytest.raises(dynamoxy.VersionConflictError):
        await tallies.save(tally)
    stored = await tallies.refresh(tally)
    assert (stored.clicks, stored.views) == (1, 0)
    stored.views = 1
    await tallies.save(stored)
