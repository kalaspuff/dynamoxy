"""What ``delete_many()`` reports and leaves for each way a delete ends: refused, stopped, cut, already done."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing


class Seat(Model, table="dmo-seats"):
    """No version: an item that changed is read again."""

    seat_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True)
    name: Attr[str] = field(default="")


class Ticket(Model, table="dmo-tickets"):
    ticket_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True)
    version: Attr[str] = dynamoxy.version()


HOOKS: list[tuple[str, str]] = []


@pytest.fixture
async def memory() -> Any:
    HOOKS.clear()
    async with testing.memory_client(
        tables=(Seat, Ticket),
        retry=dynamoxy.RetryPolicy(base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0),
    ) as client:
        yield client


async def seats(client: dynamoxy.Client, count: int) -> list[Seat]:
    return [await client.model(Seat).create(Seat(seat_id=f"s{n}", code=f"c{n}")) for n in range(count)]


async def tickets(client: dynamoxy.Client, count: int) -> list[Ticket]:
    return [await client.model(Ticket).create(Ticket(ticket_id=f"t{n}", code=f"c{n}")) for n in range(count)]


async def test_a_hook_that_makes_an_instance_undeletable_is_the_error_of_its_item(memory: dynamoxy.Client) -> None:
    made = await seats(memory, 3)

    @memory.hook("before_delete", Seat)
    def rename(seat: Seat, context: dynamoxy.HookContext) -> None:
        if seat.seat_id == "s1":
            seat.seat_id = "other"

    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await memory.model(Seat).delete_many(made)
    [failed] = caught.value.failed
    assert failed.target is made[1]
    assert "key of this instance changed" in str(failed.error)
    assert caught.value.deleted == 2
    assert caught.value.error is None, "nothing stopped the call"
    assert "the call stopped" not in str(caught.value)


async def test_an_error_of_the_service_stops_the_call_and_is_every_items_error(memory: dynamoxy.Client) -> None:
    made = await seats(memory, 3)
    testing.inject_fault(memory, operation="TransactWriteItems", error="AccessDeniedException")
    with pytest.raises(dynamoxy.ItemsNotDeletedError, match="the call stopped: ") as caught:
        await memory.model(Seat).delete_many(made)
    assert isinstance(caught.value.error, dynamoxy.AccessDeniedError)
    assert [type(one.error) for one in caught.value.failed] == [dynamoxy.AccessDeniedError] * 3


async def test_an_error_of_the_service_for_one_item_alone_stops_the_call(memory: dynamoxy.Client) -> None:
    made = await seats(memory, 60)
    await memory.model(Seat).update(Seat.seat_id.eq("s0"), Seat.code.set("moved"))  # s0 is deleted alone
    fault = testing.inject_fault(memory, operation="GetItem", error="AccessDeniedException", times=None)
    with pytest.raises(dynamoxy.ItemsNotDeletedError, match="the call stopped: ") as caught:
        await memory.model(Seat).delete_many(made, concurrency=1)
    assert fault.triggered == 1
    assert isinstance(caught.value.error, dynamoxy.AccessDeniedError)
    errors = {one.target.seat_id: type(one.error) for one in caught.value.failed}
    assert errors == {"s0": dynamoxy.AccessDeniedError} | {f"s{n}": type(None) for n in range(50, 60)}


async def test_a_canceled_transaction_that_no_item_explains_stops_the_call(memory: dynamoxy.Client) -> None:
    made = await seats(memory, 3)

    async def cancel(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems":
            sent.append(len(request.params["transact_items"]))
            error: Any = dynamoxy.TransactionCanceledError("canceled")
            error.reasons = [("ProvisionedThroughputExceeded", "slow down", None), *[("None", None, None)] * 5]
            raise error
        return await call_next(request)

    sent: list[int] = []
    memory.use(cancel)
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await memory.model(Seat).delete_many(made)
    assert sent == [6], "it is not tried item by item"
    assert isinstance(caught.value.error, dynamoxy.TransactionCanceledError)
    assert [type(one.error) for one in caught.value.failed] == [dynamoxy.TransactionCanceledError] * 3


async def test_an_instance_given_twice_is_deleted_once_and_every_copy_knows(memory: dynamoxy.Client) -> None:
    [seat] = await seats(memory, 1)
    twin = await memory.model(Seat).get_or_raise(Seat.seat_id.eq("s0"), consistent=True)
    calls: list[int] = []
    memory.hook("after_delete", Seat)(lambda one, context: calls.append(id(one)))
    assert await memory.model(Seat).delete_many([seat, seat, twin, Seat.seat_id.eq("s0")]) == 1
    assert calls == [id(seat)]
    for one in (seat, twin):  # as after delete(): saving creates the item again
        await memory.model(Seat).create(one)
        await memory.model(Seat).delete(one)


async def test_a_read_that_fails_after_an_unknown_outcome_leaves_it_unknown(memory: dynamoxy.Client) -> None:
    made = await seats(memory, 3)
    testing.inject_fault(memory, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(memory, operation="TransactWriteItems", error="throttling", times=3)
    read = testing.inject_fault(memory, operation="BatchGetItem", error="AccessDeniedException")
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await memory.model(Seat).delete_many(made)
    assert read.triggered == 1
    assert [type(one.error) for one in caught.value.failed] == [dynamoxy.WriteOutcomeUnknownError] * 3
    settled: list[dynamoxy.Event] = []
    memory.on("request.outcome_settled", settled.append)
    assert await memory.model(Seat).delete_many(made) == 3
    assert await memory.model(Seat).table.scan(consistent=True).all() == []


async def test_a_call_cut_while_it_reads_an_unknown_outcome_is_settled_by_the_next(memory: dynamoxy.Client) -> None:
    """With a version, the next call tells its own delete from another writer's only by what it kept."""
    made = await tickets(memory, 3)
    reading = asyncio.Event()

    async def stall(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchGetItem" and not reading.is_set():
            reading.set()
            await asyncio.Event().wait()
        return await call_next(request)

    memory.use(stall)
    testing.inject_fault(memory, operation="TransactWriteItems", lose_response=True)
    testing.inject_fault(memory, operation="TransactWriteItems", error="throttling", times=3)
    call = asyncio.create_task(memory.model(Ticket).delete_many(made))
    await reading.wait()
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert await memory.model(Ticket).delete_many(made) == 3


async def test_an_after_hook_that_is_cut_runs_again_and_one_that_ran_does_not(memory: dynamoxy.Client) -> None:
    made = await tickets(memory, 3)
    called: list[str] = []
    waiting = asyncio.Event()

    @memory.hook("after_delete", Ticket)
    async def after(ticket: Ticket, context: dynamoxy.HookContext) -> None:
        if ticket.ticket_id == "t1" and not waiting.is_set():
            waiting.set()
            await asyncio.Event().wait()
        called.append(ticket.ticket_id)

    call = asyncio.create_task(memory.model(Ticket).delete_many(made))
    await waiting.wait()
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert called == ["t0"]
    assert await memory.model(Ticket).delete_many(made) == 3
    assert sorted(called) == ["t0", "t1", "t2"]


async def test_an_item_whose_guard_two_reasons_name_is_reported_with_the_items(client: dynamoxy.Client) -> None:
    """A version that is not the item's says more than its guard item, which names another owner by then."""
    await client.create_tables(Ticket)
    repository = client.model(Ticket)
    made = await tickets(client, 2)
    fresh = await repository.get_or_raise(Ticket.ticket_id.eq("t1"), consistent=True)
    await repository.delete(fresh)
    await repository.create(Ticket(ticket_id="t9", code="c1"))
    with pytest.raises(dynamoxy.ItemsNotDeletedError) as caught:
        await repository.delete_many(made)
    assert [(one.target, type(one.error)) for one in caught.value.failed] == [(made[1], dynamoxy.VersionConflictError)]
    assert await repository.exists(Ticket.ticket_id.eq("t9"))
    assert (await repository.verify_unique()).ok
