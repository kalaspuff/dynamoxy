from __future__ import annotations

import asyncio
import random

import pytest
from tests.conftest import Clock, Queue, message, stored

import dynamoxy
from app.intake import Kind, Message, change_for, handle_message
from app.models import ClaimChange
from app.store import ClaimStore, ContentionError
from dynamoxy import testing


async def deliver(store: ClaimStore, queue: Queue, messages: list[Message]) -> list[bool]:
    return list(await asyncio.gather(*(handle_message(store, m, queue.ack) for m in messages)))


def mixed(claim: str = "c1") -> list[Message]:
    return [
        *(message(i, claim=claim, later=i) for i in range(10)),
        *(message(i, Kind.CALL, claim=claim) for i in range(10, 15)),
        *(message(i, Kind.NOTE, claim=claim, text=f"n{i}") for i in range(15, 20)),
        message(20, Kind.LABEL_SET, claim=claim, label="urgent", later=1),
        message(21, Kind.LABEL_REMOVE, claim=claim, label="urgent", later=2),
        message(22, Kind.LABEL_SET, claim=claim, label="fraud", later=3),
    ]


@pytest.mark.parametrize("seed", range(8))
async def test_two_processes_redeliveries_and_faults(client: dynamoxy.Client, seed: int) -> None:
    rng = random.Random(seed)
    stores = [ClaimStore(client, backoff=0.001, attempts=20) for _ in range(2)]
    await stores[0].open_claim("c1")
    queue = Queue()
    pending = mixed() * 2
    for _ in range(40):
        if not pending:
            break
        rng.shuffle(pending)
        operation = "TransactWriteItems"
        testing.inject_fault(client, operation=operation, lose_response=True, after=rng.randrange(5))
        testing.inject_fault(client, operation=operation, error="internal", times=4, after=rng.randrange(8))
        testing.inject_fault(client, operation=operation, error="conflict", times=2, after=rng.randrange(8))
        testing.inject_fault(client, operation="GetItem", error="throttling", after=rng.randrange(3))
        half = len(pending) // 2
        batches = [pending[:half], pending[half:]]
        results = await asyncio.gather(*(deliver(s, queue, b) for s, b in zip(stores, batches, strict=True)))
        testing.clear_faults(client)
        sent = batches[0] + batches[1]
        pending = [m for m, ok in zip(sent, results[0] + results[1], strict=True) if not ok]
    assert not pending
    claim = await stored(client)
    assert claim.documents_received == 10
    assert claim.calls_made == 5
    assert sorted(n.text for n in claim.notes) == [f"n{i}" for i in range(15, 20)]
    assert claim.labels == {"fraud"}
    (change,) = await client.model(ClaimChange).scan().all()
    assert (change.documents_received, change.calls_made) == (10, 5)


@pytest.mark.parametrize("order", [(1, 2), (2, 1)])
async def test_the_newest_label_message_wins(store: ClaimStore, order: tuple[int, int]) -> None:
    await store.open_claim("c1")
    both = {
        1: message(1, Kind.LABEL_SET, label="x", later=1),
        2: message(2, Kind.LABEL_REMOVE, label="x", later=2),
    }
    queue = Queue()
    for number in order:
        assert await handle_message(store, both[number], queue.ack)
    assert (await stored(store.client)).labels == set()
    assert len(queue.acked) == 2


async def test_not_acknowledged_unless_stored(store: ClaimStore) -> None:
    queue = Queue()
    assert not await handle_message(store, message(1), queue.ack)  # no such claim yet
    await store.open_claim("c1")
    testing.inject_fault(store.client, operation="TransactWriteItems", refuse_connection=True, times=None)
    assert not await handle_message(store, message(1), queue.ack)
    assert queue.acked == []
    assert store.held() == []
    testing.clear_faults(store.client)
    assert await handle_message(store, message(1), queue.ack)
    assert queue.acked == ["m1"]


async def test_a_failed_ack_does_not_count_twice(store: ClaimStore) -> None:
    await store.open_claim("c1")

    async def failing(_: Message) -> None:
        raise ConnectionError

    assert not await handle_message(store, message(1), failing)
    assert await handle_message(store, message(1), Queue().ack)
    assert (await stored(store.client)).documents_received == 1


async def test_contention_gives_up(client: dynamoxy.Client, store: ClaimStore) -> None:
    await store.open_claim("c1")
    other = ClaimStore(client)
    await other.write("c1", change_for(message(1)))

    busy = False
    others = 0

    async def overtake(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal busy, others
        response = await call_next(request)
        if request.operation == "GetItem" and not busy:
            busy = True
            others += 1
            await other.write("c1", change_for(message(100 + others, Kind.CALL)), fresh=True)
            busy = False
        return response

    remove = client.use(overtake)
    with pytest.raises(ContentionError):
        await store.write("c1", change_for(message(2)), fresh=True)
    remove()
    claim = await stored(client)
    assert "m2" not in claim.document_ids
    assert claim.calls_made == others == 10


async def test_eviction_after_ten_idle_minutes_and_when_closed(store: ClaimStore, clock: Clock) -> None:
    await store.open_claim("c1")
    await handle_message(store, message(1), Queue().ack)
    clock.seconds = 599
    store.evict()
    assert store.peek("c1") is not None
    await store.sync()  # reading is not use
    clock.seconds = 600
    store.evict()
    assert store.held() == []
    assert (await stored(store.client)).documents_received == 1
