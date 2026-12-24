from __future__ import annotations

import asyncio
import os
import signal
import time
from datetime import timedelta

import pytest
from tests.conftest import T0, Clock, Queue, estimator, message, stored

import dynamoxy
from app.assessment import Estimate
from app.intake import Kind, Message, handle_message
from app.models import Claim, ClaimHistory
from app.report import run_reports, write_shift_report
from app.store import ClaimStore
from app.worker import run_worker, serve
from dynamoxy import testing

LATER = T0 + timedelta(hours=2)


async def history(client: dynamoxy.Client) -> list[tuple[str, str, int]]:
    rows = await client.model(ClaimHistory).scan().all()
    return sorted((r.claim_id, r.hour, r.documents_received) for r in rows)


async def test_report_is_the_hour_and_repeats_exactly(store: ClaimStore, clock: Clock) -> None:
    client = store.client
    for number in range(40):
        await store.open_claim(f"c{number:02}")
    await store.write("c00", lambda claim: None)
    first = await write_shift_report(client, T0, now=LATER)
    before = testing.items(client, ClaimHistory)
    clock.time = T0 + timedelta(hours=1)
    queue = Queue(message(1, claim="c00", later=3600))
    await handle_message(store, queue.messages[0], queue.ack)
    assert first == await write_shift_report(client, T0, now=LATER) == 40
    assert testing.items(client, ClaimHistory) == before
    assert await write_shift_report(client, clock.time, now=LATER + timedelta(hours=1)) == 1
    assert ("c00", "2026-12-24T09", 1) in await history(client)


async def test_report_refuses_an_hour_that_is_not_over(client: dynamoxy.Client) -> None:
    with pytest.raises(ValueError, match="not over"):
        await write_shift_report(client, T0, now=T0 + timedelta(minutes=31))


async def test_report_raises_and_can_be_run_again(store: ClaimStore) -> None:
    await store.open_claim("c1")
    testing.inject_fault(store.client, operation="BatchWriteItem", error="ValidationException")
    with pytest.raises(ExceptionGroup):
        await write_shift_report(store.client, T0, now=LATER)
    assert await write_shift_report(store.client, T0, now=LATER) == 1
    assert len(await history(store.client)) == 1


class WaitingQueue(Queue):
    async def receive(self) -> list[Message]:
        if not self.messages:
            await asyncio.sleep(60)
        return await super().receive()


async def test_worker_stops_and_keeps_what_it_acknowledged(store: ClaimStore) -> None:
    client = store.client
    await store.open_claim("c1")
    queue = WaitingQueue(*(message(i) for i in range(30)), message(40, Kind.NOTE, text="hello"))
    stop = asyncio.Event()
    estimating = asyncio.Event()

    async def hanging(claim: Claim) -> Estimate:
        estimating.set()
        await asyncio.sleep(60)
        return await estimator(claim)

    worker = asyncio.create_task(
        run_worker(client, queue.receive, queue.ack, hanging, stop, grace=0.2, interval=0.01)
    )
    async with asyncio.timeout(5):
        await estimating.wait()
        while len(queue.acked) < 31:
            await asyncio.sleep(0.01)
    started = time.monotonic()
    stop.set()
    await worker
    assert time.monotonic() - started < 2
    claim = await stored(client)
    assert claim.documents_received == 30 and len(claim.notes) == 1


async def test_a_write_cut_at_the_stop_is_not_acknowledged(store: ClaimStore) -> None:
    client = store.client
    await store.open_claim("c1")
    testing.inject_fault(client, operation="TransactWriteItems", latency=30)
    queue = WaitingQueue(message(1))
    stop = asyncio.Event()
    worker = asyncio.create_task(run_worker(client, queue.receive, queue.ack, estimator, stop, grace=0.1))
    await asyncio.sleep(0.05)
    stop.set()
    async with asyncio.timeout(3):
        await worker
    assert queue.acked == []


async def test_sigterm_ends_the_process_loops(client: dynamoxy.Client) -> None:
    queue = WaitingQueue()
    worker = asyncio.create_task(serve(client, queue.receive, queue.ack, estimator))
    await asyncio.sleep(0.05)
    os.kill(os.getpid(), signal.SIGTERM)
    async with asyncio.timeout(5):
        await worker


async def test_the_report_loop_catches_up(store: ClaimStore) -> None:
    await store.open_claim("c1")
    stop = asyncio.Event()
    loop = asyncio.create_task(run_reports(store.client, stop, now=lambda: LATER, check_every=0.01))
    await asyncio.sleep(0.1)
    stop.set()
    await loop
    assert await history(store.client) == [("c1", "2026-12-24T08", 0)]
