from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

import dynamoxy
from app.assessment import Estimate, assess_claim, record_decision, run_assessment
from app.intake import handle_message
from app.models import Claim, Status
from app.store import ClaimExistsError, ClaimStore
from tests.conftest import Queue, estimator, message, stored


async def hold(store: ClaimStore) -> None:
    await store.open_claim("c1")
    await handle_message(store, message(1), Queue().ack)


async def test_a_decision_during_the_estimate_is_computed_again(client: dynamoxy.Client, store: ClaimStore) -> None:
    await hold(store)
    seen: list[str | None] = []

    async def slow(claim: Claim) -> Estimate:
        seen.append(claim.adjuster)
        if len(seen) == 1:
            await record_decision(client, "c1", adjuster="ann", estimate=Decimal(7))
        amount = claim.estimate if claim.adjuster else Decimal(999)
        return Estimate(amount or Decimal(0), Status.APPROVED)

    done = await assess_claim(store, "c1", slow)
    assert done is not None
    assert seen == [None, "ann"]
    claim = await stored(client)
    assert (claim.estimate, claim.adjuster) == (Decimal(7), "ann")


async def test_an_adjuster_who_keeps_deciding_is_never_overwritten(
    client: dynamoxy.Client, store: ClaimStore
) -> None:
    await hold(store)
    calls = 0

    async def slow(claim: Claim) -> Estimate:
        nonlocal calls
        calls += 1
        await record_decision(client, "c1", estimate=Decimal(calls))
        return Estimate(Decimal(999), Status.APPROVED)

    assert await assess_claim(store, "c1", slow) is None
    assert (await stored(client)).estimate == Decimal(3)


async def test_intake_during_the_estimate_is_kept(client: dynamoxy.Client, store: ClaimStore) -> None:
    await hold(store)

    async def slow(claim: Claim) -> Estimate:
        other = ClaimStore(client)
        await asyncio.gather(
            handle_message(store, message(2), Queue().ack), handle_message(other, message(3), Queue().ack)
        )
        return await estimator(claim)

    done = await assess_claim(store, "c1", slow)
    claim = await stored(client)
    assert claim.documents_received == 3
    assert claim.estimate == Decimal(200)
    assert done is not None and done.covers != claim.version  # assessed again next pass


async def test_two_processes_do_not_overwrite_each_others_newer_assessment(
    client: dynamoxy.Client, store: ClaimStore
) -> None:
    await hold(store)
    other = ClaimStore(client)
    await handle_message(other, message(2), Queue().ack)
    calls = 0

    async def slow(claim: Claim) -> Estimate:
        nonlocal calls
        calls += 1
        if calls == 1:
            await assess_claim(other, "c1", estimator)
        return await estimator(claim)

    await assess_claim(store, "c1", slow)
    claim = await stored(client)
    assert (claim.estimate, claim.assessments) == (Decimal(300), 1)


async def test_a_claim_closed_elsewhere_leaves_and_is_not_assessed(
    client: dynamoxy.Client, store: ClaimStore
) -> None:
    await hold(store)
    await record_decision(client, "c1", status=Status.CLOSED)
    await store.sync()
    assert store.held() == []
    assert await assess_claim(store, "c1", estimator) is None
    await handle_message(store, message(5), Queue().ack)  # still recorded
    assert (await stored(client)).documents_received == 2
    assert store.held() == []


async def test_the_loop_assesses_each_change_once_and_survives_failures(
    client: dynamoxy.Client, store: ClaimStore
) -> None:
    await hold(store)
    calls = 0

    async def flaky(claim: Claim) -> Estimate:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError
        return await estimator(claim)

    stop = asyncio.Event()
    loop = asyncio.create_task(run_assessment(store, flaky, stop, interval=0.01))
    await asyncio.sleep(0.2)
    assert (await stored(client)).estimate == Decimal(200)
    assert calls == 2
    await handle_message(ClaimStore(client), message(2), Queue().ack)
    await asyncio.sleep(0.2)
    assert (await stored(client)).estimate == Decimal(300)
    assert calls == 3
    stop.set()
    await loop


async def test_opening_a_claim_twice_is_refused(store: ClaimStore) -> None:
    await store.open_claim("c1")
    with pytest.raises(ClaimExistsError):
        await store.open_claim("c1")
