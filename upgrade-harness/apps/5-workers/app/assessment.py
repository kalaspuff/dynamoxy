"""The assessment loop, and the adjuster's decisions."""

from __future__ import annotations

import asyncio
import copy
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal

import dynamoxy

from app.intake import pause
from app.models import Claim, Status
from app.store import ClaimStore

logger = logging.getLogger("claims.assessment")


@dataclass(frozen=True, slots=True)
class Estimate:
    amount: Decimal
    status: Status


Estimator = Callable[[Claim], Awaitable[Estimate]]


@dataclass(frozen=True, slots=True)
class Keep:
    """Leaves a field of a decision as it is."""


KEEP = Keep()


async def record_decision(
    client: dynamoxy.Client,
    claim_id: str,
    *,
    status: Status | Keep = KEEP,
    adjuster: str | None | Keep = KEEP,
    estimate: Decimal | None | Keep = KEEP,
) -> Claim:
    """An adjuster's decision, from any process. The web page must write through this."""
    store = ClaimStore(client)

    def decide(claim: Claim) -> Claim:
        return copy.replace(
            claim,
            status=claim.status if isinstance(status, Keep) else status,
            adjuster=claim.adjuster if isinstance(adjuster, Keep) else adjuster,
            estimate=claim.estimate if isinstance(estimate, Keep) else estimate,
            decisions=claim.decisions + 1,
            last_activity=max(claim.last_activity, store.now()),
        )

    return await store.write(claim_id, decide, fresh=True)


@dataclass(frozen=True, slots=True)
class Assessed:
    claim: Claim
    covers: str  # the version of the claim that needs no other assessment


async def assess_claim(
    store: ClaimStore, claim_id: str, estimate: Estimator, *, timeout: float = 30.0, rounds: int = 3
) -> Assessed | None:
    """Assesses a held claim and stores the result.

    Computes again when an adjuster decided, or another assessment was stored, since the state
    the estimate was computed from. None when the claim left memory, is closed, or kept changing.
    """
    for _ in range(rounds):
        seen = store.peek(claim_id)
        if seen is None or seen.status is Status.CLOSED:
            return None
        async with asyncio.timeout(timeout):
            # A duplicate of its own: the estimator cannot change what is held.
            result = await estimate(Claim.from_item(seen.to_item()))
        basis = (seen.decisions, seen.assessments)
        stale = False
        written_on = ""

        def apply(claim: Claim) -> Claim | None:
            nonlocal stale, written_on
            written_on = claim.version
            stale = (claim.decisions, claim.assessments) != basis
            if stale or claim.status is Status.CLOSED:
                return None
            if (claim.estimate, claim.status) == (result.amount, result.status):
                return None
            return copy.replace(claim, estimate=result.amount, status=result.status, assessments=claim.assessments + 1)

        stored = await store.write(claim_id, apply)
        if not stale:
            # Our own write on the state estimated needs no other look; anything newer does.
            return Assessed(stored, stored.version if written_on == seen.version else seen.version)
    return None


async def run_assessment(
    store: ClaimStore,
    estimate: Estimator,
    stop: asyncio.Event,
    *,
    interval: float = 5.0,
    concurrency: int = 8,
    timeout: float = 30.0,
) -> None:
    slots = asyncio.Semaphore(concurrency)
    assessed: dict[str, str] = {}  # claim id to the version last assessed

    async def one(claim_id: str) -> None:
        async with slots:
            claim = store.peek(claim_id)
            if stop.is_set() or claim is None or assessed.get(claim_id) == claim.version:
                return
            try:
                done = await assess_claim(store, claim_id, estimate, timeout=timeout)
            except Exception as error:
                logger.warning("an assessment failed: %s", type(error).__name__)
                return
            if done is not None:
                assessed[claim_id] = done.covers

    while not stop.is_set():
        try:
            store.evict()
            await store.sync()
        except Exception as error:
            logger.warning("reading the held claims failed: %s", type(error).__name__)
        held = {claim.claim_id for claim in store.held()}
        for claim_id in assessed.keys() - held:
            del assessed[claim_id]
        async with asyncio.TaskGroup() as group:
            for claim_id in held:
                group.create_task(one(claim_id))
        await pause(stop, interval)
