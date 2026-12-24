"""The claim store: claims held in memory, and the only code that writes them.

Cached instances are snapshots and are never changed. A write makes a changed duplicate and
saves it on condition of its version, with its journal entry, in one transaction.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import weakref
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import dynamoxy

from app.models import Claim, ClaimChange

logger = logging.getLogger("claims.store")

IDLE_SECONDS = 600.0

Change = Callable[[Claim], Claim | None]
"""Returns a changed duplicate of the claim given, or None when there is nothing to write."""


class ClaimNotFoundError(Exception):
    """No claim has this id."""


class ClaimExistsError(Exception):
    """A claim with this id is stored already."""


class ContentionError(Exception):
    """Other writers kept changing the claim; nothing was written."""


def utc_now() -> datetime:
    return datetime.now(UTC)


class ClaimStore:
    def __init__(
        self,
        client: dynamoxy.Client,
        *,
        now: Callable[[], datetime] = utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        attempts: int = 10,
        backoff: float = 0.02,
    ) -> None:
        self.client = client
        self.now = now
        self._monotonic = monotonic
        self._attempts = attempts
        self._backoff = backoff
        self._claims = client.model(Claim)
        self._held: dict[str, Claim] = {}
        self._touched: dict[str, float] = {}
        self._locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def held(self) -> list[Claim]:
        """The claims in memory. Read them; do not change them."""
        return list(self._held.values())

    def peek(self, claim_id: str) -> Claim | None:
        return self._held.get(claim_id)

    async def open_claim(self, claim_id: str) -> Claim:
        now = self.now()
        claim = Claim(claim_id=claim_id, last_activity=now)
        try:
            async with self.client.transaction() as tx:
                tx.create(claim)
                tx.put(ClaimChange.of(claim, now))
        except dynamoxy.TransactionCanceledError as error:
            if any(isinstance(e, dynamoxy.ItemAlreadyExistsError) for e in error.errors):
                raise ClaimExistsError(claim_id) from None
            raise
        return claim

    async def write(self, claim_id: str, change: Change, *, fresh: bool = False, touch: bool = False) -> Claim:
        """Applies `change` to the claim and stores the result, on the newest state if need be.

        `change` may be called several times. `fresh` reads the claim before the first call;
        `touch` counts as use of the claim, which keeps it in memory.
        When this raises or is cancelled, the claim is dropped from memory and the write
        may or may not have been made: repeating it must be harmless.
        """
        lock = self._locks.setdefault(claim_id, asyncio.Lock())
        async with lock:
            stored = False
            try:
                claim = None if fresh else self._held.get(claim_id)
                if claim is None:
                    claim = await self._read(claim_id)
                for attempt in range(self._attempts):
                    if attempt:  # another writer was first: decide again on what it left
                        await asyncio.sleep(random.uniform(0, self._backoff * attempt))
                        claim = await self._read(claim_id)
                    changed = change(claim)
                    if changed is None or await self._commit(changed):
                        result = claim if changed is None else changed
                        self._keep(result, touch=touch)
                        stored = True
                        return result
                raise ContentionError(claim_id)
            finally:
                if not stored:
                    self.forget(claim_id)

    async def _read(self, claim_id: str) -> Claim:
        claim = await self._claims.get(Claim.claim_id.eq(claim_id), consistent=True)
        if claim is None:
            raise ClaimNotFoundError(claim_id)
        return claim

    async def _commit(self, claim: Claim) -> bool:
        """False when another writer was first."""
        try:
            async with self.client.transaction() as tx:
                tx.save(claim)
                tx.put(ClaimChange.of(claim, self.now()))
        except dynamoxy.TransactionCanceledError as error:
            if any(isinstance(e, dynamoxy.ConditionalCheckFailedError) for e in error.errors):
                return False
            raise
        return True

    def _keep(self, claim: Claim, *, touch: bool) -> None:
        if claim.status == "closed":
            self.forget(claim.claim_id)
            return
        self._held[claim.claim_id] = claim
        if touch or claim.claim_id not in self._touched:
            self._touched[claim.claim_id] = self._monotonic()

    def forget(self, claim_id: str) -> None:
        self._held.pop(claim_id, None)
        self._touched.pop(claim_id, None)

    def evict(self) -> None:
        """Drops claims nobody has used for ten minutes. Everything held is stored already."""
        limit = self._monotonic() - IDLE_SECONDS
        for claim_id in [key for key, at in self._touched.items() if at <= limit]:
            self.forget(claim_id)

    async def sync(self) -> None:
        """Reads the held claims again, to see what other processes did; closed ones leave."""
        before = dict(self._held)
        if not before:
            return
        unreadable: list[str] = []

        def skip(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
            unreadable.append(str(item.get("claim_id")))
            logger.error("a held claim does not decode")

        found = await self._claims.batch_get(
            [Claim.claim_id.eq(claim_id) for claim_id in before], consistent=True, on_decode_error=skip
        )
        read = {claim.claim_id: claim for claim in found}
        for claim_id, old in before.items():
            # A write made during the read is newer than what was read.
            if self._held.get(claim_id) is not old:
                continue
            new = read.get(claim_id)
            if new is None:
                self.forget(claim_id)
            else:
                self._keep(new, touch=False)
        for claim_id in unreadable:
            self.forget(claim_id)
