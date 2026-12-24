"""The shift report: one `claim-history` item per claim that changed in an hour."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import dynamoxy

from app.intake import pause
from app.models import SHARDS, ClaimChange, ClaimHistory, bucket, hour_key
from app.store import utc_now

logger = logging.getLogger("claims.report")

GRACE = timedelta(minutes=5)
"""How long after an hour its last writes may still arrive."""

_CHUNK = 500


async def write_shift_report(client: dynamoxy.Client, hour: datetime, *, now: datetime | None = None) -> int:
    """Writes the report of the hour that `hour` is in; returns the number of claims.

    Running it again writes the same items. Raises ValueError while the hour may still change,
    and UnprocessedItemsError when not all was written: run it again.
    """
    start = hour.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    key = hour_key(hour)
    if (now or utc_now()) < start + timedelta(hours=1) + GRACE:
        raise ValueError("the hour is not over yet")
    changes = client.model(ClaimChange)
    history = client.model(ClaimHistory)

    async def shard(number: int) -> int:
        count = 0
        chunk: list[ClaimHistory] = []
        query = changes.query(ClaimChange.bucket.eq(bucket(key, number)), consistent=True)
        async for change in query:
            chunk.append(
                ClaimHistory(
                    claim_id=change.claim_id,
                    hour=change.hour,
                    status=change.status,
                    estimate=change.estimate,
                    documents_received=change.documents_received,
                    calls_made=change.calls_made,
                )
            )
            count += 1
            if len(chunk) == _CHUNK:
                await history.batch_put(chunk)
                chunk = []
        if chunk:
            await history.batch_put(chunk)
        return count

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(shard(number)) for number in range(SHARDS)]
    return sum(task.result() for task in tasks)


async def run_reports(
    client: dynamoxy.Client,
    stop: asyncio.Event,
    *,
    now: Callable[[], datetime] = utc_now,
    catch_up: int = 3,
    check_every: float = 60.0,
) -> None:
    """Writes each hour's report once it is over, and the last few hours at start."""
    written: set[str] = set()
    while not stop.is_set():
        moment = now()
        for back in range(catch_up, 0, -1):
            hour = moment - GRACE - timedelta(hours=back)
            if stop.is_set() or hour_key(hour) in written:
                continue
            try:
                await write_shift_report(client, hour, now=moment)
                written.add(hour_key(hour))
            except Exception as error:
                logger.error("the report of %s failed: %s", hour_key(hour), type(error).__name__)
        await pause(stop, check_every)
