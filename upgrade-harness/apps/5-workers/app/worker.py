"""The worker process: both loops and the hourly report, stopped by SIGTERM."""

from __future__ import annotations

import asyncio
import logging
import signal

import dynamoxy

from app.assessment import Estimator, run_assessment
from app.intake import Ack, Receive, run_intake
from app.report import run_reports
from app.store import ClaimStore

logger = logging.getLogger("claims.worker")

GRACE_SECONDS = 7.0


async def run_worker(
    client: dynamoxy.Client,
    receive: Receive,
    ack: Ack,
    estimate: Estimator,
    stop: asyncio.Event,
    *,
    grace: float = GRACE_SECONDS,
    interval: float = 5.0,
) -> None:
    """Runs until `stop` is set, then returns within `grace` plus one second.

    Messages are acknowledged only after their write, so whatever is cut at the end is
    delivered again. A loop that dies stops the others and raises.
    """
    store = ClaimStore(client)
    loops = [
        asyncio.create_task(run_intake(store, receive, ack, stop)),
        asyncio.create_task(run_assessment(store, estimate, stop, interval=interval)),
        asyncio.create_task(run_reports(client, stop)),
    ]
    stopping = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait([stopping, *loops], return_when=asyncio.FIRST_COMPLETED)
    finally:
        stop.set()
        stopping.cancel()
        _, late = await asyncio.wait(loops, timeout=grace)
        for task in late:
            task.cancel()
        if late:
            await asyncio.wait(late, timeout=1.0)
    for task in loops:
        if task.done() and not task.cancelled() and (error := task.exception()) is not None:
            raise error


async def serve(client: dynamoxy.Client, receive: Receive, ack: Ack, estimate: Estimator) -> None:
    """The process's entry: runs the worker until SIGTERM, then closes the client."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    try:
        async with client:
            await run_worker(client, receive, ack, estimate, stop)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
