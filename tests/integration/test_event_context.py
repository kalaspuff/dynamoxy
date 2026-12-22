"""Hooks of the core's events run in no caller's context (memory backend: faults make the retries)."""

from __future__ import annotations

import asyncio
import contextvars

import dynamoxy
from dynamoxy import testing
from tests.models import Event, User

CALLER: contextvars.ContextVar[str] = contextvars.ContextVar("caller", default="none")


async def test_hooks_of_core_events_do_not_run_in_the_context_of_the_call_that_delivers_them() -> None:
    client = testing.memory_client(tables=(User, Event), retry=dynamoxy.RetryPolicy(base_delay=0, max_delay=0))
    other = testing.memory_client(tables=(Event,))
    seen: list[tuple[str, str]] = []

    def sync_hook(event: dynamoxy.Event) -> None:
        seen.append(("sync", CALLER.get()))

    async def async_hook(event: dynamoxy.Event) -> None:
        seen.append(("async", CALLER.get()))
        # A model call without a client must not write through another request's use() scope.
        try:
            await Event(stream="audit", seq=len(seen), kind=event.kind.value).create()
        except RuntimeError:
            seen.append(("async", "no client"))

    def failing_hook(event: dynamoxy.Event) -> None:
        raise RuntimeError("the hook failed")

    def failure_hook(event: dynamoxy.Event) -> None:
        seen.append(("hook.failed", CALLER.get()))

    client.on("request.retry", sync_hook)
    client.on("request.retry", async_hook)
    client.on("request.retry", failing_hook)
    client.on("hook.failed", failure_hook)
    # A's get is throttled, then its retry is slow: B's call finishes first and delivers the retry.
    testing.inject_fault(client, operation="GetItem", error="throttling", times=1)
    testing.inject_fault(client, operation="GetItem", latency=0.3, times=1)

    async def a() -> None:
        CALLER.set("A")
        await client.model(User).get(User.user_id.eq("u1"))

    async def b() -> list[dynamoxy.OperationRecord]:
        CALLER.set("B")
        await asyncio.sleep(0.05)
        with dynamoxy.use(other), dynamoxy.collect() as collected:
            await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
            await asyncio.sleep(0.4)
        return collected.records

    _, records = await asyncio.gather(a(), b())
    await client.events.drain()
    assert seen == [("sync", "none"), ("hook.failed", "none"), ("async", "none"), ("async", "no client")]
    assert [record.operation for record in records] == ["GetItem"], "the hook's call is not B's"
    assert await other.model(Event).scan().all() == []
