"""dynamoxy.deadline(): a deadline for the calls of a block, as total_timeout is for every call."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

import dynamoxy
from dynamoxy import testing
from tests.models import Event, User


@pytest.fixture
async def events(client: dynamoxy.Client) -> dynamoxy.Repository[Event]:
    await client.create_tables(Event)
    return client.model(Event)


async def test_calls_after_the_deadline_are_not_sent(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    gave_up: list[dynamoxy.Event] = []
    client.on("request.gave_up", gave_up.append)
    with dynamoxy.deadline(0) as block:
        assert block.expired
        with pytest.raises(dynamoxy.TransportError, match="not sent: the call's deadline passed") as caught:
            await events.put(Event(stream="s", seq=1, kind="a"))
        assert caught.value.retryable
        with pytest.raises(dynamoxy.TransportError, match="deadline"):
            await events.get(Event.stream.eq("s"), Event.seq.eq(1))

        async def in_a_task() -> None:
            await events.get(Event.stream.eq("s"), Event.seq.eq(1))

        with pytest.raises(dynamoxy.TransportError, match="deadline"):
            await asyncio.create_task(in_a_task())  # tasks created in the block inherit it
    assert await events.get(Event.stream.eq("s"), Event.seq.eq(1), consistent=True) is None, "nothing was written"
    await events.put(Event(stream="s", seq=1, kind="a"))  # after the block: no deadline
    with dynamoxy.deadline(timedelta(seconds=30)) as block:
        assert not block.expired
        remaining = block.remaining
        assert remaining is not None
        assert 29 < remaining <= 30, "never more than the block's length, even when both clock reads fall in one tick"
        assert await events.get(Event.stream.eq("s"), Event.seq.eq(1), consistent=True) is not None


async def test_every_call_of_a_table_ends_by_the_deadline(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event]
) -> None:
    table = events.table
    arn = (await table.describe()).arn
    assert arn is not None
    with dynamoxy.deadline(0):
        # TagResource and UntagResource themselves (table.tag() describes the table first).
        for call in (
            client.call("tag_resource", "TagResource", resource_arn=arn, tags={"team": "a"}),
            client.call("untag_resource", "UntagResource", resource_arn=arn, tag_keys=["team"]),
            table.describe(),
            table.time_to_live(),
        ):
            with pytest.raises(dynamoxy.TransportError, match="deadline"):
                await call
    await table.tag({"team": "a"})
    assert await table.tags() == {"team": "a"}


def test_the_remaining_time_never_exceeds_the_blocks_length(monkeypatch: pytest.MonkeyPatch) -> None:
    # Both clock reads in one tick (Windows' monotonic clock ticks about every 15 ms): at this
    # reading, (now + 30) - now is 30.000000000000455.
    now = 4087.501721
    assert (now + 30) - now > 30
    monkeypatch.setattr(dynamoxy.client.time, "monotonic", lambda: now)
    with dynamoxy.deadline(30) as block:
        assert block.remaining == 30
        assert not block.expired


def test_the_remaining_time_counts_down(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 100.0
    monkeypatch.setattr(dynamoxy.client.time, "monotonic", lambda: now)
    with dynamoxy.deadline(30) as block:
        now = 110.0
        assert (block.remaining, block.expired) == (20, False)
        now = 129.5
        assert (block.remaining, block.expired) == (0.5, False)
        now = 130.0
        assert (block.remaining, block.expired) == (0, True), "a call has no time left"
        now = 200.0
        assert (block.remaining, block.expired) == (0, True)


async def test_a_settling_read_leaves_the_deadline_as_it_was() -> None:
    # The read that settles a write may take the block's length again; the calls after it may not.
    async with testing.memory_client(tables=(User,), retry=dynamoxy.RetryPolicy.none()) as client:
        users = client.model(User)
        testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
        with dynamoxy.deadline(30):
            before = dynamoxy.client._DEADLINE.get()
            await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
            assert dynamoxy.client._DEADLINE.get() == before
        assert dynamoxy.client._DEADLINE.get() is None


async def test_nested_deadlines_keep_the_earliest() -> None:
    with dynamoxy.deadline(0), dynamoxy.deadline(60) as inner:
        assert inner.expired, "the outer deadline passed already"
    with dynamoxy.deadline(60), dynamoxy.deadline(0) as inner:
        assert inner.expired
    block = dynamoxy.deadline(1)
    assert block.remaining is None
    assert not block.expired
    with block, pytest.raises(RuntimeError, match="active already"):
        block.__enter__()
    with dynamoxy.deadline(float("inf")) as unlimited:
        assert not unlimited.expired
    for value in (float("nan"), float("-inf")):
        with pytest.raises(ValueError, match="deadline must be"):
            dynamoxy.deadline(value)


@pytest.mark.parametrize("seconds", [-0.2, timedelta(seconds=-3)])
async def test_a_deadline_below_zero_has_passed(
    client: dynamoxy.Client, events: dynamoxy.Repository[Event], seconds: float | timedelta
) -> None:
    # The time an invocation has left, less a margin, is below 0 when little is left: its calls
    # end as at any deadline, with an error the handler expects.
    with dynamoxy.deadline(seconds) as block:
        assert (block.expired, block.remaining) == (True, 0)
        with pytest.raises(dynamoxy.TransportError, match="not sent: the call's deadline passed"):
            await events.put(Event(stream="s", seq=1, kind="a"))


async def test_a_write_cut_by_its_deadline_has_an_unknown_outcome() -> None:
    async with testing.memory_client(tables=(Event,)) as client:
        events = client.model(Event)
        gave_up: list[dynamoxy.Event] = []
        client.on("request.gave_up", gave_up.append)
        testing.inject_fault(client, operation="PutItem", latency=5.0, times=1)
        with dynamoxy.deadline(0.05), pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="call's deadline"):
            await events.put(Event(stream="s", seq=1, kind="a"))
        assert [event.fields["reason"] for event in gave_up] == ["deadline"]
        # Retries stop at the deadline, as at total_timeout, with the last attempt's error.
        testing.inject_fault(client, operation="GetItem", error="internal", times=1000)
        with dynamoxy.deadline(0.3), pytest.raises(dynamoxy.InternalServerError):
            await events.get(Event.stream.eq("s"), Event.seq.eq(1))
        assert gave_up[-1].fields["reason"] in ("deadline", "max_attempts")


async def test_a_write_cut_by_its_deadline_is_settled_by_a_read_of_its_own() -> None:
    # The write's attempt ends at the deadline, so the deadline has passed when the write
    # settles: its consistent read gets the block's length again, as it gets a total_timeout of
    # its own after one.
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        testing.inject_fault(client, operation="TransactWriteItems", latency=5.0, times=1)
        with dynamoxy.deadline(0.05), pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
            await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
        assert client.metrics().operations["GetItem"].attempts == 1, "the settling read was sent"
        assert caught.value.item is None, "it found no item: the write was not applied"
        assert await users.get(User.user_id.eq("u1"), consistent=True) is None
