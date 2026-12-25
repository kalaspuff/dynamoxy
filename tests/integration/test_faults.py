"""Retries, throttling, timeouts and unprocessed batch items (in-memory fault injection).

Faults can only be injected into the in-memory backend, so these tests do not run on the
emulator.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import pickle
import time
from collections.abc import AsyncIterator

import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, field, partition_key, testing
from tests.models import Event, User

SAVED: list[str] = []


class Note(Model, table="notes"):
    note_id: Attr[str] = partition_key()
    text: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.before_save
    def refuse(self) -> None:
        if self.text == "refused":
            raise ValueError("refused by before_save")

    @dynamoxy.after_save
    def record(self) -> None:
        SAVED.append(self.note_id)


@pytest.fixture
async def client() -> AsyncIterator[dynamoxy.Client]:
    async with testing.memory_client(
        retry=dynamoxy.RetryPolicy(
            max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0
        )
    ) as client:
        await client.create_tables(User, Event)
        yield client


def event(seq: int) -> Event:
    return Event(stream="s", seq=seq, kind="k")


async def test_throttling_is_retried(client: dynamoxy.Client) -> None:
    testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
    with testing.capture_events(client, "request.*") as events, dynamoxy.collect() as collected:
        await client.model(Event).put(event(1))
    assert [record.attempts for record in collected.records] == [3]
    assert collected.records[0].throttles == 2
    assert [entry.kind for entry in events].count(dynamoxy.EventKind.REQUEST_RETRY) == 2
    assert dynamoxy.EventKind.REQUEST_THROTTLED in [entry.kind for entry in events]
    metrics = client.metrics().operations["PutItem"]
    assert (metrics.calls, metrics.attempts, metrics.throttles, metrics.errors) == (1, 3, 2, 0)


async def test_retries_give_up(client: dynamoxy.Client) -> None:
    testing.inject_fault(client, operation="GetItem", error="throttling", times=5)
    with testing.capture_events(client, "request.gave_up") as events, pytest.raises(dynamoxy.ThrottlingError) as caught:
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    error = caught.value
    assert (error.retryable, error.attempts, error.operation) == (True, 3, "GetItem")
    assert error.duration is not None
    assert error.duration >= 0
    assert len(events) == 1
    assert client.metrics().operations["GetItem"].errors == 1


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("internal", dynamoxy.InternalServerError),
        ("unavailable", dynamoxy.ServiceError),
        ("conflict", dynamoxy.TransactionConflictError),
        ("request_limit", dynamoxy.ThrottlingError),
        ("replicated_write_conflict", dynamoxy.ReplicatedWriteConflictError),
    ],
)
async def test_retryable_errors(client: dynamoxy.Client, fault: str, expected: type[Exception]) -> None:
    testing.inject_fault(client, operation="PutItem", error=fault, times=2)
    await client.model(Event).put(event(1))
    testing.inject_fault(client, operation="GetItem", error=fault, times=3)
    with pytest.raises(expected) as caught:
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert caught.value.retryable  # type: ignore[attr-defined]
    # A write whose attempts all failed: a 5xx may have been applied ("the operation may have
    # succeeded or failed"), so the outcome is unknown; other errors applied nothing.
    testing.inject_fault(client, operation="PutItem", error=fault, times=3)
    unknown = fault in ("internal", "unavailable")
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError if unknown else expected) as caught:
        await client.model(Event).put(event(2))
    assert caught.value.retryable is not unknown  # type: ignore[attr-defined]


async def test_clock_skew_is_retryable_only_while_its_retry_is_left() -> None:
    # max_attempts=1: the call ends before its clock skew retry, which can still help.
    async with testing.memory_client(retry=dynamoxy.RetryPolicy(max_attempts=1), batch_max_rounds=4) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        testing.inject_fault(client, operation="PutItem", error="InvalidSignatureException", message=SIGNATURE_EXPIRED)
        with pytest.raises(dynamoxy.ClockSkewError) as caught:
            await events.put(event(1))
        assert (caught.value.retryable, caught.value.attempts) == (True, 1)
        # A managed batch sends the request again once; refused again, it ends, and neither its
        # error nor the batch's says to retry.
        testing.inject_fault(
            client, operation="BatchWriteItem", error="InvalidSignatureException", message=SIGNATURE_EXPIRED, times=10
        )
        with pytest.raises(dynamoxy.UnprocessedItemsError) as unprocessed:
            await events.batch_put([event(seq) for seq in range(3)])
        assert isinstance(unprocessed.value.error, dynamoxy.ClockSkewError)
        assert (unprocessed.value.retryable, unprocessed.value.error.retryable) == (False, False)
        assert len(unprocessed.value.unprocessed) == 3


async def test_errors_that_are_not_retried(client: dynamoxy.Client) -> None:
    testing.inject_fault(client, operation="PutItem", error="ValidationException", message="nope")
    with pytest.raises(dynamoxy.ValidationError, match="nope") as caught:
        await client.model(Event).put(event(1))
    assert (caught.value.retryable, caught.value.attempts) == (False, 1)
    testing.inject_fault(client, error="access_denied")
    with pytest.raises(dynamoxy.AccessDeniedError):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))


SIGNATURE_EXPIRED = (
    "Signature expired: 20261216T010000Z is now earlier than 20261216T010500Z (20261216T011000Z - 5 min.)"
)


async def test_clock_skew_is_retried_once_at_once(client: dynamoxy.Client) -> None:
    # The AWS SDK corrects its clock from the refusal's Date header: one retry succeeds.
    testing.inject_fault(client, operation="PutItem", error="InvalidSignatureException", message=SIGNATURE_EXPIRED)
    with dynamoxy.collect() as collected:
        await client.model(Event).put(event(1))
    assert (collected.records[0].attempts, collected.records[0].throttles) == (2, 0)
    # Still refused: the clock is off, which the error says (not IAM's AccessDeniedError).
    testing.inject_fault(client, error="InvalidSignatureException", message=SIGNATURE_EXPIRED, times=3)
    with pytest.raises(dynamoxy.ClockSkewError, match="synchronize it") as caught:
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert not isinstance(caught.value, dynamoxy.AccessDeniedError)
    assert (caught.value.attempts, caught.value.code) == (2, "InvalidSignatureException")
    # The retry after the SDK corrected its clock was refused too: retrying cannot help until
    # the host's clock is fixed.
    assert caught.value.retryable is False
    testing.clear_faults(client)
    # Other signature errors are access denied, and not retried.
    testing.inject_fault(client, error="InvalidSignatureException", message="The request signature does not match")
    with pytest.raises(dynamoxy.AccessDeniedError) as denied:
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert (denied.value.retryable, denied.value.attempts) == (False, 1)


@pytest.mark.parametrize(
    ("message", "retried"),
    [
        ("Subscriber limit exceeded: Only 10 tables can be created, updated, or deleted simultaneously", True),
        ("Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table", False),
    ],
)
async def test_limits_are_retried_when_operations_run_at_once(
    client: dynamoxy.Client, message: str, retried: bool
) -> None:
    testing.inject_fault(client, operation="TagResource", error="LimitExceededException", message=message)
    table = client.model(Event).table
    if retried:
        await table.tag({"team": "a"})
        assert await table.tags() == {"team": "a"}
        return
    with pytest.raises(dynamoxy.LimitExceededError) as caught:
        await table.tag({"team": "a"})
    assert (caught.value.retryable, caught.value.attempts) == (False, 1)


async def test_throttling_errors_carry_their_reasons(client: dynamoxy.Client) -> None:
    table = client.table_name("events")
    testing.inject_fault(
        client,
        operation="GetItem",
        table=table,
        error="ThrottlingException",
        throttling_reasons=["TableReadKeyRangeThroughputExceeded"],
        times=3,
    )
    with (
        testing.capture_events(client, "request.throttled") as events,
        pytest.raises(dynamoxy.ThrottlingError) as caught,
    ):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    arn = f"arn:aws:dynamodb:us-east-1:000000000000:table/{table}"
    reason = dynamoxy.ThrottlingReason("TableReadKeyRangeThroughputExceeded", arn)
    assert caught.value.reasons == (reason,)
    assert str(caught.value).endswith("(throttling reasons: TableReadKeyRangeThroughputExceeded)")
    assert pickle.loads(pickle.dumps(caught.value)).reasons == (reason,)
    assert [entry.fields["reasons"] for entry in events] == [f"TableReadKeyRangeThroughputExceeded {arn}"] * 3
    # Without reasons from DynamoDB: an empty tuple, and no field.
    testing.inject_fault(client, operation="GetItem", error="throttling", times=3)
    with (
        testing.capture_events(client, "request.throttled") as events,
        pytest.raises(dynamoxy.ThrottlingError) as caught,
    ):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert caught.value.reasons == ()
    assert all("reasons" not in entry.fields for entry in events)


async def test_faults_target_tables_and_run_out(client: dynamoxy.Client) -> None:
    testing.inject_fault(client, table=client.table_name("users"), error="ValidationException", times=1)
    await client.model(Event).put(event(1)), "other tables are not affected"
    with pytest.raises(dynamoxy.ValidationError):
        await client.model(User).get(User.user_id.eq("u1"))
    assert await client.model(User).get(User.user_id.eq("u1")) is None, "the fault was used up"


async def test_fault_handles_count_the_calls_they_affect(client: dynamoxy.Client) -> None:
    fault = testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
    assert (fault.kind, fault.error_code, fault.operation) == (
        "error",
        "ProvisionedThroughputExceededException",
        "PutItem",
    )
    assert (fault.triggered, fault.remaining, fault.pending) == (0, 2, True)
    assert testing.pending_faults(client) == [fault], "handles of one fault are equal"
    assert len({fault, *testing.pending_faults(client)}) == 1
    await client.model(Event).put(event(1))
    assert (fault.triggered, fault.remaining, fault.pending) == (2, 0, False)
    assert fault not in testing.pending_faults(client)
    assert "triggered=2" in repr(fault)


async def test_faults_can_wait_for_calls_and_last_until_cancelled(client: dynamoxy.Client) -> None:
    events = client.model(Event)
    # The first two puts go through, the third fails (a failure in the middle of a sequence).
    testing.inject_fault(client, operation="PutItem", error="ValidationException", after=2)
    await events.put(event(1))
    await events.put(event(2))
    with pytest.raises(dynamoxy.ValidationError):
        await events.put(event(3))
    # times=None: every matching call until cancelled.
    fault = testing.inject_fault(client, operation="GetItem", error="ValidationException", times=None)
    for _ in range(3):
        with pytest.raises(dynamoxy.ValidationError):
            await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    assert (fault.triggered, fault.remaining, fault.pending) == (3, None, True)
    assert fault.cancel()
    assert not fault.cancel()
    assert await events.get(Event.stream.eq("s"), Event.seq.eq(1)) is not None
    # clear_faults() and clear() drop pending faults, which their handles report.
    first = testing.inject_fault(client, error="internal", times=None)
    testing.clear_faults(client)
    second = testing.inject_fault(client, error="internal")
    testing.clear(client)
    assert not first.pending
    assert not second.pending
    assert await events.get(Event.stream.eq("s"), Event.seq.eq(1)) is None, "clear() emptied the table"


async def test_faults_name_a_model_or_a_physical_table() -> None:
    async with testing.memory_client(
        table_prefix="test-",
        retry=dynamoxy.RetryPolicy(max_attempts=1),
    ) as client:
        await client.create_tables(User, Event)
        fault = testing.inject_fault(client, table=User, error="ValidationException")
        assert fault.table == client.table_name("users")
        await client.model(Event).put(event(1))
        with pytest.raises(dynamoxy.ValidationError):
            await client.model(User).get(User.user_id.eq("u1"))
        assert fault.triggered == 1
        with pytest.raises(ValueError, match=r"lacks the client's table_prefix 'test-'.*client.table_name\('users'\)"):
            testing.inject_fault(client, table="users", error="throttling")
        testing.reset(client)
        assert not await client.table(client.table_name("users")).exists()


@pytest.mark.parametrize(
    ("arguments", "error", "message"),
    [
        (
            {"operation": "PutItems", "error": "throttling"},
            ValueError,
            r"unknown operation 'PutItems'; did you mean 'PutItem'\?",
        ),
        ({"operation": "Frobnicate", "error": "throttling"}, ValueError, r"unknown operation 'Frobnicate'\. Use"),
        ({"operation": "GetItem", "unprocessed": True}, ValueError, r"only BatchGetItem and BatchWriteItem .* GetItem"),
        ({"operation": "ListTables", "table": "users", "latency": 0.0}, ValueError, r"ListTables call names no table"),
        ({"error": "throttle"}, ValueError, r"unknown error 'throttle'; did you mean 'throttling'\?"),
        ({"error": "Throttling Exception"}, ValueError, r"did you mean 'ThrottlingException'\?"),
        ({"error": "throttling", "times": 0}, ValueError, r"times must be at least 1 .*not 0"),
        ({"error": "throttling", "times": -1}, ValueError, r"times must be at least 1 .*not -1"),
        ({"error": "throttling", "times": 1.5}, TypeError, r"times takes an int, not float"),
        ({"error": "throttling", "after": -1}, ValueError, r"after must be 0 or more"),
        ({"error": "throttling", "table": "x"}, ValueError, r"'x' is not a DynamoDB table name"),
        ({"error": "throttling", "throttling_reasons": "TableReadKeyRangeThroughputExceeded"}, TypeError, "a list"),
        ({"error": "throttling", "latency": 1}, ValueError, "exactly one of"),
        ({}, ValueError, "exactly one of"),
        ({"latency": -1}, ValueError, r"^inject_fault: latency must be a non-negative number of seconds, not -1"),
        ({"latency": float("nan")}, ValueError, r"^inject_fault: latency must be a non-negative number of seconds"),
    ],
)
async def test_fault_mistakes_are_refused_before_anything_is_stored(
    client: dynamoxy.Client, arguments: dict[str, object], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        testing.inject_fault(client, **arguments)  # type: ignore[arg-type]
    assert testing.pending_faults(client) == []


@pytest.mark.parametrize("code", ["SomeNewException", "GlobalTableNotFoundException"])
async def test_other_error_codes_are_taken_as_they_are(client: dynamoxy.Client, code: str) -> None:
    fault = testing.inject_fault(client, operation="GetItem", error=code)
    with pytest.raises(dynamoxy.ServiceError) as caught:
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert caught.value.code == code
    assert fault.triggered == 1


async def test_store_faults_check_their_arguments_too() -> None:
    store = testing.MemoryStore()
    with pytest.raises(ValueError, match="unknown operation"):
        store.inject_fault(operation="GetItems", error_code="ValidationException")
    with pytest.raises(ValueError, match="at least 1"):
        store.inject_fault(error_code="ValidationException", times=-1)
    assert store.pending_faults() == []


async def test_slow_attempts_time_out_and_are_retried() -> None:
    async with testing.memory_client(
        timeout=0.05,
        retry=dynamoxy.RetryPolicy(
            max_attempts=2, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0
        ),
    ) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="GetItem", latency=0.5)
        assert await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1)) is None
        assert client.metrics().operations["GetItem"].attempts == 2
        testing.inject_fault(client, operation="GetItem", latency=0.5, times=2)
        with pytest.raises(dynamoxy.TransportError, match="no response within") as caught:
            await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert caught.value.retryable


async def test_total_timeout_ends_a_call_across_its_attempts() -> None:
    # Attempts of up to 10 s each, 0.2 s in all: the first attempt is cut at the limit, and the
    # call raises its error as when attempts run out.
    policy = dynamoxy.RetryPolicy(
        max_attempts=10, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0, total_timeout=0.2
    )
    async with testing.memory_client(timeout=10, retry=policy) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="GetItem", latency=5, times=10)
        started = asyncio.get_running_loop().time()
        with (
            testing.capture_events(client, "request.gave_up") as gave_up,
            pytest.raises(dynamoxy.TransportError, match=r"left of total_timeout \(0\.2 seconds\)") as caught,
        ):
            await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert asyncio.get_running_loop().time() - started < 2
        assert caught.value.retryable
        assert [entry.fields["reason"] for entry in gave_up] == ["total_timeout"]
        # A write that the limit cut may have been applied: its outcome is unknown, not a timeout.
        testing.inject_fault(client, operation="PutItem", latency=5)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="total_timeout"):
            await client.table("events").put(event(1).to_item())
        testing.clear_faults(client)


async def test_writes_cut_by_total_timeout_are_settled_by_write_id() -> None:
    # The first attempt creates the item and its response is lost; the others are throttled until
    # the limit. The model write settles the outcome by its write id, as after the last attempt.
    policy = dynamoxy.RetryPolicy(max_attempts=100, base_delay=0.02, max_delay=0.02, total_timeout=0.2)
    async with testing.memory_client(retry=policy) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="PutItem", lose_response=True)
        testing.inject_fault(client, operation="PutItem", error="throttling", times=1000)
        with testing.capture_events(client, "request.outcome_*") as outcomes:
            created = await client.model(Event).create(event(3))
        assert created.is_loaded
        assert [entry.kind for entry in outcomes] == [
            dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN,
            dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED,
        ]
        assert client.metrics().operations["PutItem"].attempts < 100
        testing.clear_faults(client)


async def test_timeouts_of_writes_can_be_left_to_the_caller() -> None:
    policy = dynamoxy.RetryPolicy(
        max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0, retry_timeouts=False
    )
    async with testing.memory_client(timeout=0.05, retry=policy) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="PutItem", latency=0.5)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
            await client.table("events").put(event(1).to_item())
        assert not isinstance(caught.value, dynamoxy.TransportError)
        assert not caught.value.retryable
        assert client.metrics().operations["PutItem"].attempts == 1


async def test_without_retries_of_timeouts_lost_writes_are_not_retryable() -> None:
    policy = dynamoxy.RetryPolicy(
        max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0, retry_timeouts=False
    )
    async with testing.memory_client(retry=policy) as client:
        await client.create_tables(Event, Plain)
        table = client.table("plain")
        await table.put({"plain_id": "a", "n": 0})
        writes = {
            "an increment": lambda: table.update({"plain_id": "a"}, F("n").add(1)),
            "a SET": lambda: table.update({"plain_id": "a"}, F("text").set("x")),
            "a put": lambda: table.put({"plain_id": "b", "n": 0}),
        }
        for name, write in writes.items():
            testing.inject_fault(client, lose_response=True)
            with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
                await write()
            assert not isinstance(caught.value, dynamoxy.TransportError), name
            assert not caught.value.retryable, name
            assert caught.value.attempts == 1, name
        # Each lost write was applied once.
        assert await table.get({"plain_id": "a"}) == {"plain_id": "a", "n": 1, "text": "x"}
        assert await table.get({"plain_id": "b"}) == {"plain_id": "b", "n": 0}

        # A write that never left the process was not applied: a retryable transport error.
        testing.inject_fault(client, operation="UpdateItem", refuse_connection=True)
        with pytest.raises(dynamoxy.TransportError, match="connection refused") as refused:
            await table.update({"plain_id": "a"}, F("n").add(1))
        assert not isinstance(refused.value, dynamoxy.WriteOutcomeUnknownError)
        assert refused.value.retryable
        assert (await table.get({"plain_id": "a"}) or {})["n"] == 1, "not applied"

        # Reads keep their retryable transport error.
        testing.inject_fault(client, operation="GetItem", lose_response=True)
        with pytest.raises(dynamoxy.TransportError) as read:
            await table.get({"plain_id": "a"})
        assert not isinstance(read.value, dynamoxy.WriteOutcomeUnknownError)
        assert read.value.retryable

        # Model writes settle the unknown outcome by their write id.
        testing.inject_fault(client, operation="PutItem", lose_response=True)
        with testing.capture_events(client, "request.outcome_*") as outcomes:
            await client.model(Event).create(event(3))
        assert [entry.kind for entry in outcomes] == [
            dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN,
            dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED,
        ]


async def test_conditions_that_fail_after_a_lost_response_have_an_unknown_outcome(client: dynamoxy.Client) -> None:
    table = client.model(Event).table
    item = {"stream": "s", "seq": 1, "kind": "k"}
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    with (
        testing.capture_events(client, "request.outcome_unknown") as events,
        pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="condition may have failed because of it") as caught,
    ):
        await table.put(item, condition=F("stream").not_exists())
    # The first attempt wrote the item; the second one failed its condition because of it.
    error = caught.value
    assert not isinstance(error, dynamoxy.TransportError)
    assert not isinstance(error, dynamoxy.ConditionalCheckFailedError)
    assert not error.retryable
    assert error.item == item
    assert error.attempts == 2
    assert [entry.kind for entry in events] == [dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN]
    assert await table.get({"stream": "s", "seq": 1}) == item


class Plain(Model, table="plain", write_ids=False):
    """A model whose items store no write id."""

    plain_id: Attr[str] = partition_key()
    n: Attr[int] = field(default=0)


async def test_model_writes_recognise_their_own_earlier_attempt(client: dynamoxy.Client) -> None:
    await client.create_tables(Note)
    events, notes, users = client.model(Event), client.model(Note), client.model(User)
    # The stored item holds this write's id: the lost attempt was applied, and create() succeeds
    # (instead of a false ItemAlreadyExistsError).
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    with testing.capture_events(client, "request.outcome_*") as outcomes:
        created = await events.create(event(2))
    assert created.is_loaded
    kinds = [entry.kind for entry in outcomes]
    assert kinds == [dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN, dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED]

    # save() of a versioned model: applied once, not a VersionConflictError.
    note = await notes.create(Note(note_id="n1", text="a"))
    created_version = note.version
    note.text = "b"
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    await notes.save(note)
    assert note.version not in (None, created_version)
    assert (await notes.get_or_raise(Note.note_id.eq("n1"))).version == note.version

    # An increment is not sent again: a consistent read finds its id.
    await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    updated = await users.update({"user_id": "u1"}, User.visits.increment(1))
    assert updated.visits == 1
    assert (await users.get_or_raise(User.user_id.eq("u1"))).visits == 1, "applied once"
    assert client.metrics().operations["UpdateItem"].attempts == 1


async def test_writes_that_run_out_of_attempts_after_a_lost_response_are_settled(client: dynamoxy.Client) -> None:
    # The first attempt creates the item and its response is lost; the others are throttled. The
    # call does not report the throttling (as if nothing was written): the outcome is unknown,
    # and the write id settles it.
    events = client.model(Event)
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
    with testing.capture_events(client, "request.outcome_*") as outcomes:
        created = await events.create(event(3))
    assert created.is_loaded
    assert [entry.kind for entry in outcomes] == [
        dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN,
        dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED,
    ]
    # The dict-level API reports the unknown outcome.
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="no later attempt answered whether it was"):
        await events.table.put({"stream": "s", "seq": 4, "kind": "k"})


async def test_calls_in_progress_finish_their_retries_after_close() -> None:
    async with testing.memory_client(
        timeout=0.05, retry=dynamoxy.RetryPolicy(base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0)
    ) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="PutItem", latency=0.5)  # the first attempt times out
        put = asyncio.create_task(client.model(Event).create(event(1)))
        await asyncio.sleep(0.01)
        await client.close()
        created = await put
        assert created.is_loaded


async def test_writes_overwritten_since_their_lost_attempt_stay_unknown(client: dynamoxy.Client) -> None:
    events = client.model(Event)
    await events.create(event(1))
    table = events.table
    # The first attempt is applied and lost; before the second one, another writer writes.
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    testing.inject_fault(client, operation="UpdateItem", latency=0.2)

    async def other_writer() -> None:
        await asyncio.sleep(0.05)
        await table.put({"stream": "s", "seq": 1, "kind": "other", "_wid": "0000000000000000"})

    writer = asyncio.create_task(other_writer())
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
        await events.update({"stream": "s", "seq": 1}, Event.kind.set("mine"), condition=Event.kind == "k")
    await writer
    assert caught.value.item is not None
    assert caught.value.item["kind"] == "other", "the item as stored now"


async def test_models_without_write_ids_report_the_unknown_outcome(client: dynamoxy.Client) -> None:
    await client.create_tables(Plain)
    plains = client.model(Plain)
    testing.inject_fault(client, operation="PutItem", lose_response=True)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError) as caught:
        await plains.create(Plain(plain_id="p1"))
    assert caught.value.item == {"plain_id": "p1", "n": 0}


async def test_updates_that_would_apply_twice_are_not_sent_again(client: dynamoxy.Client) -> None:
    table = client.model(Event).table
    await table.put({"stream": "s", "seq": 1, "kind": "k", "n": 0})
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="could apply it twice") as caught:
        await table.update({"stream": "s", "seq": 1}, F("n").add(1))
    assert caught.value.attempts == 1
    assert caught.value.item is None
    assert (await table.get({"stream": "s", "seq": 1}) or {})["n"] == 1, "applied once"

    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    updated = await table.update({"stream": "s", "seq": 1}, F("kind").set("x"))
    assert updated is not None
    assert updated["kind"] == "x", "an idempotent update is sent again"
    assert client.metrics().operations["UpdateItem"].attempts == 3


async def test_writes_that_were_never_sent_are_sent_again(client: dynamoxy.Client) -> None:
    # A refused connection (or a DNS, TLS or file descriptor failure) sends nothing: an
    # increment is safe to send again, and a write without write ids keeps its own answer.
    table = client.model(Event).table
    await table.put({"stream": "s", "seq": 1, "kind": "k", "n": 0})
    testing.inject_fault(client, operation="UpdateItem", refuse_connection=True, times=2)
    with testing.capture_events(client, "request.*") as events:
        await table.update({"stream": "s", "seq": 1}, F("n").add(1))
    assert (await table.get({"stream": "s", "seq": 1}) or {})["n"] == 1, "applied once"
    assert [entry.kind for entry in events].count(dynamoxy.EventKind.REQUEST_RETRY) == 2

    await client.create_tables(Plain)
    plains = client.model(Plain)
    await plains.create(Plain(plain_id="p1"))
    testing.inject_fault(client, operation="PutItem", refuse_connection=True)
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        await plains.create(Plain(plain_id="p1"))

    # When no attempt connects, nothing was applied: a retryable TransportError, not an unknown
    # outcome.
    testing.inject_fault(client, operation="UpdateItem", refuse_connection=True, times=3)
    with (
        testing.capture_events(client, "request.*") as events,
        pytest.raises(dynamoxy.TransportError, match="connection refused") as caught,
    ):
        await table.update({"stream": "s", "seq": 1}, F("n").add(1))
    assert not isinstance(caught.value, dynamoxy.WriteOutcomeUnknownError)
    assert caught.value.retryable
    assert dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN not in [entry.kind for entry in events]
    assert (await table.get({"stream": "s", "seq": 1}) or {})["n"] == 1, "not applied"


async def test_transactions_are_sent_again_after_a_lost_response(client: dynamoxy.Client) -> None:
    users = client.model(User)  # unique emails: create() is a transaction
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
    assert client.metrics().operations["TransactWriteItems"].attempts == 2
    assert await users.get(User.user_id.eq("u1")) is not None


async def test_slow_operations_emit_events() -> None:
    async with testing.memory_client(slow_operation_threshold=0.1) as client:  # roomy for slow CI machines
        await client.create_tables(Event)
        testing.inject_fault(client, operation="GetItem", latency=0.3)
        with testing.capture_events(client, "request.slow") as events:
            await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
            await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert len(events) == 1
        assert events[0].fields["operation"] == "GetItem"


async def test_a_fault_of_unprocessed_items_waits_for_a_batch(client: dynamoxy.Client) -> None:
    fault = testing.inject_fault(client, unprocessed=True)
    assert await client.model(User).get(User.user_id.eq("u1")) is None
    assert (fault.triggered, fault.pending) == (0, True), "a single read has nothing to leave unprocessed"
    await client.model(User).batch_get([User.key(User.user_id.eq("u1"))])
    assert (fault.triggered, fault.pending) == (1, False)


async def test_unprocessed_batch_items_are_sent_again(client: dynamoxy.Client) -> None:
    events = client.model(Event)
    testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=2)
    with testing.capture_events(client, "batch.*") as emitted:
        await events.batch_put([event(seq) for seq in range(40)])
    assert await events.count() == 40
    assert {entry.kind for entry in emitted} == {dynamoxy.EventKind.BATCH_UNPROCESSED}
    testing.inject_fault(client, operation="BatchGetItem", unprocessed=True, times=1)
    found = await events.batch_get([Event.key(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(40)])
    assert len(found) == 40


async def test_a_batch_read_of_a_large_partition_is_no_throttling() -> None:
    """DynamoDB returns at most 1 MB of a partition, and the rest of the keys unprocessed."""
    async with testing.memory_client(batch_max_rounds=1) as client:
        table = client.table("documents")
        await table.create(partition_key=("pk", "S"), sort_key=("sk", "N"))
        keys = [{"pk": "p", "sk": number} for number in range(20)]
        await table.batch_write(puts=[{**key, "data": "x" * 300_000} for key in keys])
        assert len(await table.batch_get(keys)) == 20
        assert len(await table.batch_get(keys, projection=["sk"])) == 20


async def test_batches_report_what_stays_unprocessed() -> None:
    async with testing.memory_client(batch_max_rounds=2) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=100)
        with (
            testing.capture_events(client, "batch.incomplete") as emitted,
            pytest.raises(dynamoxy.UnprocessedItemsError) as caught,
        ):
            await client.model(Event).batch_put([event(seq) for seq in range(3)])
        assert sorted(item["seq"] for _, item in caught.value.unprocessed) == [0, 1, 2]
        assert {kind for kind, _ in caught.value.unprocessed} == {"put"}
        assert caught.value.retryable
        assert len(emitted) == 1


class Reading(Model, table="fault-readings"):
    sensor: Attr[str] = partition_key()
    value: Attr[float] = dynamoxy.sort_key()


async def test_unprocessed_batch_writes_with_float_keys_leave_their_instances_as_they_were() -> None:
    async with testing.memory_client(batch_max_rounds=1) as client:
        await client.create_tables(Reading)
        readings = client.model(Reading)
        written = [Reading(sensor="s", value=value) for value in (0.1, 0.3, 2.5)]
        await readings.batch_put(written)
        # DynamoDB returns the keys of unprocessed requests as Decimal("0.1"): still these instances.
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=10)
        fresh = [Reading(sensor="t", value=value) for value in (0.1, 0.3)]
        with pytest.raises(dynamoxy.UnprocessedItemsError):
            await readings.batch_put(fresh)
        assert not any(reading.is_loaded for reading in fresh)
        with pytest.raises(dynamoxy.UnprocessedItemsError):
            await readings.batch_delete([*written, {"sensor": "s", "value": 0.1}])
        assert all(reading.is_loaded for reading in written)


async def test_a_batch_request_that_fails_after_its_attempts_is_sent_again(client: dynamoxy.Client) -> None:
    events = client.model(Event)
    # Every attempt (3) of the first chunk's request is throttled; the next round writes it.
    testing.inject_fault(client, operation="BatchWriteItem", error="throttling", times=3)
    with testing.capture_events(client, "batch.*") as emitted:
        await events.batch_put([event(seq) for seq in range(40)])
    assert await events.count() == 40
    assert [entry.kind for entry in emitted] == [dynamoxy.EventKind.BATCH_UNPROCESSED]
    testing.inject_fault(client, operation="BatchGetItem", error="internal", times=3)
    assert len(await events.batch_get([Event.key(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(40)])) == 40


async def test_batches_report_the_requests_that_failed_in_every_round() -> None:
    async with testing.memory_client(batch_max_rounds=2) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        testing.inject_fault(client, operation="BatchWriteItem", error="throttling", times=1000)
        with dynamoxy.collect() as collected, pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await events.batch_put([event(seq) for seq in range(3)])
        assert isinstance(caught.value.error, dynamoxy.ThrottlingError)
        assert caught.value.__cause__ is caught.value.error
        assert caught.value.retryable
        assert sorted(item["seq"] for _, item in caught.value.unprocessed) == [0, 1, 2]
        assert "ProvisionedThroughputExceededException" in str(caught.value)
        assert [record.error for record in collected.records] == ["UnprocessedItemsError"]
        testing.clear_faults(client)
        await events.batch_put([event(seq) for seq in range(3)])
        testing.inject_fault(client, operation="BatchGetItem", error="internal", times=1000)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await events.batch_get([Event.key(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(3)])
        assert isinstance(caught.value.error, dynamoxy.InternalServerError)
        assert [kind for kind, _ in caught.value.unprocessed] == ["get"] * 3


async def test_batches_send_nothing_again_after_a_timeout_without_retry_timeouts() -> None:
    async with testing.memory_client(retry=dynamoxy.RetryPolicy(retry_timeouts=False)) as client:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="BatchWriteItem", lose_response=True)
        with dynamoxy.collect() as collected, pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await client.model(Event).batch_put([event(seq) for seq in range(3)])
        assert isinstance(caught.value.error, dynamoxy.TransportError)
        assert caught.value.retryable
        assert len(caught.value.unprocessed) == 3
        assert collected.records[0].requests == 1, "the chunk is not sent again"


async def test_an_error_that_is_not_retried_stops_a_batch_and_reports_what_is_left() -> None:
    SAVED.clear()
    async with testing.memory_client() as client:
        await client.create_tables(Note)
        notes = [Note(note_id=f"n{index:02}") for index in range(60)]
        # The first chunk (25 writes) goes through, the second is refused, the third never sent.
        testing.inject_fault(client, operation="BatchWriteItem", latency=0.0)
        testing.inject_fault(client, operation="BatchWriteItem", error="access_denied")
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await client.model(Note).batch_put(notes)
        assert isinstance(caught.value.error, dynamoxy.AccessDeniedError)
        assert not caught.value.retryable
        assert len(caught.value.unprocessed) == 35
        assert [note.note_id for note in notes[:25]] == SAVED, "the written instances are finalized"
        assert [note.is_loaded for note in notes] == [True] * 25 + [False] * 35
        assert len(await client.table("notes").scan().all()) == 25


async def test_failed_operations_are_collected_and_counted(client: dynamoxy.Client) -> None:
    users = client.model(User)
    await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    with (
        dynamoxy.collect() as collected,
        testing.capture_events(client, "operation.failed") as failed,
        pytest.raises(dynamoxy.ItemAlreadyExistsError),
    ):
        await users.create(User(user_id="u1", email="b@example.com", name="Bob"))
    assert [record.error for record in collected.records] == ["TransactionCanceledException"]
    assert collected.errors == 1
    assert failed[0].fields["reasons"] == "ConditionalCheckFailed,None"


async def test_batch_writers_finalize_only_what_was_written() -> None:
    SAVED.clear()
    async with testing.memory_client(batch_max_rounds=1) as client:
        await client.create_tables(Note)
        notes = [Note(note_id=f"n{index}") for index in range(3)]
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=10)
        batch = client.batch_writer()
        for note in notes:
            await batch.put(note)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await batch.flush()
        assert len(caught.value.unprocessed) == 3
        assert SAVED == [], "no after_save hook for writes that were not made"
        assert [(note.is_loaded, note.version) for note in notes] == [(False, None)] * 3
        testing.clear_faults(client)
        await client.model(Note).batch_put(notes)
        assert SAVED == ["n0", "n1", "n2"]
        assert all(note.is_loaded for note in notes)


async def test_failed_flushes_keep_the_other_writes() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Note)
        batch = client.batch_writer(flush_size=3)
        a, c = Note(note_id="a"), Note(note_id="c")
        await batch.put(a)
        with pytest.raises(ValueError, match="refused by before_save"):
            await batch.put(Note(note_id="b", text="refused"))
        await batch.put(c)
        assert len(batch) == 2, "a and c are queued; b was refused"
        # The request fails in every round: its writes are reported, as unprocessed ones are.
        testing.inject_fault(client, operation="BatchWriteItem", error="internal", times=1000)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await batch.flush()
        assert isinstance(caught.value.error, dynamoxy.InternalServerError)
        assert caught.value.__cause__ is caught.value.error
        assert caught.value.retryable
        assert sorted(item["note_id"] for _, item in caught.value.unprocessed) == ["a", "c"]
        assert len(batch) == 0, "the exception reports the writes of the request that failed"
        assert (a.is_loaded, c.is_loaded) == (False, False)
        testing.clear_faults(client)
        await batch.put(a)
        await batch.put(c)
        await batch.flush()
        assert sorted(item["note_id"] for item in await client.table("notes").scan().all()) == ["a", "c"]
        assert batch.written == 2


async def test_blocks_that_raise_keep_their_writes_queued() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Note)
        # The block ends with the exception of a failed automatic flush: nothing more is written,
        # and the exception reports what that flush did not write.
        batch = client.batch_writer(flush_size=2)

        async def flushing_block() -> None:
            async with batch:
                await batch.put(Note(note_id="a"))
                await batch.put(Note(note_id="b"))  # flushes, and fails

        testing.inject_fault(client, operation="BatchWriteItem", error="access_denied")
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await flushing_block()
        assert isinstance(caught.value.error, dynamoxy.AccessDeniedError)
        assert not caught.value.retryable
        assert len(batch) == 0, "the exception reports what the flush did not write"
        other = client.batch_writer()

        async def raising_block() -> None:
            async with other:
                await other.put(Note(note_id="c"))
                raise RuntimeError("stop")

        with pytest.raises(RuntimeError, match="stop"):
            await raising_block()
        assert len(other) == 1
        assert await client.table("notes").scan().all() == [], "a block that raises writes nothing"
        for _, item in caught.value.unprocessed:  # queued again: no automatic flush after the block raised
            await batch.put_item("notes", item, key={"note_id": item["note_id"]})
        assert len(batch) == 2
        assert await client.table("notes").scan().all() == []
        await batch.flush()  # written on request
        await other.flush()
        assert sorted(item["note_id"] for item in await client.table("notes").scan().all()) == ["a", "b", "c"]
        assert (len(batch), len(other)) == (0, 0)


async def test_tables_created_by_an_attempt_whose_response_was_lost_are_created() -> None:
    async with testing.memory_client(
        retry=dynamoxy.RetryPolicy(
            max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0
        )
    ) as client:
        testing.inject_fault(client, operation="CreateTable", lose_response=True)
        assert await client.create_tables(User) == [client.table_name("users")]
        assert client.metrics().operations["CreateTable"].attempts == 2
        # Without a lost response, the table exists already.
        with pytest.raises(dynamoxy.ResourceInUseError):
            await client.create_tables(User)

        table = client.table("users")
        testing.inject_fault(client, operation="UpdateTimeToLive", lose_response=True)
        assert (await table.enable_time_to_live("expires")).enabled
        testing.inject_fault(client, operation="DeleteTable", lose_response=True)
        await table.delete_table()
        assert not await table.exists()


async def test_backups_are_not_created_twice_after_a_lost_response(client: dynamoxy.Client) -> None:
    table = client.table("users")
    testing.inject_fault(client, operation="CreateBackup", lose_response=True)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match="look for backup nightly"):
        await table.create_backup("nightly")
    assert [backup.name for backup in await table.backups()] == ["nightly"]
    assert client.metrics().operations["CreateBackup"].attempts == 1


async def test_a_lost_last_attempt_of_create_tables_is_settled() -> None:
    async with testing.memory_client(retry=dynamoxy.RetryPolicy(retry_timeouts=False)) as client:
        testing.inject_fault(client, operation="CreateTable", lose_response=True)
        assert await client.create_tables(User) == [client.table_name("users")]
        assert client.metrics().operations["CreateTable"].attempts == 1


@pytest.mark.parametrize("found", ["gone", "deleting", "refused"])
async def test_a_table_refused_deletion_is_described_before_it_is_tried_again(
    found: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with testing.memory_client() as client:
        table = client.table("doomed")
        await table.create(partition_key=("pk", "S"))
        deletes: list[str] = []

        async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "DeleteTable":
                deletes.append(request.operation)
            return await call_next(request)

        client.use(record)
        describe = dynamoxy.table.Table.describe

        async def described(self: dynamoxy.table.Table) -> dynamoxy.TableDescription:
            if found == "gone":  # deleted by someone else meanwhile
                raise dynamoxy.ResourceNotFoundError("Requested resource not found")
            description = await describe(self)
            return dataclasses.replace(description, status="DELETING") if found == "deleting" else description

        monkeypatch.setattr(dynamoxy.table.Table, "describe", described)
        refusals = 5 if found == "refused" else 1
        testing.inject_fault(client, operation="DeleteTable", error="ResourceInUseException", times=refusals)
        if found == "refused":  # active after each wait, and still refused: it gives up after five
            with pytest.raises(dynamoxy.ResourceInUseError):
                await table.delete_table(wait=False)
            assert len(deletes) == 5
            monkeypatch.setattr(dynamoxy.table.Table, "describe", describe)
            assert await table.exists()
        else:  # nothing more to do: no second DeleteTable
            await table.delete_table(wait=False)
            assert deletes == ["DeleteTable"]


async def test_a_spent_retry_budget_stops_retries_across_calls() -> None:
    # 20 tokens pay for four retries after throttling: the first call spends them, the second
    # fails at its first attempt, and successes give tokens back.
    policy = dynamoxy.RetryPolicy(
        max_attempts=10, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0, budget=20
    )
    async with testing.memory_client(retry=policy) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        testing.inject_fault(client, operation="PutItem", error="throttling", times=100)
        with testing.capture_events(client, "request.gave_up") as gave_up, dynamoxy.collect() as collected:
            for seq in (1, 2):
                with pytest.raises(dynamoxy.ThrottlingError):
                    await events.put(event(seq))
        assert [record.attempts for record in collected.records] == [5, 1]
        assert [entry.fields["reason"] for entry in gave_up] == ["retry_budget", "retry_budget"]
        testing.clear_faults(client)
        for seq in range(5):
            await events.put(event(seq))
        testing.inject_fault(client, operation="PutItem", error="throttling", times=100)
        with dynamoxy.collect() as collected, pytest.raises(dynamoxy.ThrottlingError):
            await events.put(event(9))
        assert [record.attempts for record in collected.records] == [2]
        testing.clear_faults(client)


async def test_conflicts_on_a_hot_item_leave_the_retry_budget_to_other_calls() -> None:
    # Two popular items' conflicts emptied the budget of the whole client (#411). A budget of one
    # retry is enough here: the conflicts, of transactions and of single writes, take none of it.
    policy = dynamoxy.RetryPolicy(base_delay=0, max_delay=0, budget=14)
    async with testing.memory_client(retry=policy) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        testing.inject_fault(client, operation="TransactWriteItems", error="conflict", times=None)
        testing.inject_fault(client, operation="UpdateItem", error="conflict", times=None)

        async def book(seq: int) -> None:
            async with client.transaction() as tx:
                tx.put(event(seq))

        async def rename(seq: int) -> None:
            await events.update((Event.stream.eq("s"), Event.seq.eq(seq)), Event.payload.set({"seq": seq}))

        with testing.capture_events(client, "request.gave_up") as gave_up:
            results = await asyncio.gather(
                *(book(seq) for seq in range(50)), *(rename(seq) for seq in range(50)), return_exceptions=True
            )
        assert {type(result) for result in results} == {
            dynamoxy.TransactionCanceledError,
            dynamoxy.TransactionConflictError,
        }
        assert {(entry.fields["reason"], entry.fields["attempts"]) for entry in gave_up} == {("max_attempts", "4")}

        testing.inject_fault(client, operation="PutItem", error="internal")
        with dynamoxy.collect() as collected:
            await events.put(event(1))
        assert [record.attempts for record in collected.records] == [2]


async def test_conflicts_answered_over_http_take_nothing_from_the_retry_budget() -> None:
    # The AWS adapter's side of the test above. MiniStack runs one request at a time and never
    # answers with a conflict, so a server of the test's own does, in DynamoDB's words.
    canceled = {
        "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
        "Message": "Transaction cancelled, please refer cancellation reasons [TransactionConflict]",
        "CancellationReasons": [
            {"Code": "TransactionConflict", "Message": "Transaction is ongoing for the item"},
        ],
    }
    internal = {"__type": "com.amazonaws.dynamodb.v20120810#InternalServerError", "message": "internal"}
    puts = 0

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal puts
        head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
        length = next(line for line in head.split("\r\n") if line.startswith("content-length:"))
        await reader.readexactly(int(length.partition(":")[2]))
        if "transactwriteitems" in head:
            status, body = "400 Bad Request", canceled
        else:
            puts += 1
            status, body = ("500 Internal Server Error", internal) if puts == 1 else ("200 OK", {})
        data = json.dumps(body).encode()
        fields = f"content-type: application/x-amz-json-1.0\r\ncontent-length: {len(data)}\r\nconnection: close"
        writer.write(f"HTTP/1.1 {status}\r\n{fields}\r\n\r\n".encode() + data)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    async with (
        server,
        dynamoxy.Client(
            endpoint_url=f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}",
            region="us-east-1",
            credentials=dynamoxy.Credentials("test", "test"),
            retry=dynamoxy.RetryPolicy(base_delay=0, max_delay=0, budget=14),
        ) as client,
    ):

        async def book(seq: int) -> None:
            async with client.transaction() as tx:
                tx.put(event(seq))

        with dynamoxy.collect() as collected:
            results = await asyncio.gather(*(book(seq) for seq in range(10)), return_exceptions=True)
        assert {type(result) for result in results} == {dynamoxy.TransactionCanceledError}
        assert [record.attempts for record in collected.records] == [4] * 10
        with dynamoxy.collect() as collected:
            await client.model(Event).put(event(1))
        assert [record.attempts for record in collected.records] == [2], "the budget still pays for a 500"


def test_retry_policies_take_throttle_delays_and_a_budget() -> None:
    policy = dynamoxy.RetryPolicy()
    assert (policy.throttle_base_delay, policy.throttle_max_delay, policy.budget) == (1.0, 20.0, 500)
    core = dynamoxy.RetryPolicy(throttle_base_delay=0.5, throttle_max_delay=30, budget=None).to_core()
    assert (core["throttle_base_delay"], core["throttle_max_delay"], core["budget"]) == (0.5, 30.0, None)
    with pytest.raises(ValueError, match="throttle_max_delay"):
        dynamoxy.RetryPolicy(throttle_base_delay=2, throttle_max_delay=1)
    with pytest.raises(ValueError, match=r"budget must be at least 14 \(the tokens of one retry"):
        dynamoxy.RetryPolicy(budget=13)
    with pytest.raises(TypeError, match="budget must be an int"):
        dynamoxy.RetryPolicy(budget=1.5)  # type: ignore[arg-type]


async def test_max_connections_bounds_the_requests_in_flight() -> None:
    async with testing.memory_client(max_connections=2) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        testing.inject_fault(client, operation="GetItem", latency=0.2, times=5)
        started = asyncio.get_running_loop().time()
        with testing.capture_events(client, "request.queued") as queued:
            found = await asyncio.gather(*(events.get(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(5)))
        # Two at a time: three rounds of 0.2 s, and the three calls that waited say so.
        assert found == [None] * 5
        assert asyncio.get_running_loop().time() - started >= 0.5  # 0.6 nominal; Windows' clock ticks every ~15.6 ms
        assert len(queued) == 3
        assert all(int(entry.fields["wait_ms"]) >= 100 for entry in queued)


@pytest.mark.parametrize("first", ["put", "delete"])
async def test_a_flush_of_a_key_waits_for_an_earlier_one_resending_it(first: str) -> None:
    # Two tasks share a writer: the first flush's items come back unprocessed and are resent
    # after a backoff, while the second task flushes a newer write of the same key.
    async with testing.memory_client() as client:
        await client.create_tables(Event)
        events = client.model(Event)
        await events.put(Event(stream="s", seq=1, kind="stored"))
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=1)
        writer = client.batch_writer(flush_size=2)

        async def older() -> None:
            if first == "put":
                await writer.put(Event(stream="s", seq=1, kind="old"))
            else:
                await writer.delete(Event(stream="s", seq=1, kind="stored"))
            await writer.put(Event(stream="s", seq=2, kind="x"))  # flushes

        async def newer() -> None:
            await asyncio.sleep(0)  # once the older flush was sent
            await writer.put(Event(stream="s", seq=1, kind="new"))
            await writer.put(Event(stream="s", seq=3, kind="y"))  # flushes

        async with writer:
            await asyncio.gather(older(), newer())
        stored = await events.get(Event.stream.eq("s"), Event.seq.eq(1), consistent=True)
        assert stored is not None
        assert stored.kind == "new", "the last write queued wins"


async def test_an_injected_conflict_cancels_a_transaction() -> None:
    # DynamoDB answers a conflicting item write with TransactionConflictException, and a transaction
    # with TransactionCanceledException, whose reasons say which operation met the conflict.
    async with testing.memory_client(tables=(Event, User)) as client:
        testing.inject_fault(client, operation="TransactWriteItems", error="conflict", times=2)
        async with client.transaction() as tx:  # retried, as conflicts are
            tx.create(event(1))
        testing.inject_fault(client, table=User, error="conflict", times=4)
        tx = client.transaction()
        tx.create(event(2))
        tx.create(User(user_id="u1", email="a@example.com", name="Ada"))
        with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
            await tx.commit()
        assert caught.value.retryable
        assert not caught.value.errors
        reasons = caught.value.cancellation_reasons
        assert [(reason.step, reason.code) for reason in reasons if reason.failed] == [(1, "TransactionConflict")]
        assert await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(2)) is None

        testing.inject_fault(client, operation="TransactGetItems", error="conflict", times=4)
        with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
            await client.transact_get(dynamoxy.Get(Event, Event.stream.eq("s"), Event.seq.eq(1)))
        assert [reason.code for reason in caught.value.cancellation_reasons] == ["TransactionConflict"]

        testing.inject_fault(client, operation="ExecuteTransaction", error="conflict", times=4)
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await client.execute_transaction([('DELETE FROM "events" WHERE stream = ? AND seq = ?', ["s", 1])])


UNAVAILABLE = "ContinuousBackupsUnavailableException"


async def test_recovery_and_backups_wait_until_a_new_table_has_them(
    client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # DynamoDB refuses both for a while after a table was created (measured in eu-north-1 on 2026-12-24, restore).
    monkeypatch.setattr("dynamoxy.table._BACKUPS_DELAY", 0.001)
    table = client.table("events")
    for operation, call in (
        ("UpdateContinuousBackups", table.enable_point_in_time_recovery),
        ("CreateBackup", lambda: table.create_backup("first")),
    ):
        fault = testing.inject_fault(client, operation=operation, error=UNAVAILABLE, times=3)
        await call()
        assert fault.triggered == 3
    assert (await table.continuous_backups()).point_in_time_recovery
    assert len(await table.backups()) == 1


async def test_recovery_is_not_waited_for_without_end(client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("dynamoxy.table._BACKUPS_DELAY", 0.02)
    table = client.table("events")
    fault = testing.inject_fault(client, operation="UpdateContinuousBackups", error=UNAVAILABLE, times=None)
    # DynamoDB's refusal, which says to try later, rather than that a last call was not sent in time.
    with dynamoxy.deadline(0.5), pytest.raises(dynamoxy.BackupError) as caught:
        await table.enable_point_in_time_recovery()
    assert caught.value.code == UNAVAILABLE
    assert fault.triggered > 1
    before = fault.triggered

    async def oversleep(delay: float) -> None:
        time.sleep(0.12)  # noqa: ASYNC251 - as a loaded machine, or a coarse timer, may

    with monkeypatch.context() as patched:
        patched.setattr("dynamoxy.table.asyncio.sleep", oversleep)
        with dynamoxy.deadline(0.1), pytest.raises(dynamoxy.BackupError):
            await table.enable_point_in_time_recovery()
    assert fault.triggered == before + 1
    monkeypatch.setattr("dynamoxy.table._BACKUPS_TIMEOUT", 0.0)
    before = fault.triggered
    with pytest.raises(dynamoxy.BackupError):
        await table.enable_point_in_time_recovery()
    assert fault.triggered == before + 1
    fault.cancel()
    # Another refusal is not waited for.
    fault = testing.inject_fault(client, operation="CreateBackup", error="TableNotFoundException", times=None)
    with pytest.raises(dynamoxy.BackupError):
        await table.create_backup("second")
    assert fault.triggered == 1
