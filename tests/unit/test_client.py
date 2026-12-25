"""Client options, middleware, events, metrics, collection and closing (in-memory backend)."""

from __future__ import annotations

import asyncio
import gc
import inspect
import logging
import sys
import traceback
import typing
import warnings
from collections.abc import Awaitable
from datetime import UTC, datetime, timedelta
from typing import Any, assert_type

import pytest
from opentelemetry.sdk.trace import TracerProvider

import dynamoxy
from dynamoxy import _core, _utils, testing
from dynamoxy._utils import deprecated_backport
from tests.models import Customer, Event, LineItem, Order, User


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"endpoint_url": "localhost:8000"}, "must start with http"),
        ({"endpoint_url": "http://"}, "'http://' cannot be used: "),
        ({"endpoint_url": "http://exa mple:80"}, "cannot be used: invalid uri character"),
        ({"endpoint_url": "http://é.invalid"}, "xn-- form"),
        ({"endpoint_url": "http://localhost:99999"}, "is no port"),
        ({"endpoint_url": "https://user:secret@dynamodb.example.com"}, "must not hold credentials"),
        ({"endpoint_url": "user:secret@localhost:8000"}, "must not hold credentials"),
        ({"consumed_capacity": "ALL"}, "consumed_capacity"),
        ({"batch_concurrency": 0}, "batch_concurrency"),
        ({"batch_max_rounds": 0}, "batch_max_rounds"),
        ({"event_buffer": 0}, "event_buffer"),
        ({"hook_tasks": 0}, "hook_tasks"),
        ({"timeout": -1}, "timeout"),
        ({"store": dynamoxy.MemoryStore(), "endpoint_url": "http://localhost:8000"}, "not both"),
    ],
)
def test_invalid_options_fail_early(options: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        dynamoxy.Client(**options)


async def test_a_configured_endpoint_that_no_request_can_reach_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://exa mple:80")
    client = dynamoxy.Client(region="us-east-1", credentials=dynamoxy.Credentials("key", "secret"))
    with pytest.raises(dynamoxy.ConfigurationError, match=r"AWS_ENDPOINT_URL.* cannot be used: invalid uri character"):
        await client.table("users").put({"pk": "a"})
    await client.close()
    monkeypatch.setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true")
    async with dynamoxy.Client(region="us-east-1", credentials=dynamoxy.Credentials("key", "secret")):
        pass  # the variable is not used


def test_memory_client_options_are_the_clients() -> None:
    # testing.ClientOptions types memory_client(**options): every Client option but store, typed alike.
    parameters = inspect.signature(dynamoxy.Client.__init__).parameters
    expected = {name: parameter.annotation for name, parameter in parameters.items() if name not in ("self", "store")}
    # Strings, or ForwardRefs of them in a TypedDict on Python 3.14+.
    options = {
        name: getattr(value, "__forward_arg__", value) for name, value in testing.ClientOptions.__annotations__.items()
    }
    assert options == expected
    # Closed (PEP 728) for type checkers; at runtime the same TypedDict on every Python version.
    assert typing.is_typeddict(testing.ClientOptions)
    assert testing.ClientOptions.__optional_keys__ == frozenset(expected)
    assert testing.ClientOptions.__module__ == "dynamoxy.testing"
    assert testing.ClientOptions.__doc__ is not None
    assert "closed" in testing.ClientOptions.__doc__


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"max_attempts": 0}, "max_attempts"),
        ({"base_delay": -1}, "base_delay"),
        ({"base_delay": 2, "max_delay": 1}, "max_delay"),
        ({"total_timeout": 0}, "total_timeout must be a positive number of seconds"),
        ({"total_timeout": -1}, "total_timeout must be a positive number of seconds"),
        ({"total_timeout": float("nan")}, "total_timeout must be a number of seconds"),
    ],
)
def test_invalid_retry_policies(options: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        dynamoxy.RetryPolicy(**options)


@pytest.mark.parametrize(
    "options",
    [
        {"batch_concurrency": 2.5},
        {"batch_concurrency": True},
        {"batch_max_rounds": 2.0},
        {"event_buffer": "10"},
        {"retry": "fast"},
        {"table_prefix": None},
    ],
)
def test_counts_and_policies_of_the_wrong_type_fail_early(options: dict[str, Any]) -> None:
    name = next(iter(options))
    with pytest.raises(TypeError, match=rf"^{name} must be an? "):
        dynamoxy.Client(**options)


def test_retry_policies_validate_counts_and_convert_durations() -> None:
    with pytest.raises(TypeError, match=r"^max_attempts must be an int, got float 2\.5$"):
        dynamoxy.RetryPolicy(max_attempts=2.5)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=r"^max_attempts must be at least 1 \(1 disables retries\), got 0$"):
        dynamoxy.RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match=r"^max_attempts must be at most 4294967295"):
        dynamoxy.RetryPolicy(max_attempts=2**32)
    policy = dynamoxy.RetryPolicy(base_delay=timedelta(milliseconds=10), max_delay=timedelta(seconds=2))
    assert (policy.base_delay, policy.max_delay) == (0.01, 2.0)
    assert policy.to_core()["base_delay"] == 0.01
    assert dynamoxy.RetryPolicy(base_delay=timedelta(milliseconds=10)).max_delay == 5.0
    assert dynamoxy.RetryPolicy().to_core()["total_timeout"] is None
    policy = dynamoxy.RetryPolicy(total_timeout=timedelta(seconds=2))
    assert (policy.total_timeout, policy.to_core()["total_timeout"]) == (2.0, 2.0)
    with pytest.raises(ValueError, match="max_delay"):
        dynamoxy.RetryPolicy(base_delay=timedelta(seconds=10), max_delay=timedelta(seconds=1))


def test_connection_options_reach_the_core() -> None:
    core = dynamoxy.Client(region="eu-west-1").to_core()
    assert (core["max_connections"], core["connection_idle_timeout"]) == (128, 30.0)
    core = dynamoxy.Client(
        region="eu-west-1", max_connections=None, connection_idle_timeout=timedelta(minutes=1)
    ).to_core()
    assert (core["max_connections"], core["connection_idle_timeout"]) == (None, 60.0)
    with pytest.raises(ValueError, match=r"max_connections must be at least 1 \(None removes the limit\)"):
        dynamoxy.Client(max_connections=0)
    with pytest.raises(TypeError, match="max_connections must be an int"):
        dynamoxy.Client(max_connections=1.5)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="connection_idle_timeout must be a positive"):
        dynamoxy.Client(connection_idle_timeout=0)


async def test_huge_durations_mean_no_limit() -> None:
    # Durations past what the core's clock can add (about 1.8e19 seconds) panicked in the core.
    retry = dynamoxy.RetryPolicy(max_attempts=2, base_delay=1e300, max_delay=1e300)
    client = testing.memory_client(timeout=1e20, connect_timeout=1e300, retry=retry)
    async with client:
        await client.create_tables(Event)
        table = client.table("events")
        assert (await table.wait_until_active(timeout=1e19)).name == client.table_name("events")
        assert await table.get({"stream": "s", "seq": 1}) is None
        await table.wait_until_active(timeout=timedelta(seconds=5))
        with pytest.raises(ValueError, match="timeout must be a non-negative number of seconds"):
            await table.wait_until_active(timeout=-1)


def test_core_configuration_and_secrets() -> None:
    credentials = dynamoxy.Credentials("AKIDEXAMPLE", "very-secret", "token-secret")
    client = dynamoxy.Client(
        region="eu-west-1",
        endpoint_url="http://localhost:8000",
        credentials=credentials,
        timeout=timedelta(seconds=2),
        retry=dynamoxy.RetryPolicy.none(),
        table_prefix="dev-",
        table_names={"users": "legacy_users"},
    )
    core = client.to_core()
    assert core["region"] == "eu-west-1"
    assert core["timeout"] == 2.0
    assert core["retry"]["max_attempts"] == 1
    assert "very-secret" not in repr(credentials)
    assert "token-secret" not in repr(credentials)
    assert "very-secret" not in repr(client)
    assert client.table_name("events") == "dev-events"
    assert client.table_name("users") == "legacy_users"
    assert client.backend == "aws"
    assert testing.memory_client().backend == "memory"


def test_model_gives_the_operations_of_a_model_without_io() -> None:
    client = dynamoxy.Client(region="eu-west-1", table_prefix="dev-", table_names={"users": "legacy_users"})
    with dynamoxy.collect() as collected:
        users = client.model(User)
        events = client.model(Event)
    assert_type(users, dynamoxy.Repository[User])
    assert type(users) is dynamoxy.Repository
    assert (users.client, users.model_class, users.table_name) == (client, User, "legacy_users")
    assert (events.model_class, events.table_name) == (Event, "dev-events")
    assert repr(events) == "<Repository Event @ dev-events>"
    assert collected.calls == 0
    assert not client.closed
    assert client.model(User) is users, "built once per model, then looked up"
    with pytest.raises(TypeError, match=r"LineItem is not stored in a table; declare table='\.\.\.' on the class"):
        client.model(LineItem)
    with pytest.raises(TypeError, match="is not a dynamoxy model"):
        client.model(int)
    with pytest.raises(TypeError, match=r"takes a model class, such as client\.model\(User\), got an instance of User"):
        client.model(User(user_id="u1", email="ada@example.com", name="Ada"))  # type: ignore[arg-type]


async def test_closed_clients_let_go_of_their_repositories() -> None:
    client = testing.memory_client()
    users = client.model(User)
    await client.close()
    assert client.model(User) is not users
    assert client.model(User) is not client.model(User), "nothing is kept once closed"
    with pytest.raises(dynamoxy.ShutdownError):
        await client.model(User).get(User.user_id.eq("u1"))


def test_deprecated_backport_matches_python_3_13() -> None:
    # Python 3.12 has no warnings.deprecated; the backport behaves like it for functions.
    @deprecated_backport("old() is deprecated: use new()")
    def old(value: int, *, twice: bool = False) -> int:
        """Doubles a number."""
        return value * 2 if twice else value

    with pytest.warns(DeprecationWarning, match=r"^old\(\) is deprecated: use new\(\)$") as caught:
        assert old(21, twice=True) == 42
    assert caught[0].filename == __file__, "the warning points at the caller"
    assert (old.__name__, old.__doc__) == ("old", "Doubles a number.")
    assert getattr(old, "__deprecated__", None) == "old() is deprecated: use new()"
    # Python 3.13 and later use their own.
    assert _utils.deprecated is getattr(warnings, "deprecated", deprecated_backport)


async def test_middleware_wraps_calls_in_order() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Event)
        seen: list[str] = []

        async def outer(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append(f"outer:{request.operation}")
            request.context["tag"] = "x"
            response = await call_next(request)
            seen.append(f"outer:done:{response.stats.attempts}")
            return response

        async def inner(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append(f"inner:{request.context.get('tag')}:{request.model.__name__ if request.model else None}")
            if request.operation == "PutItem":
                request.params["item"]["kind"] = "rewritten"
            return await call_next(request)

        remove_outer = client.use(outer)
        client.use(inner)
        await client.model(Event).put(Event(stream="s", seq=1, kind="k"))
        assert seen == ["outer:PutItem", "inner:x:Event", "outer:done:1"]
        assert (await client.model(Event).get_or_raise(Event.stream.eq("s"), Event.seq.eq(1))).kind == "rewritten"
        remove_outer()
        remove_outer()  # removing twice is harmless
        seen.clear()
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert seen == ["inner:None:Event"]


async def test_middleware_removed_during_a_call_still_lets_the_others_run() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Event)
        seen: list[str] = []
        removes: list[Any] = []

        async def once(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append("once")
            removes[0]()
            return await call_next(request)

        async def guard(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append("guard")
            return await call_next(request)

        removes.append(client.use(once))
        client.use(guard)
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert seen == ["once", "guard"], "the chain the call started with"
        seen.clear()
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert seen == ["guard"]


async def test_middleware_added_during_a_call_applies_to_later_calls() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Event)
        seen: list[str] = []

        async def late(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append("late")
            return await call_next(request)

        async def adder(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            seen.append("adder")
            if len(seen) == 1:
                client.use(late)
            return await call_next(request)

        client.use(adder)
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert seen == ["adder"]
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        assert seen == ["adder", "adder", "late"]


async def test_every_event_of_a_call_reaches_hooks_before_it_returns() -> None:
    # Without `async with`, no task delivers events while calls run: only the call itself does.
    retry = dynamoxy.RetryPolicy(
        max_attempts=700, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0, budget=None
    )
    client = testing.memory_client(retry=retry, event_buffer=4096)
    try:
        await client.create_tables(Event)
        testing.inject_fault(client, operation="PutItem", error="throttling", times=600)
        with testing.capture_events(client, "request.*") as events:
            await client.model(Event).put(Event(stream="s", seq=1, kind="k"))
            kinds = [event.kind for event in events]
        assert kinds.count(dynamoxy.EventKind.REQUEST_RETRY) == 600
        assert kinds.count(dynamoxy.EventKind.REQUEST_THROTTLED) == 600
    finally:
        await client.close()


async def test_middleware_can_short_circuit() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Event)

        async def deny(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation == "DeleteItem":
                raise PermissionError("deletes are disabled")
            return await call_next(request)

        client.use(deny)
        with pytest.raises(PermissionError):
            await client.model(Event).delete(Event.key(Event.stream.eq("s"), Event.seq.eq(1)))


async def test_event_hooks() -> None:
    async with testing.memory_client() as client:
        received: list[dynamoxy.Event] = []

        @client.on("table.*")
        def on_table(event: dynamoxy.Event) -> None:
            received.append(event)

        async def slow_hook(event: dynamoxy.Event) -> None:
            await asyncio.sleep(0)
            received.append(event)

        unsubscribe = client.on(dynamoxy.EventKind.OPERATION_SUCCEEDED, slow_hook)
        await client.create_tables(Event)
        await client.events.drain()
        kinds = [event.kind for event in received]
        assert dynamoxy.EventKind.TABLE_CREATED in kinds
        assert dynamoxy.EventKind.OPERATION_SUCCEEDED in kinds
        created = next(event for event in received if event.kind is dynamoxy.EventKind.TABLE_CREATED)
        assert created.category == "table"
        assert created.fields["table"] == "events"
        unsubscribe()
        received.clear()
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        await client.events.drain()
        assert received == []
        with pytest.raises(ValueError, match="matches no event kind"):
            client.on("tabel.*", on_table)


async def test_failing_hooks_never_break_operations(caplog: pytest.LogCaptureFixture) -> None:
    async with testing.memory_client() as client:
        failures: list[dynamoxy.Event] = []

        def broken(event: dynamoxy.Event) -> None:
            raise RuntimeError("boom")

        client.on("operation.succeeded", broken)
        client.on("hook.failed", failures.append)
        with caplog.at_level(logging.ERROR, logger="dynamoxy"):
            await client.create_tables(Event)
        assert failures
        assert failures[0].fields["error"] == "RuntimeError"
        assert "boom" in caplog.text


async def test_logging_configuration(caplog: pytest.LogCaptureFixture) -> None:
    config = dynamoxy.LoggingConfig(levels={"table.created": "warning"}, disabled=("client.*",), include_fields=False)
    async with testing.memory_client(logging=config) as client:
        with caplog.at_level(logging.DEBUG, logger="dynamoxy"):
            await client.create_tables(Event)
    records = {record.getMessage(): record for record in caplog.records}
    created = next(record for message, record in records.items() if "created" in message and "table" in record.name)
    assert created.levelno == logging.WARNING
    assert "table=" not in created.getMessage()
    assert not any(record.name == "dynamoxy.client" for record in caplog.records)
    assert isinstance(created.__dict__["dynamoxy"], dynamoxy.Event)


@pytest.mark.parametrize(
    ("levels", "expected"),
    [
        ({"request.*": "debug", "request.gave_up": "error"}, "error"),
        ({"request.gave_up": "error", "request.*": "debug"}, "error"),
        ({"*": "debug", "request.*": "info"}, "info"),
        ({"request.*": "info", "*": "debug"}, "info"),
        ({"request.gave_*": "error", "request.*": "debug", "*": "info"}, "error"),
        ({"*.gave_up": "debug", "request.*": "info"}, "debug"),  # as long: the first
        ({"operation.*": "debug"}, "warning"),
    ],
)
def test_logging_levels_prefer_exact_kinds_then_longer_globs(levels: dict[str, str], expected: str) -> None:
    config = dynamoxy.LoggingConfig(levels=levels)
    assert config.level_for(dynamoxy.EventKind.REQUEST_GAVE_UP, "warning") == expected


async def test_metrics_and_collection() -> None:
    client = testing.memory_client()
    assert client.metrics().operations == {}, "nothing before connecting"
    async with client:
        await client.create_tables(User, Event)
        events = client.model(Event)
        with dynamoxy.collect() as outer:
            await events.put(Event(stream="s", seq=1, kind="k"))
            with dynamoxy.collect() as inner:
                await events.get(Event.stream.eq("s"), Event.seq.eq(1))
                await events.query(Event.stream.eq("s")).all()
        assert outer.by_operation() == {"PutItem": 1, "GetItem": 1, "Query": 1}
        assert inner.calls == 2
        assert outer.write_capacity_units == 3, "the table and its two indexes"
        assert outer.read_capacity_units == 1, "two eventually consistent reads"
        summary = outer.summary()
        assert summary["calls"] == 3
        assert summary["errors"] == 0
        assert summary["retries"] == 0
        assert {record.model for record in outer.records} == {"Event"}
        snapshot = client.metrics()
        assert snapshot.operations["PutItem"].calls == 1
        assert snapshot.in_flight == 0
        assert snapshot.latency_buckets_ms[-1] is None
        client.reset_metrics()
        assert "PutItem" not in client.metrics().operations


async def test_partiql_writes_count_as_writes() -> None:
    async with testing.memory_client(consumed_capacity="TOTAL") as client:
        await client.create_tables(Event)
        with dynamoxy.collect() as collected:
            for seq in range(3):
                await client.execute("INSERT INTO events VALUE {'stream': 's', 'seq': ?, 'kind': 'k'}", seq)
            await client.batch_execute([("INSERT INTO events VALUE {'stream': 't', 'seq': 1, 'kind': 'k'}", [])])
            await client.execute_transaction([("UPDATE events SET kind = 'x' WHERE stream = 's' AND seq = 0", [])])
            await client.execute("SELECT * FROM events WHERE stream = 's'")
        operations = client.metrics().operations
        units = {
            name: (metrics.read_capacity_units, metrics.write_capacity_units) for name, metrics in operations.items()
        }
        assert units["ExecuteStatement"][1] == collected.records[0].write_capacity_units * 3
        assert units["ExecuteStatement"][0] == collected.records[-1].read_capacity_units > 0, "the SELECT"
        assert units["BatchExecuteStatement"][0] == 0 < units["BatchExecuteStatement"][1]
        assert units["ExecuteTransaction"][0] == 0 < units["ExecuteTransaction"][1]
        assert [record.read_capacity_units == 0 < record.write_capacity_units for record in collected.records] == [
            True,
            True,
            True,
            True,
            True,
            False,
        ]


async def test_retries_count_the_attempts_beyond_the_first_of_each_request() -> None:
    retry = dynamoxy.RetryPolicy(max_attempts=5, base_delay=0, max_delay=0, throttle_base_delay=0, throttle_max_delay=0)
    async with testing.memory_client(retry=retry, batch_max_rounds=1) as client:
        await client.create_tables(Event)
        events = client.model(Event)
        with dynamoxy.collect() as batch:
            await events.batch_put([Event(stream="s", seq=seq, kind="k") for seq in range(60)])
        assert (batch.summary()["retries"], batch.summary()["requests"]) == (0, 3), "three chunks, none retried"
        testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
        with dynamoxy.collect() as single:
            await events.put(Event(stream="s", seq=100, kind="k"))
        (record,) = single.records
        assert (record.attempts, record.requests, single.retries) == (3, 1, 2)
        testing.inject_fault(client, operation="GetItem", error="throttling", times=10)
        with dynamoxy.collect() as failed, pytest.raises(dynamoxy.ThrottlingError) as caught:
            await events.get(Event.stream.eq("s"), Event.seq.eq(1))
        (record,) = failed.records
        assert (record.attempts, record.throttles, record.requests, failed.retries) == (5, 5, 1, 4)
        assert (caught.value.attempts, caught.value.throttles, caught.value.requests) == (5, 5, 1)


async def test_batches_that_leave_items_unprocessed_are_recorded_as_failures() -> None:
    async with testing.memory_client(batch_max_rounds=2) as client:
        await client.create_tables(Event)
        failures: list[dynamoxy.Event] = []
        client.on("operation.failed", failures.append)
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=100)
        with dynamoxy.collect() as collected, pytest.raises(dynamoxy.UnprocessedItemsError):
            await client.model(Event).batch_put([Event(stream="s", seq=seq, kind="k") for seq in range(3)])
        (record,) = collected.records
        assert (record.error, record.items, record.requests, collected.errors) == ("UnprocessedItemsError", 0, 2, 1)
        assert [event.fields["operation"] for event in failures] == ["BatchWriteItem"]
        testing.clear_faults(client)
        testing.inject_fault(client, operation="BatchGetItem", unprocessed=True, times=100)
        with dynamoxy.collect() as reads, pytest.raises(dynamoxy.UnprocessedItemsError):
            await client.model(Event).batch_get([(Event.stream.eq("s"), Event.seq.eq(1))])
        assert [record.error for record in reads.records] == ["UnprocessedItemsError"]


async def test_collectors_follow_tasks() -> None:
    async with testing.memory_client() as client:
        await client.create_tables(Event)
        events = client.model(Event)
        with dynamoxy.collect() as collected:
            await asyncio.gather(*(events.get(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(5)))
        assert collected.calls == 5


async def test_closed_clients_refuse_calls() -> None:
    client = testing.memory_client()
    await client.create_tables(Event)
    closed: list[dynamoxy.Event] = []
    client.on("client.closed", closed.append)
    await client.close()
    await client.close()
    assert client.closed
    assert len(closed) == 1
    with pytest.raises(dynamoxy.ShutdownError, match="closed"):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))


@pytest.mark.parametrize("pattern", ["operation.failed", "operation.*", "*"])
async def test_a_hook_is_not_called_for_its_own_calls(pattern: str) -> None:
    """An audit hook whose own write fails was called for that failure too, without end, and close() waited for it."""
    client = testing.memory_client(telemetry=None, retry=dynamoxy.RetryPolicy.none())
    audited: list[str] = []
    seen: list[str] = []

    async def write(event: dynamoxy.Event) -> None:
        await client.table("audit").put({"id": event.kind.value})  # that table does not exist

    async def audit(event: dynamoxy.Event) -> None:
        audited.append(f"{event.kind.value} {event.fields.get('table')}")
        if len(audited) < 50:  # (fails rather than hangs)
            await asyncio.create_task(write(event))

    client.on(pattern, audit)
    client.on("operation.failed", lambda event: seen.append(event.fields["table"]))
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        await client.table("users").get({"id": "1"})
    async with asyncio.timeout(10):
        await client.close()
    assert [entry for entry in audited if entry.startswith("operation.")] == ["operation.failed users"]
    assert seen.count("users") == 1
    assert "audit" in seen, "the other hooks are told of the audit's failure"


async def test_hooks_that_call_dynamodb_do_not_call_each_other_without_end() -> None:
    client = testing.memory_client(telemetry=None, retry=dynamoxy.RetryPolicy.none())
    calls: list[str] = []

    def hook(name: str) -> dynamoxy.EventHook:
        async def call(event: dynamoxy.Event) -> None:
            calls.append(name)
            if len(calls) < 50:
                await client.table(name).get({"id": "1"})

        return call

    client.on("operation.failed", hook("first"))
    client.on("operation.failed", hook("second"))
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        await client.table("users").get({"id": "1"})
    async with asyncio.timeout(10):
        await client.close()
    assert sorted(calls) == ["first", "first", "second", "second"], "each for the call, and for the other's"


@pytest.mark.parametrize("sync", [True, False])
async def test_hooks_of_failed_hooks_do_not_run_without_end(sync: bool) -> None:
    client = testing.memory_client(telemetry=None, retry=dynamoxy.RetryPolicy.none())
    audited: list[str] = []

    def broken(event: dynamoxy.Event) -> None:
        raise ValueError("broken")

    async def broken_later(event: dynamoxy.Event) -> None:
        raise ValueError("broken")

    async def audit(event: dynamoxy.Event) -> None:
        audited.append(event.kind.value)
        if len(audited) < 50:  # (fails rather than hangs)
            await client.table("audit").put({"id": "1"})  # that table does not exist

    client.on("operation.failed", broken if sync else broken_later)
    client.on("hook.failed", audit)
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        await client.table("users").get({"id": "1"})
    async with asyncio.timeout(10):
        await client.close()
    assert audited == ["hook.failed"]


async def test_a_sync_hook_that_raises_a_cancellation_does_not_fail_an_applied_write() -> None:
    def broken(event: dynamoxy.Event) -> None:
        raise asyncio.CancelledError  # what result() of a cancelled task raises

    async with testing.memory_client(telemetry=None) as client:
        await client.table("items").create(partition_key=("pk", "S"))
        client.on("operation.succeeded", broken)
        client.on("hook.failed", broken)
        with testing.capture_events(client, "hook.failed") as failures:
            await client.table("items").put({"pk": "a"})
        assert [event.fields["error"] for event in failures] == ["CancelledError"]
        assert testing.items(client, "items") == [{"pk": "a"}]


async def test_clients_work_across_event_loops() -> None:
    client = testing.memory_client()

    async def work(seq: int) -> int:
        await client.model(Event).put(Event(stream="s", seq=seq, kind="k"))
        return await client.model(Event).count()

    await client.create_tables(Event)
    assert await work(1) == 1
    loop = asyncio.new_event_loop()
    try:
        assert await asyncio.to_thread(loop.run_until_complete, work(2)) == 2
    finally:
        loop.close()
    await client.close()


async def test_close_waits_for_async_hooks_that_use_the_client() -> None:
    store = dynamoxy.MemoryStore()
    client = testing.memory_client(store=store, retry=dynamoxy.RetryPolicy.none())
    await client.create_tables(Event)
    failures: list[dynamoxy.Event] = []
    client.on(dynamoxy.EventKind.HOOK_FAILED, failures.append)

    @client.on(dynamoxy.EventKind.OPERATION_FAILED)
    async def audit(event: dynamoxy.Event) -> None:
        await asyncio.sleep(0.01)
        await client.model(Event).put(Event(stream="audit", seq=1, kind=event.fields["operation"]))

    testing.inject_fault(client, operation="GetItem", error="internal")
    with pytest.raises(dynamoxy.DynamoxyError):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    await client.close()
    assert failures == [], "the hook could still use the client"
    reader = testing.memory_client(store=store)
    audit_item = await reader.model(Event).get(Event.stream.eq("audit"), Event.seq.eq(1))
    assert audit_item is not None
    assert audit_item.kind == "GetItem"
    await reader.close()
    with pytest.raises(dynamoxy.ShutdownError):
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))


async def test_hooks_may_close_the_client() -> None:
    client = testing.memory_client()
    await client.create_tables(Event)
    closed: list[bool] = []

    @client.on(dynamoxy.EventKind.OPERATION_SUCCEEDED)
    async def shut_down(event: dynamoxy.Event) -> None:
        await client.close()  # does not wait for itself
        closed.append(client.closed)

    await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    await asyncio.wait_for(client.events.drain(), timeout=5)
    assert closed == [True]
    await client.close()


async def test_close_leaves_hooks_of_other_event_loops_alone() -> None:
    client = testing.memory_client()
    started = asyncio.Event()

    async def stuck(event: dynamoxy.Event) -> None:
        started.set()
        await asyncio.Event().wait()  # never finishes on its own

    await client.create_tables(Event)
    client.on(dynamoxy.EventKind.OPERATION_SUCCEEDED, stuck)
    loop = asyncio.new_event_loop()
    try:
        await asyncio.to_thread(loop.run_until_complete, client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1)))
    finally:
        loop.close()  # with the hook still pending on it
    assert started.is_set(), "the hook is pending on the closed loop"
    await asyncio.wait_for(client.close(), timeout=5)
    assert client.closed


async def test_shared_stores_and_purging_expired_items() -> None:
    store = dynamoxy.MemoryStore()
    writer, reader = testing.memory_client(store=store), testing.memory_client(store=store)
    await writer.create_tables(Event)
    now = datetime.now(UTC)
    await writer.model(Event).put(Event(stream="s", seq=1, kind="k", expires_at=now - timedelta(days=1)))
    await writer.model(Event).put(Event(stream="s", seq=2, kind="k"))
    # More than five years in the past: DynamoDB never considers it for expiry.
    await writer.model(Event).put(Event(stream="s", seq=3, kind="k", expires_at=dynamoxy_epoch(1)))
    assert await reader.model(Event).count() == 3
    assert testing.purge_expired(store) == 1
    assert sorted(event.seq for event in await reader.model(Event).scan().all()) == [2, 3]
    with pytest.raises(TypeError, match="in-memory client"):
        testing.purge_expired(dynamoxy.Client())
    await writer.close()
    await reader.close()


def test_tables_are_created_without_awaiting() -> None:
    # A plain (synchronous) fixture or factory sets up a store and clients for every test.
    store = dynamoxy.MemoryStore()
    assert testing.create_tables(store, Event, Customer, Order) == ["events", "app"], "models sharing a table: once"
    assert testing.create_tables(store, Event, exist_ok=True) == []
    with pytest.raises(dynamoxy.ResourceInUseError):
        testing.create_tables(store, Event)
    prefixed = testing.memory_client(tables=(Event,), table_prefix="t1-")
    assert prefixed.store is not None
    assert testing.create_tables(prefixed, Event, exist_ok=True) == [], "the client's physical names: t1-events"
    with pytest.raises(TypeError, match="in-memory client"):
        testing.create_tables(dynamoxy.Client(), Event)

    async def use() -> None:
        async with testing.memory_client(store=store) as client:
            description = await client.table("events").describe()
            assert description.status == "ACTIVE", "at once, with the indexes"
            assert (await client.table("events").time_to_live()).attribute == "expires_at"
            await client.model(Event).put(Event(stream="s", seq=1, kind="k"))
            assert await client.model(Event).count() == 1
        async with prefixed as client:
            assert (await client.table("events").describe()).name == "t1-events"

    asyncio.run(use())


async def test_clearing_a_store_keeps_its_tables() -> None:
    store = dynamoxy.MemoryStore()
    testing.create_tables(store, Event)
    async with testing.memory_client(store=store) as client:
        events = client.model(Event)
        await events.batch_put([Event(stream="s", seq=index, kind="k") for index in range(5)])
        testing.inject_fault(client, operation="PutItem", error="throttling", times=10)
        store.clear()
        assert await events.count() == 0
        assert await events.query(Event.kind.eq("k"), index=Event.by_kind).all() == [], "index entries too"
        await events.put(Event(stream="s", seq=9, kind="k")), "no fault left over"
        assert [event.seq for event in await events.query(Event.kind.eq("k"), index=Event.by_kind).all()] == [9]
        assert (await client.table("events").time_to_live()).attribute == "expires_at"
        store.reset()
        with pytest.raises(dynamoxy.ResourceNotFoundError):
            await events.get(Event.stream.eq("s"), Event.seq.eq(9))


def dynamoxy_epoch(seconds: int) -> Any:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(seconds, UTC)


@pytest.mark.parametrize("call", ["create_tables", "ensure_tables"])
async def test_only_create_table_conflicts_count_as_tables_created_meanwhile(call: str) -> None:
    # Event has a TTL attribute: after CreateTable, UpdateTimeToLive enables it.
    async with testing.memory_client() as client:
        testing.inject_fault(client, operation="UpdateTimeToLive", error="ResourceInUseException")
        create = client.create_tables(Event, exist_ok=True) if call == "create_tables" else client.ensure_tables(Event)
        with pytest.raises(dynamoxy.ResourceInUseError, match="UpdateTimeToLive"):
            await create


@pytest.mark.parametrize("bound", [5, 1])
async def test_async_hooks_are_bounded_by_hook_tasks(caplog: pytest.LogCaptureFixture, bound: int) -> None:
    # #344: one task per event and async hook, without a limit, grew without bound.
    client = testing.memory_client(tables=(Event,), hook_tasks=bound)
    release = asyncio.Event()
    started: list[str] = []

    @client.on("operation.succeeded")
    async def slow(event: dynamoxy.Event) -> None:
        started.append(event.fields["operation"])
        await release.wait()

    events = client.model(Event)
    with caplog.at_level(logging.WARNING, logger="dynamoxy"):
        await asyncio.gather(*(events.get(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in range(20)))
        await asyncio.sleep(0)
        assert len(started) == bound, "hook_tasks run at once"
        assert client.events.dropped_hooks == 20 - bound
        assert len(client.events.pending()) == bound
        release.set()
        await client.events.drain()
    messages = [record.getMessage() for record in caplog.records]
    assert any(f"dropping events for async hooks: {bound} hook tasks are running" in message for message in messages)
    assert any(f"dropped {20 - bound} events for async hooks" in message for message in messages)
    await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    await client.events.drain()
    assert len(started) == bound + 1, "below the bound again: delivered"
    await client.close()


@pytest.mark.parametrize("traced", [False, True])
async def test_an_error_keeps_no_core_client(traced: bool) -> None:
    """An error the application keeps (a logger, ``sys.last_exc``) must not keep the connections of a closed client."""
    client = testing.memory_client(telemetry=dynamoxy.Telemetry(tracer_provider=TracerProvider()) if traced else None)
    table = client.table("missing")
    testing.inject_fault(client, operation="Scan", latency=60)

    async def cancelled() -> None:
        async with asyncio.timeout(0.01):
            await table.scan().all()

    async def raised(call: Awaitable[object]) -> BaseException:
        with pytest.raises((dynamoxy.DynamoxyError, TimeoutError)) as caught:
            await call
        return caught.value

    hold = asyncio.Event()

    @client.on("operation.failed")
    async def slow_hook(event: dynamoxy.Event) -> None:
        await hold.wait()

    async def cancelled_hooks() -> None:
        async with asyncio.timeout(0.01):
            await client.wait_for_hooks()

    async def cancelled_close() -> None:
        async with asyncio.timeout(0.01):
            await client.close()

    errors: list[BaseException | None] = [
        await raised(table.get({"pk": "a"})),
        await raised(table.wait_until_active(timeout=0)),
        await raised(cancelled()),
        await raised(cancelled_hooks()),
        await raised(cancelled_close()),
    ]
    seen = 0
    while errors:
        error = errors.pop()
        if error is None:
            continue
        errors += [error.__cause__, error.__context__]
        for frame, _ in traceback.walk_tb(error.__traceback__):
            seen += 1
            kept = [name for name, value in frame.f_locals.items() if isinstance(value, _core.CoreClient)]
            assert not kept, f"{frame.f_code.co_qualname} keeps the core client in {kept}"
    assert seen > 10


async def test_a_cancelled_close_keeps_no_core_client() -> None:
    """Also not through the event pump it was ending, whose task keeps the traceback it ended with."""
    async with testing.memory_client() as client:
        core = client._core_client
        assert core is not None
        client.on("operation.failed", lambda event: asyncio.sleep(60))
        with pytest.raises(dynamoxy.ResourceNotFoundError):
            await client.table("missing").get({"pk": "a"})

        kept: list[BaseException] = []
        try:
            async with asyncio.timeout(0.01):
                await client.close()
        except TimeoutError as error:
            kept.append(error)
        assert kept
        assert client.closed
        references = sys.getrefcount(core)
        kept.clear()
        gc.collect()  # the error and the frame of close() refer to each other
        assert sys.getrefcount(core) == references, "the error of close() kept the core client"


async def test_a_call_refused_while_the_client_closes_keeps_no_core_client() -> None:
    """``close()`` refuses calls before it has dropped the core client: their errors must not keep it."""
    client = testing.memory_client()
    await client.connect()
    client._closed = True  # as close() has it while it waits for the event pump to end
    with pytest.raises(dynamoxy.ShutdownError) as caught:
        await client.table("items").get({"pk": "a"})
    frames = [frame for frame, _ in traceback.walk_tb(caught.value.__traceback__)]
    assert not [frame for frame in frames for value in frame.f_locals.values() if isinstance(value, _core.CoreClient)]


def test_long_durations_mean_no_limit_and_none_only_where_it_is_a_choice() -> None:
    forever = float("inf")
    policy = dynamoxy.RetryPolicy(total_timeout=forever, throttle_max_delay=forever)
    assert policy.total_timeout == policy.throttle_max_delay == 1e9
    for name in ("timeout", "connect_timeout"):
        options: dict[str, Any] = {name: forever}
        testing.memory_client(**options)
        options = {name: None}
        with pytest.raises(TypeError, match=f"{name} must be a number of seconds or a timedelta, got None"):
            testing.memory_client(**options)
    with pytest.raises(TypeError, match="base_delay must be a number of seconds or a timedelta, got None"):
        dynamoxy.RetryPolicy(base_delay=None)  # type: ignore[arg-type]
    for wrong in (True, "5"):
        with pytest.raises(TypeError, match="total_timeout must be a number of seconds"):
            dynamoxy.RetryPolicy(total_timeout=wrong)  # type: ignore[arg-type]


async def test_a_client_with_endless_timeouts_works() -> None:
    forever = float("inf")
    async with testing.memory_client(timeout=forever, connect_timeout=forever) as client:
        assert await client.list_tables() == []


@pytest.mark.parametrize("units", [1.5, True, "1", None])
def test_throughput_takes_whole_numbers(units: Any) -> None:
    with pytest.raises(TypeError, match=r"Throughput\.read must be an int"):
        dynamoxy.Throughput(units, 1)
    with pytest.raises(TypeError, match=r"Throughput\.write must be an int"):
        dynamoxy.Throughput(1, units)


def test_lists_of_names_refuse_one_string() -> None:
    # A str is a sequence of str: "batch.*" was seven patterns, "*" among them.
    with pytest.raises(TypeError, match=r"disabled takes a list of names, not one str: write \['batch\.\*'\]"):
        dynamoxy.LoggingConfig(disabled="batch.*")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="takes a list of names, not one str"):
        dynamoxy.Projection(attributes="name")  # type: ignore[arg-type]


def test_inject_fault_names_its_own_parameter() -> None:
    client = testing.memory_client()
    with pytest.raises((TypeError, ValueError)) as caught:
        testing.inject_fault(client)
    assert "error=" in str(caught.value)
    assert "error_code" not in str(caught.value)


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        ({}, None),
        ({"AWS_ENDPOINT_URL": "http://localhost:8000"}, "http://localhost:8000"),
        ({"AWS_ENDPOINT_URL": "http://all", "AWS_ENDPOINT_URL_DYNAMODB": "http://db/x"}, "http://db/x"),
        ({"AWS_ENDPOINT_URL": "http://all", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "True"}, None),
        ({"AWS_ENDPOINT_URL": "http://all", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "false"}, "http://all"),
        ({"AWS_ENDPOINT_URL_DYNAMODB": "https://user:secret@db:1/x"}, "https://db:1/x"),
    ],
)
def test_the_endpoint_of_the_environment_is_named_without_its_credentials(
    monkeypatch: pytest.MonkeyPatch, environment: dict[str, str], expected: str | None
) -> None:
    for name in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_DYNAMODB", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    assert dynamoxy.client._configured_endpoint() == expected


def test_the_defaults_are_those_of_the_reference() -> None:
    # docs/reference/configuration.md: a change of one is a change for every application that does not set it.
    assert dynamoxy.RetryPolicy().to_core() == {
        "max_attempts": 4,
        "base_delay": 0.05,
        "max_delay": 5.0,
        "retry_timeouts": True,
        "total_timeout": None,
        "throttle_base_delay": 1.0,
        "throttle_max_delay": 20.0,
        "budget": 500,
    }
    client = dynamoxy.Client(region="eu-west-1")
    assert (client.timeout, client.connect_timeout, client.connection_idle_timeout) == (10.0, 3.1, 30.0)
    assert (client.max_connections, client.batch_concurrency, client.batch_max_rounds) == (128, 4, 8)
    assert (client.event_buffer, client.hook_tasks, client.consumed_capacity) == (10_000, 1000, "TOTAL")


async def test_the_hooks_of_events_that_no_call_delivered_are_waited_for() -> None:
    # The end of a Lambda invocation: what the core reported last is delivered to the hooks before the loop ends.
    client = testing.memory_client()
    seen: list[str] = []

    @client.on("table.created")
    async def audit(event: dynamoxy.Event) -> None:
        await asyncio.sleep(0)
        seen.append(event.kind)

    core = await client._core()
    await core.create_table("plain", attribute_definitions=[("pk", "S")], key_schema=("pk", None))
    await client.wait_for_hooks()
    assert seen == ["table.created"]
    await client.close()


@pytest.mark.parametrize("traced", [False, True])
async def test_the_error_of_a_missing_table_names_it_traced_or_not(traced: bool) -> None:
    telemetry = dynamoxy.Telemetry(tracer_provider=TracerProvider()) if traced else None
    async with testing.memory_client(telemetry=telemetry) as client:
        table = client.table("orders")
        with pytest.raises(dynamoxy.ResourceNotFoundError, match="orders") as single:
            await table.get({"pk": "a"})
        with pytest.raises(dynamoxy.UnprocessedItemsError) as batch:
            await table.batch_get([{"pk": "a"}])
        for error in (single.value, batch.value.error):
            assert isinstance(error, dynamoxy.ResourceNotFoundError)
            assert error.table == client.table_name("orders")
            assert "in-memory store" in str(error)


async def test_operations_report_how_many_items_they_read_and_wrote() -> None:
    async with testing.memory_client() as client:
        table = client.table("plain")
        await table.create(partition_key=("pk", "S"))
        with dynamoxy.collect() as records:
            await table.batch_write(puts=[{"pk": str(n)} for n in range(3)])
            await table.put({"pk": "3"})
            await table.batch_get([{"pk": "0"}, {"pk": "1"}, {"pk": "none"}])
            await table.scan().all()
            await table.get({"pk": "none"})
            await table.query(dynamoxy.F("pk") == "0").all()
        assert [(record.operation, record.items) for record in records.records] == [
            ("BatchWriteItem", 3),
            ("PutItem", 1),
            ("BatchGetItem", 2),
            ("Scan", 4),
            ("GetItem", 0),
            ("Query", 1),
        ]
