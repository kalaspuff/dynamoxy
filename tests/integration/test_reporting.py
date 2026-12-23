"""Events, log lines, metrics and spans never replace the result or the error of the call they tell of."""

from __future__ import annotations

import contextlib
import json
import logging
import socket
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any, cast

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor, TracerProvider

import dynamoxy
from dynamoxy import testing
from dynamoxy.errors import CancellationReason, ThrottlingReason
from tests.integration.test_real_sockets import SilentServer
from tests.models import Event, User

REASONS = ["IndexReadKeyRangeThroughputExceeded", "TableReadKeyRangeThroughputExceeded"]


def event(seq: int = 1) -> Event:
    return Event(stream="s", seq=seq, kind="k")


@contextlib.contextmanager
def everything_reported() -> Iterator[tuple[dynamoxy.Client, list[dynamoxy.Event]]]:
    """A client whose calls are told to a hook, the log at DEBUG, metrics, spans and a collector."""
    logger = logging.getLogger("dynamoxy")
    level = logger.level
    logger.setLevel(logging.DEBUG)
    telemetry = dynamoxy.Telemetry(
        tracer_provider=TracerProvider(), meter_provider=MeterProvider(metric_readers=[InMemoryMetricReader()])
    )
    client = testing.memory_client(
        tables=(Event, User), telemetry=telemetry, retry=dynamoxy.RetryPolicy(max_attempts=2, base_delay=0, max_delay=0)
    )
    seen: list[dynamoxy.Event] = []
    client.on("*", seen.append)
    try:
        yield client, seen
    finally:
        logger.setLevel(level)


async def test_a_throttled_call_with_reasons_raises_its_error_and_tells_the_reasons(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with everything_reported() as (client, seen):
        async with client:
            testing.inject_fault(
                client, operation="GetItem", error="ThrottlingException", throttling_reasons=REASONS, times=2
            )
            with dynamoxy.collect() as collected, pytest.raises(dynamoxy.ThrottlingError) as caught:
                await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    assert [reason.reason for reason in caught.value.reasons] == REASONS
    (failed,) = [event for event in seen if event.kind == "operation.failed"]
    assert failed.fields["reasons"] == ",".join(REASONS)
    assert [record.error for record in collected.records] == ["ThrottlingException"]
    assert any("GetItem" in record.getMessage() and "failed" in record.getMessage() for record in caplog.records)
    assert not [record for record in caplog.records if "could not" in record.getMessage()]


def error_classes() -> list[type[dynamoxy.DynamoxyError]]:
    found: list[type[dynamoxy.DynamoxyError]] = []
    pending: list[type[dynamoxy.DynamoxyError]] = [dynamoxy.DynamoxyError]
    while pending:
        kind = pending.pop()
        if kind.__module__.startswith("dynamoxy"):
            found.append(kind)
        pending.extend(kind.__subclasses__())
    return sorted(set(found), key=lambda kind: kind.__name__)


@pytest.mark.parametrize("kind", error_classes(), ids=lambda kind: kind.__name__)
async def test_every_error_class_comes_through_the_reports_of_its_call(
    kind: type[dynamoxy.DynamoxyError], caplog: pytest.LogCaptureFixture
) -> None:
    # With what each class can carry: the reports read some of it.
    error = kind.__new__(kind)
    Exception.__init__(error, "it failed")
    for name, value in {
        "code": "SomeCode",
        "message": "it failed",
        "request_id": "r",
        "attempts": 2,
        "throttles": 1,
        "requests": 1,
        "duration": 0.1,
        "retryable": True,
        "item": {"stream": "s"},
        "key": {"stream": "s"},
        "error": dynamoxy.ThrottlingError("slow down"),
        "errors": [],
        "unprocessed": [("put", {"stream": "s"})],
        "table": "events",
        "reasons": (
            [ThrottlingReason(REASONS[0], "arn:aws:dynamodb:eu-north-1:1:table/events")]
            if issubclass(kind, dynamoxy.ThrottlingError)
            else [CancellationReason(0, "None"), CancellationReason(1, "ThrottlingError", "slow down")]
        ),
    }.items():
        with contextlib.suppress(AttributeError, TypeError):  # read-only in this class
            setattr(error, name, value)

    class Failing:
        """The native client, whose GetItem fails with ``error``."""

        def __init__(self, native: Any) -> None:
            self.native = native

        async def get_item(self, **params: Any) -> Any:
            raise error

        def __getattr__(self, name: str) -> Any:
            return getattr(self.native, name)

    with everything_reported() as (client, seen):
        async with client:
            native = client._core_client
            client._core_client = cast("Any", Failing(native))
            with dynamoxy.collect() as collected, pytest.raises(kind) as caught:
                await client.table("events").get({"stream": "s", "seq": 1})
            client._core_client = native
    assert caught.value is error
    assert [record.error for record in collected.records] == ["SomeCode"]
    assert [event.fields["error"] for event in seen if event.kind == "operation.failed"] == ["SomeCode"]
    assert not [record for record in caplog.records if "could not" in record.getMessage()]


async def test_a_canceled_transaction_tells_the_codes_of_its_operations() -> None:
    with everything_reported() as (client, seen):
        async with client:
            await client.model(Event).put(event(1))
            tx = client.transaction()
            tx.put(event(2))
            tx.create(event(1))
            with pytest.raises(dynamoxy.TransactionCanceledError):
                await tx.commit()
    (failed,) = [event for event in seen if event.kind == "operation.failed"]
    assert failed.fields["reasons"] == "None,ConditionalCheckFailed"


class BrokenError(Exception):
    """What a reporter of the application raises."""


class BrokenProcessor(SpanProcessor):
    def __init__(self, *, start: bool) -> None:
        self.start = start

    def on_start(self, span: Span, parent_context: Any = None) -> None:
        if self.start:
            raise BrokenError

    def on_end(self, span: ReadableSpan) -> None:
        if not self.start:
            raise BrokenError


class BrokenMeterProvider(MeterProvider):
    def get_meter(self, *args: Any, **kwargs: Any) -> Any:
        meter = super().get_meter(*args, **kwargs)

        class Instrument:
            def record(self, *args: Any, **kwargs: Any) -> None:
                raise BrokenError

            add = record

        class Meter:
            def __getattr__(self, name: str) -> Any:
                if name.startswith("create_"):
                    return lambda *args, **kwargs: Instrument()
                return getattr(meter, name)

        return Meter()


@pytest.fixture(params=["span start", "span end", "metrics", "log filter", "log handler", "hook"])
async def broken(request: pytest.FixtureRequest) -> AsyncIterator[dynamoxy.Client]:
    """A client one of whose reporters raises."""
    logger = logging.getLogger("dynamoxy.operation")
    level = logger.level
    logger.setLevel(logging.DEBUG)

    class Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            raise BrokenError

    def refuse(record: logging.LogRecord) -> bool:
        raise BrokenError

    handler = Handler()
    tracers, meters = TracerProvider(), None
    match request.param:
        case "span start" | "span end":
            tracers.add_span_processor(BrokenProcessor(start=request.param == "span start"))
        case "metrics":
            meters = BrokenMeterProvider()
        case "log filter":
            logger.addFilter(refuse)
        case "log handler":
            logger.addHandler(handler)
    telemetry = dynamoxy.Telemetry(tracer_provider=tracers, meter_provider=meters)
    async with testing.memory_client(tables=(Event,), telemetry=telemetry) as client:
        if request.param == "hook":

            def hook(event: dynamoxy.Event) -> None:
                raise BrokenError

            client.on("*", hook)
        yield client
    logger.removeFilter(refuse)
    logger.removeHandler(handler)
    logger.setLevel(level)


async def test_a_reporter_that_raises_replaces_neither_results_nor_errors(broken: dynamoxy.Client) -> None:
    events = broken.model(Event)
    await events.put(event(1))
    assert (await events.get(Event.stream.eq("s"), Event.seq.eq(1))).kind == "k"  # type: ignore[union-attr]
    assert len(await events.batch_get([(Event.stream.eq("s"), Event.seq.eq(1))])) == 1
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        await events.create(event(1))
    testing.inject_fault(broken, operation="GetItem", error="access_denied")
    with pytest.raises(dynamoxy.AccessDeniedError):
        await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    testing.inject_fault(broken, operation="BatchWriteItem", unprocessed=True, times=100)
    with pytest.raises(dynamoxy.UnprocessedItemsError):
        await events.batch_put([event(2)])


class ScriptedServer(SilentServer):
    """Answers every request with one response, and closes the connection."""

    def __init__(self, status: str, body: dict[str, Any]) -> None:
        self.status, self.body = status, json.dumps(body).encode()
        super().__init__()

    def _hold(self, connection: Any) -> None:
        with contextlib.suppress(OSError), connection.makefile("rb") as reader:
            while reader.readline():
                headers = [line.decode().lower() for line in iter(reader.readline, b"\r\n")]
                length = next(line for line in headers if line.startswith("content-length:"))
                reader.read(int(length.partition(":")[2]))
                head = (
                    f"HTTP/1.1 {self.status}\r\ncontent-type: application/x-amz-json-1.0\r\n"
                    f"content-length: {len(self.body)}\r\nconnection: close\r\n\r\n"
                )
                connection.sendall(head.encode() + self.body)
                break
        connection.close()


def client_of(server: SilentServer, **options: Any) -> dynamoxy.Client:
    return dynamoxy.Client(
        endpoint_url=server.url,
        region="us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        retry=dynamoxy.RetryPolicy(max_attempts=3, base_delay=0, max_delay=0, throttle_base_delay=0),
        **options,
    )


@contextlib.contextmanager
def answering(status: str, body: dict[str, Any]) -> Iterator[ScriptedServer]:
    server = ScriptedServer(status, body)
    try:
        yield server
    finally:
        server.close()


async def test_a_transaction_canceled_for_throttling_is_a_throttled_request() -> None:
    body = {
        "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
        "Message": "Transaction cancelled, please refer cancellation reasons for specific reasons",
        "CancellationReasons": [{"Code": "None"}, {"Code": "ThrottlingError", "Message": "slow down"}],
    }
    with answering("400 Bad Request", body) as server:
        async with client_of(server) as client:
            seen: list[dynamoxy.Event] = []
            client.on("request.throttled", seen.append)
            tx = client.transaction()
            tx.put(event(1))
            tx.put(event(2))
            with dynamoxy.collect() as collected, pytest.raises(dynamoxy.TransactionCanceledError) as caught:
                await tx.commit()
    assert (caught.value.attempts, caught.value.throttles) == (3, 3)
    assert [record.throttles for record in collected.records] == [3]
    assert [event.fields["reasons"] for event in seen] == ["ThrottlingError"] * 3


async def test_an_answer_with_a_malformed_number_names_the_operation() -> None:
    with answering("200 OK", {"Item": {"pk": {"S": "a"}, "n": {"N": "1x"}}}) as server:
        async with client_of(server) as client:
            with pytest.raises(dynamoxy.TransportError, match="GetItem") as caught:
                await client.table("items").get({"pk": "a"})
    assert (caught.value.retryable, caught.value.attempts) == (False, 1)


async def test_connection_errors_name_the_endpoint_of_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    with socket.create_server(("127.0.0.1", 0)) as unused:
        address = f"127.0.0.1:{unused.getsockname()[1]}"
    monkeypatch.setenv("AWS_ENDPOINT_URL_DYNAMODB", f"http://user:hunter2@{address}")
    client = dynamoxy.Client(
        region="us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        retry=dynamoxy.RetryPolicy(max_attempts=1),
    )
    async with client:
        with pytest.raises(dynamoxy.TransportError) as caught:
            await client.table("items").get({"pk": "a"})
    assert address in str(caught.value)
    assert "hunter2" not in str(caught.value)


def counts(error: dynamoxy.UnprocessedItemsError) -> tuple[Any, ...]:
    assert error.duration is not None
    assert error.duration > 0
    return error.attempts, error.throttles, error.requests


async def _table_batch_write(client: dynamoxy.Client) -> None:
    await client.table("events").batch_write(puts=[{"stream": "s", "seq": 1, "kind": "k"}])


async def _table_batch_get(client: dynamoxy.Client) -> None:
    await client.table("events").batch_get([{"stream": "s", "seq": 1}])


async def _batch_put(client: dynamoxy.Client) -> None:
    await client.model(Event).batch_put([event(1)])


async def _batch_delete(client: dynamoxy.Client) -> None:
    await client.model(Event).batch_delete([(Event.stream.eq("s"), Event.seq.eq(1))])


async def _batch_get(client: dynamoxy.Client) -> None:
    await client.model(Event).batch_get([(Event.stream.eq("s"), Event.seq.eq(1))])


async def _batch_writer(client: dynamoxy.Client) -> None:
    async with client.batch_writer() as batch:
        await batch.put(event(1))


BATCHES = [_table_batch_write, _table_batch_get, _batch_put, _batch_delete, _batch_get, _batch_writer]


@pytest.mark.parametrize("run", BATCHES, ids=lambda run: run.__name__[1:])
@pytest.mark.parametrize("failing", [False, True], ids=["unprocessed", "throttled"])
async def test_every_batch_that_leaves_items_says_what_it_took(
    run: Callable[[dynamoxy.Client], Any], failing: bool
) -> None:
    retry = dynamoxy.RetryPolicy(max_attempts=2, base_delay=0, max_delay=0, throttle_base_delay=0)
    async with testing.memory_client(tables=(Event,), retry=retry, batch_max_rounds=3) as client:
        for operation in ("BatchGetItem", "BatchWriteItem"):
            if failing:
                testing.inject_fault(client, operation=operation, error="throttling", times=None)
            else:
                testing.inject_fault(client, operation=operation, unprocessed=True, times=None)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await run(client)
        assert counts(caught.value) == ((6, 6, 3) if failing else (3, 0, 3))
