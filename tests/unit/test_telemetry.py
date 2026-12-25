"""OpenTelemetry spans and metrics (with the OpenTelemetry SDK's in-memory exporters)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, cast

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

import dynamoxy
from dynamoxy import testing
from tests.models import Event, User


@dataclass
class Telemetry:
    client: dynamoxy.Client
    spans: InMemorySpanExporter
    metrics: InMemoryMetricReader

    def finished(self) -> list[ReadableSpan]:
        return list(self.spans.get_finished_spans())

    def points(self, name: str) -> list[Any]:
        data = self.metrics.get_metrics_data()
        assert data is not None
        return [
            point
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == name
            for point in metric.data.data_points
        ]


@pytest.fixture
async def otel() -> AsyncIterator[Telemetry]:
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    settings = dynamoxy.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    async with testing.memory_client(telemetry=settings, region="eu-north-1") as client:
        await client.create_tables(User, Event)
        exporter.clear()
        yield Telemetry(client, exporter, reader)
    meter_provider.shutdown()
    tracer_provider.shutdown()


async def test_spans_follow_the_semantic_conventions(otel: Telemetry) -> None:
    events = otel.client.model(Event)
    await events.put(Event(stream="s", seq=1, kind="k"))
    await events.query(Event.stream.eq("s")).consistent().limit(5).all()
    put, query = otel.finished()
    assert put.name == "PutItem events"
    assert put.kind is SpanKind.CLIENT
    attributes = dict(put.attributes or {})
    assert attributes["db.system.name"] == "aws.dynamodb"
    assert attributes["db.operation.name"] == "PutItem"
    assert attributes["db.collection.name"] == "events"
    assert attributes["aws.dynamodb.table_names"] == ("events",)
    assert attributes["cloud.region"] == "eu-north-1"
    assert attributes["dynamoxy.model"] == "Event"
    assert attributes["dynamoxy.attempts"] == 1
    (capacity,) = cast("tuple[str, ...]", attributes["aws.dynamodb.consumed_capacity"])
    assert json.loads(capacity)["table_name"] == "events"
    assert "db.query.text" not in attributes, "expressions are only recorded on request"
    attributes = dict(query.attributes or {})
    assert attributes["aws.dynamodb.consistent_read"] is True
    assert attributes["aws.dynamodb.limit"] == 5
    assert attributes["aws.dynamodb.count"] == 1
    assert attributes["aws.dynamodb.scanned_count"] == 1


async def test_failures_mark_spans_as_errors(otel: Telemetry) -> None:
    users = otel.client.model(User)
    await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    otel.spans.clear()
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        await users.create(User(user_id="u1", email="b@example.com", name="Bob"))
    (span,) = otel.finished()
    assert span.name == "TransactWriteItems users", "the item and its guard item share the table"
    assert span.status.status_code is StatusCode.ERROR
    assert dict(span.attributes or {})["error.type"] == "TransactionCanceledException"
    assert [event.name for event in span.events] == ["exception"]


async def test_spans_nest_under_the_application_span(otel: Telemetry) -> None:
    tracer = otel.client._recorder._tracer  # the client's tracer, from the test's provider
    with tracer.start_as_current_span("handler") as parent:
        await otel.client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    get, handler = otel.finished()
    assert handler.name == "handler"
    assert get.parent is not None
    assert get.parent.span_id == parent.get_span_context().span_id


async def test_metrics(otel: Telemetry) -> None:
    events = otel.client.model(Event)
    await events.put(Event(stream="s", seq=1, kind="k"))
    await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    testing.inject_fault(otel.client, operation="GetItem", error="throttling")
    await events.get(Event.stream.eq("s"), Event.seq.eq(1))
    durations = {point.attributes["db.operation.name"]: point for point in otel.points("db.client.operation.duration")}
    assert durations["GetItem"].count == 2
    assert durations["PutItem"].count == 1
    assert durations["GetItem"].attributes["db.collection.name"] == "events"
    capacity = {
        (point.attributes["db.operation.name"], point.attributes["capacity.type"]): point.value
        for point in otel.points("dynamoxy.consumed_capacity")
    }
    assert capacity[("PutItem", "write")] == 3
    assert capacity[("GetItem", "read")] == 1
    attempts = {
        point.attributes["db.operation.name"]: point.value for point in otel.points("dynamoxy.request.attempts")
    }
    assert attempts["GetItem"] == 3
    throttles = [point.value for point in otel.points("dynamoxy.request.throttles")]
    assert throttles == [1]
    rows = {
        point.attributes["db.operation.name"]: point.sum for point in otel.points("db.client.response.returned_rows")
    }
    assert rows == {"GetItem": 2}, "the items of writes are not returned rows"


async def test_partiql_writes_record_no_returned_rows(otel: Telemetry) -> None:
    await otel.client.execute("INSERT INTO events VALUE {'stream': 's', 'seq': 1, 'kind': 'k'}")
    await otel.client.execute("UPDATE events SET kind = 'x' WHERE stream = 's' AND seq = 1 RETURNING ALL NEW *")
    await otel.client.execute("SELECT * FROM events WHERE stream = 's'")
    rows = otel.points("db.client.response.returned_rows")
    assert [(point.attributes["db.operation.name"], point.count, point.sum) for point in rows] == [
        ("ExecuteStatement", 1, 1)
    ], "the SELECT only"


async def test_batches_and_transactions_of_selects_record_their_rows(otel: Telemetry) -> None:
    await otel.client.execute("INSERT INTO events VALUE {'stream': 's', 'seq': 1, 'kind': 'k'}")
    selects = [("SELECT * FROM events WHERE stream = ? AND seq = ?", ["s", seq]) for seq in (1, 2)]
    with dynamoxy.collect() as usage:
        await otel.client.batch_execute(selects)
        await otel.client.execute_transaction(selects)
        await otel.client.batch_execute([("UPDATE events SET kind = 'x' WHERE stream = ? AND seq = ?", ["s", 1])])
    assert [record.items for record in usage.records] == [1, 1, 0]
    rows = otel.points("db.client.response.returned_rows")
    assert sorted((point.attributes["db.operation.name"], point.count, point.sum) for point in rows) == [
        ("BatchExecuteStatement", 1, 1),
        ("ExecuteTransaction", 1, 1),
    ], "the reads only"


async def test_metrics_without_traces_record_the_same_rows() -> None:
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    settings = dynamoxy.Telemetry(meter_provider=meter_provider)  # no tracer provider: no spans
    async with testing.memory_client(telemetry=settings) as client:
        await client.create_tables(Event)
        assert client._recorder.recording_tracer() is None, "the untraced path"
        await client.model(Event).put(Event(stream="s", seq=1, kind="k"))
        await client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
        await client.execute("UPDATE events SET kind = 'x' WHERE stream = 's' AND seq = 1 RETURNING ALL NEW *")
        await client.execute("SELECT * FROM events WHERE stream = 's'")
    rows = Telemetry(client, InMemorySpanExporter(), reader).points("db.client.response.returned_rows")
    meter_provider.shutdown()
    assert sorted((point.attributes["db.operation.name"], point.count, point.sum) for point in rows) == [
        ("ExecuteStatement", 1, 1),
        ("GetItem", 1, 1),
    ]


async def test_failed_calls_record_their_throttles(otel: Telemetry) -> None:
    testing.inject_fault(otel.client, operation="GetItem", error="throttling", times=10)
    with pytest.raises(dynamoxy.ThrottlingError):
        await otel.client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    (span,) = otel.finished()
    attributes = dict(span.attributes or {})
    attempts = otel.client.retry.max_attempts
    assert (attributes["dynamoxy.attempts"], attributes["dynamoxy.throttles"]) == (attempts, attempts)
    assert [point.value for point in otel.points("dynamoxy.request.throttles")] == [attempts]


async def test_failed_calls_record_their_throttling_reasons(otel: Telemetry) -> None:
    testing.inject_fault(
        otel.client,
        operation="GetItem",
        error="ThrottlingException",
        throttling_reasons=["IndexReadKeyRangeThroughputExceeded", "TableReadKeyRangeThroughputExceeded"],
        times=10,
    )
    with pytest.raises(dynamoxy.ThrottlingError):
        await otel.client.model(Event).get(Event.stream.eq("s"), Event.seq.eq(1))
    (span,) = otel.finished()
    assert dict(span.attributes or {})["dynamoxy.throttling_reasons"] == (
        "IndexReadKeyRangeThroughputExceeded",
        "TableReadKeyRangeThroughputExceeded",
    )


async def test_writes_with_an_unknown_outcome_are_failures_of_their_own_type(otel: Telemetry) -> None:
    testing.inject_fault(otel.client, operation="UpdateItem", lose_response=True)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await otel.client.table("events").update({"stream": "s", "seq": 1}, dynamoxy.F("n").add(1))
    (span,) = otel.finished()
    assert dict(span.attributes or {})["error.type"] == "WriteOutcomeUnknownError"


async def test_batches_that_leave_items_unprocessed_are_failures(otel: Telemetry) -> None:
    testing.inject_fault(otel.client, operation="BatchWriteItem", unprocessed=True, times=100)
    with pytest.raises(dynamoxy.UnprocessedItemsError):
        await otel.client.model(Event).batch_put([Event(stream="s", seq=seq, kind="k") for seq in range(3)])
    (span,) = otel.finished()
    assert span.status.status_code is StatusCode.ERROR
    assert dict(span.attributes or {})["error.type"] == "UnprocessedItemsError"
    (duration,) = [
        point
        for point in otel.points("db.client.operation.duration")
        if point.attributes["db.operation.name"] == "BatchWriteItem"
    ]
    assert duration.attributes["error.type"] == "UnprocessedItemsError"


async def test_a_cancelled_call_does_not_read_as_a_success(otel: Telemetry) -> None:
    testing.inject_fault(otel.client, operation="GetItem", latency=30)
    with (
        testing.capture_events(otel.client, "operation.*") as events,
        dynamoxy.collect() as usage,
        pytest.raises(TimeoutError),
    ):
        async with asyncio.timeout(0.02):
            await otel.client.model(User).get(User.user_id.eq("u1"))
    (span,) = otel.finished()
    assert span.attributes is not None
    assert span.attributes["error.type"] == "CancelledError"
    assert span.status.status_code is StatusCode.UNSET, "cancelling is no error of the call"
    (point,) = [
        point
        for point in otel.points("db.client.operation.duration")
        if point.attributes["db.operation.name"] == "GetItem"
    ]
    assert point.attributes["error.type"] == "CancelledError"
    assert point.sum >= 0.01
    (record,) = usage.records
    assert (record.operation, record.model, record.error, record.attempts) == ("GetItem", "User", "CancelledError", 1)
    assert events == [], "nobody is alerted because a caller went away"


@pytest.mark.parametrize("cancelled", [False, True])
async def test_requests_that_a_read_no_longer_needs_are_no_errors(otel: Telemetry, cancelled: bool) -> None:
    """A read that has its items cancels its requests ahead; one that is cancelled itself reports them."""
    events = otel.client.model(Event)
    for number in range(200):
        await events.put(Event(stream=hashlib.sha256(bytes([number])).hexdigest(), seq=1, kind="a"))
    otel.spans.clear()

    async def stops_early() -> None:
        async with contextlib.aclosing(aiter(events.scan().page_size(1).prefetch(1))) as items:
            async for _ in items:
                await asyncio.sleep(0.05)  # the next page is requested meanwhile
                break

    async def has_its_limit() -> None:
        assert len(await events.scan().segments(2).limit(1).all()) == 1

    for read in (stops_early, has_its_limit):
        testing.clear_faults(otel.client)
        testing.inject_fault(otel.client, operation="Scan", latency=30, after=0 if cancelled else 1, times=None)
        with dynamoxy.collect() as usage:
            if cancelled:
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(0.05):
                        await read()
            else:
                async with asyncio.timeout(5):
                    try:
                        raise asyncio.CancelledError
                    except asyncio.CancelledError:  # in the cleanup of a cancelled caller, too
                        await read()
        assert (usage.errors > 0) is cancelled
    assert any("error.type" in (span.attributes or {}) for span in otel.finished()) is cancelled


async def test_a_cancelled_call_is_collected_without_opentelemetry() -> None:
    async with testing.memory_client(telemetry=None, tables=(User,)) as client:
        testing.inject_fault(client, operation="GetItem", latency=30)
        with dynamoxy.collect() as usage, pytest.raises(TimeoutError):
            async with asyncio.timeout(0.02):
                await client.model(User).get(User.user_id.eq("u1"))
        assert usage.by_operation() == {"GetItem": 1}
        assert usage.errors == 1


async def test_expressions_are_recorded_without_values() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    settings = dynamoxy.Telemetry(tracer_provider=provider, metrics=False, record_expressions=True)
    async with testing.memory_client(telemetry=settings, endpoint_url=None) as client:
        await client.create_tables(Event)
        await client.model(Event).query(Event.stream.eq("secret-stream")).filter(Event.kind == "secret-kind").all()
    (query,) = [span for span in exporter.get_finished_spans() if span.name.startswith("Query")]
    text = str(dict(query.attributes or {})["db.query.text"])
    assert "key_condition_expression: " in text
    assert "filter_expression: " in text
    assert "secret" not in text


async def test_disabled_telemetry_records_nothing() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    settings = dynamoxy.Telemetry(tracer_provider=provider, tracing=False, metrics=False)
    async with testing.memory_client(telemetry=settings) as client:
        await client.create_tables(Event)
    async with testing.memory_client(telemetry=None) as client:
        await client.create_tables(Event)
    assert exporter.get_finished_spans() == ()
    assert dynamoxy.Telemetry.disabled() == dynamoxy.Telemetry(tracing=False, metrics=False)


def test_server_attributes_come_from_the_endpoint() -> None:
    from dynamoxy.telemetry import TelemetryRecorder

    recorder = TelemetryRecorder(None, region=None, endpoint="http://localhost:4566")
    assert recorder.base_attributes("GetItem", None) | {} == {
        "db.system.name": "aws.dynamodb",
        "db.operation.name": "GetItem",
        "rpc.system": "aws-api",
        "rpc.service": "DynamoDB",
        "rpc.method": "GetItem",
        "server.address": "localhost",
        "server.port": 4566,
    }


_PROXY_SCRIPT = """
import asyncio
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
import dynamoxy
from dynamoxy import testing
from tests.models import Event

async def main():
    proxy = metrics.get_meter_provider()
    store = testing.MemoryStore()
    first = testing.memory_client(store=store, tables=(Event,))
    for _ in range(200):
        await dynamoxy.Client(store=store).close()
    print("proxy meters", len(proxy._meters))
    reader = InMemoryMetricReader()
    metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
    await first.model(Event).put(Event(stream="s", seq=1, kind="k"))
    data = reader.get_metrics_data()
    names = sorted({m.name for r in data.resource_metrics for s in r.scope_metrics for m in s.metrics})
    print("recorded", names)

asyncio.run(main())
"""


def test_clients_keep_nothing_in_the_proxy_meter_provider_until_an_sdk_is_set() -> None:
    # OpenTelemetry's global proxy keeps every meter made through it for good (it replays them
    # when an SDK is set): a client made per request or per test must not add one. A subprocess,
    # since the global provider can be set once per process.
    import subprocess
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, "-c", _PROXY_SCRIPT], capture_output=True, text=True, check=True, cwd=root, timeout=120
    )
    lines = result.stdout.splitlines()
    assert lines[0] == "proxy meters 0", result.stdout
    assert "db.client.operation.duration" in lines[1], "metrics are recorded once an SDK is set"
