"""Nothing that dynamoxy tells holds a value, a key, a token, a cursor or a secret (docs/guides/security.md).

A taint test: every key, value, map key, token, cursor, credential and cursor secret holds a marker of its
own. Every public call that reads or writes items then runs, in each way that a call can end, and nothing that somebody
may log, trace or report may hold a marker: log records (at DEBUG), events, spans, metrics, collected records, warnings,
what the process prints, and the text, ``repr()``, notes and traceback of every error, with its causes.

The guide names what may hold them: attributes of errors (``.key``, ``.item``, ``.value``), which code asks for by
name, and the ``repr()`` of instances and pages, which this test does not take.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import itertools
import json
import logging
import os
import traceback
import typing
import warnings
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterator, Mapping
from decimal import Decimal
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Annotated, Any

import pydantic
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import dynamoxy
from dynamoxy import (
    ALL_FIELDS,
    Attr,
    Document,
    F,
    Model,
    PydanticModel,
    field,
    partition_key,
    sort_key,
    streams,
    testing,
)
from dynamoxy.schema import HookPoint
from tests.credential_sources import SECRET, SOURCES, Environment, FakeAws, FakeDynamoDB, Server, running

#: In every text marker; the number and the binary value have markers of their own.
MARK = "tAiNt"
NUMBER = 918273645546372819
BINARY = b"tAiNt-binary"

KEY, SORT, EMAIL, NAME, MAP_KEY, MAP_VALUE, ELEMENT, OTHER, TOKEN = (
    f"{MARK}-{kind}"
    for kind in ("key", "sort", "email@example.com", "name", "map-key", "map-value", "element", "other", "token")
)
CURSOR_SECRET = f"{MARK}-cursor-secret-of-more-than-32-bytes"
CREDENTIALS = dynamoxy.Credentials("AKIDEXAMPLE", f"{MARK}-secret-access-key", f"{MARK}-session-token")
#: The text markers as base64 at each of its three offsets (a cursor's, a binary value's).
_BASE64 = (
    base64.b64encode(b"\0" * n + MARK.encode()).decode()[-(-8 * n // 6) : 8 * (n + len(MARK)) // 6] for n in range(3)
)
MARKERS = (MARK, str(NUMBER), SECRET, *_BASE64)


class Address(Document):
    street: Attr[str]
    number: Attr[int] = field(default=0)


class Person(Model, table="taint-people"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(template="P#{name}")
    name: Attr[str] = field(max_length=60)
    email: Attr[str] = field(unique=True, max_length=60)
    count: Attr[int] = field(default=NUMBER)
    amount: Attr[Decimal] = field(default=Decimal(NUMBER) / 8)
    blob: Attr[bytes] = field(default=BINARY)
    tags: Attr[set[str]] = field(default_factory=lambda: {ELEMENT})
    scores: Attr[dict[str, int]] = field(default_factory=lambda: {MAP_KEY: NUMBER})
    json: Attr[dynamoxy.JsonValue] = field(default_factory=lambda: {MAP_KEY: [MAP_VALUE]})
    anything: Attr[Any] = field(default_factory=lambda: {MAP_KEY: NUMBER})
    address: Attr[Address | None] = field(default_factory=lambda: Address(street=NAME))
    version: Attr[str] = dynamoxy.version()


class Entry(Model, table="taint-entries", entity="entry"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    text: Attr[str] = field(default=NAME)
    count: Attr[int] = field(default=NUMBER)


class Card(PydanticModel, table="taint-cards"):
    pk: Annotated[str, dynamoxy.PartitionKey()]
    holder: str = pydantic.Field(default=NAME, max_length=60)
    limits: dict[str, int] = pydantic.Field(default_factory=lambda: {MAP_KEY: NUMBER})


FAST = 0.0001
LOGGING = dynamoxy.LoggingConfig(levels={"*": "debug"})
RETRY = dynamoxy.RetryPolicy(
    max_attempts=2, base_delay=FAST, max_delay=FAST, throttle_base_delay=FAST, throttle_max_delay=FAST
)
MODELS = (Person, Entry, Card)


class Sinks:
    """Everything told while a test runs: :meth:`check` looks for markers in it."""

    def __init__(self) -> None:
        self.told: list[tuple[str, str]] = []
        self.spans = InMemorySpanExporter()
        self.reader = InMemoryMetricReader()
        tracer_provider = TracerProvider()
        tracer_provider.add_span_processor(SimpleSpanProcessor(self.spans))
        self.telemetry = dynamoxy.Telemetry(
            tracer_provider=tracer_provider,
            meter_provider=MeterProvider(metric_readers=[self.reader]),
            record_expressions=True,
        )
        self.extra: set[str] = set()  # cursors, made as the test runs

    def tell(self, where: str, *texts: object) -> None:
        self.told.extend((where, text if isinstance(text, str) else repr(text)) for text in texts)

    def error(self, where: str, error: BaseException) -> None:
        """The text of ``error`` in each form a log or an error report holds it."""
        self.tell(where, str(error), repr(error), "".join(traceback.format_exception(error)))
        for name in ("errors", "cancellation_reasons", "failed", "error"):
            self.tell(f"{where} .{name}", getattr(error, name, None))
        for name in ("message", "code", "operation", "request_id"):
            self.tell(f"{where} .{name}", str(getattr(error, name, None)))

    def check(self) -> None:
        for span in self.spans.get_finished_spans():
            self.tell(f"span {span.name}", span.to_json())
        data = self.reader.get_metrics_data()
        if data is not None:
            self.tell("metrics", data.to_json())
        markers = (*MARKERS, *self.extra)
        found = {
            f"{where}: {text[max(0, text.find(marker) - 200) : text.find(marker) + 80]}"
            for where, text in self.told
            for marker in markers
            if marker in text
        }
        assert not found, f"{len(found)} tell a value:\n" + "\n".join(sorted(found)[:12])


class Handler(logging.Handler):
    """Tells of each log record: its text with its traceback, and its fields, as JSON formatters write them."""

    def __init__(self, sinks: Sinks) -> None:
        super().__init__(logging.DEBUG)
        self.sinks = sinks
        self.count = 0

    def emit(self, record: logging.LogRecord) -> None:
        self.count += 1
        self.sinks.tell(f"log {record.name}", self.format(record), vars(record))


@pytest.fixture
def sinks(caplog: pytest.LogCaptureFixture, capfd: pytest.CaptureFixture[str]) -> Iterator[Sinks]:
    sinks = Sinks()
    handler = Handler(sinks)
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="dynamoxy")
    logging.getLogger().addHandler(handler)
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            yield sinks
    finally:
        logging.getLogger().removeHandler(handler)
    assert handler.count, "nothing was logged: the test sees nothing"
    sinks.tell("warnings", *(str(warning.message) for warning in caught))
    sinks.tell("output", *capfd.readouterr())
    sinks.check()


def person(name: str = NAME, **values: Any) -> Person:
    fields: dict[str, Any] = {"pk": KEY, "name": name, "email": f"{name}-{EMAIL}", **values}
    return Person(**fields)


def entry(sort: str = SORT, **values: Any) -> Entry:
    return Entry(pk=KEY, sk=sort, **values)


PERSON_KEY = {"pk": KEY, "sk": f"P#{NAME}"}
ENTRY_KEY = {"pk": KEY, "sk": SORT}

type Call = Callable[[dynamoxy.Client], Awaitable[object]]


def calls(sinks: Sinks) -> dict[str, Call]:
    """Every public call that reads or writes items, on data that ``seed()`` wrote."""

    async def transaction(client: dynamoxy.Client) -> None:
        async with client.transaction(token=TOKEN) as tx:
            tx.create(person("tx-" + NAME))
            tx.update(Person.key(Person.pk.eq(KEY), Person.name.eq(NAME)), Person.count.add(1), model=Person)
            tx.check(Entry, ENTRY_KEY, Entry.text == NAME)
            tx.put_item("taint-entries", {"pk": KEY, "sk": f"{SORT}-tx"}, condition=F("text") != OTHER)

    async def transaction_deletes(client: dynamoxy.Client) -> None:
        async with client.transaction() as tx:
            tx.delete(await client.model(Entry).get_or_raise(Entry.pk.eq(KEY), Entry.sk.eq(SORT)))
            tx.delete_item("taint-entries", {"pk": KEY, "sk": f"{SORT}-1"}, condition=F("text") == NAME)

    async def batch_writer(client: dynamoxy.Client) -> None:
        async with client.batch_writer() as batch:
            await batch.put(entry(f"{SORT}-batch"))
            await batch.delete_item("taint-entries", ENTRY_KEY)

    async def change(client: dynamoxy.Client) -> None:
        loaded = await client.model(Person).get_or_raise(PERSON_KEY)
        loaded.count, loaded.tags = 1, {OTHER}
        await client.model(Person).save(loaded, condition=Person.email == f"{NAME}-{EMAIL}")
        await client.model(Person).refresh(loaded)

    async def rewrite(client: dynamoxy.Client) -> None:
        def transform(item: Person) -> Person:
            item.email = f"rewritten-{item.email}"
            return item

        await client.model(Person).rewrite(transform)

    async def pages(client: dynamoxy.Client) -> None:
        query = client.model(Entry).query(Entry.pk.eq(KEY)).where(Entry.sk.begins_with(SORT)).limit(1)
        page = await query.page()
        sinks.extra.update([page.cursor] if page.cursor else [])  # a sealed cursor holds no marker
        await query.after(page.cursor).page()

    return {
        "get": lambda c: c.model(Person).get(PERSON_KEY),
        "get_or_raise": lambda c: c.model(Person).get_or_raise(Person.pk.eq(OTHER), Person.name.eq(OTHER)),
        "exists": lambda c: c.model(Person).exists(PERSON_KEY),
        "batch_get": lambda c: c.model(Person).batch_get([PERSON_KEY, {"pk": OTHER, "sk": f"P#{OTHER}"}]),
        "transact_get": lambda c: c.transact_get(dynamoxy.Get(Person, Person.pk.eq(KEY), Person.name.eq(NAME))),
        "query": lambda c: c.model(Person).query(Person.pk.eq(KEY)).filter(Person.count == NUMBER).all(),
        "one": lambda c: c.model(Entry).query(Entry.pk.eq(OTHER)).one(),
        "too many": lambda c: c.model(Entry).query(Entry.pk.eq(KEY)).one(),
        "pages": pages,
        "project": lambda c: c.model(Person).query(Person.pk.eq(KEY)).project(Person.json["a"], Person.email).all(),
        "scan": lambda c: c.model(Person).scan().filter(Person.scores[MAP_KEY] == NUMBER).all(),
        "count": lambda c: c.model(Entry).count(Entry.pk.eq(KEY)),
        "create": lambda c: c.model(Person).create(person("new-" + NAME)),
        "create again": lambda c: c.model(Person).create(person(email=OTHER)),
        "create taken": lambda c: c.model(Person).create(person(OTHER, email=f"{NAME}-{EMAIL}")),
        "put": lambda c: c.model(Card).put(Card(pk=KEY)),
        "save": change,
        "update": lambda c: c.model(Person).update(
            PERSON_KEY, Person.scores[MAP_KEY].set(3), Person.email.set(OTHER), condition=Person.count == NUMBER
        ),
        "update refused": lambda c: c.model(Entry).update(ENTRY_KEY, Entry.count.add(1), condition=Entry.text == OTHER),
        "update with a token": lambda c: c.model(Entry).update(ENTRY_KEY, Entry.count.add(1), token=TOKEN),
        "patch": lambda c: c.model(Person).patch(PERSON_KEY, {"email": OTHER, "count": 4}, fields=ALL_FIELDS),
        "patch pydantic": lambda c: c.model(Card).patch({"pk": KEY}, {"holder": OTHER}, fields=[Card.holder]),
        "delete": lambda c: c.model(Person).delete(PERSON_KEY),
        "delete_many": lambda c: c.model(Person).delete_many([PERSON_KEY]),
        "batch_put": lambda c: c.model(Entry).batch_put([entry(f"{SORT}-{n}") for n in range(3)]),
        "batch_delete": lambda c: c.model(Entry).batch_delete([ENTRY_KEY]),
        "rewrite": rewrite,
        "verify_unique": lambda c: c.model(Person).verify_unique(),
        "repair_unique": lambda c: c.model(Person).repair_unique(),
        "transaction": transaction,
        "transaction deletes": transaction_deletes,
        "batch_writer": batch_writer,
        "table.get": lambda c: c.table("taint-entries").get(ENTRY_KEY),
        "table.put": lambda c: c.table("taint-entries").put(dict(ENTRY_KEY), condition=F("text") == OTHER),
        "table.update": lambda c: c.table("taint-entries").update(ENTRY_KEY, F("m").set({MAP_KEY: NUMBER})),
        "table.delete": lambda c: c.table("taint-entries").delete(ENTRY_KEY, return_old=True),
        "table.query": lambda c: c.table("taint-entries").query(F("pk") == KEY, F("sk").between(SORT, SORT)).all(),
        "table.batch_get": lambda c: c.table("taint-entries").batch_get([ENTRY_KEY]),
        "table.batch_write": lambda c: c.table("taint-entries").batch_write(puts=[ENTRY_KEY | {"n": NUMBER}]),
        "collection": lambda c: c.collection(Entry).query(Entry.pk.eq(KEY)).all(),
        "execute": lambda c: c.execute('SELECT * FROM "taint-entries" WHERE pk = ?', KEY),
        "batch_execute": lambda c: c.batch_execute(
            [("INSERT INTO \"taint-entries\" VALUE {'pk': ?, 'sk': ?}", [KEY, SORT])]
        ),
        "execute_transaction": lambda c: c.execute_transaction(
            [("INSERT INTO \"taint-entries\" VALUE {'pk': ?, 'sk': ?}", [KEY, SORT])], token=TOKEN
        ),
    }


def invalid_calls() -> dict[str, Call]:
    """Calls with values that are refused: of another type, out of range, malformed, too long or not text."""
    long, lone, nan = f"{MARK}" * 50, f"{MARK}\ud800", Decimal(f"NaN{NUMBER}")

    def people(client: dynamoxy.Client) -> dynamoxy.Repository[Person]:
        return client.model(Person)

    async def build(make: Callable[[], object]) -> None:
        make()

    async def write(client: dynamoxy.Client, token: str) -> None:
        async with client.transaction(token=token) as tx:
            tx.put(entry())

    found: dict[str, Call] = {}
    wrong: dict[str, dict[str, Any]] = {
        "name": {"long": long, "separator": f"{MARK}#x", "number": NUMBER, "lone surrogate": lone},
        "count": {"text": NAME, "fraction": Decimal(f"{NUMBER}.5"), "huge": NUMBER * 10**120, "nan": nan},
        "amount": {"text": NAME, "nan": nan, "nan text": f"NaN{NUMBER}", "signaling": Decimal(f"sNaN{NUMBER}")},
        "blob": {"text": NAME},
        "tags": {"text": NAME, "numbers": {NUMBER}, "lone surrogate": {lone}},
        "scores": {"text": {MAP_KEY: NAME}, "key": {NUMBER: 1}, "lone surrogate": {lone: 1}},
        "json": {"decimal": {MAP_KEY: nan}, "binary": {MAP_KEY: BINARY}, "deep": nested(5_000)},
        "anything": {"signaling": Decimal(f"sNaN{NUMBER}"), "object": {MAP_KEY: object()}, "deep": nested(5_000)},
        "address": {
            "unknown member": {"street": "s", "unknown": NAME},
            "wrong member": {"street": NUMBER},
            "missing member": {"number": NUMBER},
            "key": {NUMBER: NAME},
        },
    }
    for name, values in wrong.items():
        for kind, value in values.items():
            data, path = {name: value}, getattr(Person, name)
            found[f"construct {name}: {kind}"] = lambda c, data=data: people(c).put(person(**{"name": NAME, **data}))
            found[f"patch {name}: {kind}"] = lambda c, data=data: people(c).patch(PERSON_KEY, data, fields=ALL_FIELDS)
            found[f"set {name}: {kind}"] = lambda c, path=path, value=value: people(c).update(
                PERSON_KEY, path.set(value)
            )
            found[f"filter {name}: {kind}"] = lambda c, path=path, value=value: (
                people(c).scan().filter(path == value).all()
            )
    values = {"nan": nan, "infinite": float("inf"), "lone surrogate": lone, "object": {MAP_KEY: object()}}
    for kind, value in {**values, "huge": NUMBER * 10**120, "digits": Decimal(f"0.{NUMBER}{NUMBER}{NUMBER}")}.items():
        found[f"put {kind}"] = lambda c, value=value: c.table("taint-entries").put({**ENTRY_KEY, "v": value})
        found[f"put nested {kind}"] = lambda c, value=value: c.table("taint-entries").put(
            {**ENTRY_KEY, "v": {MAP_KEY: [value]}}
        )
        found[f"parameter {kind}"] = lambda c, value=value: c.execute(
            'SELECT * FROM "taint-entries" WHERE pk = ?', value
        )
        found[f"key {kind}"] = lambda c, value=value: c.table("taint-entries").get({"pk": KEY, "sk": value})
    cursor = base64.urlsafe_b64encode(json.dumps({"pk": {"S": OTHER}, "sk": {"X": SORT}}).encode()).decode()
    return {
        **found,
        "patch card": lambda c: c.model(Card).patch({"pk": KEY}, {"limits": {MAP_KEY: NAME}}, fields=ALL_FIELDS),
        "patch unlisted": lambda c: people(c).patch(PERSON_KEY, {"email": NAME, "count": NUMBER}, fields=[Person.tags]),
        "patch text": lambda c: people(c).patch(PERSON_KEY, NAME, fields=ALL_FIELDS),  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        "guard key": lambda c: c.model(Entry).delete({"pk": f"_unique#{MARK}", "sk": SORT}),
        "stored key": lambda c: people(c).get({"pk": KEY, "sk": SORT}),
        "missing key": lambda c: people(c).get({"pk": KEY}),
        "between": lambda c: c.model(Entry).query(Entry.pk.eq(KEY)).where(Entry.sk.between("z" + SORT, SORT)).all(),
        "between, by DynamoDB": lambda c: (
            c.table("taint-entries").query(F("pk") == KEY, F("sk").between("z" + SORT, SORT)).all()
        ),
        "cursor": lambda c: c.model(Entry).query(Entry.pk.eq(KEY)).after(cursor).all(),
        "cursor of text": lambda c: c.model(Entry).query(Entry.pk.eq(KEY)).after(NAME).all(),
        "cursor of a lone surrogate": lambda c: c.model(Entry).query(Entry.pk.eq(lone)).after(cursor).all(),
        "token": lambda c: write(c, TOKEN * 5),
        "token of bytes": lambda c: write(c, "é" * 20 + MARK),
        "token of a lone surrogate": lambda c: write(c, lone),
        "update token": lambda c: c.model(Entry).update(ENTRY_KEY, Entry.count.add(1), token=lone),
    }


def nested(depth: int) -> Any:
    value: Any = MAP_VALUE
    for _ in range(depth):
        value = [value]
    return value


async def seed(client: dynamoxy.Client) -> None:
    await client.model(Person).create(person())
    await client.model(Card).put(Card(pk=KEY))
    for sort in (SORT, f"{SORT}-1", f"{SORT}-2"):
        await client.model(Entry).put(entry(sort))


@contextlib.asynccontextmanager
async def memory(sinks: Sinks, **options: Any) -> AsyncGenerator[dynamoxy.Client]:
    """A client of an empty in-memory store that tells everything it can to ``sinks``."""
    client = testing.memory_client(
        tables=MODELS,
        telemetry=sinks.telemetry,
        credentials=CREDENTIALS,
        cursor_secret=CURSOR_SECRET,
        slow_operation_threshold=1e-9,
        retry=RETRY,
        logging=LOGGING,
        batch_max_rounds=2,
        **options,
    )
    client.on("*", lambda event: sinks.tell(f"event {event.kind}", event.message, dict(event.fields)))
    sinks.tell("client", client, client.credentials)
    async with client:
        yield client
    with pytest.raises(dynamoxy.ShutdownError) as closed:
        await client.model(Person).get(PERSON_KEY)
    sinks.error("closed", closed.value)


async def attempt(sinks: Sinks, client: dynamoxy.Client, named: Mapping[str, Call]) -> dict[str, BaseException | None]:
    """Runs calls one after the other, each on freshly seeded data, and tells ``sinks`` of their errors."""
    outcomes: dict[str, BaseException | None] = {}
    with dynamoxy.collect() as collected:
        for name, call in named.items():
            outcomes[name] = None
            try:
                result = await call(client)
                for part in result if isinstance(result, (list, tuple)) else ():
                    if isinstance(refused := getattr(part, "error", None), Exception):  # of a batch's statement
                        sinks.error(name, refused)
            except Exception as error:
                outcomes[name] = error
                sinks.error(name, error)
    sinks.tell("collected", *collected.records)
    sinks.tell("collected", collected.summary())
    return outcomes


def service_messages() -> dict[str, str]:
    """Messages in which DynamoDB quotes what it was sent."""
    return {
        "operand": (
            "Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be greater than or equal to "
            f"lower bound; lower bound operand: AttributeValue: {{S:{SORT}}}, upper bound operand: AttributeValue: "
            f"{{N:{NUMBER}}}"
        ),
        "token": (
            f"1 validation error detected: Value '{TOKEN}' at 'clientRequestToken' failed to satisfy constraint: "
            "Member must have length less than or equal to 36"
        ),
        "tokens": (
            "2 validation errors detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value "
            f"greater than or equal to 1; Value '{TOKEN}' at '{KEY}' at 'nextToken' failed to satisfy constraint: "
            "Member must have length greater than or equal to 1"
        ),
        "set": f"One or more parameter values were invalid: Input collection [{ELEMENT}, x] contains duplicates.",
        "number": f"The parameter cannot be converted to a numeric value: {NAME}",
        "signature": (
            "The request signature we calculated does not match the signature you provided. Check your AWS Secret "
            "Access Key and signing method. Consult the service documentation for details.\n\nThe Canonical String for "
            "this request should have been\n'POST\n/\n\ncontent-type:application/x-amz-json-1.0\nhost:h\n"
            f"x-amz-security-token:{CREDENTIALS.session_token}\n\ncontent-type;host\n0'"
        ),
    }


@contextlib.contextmanager
def fault(client: dynamoxy.Client, **options: Any) -> Generator[None]:
    """Every request fails as ``options`` say (:func:`dynamoxy.testing.inject_fault`)."""
    injected = testing.inject_fault(client, **options)
    try:
        yield
    finally:
        injected.cancel()


CODES = sorted({*testing._KNOWN_CODES, "SomethingNewException"})


async def test_calls_that_succeed(sinks: Sinks) -> None:
    for name, call in calls(sinks).items():
        async with memory(sinks) as client:
            await seed(client)
            outcomes = await attempt(sinks, client, {name: call})
        refusals = {
            "get_or_raise": dynamoxy.ItemNotFoundError,
            "one": dynamoxy.ItemNotFoundError,
            "too many": ValueError,
            "create again": dynamoxy.ItemAlreadyExistsError,
            "create taken": dynamoxy.UniqueConstraintError,
            "update refused": dynamoxy.ConditionalCheckFailedError,
            "table.put": dynamoxy.ConditionalCheckFailedError,
            "execute_transaction": dynamoxy.TransactionCanceledError,
        }
        expected = refusals.get(name)
        error = outcomes[name]
        assert error is None if expected is None else isinstance(error, expected), (name, error)


@pytest.mark.parametrize("part", range(4))
async def test_calls_with_refused_values(sinks: Sinks, part: int) -> None:
    named = dict(list(invalid_calls().items())[part::4])
    async with memory(sinks) as client:
        await seed(client)
        outcomes = await attempt(sinks, client, named)
    # Mistakes of the application's code may be a ValueError or TypeError; never one of a value's own (UnicodeError).
    matches_nothing = {"filter name: long", "filter name: separator"}  # a filter may compare with any text
    odd = {name: repr(error) for name, error in outcomes.items() if not isinstance(error, dynamoxy.DynamoxyError)}
    assert not {
        name: error
        for name, error in odd.items()
        if type(outcomes[name]) not in (ValueError, TypeError) and name not in matches_nothing
    }


@pytest.mark.parametrize("message", service_messages())
async def test_each_refusal_of_dynamodb(sinks: Sinks, message: str) -> None:
    named = calls(sinks)
    async with memory(sinks) as client:
        await seed(client)
        for code in CODES:
            with fault(client, error=code, message=service_messages()[message]):
                await attempt(sinks, client, named)


@pytest.mark.parametrize("kind", ["lose_response", "refuse_connection", "unprocessed", "latency"])
async def test_calls_without_an_answer(sinks: Sinks, kind: str) -> None:
    options: dict[str, Any] = {"timeout": 0.03} if kind == "latency" else {}
    for name, call in calls(sinks).items():
        async with memory(sinks, **options) as client:
            with contextlib.suppress(dynamoxy.DynamoxyError):
                await seed(client)
            with fault(client, **{kind: 60 if kind == "latency" else True}):
                await attempt(sinks, client, {name: call})


async def test_damaged_items(sinks: Sinks) -> None:
    """Stored items that no model can read, or that break a rule of theirs, for every call."""
    damage: dict[str, Any] = {
        "count": NAME,
        "amount": MAP_VALUE,
        "blob": NAME,
        "tags": [NUMBER],
        "scores": {MAP_KEY: MAP_VALUE},
        "address": {MAP_KEY: NAME},
        "email": NUMBER,
        "name": OTHER,
        "version": {MAP_KEY: 1},
        "sk": OTHER,
    }
    for name, value in damage.items():
        async with memory(sinks) as client:
            await seed(client)
            people = client.table("taint-people")
            stored = await people.get(PERSON_KEY)
            assert stored is not None
            await people.put({**stored, name: value})
            await attempt(sinks, client, calls(sinks))
            read = client.model(Person).query(Person.pk.eq(KEY))
            await attempt(sinks, client, {"query": lambda _, read=read: read.on_decode_error(skip).all()})


def skip(error: dynamoxy.ItemDecodeError, item: Mapping[str, Any]) -> None:
    """Skips an item that does not decode."""


@pytest.mark.parametrize("point", typing.get_args(HookPoint.__value__))
async def test_hooks_that_raise(sinks: Sinks, point: HookPoint) -> None:
    """Hooks that raise errors without values, on the instance that holds them, and event hooks that raise."""

    def of_an_application(*_: object) -> None:
        raise RuntimeError("the hook failed")

    def of_dynamoxy(*_: object) -> None:
        raise dynamoxy.DynamoxyError("the hook was refused")

    for hook in (of_an_application, of_dynamoxy):
        for name, call in calls(sinks).items():
            async with memory(sinks) as client:
                await seed(client)
                client.on("operation.*", of_an_application)
                for model in MODELS:
                    client.hook(point, model)(hook)
                await attempt(sinks, client, {name: call})


async def test_calls_cut_by_close(sinks: Sinks) -> None:
    """Calls in flight, and calls that start, while their client closes."""
    for name, call in calls(sinks).items():
        async with memory(sinks) as client:
            await seed(client)
            with fault(client, latency=0.005):
                running_call = asyncio.create_task(attempt(sinks, client, {name: call}))
                await asyncio.sleep(0.002)
                await client.close()
                await running_call


def test_stream_records(sinks: Sinks) -> None:
    odd: dict[str, str] = {}
    logging.getLogger("dynamoxy").debug("stream records are read without a client")
    keys = {"pk": {"S": KEY}, "sk": {"S": SORT}}
    good = {**keys, "text": {"S": NAME}, "count": {"N": str(NUMBER)}}
    images: dict[str, Any] = {
        "wrong type": {**good, "count": {"S": NAME}},
        "unknown type": {**good, "text": {MARK: NAME}},
        "bad number": {**good, "count": {"N": NAME}},
        "huge number": {**good, "count": {"N": f"{NUMBER}e999"}},
        "bad binary": {**good, "text": {"B": f"{MARK}!"}},
        "not a wire value": {**good, "text": NAME},
        "two types": {**good, "text": {"S": NAME, "N": str(NUMBER)}},
        "no key": {"text": {"S": NAME}},
        "text": NAME,
        "list": [NAME],
    }
    for kind, image in images.items():
        for changed in ({"NewImage": image, "Keys": keys}, {"Keys": image}, {"NewImage": good, "Keys": image}):
            for extra in ({}, {"eventName": 7}, {"ApproximateCreationDateTime": NAME}):
                record = {
                    "eventID": "1",
                    "eventName": extra.get("eventName", "INSERT"),
                    "eventSourceARN": "arn:aws:dynamodb:eu-north-1:1:table/taint-entries/stream/2026",
                    "dynamodb": {**changed, "SequenceNumber": "1", **extra},
                }
                try:
                    list(streams.changes({"Records": [record]}, Entry))
                except Exception as error:
                    sinks.error(f"stream {kind}", error)
                    odd.update({} if isinstance(error, dynamoxy.DynamoxyError) else {kind: repr(error)})

    assert not odd


class HostileDynamoDB(Server):
    """Answers every request with ``reply``, and keeps what it was sent."""

    reply: tuple[int, bytes] = (200, b"{}")

    def answer(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes] | None:
        self.requests.append(request.headers.get("x-amz-target") or request.path)
        return self.reply


def replies() -> dict[str, tuple[int, Any]]:
    item = {"pk": {"S": KEY}, "sk": {"S": SORT}}
    reasons = [{"Code": "ValidationError", "Message": m, "Item": item} for m in service_messages().values()]
    return {
        **{f"400 {name}": (400, {"__type": f"x#{name}", "message": text}) for name, text in service_messages().items()},
        "signature": (400, {"__type": "x#InvalidSignatureException", "message": service_messages()["signature"]}),
        "expired": (400, {"__type": "x#ExpiredTokenException", "message": "expired"}),
        "condition": (400, {"__type": "x#ConditionalCheckFailedException", "message": "no", "Item": item}),
        "cancelled": (
            400,
            {"__type": "x#TransactionCanceledException", "message": "no", "CancellationReasons": reasons},
        ),
        "duplicate item": (400, {"__type": "x#DuplicateItemException", "message": "no", "Item": item}),
        "500": (500, {"__type": "x#InternalServerError", "message": service_messages()["token"]}),
        "a proxy's page": (502, f"<html><body>{NAME}</body></html>".encode()),
        "cut": (200, json.dumps({"Item": item}).encode()[:-9]),
        "text": (200, NAME.encode()),
        "wrong types": (200, {"Item": NAME, "Items": {MAP_KEY: 1}, "Attributes": [NUMBER], "Responses": NAME}),
        "unknown types": (
            200,
            {"Item": {MAP_KEY: {MARK: NAME}}, "Items": [{MAP_KEY: {"N": NAME}}], "Attributes": {MAP_KEY: {"B": "!"}}},
        ),
        "bad numbers": (200, {"Item": {**item, "count": {"N": NAME}}, "Items": [{**item, "count": {"N": NAME}}]}),
        "other items": (200, {"Item": item, "Items": [item], "LastEvaluatedKey": {MAP_KEY: {"S": NAME}}, "Count": 1}),
        "unprocessed": (200, {"UnprocessedKeys": {OTHER: {"Keys": [item]}}, "UnprocessedItems": {OTHER: [{}]}}),
    }


@pytest.mark.parametrize("reply", replies())
async def test_answers_of_a_hostile_dynamodb(sinks: Sinks, reply: str) -> None:
    """The AWS adapter: errors that quote the request, pages of proxies and damaged answers."""
    status, content = replies()[reply]
    with running(HostileDynamoDB()) as server:
        server.reply = status, content if isinstance(content, bytes) else json.dumps(content).encode()
        async with dynamoxy.Client(
            region="eu-north-1",
            endpoint_url=server.url,
            credentials=CREDENTIALS,
            cursor_secret=CURSOR_SECRET,
            telemetry=sinks.telemetry,
            retry=RETRY,
            logging=LOGGING,
            batch_max_rounds=2,
        ) as client:
            sinks.tell("client", client)
            client.on("*", lambda event: sinks.tell(f"event {event.kind}", event.message, dict(event.fields)))
            outcomes = await attempt(sinks, client, calls(sinks))
    odd = {name: repr(e) for name, e in outcomes.items() if e and not isinstance(e, dynamoxy.DynamoxyError)}
    odd.pop("collection", None)  # a TypeError: an item without the attribute that the request filters by
    assert not odd
    assert server.requests


class OddAws(FakeAws):
    """Sources of credentials that answer with a secret where none belongs (``mode`` "garbage" and "odd")."""

    def answer(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes] | None:
        if self.mode == "garbage":
            return 200, SECRET.encode()
        if self.mode == "odd":
            wrong = {"AccessKeyId": [SECRET], "SecretAccessKey": SECRET, "Token": SECRET, "Expiration": SECRET}
            return 200, json.dumps({"Code": SECRET, "Message": SECRET, "roleCredentials": SECRET, **wrong}).encode()
        return super().answer(request, body)


#: Those whose source the SDK asks again for seconds when it is down; the others cover that answer.
_SLOW = {("instance", "down"), ("sso", "down"), ("missing-profile", "down"), ("pod-identity", "down")}


@pytest.mark.parametrize(
    ("source", "mode"),
    [pair for pair in itertools.product(SOURCES, ["ok", "down", "denied", "garbage", "odd"]) if pair not in _SLOW],
)
async def test_sources_of_credentials(
    sinks: Sinks, source: str, mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in list(os.environ):
        if name.startswith("AWS_") or name.lower().endswith("_proxy"):
            monkeypatch.delenv(name)
    scripts = {
        "down": f"import sys; print({SECRET!r}); print({SECRET!r}, file=sys.stderr); sys.exit(3)",
        "garbage": f"print({SECRET!r})",
        "odd": f'print(\'{{"Version": 1, "AccessKeyId": ["{SECRET}"], "SecretAccessKey": "{SECRET}"}}\')',
        "denied": f'print(\'{{"Version": "{SECRET}"}}\')',
    }
    with running(OddAws(lifetime=3600)) as aws, running(FakeDynamoDB()) as dynamodb:
        environment = Environment(monkeypatch.setenv, tmp_path / "home", aws)
        if source == "process":
            environment.use_process(scripts.get(mode))
        else:
            SOURCES[source](environment)
        aws.mode = mode
        async with dynamoxy.Client(
            region="eu-north-1", endpoint_url=dynamodb.url, telemetry=sinks.telemetry, retry=RETRY, logging=LOGGING
        ) as client:
            client.on("*", lambda event: sinks.tell(f"event {event.kind}", event.message, dict(event.fields)))
            outcomes = await attempt(sinks, client, {"get": lambda c: c.table("taint-entries").get(ENTRY_KEY)})
    assert (outcomes["get"] is None) == (mode == "ok"), outcomes
