"""Testing helpers for applications that use dynamoxy.

:func:`memory_client` returns a :class:`dynamoxy.Client` backed by an in-memory DynamoDB written
in Rust: the same semantics, limits, error codes and messages as DynamoDB (conditions,
transactions, indexes, paging, capacity), no network, deterministic and fast.

::

    async def test_signup() -> None:
        async with dynamoxy.testing.memory_client() as client:
            await client.create_tables(User)
            users = client.model(User)
            await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
            with pytest.raises(dynamoxy.UniqueConstraintError):
                await users.create(User(user_id="u2", email="a@example.com", name="Bob"))

Simulate failures with :func:`inject_fault` (throttling, unprocessed batch items, latency),
which returns a :class:`Fault` that counts the calls it affected, and Time to Live deletion with
:func:`purge_expired`. Several clients can share one :class:`MemoryStore`; :func:`create_tables`
(or ``memory_client(tables=...)``) creates tables without awaiting, and :func:`clear` empties
every table while keeping its definition, so tests can share the tables and start empty
(:func:`reset` deletes the tables too). :func:`snapshot` copies a store that was seeded once, for
each test to start from the same data, and :func:`restore` puts a store back to a snapshot.

:func:`load` writes model instances, and :func:`load_items` raw items, without awaiting, and
:func:`items` returns what a table holds, for assertions on what was stored. The pytest plugin
:mod:`dynamoxy.pytest_plugin` has fixtures made of these.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import difflib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Unpack

from dynamoxy._core import Fault, MemoryStore, operation_names
from dynamoxy.client import Client, RetryPolicy
from dynamoxy.errors import ResourceInUseError

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Mapping, Sequence

    from typing_extensions import TypedDict

    from dynamoxy.client import Credentials
    from dynamoxy.events import Event, LoggingConfig
    from dynamoxy.telemetry import Telemetry
else:
    from dynamoxy._utils import ClosedTypedDict as TypedDict

__all__ = [
    "ClientOptions",
    "Fault",
    "MemoryStore",
    "advance_time",
    "capture_events",
    "clear",
    "clear_faults",
    "create_tables",
    "inject_fault",
    "items",
    "load",
    "load_items",
    "memory_client",
    "pending_faults",
    "purge_expired",
    "reset",
    "restore",
    "set_time",
    "snapshot",
    "store_time",
]

_ERROR_CODES = {
    "throttling": "ProvisionedThroughputExceededException",
    "request_limit": "RequestLimitExceeded",
    "internal": "InternalServerError",
    "unavailable": "ServiceUnavailable",
    "conflict": "TransactionConflictException",
    "access_denied": "AccessDeniedException",
    "replicated_write_conflict": "ReplicatedWriteConflictException",
}

# DynamoDB's error codes (its API reference's common and operation errors, and those the AWS SDK
# reports): a code close to one of them but not one is a misspelling.
_KNOWN_CODES = frozenset(
    {
        *_ERROR_CODES.values(),
        "AccessDeniedException",
        "BackupInUseException",
        "BackupNotFoundException",
        "ConditionalCheckFailedException",
        "ContinuousBackupsUnavailableException",
        "DuplicateItemException",
        "ExpiredTokenException",
        "IdempotentParameterMismatchException",
        "IncompleteSignatureException",
        "InternalFailure",
        "InvalidRestoreTimeException",
        "InvalidSignatureException",
        "ItemCollectionSizeLimitExceededException",
        "LimitExceededException",
        "MissingAuthenticationTokenException",
        "PointInTimeRecoveryUnavailableException",
        "ResourceInUseException",
        "ResourceNotFoundException",
        "SerializationException",
        "ServiceUnavailableException",
        "TableAlreadyExistsException",
        "TableInUseException",
        "TableNotFoundException",
        "ThrottlingException",
        "TransactionCanceledException",
        "TransactionInProgressException",
        "UnrecognizedClientException",
        "ValidationException",
    }
)

# DynamoDB's rule for table names.
_TABLE_NAME = re.compile(r"[A-Za-z0-9_.-]{3,255}")


class ClientOptions(TypedDict, total=False, closed=True):
    """The options of :class:`dynamoxy.Client` that :func:`memory_client` passes on (all but ``store``).

    A type for ``**options``: checkers refuse a misspelled option or a value of the wrong type. It
    is closed (PEP 728): no other key is allowed, which ty also refuses only then.
    """

    region: str | None
    endpoint_url: str | None
    profile: str | None
    credentials: Credentials | None
    timeout: float | timedelta
    connect_timeout: float | timedelta
    max_connections: int | None
    connection_idle_timeout: float | timedelta
    retry: RetryPolicy | None
    table_prefix: str
    table_names: Mapping[str, str] | None
    consumed_capacity: Literal["NONE", "TOTAL", "INDEXES"]
    batch_concurrency: int
    batch_max_rounds: int
    slow_operation_threshold: float | timedelta | None
    telemetry: Telemetry | None
    logging: LoggingConfig | None
    event_buffer: int
    hook_tasks: int
    cursor_secret: str | bytes | Sequence[str | bytes] | None


def memory_client(
    *, store: MemoryStore | None = None, tables: Iterable[type[Any]] = (), **options: Unpack[ClientOptions]
) -> Client:
    """A client backed by an in-memory DynamoDB (a new :class:`MemoryStore` unless given).

    ``tables`` are model classes whose tables the client gets at once, without awaiting, as
    :func:`create_tables` creates them (with the client's ``table_prefix``), so that synchronous
    code (a plain pytest fixture, a cached factory) can set up a client::

        client = testing.memory_client(tables=(User, Order))

    Retries keep their default policy, with shorter delays so tests stay fast; pass ``retry=``
    to change it. Every other ``Client`` option is accepted.

    Raises:
        ResourceInUseError: A table of ``tables`` exists in the given ``store`` already.
    """
    options.setdefault(
        "retry", RetryPolicy(base_delay=0.001, max_delay=0.01, throttle_base_delay=0.001, throttle_max_delay=0.01)
    )
    client = Client(store=store if store is not None else MemoryStore(), **options)
    models = tuple(tables)
    if models:
        create_tables(client, *models)
    return client


def create_tables(target: Client | MemoryStore, *models: type[Any], exist_ok: bool = False) -> list[str]:
    """Creates the tables of ``models`` in an in-memory store at once, without awaiting.

    As ``await client.create_tables(*models)`` does (models sharing a table are merged, and Time
    to Live is enabled on their TTL attributes), but synchronous, and the tables are ``ACTIVE``
    with their indexes at once: for synchronous fixtures and factories. With a client, the tables
    get the client's physical names (``table_prefix``); with a store, their logical names.

    Example::

        store = testing.MemoryStore()
        testing.create_tables(store, User, Order)  # once, e.g. in a session fixture
        ...
        store.clear()  # between tests: empty tables, the same definitions

    Args:
        target: An in-memory client or store.
        models: Model classes.
        exist_ok: Skip tables that exist instead of raising ``ResourceInUseError``.

    Returns:
        The physical names of the tables created.

    Raises:
        ResourceInUseError: A table exists (unless ``exist_ok``).
        TypeError: ``target`` is not an in-memory client or store.
    """
    from dynamoxy.table import create_table_params, definitions_for

    store = _store(target)
    created: list[str] = []
    for definition in definitions_for(models):
        name = target.table(definition.name).physical_name if isinstance(target, Client) else definition.name
        try:
            store.create_table(**create_table_params(definition, name), ttl_attribute=definition.ttl_attribute)
        except ResourceInUseError:
            if not exist_ok:
                raise
            continue
        created.append(name)
    return created


def _store(target: Client | MemoryStore) -> MemoryStore:
    if isinstance(target, MemoryStore):
        return target
    if target.store is None:
        raise TypeError("this helper needs an in-memory client (dynamoxy.testing.memory_client())")
    return target.store


def load(target: Client | MemoryStore, *instances: object) -> None:
    """Writes model instances to the in-memory store, without awaiting.

    For synchronous fixtures, such as one that seeds a store for the whole session::

        client = testing.memory_client(tables=(User, Order))
        testing.load(client, User(user_id="u1", email="ada@example.com", name="Ada"), Order(...))

    Each instance is created as ``await client.model(type(instance)).create(instance)`` creates it,
    in the order given: validated, with its guard items, version, timestamps and hooks, and it can be
    saved afterwards as an instance that was read. With a store, tables have their logical names, as for
    :func:`create_tables`.

    The writes are requests like any other, so pending faults, middleware and events see them. They
    run on an event loop of their own in another thread, so it also works where an event loop is
    running, which waits meanwhile.

    Raises:
        TypeError: An argument is not an instance of a model, or ``target`` is not an in-memory client or store.
        ItemAlreadyExistsError: An item with the instance's key exists.
        UniqueConstraintError: A unique value is taken.
        ValidationError: An instance is invalid.
        ResourceNotFoundError: The table does not exist (:func:`create_tables`).
    """
    from dynamoxy.schema import schema_of

    store = _store(target)
    for instance in instances:
        schema_of(type(instance))  # before the first write: every argument is an instance of a model
    if not instances:
        return
    client = target if isinstance(target, Client) else memory_client(store=store)

    async def create() -> None:
        try:
            for position, instance in enumerate(instances):
                try:
                    await client.model(type(instance)).create(instance)
                except Exception as error:
                    if len(instances) > 1:
                        error.add_note(
                            f"testing.load: instance {position + 1} of {len(instances)}, of {type(instance).__name__}"
                        )
                    raise
        finally:
            while hooks := client.events.pending():  # async hooks of events, which end with this loop
                await asyncio.wait(hooks)

    # A thread, since this one may be running an event loop; the context, for what hooks read from it.
    with ThreadPoolExecutor(1, thread_name_prefix="dynamoxy-testing-load") as pool:
        pool.submit(contextvars.copy_context().run, asyncio.run, create()).result()


def load_items(target: Client | MemoryStore, table: str | type[Any], items: Iterable[Mapping[str, Any]]) -> None:
    """Puts raw items into a table of the in-memory store at once, without awaiting.

    For items as DynamoDB stores them: a fixture file, an export of a real table, items of an
    older version of a model. ``items`` are dicts as :func:`items` returns them; read those in DynamoDB's
    JSON with :func:`dynamoxy.from_wire`::

        exported = json.loads(Path("tests/data/users.json").read_text())
        testing.load_items(client, User, [dynamoxy.from_wire(item) for item in exported])

    Each item is checked as ``PutItem`` checks it (keys, types, 400 KB) and replaces a stored one with its
    key. Models are not involved: no validation, guard items or hooks, and no request is made.
    Items of a model with ``unique`` fields need their guard items among them, or use :func:`load`.

    Args:
        target: An in-memory client or store.
        table: Physical table name, or a model class (its table's name in ``target``).
        items: The items. All are written, or none when one is refused or two have the same key.

    Raises:
        ValidationError: An item is refused; the message says which.
        ResourceNotFoundError: The table does not exist.
    """
    _store(target).load(_table_name("load_items", target, table), items)


def items(target: Client | MemoryStore, table: str | type[Any]) -> list[dict[str, Any]]:
    """Every item of a table of the in-memory store as it is stored, without awaiting.

    For assertions on what was written rather than on what a model reads back: attribute names,
    stored formats, the items of every model of the table and the guard items of ``unique`` fields. No
    request is made, so no fault, event or cost is involved::

        await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
        stored = testing.items(client, User)
        assert {item["user_id"] for item in stored} == {"u1", "_unique#User#email#ada@example.com"}

    Args:
        target: An in-memory client or store.
        table: Physical table name, or a model class (its table's name in ``target``).

    Returns:
        The items, in the order a scan returns them (not by partition key).

    Raises:
        ResourceNotFoundError: The table does not exist.
    """
    return _store(target).items(_table_name("items", target, table))


def inject_fault(
    target: Client | MemoryStore,
    *,
    operation: str | None = None,
    table: str | type[Any] | None = None,
    error: str | None = None,
    message: str | None = None,
    unprocessed: bool = False,
    latency: float | None = None,
    lose_response: bool = False,
    refuse_connection: bool = False,
    times: int | None = 1,
    after: int = 0,
    throttling_reasons: Sequence[str] | None = None,
) -> Fault:
    """Makes the next ``times`` matching calls fail, wait, lose their response or skip batch items.

    The arguments are checked before anything is stored: a misspelt operation or error, a count
    below 1 or a table name DynamoDB would refuse raises ``ValueError`` with what to write, so a
    fault never waits for a call that cannot come. Faults belong to the store (every client
    sharing it meets them) and match in the order they were injected.

    Example::

        fault = testing.inject_fault(client, operation="PutItem", error="throttling", times=2)
        await users.put(user)  # retried twice, then written
        assert fault.triggered == 2 and not fault.pending

    Args:
        target: An in-memory client or store.
        operation: DynamoDB operation (``"PutItem"``); every operation when omitted.
            ``dynamoxy operations`` lists them.
        table: Physical table name, or a model class (its table's name in ``target``); every
            table when omitted. A call matches when it uses the table among others (a batch or
            transaction of several tables, a PartiQL statement on it); ``unprocessed=True`` then
            returns only that table's requests unprocessed. The table need not exist yet.
        error: A shortcut (``"throttling"``, ``"internal"``, ``"conflict"``, ...) or any
            DynamoDB error code. A ``"conflict"`` cancels a transaction, as in DynamoDB
            (``TransactionCanceledError``, with the reason ``TransactionConflict`` for its first
            operation on ``table``), and is a ``TransactionConflictError`` elsewhere.
        message: Error message.
        unprocessed: Batch operations return requests unprocessed: those of ``table`` when it is
            given (the others are processed), else every request.
        latency: Seconds to wait before the call runs.
        lose_response: The call runs, then its response is lost, as when a connection drops: the
            client sees a ``TransportError`` (and retries) although the write was applied.
        refuse_connection: The call fails before its request is sent, as when the connection is
            refused (or DNS, TLS or file descriptors fail): the client sees a ``TransportError``
            that sent nothing, so it retries every write, and nothing is applied.
        times: Number of calls affected, at least 1; ``None`` for every matching call until the
            fault is cancelled or cleared.
        after: Matching calls to let through first (a failure in the middle of a sequence).
        throttling_reasons: With ``error``: the ``ThrottlingReasons`` DynamoDB gives a throttling
            error (``["TableWriteKeyRangeThroughputExceeded"]``), which ``ThrottlingError.reasons``,
            ``request.throttled`` events and spans carry; each names ``table``'s ARN when it is given.

    Returns:
        The fault: ``triggered`` counts the calls it affected, ``pending`` tells whether it still
        waits for calls, and ``cancel()`` removes it.

    Raises:
        ValueError: An argument names something that does not exist or cannot match.
        TypeError: An argument has the wrong type, or ``target`` is not an in-memory client or store.
    """
    store = _store(target)
    _check_operation(operation)
    code = _error_code(error)
    table_name = None if table is None else _table_name("inject_fault", target, table)
    _check_count("times", times, minimum=1, optional=True)
    _check_count("after", after, minimum=0, optional=False)
    if isinstance(throttling_reasons, str):
        raise TypeError("inject_fault: throttling_reasons takes a list of reasons, not one string")
    return store.inject_fault(
        operation=operation,
        table=table_name,
        error_code=code,
        message=message,
        unprocessed=unprocessed,
        latency=latency,
        lose_response=lose_response,
        refuse_connection=refuse_connection,
        times=times,
        after=after,
        throttling_reasons=list(throttling_reasons) if throttling_reasons is not None else None,
    )


def _suggest(value: str, choices: Iterable[str]) -> str:
    close = difflib.get_close_matches(value, list(choices), n=1, cutoff=0.75)
    return f"; did you mean {close[0]!r}?" if close else "."


def _check_operation(operation: str | None) -> None:
    if operation is None:
        return
    if not isinstance(operation, str):
        raise TypeError(f"inject_fault: operation takes a DynamoDB operation name, not {type(operation).__name__}")
    names = operation_names()
    if operation not in names:
        raise ValueError(
            f"inject_fault: unknown operation {operation!r}{_suggest(operation, names)} "
            "Use a DynamoDB operation name such as 'PutItem' ('dynamoxy operations' lists them)."
        )


def _error_code(error: str | None) -> str | None:
    if error is None:
        return None
    if not isinstance(error, str):
        raise TypeError(f"inject_fault: error takes a shortcut or a DynamoDB error code, not {type(error).__name__}")
    if error in _ERROR_CODES:
        return _ERROR_CODES[error]
    if error in _KNOWN_CODES:
        return error
    # Any other DynamoDB error code (CamelCase) is taken as it is: DynamoDB has codes that differ
    # from known ones by little (GlobalTableNotFoundException). Anything else is a misspelt shortcut.
    choices = [*_ERROR_CODES, *_KNOWN_CODES]
    if re.fullmatch(r"[A-Z][A-Za-z0-9]+", error):
        return error
    shortcuts = ", ".join(repr(name) for name in _ERROR_CODES)
    raise ValueError(
        f"inject_fault: unknown error {error!r}{_suggest(error, choices)} "
        f"Use a shortcut ({shortcuts}) or a DynamoDB error code such as 'ValidationException'."
    )


def _table_name(caller: str, target: Client | MemoryStore, table: str | type[Any]) -> str:
    """The physical name of ``table`` (a name or a model class) in ``target``, checked for typical mistakes."""
    if isinstance(table, type):
        from dynamoxy.table import definitions_for

        definitions = definitions_for((table,))
        if not definitions:
            raise TypeError(f"{caller}: table takes a table name or a model class, not {table.__name__}")
        logical = definitions[0].name
        return target.table(logical).physical_name if isinstance(target, Client) else logical
    if not isinstance(table, str):
        raise TypeError(f"{caller}: table takes a table name or a model class, not {type(table).__name__}")
    if not _TABLE_NAME.fullmatch(table):
        raise ValueError(
            f"{caller}: {table!r} is not a DynamoDB table name (3 to 255 letters, digits, '_', '-' and '.')"
        )
    if (
        isinstance(target, Client)
        and target.table_prefix
        and not table.startswith(target.table_prefix)
        and table not in target.table_names.values()
    ):
        raise ValueError(
            f"{caller}: table {table!r} lacks the client's table_prefix {target.table_prefix!r}, so no call "
            f"of the client uses it: pass the physical name, client.table_name({table!r}), or the model class"
        )
    return table


def _check_count(name: str, value: int | None, *, minimum: int, optional: bool) -> None:
    if value is None and optional:
        return
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"inject_fault: {name} takes an int, not {type(value).__name__}")
    if value < minimum:
        what = (
            "at least 1 (or None for every matching call until cleared)"
            if optional
            else "0 or more matching calls to let through"
        )
        raise ValueError(f"inject_fault: {name} must be {what}, not {value}")


def pending_faults(target: Client | MemoryStore) -> list[Fault]:
    """The faults of the store that still wait for calls, in the order they match in.

    A test can check that nothing is left over (``assert not testing.pending_faults(client)``),
    since leftovers fire in later tests that share the store.
    """
    return _store(target).pending_faults()


def clear_faults(target: Client | MemoryStore) -> None:
    """Removes every pending fault of the store (their :class:`Fault` handles stop being pending)."""
    _store(target).clear_faults()


def clear(target: Client | MemoryStore) -> None:
    """Deletes every item of every table, and every backup, idempotency token and pending fault.

    The store's clock returns to the system clock (:func:`set_time`). The tables keep their keys,
    indexes and settings, so tests can share them and start empty.
    """
    _store(target).clear()


def reset(target: Client | MemoryStore) -> None:
    """Deletes every table, backup, idempotency token and pending fault of the store.

    Its clock returns to the system clock (:func:`set_time`).
    """
    _store(target).reset()


def snapshot(target: Client | MemoryStore) -> MemoryStore:
    """A copy of the store as it is now, independent of it in both directions.

    Seed a store once, and give each test a copy: a copy in the Rust core takes a fraction of the
    time that writing the items again does::

        @pytest.fixture(scope="session")
        def seeded() -> dynamoxy.MemoryStore:
            client = testing.memory_client(tables=(User, Order))
            asyncio.run(seed(client))
            return testing.snapshot(client)


        @pytest.fixture
        def client(seeded: dynamoxy.MemoryStore) -> dynamoxy.Client:
            return testing.memory_client(store=testing.snapshot(seeded))

    The copy holds the tables with their items, indexes, status and settings (Time to Live,
    streams, tags, point-in-time recovery and its history), the backups and the clock
    (:func:`set_time`), under the same names, region and account. Pending faults and the
    idempotency tokens of transactions stay behind. It is a :class:`MemoryStore` like any other:
    ``memory_client(store=...)`` opens a client of it, and :func:`restore` puts another store back
    to it.
    """
    return _store(target).snapshot()


def restore(target: Client | MemoryStore, snapshot: MemoryStore) -> None:
    """Puts the store back to a :func:`snapshot`, for the clients that already use it.

    For a client that outlives a test, such as the one an application makes as it is imported; a
    test that opens its own client can take a copy of the snapshot instead. The store then holds
    what the snapshot holds, and nothing else: tables created since are gone, its clock is the
    snapshot's, and its pending faults and idempotency tokens are dropped. The snapshot does not
    change, so it can be restored any number of times.

    The state changes at once: a request in flight is applied to the state before or to the
    restored one, never to some of each. A call of several requests (pages, large batches,
    retries) can meet both. Instances read before keep the version they read, so saving one that
    the restored store holds otherwise is refused, as after another writer's change.
    """
    _store(target).restore(snapshot)


def purge_expired(target: Client | MemoryStore, at: datetime | float | None = None) -> int:
    """Deletes expired items, as DynamoDB eventually does.

    Items whose TTL attribute is at or before ``at``, in tables with TTL enabled. ``at`` defaults
    to the store's clock when a test set it (:func:`set_time`, :func:`advance_time`), else to
    Python's ``time.time()``, so that it follows time-machine or freezegun as the timestamps of
    models do. Like DynamoDB, it leaves items whose TTL is more than five years before ``at``
    (``0``, or a date decades ago): those are never considered for expiry. Returns how many were
    deleted.

    Raises:
        ValueError: ``at`` is a naive ``datetime``.
    """
    store = _store(target)
    if at is None:
        moment = None if store.time_controlled else time.time()
    else:
        moment = _timestamp(at, "purge_expired") if isinstance(at, datetime) else at
    return store.purge_expired(moment)


def _timestamp(at: datetime, function: str) -> float:
    if at.utcoffset() is None:
        raise ValueError(
            f"{function}: naive datetimes are ambiguous; use timezone-aware values such as datetime.now(UTC)"
        )
    return at.timestamp()


def set_time(target: Client | MemoryStore, at: datetime | float | None) -> None:
    """Sets the in-memory store's clock to ``at``, where it stands until it is set again or moved.

    The memory backend reads it for every time it keeps (Time to Live purges, the ten minutes an
    idempotency token of a transaction lasts, point-in-time recovery, creation times), and the
    models of clients of the store take their ``created_at()``/``updated_at()`` timestamps from
    it, so one clock rules the test. ``None`` returns the store to the system clock.

    Example::

        testing.set_time(client, datetime(2030, 1, 1, tzinfo=UTC))
        await users.create(user)  # created_at: 2030-01-01
        testing.advance_time(client, timedelta(days=31))
        testing.purge_expired(client)  # what expired by 2030-02-01

    Raises:
        ValueError: ``at`` is a naive ``datetime``.
    """
    if isinstance(at, datetime):
        at = _timestamp(at, "set_time")
    _store(target).set_time(at)


def advance_time(target: Client | MemoryStore, seconds: float | timedelta) -> None:
    """Moves the in-memory store's clock forward (backward when negative).

    A clock set with :func:`set_time` stands still at its new time; the system clock moved by
    ``seconds`` keeps running. A transaction repeated with its token after
    ``advance_time(client, timedelta(minutes=10))`` is a new transaction, as in DynamoDB.
    """
    if isinstance(seconds, timedelta):
        seconds = seconds.total_seconds()
    _store(target).advance_time(seconds)


def store_time(target: Client | MemoryStore) -> datetime:
    """The in-memory store's current time (its clock: the system clock unless a test set it)."""
    return datetime.fromtimestamp(_store(target).time(), UTC)


@contextlib.contextmanager
def capture_events(client: Client, pattern: str = "*") -> Generator[list[Event]]:
    """Collects the events matching ``pattern`` emitted inside the block.

    Example::

        with capture_events(client, "request.*") as events:
            await users.put(user)
        assert [event.kind for event in events] == [...]
    """
    events: list[Event] = []
    unsubscribe = client.on(pattern, events.append)
    try:
        yield events
    finally:
        unsubscribe()
