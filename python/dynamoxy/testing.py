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

Simulate failures with :func:`inject_fault` (throttling, unprocessed batch items, latency) and
Time to Live deletion with :func:`purge_expired`. Several clients can share one
:class:`MemoryStore`; :func:`create_tables` (or ``memory_client(tables=...)``) creates tables
without awaiting, and ``store.clear()`` empties every table while keeping its definition, so
tests can share the tables and start empty (``store.reset()`` deletes the tables too).
"""

from __future__ import annotations

import contextlib
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from dynamoxy._core import MemoryStore
from dynamoxy.client import Client, RetryPolicy
from dynamoxy.errors import ResourceInUseError

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Sequence

    from dynamoxy.events import Event

__all__ = [
    "MemoryStore",
    "advance_time",
    "capture_events",
    "create_tables",
    "inject_fault",
    "memory_client",
    "purge_expired",
    "set_time",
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


def memory_client(*, store: MemoryStore | None = None, tables: Iterable[type] = (), **options: Any) -> Client:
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


def create_tables(target: Client | MemoryStore, *models: type, exist_ok: bool = False) -> list[str]:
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


def inject_fault(
    target: Client | MemoryStore,
    *,
    operation: str | None = None,
    table: str | None = None,
    error: str | None = None,
    message: str | None = None,
    unprocessed: bool = False,
    latency: float | None = None,
    lose_response: bool = False,
    refuse_connection: bool = False,
    times: int = 1,
    throttling_reasons: Sequence[str] | None = None,
) -> None:
    """Makes the next ``times`` matching calls fail, wait, lose their response or skip batch items.

    Args:
        target: An in-memory client or store.
        operation: DynamoDB operation (``"PutItem"``); every operation when omitted.
        table: Physical table name; every table when omitted. A call matches when it uses the
            table among others (a batch or transaction of several tables, a PartiQL statement
            on it); ``unprocessed=True`` then returns only that table's requests unprocessed.
        error: A shortcut (``"throttling"``, ``"internal"``, ``"conflict"``, ...) or any
            DynamoDB error code.
        message: Error message.
        unprocessed: Batch operations return requests unprocessed: those of ``table`` when it is
            given (the others are processed), else every request.
        latency: Seconds to wait before the call runs.
        lose_response: The call runs, then its response is lost, as when a connection drops: the
            client sees a ``TransportError`` (and retries) although the write was applied.
        refuse_connection: The call fails before its request is sent, as when the connection is
            refused (or DNS, TLS or file descriptors fail): the client sees a ``TransportError``
            that sent nothing, so it retries every write, and nothing is applied.
        times: Number of calls affected.
        throttling_reasons: With ``error``: the ``ThrottlingReasons`` DynamoDB gives a throttling
            error (``["TableWriteKeyRangeThroughputExceeded"]``), which ``ThrottlingError.reasons``,
            ``request.throttled`` events and spans carry; each names ``table``'s ARN when it is given.
    """
    code = _ERROR_CODES.get(error, error) if error is not None else None
    _store(target).inject_fault(
        operation=operation,
        table=table,
        error_code=code,
        message=message,
        unprocessed=unprocessed,
        latency=latency,
        lose_response=lose_response,
        refuse_connection=refuse_connection,
        times=times,
        throttling_reasons=list(throttling_reasons) if throttling_reasons is not None else None,
    )


def purge_expired(target: Client | MemoryStore, at: datetime | float | None = None) -> int:
    """Deletes expired items, as DynamoDB eventually does.

    Items whose TTL attribute is at or before ``at``, in tables with TTL enabled. ``at`` defaults
    to the store's clock when a test set it (:func:`set_time`, :func:`advance_time`), else to
    Python's ``time.time()``, so that it follows time-machine or freezegun as the timestamps of
    models do. Like DynamoDB, it leaves items whose TTL is more than five years before ``at``
    (``0``, or a date decades ago): those are never considered for expiry. Returns how many were
    deleted.
    """
    store = _store(target)
    if at is None:
        moment = None if store.time_controlled else time.time()
    else:
        moment = at.timestamp() if isinstance(at, datetime) else at
    return store.purge_expired(moment)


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
        if at.tzinfo is None:
            raise ValueError(
                "set_time: naive datetimes are ambiguous; use timezone-aware values such as datetime.now(UTC)"
            )
        at = at.timestamp()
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
