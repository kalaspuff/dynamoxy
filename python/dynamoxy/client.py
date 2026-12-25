"""The :class:`Client`: the entry point of dynamoxy."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
import os
import threading
import time
import warnings
import weakref
from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Self, overload

from dynamoxy import _core, _utils
from dynamoxy._core import CoreClient, MemoryStore
from dynamoxy._tokens import UsedUpTokens
from dynamoxy._utils import LoopLocal, count, report_failure, request_identity, seconds, was_unneeded
from dynamoxy.errors import (
    AccessDeniedError,
    DynamoxyError,
    MissingTable,
    ResourceInUseError,
    ResourceNotFoundError,
    ThrottlingError,
    TransactionCanceledError,
    UnprocessedItemsError,
    ValidationError,
    WriteOutcomeUnknownError,
    cancellation_reasons,
    name_missing_table,
    unprocessed_items_error,
)
from dynamoxy.events import EventDispatcher, EventHook, EventKind, LoggingConfig
from dynamoxy.middleware import HookContext, HookRegistry, Middleware, Request, Response
from dynamoxy.query import cursor_keys
from dynamoxy.results import CallStats, ConsumedCapacity, MetricsSnapshot, OperationRecord, capacity_split
from dynamoxy.telemetry import Collector, Telemetry, TelemetryRecorder, active_collectors, collect

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence
    from types import TracebackType

    from dynamoxy.batch import BatchWriter
    from dynamoxy.collection import Collection
    from dynamoxy.repository import Repository
    from dynamoxy.schema import HookPoint
    from dynamoxy.table import Billing, Table, TableDefinition
    from dynamoxy.transactions import Get, Transaction

__all__ = [
    "Client",
    "ClientScope",
    "Credentials",
    "Deadline",
    "RetryPolicy",
    "current_client",
    "deadline",
    "set_default_client",
    "use",
]

_FORK_HOOK_REGISTERED = False

# Events taken from the core at a time; a call's events are all delivered, in such batches.
_DRAIN_BATCH = 1024

# The writes DynamoDB takes in one BatchWriteItem request.
BATCH_WRITE_LIMIT = 25

# Native methods that accept `return_consumed_capacity`.
_CAPACITY_METHODS = frozenset(
    {
        "get_item",
        "put_item",
        "update_item",
        "delete_item",
        "query",
        "scan",
        "batch_get_item",
        "batch_write_item",
        "batch_get",
        "batch_write",
        "transact_get_items",
        "transact_write_items",
        "execute_statement",
        "batch_execute_statement",
        "execute_transaction",
    }
)


_logger = logging.getLogger("dynamoxy")


def _register_fork_hook() -> None:
    global _FORK_HOOK_REGISTERED
    if not _FORK_HOOK_REGISTERED and hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_core._reset_after_fork)
        _FORK_HOOK_REGISTERED = True


@dataclass(frozen=True, slots=True)
class Credentials:
    """Static AWS credentials (prefer the default chain: environment, profiles, SSO, roles).

    Attributes:
        access_key_id: Access key id.
        secret_access_key: Secret access key (hidden in ``repr``).
        session_token: Session token of temporary credentials (hidden in ``repr``).
    """

    access_key_id: str
    secret_access_key: str
    session_token: str | None = None

    def __repr__(self) -> str:
        token = ", session_token='***'" if self.session_token else ""
        return f"Credentials(access_key_id={self.access_key_id!r}, secret_access_key='***'{token})"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """How failed requests are retried (throttling, 5xx errors, transaction conflicts, timeouts).

    Attributes:
        max_attempts: Attempts per request, the first included (1 disables retries; a
            managed batch still has its ``batch_max_rounds``).
        base_delay: Seconds (or a ``timedelta``) before the first retry; doubles each time, with
            full jitter. Stored as float seconds.
        max_delay: Longest delay between attempts, in seconds (or a ``timedelta``).
        retry_timeouts: Retry requests that timed out, lost their connection or got an answer
            that cannot be read. Such a write may have been applied already: transactions (with
            their idempotency token) and writes that apply once even when sent twice are sent
            again; other writes, and answers that the earlier attempt may have caused (a failed
            condition, old values), raise ``WriteOutcomeUnknownError``. When ``False``, nothing is
            sent again after such an attempt: writes raise ``WriteOutcomeUnknownError``, reads
            a retryable ``TransportError``, and batches ``UnprocessedItemsError``. The same goes for
            attempts that got no credentials because their source was slow or down: they sent
            nothing, and with ``False`` the first one raises a retryable ``CredentialsError``.
        total_timeout: Time limit of a call across all its attempts and delays, in seconds (or a
            ``timedelta``); ``None`` (the default) leaves only ``max_attempts`` and each
            attempt's ``timeout`` to bound it. No retry starts when its delay would end past the
            limit, and the last attempt's timeout is cut to the time left: the call raises its
            last attempt's error, or ``WriteOutcomeUnknownError`` for a write that may have been
            applied, as when the attempts run out. A managed batch (``batch_write``,
            ``batch_get``) is one call: its rounds end at the limit and leave what is left
            unprocessed.
        throttle_base_delay: Seconds (or a ``timedelta``) before the first retry after
            throttling, and before the second round of a managed batch's unprocessed items;
            doubles each time, with full jitter. Longer than ``base_delay``: a partition or table
            at its limit needs time, not another request at once.
        throttle_max_delay: Longest delay after throttling and between rounds of unprocessed
            items, in seconds (or a ``timedelta``).
        budget: Tokens of the client's retry budget, shared by all its calls (``None`` disables
            it; at least 14). A retry after throttling takes 5 tokens, one after a conflict with
            other writes of the same item or for want of valid credentials none, any other retry
            14 (a managed batch sending a failed request again in a new round too); a call that
            succeeds at once gives one back, one that succeeds after retries the tokens of its
            last retry that took any. When too few are left, calls stop retrying and raise their
            error (``request.gave_up`` with ``reason="retry_budget"``), so that an outage or heavy
            throttling is not multiplied by ``max_attempts``.
    """

    max_attempts: int = 4
    base_delay: float | timedelta = 0.05
    max_delay: float | timedelta = 5.0
    retry_timeouts: bool = True
    total_timeout: float | timedelta | None = None
    throttle_base_delay: float | timedelta = 1.0
    throttle_max_delay: float | timedelta = 20.0
    budget: int | None = 500

    def __post_init__(self) -> None:
        count(self.max_attempts, "max_attempts", hint=" (1 disables retries)")
        # Durations are kept as float seconds, as the core takes them.
        base_delay = seconds(self.base_delay, "base_delay", allow_zero=True)
        max_delay = seconds(self.max_delay, "max_delay", allow_zero=True)
        object.__setattr__(self, "base_delay", base_delay)
        object.__setattr__(self, "max_delay", max_delay)
        object.__setattr__(self, "total_timeout", seconds(self.total_timeout, "total_timeout", optional=True))
        throttle_base_delay = seconds(self.throttle_base_delay, "throttle_base_delay", allow_zero=True)
        throttle_max_delay = seconds(self.throttle_max_delay, "throttle_max_delay", allow_zero=True)
        object.__setattr__(self, "throttle_base_delay", throttle_base_delay)
        object.__setattr__(self, "throttle_max_delay", throttle_max_delay)
        if throttle_max_delay < throttle_base_delay:
            raise ValueError(
                f"throttle_max_delay ({throttle_max_delay}) must be >= throttle_base_delay ({throttle_base_delay})"
            )
        if self.budget is not None:
            count(
                self.budget,
                "budget",
                minimum=14,
                hint=" (the tokens of one retry after an error other than throttling; None disables the budget)",
            )
        if max_delay < base_delay:
            raise ValueError(f"max_delay ({max_delay}) must be >= base_delay ({base_delay})")

    @classmethod
    def none(cls) -> RetryPolicy:
        """One attempt per request (``batch_max_rounds=1`` also ends the rounds of a managed batch)."""
        return cls(max_attempts=1)

    def to_core(self) -> dict[str, Any]:
        """The core configuration (``RetryConfig`` in ``crates/dynamoxy-core/src/config.rs``)."""
        return {
            "max_attempts": self.max_attempts,
            "base_delay": self.base_delay,
            "max_delay": self.max_delay,
            "retry_timeouts": self.retry_timeouts,
            "total_timeout": self.total_timeout,
            "throttle_base_delay": self.throttle_base_delay,
            "throttle_max_delay": self.throttle_max_delay,
            "budget": self.budget,
        }


def _items_of(operation: str, params: Mapping[str, Any], output: Any) -> int:
    if not isinstance(output, dict):
        return 0
    if operation == "GetItem":
        return int(output.get("item") is not None)
    if operation in ("Query", "Scan"):
        return int(output.get("count", 0))
    if operation in ("PutItem", "UpdateItem", "DeleteItem"):
        return 1
    if operation == "BatchGetItem":
        found = output.get("items") or output.get("responses") or {}
        return sum(len(items) for items in found.values())
    if operation == "BatchWriteItem":
        requests = params.get("requests")
        if requests is not None:  # a managed batch: the writes made
            return len(requests) - len(output.get("unprocessed", ()))
        return sum(len(entries) for entries in params.get("request_items", {}).values())
    if operation == "TransactGetItems":
        return sum(item is not None for item in output.get("responses", ()))
    if operation == "TransactWriteItems":
        return len(params.get("transact_items", ()))
    if operation == "ExecuteStatement":
        return len(output.get("items", ()))
    if operation == "BatchExecuteStatement":
        return sum(response["item"] is not None for response in output.get("responses", ()))
    if operation == "ExecuteTransaction":
        return sum(item is not None for item in output.get("responses", ()))
    return 0


_PARTIQL = frozenset({"ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"})


#: Operations whose items are returned rows (``db.client.response.returned_rows``): reads, and
#: PartiQL ``SELECT`` statements. The items of writes are not rows.
_RETURNS_ROWS = frozenset({"GetItem", "Query", "Scan", "BatchGetItem", "TransactGetItems", *_PARTIQL})


def _returns_rows(operation: str, params: Mapping[str, Any]) -> bool:
    """Whether the items of a successful call are returned rows (a read, not a write)."""
    return operation in _RETURNS_ROWS and not _statement_writes(operation, params)


def _statement_writes(operation: str, params: Mapping[str, Any]) -> bool | None:
    """Whether a PartiQL request writes (``None`` for other operations): any statement but ``SELECT``."""
    if operation not in _PARTIQL:
        return None
    if operation == "ExecuteStatement":
        texts = [params.get("statement", "")]
    else:
        texts = [statement.get("statement", "") for statement in params.get("statements", ())]
    return any(not str(text).lstrip()[:6].upper().startswith("SELECT") for text in texts)


#: Operations whose ``ResourceNotFoundException`` means that a table they name does not exist
#: (others may be about an index, a backup or an ARN).
_TABLE_OPERATIONS = frozenset(
    {
        "GetItem",
        "PutItem",
        "UpdateItem",
        "DeleteItem",
        "Query",
        "Scan",
        "BatchGetItem",
        "BatchWriteItem",
        "TransactGetItems",
        "TransactWriteItems",
        "DescribeTable",
        "DeleteTable",
        "DescribeTimeToLive",
    }
)


#: Table operations whose missing table is no table to create: the advice is to check its name.
_TABLE_ADMIN_OPERATIONS = frozenset({"DescribeTable", "DeleteTable", "DescribeTimeToLive"})


def _tables_of(params: Mapping[str, Any]) -> list[str]:
    """The tables a batch or transaction names, in order (``table_name`` of one-table calls)."""
    names: list[str] = []
    if isinstance(params.get("table_name"), str):
        names.append(params["table_name"])
    names.extend(params.get("request_items", {}))
    names.extend(request[0] for request in params.get("requests", ()))
    names.extend(
        item["table_name"]
        for item in params.get("transact_items", ())
        if isinstance(item, dict) and isinstance(item.get("table_name"), str)
    )
    return list(dict.fromkeys(names))


def _unprocessed(method: str, output: Any) -> list[tuple[str, dict[str, Any]]]:
    """What a managed batch (``batch_write``, ``batch_get``) left unprocessed after every round."""
    if not isinstance(output, dict):
        return []
    if method == "batch_write":
        return [(kind, item) for _, kind, item in output.get("unprocessed", ())]
    if method == "batch_get":
        return [("get", key) for keys in output.get("unprocessed_keys", {}).values() for key in keys.get("keys", ())]
    return []


def _capacities(output: Any) -> list[ConsumedCapacity]:
    if not isinstance(output, dict):
        return []
    raw = output.get("consumed_capacity")
    if not raw:
        return []
    reports = raw if isinstance(raw, list) else [raw]
    return [ConsumedCapacity.from_core(report) for report in reports]


class Client:
    """Entry point of dynamoxy. Create one per process (after any ``fork()``) and share it.

    Nothing happens on construction: the client connects on first use or in ``async with``.
    Credentials and region come from the standard AWS chain unless given.

    Example::

        async with dynamoxy.Client(region="eu-west-1") as client:
            users = client.model(User)
            await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))

    Args:
        region: AWS region (default: from the environment or profile).
        endpoint_url: A DynamoDB-compatible endpoint (DynamoDB Local, MiniStack, VPC endpoint).
        profile: Named AWS profile (credentials and ``AWS_REGION`` of the environment win over it).
        credentials: Static credentials (default: the AWS credential chain, renewed ahead of its expiry).
        timeout: Time limit of one attempt of a request, connecting included (seconds or
            ``timedelta``; ``float("inf")``: no limit).
        connect_timeout: Time limit to establish a connection.
        max_connections: Requests the client has in flight at once, and so its HTTP connections
            (default 128; ``None``: no limit). An attempt takes a slot before its ``timeout``
            starts and waits for one when all are taken, for at most ``timeout`` (then the call
            raises a retryable ``TransportError`` that sent nothing, or the error of the attempt
            before) and never past ``total_timeout``; a wait of 100 ms or longer emits
            ``request.queued``.
        connection_idle_timeout: Seconds (or a ``timedelta``) an idle HTTP connection stays open
            for the next request (default 30). A connection idle for longer is closed rather than
            reused, as one a NAT, a load balancer or a frozen Lambda environment may have dropped.
        retry: Retry policy for throttling, server errors, conflicts and timeouts.
        table_prefix: Prefix added to every table name of models and ``client.table()``
            (``"prod-"``), to separate environments sharing an account.
        table_names: Explicit physical names for logical table names (overrides the prefix).
        consumed_capacity: Capacity reporting requested from DynamoDB: ``"TOTAL"`` (default;
            powers metrics, spans and ``collect()``), ``"INDEXES"`` or ``"NONE"``.
        batch_concurrency: Requests of one managed batch sent in parallel.
        batch_max_rounds: Rounds for unprocessed batch items before they are reported. A request of
            a ``batch_get()`` that read some of its keys counts as none: DynamoDB leaves
            keys of a request for more than 1 MB of a partition, or 16 MB in all.
        slow_operation_threshold: Requests slower than this emit ``request.slow`` (each one of a
            managed batch, not the batch).
        telemetry: OpenTelemetry settings (``None`` disables spans and OpenTelemetry metrics).
        logging: How events are logged (default: every event to ``dynamoxy.*`` loggers).
        event_buffer: Core events buffered for hooks before new ones are dropped.
        hook_tasks: Async event hooks running at once (one task per event and hook); past it,
            events are dropped for async hooks (``client.events.dropped_hooks`` counts them,
            and a warning is logged) rather than starting ever more tasks.
        store: Use this in-memory DynamoDB instead of AWS (see ``dynamoxy.testing``).
        cursor_secret: Seal the cursors of pages (``page.cursor``): encrypted and authenticated
            (AES-256-GCM-SIV under a key derived from the secret), bound to the query's table,
            index and partition, so that clients can neither read the key values in them nor
            forge or reuse them for another query; ``query.after()`` then refuses any other
            cursor with ``InvalidCursorError``. A random secret of at least 32 bytes
            (``secrets.token_urlsafe(32)``), or several: the first seals, all open (rotation).
            Default: unsealed cursors, base64url JSON of the key.
    """

    def __init__(
        self,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        profile: str | None = None,
        credentials: Credentials | None = None,
        timeout: float | timedelta = 10.0,
        connect_timeout: float | timedelta = 3.1,
        max_connections: int | None = 128,
        connection_idle_timeout: float | timedelta = 30.0,
        retry: RetryPolicy | None = None,
        table_prefix: str = "",
        table_names: Mapping[str, str] | None = None,
        consumed_capacity: Literal["NONE", "TOTAL", "INDEXES"] = "TOTAL",
        batch_concurrency: int = 4,
        batch_max_rounds: int = 8,
        slow_operation_threshold: float | timedelta | None = None,
        telemetry: Telemetry | None = Telemetry(),  # noqa: B008 - frozen dataclass
        logging: LoggingConfig | None = None,
        event_buffer: int = 10_000,
        hook_tasks: int = 1000,
        store: MemoryStore | None = None,
        cursor_secret: str | bytes | Sequence[str | bytes] | None = None,
    ) -> None:
        if endpoint_url is not None and "@" in endpoint_url.split("://", 1)[-1].split("/", 1)[0]:
            # Not the URL: it would show the credentials in the message, as the connect event would.
            raise ValueError(
                "endpoint_url must not hold credentials (user:password@): DynamoDB requests are signed with the "
                "client's AWS credentials, and the URL is logged"
            )
        if endpoint_url is not None and not endpoint_url.startswith(("http://", "https://")):
            raise ValueError(f"endpoint_url must start with http:// or https://, got {endpoint_url!r}")
        if endpoint_url is not None and (problem := _core.endpoint_problem(endpoint_url)) is not None:
            raise ValueError(f"endpoint_url {endpoint_url!r} cannot be used: {problem}")
        if consumed_capacity not in ("NONE", "TOTAL", "INDEXES"):
            raise ValueError(f"consumed_capacity must be 'NONE', 'TOTAL' or 'INDEXES', got {consumed_capacity!r}")
        if not isinstance(table_prefix, str):
            raise TypeError(f'table_prefix must be a str ("" for none), got {type(table_prefix).__name__}')
        if retry is not None and not isinstance(retry, RetryPolicy):
            raise TypeError(f"retry must be a RetryPolicy, got {type(retry).__name__}")
        count(batch_concurrency, "batch_concurrency")
        count(batch_max_rounds, "batch_max_rounds")
        count(event_buffer, "event_buffer")
        count(hook_tasks, "hook_tasks")
        if max_connections is not None:
            count(max_connections, "max_connections", hint=" (None removes the limit)")
        if store is not None and endpoint_url is not None:
            raise ValueError("pass either store= (in-memory DynamoDB) or endpoint_url=, not both")
        _register_fork_hook()
        self.region = region
        self.endpoint_url = endpoint_url
        self.profile = profile
        self.credentials = credentials
        self.timeout: float = seconds(timeout, "timeout")
        self.connect_timeout: float = seconds(connect_timeout, "connect_timeout")
        self.max_connections = max_connections
        self.connection_idle_timeout: float = seconds(connection_idle_timeout, "connection_idle_timeout")
        self.retry: RetryPolicy = retry if retry is not None else RetryPolicy()
        self.table_prefix = table_prefix
        self.table_names: dict[str, str] = dict(table_names or {})
        self.consumed_capacity = consumed_capacity
        self.batch_concurrency = batch_concurrency
        self.batch_max_rounds = batch_max_rounds
        self.slow_operation_threshold: float | None = seconds(
            slow_operation_threshold, "slow_operation_threshold", optional=True
        )
        self.telemetry = telemetry
        self.event_buffer = event_buffer
        self.hook_tasks = hook_tasks
        self.store = store
        # Derived keys only: the secret itself is not kept (and no repr shows the keys).
        self._cursor_keys = cursor_keys(cursor_secret) if cursor_secret is not None else ()
        self.events: EventDispatcher = EventDispatcher(logging, max_tasks=hook_tasks)
        self.events.on_change(self._update_event_filter)
        self.hooks: HookRegistry = HookRegistry()
        self._middleware: list[Middleware] = []
        self._used_up = UsedUpTokens()
        self._recorder = TelemetryRecorder(telemetry, region=region, endpoint=endpoint_url)
        self._core_client: CoreClient | None = None
        self._connect_lock = LoopLocal(asyncio.Lock)
        self._connect_guard = threading.Lock()
        self._key_attribute_cache: dict[tuple[str, str | None], tuple[str, ...]] = {}
        self._undescribed: set[str] = set()  # tables whose DescribeTable was denied
        self._models: dict[type[Any], Repository[Any]] = {}
        self._pump_task: asyncio.Task[None] | None = None
        # Warns and stops the pump when an entered client is collected without close().
        self._unclosed: weakref.finalize[..., Any] | None = None
        self._closed_metrics: MetricsSnapshot | None = None
        self._entered = 0
        self._closed = False
        self._closing = False

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        return self  # connections, not data: a deep copy of an instance that holds a client uses the same one

    def __repr__(self) -> str:
        target = "memory" if self.store is not None else (self.endpoint_url or self.region or "aws")
        return f"<dynamoxy.Client {target}>"

    def to_core(self) -> dict[str, Any]:
        """The core configuration (``ClientConfig`` in ``crates/dynamoxy-core/src/config.rs``)."""
        credentials = self.credentials
        return {
            "region": self.region,
            "endpoint_url": self.endpoint_url,
            "profile": self.profile,
            "access_key_id": credentials.access_key_id if credentials else None,
            "secret_access_key": credentials.secret_access_key if credentials else None,
            "session_token": credentials.session_token if credentials else None,
            "connect_timeout": self.connect_timeout,
            "timeout": self.timeout,
            "retry": self.retry.to_core(),
            "batch_max_rounds": self.batch_max_rounds,
            "batch_concurrency": self.batch_concurrency,
            "slow_operation_threshold": self.slow_operation_threshold or 0.0,
            "event_capacity": self.event_buffer,
            "max_connections": self.max_connections,
            "connection_idle_timeout": self.connection_idle_timeout,
        }

    # ---- lifecycle ------------------------------------------------------------------------

    @property
    def backend(self) -> Literal["memory", "aws"]:
        """``"memory"`` for in-memory clients, ``"aws"`` otherwise."""
        return "memory" if self.store is not None else "aws"

    async def connect(self) -> Self:
        """Connects now (otherwise the first operation does). Safe to call repeatedly."""
        await self._core()
        return self

    async def _core(self) -> CoreClient:
        if self._closed:
            raise _core.ShutdownError("this dynamoxy client is closed; create a new Client")
        core = self._core_client
        if core is not None:
            return core
        async with self._connect_lock.get():
            if self._closed:  # closed while this task waited for the lock
                raise _core.ShutdownError("this dynamoxy client is closed; create a new Client")
            current = self._core_client
            if current is not None:  # connected by another task of this loop meanwhile
                return current
            if self.store is not None:
                core = CoreClient.memory(self.to_core(), self.store)
            else:
                core = await CoreClient.connect(self.to_core())
            # The lock above is one per event loop: loops of other threads may connect at the
            # same time. The first core client stays; the others are closed unused.
            with self._connect_guard:
                # Not on a client that close() closed meanwhile (from another thread, or this
                # loop while the connection was made): it would never close this core client.
                # close() sets _closed under the same guard.
                closed = self._closed
                current = self._core_client
                won = current is None and not closed
                if won:
                    # Loops of other threads use it once it is published: it records the events
                    # hooks want from their first call on.
                    core.set_event_filter([kind.value for kind in self.events.wanted()])
                    self._core_client = core
            if not won:
                core.close()
                if closed or current is None:
                    raise _core.ShutdownError("this dynamoxy client is closed; create a new Client")
                return current
            core.set_event_filter([kind.value for kind in self.events.wanted()])  # hooks added meanwhile
            self.events.emit(
                EventKind.CLIENT_CONNECTED,
                f"connected to {'the in-memory DynamoDB' if self.store is not None else 'DynamoDB'}",
                {"backend": core.backend, "region": self.region or "", "endpoint": self.endpoint_url or ""},
            )
        # The core client installed above, not self._core_client, which a close() of another
        # thread (or a sync hook of client.connected) may have dropped since: a call on it then
        # gets the closed core client's ShutdownError, never an AssertionError.
        return core

    def _update_event_filter(self) -> None:
        core = self._core_client  # read once: close() of another thread may clear it
        if core is not None:
            core.set_event_filter([kind.value for kind in self.events.wanted()])

    async def __aenter__(self) -> Self:
        core = await self._core()
        self._entered += 1
        task = self._pump_task
        if task is None or task.done() or task.get_loop().is_closed():  # also a pump its ended loop left
            # The pump holds the client weakly: a client entered and dropped without close() is
            # collected (with a ResourceWarning), and its pump ends.
            task = asyncio.get_running_loop().create_task(_pump(weakref.ref(self), core), name="dynamoxy-events")
            self._pump_task = task
            if self._unclosed is not None:
                self._unclosed.detach()
            self._unclosed = weakref.finalize(self, _collected_unclosed, task)
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._entered -= 1
        if self._entered <= 0:
            await self.close()

    async def close(self) -> None:
        """Waits for async hooks, delivers the remaining events and refuses further calls.

        Calls made before it finish, retries included, also those whose request had not started
        yet; calls made after it raise ``ShutdownError``. Async hooks of this event loop that are still
        running may use the client until they finish (an ``operation.failed`` hook that writes an
        audit item, say): the client closes after them. A hook that calls ``close()`` itself is
        not waited for, and a ``close()`` while another one waits for hooks returns at once.

        A ``close()`` that is cancelled (``asyncio.timeout()``, a cancelled task) closes the
        client all the same, without waiting for the hooks any longer, and then raises the
        cancellation.
        """
        if self._closed or self._closing:
            return
        self._closing = True
        cancelled: asyncio.CancelledError | None = None
        try:
            # Deliver what the core buffered, and wait for the hooks it starts, until none is left.
            while True:
                if self._core_client is not None:
                    self._dispatch_buffered(self._core_client)
                pending = self.events.pending()
                if not pending:
                    break
                await asyncio.wait(pending)
        except asyncio.CancelledError as error:
            cancelled = error  # closed all the same: a cancelled shutdown must not leave the client open
        finally:
            self._closing = False
        with self._connect_guard:  # a connect of another thread installs no core client from now on
            self._closed = True
        if self._unclosed is not None:
            self._unclosed.detach()
            self._unclosed = None
        task, self._pump_task = self._pump_task, None
        if task is not None and not task.done():
            if task.get_loop() is asyncio.get_running_loop():
                task.cancel()
                try:
                    # wait() raises the caller's cancellation, never the pump's (suppressing
                    # CancelledError here swallowed the caller's, which asyncio.timeout() relies on).
                    await asyncio.wait([task])
                except asyncio.CancelledError as error:
                    cancelled = cancelled or error
            else:
                # The pump of another event loop (entered in an earlier asyncio.run()): a closed
                # loop cannot take the cancellation, and nothing here can wait for it.
                with contextlib.suppress(RuntimeError):
                    task.get_loop().call_soon_threadsafe(task.cancel)
        core = self._core_client
        if core is not None:
            self._dispatch_buffered(core)
            core.close()
            # Drop the core client, so that its HTTP connections close now rather than when the
            # pool's idle timeout ends them (calls in progress keep it until they finish).
            # metrics() keeps answering with the counters as they were.
            self._closed_metrics = MetricsSnapshot.from_core(core.metrics())
            self._core_client = None
        del core  # as in _perform(): the traceback of a cancelled close() keeps this frame
        self._models.clear()
        self.events.emit(EventKind.CLIENT_CLOSED, "client closed")
        if cancelled is not None:
            raise cancelled
        await self.events.drain()

    async def wait_for_hooks(self) -> None:
        """Waits for the async event hooks still running on this event loop (and those they start).

        Await it where an event loop ends while the client lives on: at the end of each AWS
        Lambda invocation that runs ``asyncio.run()`` with a module-level client, whose end would
        cancel the hooks (an ``operation.failed`` hook that writes an audit item). ``close()``
        waits for them too. Cancelling it does not cancel the hooks.
        """
        core = self._core_client  # read once: close() of another thread may clear it
        if core is not None:
            self._dispatch_buffered(core)
        del core  # as in _perform(): the traceback of a cancelled wait keeps this frame
        await self.events.drain()

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` was called."""
        return self._closed

    def _dispatch_raw(self, raw: list[tuple[str, str, dict[str, str]]]) -> None:
        if raw:
            self.events.dispatch(raw)

    def _report_dropped(self, core: CoreClient) -> None:
        dropped = core.take_dropped_events()
        if dropped:
            self.events.emit(
                EventKind.EVENTS_DROPPED,
                f"{dropped} events were dropped because the buffer was full",
                {"dropped": dropped, "event_buffer": self.event_buffer},
                isolated=True,  # reported by whichever call drains the buffer
            )

    def _dispatch_buffered(self, core: CoreClient) -> None:
        # Runs after every call too, so a call's events reach hooks before the call returns: all
        # of them, in batches (the buffer holds at most `event_buffer` events).
        while True:
            raw = core.drain_events(_DRAIN_BATCH)
            self._dispatch_raw(raw)
            if len(raw) < _DRAIN_BATCH:
                break
        self._report_dropped(core)

    # ---- extension points -----------------------------------------------------------------

    @overload
    def on[H: EventHook](self, pattern: str | EventKind) -> Callable[[H], H]: ...
    @overload
    def on(self, pattern: str | EventKind, hook: EventHook) -> Callable[[], None]: ...
    def on(self, pattern: str | EventKind, hook: EventHook | None = None) -> Any:
        """Calls ``hook`` for events matching ``pattern``.

        ``pattern`` is a kind such as ``"request.retry"`` or a glob such as ``"request.*"``. Works
        as a decorator; otherwise returns an unsubscribe function.

        Hooks may be sync or async; a failing hook emits ``hook.failed`` and never breaks a call.
        """
        if hook is None:

            def decorator(function: EventHook) -> EventHook:
                self.events.subscribe(pattern, function)
                return function

            return decorator
        return self.events.subscribe(pattern, hook)

    def use(self, middleware: Middleware) -> Callable[[], None]:
        """Adds middleware around every DynamoDB call (first added runs outermost).

        A call runs the middleware registered when it starts: adding or removing one (also from
        inside a middleware, or from another task) applies to calls that start afterwards.

        Returns:
            A function that removes it.
        """
        self._middleware.append(middleware)

        def remove() -> None:
            if middleware in self._middleware:
                self._middleware.remove(middleware)

        return remove

    def hook[F: Callable[[Any, HookContext], object]](
        self, point: HookPoint, model: type[Any] | None = None
    ) -> Callable[[F], F]:
        """Decorator registering a lifecycle hook for ``model`` (or every model).

        Points: ``before_save``, ``after_save``, ``before_update``, ``after_update``,
        ``before_delete``, ``after_delete`` and ``after_load``. The hook receives
        ``(instance, context)`` and may be sync or async (``after_load`` hooks must be sync).
        A dynamoxy error of a hook that runs after a write is raised as
        :class:`~dynamoxy.AfterHookError`: the write was applied.

        Example::

            @client.hook("before_save", User)
            def normalize(user: User, context: dynamoxy.HookContext) -> None:
                user.email = user.email.lower()
        """

        def decorator(function: F) -> F:
            self.hooks.add(point, function, model)
            return function

        return decorator

    def hook_context(self, operation: str, model: type[Any]) -> HookContext:
        """The context passed to client-level hooks."""
        return HookContext(operation=operation, model=model, client=self)

    # ---- calls ----------------------------------------------------------------------------

    def _utcnow(self) -> datetime:
        """The time of automatic timestamps: the in-memory store's clock when a test set it."""
        store = self.store
        if store is not None and store.time_controlled:
            return datetime.fromtimestamp(store.time(), UTC)
        return datetime.now(UTC)

    def table_name(self, logical: str) -> str:
        """The physical name of a logical table name (``table_names``, else ``table_prefix``)."""
        return self.table_names.get(logical, f"{self.table_prefix}{logical}")

    async def call(
        self,
        method: str,
        operation: str,
        *,
        table: str | None = None,
        model: type[Any] | None = None,
        **params: Any,
    ) -> Any:
        """Performs one native call through middleware, telemetry and events.

        Low-level: repositories and tables use it. ``method`` is a ``CoreClient`` method and
        ``params`` its keyword arguments.
        """
        if method in _CAPACITY_METHODS and "return_consumed_capacity" not in params:
            params["return_consumed_capacity"] = self.consumed_capacity
        if not self._middleware:
            output, _ = await self._perform(method, operation, table, model, params)
            return output
        if self._core_client is None or self._closed:
            await self._core()
        request = Request(operation=operation, method=method, table=table, params=params, model=model)
        # The chain as the call starts: middleware added or removed meanwhile (a one-shot
        # middleware removing itself, another task) applies to later calls only.
        response = await self._chain(tuple(self._middleware), 0, request)
        return response.output

    async def _chain(self, chain: tuple[Middleware, ...], index: int, request: Request) -> Response:
        if index < len(chain):
            return await chain[index](request, lambda next_request: self._chain(chain, index + 1, next_request))
        return await self._invoke(request)

    async def _invoke(self, request: Request) -> Response:
        output, stats = await self._perform(
            request.method, request.operation, request.table, request.model, request.params
        )
        return Response(output=output, stats=CallStats.from_core(stats))

    async def _perform(
        self, method: str, operation: str, table: str | None, model: type[Any] | None, params: dict[str, Any]
    ) -> tuple[Any, tuple[int, int, int, float]]:
        core = self._core_client
        try:
            if core is None or self._closed:
                core = await self._core()
            limit = _DEADLINE.get()
            if limit is not None:  # in a dynamoxy.deadline() block: the call ends by it
                core = core.with_deadline(max(0.0, limit[0] - time.monotonic()))
            if self._recorder.recording_tracer() is not None:
                return await self._perform_traced(core, method, operation, table, model, params)
            started = time.perf_counter()
            try:
                output, stats = await getattr(core, method)(**params)
            except DynamoxyError as error:
                if isinstance(error, ResourceNotFoundError):
                    self._name_missing_table(error, operation, table, model, params)
                self._failed(core, operation, table, model, started, error)
                raise
            except asyncio.CancelledError as error:
                if not was_unneeded(error):
                    self._record(functools.partial(_failure_record, operation, table, model, started, error))
                raise
            self._name_batch_error(output, operation, table, model, params)
            incomplete = _incomplete(method, output, stats)
            self._succeeded(core, operation, table, model, params, output, stats, incomplete)
            return output, stats
        finally:
            # The traceback of an error keeps this frame: one that an application keeps (a logger,
            # sys.last_exc) would keep the connections of a client it has closed since.
            del core

    async def _perform_traced(
        self,
        core: CoreClient,
        method: str,
        operation: str,
        table: str | None,
        model: type[Any] | None,
        params: dict[str, Any],
    ) -> tuple[Any, tuple[int, int, int, float]]:
        started = time.perf_counter()
        native = getattr(core, method)
        try:
            with self._recorder.span(operation, table, params) as span:
                try:
                    output, stats = await native(**params)
                except DynamoxyError as error:
                    if isinstance(error, ResourceNotFoundError):
                        self._name_missing_table(error, operation, table, model, params)
                    self._recorder.finish_span(
                        span, None, functools.partial(_failure_record, operation, table, model, started, error), error
                    )
                    self._failed(core, operation, table, model, started, error)
                    raise
                except asyncio.CancelledError as error:
                    if not was_unneeded(error):
                        self._recorder.cancel_span(span, error)
                        self._record(functools.partial(_failure_record, operation, table, model, started, error))
                    raise
                self._name_batch_error(output, operation, table, model, params)
                incomplete = _incomplete(method, output, stats)
                self._recorder.finish_span(
                    span,
                    output,
                    lambda: _success_record(operation, table, model, params, output, stats, incomplete),
                    incomplete,
                )
            self._succeeded(core, operation, table, model, params, output, stats, incomplete)
            return output, stats
        finally:
            del core, native  # as in _perform()

    def _outcome_unknown(self, message: str, *, table: str | None, operation: str = "TransactWriteItems") -> Exception:
        """The error of a write whose item could not be read to tell its outcome, reported as the core does."""
        self.events.emit(
            EventKind.REQUEST_OUTCOME_UNKNOWN,
            f"{operation}: {message}",
            {"operation": operation, "table": table or ""},
        )
        return WriteOutcomeUnknownError(message)

    def _name_batch_error(
        self, output: Any, operation: str, table: str | None, model: type[Any] | None, params: Any
    ) -> None:
        """Names the missing table in the error a managed batch returns with what it left (``output["error"]``)."""
        error = output.get("error") if isinstance(output, dict) else None
        if isinstance(error, ResourceNotFoundError):
            self._name_missing_table(error, operation, table, model, params)

    def _name_missing_table(
        self, error: ResourceNotFoundError, operation: str, table: str | None, model: type[Any] | None, params: Any
    ) -> None:
        """Names the table that does not exist in the error of an item, query or table call (see ``errors``)."""
        if operation not in _TABLE_OPERATIONS or getattr(error, "table", None) is not None:
            return
        try:
            self._rename_missing_table(error, operation, table, model, params)
        except Exception as failure:  # noqa: BLE001 - DynamoDB's own message stays
            report_failure("name the missing table", failure)

    def _rename_missing_table(
        self, error: ResourceNotFoundError, operation: str, table: str | None, model: type[Any] | None, params: Any
    ) -> None:
        names = [table] if table is not None else _tables_of(params)
        tables = [MissingTable(name, self._logical_name(name), model if len(names) == 1 else None) for name in names]
        check = "the client's region, endpoint_url and table_prefix"
        if self.store is not None:
            location, check = "in the client's in-memory store", "the client's table_prefix"
        elif self.endpoint_url is not None:
            location = f"at {self.endpoint_url}"
        elif endpoint := _configured_endpoint():
            location = f"at {endpoint}"
        else:
            region = self.region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
            location = f"in region {region}" if region else "in the client's region"
        name_missing_table(
            error,
            tables,
            location=location,
            table_prefix=self.table_prefix,
            check=check,
            create=operation not in _TABLE_ADMIN_OPERATIONS,
        )

    def _logical_name(self, physical: str) -> str | None:
        """The logical name that gives a physical table name (``table_names``, else ``table_prefix``)."""
        for logical, mapped in self.table_names.items():
            if mapped == physical:
                return logical
        prefix = self.table_prefix
        return physical.removeprefix(prefix) if prefix and physical.startswith(prefix) else None

    def _succeeded(
        self,
        core: CoreClient,
        operation: str,
        table: str | None,
        model: type[Any] | None,
        params: dict[str, Any],
        output: Any,
        stats: tuple[int, int, int, float],
        incomplete: UnprocessedItemsError | None,
    ) -> None:
        """Reports a call that was answered (``incomplete``: a managed batch that left items, a failed call)."""
        self._report(
            core,
            lambda: _success_record(operation, table, model, params, output, stats, incomplete),
            incomplete,
            returns_rows=incomplete is None and _returns_rows(operation, params),
        )

    def _failed(
        self,
        core: CoreClient,
        operation: str,
        table: str | None,
        model: type[Any] | None,
        started: float,
        error: DynamoxyError,
    ) -> None:
        self._report(core, functools.partial(_failure_record, operation, table, model, started, error), error)

    def _report(
        self,
        core: CoreClient,
        build: Callable[[], OperationRecord],
        error: DynamoxyError | None,
        *,
        returns_rows: bool = False,
    ) -> None:
        """Tells metrics, collectors and hooks of a call; whatever fails in it leaves the call's outcome alone.

        The record is only built when one of them wants it.
        """
        entry = self._record(build, returns_rows=returns_rows)
        try:
            self._dispatch_buffered(core)
            if self.events.wants(EventKind.OPERATION_SUCCEEDED if error is None else EventKind.OPERATION_FAILED):
                if entry is None:
                    entry = build()
                if error is None:
                    self._emit_succeeded(entry)
                else:
                    self._emit_failed(entry, error)
        except Exception as failure:  # noqa: BLE001 - see above
            report_failure("emit the events of a call", failure)

    def _record(self, build: Callable[[], OperationRecord], *, returns_rows: bool = False) -> OperationRecord | None:
        """Tells metrics and collectors of a call, and returns its record if one was built.

        All that a cancelled call reports: it emits no ``operation.failed``, as cancelling is no failure of DynamoDB's.
        """
        entry: OperationRecord | None = None
        try:
            if self._recorder.recording_metrics():
                entry = build()
                self._recorder.record_metrics(entry, returns_rows=returns_rows)
            collectors = active_collectors()
            if collectors:
                if entry is None:
                    entry = build()
                for collector in collectors:
                    collector.records.append(entry)
        except Exception as failure:  # noqa: BLE001 - telling of a call leaves its outcome alone
            report_failure("record a call", failure)
        return entry

    def _emit_succeeded(self, entry: OperationRecord) -> None:
        self.events.emit(
            EventKind.OPERATION_SUCCEEDED,
            f"{entry.operation} {entry.table or ''}".rstrip() + f" took {entry.duration * 1000:.1f} ms",
            _fields(entry),
        )

    def _emit_failed(self, entry: OperationRecord, error: DynamoxyError) -> None:
        fields = _fields(entry)
        reasons: list[str] = []
        if isinstance(error, ThrottlingError):
            reasons = [reason.reason for reason in error.reasons]
        elif isinstance(error, TransactionCanceledError):
            reasons = [reason.code for reason in cancellation_reasons(error)]
        if reasons:
            fields["reasons"] = ",".join(reasons)
        self.events.emit(
            EventKind.OPERATION_FAILED,
            f"{entry.operation} {entry.table or ''}".rstrip() + f" failed: {entry.error}",
            fields,
        )

    async def _key_attributes(self, table: str, index: str | None) -> tuple[str, ...]:
        """The key attributes of an index entry (table key, then index key) of a physical table.

        Dict-level reads use them to continue right after the last item of a page cut short by
        ``limit()``. Looked up once per table and index (``DescribeTable``).
        """
        cached = self._key_attribute_cache.get((table, index))
        if cached is not None:
            return cached
        from dynamoxy.results import TableDescription

        description = TableDescription.from_core(
            await self.call("describe_table", "DescribeTable", table=table, table_name=table)
        )
        names = [description.partition_key, *([description.sort_key] if description.sort_key else [])]
        if index is not None:
            found = description.indexes.get(index)
            if found is None:
                raise ValueError(f"table {table} has no index {index!r}")
            names += [name for name in (found.partition_key, found.sort_key) if name and name not in names]
        resolved = self._key_attribute_cache[(table, index)] = tuple(names)
        return resolved

    async def _repeated_key(self, requests: Sequence[tuple[str, str, Mapping[str, Any]]]) -> tuple[int, int] | None:
        """The positions of the first two writes of one key in a managed batch write, if any.

        DynamoDB refuses two writes of one key in a request, so a batch that is one request is
        left to it (``None``). In different requests it takes both, in no set order. Looks up the
        key attributes of each table once per client (``DescribeTable``); a table that the
        application may not describe is not checked.
        """
        if len(requests) <= BATCH_WRITE_LIMIT:
            return None
        cached: set[str] = set()
        keys: dict[str, tuple[str, ...]] = {}
        for table in dict.fromkeys(table for table, _, _ in requests):
            if table in self._undescribed:
                continue
            if (table, None) in self._key_attribute_cache:
                cached.add(table)
            try:
                keys[table] = await self._key_attributes(table, None)
            except ResourceNotFoundError:
                continue  # its writes say so, and the other tables' are made or reported as ever
            except AccessDeniedError as error:
                if error.code != "AccessDeniedException":  # an expired or invalid token: renewed credentials may ask
                    raise
                self._undescribed.add(table)
        seen: dict[tuple[str, Any], int] = {}
        for position, (table, _, item) in enumerate(requests):
            names = keys.get(table)
            if names is None or any(name not in item for name in names):
                continue  # DynamoDB refuses an item without its key
            identity = (table, tuple(request_identity(item[name]) for name in names))
            first = seen.setdefault(identity, position)
            if first != position:
                if table in cached:  # the table may have been made again since, with another key
                    self._key_attribute_cache.pop((table, None), None)
                    return await self._repeated_key(requests)
                return first, position
        return None

    # ---- factories ------------------------------------------------------------------------

    def model[M](self, model: type[M]) -> Repository[M]:
        """The typed operations of a model on this client.

        ``client.model(User)`` reads, queries and writes ``User`` items: ``get``, ``query``,
        ``create``, ``save``, ``update``, ``delete``, ... It is a plain
        :class:`dynamoxy.Repository`; subclass ``Repository[User]`` to add domain queries.
        The client builds it on first use, without I/O, and returns the same one afterwards, so
        calling it where you need it costs a dictionary lookup. ``User.create(client, ...)``,
        ``User.get(client, ...)`` and ``User.query(client, ...)`` go through it.

        Example::

            users = client.model(User)
            user = await users.get(User.user_id.eq("u1"))
            orders = await client.model(Order).query(Order.customer_id.eq("c1")).all()

        Raises:
            TypeError: ``model`` is not a dynamoxy model class, or not one stored in a table
                (abstract, or no ``table=``).
        """
        try:
            return self._models[model]
        except (KeyError, TypeError):  # not built yet, or not a class (instances are unhashable)
            pass
        return self._build_model(model)  # outside the handler: its errors carry no KeyError context

    def _build_model[M](self, model: type[M]) -> Repository[M]:
        if not isinstance(model, type):
            raise TypeError(
                f"client.model() takes a model class, such as client.model(User), got an instance of "
                f"{type(model).__name__}"
            )
        from dynamoxy.repository import Repository

        repository = Repository(self, model)
        if not self._closed:  # a closed client keeps nothing (its calls raise ShutdownError)
            self._models[model] = repository
        return repository

    def table(self, name: str) -> Table:
        """Dict-level access to a table by its logical name (prefix and mapping apply)."""
        from dynamoxy.table import Table

        return Table(self, name)

    # The overloads give mypy the union of the models; with ``*models: type[M]`` alone it infers
    # their common base class (pyright and pyrefly infer the union either way).
    @overload
    def collection[A, B](self, a: type[A], b: type[B], /) -> Collection[A | B]: ...
    @overload
    def collection[A, B, C](self, a: type[A], b: type[B], c: type[C], /) -> Collection[A | B | C]: ...
    @overload
    def collection[A, B, C, D](
        self, a: type[A], b: type[B], c: type[C], d: type[D], /
    ) -> Collection[A | B | C | D]: ...
    @overload
    def collection[A, B, C, D, E](
        self, a: type[A], b: type[B], c: type[C], d: type[D], e: type[E], /
    ) -> Collection[A | B | C | D | E]: ...
    @overload
    def collection[A, B, C, D, E, F](
        self, a: type[A], b: type[B], c: type[C], d: type[D], e: type[E], f: type[F], /
    ) -> Collection[A | B | C | D | E | F]: ...
    @overload
    def collection[M](self, *models: type[M]) -> Collection[M]: ...
    def collection(self, *models: type[Any]) -> Collection[Any]:
        """Queries over several models sharing a table (single-table design).

        Each item is decoded into its model by the type attribute.
        """
        from dynamoxy.collection import Collection

        return Collection(self, models)

    def transaction(self, *, token: str | None = None) -> Transaction:
        """A write transaction: all operations succeed or none.

        It commits when the ``async with`` block exits without an exception.

        Args:
            token: Idempotency token (``ClientRequestToken``, 1 to 36 characters, unique per logical
                operation across the account); generated when omitted. Retrying an identical
                transaction with the same token within 10 minutes does not apply it twice. DynamoDB keeps
                the token of a transaction it canceled as well: another transaction with it raises
                ``IdempotentParameterMismatchError``, which does not tell whether the first was applied
                (ADR 0056).

        Raises:
            ValueError: The token is empty or longer than 36 characters.
        """
        from dynamoxy.transactions import Transaction

        return Transaction(self, token=token)

    # Overloads type each item of up to six reads (``customer, order = await ...``).
    @overload
    async def transact_get[A](self, a: Get[A], /) -> tuple[A | None]: ...
    @overload
    async def transact_get[A, B](self, a: Get[A], b: Get[B], /) -> tuple[A | None, B | None]: ...
    @overload
    async def transact_get[A, B, C](
        self, a: Get[A], b: Get[B], c: Get[C], /
    ) -> tuple[A | None, B | None, C | None]: ...
    @overload
    async def transact_get[A, B, C, D](
        self, a: Get[A], b: Get[B], c: Get[C], d: Get[D], /
    ) -> tuple[A | None, B | None, C | None, D | None]: ...
    @overload
    async def transact_get[A, B, C, D, E](
        self, a: Get[A], b: Get[B], c: Get[C], d: Get[D], e: Get[E], /
    ) -> tuple[A | None, B | None, C | None, D | None, E | None]: ...
    @overload
    async def transact_get[A, B, C, D, E, F](
        self, a: Get[A], b: Get[B], c: Get[C], d: Get[D], e: Get[E], f: Get[F], /
    ) -> tuple[A | None, B | None, C | None, D | None, E | None, F | None]: ...
    @overload
    async def transact_get(self, *gets: Get[Any]) -> tuple[Any, ...]: ...
    async def transact_get(self, *gets: Get[Any]) -> tuple[Any, ...]:
        """Reads up to 100 items in one consistent snapshot (``TransactGetItems``).

        Example::

            customer, order = await client.transact_get(
                dynamoxy.Get(Customer, Customer.customer_id.eq("c1")),
                dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("o1")),
            )

        Returns:
            A tuple of one model instance per :class:`dynamoxy.Get`, in order: ``None`` where no
            item of its model has the key (none at all, another model's or a guard item, as for
            ``get()``).
        """
        from dynamoxy.transactions import transact_get

        return await transact_get(self, gets)

    def batch_writer(self, *, flush_size: int = 100) -> BatchWriter:
        """Buffers puts and deletes and writes them with managed batches (``async with``)."""
        from dynamoxy.batch import BatchWriter

        return BatchWriter(self, flush_size=flush_size)

    # ---- tables of models -----------------------------------------------------------------

    async def create_tables(
        self,
        *models: type[Any],
        billing: Billing | None = None,
        wait: bool = True,
        exist_ok: bool = False,
        stream: str | None = None,
        deletion_protection: bool = False,
        tags: Mapping[str, str] | None = None,
    ) -> list[str]:
        """Creates the tables of ``models`` (models sharing a table are merged).

        Also enables TTL on their TTL attributes and waits until the tables are active.

        Args:
            models: Model classes.
            billing: Billing mode (default on-demand).
            wait: Wait until each table is active. Tables with a TTL attribute are waited for
                anyway, since DynamoDB enables Time to Live on active tables only.
            exist_ok: Skip tables that exist instead of raising ``ResourceInUseError``, also tables
                that another writer creates at the same time (waited for with ``wait``). A
                skipped table without Time to Live gets the models' TTL attribute (what a
                ``create_tables()`` cut after ``CreateTable`` left off); nothing else is checked.
            stream: Enable a DynamoDB stream with this view type (``"NEW_AND_OLD_IMAGES"``, ...).
            deletion_protection: Turn on deletion protection.
            tags: Tags for every table.

        Returns:
            The physical names of the tables created.
        """
        from dynamoxy.table import definitions_for

        created: list[str] = []
        for definition in definitions_for(models):
            table = self.table(definition.name)
            if exist_ok and await table.exists():
                await _enable_missing_ttl(table, definition, wait=wait)
                continue
            try:
                await table.create_from(
                    definition,
                    billing=billing,
                    wait=wait,
                    stream=stream,
                    deletion_protection=deletion_protection,
                    tags=tags,
                )
            except ResourceInUseError as error:
                if not exist_ok or error.operation != "CreateTable":
                    raise
                # Another writer (a replica starting at the same time) created it since exists().
                if wait:
                    await table.wait_until_active()
                await _enable_missing_ttl(table, definition, wait=wait)
                continue
            created.append(table.physical_name)
        return created

    async def ensure_tables(self, *models: type[Any], billing: Billing | None = None, wait: bool = True) -> list[str]:
        """Creates missing tables, global secondary indexes and TTL settings.

        Indexes are added one at a time, as DynamoDB requires. Never deletes anything. A table
        that another writer creates at the same time (replicas starting together) is checked like
        an existing one.

        Returns:
            The physical names of the tables that were created or changed.

        Raises:
            TypeError: A table's key, the key of an index with the same name (their attributes
                or types) or the TTL attribute differs from the models, or an index projects
                fewer attributes than the models declare (none of them can change in place).
                Raised before that table is changed (tables earlier in the call may already
                be); an index that projects more is accepted.
        """
        from dynamoxy.table import definitions_for

        changed: list[str] = []
        for definition in definitions_for(models):
            table = self.table(definition.name)
            if not await table.exists():
                try:
                    await table.create_from(definition, billing=billing, wait=wait)
                except ResourceInUseError as error:
                    if error.operation != "CreateTable":
                        raise
                    # Another writer created it since exists(): check it like an existing table.
                    if wait:
                        await table.wait_until_active()
                else:
                    changed.append(table.physical_name)
                    continue
            if await table.sync_with(definition, wait=wait):
                changed.append(table.physical_name)
        return changed

    async def delete_tables(self, *models: type[Any], wait: bool = True, missing_ok: bool = True) -> None:
        """Deletes the tables of ``models``, also of models that disagree on how a table is defined."""
        from dynamoxy.table import models_by_table

        for name in models_by_table(models):
            await self.table(name).delete_table(wait=wait, missing_ok=missing_ok)

    async def list_tables(self) -> list[str]:
        """Every table name of the account and region (all pages)."""
        names: list[str] = []
        start: str | None = None
        while True:
            output = await self.call("list_tables", "ListTables", exclusive_start_table_name=start)
            names.extend(output["table_names"])
            start = output["last_evaluated_table_name"]
            if start is None:
                return names

    # ---- PartiQL --------------------------------------------------------------------------

    async def execute(self, statement: str, *parameters: Any, consistent: bool = False) -> list[dict[str, Any]]:
        """Runs a PartiQL statement (``?`` placeholders) and returns every item (all pages).

        Example::

            rows = await client.execute('SELECT * FROM "users" WHERE user_id = ?', "u1")
        """
        items: list[dict[str, Any]] = []
        token: str | None = None
        while True:
            output = await self.call(
                "execute_statement",
                "ExecuteStatement",
                statement=statement,
                parameters=list(parameters),
                consistent_read=consistent,
                next_token=token,
            )
            items.extend(output["items"])
            token = output["next_token"]
            if token is None:
                return items

    async def execute_transaction(
        self, statements: Sequence[tuple[str, Sequence[Any]]], *, token: str | None = None
    ) -> list[dict[str, Any] | None]:
        """Runs PartiQL statements as one transaction (all reads or all writes).

        Args:
            statements: ``(statement, parameters)`` pairs.
            token: Idempotency token, 1 to 36 characters (generated for writes when omitted).
        """
        from dynamoxy.transactions import check_token

        check_token(token)
        output = await self.call(
            "execute_transaction",
            "ExecuteTransaction",
            statements=[
                {"statement": statement, "parameters": list(parameters)} for statement, parameters in statements
            ],
            client_request_token=token,
        )
        return list(output["responses"])

    async def batch_execute(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> list[dict[str, Any]]:
        """Runs up to 25 PartiQL statements; each succeeds or fails on its own.

        Returns:
            One dict per statement: ``{"error": (code, message, item) | None, "table_name": ..., "item": ...}``.
        """
        output = await self.call(
            "batch_execute_statement",
            "BatchExecuteStatement",
            statements=[
                {"statement": statement, "parameters": list(parameters)} for statement, parameters in statements
            ],
        )
        return [dict(response) for response in output["responses"]]

    # ---- observability --------------------------------------------------------------------

    def metrics(self) -> MetricsSnapshot:
        """Counters kept by the core since the client connected (or :meth:`reset_metrics`).

        After :meth:`close`, the counters as they were when it closed.
        """
        if self._core_client is None:
            return self._closed_metrics or MetricsSnapshot(operations={}, in_flight=0, latency_buckets_ms=())
        return MetricsSnapshot.from_core(self._core_client.metrics())

    def reset_metrics(self) -> None:
        """Resets the counters of :meth:`metrics`, also those a closed client kept."""
        self._closed_metrics = None
        if self._core_client is not None:
            self._core_client.reset_metrics()

    @contextlib.contextmanager
    def collect(self) -> Generator[Collector]:
        """Collects every operation made in the block (see :func:`dynamoxy.collect`)."""
        with collect() as collector:
            yield collector


async def _enable_missing_ttl(table: Table, definition: TableDefinition, *, wait: bool) -> None:
    """Enables the Time to Live ``definition`` declares on an existing table that has none.

    For ``create_tables(exist_ok=True)``: a ``create_tables()`` cut after ``CreateTable`` (cancelled,
    or its process ended) leaves the table without it. A table with Time to Live on, also on
    another attribute, is left as it is (``ensure_tables()`` reports that); a table still being
    created is waited for only with ``wait``, since DynamoDB describes no Time to Live before.

    It never fails the startup that skipped the table: a role without ``DescribeTimeToLive`` or
    ``UpdateTimeToLive`` (a deploy role created the tables), or a table whose Time to Live is
    being disabled or was changed within the hour, is logged as a warning, for ``ensure_tables()``
    (or the deploy) to settle. Another writer enabling it meanwhile is no error.
    """
    if definition.ttl_attribute is None:
        return
    if (await table.describe()).status == "CREATING":
        if not wait:
            return
        await table.wait_until_active()
    try:
        if not (await table.time_to_live()).enabled:
            await table.enable_time_to_live(definition.ttl_attribute)
    except (AccessDeniedError, ValidationError) as error:
        if isinstance(error, ValidationError) and (await table.time_to_live()).enabled:
            return  # another writer (a replica starting together) enabled it meanwhile
        _logger.warning(
            "create_tables(exist_ok=True) left Time to Live of %s off (%s): run ensure_tables() to enable it",
            table.physical_name,
            type(error).__name__,
        )


# ---- the default client ----------------------------------------------------------------------
#
# Model calls without a client (``User.get(User.user_id.eq("u1"))``) take the innermost ``use()`` scope of the
# current context, else the process-wide default. The process-wide default is the one piece of
# global mutable state dynamoxy keeps on purpose (ADR 0029): one module-level reference, which
# assignments replace atomically, also on free-threaded Python.


_SCOPED: ContextVar[Client | None] = ContextVar("dynamoxy_client", default=None)
_default: Client | None = None


class ClientScope:
    """The context manager of :func:`dynamoxy.use`: model calls without a client use its client.

    Each ``use()`` call returns a scope of its own, to enter once.
    """

    __slots__ = ("_client", "_token")

    def __init__(self, client: Client) -> None:
        self._client = client
        self._token: Token[Client | None] | None = None

    def __repr__(self) -> str:
        return f"dynamoxy.use({self._client!r})"

    def __enter__(self) -> Client:
        if self._token is not None:
            raise RuntimeError("this dynamoxy.use() scope is active already: nest a new one, dynamoxy.use(client)")
        self._token = _SCOPED.set(self._client)
        return self._client

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        token, self._token = self._token, None
        if token is not None:
            _SCOPED.reset(token)


async def _pump(client: weakref.ref[Client], core: CoreClient) -> None:
    """Delivers the events of an entered client while calls are still running (retries, batch rounds).

    Events are only ever taken synchronously here and in ``Client._dispatch_buffered``, so their
    order is kept. It holds the client weakly, and ends once the client was collected.
    """
    try:
        while True:
            await core.wait_events(1.0)
            current = client()
            if current is None:
                return
            current._dispatch_buffered(core)
            del current
    except asyncio.CancelledError:
        current = client()
        if current is not None:
            current._dispatch_buffered(core)
        # The cancelled task keeps this frame in its traceback, and weakref.finalize keeps the task,
        # as does the traceback of a cancelled close().
        del current, core
        raise


def _collected_unclosed(task: asyncio.Task[None]) -> None:
    """A client entered with ``async with`` was collected without ``close()``: warn, stop its pump."""
    warnings.warn(
        "a dynamoxy client entered with 'async with' was collected without close(): its block never "
        "ended; close the client (await client.close()) when it is no longer used",
        ResourceWarning,
        stacklevel=2,
    )
    if not task.done():
        with contextlib.suppress(RuntimeError):  # its event loop is closed already
            task.get_loop().call_soon_threadsafe(task.cancel)


def use(client: Client) -> ClientScope:
    """A scope in which model calls without a client use ``client``.

    ``with dynamoxy.use(client):`` sets the client of model calls that pass none
    (``User.get(User.user_id.eq("u1"))``, ``User.query(...)``, ``User.create(...)``, the methods of instances no
    repository read or wrote), in the block and in the tasks created inside it: asyncio copies
    the context when it creates a task. Scopes nest (the innermost wins), concurrent tasks do
    not see each other's, and a client passed explicitly always wins. A thread started in the
    block does not see it unless it runs in a copy of the context: ``asyncio.to_thread`` copies
    it, and so does ``threading.Thread`` where ``sys.flags.thread_inherit_context`` is set (the
    default of free-threaded builds of Python 3.14 and later). Outside every scope,
    model calls fall back on :func:`set_default_client`. Instances read or written in the scope
    stay bound to ``client`` after it.

    It is a plain ``with``, which works in ``async`` code. It neither opens nor closes the
    client.

    Example::

        async with dynamoxy.Client(region="eu-west-1") as client:
            with dynamoxy.use(client):
                user = await User.get(User.user_id.eq("u1"))
                await User.create(user_id="u2", email="bo@example.com", name="Bo")

    Raises:
        TypeError: ``client`` is not a ``dynamoxy.Client``.
    """
    if not isinstance(client, Client):
        raise TypeError(f"dynamoxy.use() takes a dynamoxy.Client, got {type(client).__name__}")
    return ClientScope(client)


#: The deadline of the calls of a ``dynamoxy.deadline()`` block, in ``time.monotonic()`` seconds,
#: and the block's length (which a settling read gets again, see ``renewed_deadline``).
_DEADLINE: ContextVar[tuple[float, float] | None] = ContextVar("dynamoxy_deadline", default=None)


@contextlib.contextmanager
def renewed_deadline() -> Generator[None]:
    """In a ``dynamoxy.deadline()`` block, a deadline of the block's whole length again, from now.

    For the consistent read that settles a write whose outcome is unknown: like the read's own
    ``total_timeout`` after a write that ``total_timeout`` ended, it may take as long as the
    write could (so such a write takes up to twice the limit), rather than not be sent because
    the write's attempt was cut at the deadline.
    """
    current = _DEADLINE.get()
    if current is None:
        yield
        return
    token = _DEADLINE.set((time.monotonic() + current[1], current[1]))
    try:
        yield
    finally:
        _DEADLINE.reset(token)


class Deadline:
    """The context manager of :func:`dynamoxy.deadline`: calls in its block end by its deadline.

    Each ``deadline()`` call returns a block of its own, to enter once. The time starts when
    it is entered.
    """

    __slots__ = ("_at", "_seconds", "_token")

    def __init__(self, seconds: float) -> None:
        self._seconds = seconds
        self._at: float | None = None
        self._token: Token[tuple[float, float] | None] | None = None

    def __repr__(self) -> str:
        return f"dynamoxy.deadline({self._seconds})"

    @property
    def remaining(self) -> float | None:
        """The seconds left before the deadline (0 once it passed), or ``None`` before the block."""
        if self._at is None:
            return None
        # At most the block's length: (now + 30) - now can round to a hair above 30 when both
        # clock reads fall in one tick (Windows' monotonic clock ticks about every 15 ms).
        return min(self._seconds, max(0.0, self._at - time.monotonic()))

    @property
    def expired(self) -> bool:
        """Whether the deadline passed (``False`` before the block)."""
        return self._at is not None and time.monotonic() >= self._at

    def __enter__(self) -> Self:
        if self._token is not None:
            raise RuntimeError("this dynamoxy.deadline() block is active already: nest a new one")
        limit = (time.monotonic() + self._seconds, self._seconds)
        outer = _DEADLINE.get()
        if outer is not None and outer[0] < limit[0]:  # an outer block's earlier deadline holds
            limit = outer
        self._at = limit[0]
        self._token = _DEADLINE.set(limit)
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        token, self._token = self._token, None
        if token is not None:
            _DEADLINE.reset(token)


def deadline(seconds: float | timedelta) -> Deadline:
    """A block whose DynamoDB calls end within ``seconds``, as by ``RetryPolicy.total_timeout``.

    ``with dynamoxy.deadline(2.0):`` bounds every call that starts in the block, and in the
    tasks created inside it (asyncio copies the context): each call's last attempt is cut to the
    time left, no retry, wait for a ``max_connections`` slot or round of a managed batch starts
    past it, and the call raises the error it would raise at ``total_timeout``, with a
    ``request.gave_up`` event of ``reason="deadline"``: the last attempt's error after retries,
    a retryable ``TransportError`` for a call that was not sent or a read that got no answer,
    and ``WriteOutcomeUnknownError`` for a write whose last request may have been applied.
    Unlike ``asyncio.timeout()``, which cancels the task wherever it is, the error is classified
    and the operation's own steps (hooks, settling reads) see it rather than a cancellation.
    Blocks nest (the earliest deadline wins), the
    client's ``total_timeout`` still applies, and the waits of ``table.wait_until_active()``
    keep their own ``timeout``.

    Combine it with ``asyncio.timeout()`` a little later than the deadline for code that awaits
    other things too.

    Example::

        # The client has RetryPolicy(total_timeout=2.5); 0.5 s are left to answer.
        with dynamoxy.deadline(context.get_remaining_time_in_millis() / 1000 - 3):
            await Order.create(order_id="o1", total=10)

    Leave a margin of a ``total_timeout`` and the time to answer: the read that settles a write
    cut at the deadline runs after it, for at most the block's length or ``total_timeout``.
    Below 0, as the time left less a margin can be, the deadline has passed: no call is sent.

    Raises:
        ValueError: ``seconds`` is NaN or minus infinity.
    """
    left = seconds.total_seconds() if isinstance(seconds, timedelta) else seconds
    return Deadline(_utils.seconds(0.0 if left < 0 and math.isfinite(left) else left, "deadline", allow_zero=True))


def set_default_client(client: Client | None) -> None:
    """Sets the process-wide client of model calls that pass none, or clears it (``None``).

    The process-wide default applies where no :func:`use` scope is active, from any task, thread
    or event loop. Set it where the application creates its client (a web framework's lifespan,
    whose context does not reach request handlers), and clear it where the application closes
    the client. A client passed explicitly, and a ``use()`` scope, win over it.

    Example::

        client = dynamoxy.Client(region="eu-west-1")
        dynamoxy.set_default_client(client)
        user = await User.get(User.user_id.eq("u1"))
        ...
        dynamoxy.set_default_client(None)
        await client.close()

    Raises:
        TypeError: ``client`` is neither a ``dynamoxy.Client`` nor ``None``.
    """
    global _default  # the one process-wide default, on purpose (ADR 0029)
    if client is not None and not isinstance(client, Client):
        raise TypeError(f"dynamoxy.set_default_client() takes a dynamoxy.Client or None, got {type(client).__name__}")
    _default = client


def current_client() -> Client:
    """The client a model call without one would use: the innermost ``use()`` scope's, else the default.

    For what is not a model call: transactions, batch writers, collections and the dict-level
    table API take a client of their own.

    Example::

        async with dynamoxy.current_client().transaction() as tx:
            tx.create(User(user_id="u3", email="cy@example.com", name="Cy"))

    Raises:
        RuntimeError: No ``use()`` scope is active and no process-wide default is set.
    """
    client = _SCOPED.get()
    if client is None:
        client = _default
        if client is None:
            raise RuntimeError(
                "dynamoxy.current_client(): no client is set; set one with `with dynamoxy.use(client):` "
                "or `dynamoxy.set_default_client(client)`, or pass the client where it is needed"
            )
    return client


def _current() -> Client | None:
    """The client of model calls without one, or ``None`` when none is set."""
    client = _SCOPED.get()
    return client if client is not None else _default


def _configured_endpoint() -> str | None:
    """The endpoint that the environment gives the AWS SDK, for messages (without credentials in it)."""
    if os.environ.get("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "").lower() == "true":
        return None
    endpoint = os.environ.get("AWS_ENDPOINT_URL_DYNAMODB") or os.environ.get("AWS_ENDPOINT_URL")
    if not endpoint:
        return None
    scheme, separator, rest = endpoint.partition("://")
    authority, slash, path = rest.partition("/")
    return f"{scheme}{separator}{authority.rpartition('@')[2]}{slash}{path}"


def _incomplete(method: str, output: Any, stats: tuple[int, int, int, float]) -> UnprocessedItemsError | None:
    """The error of a managed batch that left items unprocessed, which its caller raises.

    The call is recorded as failed with it (collectors, metrics, ``operation.failed``, the span),
    although the response came back.
    """
    unprocessed = _unprocessed(method, output)
    if not unprocessed:
        return None
    output["stats"] = stats  # for the error its caller raises
    return unprocessed_items_error("keys" if method == "batch_get" else "writes", unprocessed, output)


def _success_record(
    operation: str,
    table: str | None,
    model: type[Any] | None,
    params: Mapping[str, Any],
    output: Any,
    stats: tuple[int, int, int, float],
    incomplete: UnprocessedItemsError | None = None,
) -> OperationRecord:
    read, write = capacity_split(operation, _capacities(output), writes=_statement_writes(operation, params))
    return OperationRecord(
        operation=operation,
        table=table,
        model=model.__name__ if model else None,
        duration=stats[3],
        attempts=stats[0],
        throttles=stats[1],
        requests=stats[2],
        read_capacity_units=read,
        write_capacity_units=write,
        items=_items_of(operation, params, output),
        error=None if incomplete is None else type(incomplete).__name__,
        timestamp=time.time(),
    )


def _failure_record(
    operation: str,
    table: str | None,
    model: type[Any] | None,
    started: float,
    error: DynamoxyError | asyncio.CancelledError,
) -> OperationRecord:
    """The record of a call that failed, or that was cancelled (whose attempts are unknown: one is assumed)."""
    failed = error if isinstance(error, DynamoxyError) else None
    duration = failed.duration if failed is not None else None
    return OperationRecord(
        operation=operation,
        table=table,
        model=model.__name__ if model else None,
        duration=duration if duration is not None else time.perf_counter() - started,
        attempts=(failed.attempts if failed is not None else None) or 1,
        throttles=getattr(error, "throttles", None) or 0,
        requests=getattr(error, "requests", None) or 1,
        read_capacity_units=0.0,
        write_capacity_units=0.0,
        items=0,
        error=(failed.code if failed is not None else None) or type(error).__name__,
        timestamp=time.time(),
    )


def _fields(entry: OperationRecord) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "operation": entry.operation,
        "duration_ms": round(entry.duration * 1000, 3),
        "attempts": entry.attempts,
    }
    if entry.table:
        fields["table"] = entry.table
    if entry.model:
        fields["model"] = entry.model
    if entry.read_capacity_units:
        fields["read_units"] = entry.read_capacity_units
    if entry.write_capacity_units:
        fields["write_units"] = entry.write_capacity_units
    if entry.items:
        fields["items"] = entry.items
    if entry.error:
        fields["error"] = entry.error
    return fields
