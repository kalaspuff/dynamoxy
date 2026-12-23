"""The cost ceiling of the probes that run in somebody's AWS account.

A :class:`Meter` is a middleware that stands before every request of a client. It reserves the most
that the call can cost, all of the client's attempts included, and refuses it (:class:`BudgetError`)
when what was spent, what is on its way and the reservation come to more than the :class:`Budget`.
An answered call is then charged with the capacity that DynamoDB reports, and a call without an
answer with all that was reserved for the attempts it may have made. So a budget holds whatever the
network, the retries and the library do; the budgets of several processes add up.
"""

from __future__ import annotations

import asyncio
import dataclasses
import threading
import time
from typing import TYPE_CHECKING, Any, Self

import dynamoxy

if TYPE_CHECKING:
    from collections.abc import Mapping

#: USD for a million on-demand write and read request units, and for a GB sent to the internet. The dearest
#: region's list prices on 2026-12-23 were 0.9375 and 0.1875 (São Paulo; eu-north-1: 0.67 and 0.1345), and
#: 0.15 for the traffic.
WRITE_PRICE, READ_PRICE, TRAFFIC_PRICE = 1.0, 0.2, 0.15

KB = 1024
_READS = frozenset({"GetItem", "BatchGetItem", "Query", "Scan", "TransactGetItems"})
_WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "TransactWriteItems"})
_CREATES = frozenset({"CreateTable", "RestoreTableFromBackup", "RestoreTableToPointInTime"})
_STATEMENTS = frozenset({"ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"})


#: Seconds without a call after which a client is no longer at work.
GAP = 5.0
#: What a call costs that is counted as a heavy one: write units, and bytes received.
HEAVY = (100, 500_000)
#: Seconds between two looks at what other calls have given back.
WAIT = 0.01


class BudgetError(Exception):
    """The next request could cost more than what is left: it was not sent."""


@dataclasses.dataclass
class Budget:
    """An amount of write and read request units, requests and bytes received."""

    writes: float = 0
    reads: float = 0
    requests: int = 0
    received: float = 0

    def __add__(self, other: Budget) -> Budget:
        return Budget(
            self.writes + other.writes,
            self.reads + other.reads,
            self.requests + other.requests,
            self.received + other.received,
        )

    def __mul__(self, times: float) -> Budget:
        return Budget(self.writes * times, self.reads * times, int(self.requests * times), self.received * times)

    def within(self, limit: Budget) -> bool:
        return (
            self.writes <= limit.writes
            and self.reads <= limit.reads
            and self.requests <= limit.requests
            and self.received <= limit.received
        )

    def share_of(self, limit: Budget) -> float:
        """How much of ``limit`` this is, by the part of it that is used up most."""
        parts = zip(dataclasses.astuple(self), dataclasses.astuple(limit), strict=True)
        return max((spent / most for spent, most in parts if most), default=0.0)

    @property
    def dollars(self) -> float:
        return (self.writes * WRITE_PRICE + self.reads * READ_PRICE) / 1e6 + self.received / 1e9 * TRAFFIC_PRICE

    def summary(self) -> dict[str, float]:
        return {
            "write_units": round(self.writes),
            "read_units": round(self.reads),
            "requests": self.requests,
            "received_mb": round(self.received / 1e6, 1),
            "usd": round(self.dollars, 4),
        }

    @classmethod
    def from_dict(cls, values: Mapping[str, Any]) -> Self:
        return cls(**values)


def size_of(value: Any) -> int:
    """About the bytes of a value in a request or an answer, never fewer than an item's size counts."""
    if isinstance(value, str | bytes | bytearray):
        return len(value) if isinstance(value, bytes | bytearray) or value.isascii() else len(value.encode())
    if isinstance(value, dict):
        return 3 + sum(size_of(name) + size_of(item) + 1 for name, item in value.items())
    if isinstance(value, list | tuple | set | frozenset):
        return 3 + sum(size_of(item) + 1 for item in value)
    return 21 if value is not None else 1


class Meter:
    """Holds a client to ``limit``.

    ``largest`` is the size in KB of the largest item of each table (by logical name): what a write that
    does not send the whole item can cost. ``indexed`` names the tables with a global index, whose entries
    are written too. ``pages`` is the size in KB that a query or scan of a table cannot reach, for the
    tables that never hold 1 MB (``""`` for every table): what one page can cost.
    """

    def __init__(
        self,
        client: dynamoxy.Client,
        limit: Budget,
        *,
        largest: Mapping[str, int] | None = None,
        default: int = 8,
        indexed: frozenset[str] = frozenset(),
        pages: Mapping[str, int] | None = None,
    ) -> None:
        self.limit = limit
        self.spent = Budget()
        #: What of it the heavy calls cost (:data:`HEAVY`).
        self.heavy = Budget()
        self.reserved = Budget()
        self.refused = 0
        #: The tables that it was asked to create, by their whole names, whatever became of the requests.
        self.tables: set[str] = set()
        #: For how many seconds calls were sent or on their way: without the gaps of more than :data:`GAP`.
        self.worked = 0.0
        #: For how many seconds calls waited, in all, for what others had set aside.
        self.waited = 0.0
        self._seen: float | None = None
        self._lock = threading.Lock()  # the network workload calls a client from two threads
        self._prefix = client.table_prefix
        self._attempts = client.retry.max_attempts
        self._largest = largest or {}
        self._default = default
        self._indexed = indexed
        self._pages = pages or {}
        client.use(self)

    def _logical(self, table: str) -> str:
        return table.removeprefix(self._prefix)

    def _write(self, table: str, sent: Any) -> float:
        """The write units of one item: of a put, what is sent or what it replaces, whichever is larger."""
        name = self._logical(table)
        kilobytes = max(size_of(sent) / KB, self._largest.get(name, self._default))
        # A changed index key deletes one entry and writes another.
        return (int(kilobytes) + 1) * (3 if name in self._indexed else 1)

    def estimate(self, request: dynamoxy.Request) -> Budget:
        """The most that one attempt of ``request`` can cost."""
        params, operation = request.params, request.operation
        one = Budget(requests=1, received=4 * KB)
        table = request.table or params.get("table_name") or ""
        if operation in ("Query", "Scan"):
            page = self._pages.get(self._logical(table), self._pages.get("", KB))
            return one + Budget(reads=page / (4 if params.get("consistent_read") else 8) + 1, received=page * 1.1 * KB)
        if operation == "GetItem":
            size = self._largest.get(self._logical(table), self._default)
            return one + Budget(reads=size / 4 + 1, received=size * KB)
        if operation in ("BatchGetItem", "TransactGetItems"):
            return self._reads(one, request)
        if operation in ("PutItem", "UpdateItem", "DeleteItem"):
            sent = {name: value for name, value in params.items() if name in ("item", "expression_attribute_values")}
            cost = self._write(table, sent)
            # The answer may hold the item, also the one that failed the condition.
            return one + Budget(writes=cost, received=cost * KB)
        if operation == "BatchWriteItem":
            if "requests" in params:
                cost = sum(self._write(name, item) for name, _, item in params["requests"])
                return one * (len(params["requests"]) // 25 + 1) + Budget(writes=cost)
            entries = [(name, item) for name, items in params["request_items"].items() for _, item in items]
            return one + Budget(writes=sum(self._write(name, item) for name, item in entries))
        if operation == "TransactWriteItems":
            cost = 0.0
            for item in params["transact_items"]:
                sent = {name: item[name] for name in ("item", "expression_attribute_values") if item.get(name)}
                cost += 2 * self._write(item["table_name"], sent)
            return one + Budget(writes=cost, received=cost / 2 * KB)
        if operation in _STATEMENTS:
            return one + Budget(writes=20, reads=140, received=1.4e6)
        return one  # the control plane costs nothing

    def _reads(self, one: Budget, request: dynamoxy.Request) -> Budget:
        if request.operation == "TransactGetItems":
            keys = [(item["table_name"], 1) for item in request.params["transact_items"]]
        else:
            keys = [(name, len(asked["keys"])) for name, asked in request.params["request_items"].items()]
        sizes = sum(self._largest.get(self._logical(name), self._default) * many for name, many in keys)
        count = sum(many for _, many in keys)
        # One answer of BatchGetItem holds 16 MB; twice the units for a transaction or a consistent read.
        return one * (count // 100 + 1) + Budget(reads=sizes / 4 + count, received=sizes * KB)

    def _charged(self, request: dynamoxy.Request, output: Any, estimate: Budget) -> Budget:
        """What an answered request cost, by DynamoDB's own count where it gives one."""
        reported = output.get("consumed_capacity") if isinstance(output, dict) else None
        reports = reported if isinstance(reported, list) else [reported] if reported else []
        received = size_of(output) if request.operation in _READS | _WRITES | _STATEMENTS else 1024
        if not reports:
            return dataclasses.replace(estimate, received=received)
        units = sum(report["capacity_units"] for report in reports)
        if request.operation in _READS:
            return Budget(reads=units, requests=1, received=received)
        if request.operation in _WRITES:
            return Budget(writes=units, requests=1, received=received)
        return Budget(writes=units, reads=units, requests=1, received=received)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        estimate = self.estimate(request)
        # A managed batch sends what was left again, in rounds, but pays only for what was processed.
        reservation = estimate * self._attempts
        while not self._reserve(request, reservation):
            await asyncio.sleep(WAIT)
            self.waited += WAIT
        charge = reservation
        try:
            response = await call_next(request)
            stats = response.stats
            failed = max(0, stats.attempts - stats.throttles - max(1, stats.requests))
            charge = self._charged(request, response.output, estimate) + estimate * failed
        except dynamoxy.ValidationError:
            charge = Budget(requests=1, received=KB)  # refused before anything was read or written
            raise
        except dynamoxy.ServiceError as error:
            throttles = error.throttles or 0
            charge = estimate * max(0, (error.attempts or 1) - throttles) + Budget(requests=throttles)
            raise
        else:
            return response
        finally:
            with self._lock:
                self.reserved += reservation * -1
                self.spent += charge
                if charge.writes >= HEAVY[0] or charge.received >= HEAVY[1]:
                    self.heavy += charge
                self._mark()

    def _reserve(self, request: dynamoxy.Request, reservation: Budget) -> bool:
        """Sets ``reservation`` aside; False when that has to wait for calls on their way, which cost less in the end.

        Raises:
            BudgetError: What was spent leaves no room for it.
        """
        with self._lock:
            if not (self.spent + reservation).within(self.limit):
                self.refused += 1
                raise BudgetError(f"{request.operation} was not sent: what is left of the budget may not be enough")
            if not (self.spent + self.reserved + reservation).within(self.limit):
                return False
            self.reserved += reservation
            self._mark()
            if request.operation in _CREATES:
                names = (request.params.get(name) for name in ("table_name", "target_table_name"))
                self.tables.update(name for name in (request.table, *names) if name)
            return True

    def _mark(self) -> None:
        now = time.monotonic()
        if self._seen is not None and now - self._seen <= GAP:
            self.worked += now - self._seen
        self._seen = now
