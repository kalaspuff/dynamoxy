"""What runs in the processes of ``scripts/probe_aws.py``: writers that keep a journal, and steady loads.

A :class:`Job` says which kind of process it is:

* ``contend`` writes versioned, unversioned, unique and single-table models, many tasks at once and some of
  the same items as other processes, and gives up on some calls (``asyncio.timeout()``, ``dynamoxy.deadline()``);
* ``tunnel`` does the same through :class:`tests.hostile.HostileTunnel`, which cuts its connections;
* ``slow`` writes a table with one read and one write unit provisioned;
* ``network`` runs the workload of ``tests/hostile_workload.py``, which knows what each of its tasks was told;
* ``latency`` and ``connections`` send a steady load, and measure it.

``probe_aws.py`` starts each with ``python scripts/probe_workload.py '<job as JSON>'``, kills some, and checks
the tables against the journals (``scripts/probe_ledger.py``). On the in-memory backend they are tasks instead.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import json
import os
import random
import re
import signal
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
for _path in (ROOT, ROOT / "scripts"):
    if str(_path) not in sys.path:  # for tests.hostile, and this directory when a test loads the script
        sys.path.append(str(_path))

import probe_ledger  # noqa: E402
from probe_budget import KB, Budget, BudgetError, Meter  # noqa: E402

import dynamoxy  # noqa: E402
from dynamoxy import Attr, GlobalIndex, Model, field, partition_key, sort_key  # noqa: E402

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

type Kind = Literal["contend", "tunnel", "slow", "network", "latency", "connections"]


# ---- models ------------------------------------------------------------------------------------


class Logged(Model, abstract=True):
    """An item that says which writes it holds (``scripts/probe_ledger.py``)."""

    pk: Attr[str] = partition_key()
    n: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)
    note: Attr[str | None] = field(default=None)


class Versioned(Logged, table="versioned"):
    version: Attr[str] = dynamoxy.version()


class Unversioned(Logged, table="unversioned"):
    pass


class Owned(Logged, table="owned"):
    """A unique handle and no version: only write ids and the conditions on what was read keep its writes apart."""

    handle: Attr[str] = field(unique=True)
    mark: Attr[str | None] = field(default=None)


class Named(Logged, table="named"):
    """Versioned, with a unique handle; its table has a stream."""

    handle: Attr[str] = field(unique=True)
    version: Attr[str] = dynamoxy.version()


class Slow(Logged, table="slow"):
    """As :class:`Named`, in the table with one read and one write unit."""

    handle: Attr[str] = field(unique=True)
    version: Attr[str] = dynamoxy.version()


class Customer(Model, table="shop", entity="Customer"):
    pk: Attr[str] = partition_key(template="C#{customer}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer: Attr[str]
    n: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)


class Order(Model, table="shop", entity="Order"):
    pk: Attr[str] = partition_key(template="C#{customer}")
    sk: Attr[str] = sort_key(template="O#{order}")
    customer: Attr[str]
    order: Attr[str]
    status: Attr[str]
    by: Attr[str] = field(template="S#{status}")
    n: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)

    by_status = GlobalIndex("by-status", partition_key=by, projection=dynamoxy.Projection.keys_only())


class Big(Model, table="large"):
    """Items near 400 KB."""

    pk: Attr[str] = partition_key()
    sk: Attr[int] = sort_key()
    n: Attr[int] = field(default=0)
    log: Attr[list[str]] = field(default_factory=list)
    blob: Attr[str]


class Sample(Model, table="steady"):
    """What the steady load reads and writes."""

    pk: Attr[str] = partition_key()
    sk: Attr[int] = sort_key()
    text: Attr[str]


ON_DEMAND: tuple[type[Any], ...] = (Versioned, Unversioned, Owned, Named, Customer, Order, Big, Sample)
JOURNALED = ("versioned", "unversioned", "owned", "named", "slow", "shop", "large")
UNIQUE = {"owned": "handle", "named": "handle", "slow": "handle"}
#: The size in KB that no item of a table reaches, for what a write can cost.
LARGEST = {"large": 400, "versioned": 12, "unversioned": 12, "owned": 6, "named": 3, "slow": 4, "shop": 2, "steady": 1}
#: The size in KB that no page of a table reaches, where that is less than 1 MB.
PAGES = {"shop": 200, "steady": 64}
INDEXED = frozenset({"shop"})
EPOCH = 15.0  # seconds that the items everybody writes are used, so that they stay small

#: Where the network workload keeps its tables, some of which are called as the ones above.
NETWORK = "net-"


# ---- a process's job -----------------------------------------------------------------------------


@dataclasses.dataclass
class Job:
    """What one process does, and with what."""

    name: str  # part of the ids of its writes: letters and digits, another one for each process
    kind: Kind
    target: str
    prefix: str
    seconds: float
    budget: Budget
    journal: str
    seed: str = "1"
    region: str | None = None
    endpoint: str | None = None
    secret: str = "a cursor secret for tests, 32 bytes or more"
    tasks: int = 12
    pause: float = 0.4  # seconds between the steps of a task, on average
    rate: float = 0.06  # the share of requests that the tunnel cuts
    large: bool = False  # whether one more task writes items near 400 KB

    @classmethod
    def from_json(cls, text: str) -> Job:
        values: dict[str, Any] = json.loads(text)
        values["budget"] = Budget(**values["budget"])
        return cls(**values)

    def to_json(self) -> str:
        return json.dumps(dataclasses.asdict(self))


def make_client(job: Job, store: dynamoxy.MemoryStore | None = None, **options: Any) -> dynamoxy.Client:
    """A client of the job's target; ``store`` is the in-memory one."""
    options = {
        "table_prefix": job.prefix,
        "cursor_secret": job.secret,
        "logging": dynamoxy.LoggingConfig(disabled=("*",)),
        "telemetry": None,
        **options,
    }
    if job.target == "memory":
        quick = {"base_delay": 0.002, "max_delay": 0.02, "throttle_base_delay": 0.002, "throttle_max_delay": 0.02}
        retry = options.pop("retry", None) or dynamoxy.RetryPolicy()
        return dynamoxy.testing.memory_client(store=store, retry=dataclasses.replace(retry, **quick), **options)
    if job.target != "aws":
        options |= {"endpoint_url": job.endpoint, "credentials": dynamoxy.Credentials("test", "test")}
    return dynamoxy.Client(region=job.region, **options)


def masked(text: str) -> str:
    """Without account and request ids, the names of IAM users and roles, and whose home directory it is."""
    text = text.replace(str(Path.home()), "~")
    text = re.sub(r"\barn:aws[\w-]*:(iam|sts)::[^\s\"'\\]*", "<identity>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b([A-Z0-9]{52}|[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12})\b", "<id>", text)


_CODE = re.compile(r"\b([A-Z][A-Za-z]+(?:Exception|Error|Exceeded|Conflict|InProgress|Unavailable))\b")
_NETWORK = {
    "reset": "connection reset",
    "close_notify": "connection closed",
    "closed": "connection closed",
    "no response": "timeout",
    "timeout": "timeout",
    "timed out": "timeout",
    "refused": "connection refused",
}


def reason_of(message: str) -> str:
    """Why a request was sent again, from the event's message: DynamoDB's code, or what the network did."""
    if codes := [code for code in _CODE.findall(message) if code != "TransactionCanceledException"]:
        return codes[0]
    if "[" in message and "TransactionCanceledException" in message:
        return "TransactionCanceled " + ",".join(sorted(set(re.findall(r"[A-Z]\w+", message.split("[", 1)[1]))))
    lower = message.lower()
    return next((name for sign, name in _NETWORK.items() if sign in lower), "other")


class Counts:
    """What a process met: retries by reason, throttling's reasons, errors."""

    def __init__(self) -> None:
        self.retries: collections.Counter[str] = collections.Counter()
        self.throttled: collections.Counter[str] = collections.Counter()
        self.gave_up: collections.Counter[str] = collections.Counter()
        self.events: collections.Counter[str] = collections.Counter()
        self.errors: collections.Counter[str] = collections.Counter()
        self.steps: collections.Counter[str] = collections.Counter()

    def watch(self, client: dynamoxy.Client) -> None:
        client.on("request.*", self._event)

    def _event(self, event: dynamoxy.Event) -> None:
        self.events[str(event.kind)] += 1
        fields = event.fields
        if event.kind == "request.retry":
            self.retries[f"{fields['operation']}: {reason_of(event.message)}"] += 1
        elif event.kind == "request.throttled":
            for reason in str(fields.get("reasons") or fields.get("code")).split(", "):
                self.throttled[f"{fields['operation']}: {reason.split(' ')[0]}"] += 1
        elif event.kind == "request.gave_up":
            self.gave_up[f"{fields['operation']}: {fields.get('reason')}"] += 1

    def summary(self) -> dict[str, dict[str, int]]:
        return {name: dict(counter.most_common()) for name, counter in vars(self).items()}


# ---- writers --------------------------------------------------------------------------------------


#: Errors that say that nothing was applied, and that an application meets without a mistake of its own.
REFUSED = (
    dynamoxy.ConditionalCheckFailedError,
    dynamoxy.ItemNotFoundError,
    dynamoxy.TransactionCanceledError,
    dynamoxy.TransactionConflictError,
    dynamoxy.ThrottlingError,
    dynamoxy.TransportError,
    dynamoxy.InternalServerError,
    dynamoxy.UnprocessedItemsError,  # of a batch_get(): the workload makes no batch writes
)


@dataclasses.dataclass
class Told:
    """How a call ended."""

    outcome: probe_ledger.Outcome
    result: Any = None
    error: BaseException | None = None
    unsure: bool = False  # whether an earlier attempt of the write may have been applied

    @property
    def again(self) -> bool:
        """Whether an application would make the same call again."""
        if isinstance(self.error, BudgetError):
            return False
        return self.outcome == "unknown" or bool(getattr(self.error, "retryable", False))


class Writer:
    """One task of a process: steps one after the other, each a few calls."""

    def __init__(self, crew: Crew, number: int) -> None:
        self.crew = crew
        self.client = crew.client
        self.ledger = crew.ledger
        self.random = random.Random(f"{crew.job.seed}/{crew.job.name}/{number}")
        self.name = f"{crew.job.name}{number}"
        self.serial = 0
        self.cuts = 0.1  # the share of calls that it gives up on
        self.orders: dict[str, set[str]] = collections.defaultdict(set)  # by customer: what was acknowledged
        self.large: dict[int, str] = {}  # the last write of each of its large items
        self.known: set[str] = set()

    # -- calls

    def op(self) -> str:
        self.serial += 1
        return f"{self.name}.{self.serial}"

    def problem(self, text: str) -> None:
        self.ledger.note("problem", masked(f"{self.name}: {text}"))

    async def call(self, what: str, make: Callable[[], Awaitable[Any]], *expected: type[Exception]) -> Told:
        """Awaits ``make()``, sometimes given up on, and says how it ended as its caller was told."""
        chance = self.random.random()
        limit = self.crew.cut * self.random.random() ** 2
        try:
            if chance < self.cuts / 2:
                async with asyncio.timeout(limit):
                    result = await make()
            elif chance < self.cuts:
                with dynamoxy.deadline(limit):
                    result = await make()
            else:
                result = await make()
        except TimeoutError as error:
            return self._ended(what, Told("unknown", error=error))
        except BudgetError as error:
            # A call may have sent a request before the one that was refused.
            return self._ended(what, Told("unknown", error=error))
        except (
            dynamoxy.WriteOutcomeUnknownError,
            dynamoxy.IdempotentParameterMismatchError,
            dynamoxy.TransactionInProgressError,  # an earlier attempt with its token still runs
        ) as error:
            return self._ended(what, Told("unknown", error=error))
        except (*REFUSED, *expected) as error:
            return self._ended(what, Told("refused", error=error))
        except Exception as error:  # noqa: BLE001 - an error that no application should meet: reported
            self.problem(f"{what} raised {type(error).__name__}: {error}")
            return self._ended(what, Told("unknown", error=error))
        return self._ended(what, Told("done", result))

    def _ended(self, what: str, told: Told) -> Told:
        name = "done"
        if told.error is not None:
            name = type(told.error).__name__
            if isinstance(told.error, dynamoxy.TransactionCanceledError):
                reasons = {reason.code for reason in told.error.cancellation_reasons if reason.failed}
                name += " " + ",".join(sorted(reasons))
        self.crew.counts.errors[f"{what}: {name}"] += 1
        return told

    async def write(
        self,
        op: str,
        kind: str,
        items: Mapping[str, Mapping[str, Any]],
        make: Callable[[], Awaitable[Any]],
        *expected: type[Exception],
        base: Callable[[], str | None] = lambda: None,
        version: Callable[[Any], str | None] = lambda _: None,
        repeat: float = 0.0,
        landing: float = 0.0,
    ) -> Told:
        """A write, in the journal; made again after an unknown outcome or a passing failure (``repeat``: how often).

        ``landing``: how long it waits at least before that, for a request that is still on its way.
        """
        unsure = False
        for attempt in range(5):
            self.ledger.start(op, kind, items, base())
            told = await self.call(kind, make, *expected)
            told.unsure, unsure = unsure, unsure or told.outcome == "unknown"
            known = version(told.result) if told.outcome == "done" else None
            self.ledger.end(op, told.outcome, type(told.error).__name__ if told.error else None, known)
            if not told.again or attempt == 4 or self.random.random() >= repeat:
                break
            await asyncio.sleep(max(landing, self.random.random() * 0.05))
        return told

    async def read(self, what: str, make: Callable[[], Awaitable[Any]]) -> Any:
        """A read's result, or None when it failed (or found nothing)."""
        for _ in range(3):
            told = await self.call(what, make)
            if told.outcome == "done":
                return told.result
            if not told.again:
                break
        return None

    # -- steps

    async def run(self, until: float) -> None:
        steps: list[tuple[Callable[[], Awaitable[None]], int]]
        if self.crew.job.kind == "slow":
            steps = [(self.slow, 1)]
        else:
            steps = [(self.versioned, 7), (self.by_key, 5), (self.transfer, 5), (self.order, 6), (self.named, 5)]
            steps += [(self.owned, 5), (self.renamed, 5), (self.listing, 2), (self.many_named, 1)]
        kinds, weights = zip(*steps, strict=True)
        while time.monotonic() < until and await self.crew.pace.turn():
            await asyncio.sleep(self.random.expovariate(1 / self.crew.job.pause) if self.crew.job.pause else 0)
            step = self.random.choices(kinds, weights)[0]
            self.crew.counts.steps[step.__name__] += 1
            await step()

    def shared(self, letter: str, many: int) -> str:
        """The key of an item that every process writes now."""
        return f"{letter}{int(time.time() / EPOCH)}-{self.random.randrange(many)}"

    async def there(self, model: Any, key: str) -> bool:
        """Creates the shared item, unless another task did."""
        if key in self.known:
            return True
        op = self.op()
        item = model(pk=key, n=1, log=[op], note=op)
        table = model.__name__.lower()
        told = await self.write(
            op,
            "create",
            {f"{table}/{key}": {"note": op}},
            lambda: self.client.model(model).create(item),
            version=lambda _: getattr(item, "version", None),
            repeat=0.8,
        )
        if told.outcome == "done" or isinstance(told.error, dynamoxy.ItemAlreadyExistsError):
            self.known.add(key)
        return key in self.known

    async def versioned(self) -> None:
        """An instance read, and written once or more."""
        key = self.shared("v", 6)
        if not await self.there(Versioned, key):
            return
        items = self.client.model(Versioned)
        item = await self.read("get()", lambda: items.get(Versioned.pk.eq(key), consistent=True))
        if item is None:
            return
        self.whole(item)
        for _ in range(self.random.choice([1, 1, 2, 3])):
            told = await self.instance(items, item, f"versioned/{key}")
            if told.outcome == "refused" and not told.again:
                return  # another writer was first
            if told.outcome == "refused":
                return  # its changes are still in the instance, and the journal says that they were not stored
            if told.outcome == "unknown" and self.random.random() < 0.5:
                return

    def whole(self, item: Any) -> None:
        if item.n != len(item.log) or len(set(item.log)) != len(item.log):
            self.problem(f"a read returned an item whose n is {item.n} with {len(item.log)} writes: {item.log[-5:]}")

    async def instance(self, items: Any, item: Any, key: str) -> Told:
        """One write of an instance, of any kind, made again (or not) when its outcome is unknown."""
        model = type(item)
        op = self.op()
        kind = self.random.choice(["save()", "save()", "update()", "update()", "patch()", "transaction save()"])
        if "save" in kind:
            item.log = [*item.log, op]
            item.n += 1
            item.note = op

        async def make() -> Any:
            if kind == "update()":
                return await items.update(item, model.n.add(1), model.log.append([op]), model.note.set(op))
            if kind == "patch()":
                values = {"n": item.n + 1, "log": [*item.log, op], "note": op}
                return await items.patch(item, values, fields=("n", "log", "note"))
            if kind == "save()":
                return await items.save(item)
            async with self.client.transaction() as tx:
                tx.save(item)
            return item

        # A patch() writes values: made again once its first attempt was applied, it would hold the write twice.
        repeat = 0.0 if kind == "patch()" else 0.7
        return await self.write(
            op,
            kind,
            {key: {"note": op}},
            make,
            base=lambda: getattr(item, "version", None),
            version=lambda _: getattr(item, "version", None),
            repeat=repeat,
            landing=self.crew.landing if model is Owned else 0.0,  # without a version, a late one is not refused
        )

    async def owned(self) -> None:
        """An instance without a version that nobody else writes, held over all its writes, whatever became of them.

        A write whose outcome is unknown is looked for by another read: once it was seen, no later write of the
        instance, which did not read it, may take it back.
        """
        self.cuts = 0.3
        try:
            await self.held()
        finally:
            self.cuts = 0.1

    async def held(self) -> None:
        items = self.client.model(Owned)
        op = self.op()
        item = Owned(pk=op, n=1, log=[op], note=op, handle=f"own-{op}")
        key = f"owned/{op}"
        first = {"note": op, "handle": item.handle}
        told = await self.write(op, "create", {key: first}, lambda: items.create(item), repeat=0.9)
        for _ in range(self.random.randrange(3, 7)):
            if told.outcome == "refused":
                if await self.read("refresh()", lambda: items.refresh(item)) is None:
                    return
            elif told.outcome == "unknown" and not await self.settled(items, item):
                return
            if self.random.random() < 0.7:
                told = await self.instance(items, item, key)
            else:
                told = await self.rename(items, item, key)

    async def settled(self, items: Any, item: Any) -> bool:
        """Whether the instance goes on after a write whose outcome is unknown.

        When that was an update() that was applied, the instance does not have it in its log, and its next
        write is a save() of another field: it must leave the update as it is, and take it over.
        """
        await asyncio.sleep(self.crew.landing)
        found = await self.read("get()", lambda: items.get(Owned.pk.eq(item.pk), consistent=True))
        if found is None:
            return False
        self.whole(found)
        for op in found.log:
            self.ledger.seen(op)
        if set(found.log) <= set(item.log):
            return True
        item.mark = f"{found.note}-seen"
        told = await self.call("save() of another field", lambda: items.save(item))
        if told.outcome == "done" and item.log != found.log:
            self.problem(f"a save() after an update that was applied left {item.log[-3:]}, not {found.log[-3:]}")
        self.crew.counts.errors[f"an update settled by a save(): {told.outcome}"] += 1
        return told.outcome == "done"

    async def rename(self, items: Any, item: Any, key: str) -> Told:
        """Another handle for an instance, by ``update()``."""
        op = self.op()
        values = {"note": op, "handle": f"own-{op}"}
        actions = (Owned.n.add(1), Owned.log.append([op]), Owned.note.set(op), Owned.handle.set(values["handle"]))
        return await self.write(
            op,
            "update() of a handle",
            {key: values},
            lambda: items.update(item, *actions),
            repeat=0.7,
            landing=self.crew.landing,
        )

    async def renamed(self) -> None:
        """Another handle for an item that everybody renames: one that is free, or one that others want too."""
        key = self.shared("o", 2)
        items = self.client.model(Owned)
        op = self.op()
        if key not in self.known:
            item = Owned(pk=key, n=1, log=[op], note=op, handle=f"own-{op}")
            first = {"note": op, "handle": item.handle}
            told = await self.write(op, "create", {f"owned/{key}": first}, lambda: items.create(item), repeat=0.8)
            if told.outcome == "done" or isinstance(told.error, dynamoxy.ItemAlreadyExistsError):
                self.known.add(key)
            return
        handle = f"own-{op}" if self.random.random() < 0.6 else f"r{self.random.randrange(4)}"
        token = str(uuid.UUID(int=self.random.getrandbits(128))) if self.random.random() < 0.5 else None
        actions = (Owned.n.add(1), Owned.log.append([op]), Owned.note.set(op), Owned.handle.set(handle))
        await self.write(
            op,
            "update(token=) of a handle" if token else "update() of a handle",
            {f"owned/{key}": {"note": op, "handle": handle}},
            lambda: items.update(Owned.pk.eq(key), *actions, token=token),
            repeat=0.9 if token else 0.0,
        )

    async def by_key(self) -> None:
        """Counts on a shared item by its key, with and without a token."""
        model: Any = self.random.choice([Versioned, Unversioned])
        table = model.__name__.lower()
        key = self.shared("v" if model is Versioned else "u", 6)
        if not await self.there(model, key):
            return
        op = self.op()
        token = str(uuid.UUID(int=self.random.getrandbits(128))) if self.random.random() < 0.5 else None
        actions = (model.n.add(1), model.log.append([op]), model.note.set(op))
        await self.write(
            op,
            "update(token=)" if token else "update() by key",
            {f"{table}/{key}": {"note": op}},
            lambda: self.client.model(model).update(model.pk.eq(key), *actions, token=token),
            # With a token, the item is read back, and may have been written again.
            version=lambda item: getattr(item, "version", None) if token is None else None,
            repeat=0.9 if token else 0.0,
        )

    async def transfer(self) -> None:
        """One transaction on two items that everybody writes."""
        left, right = self.shared("v", 6), self.shared("u", 6)
        if not await self.there(Versioned, left) or not await self.there(Unversioned, right):
            return
        op = self.op()
        token = str(uuid.UUID(int=self.random.getrandbits(128))) if self.random.random() < 0.7 else None

        async def make() -> None:
            async with self.client.transaction(token=token) as tx:
                for model, key in ((Versioned, left), (Unversioned, right)):
                    actions = (model.n.add(1), model.log.append([op]), model.note.set(op))
                    tx.update(model.pk.eq(key), *actions)

        items = {f"versioned/{left}": {"note": op}, f"unversioned/{right}": {"note": op}}
        await self.write(op, "transaction()", items, make, repeat=0.9 if token else 0.0)

    async def order(self) -> None:
        """An order in a shared table, counted on its customer; sometimes a hundred operations at once."""
        customer = f"c{int(time.time() / EPOCH)}-{self.random.randrange(4)}"
        if customer not in self.known:
            op = self.op()
            told = await self.write(
                op,
                "create",
                {f"shop/C#{customer}/PROFILE": {}},
                lambda: Customer.create(self.client, customer=customer, n=1, log=[op]),
                repeat=0.8,
            )
            if told.outcome != "done" and not isinstance(told.error, dynamoxy.ItemAlreadyExistsError):
                return
            self.known.add(customer)
        op = self.op()
        roomy = self.crew.pace.ahead()  # it sets a lot aside, and is charged for that when it is cut
        many = self.crew.bulk_size if roomy and self.random.random() < self.crew.bulk else 1
        names = [f"{op}-{number}" for number in range(many)]
        orders = [Order(customer=customer, order=name, status=op, n=1, log=[op]) for name in names]
        items: dict[str, dict[str, Any]] = {f"shop/C#{customer}/O#{name}": {"status": op} for name in names}
        items[f"shop/C#{customer}/PROFILE"] = {}
        token = str(uuid.UUID(int=self.random.getrandbits(128)))

        async def make() -> None:
            async with self.client.transaction(token=token) as tx:
                for order in orders:
                    tx.create(order)
                tx.update(Customer.customer.eq(customer), Customer.n.add(1), Customer.log.append([op]))

        told = await self.write(op, f"transaction of {many + 1}", items, make, repeat=0.9)
        if told.outcome != "done":
            return
        self.orders[customer] |= set(names)
        await self.indexed(op, many)
        if many == 1 and self.random.random() < 0.5:
            await self.advance(customer, names[0])

    async def indexed(self, status: str, many: int) -> None:
        """How long the global index takes to show what was written."""
        started = time.perf_counter()
        orders = self.client.model(Order)
        while time.perf_counter() - started < 20:
            query = orders.query(Order.status.eq(status), index=Order.by_status)
            refused = self.crew.meter.refused
            found = await self.read("count() of an index", query.count)
            if self.crew.meter.refused > refused:
                return  # nothing is left for looking
            if found is not None and found > many:
                self.problem(f"the index holds {found} orders of {many}")
            if found is not None and found >= many:
                self.crew.lags.append(time.perf_counter() - started)
                whole = await self.read("query().hydrate()", query.hydrate().all)
                if whole is not None and any(order.status != status for order in whole):
                    self.problem("a hydrated query returned another status")
                return
            await asyncio.sleep(0.005)
        self.problem("the index did not show a write within 20 seconds")

    async def advance(self, customer: str, order: str) -> None:
        """Another status (the index's key), and perhaps the end of the order."""
        orders = self.client.model(Order)
        op, key = self.op(), f"shop/C#{customer}/O#{order}"
        where = (Order.customer.eq(customer), Order.order.eq(order))
        actions = (Order.status.set(op), Order.n.add(1), Order.log.append([op]))
        token = str(uuid.UUID(int=self.random.getrandbits(128)))
        await self.write(
            op, "update(token=)", {key: {"status": op}}, lambda: orders.update(where, *actions, token=token), repeat=0.9
        )
        if self.random.random() < 0.3:
            self.orders[customer].discard(order)
            await self.write(self.op(), "delete()", {key: {"gone": True}}, lambda: orders.delete(where), repeat=0.9)

    async def listing(self) -> None:
        """A customer's orders by pages with sealed cursors: each one that was acknowledged, once."""
        if not self.orders:
            return
        customer = self.random.choice(list(self.orders))
        wanted = set(self.orders[customer])
        query = self.client.model(Order).query(Order.customer.eq(customer), consistent=True).page_size(40)
        found: list[str] = []
        cursor: str | None = None
        while True:
            page = await self.read("page()", query.after(cursor).page)
            if page is None:
                return
            found += [order.order for order in page.items]
            cursor = page.cursor
            if cursor is None:
                break
        if len(set(found)) != len(found):
            self.problem("a listing returned an order twice")
        if missing := wanted - set(found):
            self.problem(f"a consistent listing misses {len(missing)} acknowledged orders: {sorted(missing)[:3]}")

    async def named(self) -> None:
        """The life of an item with a unique handle, which others want too."""
        await self.life(Named, 40)

    async def life(self, model: Any, handles: int) -> None:
        items = self.client.model(model)
        table = model.__name__.lower()
        op = self.op()
        item = model(pk=op, n=1, log=[op], note=op, handle=f"h{self.random.randrange(handles)}")
        key = f"{table}/{op}"

        def version(_: object) -> str | None:
            return item.version

        first = {"note": op, "handle": item.handle}
        told = await self.write(op, "create", {key: first}, lambda: items.create(item), version=version, repeat=0.9)
        if told.outcome != "done":
            return
        for _ in range(self.random.randrange(3)):
            if self.random.random() < 0.5:
                told = await self.instance(items, item, key)
            else:
                op = self.op()
                item.log, item.n, item.note = [*item.log, op], item.n + 1, op
                item.handle = f"h{self.random.randrange(handles)}"
                values = {"note": op, "handle": item.handle}
                told = await self.write(
                    op,
                    "save() of a handle",
                    {key: values},
                    lambda: items.save(item),
                    base=lambda: item.version,
                    version=version,
                    repeat=0.7,
                )
            if told.outcome != "done":
                break
        if told.outcome == "refused":
            fresh = await self.read("get()", lambda: items.get(model.pk.eq(item.pk), consistent=True))
            if fresh is None:
                return
            item = fresh
        if self.random.random() < 0.9:  # so that handles become free again
            await self.write(self.op(), "delete()", {key: {"gone": True}}, lambda: items.delete(item), repeat=0.95)

    async def many_named(self) -> None:
        """Some items with handles of their own, one of them changed since, deleted by ``delete_many()``."""
        items = self.client.model(Named)
        made = []
        for _ in range(self.random.randrange(4, 12)):
            op = self.op()
            item = Named(pk=op, n=1, log=[op], note=op, handle=f"own-{op}")
            told = await self.write(
                op,
                "create",
                {f"named/{op}": {"note": op, "handle": item.handle}},
                lambda item=item: items.create(item),
                version=lambda _, item=item: item.version,
                repeat=0.9,
            )
            if told.outcome == "done":
                made.append(item)
        if not made:
            return
        stale = made[0].pk
        op = self.op()
        actions = (Named.n.add(1), Named.log.append([op]), Named.note.set(op))
        changed = await self.write(
            op, "update() by key", {f"named/{stale}": {"note": op}}, lambda: items.update(Named.pk.eq(stale), *actions)
        )
        deletes = {item.pk: self.op() for item in made}
        for _ in range(4):
            for pk, op in deletes.items():
                self.ledger.start(op, "delete_many()", {f"named/{pk}": {"gone": True}})
            told = await self.call("delete_many()", lambda: items.delete_many(made), dynamoxy.ItemsNotDeletedError)
            left = {}
            if isinstance(told.error, dynamoxy.ItemsNotDeletedError):
                left = {failed.key["pk"]: failed.error for failed in told.error.failed}
            for pk, op in deletes.items():
                error = left.get(pk)
                outcome: probe_ledger.Outcome = "unknown"
                if left or told.outcome == "done":
                    outcome = "done" if pk not in left else "refused"
                if isinstance(error, dynamoxy.WriteOutcomeUnknownError):
                    outcome = "unknown"
                self.ledger.end(op, outcome, type(error).__name__ if error else None)
            if not isinstance(told.error, dynamoxy.ItemsNotDeletedError):
                if told.outcome == "done" and changed.outcome == "done":
                    self.problem("delete_many() deleted an item that was changed since")
                if told.outcome == "done" or not told.again:
                    return
            elif told.error.error is None:
                if changed.outcome == "refused" or set(left) != {stale}:
                    self.problem(f"delete_many() left {sorted(left)}, and only {stale} was changed")
                return

    async def slow(self) -> None:
        """Writes of a table that takes one write unit a second."""
        if self.random.random() < 0.5:
            await self.life(Slow, 12)
            return
        key = f"s{self.random.randrange(6)}"
        handle = f"own-{key}"
        if key not in self.known:
            op = self.op()
            item = Slow(pk=key, n=1, log=[op], note=op, handle=handle)
            told = await self.write(
                op,
                "create",
                {f"slow/{key}": {"note": op, "handle": handle}},
                lambda: self.client.model(Slow).create(item),
                version=lambda _: item.version,
                repeat=0.8,
            )
            if told.outcome == "done" or isinstance(told.error, dynamoxy.ItemAlreadyExistsError):
                self.known.add(key)
            return
        op = self.op()
        actions = (Slow.n.add(1), Slow.log.append([op]), Slow.note.set(op))
        await self.write(
            op,
            "update() by key",
            {f"slow/{key}": {"note": op}},
            lambda: self.client.model(Slow).update(Slow.pk.eq(key), *actions),
            version=lambda item: item.version,
        )


class Large(Writer):
    """The task of a process that writes and reads items near 400 KB."""

    ITEMS = 9
    #: Write units of one of its steps, more or less: the item, and now and then what a cut one is charged.
    COST = 450

    @staticmethod
    def blob(op: str, kilobytes: int) -> str:
        size = kilobytes * KB
        return (f"{op} " * (size // (len(op) + 1) + 1))[:size]

    async def run(self, until: float) -> None:
        """Its writes, spread over the time: they cost a good part of the budget."""
        started = time.monotonic()
        steps = self.crew.large_rounds * self.ITEMS
        for step in range(steps):
            self.crew.pace.planned = (steps - step) * self.COST
            due = started + (until - started) * 0.9 * step / steps
            await asyncio.sleep(max(0.0, due - time.monotonic()))
            if time.monotonic() >= until:
                return
            await self.put(step % self.ITEMS)
            if step % self.ITEMS == self.ITEMS - 1:
                await self.pages()
                await self.grow()
        self.crew.pace.planned = 0.0

    async def put(self, number: int) -> None:
        op = self.op()
        key = f"large/{self.name}/{number}"
        # One in a round is as large as an item can be, but for its keys, log and write id.
        blob = self.blob(op, 399 if number == 0 else self.random.randrange(120, 390))
        first = number not in self.large
        item = Big(pk=self.name, sk=number, n=1, log=[op], blob=blob)
        if first:
            told = await self.write(op, "create", {key: {}}, lambda: self.client.model(Big).create(item), repeat=0.95)
        else:
            actions = (Big.n.add(1), Big.log.append([op]), Big.blob.set(blob))
            where = (Big.pk.eq(self.name), Big.sk.eq(number))
            token = str(uuid.UUID(int=self.random.getrandbits(128)))
            update = self.client.model(Big).update
            told = await self.write(
                op, "update(token=)", {key: {}}, lambda: update(where, *actions, token=token), repeat=0.95
            )
        if told.outcome == "done":
            self.large[number] = op
        elif told.outcome == "unknown" or told.unsure:
            self.large.pop(number, None)
            if first:
                self.large_unknown = True

    large_unknown = False

    async def pages(self) -> None:
        """Reads the partition, several MB, in pages of 1 MB."""
        query = self.client.model(Big).query(Big.pk.eq(self.name), consistent=True)
        if self.random.random() < 0.5:
            query = query.prefetch()
        found = await self.read("query() of 3 MB", query.all)
        if found is None:
            return
        self.crew.counts.steps["pages of 1 MB"] += 1
        numbers = [item.sk for item in found]
        if numbers != sorted(set(numbers)):
            self.problem(f"a query of several pages returned {numbers}")
        for item in found:
            op = item.blob.split(" ", 1)[0]
            if item.blob != (f"{op} " * (len(item.blob) // (len(op) + 1) + 1))[: len(item.blob)]:
                self.problem(f"the large item {item.sk} came back damaged")
            if self.large.get(item.sk, op) != op:
                self.problem(f"the large item {item.sk} holds the write {op}, not {self.large[item.sk]}")
        if missing := set(self.large) - set(numbers):
            self.problem(f"a consistent query of several pages misses {sorted(missing)}")

    async def grow(self) -> None:
        """An update to more than 400 KB is refused, and nothing of it is stored."""
        if 0 not in self.large:
            return
        op = self.op()
        actions = (Big.n.add(1), Big.log.append([op, "x" * 2 * KB]))
        told = await self.write(
            op,
            "update() over 400 KB",
            {f"large/{self.name}/0": {}},
            lambda: self.client.model(Big).update((Big.pk.eq(self.name), Big.sk.eq(0)), *actions),
            dynamoxy.ValidationError,
        )
        if told.outcome == "done" and self.crew.job.target != "ministack":  # MiniStack takes it (docs/parity)
            self.problem("an update to more than 400 KB was acknowledged")


class Pace:
    """Spreads a budget over the time that a job has.

    Each slot of the clock has an even part of what is left, which is used at once: the processes, whose clocks are
    the same, then all write in the same moments, and meet each other as often as they can. A call that cost a
    lot, such as a cut one that is charged for all its attempts, makes the later slots smaller, and nobody waits for it:
    a slot makes up for what the one before it spent too much, but for no more than its own part.
    """

    #: How much of the budget the steps may use up: what is left is for the last calls and their attempts.
    SHARE = 0.85

    def __init__(self, meter: Meter, seconds: float) -> None:
        self.meter = meter
        self.seconds = seconds
        self.started = time.monotonic()
        self.slot = min(2.0, seconds / 10) or 1.0
        self.steps = 0
        self.going: set[asyncio.Task[Any] | None] = set()  # the tasks that are in a step
        self._now = -1  # the slot that these are of
        self._quota: tuple[float, ...] = ()
        self._before = Budget()
        #: Write units for calls that come at times of their own: the steps leave them alone.
        self.planned = 0.0

    def room(self, slot: int, left: float) -> bool:
        """Whether the slot numbered ``slot`` has something for one more step, with ``left`` seconds to go."""
        spent, limit = dataclasses.astuple(self.meter.spent), dataclasses.astuple(self.meter.limit)
        remains = [most * self.SHARE - cost for cost, most in zip(spent, limit, strict=True)]
        remains[0] -= self.planned
        if min(remains) <= 0:
            return False
        if slot != self._now:
            even = [rest / max(1.0, left / self.slot) for rest in remains]
            over = [0.0] * len(even)
            if self._quota:
                last = zip(spent, dataclasses.astuple(self._before), self._quota, strict=True)
                over = [max(0.0, cost - old - quota) for cost, old, quota in last]
            self._quota = tuple(part - min(part, too_much) for part, too_much in zip(even, over, strict=True))
            self._now, self._before = slot, self.meter.spent
        before = dataclasses.astuple(self._before)
        # The steps that are going on will cost what one did so far, on average.
        ahead = len(self.going) / max(self.steps, 1)
        return all(
            cost - old + ahead * cost < quota or cost == old == 0
            for cost, old, quota in zip(spent, before, self._quota, strict=True)
        )

    def ahead(self) -> bool:
        """Whether less was spent than the time that passed allows, and enough is left for an expensive call."""
        passed = (time.monotonic() - self.started) / self.seconds
        return self.meter.spent.share_of(self.meter.limit) < min(0.6, passed + 0.05)

    async def turn(self) -> bool:
        """Waits until the budget has something for a step of this task; whether there is time for one."""
        task = asyncio.current_task()
        self.going.discard(task)
        while (passed := time.monotonic() - self.started) < self.seconds:
            slot, into = divmod(time.time(), self.slot)
            if self.room(int(slot), self.seconds - passed) or (not self.going and self._idle(int(slot))):
                self.steps += 1
                self.going.add(task)
                return True
            await asyncio.sleep(min(self.slot - into, self.seconds - passed) + 0.005)
        return False

    def _idle(self, slot: int) -> bool:
        """Whether nothing was spent in ``slot`` yet, and something may be: one step then goes on, whatever it costs."""
        return slot == self._now and self.meter.spent == self._before and self._quota != ()

    def stats(self) -> dict[str, Any]:
        """For how long the job worked, of how long it was meant to."""
        return {
            "worked_s": round(min(self.meter.worked, self.seconds), 1),
            "meant_s": round(self.seconds, 1),
            "waited_s": round(self.meter.waited, 1),
        }


class Crew:
    """The writers of one process, and what they share."""

    def __init__(self, job: Job, client: dynamoxy.Client, meter: Meter) -> None:
        self.job = job
        self.client = client
        self.meter = meter
        self.ledger = probe_ledger.Ledger(Path(job.journal))
        self.counts = Counts()
        self.counts.watch(client)
        self.lags: list[float] = []
        self.bulk_size = 99 if job.budget.writes >= 30_000 else 14
        self.pace = Pace(meter, job.seconds)
        #: Up to how many seconds a call is given that is cut: around the time that one takes.
        self.cut = 0.01 if job.target == "memory" else 0.12
        #: For how long a request whose caller is gone may still be on its way.
        self.landing = 0.02 if job.target == "memory" else 1.0
        self.bulk = 0.02
        self.large_rounds = 2

    async def run(self) -> None:
        until = time.monotonic() + self.job.seconds
        writers = [Writer(self, number) for number in range(self.job.tasks)]
        if self.job.large:
            writers.append(Large(self, self.job.tasks))
        report = asyncio.create_task(self.report_often())
        try:
            async with asyncio.TaskGroup() as group:
                for writer in writers:
                    group.create_task(writer.run(until))
        finally:
            report.cancel()
            self.report()
            self.ledger.close()

    async def report_often(self) -> None:
        while True:
            await asyncio.sleep(2)
            self.report()

    def report(self) -> None:
        self.ledger.note("stats", self.stats())

    def stats(self) -> dict[str, Any]:
        return {
            "spent": dataclasses.asdict(self.meter.spent),
            "refused_by_budget": self.meter.refused,
            "counts": self.counts.summary(),
            "index_lag": percentiles(self.lags),
            **self.pace.stats(),
        }


def percentiles(seconds: list[float]) -> dict[str, float]:
    """In milliseconds."""
    if not seconds:
        return {}
    ordered = sorted(seconds)

    def at(share: float) -> float:
        return round(ordered[min(len(ordered) - 1, int(share * len(ordered)))] * 1000, 2)

    return {"count": len(ordered), "p50": at(0.5), "p99": at(0.99), "p99.9": at(0.999), "max": at(1)}


# ---- steady loads ----------------------------------------------------------------------------------


class Steady:
    """A load of so many calls a second, sent on time whether the ones before were answered or not."""

    #: Calls a second of each kind.
    RATES: ClassVar[dict[str, float]] = {"get": 10.0, "put": 10.0, "transaction": 5.0, "query of 100": 5.0}
    PARTITIONS = 4

    def __init__(self, job: Job, client: dynamoxy.Client, meter: Meter) -> None:
        self.job, self.client, self.meter = job, client, meter
        self.ledger = probe_ledger.Ledger(Path(job.journal))
        self.counts = Counts()
        self.counts.watch(client)
        self.took: dict[str, list[float]] = {name: [] for name in self.RATES}
        self.failed: collections.Counter[str] = collections.Counter()
        self.samples = client.model(Sample)
        self.random = random.Random(job.seed)
        self.pace = Pace(meter, job.seconds)  # its rate is fixed: only for what it says of the time
        self.scale = 1.0 if job.kind == "latency" else 0.2

    def sample(self, pk: str, sk: int) -> Sample:
        return Sample(pk=pk, sk=sk, text="t" * 200)

    async def once(self, kind: str) -> None:
        part, number = f"p{self.random.randrange(self.PARTITIONS)}", self.random.randrange(100)
        mine = f"{self.job.name}-{self.random.randrange(1000)}"
        started, waited = time.perf_counter(), self.meter.waited
        try:
            if kind == "get":
                found = await self.samples.get(Sample.pk.eq(part), Sample.sk.eq(number))
                right = found is not None
            elif kind == "put":
                await self.samples.put(self.sample(mine, number))
                right = True
            elif kind == "transaction":
                async with self.client.transaction() as tx:
                    tx.put(self.sample(f"{mine}-a", number))
                    tx.put(self.sample(f"{mine}-b", number))
                right = True
            else:
                right = len(await self.samples.query(Sample.pk.eq(part)).all()) == 100
        except BudgetError:
            self.failed[f"{kind}: over the budget"] += 1
        except dynamoxy.DynamoxyError as error:
            self.failed[f"{kind}: {type(error).__name__}"] += 1
        else:
            if self.meter.waited == waited:  # or it may be the budget that took its time
                self.took[kind].append(time.perf_counter() - started)
            if not right:
                self.ledger.note("problem", f"a steady {kind} did not return what is stored")

    async def every(self, kind: str, until: float) -> None:
        interval = 1 / (self.RATES[kind] * self.scale)
        due = time.monotonic() + self.random.random() * interval
        async with asyncio.TaskGroup() as group:
            while due < until:
                await asyncio.sleep(max(0.0, due - time.monotonic()))
                group.create_task(self.once(kind))
                due += interval

    async def run(self) -> None:
        report = asyncio.create_task(self.report_often())
        try:
            for part in range(self.PARTITIONS):  # also opens the connections, which are not measured
                await self.samples.batch_put([self.sample(f"p{part}", number) for number in range(100)])
            await asyncio.sleep(1)
            until = time.monotonic() + self.job.seconds
            async with asyncio.TaskGroup() as group:
                for kind in self.RATES:
                    group.create_task(self.every(kind, until))
        finally:
            report.cancel()
            self.report()
            self.ledger.close()

    async def report_often(self) -> None:
        while True:
            await asyncio.sleep(5)
            self.report()

    def report(self) -> None:
        self.ledger.note(
            "stats",
            {
                "spent": dataclasses.asdict(self.meter.spent),
                "refused_by_budget": self.meter.refused,
                "counts": self.counts.summary(),
                "latency_ms": {kind: percentiles(took) for kind, took in self.took.items()},
                "failed": dict(self.failed),
                **self.pace.stats(),
            },
        )


# ---- the network workload ------------------------------------------------------------------------------


def run_network(job: Job, proxy: Any, endpoint: str | None) -> None:
    """``tests/hostile_workload.py`` through ``proxy``, held to a rate and the budget."""
    from tests import hostile_workload

    ledger = probe_ledger.Ledger(Path(job.journal))
    counts = Counts()
    prefix = job.prefix + NETWORK
    inner = dataclasses.replace(job, prefix=prefix, endpoint=endpoint)
    meters: list[Meter] = []

    def client(limit: Budget, **options: Any) -> dynamoxy.Client:
        made = make_client(inner, cursor_secret=None, **options)
        meters.append(Meter(made, limit, default=4, pages={"": 128}))  # its largest table has 240 small items
        counts.watch(made)
        return made

    async def step() -> bool:
        """Before each step of its tasks, which make no pause themselves."""
        await asyncio.sleep(random.random() * 2 * job.pause)
        return await pace.turn()

    retry = dynamoxy.RetryPolicy(max_attempts=6, base_delay=0.03)
    # One client, which every task uses; the other reads the tables in the end.
    writing = client(job.budget * 0.85, retry=retry, timeout=2.0)
    pace = Pace(meters[0], job.seconds)
    result = hostile_workload.run_round(
        proxy,
        lambda: client(job.budget * 0.15),
        [writing],
        seed=job.seed,
        threads=2,
        groups=1,
        seconds=job.seconds,
        landing=1.0,
        pace=step,
    )
    for problem in result.violations:
        said = problem.split("its last calls:")[0]  # those may name a refusal that this is not about
        ledger.note("budget" if "BudgetError" in said else "problem", masked(f"network: {problem}"))
    spent = sum((meter.spent for meter in meters), Budget())
    tally = dataclasses.asdict(result.tally)
    refused = sum(meter.refused for meter in meters)
    ledger.note(
        "stats",
        {
            "spent": dataclasses.asdict(spent),
            "refused_by_budget": refused,
            "counts": counts.summary(),
            "tally": tally,
            **pace.stats(),
        },
    )
    ledger.close()


# ---- a process ---------------------------------------------------------------------------------------


def meter_for(job: Job, client: dynamoxy.Client) -> Meter:
    return Meter(client, job.budget, largest=LARGEST, indexed=INDEXED, pages=PAGES)


async def work(job: Job, store: dynamoxy.MemoryStore | None = None) -> None:
    """The job of one process but for ``network``, until its time or its budget is over (or it is cancelled)."""
    options: dict[str, Any] = {}
    if job.kind == "slow":  # throttled writes are what it is for: it does not wait long for each
        options["retry"] = dynamoxy.RetryPolicy(max_attempts=3, throttle_base_delay=0.3, throttle_max_delay=2)
    elif job.kind == "tunnel":
        options |= {"timeout": 2.0, "retry": dynamoxy.RetryPolicy(max_attempts=3, base_delay=0.02)}
    client = make_client(job, store, **options)
    meter = meter_for(job, client)
    try:
        crew = Steady(job, client, meter) if job.kind in ("latency", "connections") else Crew(job, client, meter)
        await crew.run()
    finally:
        await client.close()


def endpoint_of(job: Job) -> str:
    return job.endpoint or f"https://dynamodb.{job.region}.amazonaws.com"


def hosts_of(job: Job) -> tuple[str, ...]:
    """What the names of DynamoDB's hosts have in them.

    Credentials that say which account they are for (of a role, of IAM Identity Center) make the AWS SDK
    call ``<account>.ddb.<region>.amazonaws.com`` instead of the region's name.
    """
    if job.endpoint is not None:
        return (urlsplit(job.endpoint).hostname or "",)
    return (f"dynamodb.{job.region}.", f".ddb.{job.region}.")


def main(job: Job) -> int:
    """Runs a job in this process; SIGTERM ends it as its time does."""
    from tests.hostile import TUNNEL_FAULTS, HostileProxy, HostileTunnel, Script

    signal.signal(signal.SIGINT, signal.SIG_IGN)  # Ctrl-C reaches the whole group: the parent says when to stop
    threading.Thread(target=_end_with_parent, daemon=True).start()
    endpoint = urlsplit(endpoint_of(job))
    proxy: Any = contextlib.nullcontext()
    if job.kind in ("tunnel", "network", "connections"):
        rate = 0.0 if job.kind == "connections" else job.rate
        if endpoint.scheme == "https":
            route = os.environ.get("DYNAMOXY_PROBE_ROUTE")  # a test's server
            address = (route.split(":")[0], int(route.split(":")[1])) if route else None
            proxy = HostileTunnel(hosts=hosts_of(job), seed=job.seed, rate=rate, late=3.0, route=address)
        else:
            script = Script(seed=random.Random(job.seed).getrandbits(32), rate=rate, faults=TUNNEL_FAULTS)
            proxy = HostileProxy(endpoint_of(job), script, late=3.0)
    with proxy as opened:
        inner = job
        if isinstance(opened, HostileTunnel):
            for name in ("HTTPS_PROXY", "https_proxy"):
                os.environ[name] = opened.url
            for name in ("NO_PROXY", "no_proxy"):
                os.environ.pop(name, None)
        elif opened is not None:
            inner = dataclasses.replace(job, endpoint=opened.url)
        if job.kind == "network":
            signal.signal(signal.SIGTERM, lambda *_: os._exit(3))  # it reports at its end only
            run_network(job, opened, inner.endpoint)
        else:
            asyncio.run(_until_told(inner))
        if opened is not None:
            opened.settle()
            ledger = probe_ledger.Ledger(Path(job.journal))
            ledger.note("network", carried(opened))
            ledger.close()
    return 0


def _end_with_parent() -> None:
    """Ends this process soon after the one that started it was killed, so that nothing writes to AWS any longer."""
    parent = os.getppid()
    while os.getppid() == parent:
        time.sleep(1)
    os._exit(4)


def carried(proxy: Any) -> dict[str, Any]:
    """What a proxy saw: the faults it made, and the connections, by who ended them."""
    seen: dict[str, Any] = {"faults": {str(fault): times for fault, times in proxy.met.most_common()}}
    connections = getattr(proxy, "carried", None)
    if connections is None:
        return {**seen, "connections": proxy.accepted}
    seen |= {
        "connections": len(connections),
        "ended_by": dict(collections.Counter(each.ended_by or "open" for each in connections)),
        "requests": sum(each.requests for each in connections),
    }
    ended = [each for each in connections if each.ended_by == "server"]
    if ended:  # how old they were, and for how long nothing had passed
        seen["ended_by_server"] = {
            "age_s": sorted(round(each.closed - each.opened, 1) for each in ended)[:200],
            "idle_s": sorted(round(each.closed - each.last, 1) for each in ended)[:200],
            "requests": sorted(each.requests for each in ended)[:200],
        }
    return seen


async def _until_told(job: Job) -> None:
    task = asyncio.current_task()
    assert task is not None
    with contextlib.suppress(NotImplementedError):  # Windows
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    with contextlib.suppress(asyncio.CancelledError):
        await work(job)


if __name__ == "__main__":
    sys.exit(main(Job.from_json(sys.argv[1])))
