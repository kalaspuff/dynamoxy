"""dynamoxy over a network that breaks: a proxy (``tests/hostile.py``) between it and the emulator.

The emulator really stores what reaches it, so each test compares what callers were told with what
is stored:

* every fault alone, on one request of each kind;
* seeded rounds of a concurrent model workload (``tests/hostile_workload.py``) in which a share of
  the requests meets a fault, on several clients and event loops;
* histories of instances on the in-memory backend, whose calls are cut without a network: thousands
  of them take seconds;
* outages, and connections that die without a word;
* with ``HYPOTHESIS_PROFILE=long``, such rounds with outages for ``DYNAMOXY_HOSTILE_SECONDS`` (20
  minutes by default), random seeds, and the process's memory, file descriptors, threads and
  connections after each one (the weekly Fuzz workflow).

A failed round names its seed: ``DYNAMOXY_HOSTILE_SEEDS=<seed>,...`` runs those instead. To replay
one fault, give a ``Script`` the plan of it: ``Script(plan={("PutItem u1", 0): Fault.TRUNCATED})``.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import ctypes
import gc
import os
import socket
import statistics
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from dynamoxy import testing
from dynamoxy.expressions import F
from tests import loops
from tests.conftest import emulator_client, unique_name
from tests.draws import drawn
from tests.hostile import FORWARDED, SLOW, Fault, HostileProxy, Outage, Script
from tests.hostile_workload import (
    BOARDS,
    SECRET,
    SHEETS,
    Round,
    Violations,
    drop,
    prepare,
    run_histories,
    run_journals,
    run_round,
    run_shared,
    watch,
)

pytestmark = pytest.mark.e2e

LONG = os.environ.get("HYPOTHESIS_PROFILE") == "long"
SEEDS = os.environ.get("DYNAMOXY_HOSTILE_SEEDS", "1,2,3").split(",")

#: Fast retries, throttling's too: what is tested is their outcome.
RETRY: dict[str, Any] = {
    "base_delay": 0.002,
    "max_delay": 0.02,
    "throttle_base_delay": 0.002,
    "throttle_max_delay": 0.02,
}


async def wait_until(condition: Callable[[], bool], timeout: float = 30.0) -> None:
    """Waits for something of the proxy or the metrics, which have no event for it."""
    async with asyncio.timeout(timeout):
        while not condition():  # noqa: ASYNC110 - polls a counter of another thread
            await asyncio.sleep(0.01)


async def one_result(call: Awaitable[Any]) -> Any:
    """What a call returned or raised."""
    return (await asyncio.gather(call, return_exceptions=True))[0]


async def reads_at_once(table: dynamoxy.Table, proxy: HostileProxy, prefix: str, count: int) -> list[Any]:
    """What ``count`` reads of item ``a`` return at once, with nothing in the client's way.

    The clients here have timeouts of half a second, which a busy machine's emulator can take to answer. A
    witness with a long one reads beside them, on connections of its own: when it waited as long, failed reads
    say nothing about their client, and are made again. When it did not, they are the client's failure.
    """
    async with emulator_client(proxy.url, table_prefix=prefix, timeout=10) as witness:
        while True:
            reads = asyncio.gather(*(table.get({"pk": "a"}) for _ in range(count)), return_exceptions=True)
            slowest = 0.0
            while not reads.done():
                started = time.monotonic()
                await witness.table("items").get({"pk": "a"})
                slowest = max(slowest, time.monotonic() - started)
            results = await reads
            if slowest < 0.25 or not any(isinstance(result, dynamoxy.TransportError) for result in results):
                return results


@pytest.fixture
def prefix(emulator_endpoint: str) -> Iterator[str]:
    """A table prefix of the test's own, whose tables are deleted after it."""
    prefix = f"{unique_name('hx')}-"
    yield prefix

    async def clean() -> None:
        async with emulator_client(emulator_endpoint) as client:
            for table in await client.list_tables():
                if table.startswith(prefix):
                    await client.table(table).delete_table(missing_ok=True)

    asyncio.run(clean())


# ---- one fault at a time --------------------------------------------------------------------

#: Faults that only take time: the call succeeds.
HARMLESS = {
    Fault.NONE,
    Fault.DELAY,
    Fault.TRICKLE,
    Fault.CLOSE_AFTER_ANSWER,
    Fault.RESET_ON_REUSE,
    Fault.ANSWERED_TWICE,
}
ITEM = {"n": 1, "text": SECRET}


def calls(table: dynamoxy.Table, pk: str) -> Awaitable[Any]:
    """The call of the operation that ``pk`` names."""
    match pk.partition(" ")[0]:
        case "GetItem":
            return table.get({"pk": pk}, consistent=True)
        case "Query":
            return table.query(F("pk") == pk).consistent().all()
        case "BatchGetItem":
            return table.batch_get([{"pk": pk}], consistent=True)
        case "PutItem":
            return table.put({"pk": pk, "n": 2, "text": SECRET})
        case "UpdateItem":
            return table.update({"pk": pk}, F("n").add(1))
        case "DeleteItem":
            return table.delete({"pk": pk})
        case _:
            return table.batch_write(puts=[{"pk": pk, "n": 2, "text": SECRET}])


READS = {"GetItem", "Query", "BatchGetItem"}
OPERATIONS = [*sorted(READS), "PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem"]


@pytest.mark.parametrize("attempts", [1, 4])
@pytest.mark.parametrize("fault", list(Fault))
async def test_a_fault_is_reported_as_what_it_did(
    emulator_endpoint: str, prefix: str, fault: Fault, attempts: int
) -> None:
    timeout = 0.5 if fault in SLOW else 30.0
    keys = {operation: f"{operation} {SECRET}" for operation in OPERATIONS}
    # An answer that is late for good: the test does not wait for it.
    script = Script(plan={(f"{operation} {pk}", 0): fault for operation, pk in keys.items()})
    async with emulator_client(emulator_endpoint, table_prefix=prefix) as direct:
        stored = direct.table("items")
        await stored.create(partition_key=("pk", "S"))
        await stored.batch_write(puts=[{"pk": pk, **ITEM} for pk in keys.values()])
        with HostileProxy(emulator_endpoint, script, late=60) as proxy:
            # A client, and so a connection, for each call: on a shared one, a call sent once another was
            # answered would reuse its connection, and meet that call's fault instead of its own (#446).
            async with contextlib.AsyncExitStack() as clients:
                tables = [
                    (
                        await clients.enter_async_context(
                            emulator_client(
                                proxy.url,
                                table_prefix=prefix,
                                timeout=timeout,
                                retry=dynamoxy.RetryPolicy(max_attempts=attempts, **RETRY),
                            )
                        )
                    ).table("items")
                    for _ in keys
                ]
                results = await asyncio.gather(
                    *(calls(table, pk) for table, pk in zip(tables, keys.values(), strict=True)),
                    return_exceptions=True,
                )
                assert proxy.met[fault] >= len(OPERATIONS)
            await asyncio.to_thread(proxy.settle)
            for (operation, pk), result in zip(keys.items(), results, strict=True):
                what = f"{operation} with {fault}: {result!r}"
                item = await stored.get({"pk": pk}, consistent=True)
                applied = item != {"pk": pk, **ITEM}
                assert SECRET not in str(result) or not isinstance(result, BaseException), what
                managed = operation.startswith("Batch")  # sent again in the batch's next round
                if fault in HARMLESS or managed or (attempts > 1 and operation != "UpdateItem"):
                    # Answered in the end: reads read the item, and writes are stored.
                    assert not isinstance(result, BaseException), what
                    if operation in READS:
                        assert (result if operation == "GetItem" else result[0]) == {"pk": pk, **ITEM}, what
                    else:
                        assert applied, what
                    if operation == "UpdateItem":
                        assert item == {"pk": pk, **ITEM, "n": 2}, what
                elif fault is Fault.THROTTLED:
                    if attempts > 1:
                        assert item == {"pk": pk, **ITEM, "n": 2}, what
                    else:
                        assert isinstance(result, dynamoxy.ThrottlingError), what
                        assert result.retryable, what
                        assert not applied, what
                elif operation in READS:
                    assert isinstance(result, dynamoxy.TransportError | dynamoxy.InternalServerError), what
                    assert result.retryable, what
                else:
                    # An increment is not sent again, whatever the attempts.
                    assert isinstance(result, dynamoxy.WriteOutcomeUnknownError), what
                    assert not result.retryable, what
                    assert applied == (fault in FORWARDED), what


# ---- a workload -----------------------------------------------------------------------------


def hostile_clients(url: str, prefix: str) -> list[dynamoxy.Client]:
    """Clients that retry, that have few connections, and that send nothing twice after a timeout."""
    policies: list[tuple[dict[str, Any], dict[str, Any]]] = [
        ({"max_attempts": 4, "budget": None}, {}),
        ({"max_attempts": 4, "total_timeout": 2.0}, {"max_connections": 4}),
        ({"max_attempts": 3, "retry_timeouts": False}, {}),
    ]
    return [
        emulator_client(url, table_prefix=prefix, timeout=0.6, retry=dynamoxy.RetryPolicy(**RETRY, **policy), **options)
        for policy, options in policies
    ]


async def close_all(clients: list[dynamoxy.Client], proxy: HostileProxy) -> None:
    for client in clients:
        assert client.metrics().in_flight == 0
        await client.close()
    await wait_until(lambda: proxy.connections == 0)


def report(seed: str, violations: list[str]) -> str:
    shown = "\n".join(violations[:10])
    return f"{len(violations)} violations with DYNAMOXY_HOSTILE_SEEDS={seed}:\n{shown}"


@pytest.mark.timeout(300)
@pytest.mark.parametrize("seed", SEEDS)
def test_callers_are_told_what_is_stored(emulator_endpoint: str, prefix: str, seed: str) -> None:
    def direct() -> dynamoxy.Client:
        return emulator_client(emulator_endpoint, table_prefix=prefix)

    async def start() -> None:
        async with direct() as client:
            await prepare(client)

    asyncio.run(start())
    violations = Violations()
    with HostileProxy(emulator_endpoint, Script(seed=int(seed), rate=0.3), late=1.0) as proxy:
        clients = hostile_clients(proxy.url, prefix)
        for client in clients:
            watch(client, violations)
        result = run_round(proxy, direct, clients, seed=seed, operations=12)
        violations += result.violations
        asyncio.run(close_all(clients, proxy))
        assert not violations, report(seed, violations)
        # The round met what it is for.
        assert min(result.tally.done, result.tally.refused, result.tally.unknown) > 0
        assert sum(count for fault, count in proxy.met.items() if fault is not Fault.NONE) > 50


def test_the_proxy_leaves_no_connection_open_that_it_accepted_as_an_outage_began() -> None:
    """The proxy's own fault: asyncio leaves open what it accepted in the turn before its server closes."""
    with HostileProxy("http://127.0.0.1:1") as proxy, contextlib.ExitStack() as clients:

        async def accept_and_cut() -> None:
            for _ in range(3):  # they wait in the backlog: this holds the proxy's loop
                clients.enter_context(socket.create_connection(("127.0.0.1", proxy.port), timeout=5))
            for _ in range(2):  # the second turn begins right after they are accepted
                await asyncio.sleep(0)
            await proxy._cut(Outage.REFUSED)

        for _ in range(5):
            proxy._call(accept_and_cut())
            proxy.restore()
        accepted = proxy.accepted
    gc.collect()  # an open socket warns as it is collected, which fails the test
    assert accepted == 15


@pytest.mark.timeout(900 if LONG else 180)  # thousands of them take minutes on a busy runner
@pytest.mark.parametrize("kind", [run_histories, run_journals])
def test_histories_of_instances_lose_and_repeat_nothing(
    kind: Callable[..., Awaitable[Round]], capsys: pytest.CaptureFixture[str]
) -> None:
    """Instances written in every way, on calls that are cut (#434).

    ``run_histories``: made again until they are answered, while another writer changes the items.
    ``run_journals``: given up for other calls, by the items' only writer.
    """

    ended: collections.Counter[str] = collections.Counter()

    async def run(seed: str, rate: float) -> list[str]:
        async with (
            testing.memory_client(tables=SHEETS, retry=dynamoxy.RetryPolicy.none()) as client,
            testing.memory_client(store=client.store) as direct,
        ):
            result = await kind(client, direct, seed=seed, steps=40, rate=rate)
            tally = result.tally
            ended.update(done=tally.done, refused=tally.refused, unknown=tally.unknown, cancelled=tally.cancelled)
            return result.violations

    chance = drawn(kind.__name__)
    for number in range(5000 if LONG else 60):
        seed, rate = str(chance.randrange(10**9) if LONG else number), (0.1, 0.25, 0.45)[number % 3]
        violations = loops.run_alone(run(seed, rate))
        assert not violations, f"{kind.__name__}(seed={seed!r}, steps=40, rate={rate}): {violations[:3]}"
        capsys.readouterr()  # what dynamoxy logged
    assert min(ended[outcome] for outcome in ("done", "refused", "unknown", "cancelled")) > 100


async def shared(
    seed: str, steps: int, rate: float, ended: collections.Counter[str], *, breaks: bool = False
) -> list[str]:
    """A round of tasks that share instances: what it says was lost, repeated or misreported."""
    again = dynamoxy.RetryPolicy(max_attempts=3, base_delay=0.0001, max_delay=0.0001)
    async with (
        testing.memory_client(tables=BOARDS, retry=again if breaks else dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as direct,
    ):
        result = await run_shared(client, direct, seed=seed, steps=steps, rate=rate, breaks=breaks)
        tally = result.tally
        ended.update(done=tally.done, refused=tally.refused, unknown=tally.unknown, cancelled=tally.cancelled)
        return result.violations


#: Rounds that lost a write before ADR 0066, or while it was made. Some do so in a part of their runs only.
LOST = [
    pytest.param(
        "20379005", 4, 0.45, id="a save on an earlier write took a put called before it for its own (version)"
    ),
    pytest.param("888756863", 3, 0.45, id="an answer ended a later attempt with the same token"),
    pytest.param("300053455", 12, 0.1, id="the same, of a transaction"),
    pytest.param("4300050216", 6, 0.45, id="a repeated token ended a commit that was cut after its first attempt"),
    pytest.param("20225744", 16, 0.45, id="the same, of a transaction that is saved after"),
    pytest.param("20200952", 16, 0.45, id="an update arrived after a refresh"),
    pytest.param("905140", 4, 0.25, id="an update arrived after a later call was answered"),
    pytest.param("500026202", 3, 0.45, id="an update arrived after a patch that wrote nothing (version, put)"),
    pytest.param("472228185", 6, 0.1, id="an answer replaced what a transaction was to save"),
    pytest.param("565676993", 12, 0.1, id="the same, of another transaction"),
    pytest.param("300002872", 12, 0.25, id="a refresh replaced what a transaction was to save"),
    pytest.param("10000953", 16, 0.45, id="a repeated put, compared with what the instance held since"),
    pytest.param("20001822", 12, 0.1, id="a repeated save, compared with what the instance held since"),
    pytest.param("20005744", 6, 0.1, id="a save on an earlier write did not count as an answer"),
    pytest.param("80001846", 12, 0.25, id="a repeat with a token forgot a write that was stored still"),
    pytest.param("200002320", 12, 0.45, id="a repeat with a token forgot what an earlier attempt was made on"),
    pytest.param("500002969", 16, 0.45, id="a put after an update of an item that was deleted and created again"),
    pytest.param("1400006437", 16, 0.25, id="a save after a cut create and an update of another's item (version)"),
    pytest.param("1200030562", 12, 0.45, id="the same, of an instance that was put again"),
    pytest.param("1300040715", 16, 0.45, id="an update with a token of another's item after a cut create"),
    pytest.param("2100039076", 12, 0.45, id="an update of an instance behind with a change of its own"),
    pytest.param("7300058129", 4, 0.25, id="an update answered after the instance was deleted (version)"),
    pytest.param("7100073935", 8, 0.25, id="a repeated token evaluated on an item that was created since (version)"),
]


@pytest.mark.parametrize(("seed", "steps", "rate"), LOST)
def test_tasks_that_shared_instances_and_lost_a_write_lose_none(seed: str, steps: int, rate: float) -> None:
    for _ in range(10):
        assert not loops.run_alone(shared(seed, steps, rate, collections.Counter()))


@pytest.mark.timeout(900 if LONG else 180)
@pytest.mark.parametrize("breaks", [False, True])
def test_tasks_that_share_instances_lose_and_repeat_nothing(capsys: pytest.CaptureFixture[str], breaks: bool) -> None:
    """Three tasks write the same instances at once, in every way, with calls that are cut and tokens given again.

    ``breaks``: requests are sent again within a call as well, each update with a version of its own.
    """
    ended: collections.Counter[str] = collections.Counter()

    chance = drawn("shared", str(breaks))
    for number in range(10_000 if LONG else 400):
        seed, rate = str(chance.randrange(10**9) if LONG else number), (0.1, 0.25, 0.45)[number % 3]
        steps = (3, 6, 12)[number // 3 % 3]
        violations = loops.run_alone(shared(seed, steps, rate, ended, breaks=breaks))
        assert not violations, f"run_shared(seed={seed!r}, steps={steps}, {rate=}, {breaks=}): {violations[:3]}"
        capsys.readouterr()
    assert min(ended[outcome] for outcome in ("done", "refused", "unknown", "cancelled")) > 100


@pytest.mark.parametrize("seed", range(20 if LONG else 3))
async def test_tasks_that_share_instances_on_the_emulator(emulator_endpoint: str, prefix: str, seed: int) -> None:
    """The same with requests that take their time to be answered, by another implementation than the in-memory one."""
    async with emulator_client(emulator_endpoint, table_prefix=prefix) as direct:
        await direct.create_tables(*BOARDS)
        for model in BOARDS:
            retry = dynamoxy.RetryPolicy.none()
            async with emulator_client(emulator_endpoint, table_prefix=prefix, retry=retry) as client:
                result = await run_shared(client, direct, seed=str(seed), steps=8, model=model)
            assert not result.violations, f"seed {seed} of {model.__name__}: {result.violations[:3]}"


async def test_an_instance_that_holds_its_own_earlier_write_is_written_again() -> None:
    """A transaction, a save() and an update() were cut, and the first was made again: every later write was refused."""
    async with (
        testing.memory_client(tables=SHEETS, retry=dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as direct,
    ):
        assert not (await run_journals(client, direct, seed="847998244", steps=40, rate=0.25)).violations


# ---- outages --------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", list(Outage))
async def test_a_client_recovers_from_an_outage_by_itself(emulator_endpoint: str, prefix: str, kind: Outage) -> None:
    calls = 60  # more retries than the budget pays for: 500 tokens, 14 each
    async with emulator_client(emulator_endpoint, table_prefix=prefix) as direct:
        await direct.table("items").create(partition_key=("pk", "S"))
        await direct.table("items").put({"pk": "a"})
        with HostileProxy(emulator_endpoint) as proxy:
            client = emulator_client(
                proxy.url, table_prefix=prefix, timeout=0.5, retry=dynamoxy.RetryPolicy(max_attempts=4, **RETRY)
            )
            reasons: collections.Counter[str] = collections.Counter()
            client.on("request.gave_up", lambda event: reasons.update([str(event.fields["reason"])]))
            table = client.table("items")
            async with client:
                assert await reads_at_once(table, proxy, prefix, calls) == [{"pk": "a"}] * calls
                await asyncio.to_thread(proxy.outage, kind)
                failed = await asyncio.gather(*(table.get({"pk": "a"}) for _ in range(calls)), return_exceptions=True)
                assert all(isinstance(error, dynamoxy.TransportError) and error.retryable for error in failed), failed
                puts = await asyncio.gather(*(table.put({"pk": "b"}) for _ in range(5)), return_exceptions=True)
                for error in puts:
                    # Nothing was sent without a connection (a reset may come before it is made).
                    connected = "cannot connect" not in str(error) and "not sent" not in str(error)
                    expected = dynamoxy.WriteOutcomeUnknownError if connected else dynamoxy.TransportError
                    assert isinstance(error, expected), error
                    assert error.retryable is not connected, error
                    if kind is Outage.SILENT:
                        assert connected, error
                    elif kind is Outage.REFUSED:
                        # Windows tries a refused connection again for 2 s: "not sent: no connection within 0.5 s".
                        assert not connected, error
                await asyncio.to_thread(proxy.restore)
                # The next calls work at once, with no token of the budget left.
                assert await reads_at_once(table, proxy, prefix, calls) == [{"pk": "a"}] * calls
                await client.wait_for_hooks()
            assert reasons["retry_budget"], reasons
            await wait_until(lambda: proxy.connections == 0)


async def test_connections_that_died_silently_are_replaced(emulator_endpoint: str, prefix: str) -> None:
    async with emulator_client(emulator_endpoint, table_prefix=prefix) as direct:
        await direct.table("items").create(partition_key=("pk", "S"))
        await direct.table("items").put({"pk": "a"})
        with HostileProxy(emulator_endpoint) as proxy:
            async with emulator_client(
                proxy.url, table_prefix=prefix, timeout=0.3, connection_idle_timeout=1.0
            ) as client:
                table = client.table("items")
                assert await reads_at_once(table, proxy, prefix, 40) == [{"pk": "a"}] * 40
                await asyncio.to_thread(proxy.outage, Outage.SILENT)
                await asyncio.to_thread(proxy.restore, dead=True)
                # Each attempt that times out drops one of them; the others end as idle ones.
                async with asyncio.timeout(60):
                    while (got := await one_result(table.get({"pk": "a"}))) != {"pk": "a"}:
                        assert isinstance(got, dynamoxy.TransportError), got
                        assert got.retryable, got


@pytest.mark.parametrize("kind", list(Outage))
async def test_close_does_not_wait_for_an_outage(emulator_endpoint: str, prefix: str, kind: Outage) -> None:
    async with emulator_client(emulator_endpoint, table_prefix=prefix) as direct:
        await direct.table("items").create(partition_key=("pk", "S"))
    with HostileProxy(emulator_endpoint) as proxy:
        client = emulator_client(
            proxy.url,
            table_prefix=prefix,
            timeout=0.5,
            max_connections=4,
            batch_max_rounds=2,
            retry=dynamoxy.RetryPolicy(max_attempts=2, base_delay=0.2, max_delay=0.2, throttle_base_delay=0.2),
        )
        table = client.table("items")
        assert await reads_at_once(table, proxy, prefix, 1) == [None]
        await asyncio.to_thread(proxy.outage, kind)
        # In flight, waiting to retry and waiting for a connection slot.
        running = [asyncio.create_task(table.get({"pk": str(number)})) for number in range(12)]
        running.append(asyncio.create_task(table.batch_write(puts=[{"pk": str(number)} for number in range(60)])))
        # Not until all are in flight at once: a retry's delay can be next to none, and its call over by then.
        await wait_until(lambda: client.metrics().in_flight > 0)
        await asyncio.sleep(0.02)
        await client.close()
        assert not all(task.done() for task in running), "close() waited for the calls in progress"
        ended = await asyncio.gather(*running, return_exceptions=True)
        assert all(isinstance(end, dynamoxy.TransportError) for end in ended[:-1]), ended
        assert isinstance(ended[-1], dynamoxy.UnprocessedItemsError), ended[-1]
        assert len(ended[-1].unprocessed) == 60
        await wait_until(lambda: proxy.connections == 0)


# ---- for a long time ------------------------------------------------------------------------


class _Mallinfo(ctypes.Structure):
    """glibc's ``struct mallinfo2``."""

    _fields_ = [
        (name, ctypes.c_size_t)
        for name in (
            *("arena", "ordblks", "smblks", "hblks", "hblkhd"),
            *("usmblks", "fsmblks", "uordblks", "fordblks", "keepcost"),
        )
    ]


def native_memory() -> float:
    """The bytes that C and Rust code allocated and did not free (glibc 2.33 and later, else 0)."""
    mallinfo = getattr(ctypes.CDLL(None), "mallinfo2", None)
    if mallinfo is None:
        return 0.0
    mallinfo.restype = _Mallinfo
    info = mallinfo()
    return float(info.uordblks + info.hblkhd)


def resources() -> dict[str, float]:
    """The process's memory (MB) and Python objects (thousands), open file descriptors and threads (Linux).

    The resident memory still grows where the memory in use does not: glibc keeps what was freed in
    the heaps of the threads that come and go with each round.
    """
    gc.collect()
    with contextlib.suppress(OSError, AttributeError):  # glibc: what was freed goes back to the system
        ctypes.CDLL(None).malloc_trim(0)
    pages = int(Path("/proc/self/statm").read_text().split()[1])
    return {
        "memory": pages * os.sysconf("SC_PAGE_SIZE") / 1e6,
        "native": native_memory() / 1e6,
        "blocks": sys.getallocatedblocks() / 1e3,
        "descriptors": len(os.listdir("/proc/self/fd")),
        "threads": threading.active_count(),
        "os_threads": len(os.listdir("/proc/self/task")),
    }


@pytest.mark.skipif(not LONG, reason="runs for DYNAMOXY_HOSTILE_SECONDS with HYPOTHESIS_PROFILE=long")
@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")
@pytest.mark.timeout(0)
def test_hours_of_it_leave_nothing_behind(
    emulator_endpoint: str, prefix: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Rounds with outages on the same clients, which must hold and use no more at the end than at the start."""
    end = time.monotonic() + float(os.environ.get("DYNAMOXY_HOSTILE_SECONDS", "1200"))
    started = time.monotonic()
    chance = drawn("hours")

    def direct() -> dynamoxy.Client:
        return emulator_client(emulator_endpoint, table_prefix=prefix)

    async def restart() -> None:
        async with direct() as client:
            await drop(client)
            await prepare(client)

    def say(line: str) -> None:
        with capsys.disabled():
            print(line, flush=True)

    samples: list[dict[str, float]] = []
    violations = Violations()
    with HostileProxy(emulator_endpoint, late=1.0) as proxy:
        clients = hostile_clients(proxy.url, prefix)
        for client in clients:
            watch(client, violations)
        say(
            "\n   time round seed       rate requests faults  done refused unknown cut longest  late memory "
            "native blocks fds threads conns"
        )
        while time.monotonic() < end or len(samples) < 3:
            asyncio.run(restart())
            seed, rate = chance.randrange(10**9), chance.choice([0.05, 0.2, 0.4])
            kind, pause = chance.choice([None, *Outage]), chance.uniform(0.5, 3.0)
            proxy.use(Script(seed=seed, rate=rate))
            proxy.met.clear()
            proxy.journal.clear()

            def outage(kind: Outage | None = kind, pause: float = pause) -> None:
                time.sleep(5)
                if kind is not None:
                    proxy.outage(kind)
                    time.sleep(pause)
                    proxy.restore()

            result = run_round(proxy, direct, clients, seed=str(seed), threads=3, seconds=15, during=outage)
            violations += result.violations
            for client in clients:
                if client.metrics().in_flight:
                    violations.add(f"{client.metrics().in_flight} calls are still in flight")
            proxy.journal.clear()
            capsys.readouterr()  # what dynamoxy logged: a line for each call it gave up, kept in memory
            sample = resources()
            samples.append(sample)
            requests, tally = sum(proxy.met.values()), result.tally
            say(
                f"{time.monotonic() - started:7.0f} {len(samples):5} {seed:<10} {rate:4} {requests:8} "
                f"{requests - proxy.met[Fault.NONE]:6} {tally.done:5} {tally.refused:7} {tally.unknown:7} "
                f"{tally.cancelled:3} {tally.longest:7.2f} {tally.overrun:5.2f} {sample['memory']:6.1f} "
                f"{sample['native']:6.2f} {sample['blocks']:6.1f} "
                f"{sample['descriptors']:3.0f} {sample['threads']:3.0f}/{sample['os_threads']:.0f} "
                f"{proxy.connections:5} {kind or ''}"
            )
            assert not violations, report(str(seed), violations)
            # A call cut at a deadline of at most 0.2 s ends by it, but for the read that settles a
            # write (as long again): seconds past it would be a call that does not see its deadline.
            assert tally.overrun < 5, f"seed {seed}: a call ended {tally.overrun:.2f} s after its deadline"
        asyncio.run(close_all(clients, proxy))
    # The first rounds fill caches and pools; from then on nothing may grow.
    settled = samples[len(samples) // 4 :]
    half = max(1, len(settled) // 2)
    for name, margin in (("native", 4.0), ("blocks", 30.0), ("descriptors", 150.0), ("os_threads", 8.0)):
        before = statistics.median(sample[name] for sample in settled[:half])
        after = statistics.median(sample[name] for sample in settled[-half:])
        assert after <= before + margin, f"{name} grew from {before} to {after}: {[s[name] for s in samples]}"
