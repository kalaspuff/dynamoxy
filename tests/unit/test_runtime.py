"""The asyncio bridge (``crates/dynamoxy-py/src/runtime.rs``): how native calls resolve on event loops.

In-memory calls finish when they are made and yield to the event loop once; calls that wait
(here: injected latency) finish on the runtime's threads and are delivered through the loop's
port (a socket the loop watches, or ``call_soon_threadsafe`` for loops without ``add_reader``).
"""

from __future__ import annotations

import asyncio
import gc
import os
import signal
import subprocess
import sys
import threading
import types
import weakref
from collections.abc import Callable
from types import MappingProxyType
from typing import Any, override

import pytest

import dynamoxy
from dynamoxy import testing


def uvloop_factory() -> Callable[[], asyncio.AbstractEventLoop]:
    uvloop = pytest.importorskip("uvloop")
    return uvloop.new_event_loop


@pytest.fixture(params=["asyncio", "uvloop"])
def new_loop(request: pytest.FixtureRequest) -> Callable[[], asyncio.AbstractEventLoop]:
    """Creates event loops of each kind the bridge is tested on."""
    return asyncio.new_event_loop if request.param == "asyncio" else uvloop_factory()


async def items_table(client: dynamoxy.Client) -> dynamoxy.Table:
    table = client.table("items")
    await table.create(partition_key=("pk", "S"))
    await table.put({"pk": "a", "n": 1})
    return table


async def wait_until(condition: Any, timeout: float = 5.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():  # noqa: ASYNC110 - polls client metrics (there is no event)
            await asyncio.sleep(0.001)


async def test_async_tests_run_on_the_selected_event_loop() -> None:
    loop = asyncio.get_running_loop()
    if os.environ.get("DYNAMOXY_TEST_EVENT_LOOP") == "uvloop":
        import uvloop

        assert isinstance(loop, uvloop.Loop)
    else:
        assert type(loop).__module__.startswith("asyncio")


async def test_in_memory_calls_yield_to_the_event_loop() -> None:
    async with testing.memory_client() as client:
        table = await items_table(client)
        ran: list[str] = []

        async def other() -> None:
            ran.append("other")

        task = asyncio.get_running_loop().create_task(other())
        await table.get({"pk": "a"})
        assert ran == ["other"], "like real I/O, a call lets other tasks run"
        await task


async def test_in_memory_calls_work_in_generator_coroutines() -> None:
    async with testing.memory_client() as client:
        await items_table(client)
        core = await client._core()

        @types.coroutine
        def legacy() -> Any:
            output, _ = yield from core.get_item("items", {"pk": "a"}).__await__()
            return output["item"]

        assert await legacy() == {"pk": "a", "n": 1}


async def test_calls_take_any_mapping_and_refuse_text_as_parameters() -> None:
    async with testing.memory_client() as client:
        table = await items_table(client)
        core = await client._core()
        await core.put_item(
            "items",
            {"pk": "b", "n": 2},
            condition_expression="attribute_not_exists(#p) AND :v > :w",
            expression_attribute_names=MappingProxyType({"#p": "pk"}),
            expression_attribute_values=MappingProxyType({":v": 2, ":w": 1}),
        )
        output, _ = await core.batch_get_item(MappingProxyType({"items": {"keys": [{"pk": "b"}]}}))
        assert output["responses"]["items"] == [{"pk": "b", "n": 2}]
        await core.batch_write_item(MappingProxyType({"items": [("delete", {"pk": "b"})]}))
        arn = (await table.describe()).arn
        assert arn is not None
        await core.tag_resource(arn, MappingProxyType({"team": "a"}))
        assert await table.tags() == {"team": "a"}
        with pytest.raises(TypeError, match="parameters must be a list of values, got str"):
            core.execute_statement('SELECT * FROM "items" WHERE pk = ?', parameters="a")  # type: ignore[arg-type]


async def test_waiting_calls_resolve_on_their_loop() -> None:
    async with testing.memory_client() as client:
        table = await items_table(client)
        testing.inject_fault(client, operation="GetItem", latency=0.01, times=3)
        items = await asyncio.gather(*(table.get({"pk": "a"}) for _ in range(3)))
        assert [item["n"] for item in items if item is not None] == [1, 1, 1]
        testing.inject_fault(client, operation="GetItem", latency=0.01)
        with pytest.raises(dynamoxy.ResourceNotFoundError):
            await client.table("missing").get({"pk": "a"})


async def test_cancelling_a_call_drops_its_work() -> None:
    async with testing.memory_client() as client:
        table = await items_table(client)
        testing.inject_fault(client, operation="GetItem", latency=60.0)
        task = asyncio.get_running_loop().create_task(table.get({"pk": "a"}))
        await wait_until(lambda: client.metrics().in_flight == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await wait_until(lambda: client.metrics().in_flight == 0)
        assert await table.get({"pk": "a"}) == {"pk": "a", "n": 1}


async def large_page(client: dynamoxy.Client) -> Callable[[], Any]:
    """A table with one partition of 20,000 items (a page of about 600 KB), and a call that reads it."""
    table = client.table("large")
    await table.create(partition_key=("pk", "S"), sort_key=("n", "N"))
    await table.batch_write(puts=[{"pk": "p", "n": n, "text": f"item {n}", "flag": n % 2 == 0} for n in range(20_000)])
    core = await client._core()

    def read() -> Any:
        return core.query(
            table.physical_name, key_condition_expression="pk = :p", expression_attribute_values={":p": "p"}
        )

    return read


async def ticks_while(awaitable: Any) -> tuple[Any, int]:
    """The result of ``awaitable``, and how often another task ran while it was awaited."""
    ticks = 0
    running = True

    async def heartbeat() -> None:
        nonlocal ticks
        while running:
            ticks += 1
            await asyncio.sleep(0)

    task = asyncio.get_running_loop().create_task(heartbeat())
    await asyncio.sleep(0)
    before = ticks
    try:
        result = await awaitable
    finally:
        running = False
    during = ticks - before
    await task
    return result, during


@pytest.mark.parametrize("path", ["inline", "port"])
async def test_large_results_are_converted_in_steps_between_which_other_tasks_run(path: str) -> None:
    async with testing.memory_client() as client:
        read = await large_page(client)
        if path == "port":
            testing.inject_fault(client, operation="Query", latency=0.01)
        (output, _), ticks = await ticks_while(read())
        assert [item["n"] for item in output["items"]] == list(range(20_000))
        assert output["items"][3] == {"pk": "p", "n": 3, "text": "item 3", "flag": False}
        assert output["last_evaluated_key"] is None
        # Converting 20,000 items takes several steps of about a millisecond each.
        assert ticks >= 3, f"other tasks ran {ticks} time(s) while the page was converted"


async def test_a_call_cancelled_while_its_result_is_converted_drops_it(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    call_soon = loop.call_soon
    steps_left = False  # whether a result is partly converted: the port scheduled its next step

    def watched(callback: Callable[..., object], *args: Any, context: Any = None) -> asyncio.Handle:
        if getattr(callback, "__name__", "") != "resume":
            return call_soon(callback, *args, context=context)

        def step() -> None:
            nonlocal steps_left
            steps_left = False
            callback(*args)

        nonlocal steps_left
        steps_left = True
        return call_soon(step, context=context)

    async with testing.memory_client() as client:
        read = await large_page(client)
        testing.inject_fault(client, operation="Query", latency=0.05)

        async def query() -> Any:
            return await read()

        monkeypatch.setattr(loop, "call_soon", watched)
        call = loop.create_task(query())
        async with asyncio.timeout(30):
            # Turns of the loop, not a timer: it may take longer than the whole conversion (Windows'
            # clock ticks about every 15 ms).
            while not steps_left:  # noqa: ASYNC110 - there is no event for it
                await asyncio.sleep(0)
        assert not call.done()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        monkeypatch.undo()
        (output, _), _ = await ticks_while(read())
        assert len(output["items"]) == 20_000


class ContinuationsLoop(asyncio.SelectorEventLoop):
    """Counts the drains of the port scheduled with ``call_soon`` to go on converting results."""

    def __init__(self) -> None:
        super().__init__()
        self.pending = self.most = 0

    def call_soon(self, callback: Callable[..., object], *args: Any, context: Any = None) -> asyncio.Handle:
        if getattr(callback, "__name__", "") not in ("drain", "resume"):
            return super().call_soon(callback, *args, context=context)
        self.pending += 1
        self.most = max(self.most, self.pending)

        def run(*arguments: Any) -> None:
            self.pending -= 1
            callback(*arguments)

        return super().call_soon(run, *args, context=context)


def test_results_arriving_while_others_convert_add_no_second_chain_of_drains() -> None:
    async def read_while_others_arrive() -> list[Any]:
        async with testing.memory_client() as client:
            read = await large_page(client)
            core = await client._core()
            # Long enough that the call cannot finish when it is made (a Ready awaitable converts
            # without the port): a slow machine may count a few ms as elapsed at once.
            testing.inject_fault(client, operation="Query", latency=0.05)
            page = read()
            # Small results that arrive (and wake the loop) while the page is converted.
            gets = []
            for delay in range(52, 120, 2):
                testing.inject_fault(client, operation="GetItem", latency=delay / 1000)
                gets.append(core.get_item(client.table("large").physical_name, key={"pk": "p", "n": 1}))
            return await asyncio.gather(page, *gets)

    loop = ContinuationsLoop()
    try:
        (page, _), *gets = loop.run_until_complete(read_while_others_arrive())
    finally:
        loop.close()
    assert len(page["items"]) == 20_000
    assert all(output["item"] == {"pk": "p", "n": 1, "text": "item 1", "flag": False} for output, _ in gets)
    assert loop.most == 1, f"{loop.most} chains of drains converted results at once"


async def scenario() -> list[Any]:
    """Inline and waiting calls, and a cancelled one, on the running loop."""
    async with testing.memory_client() as client:
        table = await items_table(client)
        testing.inject_fault(client, operation="GetItem", latency=0.005, times=2)
        waited = await asyncio.gather(table.get({"pk": "a"}), table.get({"pk": "a"}))
        testing.inject_fault(client, operation="PutItem", latency=60.0)
        task = asyncio.get_running_loop().create_task(table.put({"pk": "b"}))
        await wait_until(lambda: client.metrics().in_flight == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await wait_until(lambda: client.metrics().in_flight == 0)
        return [*waited, await table.get({"pk": "a"}), await table.get({"pk": "b"})]


EXPECTED = [{"pk": "a", "n": 1}, {"pk": "a", "n": 1}, {"pk": "a", "n": 1}, None]


@pytest.mark.parametrize("scheduled", ["the caller's task", "the rest"])
def test_what_a_signal_handler_raises_while_calls_are_answered_ends_the_loop(scheduled: str) -> None:
    """As ``sys.exit()`` in a SIGTERM handler may: it was swallowed, and the process went on.

    The handler runs in whatever Python code comes next, here the loop's ``call_soon()``. The other calls that
    finished at the same time are answered when the loop runs again, as ``asyncio.run()`` runs it to clean up.
    """
    exits = 0

    class ExitingLoop(asyncio.SelectorEventLoop):
        @override
        def call_soon(self, callback: Any, *args: Any, context: Any = None) -> asyncio.Handle:
            nonlocal exits
            if exits == 1 and scheduled == "the rest" and "Port" in repr(callback):
                exits = 2
                raise SystemExit(7)
            handle = super().call_soon(callback, *args, context=context)
            if exits == 1 and scheduled != "the rest" and sys._getframe(1).f_code is running:
                exits = 2
                raise SystemExit(7)
            return handle

    running = asyncio.Handle._run.__code__  # what calls the bridge, which has no Python frame of its own

    async def main() -> list[Any]:
        nonlocal exits
        async with testing.memory_client() as client:
            table = await items_table(client)
            read = await large_page(client)
            testing.inject_fault(client, operation="GetItem", latency=0.05, times=5)
            testing.inject_fault(client, operation="Query", latency=0.05)
            calls = [asyncio.ensure_future(table.get({"pk": "a"})) for _ in range(5)]
            calls.append(asyncio.ensure_future(read()))
            await asyncio.sleep(0)
            exits = 1
            return await asyncio.gather(*calls)

    loop = ExitingLoop()
    try:
        task = loop.create_task(main())
        with pytest.raises(SystemExit):
            loop.run_until_complete(task)
        assert exits == 2
        answers = loop.run_until_complete(asyncio.wait_for(task, 10))
    finally:
        loop.close()
    assert [answer["n"] for answer in answers[:5]] == [1] * 5
    assert len(answers[5][0]["items"]) == 20_000


@pytest.mark.parametrize("asked", ["cancelled", "remove_done_callback", "set_result", "set_exception"])
@pytest.mark.parametrize("raised", [SystemExit(7), KeyboardInterrupt()], ids=repr)
def test_what_a_signal_handler_raises_in_a_future_of_a_call_ends_the_loop(asked: str, raised: BaseException) -> None:
    """A handler may run in a future whose methods are Python: that was taken for "cancelled", and the call was lost."""
    asks: list[str] = []

    class Interrupted(asyncio.Future[Any]):
        def interrupt(self, method: str) -> None:
            if loop.interrupts and method == asked:
                loop.interrupts = False
                asks.append(method)
                raise raised

        @override
        def cancelled(self) -> bool:
            self.interrupt("cancelled")
            return super().cancelled()

        @override
        def remove_done_callback(self, function: Any, /) -> int:
            self.interrupt("remove_done_callback")
            return super().remove_done_callback(function)

        @override
        def set_result(self, result: Any, /) -> None:
            self.interrupt("set_result")
            super().set_result(result)

        @override
        def set_exception(self, exception: Any, /) -> None:
            self.interrupt("set_exception")
            super().set_exception(exception)

    class InterruptedLoop(asyncio.SelectorEventLoop):
        interrupts = own = False

        @override
        def create_future(self) -> asyncio.Future[Any]:
            return Interrupted(loop=self) if self.own else super().create_future()

    async def main() -> list[Any]:
        async with testing.memory_client() as client:
            table = await items_table(client)
            key = {"unknown": "a"} if asked == "set_exception" else {"pk": "a"}
            testing.inject_fault(client, operation="GetItem", latency=0.05, times=3)
            loop.own = True
            calls = [asyncio.ensure_future(table.get(key)) for _ in range(3)]
            await asyncio.sleep(0)
            loop.own, loop.interrupts = False, True
            return await asyncio.gather(*calls, return_exceptions=True)

    loop = InterruptedLoop()
    try:
        task = loop.create_task(main())
        with pytest.raises(type(raised)):
            loop.run_until_complete(asyncio.wait({task}, timeout=20))
        assert asks == [asked]
        loop.run_until_complete(asyncio.wait({task}, timeout=20))
        assert task.done(), "a call was never answered"
        answers = task.result()
        if asked == "set_exception":
            assert [type(answer) for answer in answers] == [dynamoxy.ValidationError] * 3
        else:
            assert [answer["n"] for answer in answers] == [1] * 3
    finally:
        loop.close()


def test_a_cancelled_call_is_dropped_also_when_a_signal_handler_raises_then() -> None:
    class Interrupted(asyncio.Future[Any]):
        @override
        def cancelled(self) -> bool:
            if loop.interrupts:
                loop.interrupts = False
                raise SystemExit(7)
            return super().cancelled()

    class InterruptedLoop(asyncio.SelectorEventLoop):
        interrupts = own = False

        @override
        def create_future(self) -> asyncio.Future[Any]:
            return Interrupted(loop=self) if self.own else super().create_future()

    async def main(client: dynamoxy.Client) -> None:
        core = await client._core()
        table = await items_table(client)
        testing.inject_fault(client, operation="GetItem", latency=60.0)
        loop.own = True
        call = core.get_item(table.physical_name, key={"pk": "a"})
        loop.own = False
        await wait_until(lambda: client.metrics().in_flight == 1)
        assert isinstance(call, Interrupted)
        call.cancel()
        loop.interrupts = True
        await asyncio.sleep(10)

    loop = InterruptedLoop()
    client = testing.memory_client()
    try:
        with pytest.raises(SystemExit):
            loop.run_until_complete(main(client))
        loop.run_until_complete(wait_until(lambda: client.metrics().in_flight == 0))
        loop.run_until_complete(client.close())
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform == "win32", reason="needs signal.setitimer()")
@pytest.mark.timeout(60, method="thread")  # the test takes the timer that the limit uses otherwise
def test_a_signal_that_arrives_while_an_answer_is_built_leaves_no_caller_waiting() -> None:
    """Its handler ran on entry to the loop's ``call_soon()``, which lost the wake-up of the call's task.

    A signal that is delivered late, as on a loaded machine, can interrupt asyncio's own code after the answer was
    given, and what its handler raises there loses the wake-up too, whoever scheduled it (#524). Such a round
    proves nothing and is taken again. When the bridge is at fault, every round is such a one.
    """
    interrupted: types.FrameType | None = None

    class Timed(asyncio.Future[Any]):
        @override
        def cancelled(self) -> bool:  # what the bridge asks before it builds an answer, for some milliseconds
            if loop.arms:
                loop.arms = False
                signal.setitimer(signal.ITIMER_REAL, 0.0002)
            return super().cancelled()

    class TimedLoop(asyncio.SelectorEventLoop):
        arms = False

        @override
        def create_future(self) -> asyncio.Future[Any]:
            return Timed(loop=self) if self.arms else super().create_future()

    def leave(_: int, frame: types.FrameType | None) -> None:
        nonlocal interrupted
        interrupted = frame
        raise SystemExit(7)

    async def ask(client: dynamoxy.Client) -> Any:
        testing.inject_fault(client, operation="GetItem", latency=0.01)
        loop.arms = True
        answer = await client.table("items").get({"pk": "big"})
        signal.setitimer(signal.ITIMER_REAL, 0)  # a signal from here on is too late
        return answer

    async def prepared() -> dynamoxy.Client:  # not entered: a task left waiting for good holds no open client
        client = testing.memory_client()
        table = await items_table(client)
        await table.put({"pk": "big", "numbers": list(range(30_000))})
        return client

    late: list[str] = []
    before = signal.signal(signal.SIGALRM, leave)
    try:
        for _ in range(50):  # a loaded machine may run the timer only once the answer is there
            interrupted = None
            loop = TimedLoop()
            try:
                client = loop.run_until_complete(prepared())
                task = loop.create_task(ask(client))
                ended = False
                try:
                    loop.run_until_complete(task)
                except SystemExit:
                    ended = True
                signal.setitimer(signal.ITIMER_REAL, 0)
                loop.run_until_complete(asyncio.wait({task}, timeout=2))  # no cancel ends a task that lost its wake-up
                loop.run_until_complete(client.close())
                answered = task.done() and task.exception() is None
                if answered:
                    assert len(task.result()["numbers"]) == 30_000
            finally:
                loop.close()
            if interrupted is None:
                continue
            if answered and ended:
                break
            code = interrupted.f_code
            where = f"{code.co_filename}:{interrupted.f_lineno} {code.co_name}"
            # Raised in the caller's own code, once it had its answer, the handler's error ended the caller.
            assert task.done() or code.co_filename.startswith(os.path.dirname(asyncio.__file__)), (
                f"the caller waits for good after a signal in {where}"
            )
            late.append(where if ended else f"{where}, which swallowed it")
            assert len(late) < 10, (
                "no handler ran before the answer woke its caller. If each interrupted call_soon(), the bridge "
                f"is at fault, and not a loaded machine: {late}"
            )
        else:
            pytest.fail(f"no signal arrived while an answer was built (too late: {late})")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, before)


def test_loops_without_add_reader_are_woken_threadsafe() -> None:
    class NoReaders(asyncio.SelectorEventLoop):  # like the Windows proactor loop
        def add_reader(self, *args: Any, **kwargs: Any) -> None:
            raise NotImplementedError

    loop = NoReaders()
    try:
        assert loop.run_until_complete(scenario()) == EXPECTED
    finally:
        loop.close()


def test_each_thread_and_loop_gets_its_own_results(new_loop: Callable[[], asyncio.AbstractEventLoop]) -> None:
    results: dict[int, Any] = {}

    def run(number: int) -> None:
        results[number] = asyncio.run(scenario(), loop_factory=new_loop)

    threads = [threading.Thread(target=run, args=(number,)) for number in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert results == dict.fromkeys(range(4), EXPECTED)


def test_threads_registering_loops_at_once(new_loop: Callable[[], asyncio.AbstractEventLoop]) -> None:
    """A thread's first call on a new loop goes over the registered loops (to release the closed
    ones) while other threads register theirs: before Python 3.15, iterating the registry's
    ``items()`` failed with "dictionary changed size during iteration" then."""

    async def call() -> None:
        async with testing.memory_client() as client:
            table = await items_table(client)
            testing.inject_fault(client, operation="GetItem", latency=0.001)
            await table.get({"pk": "a"})

    closed: list[asyncio.AbstractEventLoop] = []  # stay registered while referenced
    errors: list[BaseException] = []

    def run() -> None:
        for _ in range(15):
            loop = new_loop()
            try:
                loop.run_until_complete(call())
            except BaseException as error:
                errors.append(error)
            finally:
                loop.close()
            closed.append(loop)

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)  # switch threads often, inside the registry's iteration too
    try:
        threads = [threading.Thread(target=run) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
    finally:
        sys.setswitchinterval(interval)
    assert errors == []
    assert len(closed) == 90


def test_a_closed_loop_does_not_keep_its_pending_calls(new_loop: Callable[[], asyncio.AbstractEventLoop]) -> None:
    async def start() -> asyncio.Task[Any]:
        client = testing.memory_client()
        table = await items_table(client)
        testing.inject_fault(client, operation="GetItem", latency=60.0)
        task = asyncio.get_running_loop().create_task(table.get({"pk": "a"}))
        await wait_until(lambda: client.metrics().in_flight == 1)
        return task

    loop = new_loop()
    loop.set_exception_handler(lambda _loop, _context: None)  # "Task was destroyed but it is pending!"
    task = loop.run_until_complete(start())
    loop.close()  # the call is still pending: nobody cancelled its task
    closed = weakref.ref(loop)
    del loop, task
    assert (
        asyncio.run(scenario(), loop_factory=new_loop) == EXPECTED
    )  # a new loop: its port releases the closed loop's calls
    gc.collect()
    assert closed() is None


def _open_descriptors() -> int:
    for directory in ("/proc/self/fd", "/dev/fd"):
        if os.path.isdir(directory):
            return len(os.listdir(directory))
    pytest.skip("cannot count the open file descriptors here")


@pytest.mark.skipif(sys.platform == "win32", reason="the proactor loop is woken threadsafe, without sockets")
def test_closed_loops_that_stay_alive_keep_no_sockets(new_loop: Callable[[], asyncio.AbstractEventLoop]) -> None:
    # A framework may keep a reference to every loop it ran (anyio's run variables keep the root
    # task of a portal loop, Starlette's TestClient runs one per client): each such loop kept its
    # port's socket pair open, and a few hundred tests ran out of file descriptors.
    async def call() -> None:
        client = testing.memory_client()
        await (await items_table(client)).get({"pk": "a"})

    kept: list[asyncio.AbstractEventLoop] = []
    loop = new_loop()  # the bridge, MiniStack-free clients and the loop's own descriptors warmed up
    loop.run_until_complete(call())
    loop.close()
    kept.append(loop)
    before = _open_descriptors()
    for _ in range(30):
        loop = new_loop()
        loop.run_until_complete(call())
        loop.close()
        kept.append(loop)
    assert _open_descriptors() - before <= 2, "only the last loop's pair, until another loop registers"
    assert asyncio.run(scenario(), loop_factory=new_loop) == EXPECTED, "a new loop still works"
    assert _open_descriptors() - before <= 2


def test_uvloop() -> None:
    uvloop = pytest.importorskip("uvloop")
    assert uvloop.run(scenario()) == EXPECTED


@pytest.mark.skipif(sys.platform != "linux", reason="counts threads by name in /proc")
@pytest.mark.parametrize(("value", "threads"), [("1", {1}), ("3", {3}), ("0", {2, 3, 4}), ("many", {2, 3, 4})])
def test_worker_threads_follow_the_environment_variable(value: str, threads: set[int]) -> None:
    program = f"""
import asyncio, pathlib, time
from dynamoxy import testing

async def main():
    async with testing.memory_client() as client:
        testing.inject_fault(client, operation="ListTables", latency=0.001)  # a call that runs on the runtime
        await client.list_tables()
        deadline = time.monotonic() + 2
        while True:  # a thread names itself once it runs, which may take a while on a busy machine
            names = [task.read_text().strip() for task in pathlib.Path("/proc/self/task").glob("*/comm")]
            count = sum(name.startswith("dynamoxy-worke") for name in names)
            if count in {threads} or time.monotonic() > deadline:
                break
            await asyncio.sleep(0.01)
        print(count)

asyncio.run(main())
"""
    environment = {**os.environ, "DYNAMOXY_WORKER_THREADS": value}
    result = subprocess.run([sys.executable, "-c", program], env=environment, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert int(result.stdout) in threads
