"""Every order of the requests and answers of tasks that share one instance.

Random rounds (``test_hostile_network.py``) meet an order of a few steps once in 100,000 rounds. Here each request of
two short tasks stops twice, before it reaches the table and before its answer reaches the call, and a depth-first
walk takes every order in which they can go on, or be cut there. Then one more ``save()`` has to be answered with
everything in the table. What was answered must be applied, and stay so unless a later call of its own field replaces
it.

Each run takes all pairs of tasks without a cut call, and those with one that once lost a write. With
``HYPOTHESIS_PROFILE=long``, all pairs have one cut call. Of a pair with more orders than :data:`LIMIT`, that many are
drawn (``tests/draws.py``). A failure names the tasks and the choices of its shortest order, for :func:`play`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
import os
import random
from typing import TYPE_CHECKING, Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
from tests.draws import drawn

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence

LONG = os.environ.get("HYPOTHESIS_PROFILE") == "long"
#: How many orders of one pair of tasks are walked through, and drawn if there are more.
LIMIT = 1500 if LONG else 400
WRITES = {"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"}
KEY = {"id": "u"}
FIELDS = ("n", "a", "b")

type Item = dict[str, Any]


class Board(Model, table="boards"):
    id: Attr[str] = partition_key()
    n: Attr[int] = field(default=0)  # to which each task adds a digit of its own
    a: Attr[int] = field(default=0)  # assigned by the first task only
    b: Attr[int] = field(default=0)  # by the second one
    end: Attr[int] = field(default=0)


class VersionedBoard(Board, table="versioned-boards"):
    version: Attr[str] = dynamoxy.version()


@dataclasses.dataclass
class Call:
    """A call of a task, and how it ended."""

    who: int
    name: str
    kind: str
    began: int
    digit: bool = False  # it adds the digit of its task
    token: bool = False
    value: tuple[str, int] | None = None  # the field that it stores, and its value
    ended: int | None = None
    how: str = "open"

    def __str__(self) -> str:
        return f"{self.name} of task {self.who}"


@dataclasses.dataclass
class Applied:
    """A write that changed the item. ``call``: whose, ``None`` for the test's own."""

    at: int
    call: Call | None
    before: Item
    after: Item | None


class Order:
    """One order: the tasks' calls stop at each request and answer, and go on as ``choices`` say, then by the first."""

    def __init__(
        self,
        model: type[Board],
        tasks: Sequence[str],
        choices: Sequence[int],
        cuts: int,
        draw: random.Random | None = None,
    ) -> None:
        self.model, self.tasks, self.cuts = model, tasks, cuts
        self.choices, self.draw = choices, draw  # whether the choices after those are drawn
        self.widths, self.picks = list[int](), list[int]()
        self.client = testing.memory_client(tables=(model,), retry=dynamoxy.RetryPolicy.none())
        self.client.use(self.watch)
        self.boards: Any = self.client.model(model)
        self.board: Any = None
        #: Where the tasks stand: by task and a number, the future and the ways to go on.
        self.stops: dict[tuple[int, int], tuple[asyncio.Future[str], list[str]]] = {}
        self.numbers = itertools.count()
        self.moving = 0  # how many tasks and late requests are not at a stop
        self.still = asyncio.Event()
        self.running: dict[asyncio.Task[Any] | None, Call] = {}
        self.late_requests: list[asyncio.Task[None]] = []
        self.calls: list[Call] = []
        self.applied: list[Applied] = []
        self.assigned: list[tuple[int, int]] = []  # by whom, and when
        self.versions: dict[str, Item] = {}  # each item that was stored, by its version
        self.now = 0
        self.gated = False
        self.problems: list[str] = []

    def tick(self) -> int:
        self.now += 1
        return self.now

    def item(self) -> Item | None:
        return next((dict(item) for item in testing.items(self.client, self.model)), None)

    # ---- the tasks stop, and go on ---------------------------------------------------------------

    def ends(self) -> None:
        """One that was moving stops, or is done."""
        self.moving -= 1
        if not self.moving:
            self.still.set()

    async def stop(self, who: int, ways: list[str]) -> str:
        """Waits until the walk goes on with this one: the way that it chose."""
        future = asyncio.get_running_loop().create_future()
        self.stops[who, next(self.numbers)] = future, ways
        self.ends()
        return await future

    async def watch(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        call = self.running.get(asyncio.current_task())
        if not self.gated or call is None:
            return await self.send(call, request, call_next)
        if request.operation not in WRITES:
            await self.stop(call.who, ["go"])
            response = await call_next(request)
            await self.stop(call.who, ["go"])
            return response
        way = await self.stop(call.who, ["go", "never sent", "late"])
        if way != "go":
            if way == "late":
                self.moving += 1
                self.late_requests.append(asyncio.create_task(self.send_late(call, request, call_next)))
            raise asyncio.CancelledError
        response, error = None, None
        try:
            response = await self.send(call, request, call_next)
        except dynamoxy.DynamoxyError as refused:
            error = refused
        if await self.stop(call.who, ["go", "cut"]) == "cut":
            raise asyncio.CancelledError
        if error is not None:
            raise error
        assert response is not None
        return response

    async def send_late(self, call: Call, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> None:
        """A request that arrives after its call was cut."""
        try:
            await self.stop(call.who, ["go"])
            await self.send(call, request, call_next)
        except dynamoxy.DynamoxyError:
            pass  # nobody is told
        finally:
            self.ends()

    async def send(
        self, call: Call | None, request: dynamoxy.Request, call_next: dynamoxy.CallNext
    ) -> dynamoxy.Response:
        before = self.item()
        try:
            return await call_next(request)
        finally:
            after = self.item()
            if after != before and before is not None:
                self.applied.append(Applied(self.tick(), call, before, after))
            if after is not None and "version" in after:
                self.versions[after["version"]] = after

    # ---- what a task does ------------------------------------------------------------------------

    async def call(self, call: Call, run: Awaitable[Any]) -> str:
        self.calls.append(call)
        self.running[asyncio.current_task()] = call
        try:
            await run
            call.how = "answered"
        except asyncio.CancelledError:
            call.how = "cut"
        except dynamoxy.DynamoxyError as error:
            call.how = type(error).__name__
        call.ended = self.tick()
        return call.how

    async def task(self, who: int, steps: str) -> None:
        try:
            for step in steps.split("+"):
                await self.stop(who, ["go"])
                await self.step(who, step)
        finally:
            self.ends()

    async def step(self, who: int, step: str) -> None:
        board, boards, model, name = self.board, self.boards, self.model, "ab"[who]
        one = 10**who

        async def transaction(add: Callable[[dynamoxy.Transaction], Any], token: str | None = None) -> None:
            async with self.client.transaction(token=token) as tx:
                add(tx)

        def new(kind: str, value: int | None = None, *, digit: bool = False, token: bool = False) -> Call:
            stores = None if value is None else (name, value)
            return Call(who, step, kind, self.tick(), digit, token, stores)

        match step:
            case "add":
                await self.call(new("update", digit=True), boards.update(board, model.n.add(one)))
            case "add in transaction":
                await self.call(new("update", digit=True), transaction(lambda tx: tx.update(board, model.n.add(one))))
            case "token" | "token in transaction":  # made again until it is answered
                token = f"{step} {who}"
                for _ in range(3):
                    run = (
                        boards.update(board, model.n.add(one), token=token)
                        if step == "token"
                        else transaction(lambda tx: tx.update(board, model.n.add(one)), token)
                    )
                    if await self.call(new("update", digit=True, token=True), run) == "answered":
                        break
            case "save" | "put" | "save in transaction" | "set back":  # made again once, if it was cut
                setattr(board, name, 0 if step == "set back" else getattr(board, name) + 1 + who * 10)
                self.assigned.append((who, self.tick()))
                for _ in range(2):
                    if step == "put":
                        run = boards.put(board)
                    elif step == "save in transaction":
                        run = transaction(lambda tx: tx.save(board))
                    else:
                        run = boards.save(board)
                    if await self.call(new("put" if step == "put" else "save", getattr(board, name)), run) != "cut":
                        break
            case "set":
                await self.call(new("update", 5 + who), boards.update(board, getattr(model, name).set(5 + who)))
            case "patch":
                await self.call(new("update", 5 + who), boards.patch(board, {name: 5 + who}, fields=[name]))
            case "assign":
                setattr(board, name, 7 + who)
                self.assigned.append((who, self.tick()))
            case "refresh":
                await self.call(new("read"), boards.refresh(board))
            case "delete":
                await self.call(new("delete"), boards.delete(board))
            case "renew":
                await self.call(new("delete"), boards.delete(KEY))
                await self.call(new("delete"), boards.create(model(id="u")))
            case "batch":
                setattr(board, name, 8 + who)
                self.assigned.append((who, self.tick()))
                await self.call(new("put", 8 + who), boards.batch_put([board]))
            case _:
                raise ValueError(step)

    # ---- the order, and its judge ----------------------------------------------------------------

    async def play(self) -> list[str]:
        """Plays the order: what is wrong with it."""
        async with self.client:
            await self.boards.create(self.model(id="u"))
            self.board = await self.boards.get_or_raise(self.model.id.eq("u"))
            self.gated, self.moving = True, len(self.tasks)
            tasks = [asyncio.create_task(self.task(who, steps)) for who, steps in enumerate(self.tasks)]
            while True:
                await self.still.wait()
                self.check_version()
                if not self.stops:
                    break
                ways = [
                    (key, way)
                    for key, (_, every) in sorted(self.stops.items())
                    for way in every[: None if self.cuts else 1]
                ]
                pick = self.draw.randrange(len(ways)) if self.draw is not None else 0
                if len(self.picks) < len(self.choices):
                    pick = self.choices[len(self.picks)]
                self.widths.append(len(ways))
                self.picks.append(pick)
                key, way = ways[pick]
                self.cuts -= way != "go"
                self.still.clear()
                self.moving = 1
                self.stops.pop(key)[0].set_result(way)
            await asyncio.gather(*tasks, *self.late_requests)
            self.gated = False
            await self.end()
        self.judge()
        return self.problems

    def check_version(self) -> None:
        """The instance never holds a version with values that were not stored with it."""
        state = self.boards.schema.state(self.board)
        version = (state.stored or {}).get("version")
        if version is not None and version in self.versions and self.versions[version] != state.stored:
            self.problems.append("the instance holds an item that was never stored")

    async def end(self) -> None:
        """The last ``save()`` stores what the instance holds, or is refused until a ``refresh()``."""
        self.board.end = 1
        last = Call(9, "the last save", "save", self.tick())
        held = {name: getattr(self.board, name) for name in FIELDS}
        if await self.call(last, self.boards.save(self.board)) == "answered":
            item = self.item() or {}
            stored = {name: item.get(name) for name in FIELDS}
            if stored != held and all(call.how != "cut" for call in self.calls):
                self.problems.append("the last save did not store what the instance held")
            if stored != {name: getattr(self.board, name) for name in FIELDS}:
                self.problems.append("the instance does not show what its last save stored")
        elif self.item() is not None:
            await self.boards.refresh(self.board)
            self.board.end = 1
            again = Call(9, "a save after refresh()", "save", self.tick())
            if await self.call(again, self.boards.save(self.board)) != "answered":
                self.problems.append("a save after refresh() is refused")

    def judge(self) -> None:
        for who in range(len(self.tasks)):
            mine = [call for call in self.calls if call.digit and call.who == who]
            answered = next((call for call in mine if call.how == "answered"), None)
            digits = [(one, _digit(one.before, who), _digit(one.after, who)) for one in self.applied]
            if answered is not None and not any(after > before for _, before, after in digits):
                self.problems.append(f"{answered} was answered, and never applied")
            if any(after > 1 for *_, after in digits) and all(call.token for call in mine):
                self.problems.append(f"{mine[0]} was counted twice")
            for one, before, after in digits:
                if after < before and answered is not None:
                    self.undone(one, answered)
        for call in self.calls:
            if call.how != "answered" or not call.value:
                continue
            name, value = call.value
            for one in self.applied:
                if one.call is not None and call.who == one.call.who:
                    continue
                if value and one.after and one.before.get(name) == value != one.after.get(name):
                    self.undone(one, call)
                    # Once an overlapping call took it back, as it may, an instance that held it still may store it
                    # again: that is no longer what the call was answered for.
                    break

    def undone(self, by: Applied, lost: Call) -> None:
        """``by`` took back what ``lost`` stored: whether it may."""
        call, assigned = by.call, self.assigned
        if call is None or call.kind == "delete":
            return
        if lost.value and any(who == lost.who and lost.began < at < by.at for who, at in assigned):
            return  # its own task assigned another value
        assert lost.ended is not None
        later = lost.ended < call.began
        if later and call.ended is not None and call.ended < by.at:
            return  # a request that arrived late, which no client can tell
        if later or (self.model is VersionedBoard and call.kind != "put"):  # (a put() checks no version)
            self.problems.append(f"{lost} was answered, and undone by {call}")


def _digit(item: Item | None, who: int) -> int:
    return (item or {}).get("n", 0) // 10**who % 10


async def play(model: type[Board], tasks: Sequence[str], choices: Sequence[int], cuts: int) -> list[str]:
    """What is wrong with one order, as a failure of the tests names it."""
    return await Order(model, tasks, choices, cuts).play()


async def walk(model: type[Board], tasks: Sequence[str], cuts: int) -> tuple[int, dict[str, list[int]]]:
    """All orders of the tasks' steps with up to ``cuts`` cut calls: how many, and the shortest one for each problem."""
    found: dict[str, list[int]] = {}

    async def played(order: Order) -> Order:
        for problem in await order.play():
            if problem not in found or len(order.picks) < len(found[problem]):
                found[problem] = order.picks
        return order

    choices: list[int] = []
    for number in range(1, LIMIT + 1):
        order = await played(Order(model, tasks, choices, cuts))
        picks = [*order.picks]
        while picks and picks[-1] + 1 == order.widths[len(picks) - 1]:
            picks.pop()
        if not picks:
            return number, found
        choices = [*picks[:-1], picks[-1] + 1]
    # Those so far differ in their last steps only.
    draw = drawn(model.__name__, *tasks)
    for _ in range(LIMIT):
        await played(Order(model, tasks, (), cuts, draw))
    return 2 * LIMIT, found


async def check(model: type[Board], pairs: Iterable[tuple[str, ...]], cuts: int) -> int:
    total, problems = 0, []
    for tasks in pairs:
        number, found = await walk(model, tasks, cuts)
        total += number
        problems += [
            f"{problem}: play({model.__name__}, {tasks}, {choices}, {cuts})" for problem, choices in found.items()
        ]
    assert not problems, "\n".join(problems[:10])
    return total


ALONE = ("add", "add in transaction", "token", "token in transaction", "save", "put", "save in transaction")
ALONE += ("set back", "set", "patch", "refresh", "delete", "renew", "batch")
SEVERAL = ("assign+add", "add+save", "token+put", "put+set back", "set+refresh", "assign+token+save", "save+save")
#: Pairs that lost a write once, or were refused without a reason, with one cut call.
LOST = (
    ("token+put", "put+set back"),
    ("set back", "token+put"),
    ("save", "assign+token+save"),
    ("save", "add"),
    ("put", "token"),
    ("put", "patch"),
    ("add", "add in transaction"),
    ("save", "refresh"),
)

EACH_MODEL = pytest.mark.parametrize("model", [Board, VersionedBoard])


def _pairs(part: int, parts: int) -> Iterator[tuple[str, ...]]:
    return itertools.islice(itertools.combinations_with_replacement((*ALONE, *SEVERAL), 2), part, None, parts)


@pytest.mark.timeout(600 if LONG else 120)
@EACH_MODEL
async def test_no_order_of_answered_calls_loses_a_write(model: type[Board]) -> None:
    alone = [*itertools.combinations_with_replacement(ALONE, 2)]
    pairs = [*_pairs(0, 1)] if LONG else [*alone, *LOST]
    assert await check(model, pairs, cuts=0) > 20 * len(pairs)


@pytest.mark.timeout(120)
@EACH_MODEL
async def test_no_order_with_a_cut_call_loses_a_write(model: type[Board]) -> None:
    assert await check(model, LOST, cuts=1) > 100 * len(LOST)


@pytest.mark.skipif(not LONG, reason="all pairs of tasks take minutes: HYPOTHESIS_PROFILE=long")
@pytest.mark.timeout(1200)
@pytest.mark.parametrize("part", range(4))
@EACH_MODEL
async def test_no_order_of_all_pairs_with_a_cut_call_loses_a_write(model: type[Board], part: int) -> None:
    await check(model, _pairs(part, 4), cuts=1)
