"""A model workload that knows what the table should hold, for tests on a hostile network.

:func:`run_round` runs many concurrent actors, on several clients and on event loops of several
threads, through a :class:`tests.hostile.HostileProxy`. Each actor writes items of its own (or
counts its share of shared ones) and remembers, after each call, every value the item may hold now:

* the call succeeded: the new value only;
* it raised an error that says nothing was applied: the values from before;
* its outcome is unknown (``WriteOutcomeUnknownError``, or the call was cancelled): both.

Reads through the hostile network must fit what the actor remembers, and at the end the table, read
from the emulator without the proxy, must too. What does not fit is a violation
(:class:`Violations`): a write reported as done that is not stored, one reported as refused that is,
a page returned short, an item twice, an error of the wrong class, an error that quotes an item.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import contextvars
import dataclasses
import random
import threading
import time
import traceback
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, testing, version
from dynamoxy.repository import _PENDING_WRITES
from tests.hostile import HostileProxy, HostileTunnel

#: Part of every key and text the workload stores: no error or event may quote it.
SECRET = "s3cr3t"


class Doc(Model, table="docs"):
    """Unversioned: puts, batches, queries and cursors."""

    pk: Attr[str] = partition_key()
    sk: Attr[int] = sort_key()
    value: Attr[int]
    text: Attr[str]


class Member(Model, table="members"):
    """Versioned, with a unique email."""

    pk: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
    visits: Attr[int] = field(default=0)
    version: Attr[str] = version()


class Counter(Model, table="counters"):
    pk: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)


class Transfer(Model, table="transfers"):
    pk: Attr[str] = partition_key()
    amount: Attr[int]


class Note(Model, table="notes"):
    """Rewritten by ``rewrite()`` while others count on it."""

    pk: Attr[str] = partition_key()
    revision: Attr[int] = field(default=0)
    hits: Attr[int] = field(default=0)


class Stone(Model, table="stones"):
    """Never written during a round: what reads must return whole."""

    pk: Attr[str] = partition_key()
    sk: Attr[int] = sort_key()
    text: Attr[str]


class Sheet(Model, abstract=True):
    """What instances write while another writer writes the same items (:class:`SheetActor`)."""

    pk: Attr[str] = partition_key()
    hits: Attr[int] = field(default=0)  # counted by updates of an instance
    note: Attr[str] = field(default="")  # saved by the instance
    other: Attr[int] = field(default=0)  # the other writer's, by key
    log: Attr[list[str]] = field(default_factory=list)  # what updates of an instance appended (JournalActor)


class Loose(Sheet, table="loose"):
    """No version."""


class LooseNamed(Sheet, table="loose-named"):
    """No version and a unique name: updates of the name are transactions with a read back."""

    name: Attr[str] = field(unique=True)


class Unmarked(Sheet, table="unmarked", write_ids=False):
    """No version and no write ids: only a token tells an update from its retry."""


class Strict(Sheet, table="strict"):
    version: Attr[str] = version()


class StrictNamed(Sheet, table="strict-named"):
    name: Attr[str] = field(unique=True)
    version: Attr[str] = version()


class Hooked(Sheet, table="hooked"):
    """Its patches read the item, change it and save it (ADR 0057)."""

    version: Attr[str] = version()

    @dynamoxy.before_save
    def strip(self) -> None:
        self.note = self.note.strip()


class HookedNamed(Sheet, table="hooked-named"):
    """The same without a version, and with a unique name."""

    name: Attr[str] = field(unique=True)

    @dynamoxy.before_save
    def strip(self) -> None:
        self.note = self.note.strip()


class Board(Model, abstract=True):
    """What several tasks write through the same instances (:class:`SharedRound`)."""

    pk: Attr[str] = partition_key()
    log: Attr[list[str]] = field(default_factory=list)  # what updates of every task appended
    log0: Attr[list[str]] = field(default_factory=list)  # and those of one task each
    log1: Attr[list[str]] = field(default_factory=list)
    log2: Attr[list[str]] = field(default_factory=list)
    mark0: Attr[int] = field(default=0)  # assigned by one task each, larger every time, and saved
    mark1: Attr[int] = field(default=0)
    mark2: Attr[int] = field(default=0)


class LooseBoard(Board, table="loose-boards"):
    """No version."""


class LooseNamedBoard(Board, table="loose-named-boards"):
    name: Attr[str] = field(unique=True)


class LabelledBoard(Board, table="labelled-boards"):
    """No version, and attributes that every update sets."""

    label: Attr[str | None] = field(template="{mark0}/{mark1}/{mark2}")
    updated_at: Attr[datetime | None] = dynamoxy.updated_at()


class StrictBoard(Board, table="strict-boards"):
    version: Attr[str] = version()


class StrictNamedBoard(Board, table="strict-named-boards"):
    name: Attr[str] = field(unique=True)
    version: Attr[str] = version()


class RuledBoard(Board, table="ruled-boards"):
    """Its patches read the item, change it and save it (ADR 0057)."""

    version: Attr[str] = version()

    @dynamoxy.validator
    def check(self) -> None:
        assert self.mark0 >= 0


BOARDS: tuple[type[Board], ...] = (
    LooseBoard,
    LooseNamedBoard,
    LabelledBoard,
    StrictBoard,
    StrictNamedBoard,
    RuledBoard,
)
SHEETS: tuple[type[Sheet], ...] = (Loose, LooseNamed, Unmarked, Strict, StrictNamed, Hooked, HookedNamed)
VERSIONED = (Strict, StrictNamed, Hooked)
NAMED = (LooseNamed, StrictNamed, HookedNamed)
MODELS = (Doc, Member, Counter, Transfer, Note, Stone, *SHEETS)
STONES = [(f"{SECRET}-stone-{part}", number) for part in range(6) for number in range(40)]

#: Errors that say a call may work later and that nothing was applied.
TRANSIENT = (dynamoxy.TransportError, dynamoxy.ThrottlingError, dynamoxy.InternalServerError)


def text_of(value: int) -> str:
    return f"{SECRET} text {value}"


class Violations(list[str]):
    """What did not hold, from any thread."""

    def add(self, problem: str) -> None:
        self.append(problem)


@dataclasses.dataclass
class Tally:
    """How the calls of a round ended."""

    done: int = 0
    refused: int = 0
    unknown: int = 0
    cancelled: int = 0
    longest: float = 0.0
    #: The longest time a call took past the limit it was given (a deadline or a cancellation).
    overrun: float = 0.0


@dataclasses.dataclass
class Unknown:
    """The outcome of a write that may or may not have been applied."""

    error: BaseException


@dataclasses.dataclass
class Refused:
    """The outcome of a call that applied nothing."""

    error: Exception


class Actor:
    """One task: calls made one after the other, and what it knows of its items."""

    def __init__(self, name: str, seed: str, client: dynamoxy.Client, violations: Violations, tally: Tally) -> None:
        self.name = name
        self.random = random.Random(f"{seed}/{name}")
        self.client = client
        self.violations = violations
        self.tally = tally
        self.cut = 0.15  # the share of calls given a deadline or cancelled
        self.calls: collections.deque[str] = collections.deque(maxlen=16)

    def key(self, suffix: object = "") -> str:
        return f"{SECRET}-{self.name}-{suffix}"

    def problem(self, text: str) -> None:
        self.violations.add(f"{self.name}: {text}\n    its last calls: {'; '.join(self.calls)}")

    async def call[T](
        self,
        what: str,
        make: Callable[[], Awaitable[T]],
        *expected: type[Exception],
        write: bool,
        cut: bool = True,
    ) -> T | Unknown | Refused:
        """Awaits ``make()``, sometimes with a deadline or cancelled, and checks how it ended."""
        chance = self.random.random() if cut else 1.0
        limit = self.random.choice([0.0, 0.002, 0.01, 0.05, 0.2])
        started = time.monotonic()
        try:
            if chance < self.cut / 2:
                async with asyncio.timeout(limit):
                    result = await make()
            elif chance < self.cut:
                with dynamoxy.deadline(limit):
                    result = await make()
            else:
                limit = -1.0
                result = await make()
        except TimeoutError as error:
            if chance >= self.cut / 2:
                self.problem(f"{what} raised {error!r}")
            self.calls.append(f"{what} cancelled after {limit} s")
            self.tally.cancelled += 1
            return Unknown(error) if write else Refused(error)
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            self.calls.append(f"{what} cut")  # by a middleware or a hook, for the caller to see
            self.tally.cancelled += 1
            return Unknown(error)
        except dynamoxy.WriteOutcomeUnknownError as error:
            self.calls.append(f"{what} unknown ({error})")
            self.check_error(what, error)
            if not write:
                self.problem(f"{what}, a read, raised {error!r}")
            if error.retryable:
                self.problem(f"{what}: an unknown outcome is not retryable")
            self.tally.unknown += 1
            return Unknown(error)
        except Exception as error:
            self.calls.append(f"{what} {type(error).__name__} ({error})")
            self.check_error(what, error)
            self.tally.refused += 1
            if isinstance(error, expected):
                return Refused(error)
            if isinstance(error, dynamoxy.UnprocessedItemsError):
                cause = error.error
                if cause is not None and not isinstance(cause, TRANSIENT):
                    self.problem(f"{what} left items unprocessed for {type(cause).__name__}: {cause}")
            elif not isinstance(error, TRANSIENT) or not error.retryable:
                trace = "".join(traceback.format_exception(error)[-4:])
                self.problem(f"{what} raised {type(error).__name__}: {error}\n{trace}")
            return Refused(error)
        else:
            self.calls.append(f"{what} done")
            self.tally.done += 1
            return result
        finally:
            took = time.monotonic() - started
            self.tally.longest = max(self.tally.longest, took)
            if limit >= 0:
                self.tally.overrun = max(self.tally.overrun, took - limit)

    def check_error(self, what: str, error: BaseException) -> None:
        if SECRET in str(error) or SECRET in repr(error):
            self.problem(f"{what}: the error quotes an item: {error!r}")
        if isinstance(error, dynamoxy.ServiceError) and not error.message:
            self.problem(f"{what}: an error without a cause: {type(error).__name__}: {error}")

    async def run(
        self, operations: int, until: float | None, pace: Callable[[], Awaitable[bool]] | None = None
    ) -> None:
        """``operations`` steps, or steps until ``until`` (``time.monotonic()``) or ``pace`` says that it is over."""
        done = 0
        while done < operations if until is None else time.monotonic() < until:
            if pace is not None and not await pace():
                return
            await self.step()
            done += 1

    async def step(self) -> None:
        raise NotImplementedError

    async def check(self, direct: dynamoxy.Client) -> None:
        """Compares the table, read without the proxy, with what this actor was told."""


class DocActor(Actor):
    """Puts, deletes, batches, queries and cursors on a partition of its own."""

    SIZE = 40

    def __init__(self, *args: Any) -> None:
        super().__init__(*args)
        self.docs = self.client.model(Doc)
        self.pk = self.key("docs")
        self.may: dict[int, set[int | None]] = {number: {None} for number in range(self.SIZE)}
        # Unconditional writes that were cut may still be on their way, and land after a later one.
        self.ghosts: dict[int, set[int | None]] = {number: set() for number in range(self.SIZE)}
        self.value = 0

    def doc(self, number: int) -> Doc:
        self.value += 1
        return Doc(pk=self.pk, sk=number, value=self.value, text=text_of(self.value))

    def told(self, number: int, value: int | None, outcome: Any) -> None:
        if isinstance(outcome, Refused):
            return
        if isinstance(outcome, Unknown):
            self.may[number].add(value)
            self.ghosts[number].add(value)
        else:
            self.may[number] = {value, *self.ghosts[number]}

    def saw(self, what: str, found: list[Doc], numbers: range) -> None:
        got = [doc.sk for doc in found]
        if len(set(got)) != len(got):
            self.problem(f"{what} returned an item twice: {got}")
        if got != sorted(got):
            self.problem(f"{what} returned items out of order: {got}")
        values: dict[int, int | None] = {doc.sk: doc.value for doc in found}
        for doc in found:
            if doc.text != text_of(doc.value) or doc.sk not in self.may:
                self.problem(f"{what} returned a damaged item: {doc.sk}, {doc.value}, {doc.text!r}")
                return
        for number in numbers:
            if values.get(number) not in self.may[number]:
                self.problem(f"{what}: item {number} is {values.get(number)}, not one of {self.may[number]}")

    async def step(self) -> None:
        kinds = [self.put, self.delete, self.batch_put, self.batch_delete, self.batch_writer]
        kinds += [self.get, self.query, self.cursors, self.batch_get]
        await self.random.choice(kinds)()

    async def put(self) -> None:
        number = self.random.randrange(self.SIZE)
        doc = self.doc(number)
        self.told(number, doc.value, await self.call("put()", lambda: self.docs.put(doc), write=True))

    async def delete(self) -> None:
        number = self.random.randrange(self.SIZE)
        key = self.docs.key(Doc.pk.eq(self.pk), Doc.sk.eq(number))
        self.told(number, None, await self.call("delete()", lambda: self.docs.delete(key), write=True))

    def told_batch(self, what: str, values: dict[int, int | None], outcome: Any) -> None:
        left: set[int] = set()
        if isinstance(outcome, Refused):
            error = outcome.error
            if not isinstance(error, dynamoxy.UnprocessedItemsError):
                self.problem(f"{what} raised {error!r}")
                left = set(values)
            else:
                left = {int(item["sk"]) for _, item in error.unprocessed}
                if not left or not left <= set(values):
                    self.problem(f"{what} left {left} of {set(values)}")
        for number, value in values.items():
            # An item left may have been written: its request got no answer.
            if number in left:
                self.told(number, value, Unknown(TimeoutError()))
            else:
                self.told(number, value, outcome if isinstance(outcome, Unknown) else None)

    async def batch_put(self) -> None:
        docs = [self.doc(number) for number in self.random.sample(range(self.SIZE), 30)]
        outcome = await self.call("batch_put()", lambda: self.docs.batch_put(docs), write=True)
        self.told_batch("batch_put()", {doc.sk: doc.value for doc in docs}, outcome)

    async def batch_delete(self) -> None:
        numbers = self.random.sample(range(self.SIZE), 5)
        keys = [self.docs.key(Doc.pk.eq(self.pk), Doc.sk.eq(number)) for number in numbers]
        outcome = await self.call("batch_delete()", lambda: self.docs.batch_delete(keys), write=True)
        self.told_batch("batch_delete()", dict.fromkeys(numbers), outcome)

    async def batch_writer(self) -> None:
        docs = [self.doc(number) for number in self.random.sample(range(self.SIZE), 28)]
        flush_size, reused = self.random.choice([10, 100]), self.random.random() < 0.5
        given: dict[int, int | None] = {}  # a flush that fails ends the block: the rest was never put

        async def write() -> None:
            one = Doc(pk=self.pk, sk=0, value=0, text="")
            async with self.client.batch_writer(flush_size=flush_size) as writer:
                for doc in docs:
                    if reused:
                        one.sk, one.value, one.text = doc.sk, doc.value, doc.text
                    given[doc.sk] = doc.value
                    await writer.put(one if reused else doc)

        outcome = await self.call("batch_writer()", write, write=True)
        self.told_batch("batch_writer()", given, outcome)

    async def get(self) -> None:
        number = self.random.randrange(self.SIZE)
        found = await self.call(
            "get()", lambda: self.docs.get(Doc.pk.eq(self.pk), Doc.sk.eq(number), consistent=True), write=False
        )
        if not isinstance(found, Refused | Unknown):
            self.saw("get()", [found] if found else [], range(number, number + 1))

    async def query(self) -> None:
        query = self.docs.query(Doc.pk.eq(self.pk)).consistent().page_size(self.random.choice([7, 25, 100]))
        if self.random.random() < 0.3:
            query = query.prefetch()
        found = await self.call("query()", query.all, write=False)
        if not isinstance(found, Refused | Unknown):
            self.saw("query()", found, range(self.SIZE))

    async def cursors(self) -> None:
        """Pages by cursor, each one asked for again until it is answered."""
        found: list[Doc] = []
        cursor: str | None = None
        for _ in range(200):
            query = self.docs.query(Doc.pk.eq(self.pk)).consistent().page_size(9).after(cursor)
            page = await self.call("page()", query.page, write=False)
            if isinstance(page, Refused | Unknown):
                continue
            found += page.items
            cursor = page.cursor
            if cursor is None:
                self.saw("after()", found, range(self.SIZE))
                return

    async def batch_get(self) -> None:
        numbers = sorted(self.random.sample(range(self.SIZE), 12))
        keys = [self.docs.key(Doc.pk.eq(self.pk), Doc.sk.eq(number)) for number in numbers]
        found = await self.call("batch_get()", lambda: self.docs.batch_get(keys, consistent=True), write=False)
        if not isinstance(found, Refused | Unknown):
            self.saw("batch_get()", found, range(0))
            values = {doc.sk: doc.value for doc in found}
            for number in numbers:
                if values.get(number) not in self.may[number]:
                    self.problem(f"batch_get(): item {number} is {values.get(number)}, not in {self.may[number]}")

    async def check(self, direct: dynamoxy.Client) -> None:
        self.saw("the table", await direct.model(Doc).query(Doc.pk.eq(self.pk)).consistent().all(), range(self.SIZE))


type Stored = tuple[str, str] | None  # a member's email and name, or no item


@dataclasses.dataclass
class Life:
    """One member from its ``create()`` on: what may be stored, and the writes that nothing settled yet."""

    pk: str
    may: set[Stored]
    unsettled: int = 0
    #: What create()s with an unknown outcome wrote: such a request may still be on its way, and be
    #: applied once a delete() has made its condition, that there is no such item, true again.
    late: set[Stored] = dataclasses.field(default_factory=set)
    calls: list[str] = dataclasses.field(default_factory=list)


class MemberActor(Actor):
    """Creates, saves, updates and deletes versioned members with unique emails, by instance.

    Nobody else writes them, so a conflict is wrong: it would be with the actor's own write, which
    the instance settles (ADR 0044, 0046) unless as many are pending as it keeps.
    """

    PENDING = _PENDING_WRITES

    def __init__(self, *args: Any) -> None:
        super().__init__(*args)
        self.members = self.client.model(Member)
        self.lives: list[Life] = []
        self.start()

    def start(self) -> None:
        """A new member: the earlier one stays as it is, and is checked at the end."""
        self.instance: Member | None = None
        self.life = Life(self.key(f"m{len(self.lives)}"), {None})
        self.lives.append(self.life)

    def email(self) -> str:
        return f"{SECRET}.{self.name}.{self.random.randrange(10**9)}@example.com"

    async def step(self) -> None:
        if self.instance is None:
            await self.create()
            return
        await self.random.choice([self.save, self.save, self.update, self.change_email, self.get, self.delete])()

    async def write(
        self, what: str, member: Member, make: Callable[[], Awaitable[Any]], wanted: Callable[[Stored], Stored]
    ) -> Any:
        """A write that turns each value the item may hold (and the instance's) into ``wanted(value)``.

        But an ``update()`` stores nothing of the instance's: an email that a save() did not store stays a change.
        """
        life = self.life
        before = {*life.may} if what == "update()" else {*life.may, (member.email, member.name)}
        conflicts = (dynamoxy.VersionConflictError,) if life.unsettled >= self.PENDING else ()
        outcome = await self.call(what, make, *conflicts, write=True)
        life.calls.append(f"{self.calls[-1]} -> {(member.email, member.name)}")
        if isinstance(outcome, Refused):
            if isinstance(outcome.error, dynamoxy.VersionConflictError):
                self.start()  # as an application does: it reads the item again
            return outcome
        after = {wanted(value) for value in before}
        if isinstance(outcome, Unknown):
            life.unsettled += 1
            life.may |= after
            if what == "create()":
                life.late |= after
            return outcome
        life.unsettled = 0
        held = (member.email, member.name)
        if what == "update()":
            changed = {str(change.path) for change in dynamoxy.changes(member)}
            if "email" in changed:
                state = self.members.schema.state(member)
                assert state is not None
                assert state.stored is not None
                held = (state.stored["email"], member.name)
        stored = wanted(held)
        if stored not in after:
            self.problem(f"{what} left the instance as {stored}, not one of {after}: {life.calls}")
        life.may = {stored}
        return outcome

    async def create(self) -> None:
        member = Member(pk=self.life.pk, email=self.email(), name=f"{SECRET} 0")
        for _ in range(3):  # the same instance again, as an application does: it settles the earlier one
            outcome = await self.write("create()", member, lambda: self.members.create(member), lambda value: value)
            if not isinstance(outcome, Refused | Unknown):
                self.instance = member
                return
        self.start()

    async def save(self) -> None:
        member = self.instance
        assert member is not None
        name = member.name = f"{SECRET} {self.random.randrange(10**6)}"
        await self.write("save()", member, member.save, lambda value: value and (value[0], name))

    async def change_email(self) -> None:
        member = self.instance
        assert member is not None
        email = member.email = self.email()
        await self.write("save() of an email", member, member.save, lambda value: value and (email, value[1]))

    async def update(self) -> None:
        member = self.instance
        assert member is not None
        name = f"{SECRET} {self.random.randrange(10**6)}"
        await self.write(
            "update()", member, lambda: member.update(Member.name.set(name)), lambda value: value and (value[0], name)
        )

    async def delete(self) -> None:
        member = self.instance
        assert member is not None
        life = self.life
        outcome = await self.write("delete()", member, member.delete, lambda _: None)
        if not isinstance(outcome, Refused) and self.life is life:
            self.start()

    async def get(self) -> None:
        life = self.life
        found = await self.call("get()", lambda: self.members.get(Member.pk.eq(life.pk), consistent=True), write=False)
        if not isinstance(found, Refused | Unknown):
            self.saw("get()", found, life)

    def saw(self, what: str, found: Member | None, life: Life) -> None:
        value = (found.email, found.name) if found is not None else None
        if value not in life.may and not (None in life.may and value in life.late):
            self.problem(f"{what}: the member is {value}, not one of {life.may}: {life.calls}")

    async def check(self, direct: dynamoxy.Client) -> None:
        for life in self.lives:
            self.saw("the table", await direct.model(Member).get(Member.pk.eq(life.pk), consistent=True), life)


@dataclasses.dataclass
class Shared:
    """What the actors of every thread were told about the counters and notes they share."""

    lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)
    low: dict[str, int] = dataclasses.field(default_factory=dict)
    high: dict[str, int] = dataclasses.field(default_factory=dict)

    def told(self, key: str, amount: int, outcome: Any) -> None:
        with self.lock:
            if not isinstance(outcome, Refused | Unknown):
                self.low[key] = self.low.get(key, 0) + amount
            if not isinstance(outcome, Refused):
                self.high[key] = self.high.get(key, 0) + amount


class CounterActor(Actor):
    """Counts on shared items, with and without a token; moves amounts in transactions with one."""

    COUNTERS = 3

    def __init__(self, *args: Any, shared: Shared) -> None:
        super().__init__(*args)
        self.counters = self.client.model(Counter)
        self.shared = shared
        self.transfers: list[str] = []
        self.serial = 0

    def token(self) -> str:
        return uuid.uuid4().hex  # not from the seed: MiniStack keeps the tokens of an earlier run of it

    async def step(self) -> None:
        await self.random.choice([self.count, self.count_once, self.count_in_transaction])()

    async def count(self) -> None:
        key = f"{SECRET}-plain-{self.random.randrange(self.COUNTERS)}"
        outcome = await self.call(
            "update(add)",
            lambda: self.counters.update(Counter.pk.eq(key), Counter.count.add(1), upsert=True),
            write=True,
        )
        self.shared.told(key, 1, outcome)

    async def _until_done(self, what: str, make: Callable[[], Awaitable[Any]], *expected: type[Exception]) -> Any:
        """Calls again until it succeeds, as a web request retried with its idempotency key."""
        worst: Any = None
        for _ in range(12):
            outcome = await self.call(what, make, *expected, write=True)
            if not isinstance(outcome, Refused | Unknown):
                return outcome
            if worst is None or isinstance(outcome, Unknown):
                worst = outcome
        return worst

    async def count_once(self) -> None:
        key, token = f"{SECRET}-token-{self.random.randrange(self.COUNTERS)}", self.token()
        outcome = await self._until_done(
            "update(add, token=)",
            lambda: self.counters.update(Counter.pk.eq(key), Counter.count.add(1), token=token),
            # Actors count on the same items at once: DynamoDB refuses one of two transactions.
            dynamoxy.TransactionCanceledError,
            dynamoxy.TransactionConflictError,
        )
        self.shared.told(key, 1, outcome)

    async def count_in_transaction(self) -> None:
        key, token = f"{SECRET}-moved-{self.random.randrange(self.COUNTERS)}", self.token()
        self.serial += 1
        record = self.key(self.serial)

        async def move() -> None:
            async with self.client.transaction(token=token) as tx:
                tx.create(Transfer(pk=record, amount=1))
                tx.update(Counter.pk.eq(key), Counter.count.add(1))

        outcome = await self._until_done(
            "transaction(token=)", move, dynamoxy.TransactionCanceledError, dynamoxy.TransactionConflictError
        )
        self.shared.told(key, 1, outcome)
        if not isinstance(outcome, Refused | Unknown):
            self.transfers.append(record)

    async def check(self, direct: dynamoxy.Client) -> None:
        records = {record.pk async for record in direct.model(Transfer).scan().consistent()}
        for record in self.transfers:
            if record not in records:
                self.problem("a transaction reported as committed left no record")


class ReaderActor(Actor):
    """Reads what nobody writes: whole, or an error."""

    async def step(self) -> None:
        await self.random.choice([self.scan, self.segments, self.scan_cursors, self.partition])()

    def saw(self, what: str, found: list[Stone]) -> None:
        got = sorted((stone.pk, stone.sk) for stone in found)
        if got != STONES:
            twice, missing = len(got) - len(set(got)), len(set(STONES) - set(got))
            self.problem(f"{what} returned {len(got)} of {len(STONES)} items: {missing} missing, {twice} twice")
        if any(stone.text != text_of(stone.sk) for stone in found):
            self.problem(f"{what} returned a damaged item")

    async def scan(self) -> None:
        found = await self.call("scan()", self.client.model(Stone).scan().page_size(50).all, write=False)
        if not isinstance(found, Refused | Unknown):
            self.saw("scan()", found)

    async def segments(self) -> None:
        scan = self.client.model(Stone).scan().segments(4).page_size(30)
        found = await self.call("scan().segments()", scan.all, write=False)
        if not isinstance(found, Refused | Unknown):
            self.saw("scan().segments()", found)

    async def scan_cursors(self) -> None:
        found: list[Stone] = []
        cursor: str | None = None
        for _ in range(200):
            scan = self.client.model(Stone).scan().page_size(60).after(cursor)
            page = await self.call("scan().page()", scan.page, write=False)
            if isinstance(page, Refused | Unknown):
                continue
            found += page.items
            cursor = page.cursor
            if cursor is None:
                self.saw("scan().after()", found)
                return

    async def partition(self) -> None:
        part = self.random.choice(STONES)[0]
        query = self.client.model(Stone).query(Stone.pk.eq(part))
        count = await self.call("query().count()", query.count, write=False)
        if not isinstance(count, Refused | Unknown) and count != 40:
            self.problem(f"query().count() returned {count} of 40")


class SheetActor(Actor):
    """Writes one item after another through instances, while another writer changes them by key.

    Each round of an item (:meth:`step`) counts one hit by an ``update()`` of the instance, in one of
    many forms, then saves a note through the instance. A call that fails is made again until it is
    answered, as an application does, so that the item must then hold one more hit, the note, and
    what the other writer wrote before the update: an instance never takes back what it did not
    read. An item whose calls fail too often is read again, and may hold what the last call wrote.
    """

    ATTEMPTS = 6  # fewer than the writes that an instance settles

    def __init__(self, *args: Any, wait: Callable[[], Awaitable[None]] | None = None) -> None:
        super().__init__(*args)
        self.cut = 0.3
        self.number = 0
        self.serial = 0
        #: Awaited after a write whose outcome is unknown: until its request is no longer on its way.
        self.wait = wait
        self.item: Any = None
        self.cuts: Cuts | None = None  # in memory

    def problem(self, text: str) -> None:
        super().problem(f"{type(self.item).__name__}: {text}")

    async def start(self) -> None:
        self.number += 1
        self.model: Any = self.random.choice(SHEETS)
        self.repository = self.client.model(self.model)
        values: dict[str, Any] = {"name": self.next("name")} if self.model in NAMED else {}
        self.item = self.model(pk=self.key(f"s{self.number}"), **values)
        self.hits, self.other, self.note = 0, 0, ""
        self.calls.clear()
        for _ in range(self.ATTEMPTS):
            # Without a write id, nothing tells that the item is the one an earlier attempt created.
            exists = (dynamoxy.ItemAlreadyExistsError,) if self.model is Unmarked else ()
            outcome = await self.call("create()", lambda: self.repository.create(self.item), *exists, write=True)
            if not self.failed(outcome):
                return
            await self.settle()
        self.item = None

    def next(self, what: str) -> str:
        self.serial += 1
        return f"{SECRET} {what} {self.name} {self.serial}"

    async def settle(self) -> None:
        if self.wait is not None:
            await self.wait()

    @staticmethod
    def failed(outcome: Any) -> bool:
        return isinstance(outcome, Refused | Unknown)

    async def step(self) -> None:
        if self.item is None or self.random.random() < 0.1:
            await self.start()
            if self.item is None:
                return
        stale = None
        if self.random.random() < 0.5:
            stale = await self.read() if self.random.random() < 0.5 else None
            if not await self.others():
                self.item = None
                return
        # A versioned update() of an instance the other writer overtook is refused: it is read again.
        if not await self.count(stale) or not await self.write_note():
            self.item = None
            return
        if self.random.random() < 0.2 and not await self.rewrite():
            self.item = None
            return
        await self.compare()

    async def read(self, project: bool = False) -> Any:
        """The item as stored now, as another instance (a partial one: ``project``)."""

        async def read() -> Any:
            if not project:
                return await self.repository.get(self.model.pk.eq(self.item.pk), consistent=True)
            query = self.repository.query(self.model.pk.eq(self.item.pk)).consistent()
            return (await query.project(self.model.note, as_model=True).all())[0]

        for _ in range(8):
            found = await self.call("get()", read, write=False)
            if not self.failed(found):
                if found is None:
                    self.problem("the item is gone")
                return found
        return None

    async def others(self) -> bool:
        """The other writer: sets its number by key until that is answered."""
        self.other += 1
        for _ in range(8):
            outcome = await self.call(
                "another writer's update()",
                lambda: self.repository.update(self.model.pk.eq(self.item.pk), self.model.other.set(self.other)),
                write=True,
            )
            if not self.failed(outcome):
                return True
            await self.settle()
        return False

    async def count(self, stale: Any) -> bool:
        """One more hit, through the instance: the same update again until it is answered."""
        model, item = self.model, self.item
        actions = [model.hits.add(1)]
        if self.random.random() < 0.5 and model in NAMED:
            actions.append(model.name.set(self.next("name")))
        token = str(uuid.UUID(int=self.random.getrandbits(128))) if self.random.random() < 0.5 else None
        condition = model.hits < 10**6 if self.random.random() < 0.3 else None
        if model is Unmarked and token is None:
            token = str(uuid.UUID(int=self.random.getrandbits(128)))
        if self.random.random() < 0.2:
            partial = await self.read(project=True)
            if partial is None:
                return False
            item = partial
        in_transaction = token is None and self.random.random() < 0.3
        unknown = 0
        for attempt in range(1, 9):
            what = f"update({'token=' if token else ''}{', condition=' if condition is not None else ''})"
            if attempt == 2 and token is not None and stale is not None:
                item, what = stale, f"{what} of an instance read before"  # the retry of a request, on an old read
            held = item

            async def update(held: Any = held) -> Any:
                if in_transaction:
                    return await self.client.transaction().update(held, *actions, condition=condition).commit()
                return await self.repository.update(held, *actions, condition=condition, token=token)

            partial_before = self.partial(item)
            outcome = await self.call(
                f"transaction().{what}" if in_transaction else what,
                update,
                dynamoxy.VersionConflictError,
                dynamoxy.TransactionCanceledError,
                *[dynamoxy.IdempotentParameterMismatchError] * (token is not None and self.cuts is not None),
                write=True,
            )
            if not self.failed(outcome):
                break
            error = outcome.error
            if isinstance(error, dynamoxy.IdempotentParameterMismatchError):
                if self.cuts is not None and not self.cuts.unheard_of(token):
                    self.problem(f"{what} raised {error!r}, though its caller was told how each attempt ended")
                return False
            if isinstance(outcome, Unknown):
                unknown += 1
                if "was applied" in str(error) and self.random.random() < 0.5:
                    break  # applied: the instance reads its item before it is saved
            if partial_before and not self.partial(item) and not item.is_loaded:
                self.problem(f"a partial instance is whole after its update() failed with {error!r}")
            if isinstance(error, dynamoxy.TransactionCanceledError) and not isinstance(
                error.errors[0] if error.errors else None, dynamoxy.VersionConflictError
            ):
                # Refused since the item holds this instance's cut update: a transaction settles nothing.
                if not unknown:
                    self.problem(f"{what} was canceled without a cut one before it")
                if unknown > 1:  # the note's writes may be cut too: more than its last four pending
                    item = await self.read()
                    if item is None:
                        return False
                break
            if isinstance(error, dynamoxy.VersionConflictError | dynamoxy.TransactionCanceledError):
                if model not in VERSIONED:
                    self.problem(f"{what} raised {error!r} for a model without a version")
                if unknown and token is None:
                    return False  # what the cut one did is not known any more
            await self.settle()
            conflict = isinstance(error, dynamoxy.VersionConflictError | dynamoxy.TransactionCanceledError)
            if conflict or unknown >= self.ATTEMPTS:
                if token is None and unknown:
                    return False
                item = await self.read()
                unknown = 0
                if item is None:
                    return False
        else:
            return False
        self.item = item
        self.hits += 1
        return True

    def partial(self, item: Any) -> bool:
        state = self.repository.schema.state(item)
        return state is not None and bool(state.partial)

    async def write_note(self) -> bool:
        """Another note, saved by the instance: until that is answered."""
        model, before = self.model, self.note
        item = self.item
        if self.partial(item) or self.random.random() < 0.05:
            item = self.item = await self.read()
            if item is None:
                return False
        self.note = self.next("note")
        kinds = ["save()", "save()", "put()", "update()", "transaction().save()"]
        kinds += ["save(condition=)", "patch()"] if model is not Unmarked else []  # settled by a write id
        kind = self.random.choice(kinds)
        cut = overtaken = False
        for attempt in range(1, 4):
            if attempt > 1 and kind not in ("save(condition=)", "patch()") and self.random.random() < 0.3:
                kind = self.random.choice(["save()", "put()", "update()"])  # one kind settles another

            async def write(kind: str = kind, item: Any = item) -> Any:
                if kind == "update()":
                    return await self.repository.update(item, model.note.set(self.note))
                if kind == "patch()":
                    return await self.repository.patch(item, {"note": self.note}, fields={"note"})
                item.note = self.note
                if kind == "put()":
                    return await self.repository.put(item)
                if kind == "transaction().save()":
                    return await self.client.transaction().save(item).commit()
                condition = model.note == before if kind == "save(condition=)" else None
                return await self.repository.save(item, condition=condition)

            state = self.repository.schema.state(item)
            # An instance known to be behind its item must be read again first.
            behind = state is not None and state.behind
            # One read again does not know a write that was cut before, and may only arrive now.
            conflicts = [dynamoxy.ConditionalCheckFailedError] * (behind or overtaken)
            expected = (dynamoxy.TransactionCanceledError, *conflicts)
            outcome = await self.call(f"{kind} of a note", write, *expected, write=True)
            if not self.failed(outcome):
                if item.note != self.note:
                    self.problem(f"{kind} left the instance with {item.note!r}, not {self.note!r}")
                return True
            await self.settle()
            cut |= isinstance(outcome, Unknown)
            if isinstance(outcome.error, dynamoxy.ConditionalCheckFailedError):
                item, overtaken = await self.read(), cut
                self.item = item
                if item is None:
                    return False
            if isinstance(outcome.error, dynamoxy.TransactionCanceledError):
                kind = "save()"  # alone, it settles what the canceled one found
        return False

    async def rewrite(self) -> bool:
        """One more hit and another note by a ``rewrite()`` of the table, until that is answered.

        The other writer changes the item after it was read, in an attribute that the model has and in one that
        it does not declare: neither may be lost, and the hit is counted once.
        """
        model, item, note = self.model, self.item, self.next("note")
        interrupted = overtaken = self.random.random() < 0.5
        self.other += interrupted
        unique = self.next("name") if model in NAMED and self.random.random() < 0.5 else None

        async def transform(sheet: Any) -> Any:
            nonlocal interrupted
            if sheet.pk != item.pk or sheet.note == note:
                return None
            if interrupted:
                await self.repository.update(model.pk.eq(item.pk), model.other.set(self.other))
                await self.repository.table.update({"pk": item.pk}, dynamoxy.F("theirs").set(self.other))
                interrupted = False
            sheet.hits += 1
            sheet.note = note
            if unique is not None:
                sheet.name = unique
            return sheet

        for _ in range(8):
            outcome = await self.call(
                "rewrite()", lambda: self.repository.rewrite(transform, consistent=True), write=True
            )
            if not self.failed(outcome):
                break
            await self.settle()
        else:
            return False
        self.hits += 1
        self.note = note
        self.item = await self.read()
        if self.item is None:
            return False
        stored = self.repository.schema.state(self.item).stored or {}  # type: ignore[union-attr]
        if overtaken and stored.get("theirs") != self.other:
            self.problem(f"rewrite() took back an attribute of the other writer's: {stored.get('theirs')}")
        return True

    async def compare(self) -> None:
        """The item holds what the answered calls wrote."""
        found = await self.read()
        if found is None:
            return
        held, wanted = (found.hits, found.other, found.note), (self.hits, self.other, self.note)
        if held != wanted:
            self.problem(f"the item holds (hits, other, note) {held}, not {wanted}")
            self.item = None


class HookError(Exception):
    """An ``after_*`` hook failed: the write it follows was made, and its caller knows."""


class LoadError(Exception):
    """An ``after_load`` hook failed: the write that returned the item was made, if the call sent one."""


class DynamoxyHookError(HookError, dynamoxy.TransportError):
    """The same of a call that the hook made with dynamoxy: ``AfterHookError`` says that the write was made."""


class DynamoxyLoadError(LoadError, dynamoxy.TransportError):
    """As :class:`DynamoxyHookError`; as it is when the call sent nothing that was applied."""


@dataclasses.dataclass(eq=False)
class Entry:
    """A call of a :class:`JournalActor`: ``name`` is what its updates append to the log of each item."""

    name: str
    kind: str
    items: list[int]
    token: str | None = None
    #: The items in which it was seen stored.
    stored: set[int] = dataclasses.field(default_factory=set)


class JournalActor(Actor):
    """Writes two items through one instance each, and goes on with other calls after one that was cut.

    Nobody else writes the items, so whatever was cut in between: what was ever stored by an update
    stays stored, once, an answered call did what it says, and no call meets a conflict but those
    that settle nothing (transactions). An application that gives up on a call is held to less than
    one that repeats it (:class:`SheetActor`), but an instance may not lose what it did.
    """

    direct: dynamoxy.Client
    cuts: Cuts

    async def start(self) -> None:
        self.model: Any = self.random.choice([model for model in SHEETS if model is not Unmarked])
        self.repository = self.client.model(self.model)
        self.items: list[Any] = []
        for number in range(2):
            values: dict[str, Any] = {"name": f"{SECRET} name {number}"} if self.model in NAMED else {}
            item = self.model(pk=self.key(number), **values)
            await self.direct.model(self.model).create(item)
            self.items.append(await self.direct.model(self.model).get_or_raise(self.model.pk.eq(item.pk)))
        self.stored = [await self.raw(number) for number in range(2)]
        self.logs: list[set[str]] = [set(), set()]  # every entry that was ever stored
        self.last: list[Entry | None] = [None, None]  # the call that wrote each item as it is now
        self.pending = [0, 0]  # calls of each instance cut since one was answered
        self.unread = [False, False]  # its last update was applied, and its item not read
        self.repeat: Entry | None = None
        self.tokens: list[Entry] = []  # calls with a token that were cut: made again after others, too
        self.serial = 0
        self.told = False  # an AfterHookError said that the write of the last call was applied

    async def raw(self, number: int) -> dict[str, Any]:
        item = await self.direct.model(self.model).table.get({"pk": self.key(number)}, consistent=True)
        assert item is not None
        return item

    async def wrote(self, entry: Entry) -> None:
        for number in entry.items:
            before, now = self.stored[number], await self.raw(number)
            if now == before:
                continue
            self.stored[number], self.last[number] = now, entry
            entry.stored.add(number)
            log = now["log"]
            if len(set(log)) != len(log):
                self.problem(f"{entry.kind} {entry.name} was applied twice: item {number} holds {log}")
                self.stored[number] = {**now, "log": list(dict.fromkeys(log))}
            if gone := self.logs[number] - set(log):
                self.problem(f"{entry.kind} {entry.name} took {sorted(gone)} back from item {number}")
            self.logs[number] = set(log)

    def repeatable(self, entry: Entry) -> bool:
        """Whether an instance can tell that ``entry`` was applied: no other write came after it."""
        if any(late for late in self.cuts.late):
            return False
        return all(number not in entry.stored or self.last[number] is entry for number in entry.items)

    def next(self) -> Entry:
        self.serial += 1
        kinds = ["update()"] * 4 + ["update(token=)"] * 3 + ["save()"] * 4 + ["put()", "patch()", "refused save()"]
        kinds += ["transaction of updates"] * 2 + ["transaction of an update and a save", "transaction(token=)"]
        kind = self.random.choice(kinds)
        number = self.random.randrange(2)
        both = kind.startswith("transaction") and self.random.random() < 0.7
        items = [number, 1 - number] if both else [number]
        token = str(uuid.UUID(int=self.random.getrandbits(128))) if "token" in kind else None
        return Entry(f"e{self.serial}", kind, items, token)

    async def make(self, entry: Entry, notes: list[str]) -> Any:
        """Makes the call; the error of a hook is raised as the hook raised it, and :attr:`told` is noted."""
        self.told = False
        try:
            return await self.write(entry, notes)
        except dynamoxy.AfterHookError as error:
            self.told = True
            raise (error.error or error) from None

    async def write(self, entry: Entry, notes: list[str]) -> Any:
        model, repository, items = self.model, self.repository, [self.items[number] for number in entry.items]
        item, append = items[0], model.log.append([entry.name])
        if entry.kind.startswith("update"):
            return await repository.update(item, append, token=entry.token)
        if entry.kind == "patch()":
            return await repository.patch(item, {"note": notes[0]}, fields={"note"})
        if entry.kind == "refused save()":
            return await repository.save(item, condition=model.hits == -1)
        if entry.kind in ("save()", "put()"):
            return await (repository.save(item) if entry.kind == "save()" else repository.put(item))
        if entry.kind == "rewrite()":

            def transform(sheet: Any) -> Any:
                if entry.name in sheet.log:
                    return None
                sheet.log.append(entry.name)
                return sheet

            return await repository.rewrite(transform, segments=2, consistent=True)
        transaction = self.client.transaction(token=entry.token)
        for position, each in enumerate(items):
            if position == 0 and "a save" in entry.kind:
                transaction.save(each)
            else:
                transaction.update(each, append)
        return await transaction.commit()

    async def step(self) -> None:
        for number in range(2):
            if self.pending[number] >= SheetActor.ATTEMPTS or (self.unread[number] and self.model in VERSIONED):
                await self.refresh(number)
        if self.random.random() < 0.06:
            await self.rewrite()
            return
        entry, later, serial = self.repeat, self.repeat, self.serial
        if entry is None or not self.repeatable(entry) or self.random.random() < 0.4:
            entry = self.next()
        # The first of two cut calls again, by its token: the later one stays pending.
        earlier = [one for one in self.tokens if one is not self.repeat]
        again = bool(earlier) and not self.cuts.late and self.random.random() < 0.3
        if again:
            entry = self.random.choice(earlier)
        self.repeat = None
        saves = "save()" in entry.kind or "a save" in entry.kind or entry.kind == "put()"
        if saves or (not again and self.random.random() < 0.2):  # an update may find a change that was not saved
            self.items[entry.items[0]].note = f"{SECRET} note {entry.name}"
        notes = [self.items[number].note for number in entry.items]
        if entry.kind == "patch()":
            notes[0] = f"{SECRET} patched {entry.name}"
        self.cuts.call = entry
        cut = any(self.pending[number] for number in entry.items)
        states = [self.repository.schema.state(self.items[number]) for number in entry.items]
        behind = [state is not None and bool(state.behind) for state in states]
        # Refused before it is sent: a write of the whole of an item whose instance is behind it.
        whole = [saves] + ["a save" not in entry.kind and saves] * (len(behind) - 1)
        refused = any(one and all_of_it for one, all_of_it in zip(behind, whole, strict=True))
        expected: list[type[Exception]] = [HookError, LoadError]
        if again:  # others wrote since, and the token may not tell any more
            expected += [dynamoxy.IdempotentParameterMismatchError, dynamoxy.ConditionalCheckFailedError]
            expected += [dynamoxy.TransactionCanceledError]
        if refused:
            expected.append(dynamoxy.ConditionalCheckFailedError)
        if entry.kind == "refused save()":
            expected.append(dynamoxy.ConditionalCheckFailedError)
        if entry.kind.startswith("transaction"):  # which settle nothing
            expected += [dynamoxy.TransactionCanceledError] * cut
            expected += [dynamoxy.ConditionalCheckFailedError] * (cut and entry.token is not None)
        expected += [dynamoxy.IdempotentParameterMismatchError] * (entry.token is not None)
        before = [self.stored[number] for number in entry.items]
        self.cuts.requests = 0
        first = self.serial > serial and not again
        outcome = await self.call(
            f"{entry.kind} {entry.name} of {entry.items}", lambda: self.make(entry, notes), *expected, write=True
        )
        if self.cuts.requests > 20:
            self.problem(f"{entry.kind} {entry.name} took {self.cuts.requests} requests")
        failed = outcome.error if isinstance(outcome, Refused | Unknown) else None
        if isinstance(failed, DynamoxyHookError | DynamoxyLoadError):
            # Not a call made again, whose first attempt may have arrived only now.
            if entry.stored and first and not self.told:
                self.problem(f"{entry.kind} {entry.name} was made, and its caller told of a {type(failed).__name__}")
            if self.told and not entry.stored:
                self.problem(f"{entry.kind} {entry.name} was not made, and its caller told that it was")
        mismatch = isinstance(failed, dynamoxy.IdempotentParameterMismatchError)
        if mismatch and not again and not self.cuts.unheard_of(entry.token):
            self.problem(f"{entry.kind} {entry.name} raised {failed!r}, though its caller was told how it ended")
        if failed is not None and not isinstance(failed, HookError):
            if isinstance(failed, LoadError):
                # Told that the write was made; or an earlier one was found, and nothing was sent.
                made = any(one is not self.stored[number] for one, number in zip(before, entry.items, strict=True))
                self.repeat = None if made else entry
                for number in entry.items:
                    self.pending[number] += 1
                    state = self.repository.schema.state(self.items[number])
                    self.unread[number] |= made or (state is not None and bool(state.behind))
            elif isinstance(outcome, Unknown):
                self.repeat = entry
                if entry.token is not None and entry not in self.tokens:
                    self.tokens = [*self.tokens[-2:], entry]
                for number in entry.items:
                    self.pending[number] += 1
                    self.unread[number] |= "was applied" in str(failed)
            elif refused and isinstance(failed, dynamoxy.ConditionalCheckFailedError):
                for number in entry.items:
                    await self.refresh(number)
            elif isinstance(failed, dynamoxy.ThrottlingError) and self.random.random() < 0.5:
                self.repeat = entry
            return
        if refused:
            self.problem(f"{entry.kind} {entry.name} of an instance behind its item was answered")
        if entry.kind == "refused save()":
            self.problem("a save() whose condition is false was answered")
        self.tokens = [one for one in self.tokens if one is not entry]
        if again:
            for number in entry.items:
                if entry.name not in self.logs[number]:
                    self.problem(f"{entry.kind} {entry.name} did not reach item {number} when it was made again")
                state = self.repository.schema.state(self.items[number])
                self.unread[number] |= state is not None and bool(state.behind)
            self.repeat = later
            return
        for position, number in enumerate(entry.items):
            self.answered(entry, position, number, notes[position])

    async def rewrite(self) -> None:
        """A ``rewrite()`` of the table, whose instances are others than the ones held: those are read again."""
        self.serial += 1
        entry = Entry(f"e{self.serial}", "rewrite()", [0, 1])
        self.cuts.call = entry
        for _ in range(self.random.randrange(1, 4)):
            outcome = await self.call(
                f"rewrite() {entry.name}", lambda: self.make(entry, []), HookError, LoadError, write=True
            )
            if not isinstance(outcome, Refused | Unknown):
                if missed := [number for number in (0, 1) if entry.name not in self.logs[number]]:
                    self.problem(f"rewrite() {entry.name} was answered, and did not reach {missed}")
                break
        for number in (0, 1):
            await self.refresh(number)

    def answered(self, entry: Entry, position: int, number: int, note: str) -> None:
        """An answered ``entry`` did what it says, and left the instance as its item, unless that was not read."""
        item, stored = self.items[number], self.stored[number]
        writes_note = entry.kind in ("save()", "put()", "patch()") or ("a save" in entry.kind and position == 0)
        if writes_note:
            if stored["note"] != note:
                self.problem(f"{entry.kind} {entry.name} left the note {stored['note']!r}, not {note!r}")
        elif entry.name not in self.logs[number]:
            self.problem(f"{entry.kind} {entry.name} did not reach item {number}: {stored['log']}")
        # A note set since the first attempt of a call that was cut is a change on top of what it left.
        same = list(item.log) == stored["log"] and item.note in (stored["note"], note)
        # A patch of a model with hooks was told of its after_save hook's error; an after_load hook that failed
        # after it left the instance behind its item, which its next save() refuses.
        state = self.repository.schema.state(item)
        behind = entry.kind == "patch()" and state is not None and state.behind
        if not same and not behind and not entry.kind.startswith("transaction"):  # which tells nobody of a failed read
            self.problem(f"{entry.kind} {entry.name} left the instance with {item.log}, {item.note!r}, not {stored}")
        self.unread[number] = not same
        self.pending[number] = 0

    async def refresh(self, number: int) -> None:
        await self.cuts.land()
        item, failed = self.items[number], True
        while failed:
            outcome = await self.call("refresh()", lambda: self.repository.refresh(item), LoadError, write=False)
            failed = isinstance(outcome, Refused | Unknown)
        self.pending[number], self.unread[number] = 0, False
        self.repeat = None


class NoteActor(Actor):
    """Rewrites every note while it and others count on them."""

    NOTES = 25

    def __init__(self, *args: Any, shared: Shared, rewrites: bool) -> None:
        super().__init__(*args)
        self.notes = self.client.model(Note)
        self.shared = shared
        self.rewrites = rewrites
        self.revision = 0

    async def step(self) -> None:
        if self.rewrites and self.random.random() < 0.2:
            await self.rewrite()
        else:
            await self.hit()

    async def hit(self) -> None:
        key = f"{SECRET}-note-{self.random.randrange(self.NOTES)}"
        outcome = await self.call(
            "update(hits)", lambda: self.notes.update(Note.pk.eq(key), Note.hits.add(1)), write=True
        )
        self.shared.told(key, 1, outcome)

    async def rewrite(self) -> None:
        self.revision += 1
        revision = self.revision

        def transform(note: Note) -> Note | None:
            if note.revision >= revision:
                return None
            note.revision = revision
            return note

        result = await self.call(
            "rewrite()", lambda: self.notes.rewrite(transform, segments=2, page_size=10, consistent=True), write=True
        )
        if isinstance(result, Refused | Unknown):
            return
        if result.read != self.NOTES or result.cursor is not None or result.written + result.skipped != result.read:
            self.problem(f"rewrite() of {self.NOTES} notes returned {result}")
        self.finished = revision

    finished = 0

    async def check(self, direct: dynamoxy.Client) -> None:
        for note in await direct.model(Note).scan().consistent().all():
            if self.rewrites and note.revision < self.finished:
                self.problem(f"rewrite() reported revision {self.finished}, and a note holds {note.revision}")


class Cuts:
    """A middleware that makes calls fail as a network does, for a client without one (in memory).

    A request that is cut may be applied, or not, or be on its way: it is then applied right before
    the next write, which is what an instance can settle (one that comes later still is a write of
    its own to a model without a version). Hooks are cut too, once the write they follow was made.
    """

    WRITES = frozenset({"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems"})

    def __init__(
        self,
        client: dynamoxy.Client,
        seed: str,
        rate: float,
        *,
        wrote: Callable[[Any], Awaitable[None]] | None = None,
        models: Sequence[type[Model]] = SHEETS,
    ) -> None:
        self.random = random.Random(f"{seed}/cuts")
        self.rate = rate
        #: The call that requests are for, and what is told of it after each write that was applied.
        self.call: Any = None
        self.wrote = wrote
        self.requests = 0
        self.hook_errors = 0.0  # the share of after_* hooks that fail by themselves
        self.load_errors = 0.0  # and of after_load hooks
        #: What such hooks raise: errors of the application's, or of calls they made with dynamoxy.
        self.raised: tuple[type[Exception], type[Exception]] = (HookError, LoadError)
        self.late: list[Callable[[], Awaitable[Any]]] = []
        #: Tokens of transactions that were cancelled when nobody waited for them any more. DynamoDB
        #: keeps them (docs/parity, round 7), and refuses another request with one: nothing tells its
        #: caller whether the first was applied (ADR 0056).
        self.unheard: set[str] = set()
        self.client = client
        client.use(self)
        for model in models:
            for hook in ("after_update", "after_save"):
                client.hook(hook, model)(self.hook)

    def hook(self, _instance: Any, _context: Any) -> None:
        if self.random.random() < self.rate / 4:
            raise asyncio.CancelledError
        if self.hook_errors and self.random.random() < self.hook_errors:
            raise self.raised[0]("the hook's own")

    def load(self, _instance: Any, _context: Any) -> None:
        if self.random.random() < self.load_errors:
            raise self.raised[1]("the hook's own")

    async def land(self) -> None:
        """The requests that are on their way arrive."""
        while self.late:
            with contextlib.suppress(dynamoxy.DynamoxyError):
                await self.late.pop(0)()

    def unheard_of(self, token: str | None) -> bool:
        """Whether a transaction with the caller's ``token``, as it is sent now, was cancelled unheard."""
        return token is not None and self.client._used_up.current(token) in self.unheard

    async def arrive(self, call: Any, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        try:
            return await self.send(call, request, call_next)
        except dynamoxy.TransactionCanceledError:
            self.unheard.add(request.params.get("client_request_token", ""))
            raise

    async def send(self, call: Any, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        try:
            return await call_next(request)
        finally:  # one that is sent again after a lost answer is refused, though it was applied
            if self.wrote is not None and request.operation in self.WRITES:
                await self.wrote(call)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        writes = request.operation in self.WRITES
        self.requests += 1
        fates = ["refused", "not sent", "applied", "late", "lost", "lost, applied"]
        fate = self.random.choice(fates) if self.random.random() < self.rate else ""
        if fate == "refused":
            error = dynamoxy.ThrottlingError("slow down")
            error.message = "slow down"
            raise error
        call = self.call
        if fate == "late" and writes:
            self.late.append(lambda: self.arrive(call, request, call_next))
            if self.random.random() < 0.5:
                raise dynamoxy.WriteOutcomeUnknownError("no answer")
            raise asyncio.CancelledError
        if not fate or "applied" in fate:
            if writes:
                await self.land()
            response = await self.send(call, request, call_next)
            if not fate:
                return response
        if "lost" in fate and writes:
            raise dynamoxy.WriteOutcomeUnknownError("no answer")
        raise asyncio.CancelledError


async def run_histories(
    client: dynamoxy.Client, _direct: dynamoxy.Client, *, seed: str, steps: int, rate: float = 0.25
) -> Round:
    """``steps`` steps of a :class:`SheetActor` on ``client``, in memory, whose calls :class:`Cuts` cuts."""
    result = Round(Violations(), Tally())
    actor = SheetActor("sheet", seed, client, result.violations, result.tally)
    actor.cuts = Cuts(client, seed, rate)
    actor.cut = 0.0
    await actor.run(steps, None)
    return result


async def run_journals(
    client: dynamoxy.Client, direct: dynamoxy.Client, *, seed: str, steps: int, rate: float = 0.25
) -> Round:
    """``steps`` steps of a :class:`JournalActor`, as :func:`run_histories`; ``direct`` reads the same store."""
    result = Round(Violations(), Tally())
    actor = JournalActor("journal", seed, client, result.violations, result.tally)
    actor.cut = 0.0
    actor.direct = direct
    actor.cuts = Cuts(client, seed, rate, wrote=actor.wrote)
    actor.cuts.hook_errors = 0.05
    if random.Random(f"{seed}/raised").random() < 0.5:
        actor.cuts.raised = (DynamoxyHookError, DynamoxyLoadError)
    if actor.random.random() < 0.5:  # without such hooks, items are decoded into the instance itself
        actor.cuts.load_errors = 0.05
        for model in SHEETS:
            client.hook("after_load", model)(actor.cuts.load)
    await actor.start()
    await actor.run(steps, None)
    return result


# ---- tasks that share instances ------------------------------------------------------------


@dataclasses.dataclass(eq=False)
class Holder:
    """An instance that tasks share, and what it must hold: what its answered writes and its reads told it."""

    number: int  # of its item
    instance: Any
    name: str = ""
    entries: set[str] = dataclasses.field(default_factory=set)
    marks: dict[str, int] = dataclasses.field(default_factory=dict)
    calls: list[Try] = dataclasses.field(default_factory=list)  # in flight
    #: Without a version, a write of the whole item and another call at once are two writers, and an answer may
    #: give the instance an older item (ADR 0046): what it was told counts again once it was read by itself.
    mixed: bool = False
    cut: set[str] = dataclasses.field(default_factory=set)  # updates of it whose outcome its task was not told
    missed: set[str] = dataclasses.field(default_factory=set)  # in flight as it was read: they may arrive after it

    def __str__(self) -> str:
        return f"{self.number} ({self.name})"


@dataclasses.dataclass(eq=False)
class Write:
    """What a task asks for, by one call or several (made again after a cut one)."""

    name: str  # what it appends to the log
    kind: str
    task: int
    holders: list[Holder]
    items: list[int]
    column: str = "log"
    token: str | None = None
    mark: int = 0  # what a save assigns to the task's own field
    rename: bool = False
    calls: int = 0
    #: Another task's call read its instance again or settled what was cut: without a token, the next call is
    #: another write, as nothing tells the task (ADR 0046).
    excused: bool = False
    applied: collections.Counter[int] = dataclasses.field(default_factory=collections.Counter)

    def __str__(self) -> str:
        on = ", ".join(map(str, self.holders or self.items))
        return f"{self.kind} {self.name} of task {self.task} on {on}"


@dataclasses.dataclass(eq=False)
class Try:
    """One call of a :class:`Write`: what its instances held as it was made, and whether it was applied."""

    write: Write
    entries: dict[int, set[str]]
    marks: dict[int, dict[str, int]]
    applied: bool = False
    cut: dict[int, set[str]] = dataclasses.field(default_factory=dict)  # as it was made, by item
    alone: bool = True  # with its instances: no other call of them overlapped


#: The call that a request is made for: also in the tasks that dynamoxy starts for it.
_TRY: contextvars.ContextVar[Try | None] = contextvars.ContextVar("try", default=None)


class SharedCuts(Cuts):
    """:class:`Cuts` for several tasks: requests wait before they are sent, and their answers after."""

    WRITES = Cuts.WRITES | {"BatchWriteItem"}

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.lock = asyncio.Lock()  # one write at a time, each followed by a look at the table
        self.arriving: set[asyncio.Future[Any]] = set()
        self.canceled: dict[str, str] = {}  # by token, on the emulator
        #: Whose connections break (in memory): the client sends a request again by itself, also one that was applied.
        self.breaks: random.Random | None = None

    async def deliver(self, call: Any, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        """Sends a write. DynamoDB keeps the token of a transaction that it canceled for that request; MiniStack not."""
        token, items = request.params.get("client_request_token"), repr(request.params.get("transact_items"))
        if self.client.backend == "memory" or token is None:
            return await super().send(call, request, call_next)
        if self.canceled.get(token, items) != items:
            raise dynamoxy.IdempotentParameterMismatchError("the token of another request, which was canceled")
        try:
            return await super().send(call, request, call_next)
        except dynamoxy.TransactionCanceledError:
            self.canceled[token] = items
            raise

    async def pause(self) -> None:
        for _ in range(self.random.choice([0, 0, 1, 2, 3, 5, 40])):
            await asyncio.sleep(0)

    async def send(self, call: Any, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation not in self.WRITES:
            response = await call_next(request)
            if self.client.backend != "memory" or self.breaks is not None:
                async with self.lock:  # what it read may not have been looked at yet
                    pass
            return response

        async def arrive() -> dynamoxy.Response:
            async with self.lock:
                if self.breaks is not None and self.breaks.random() < 0.3:
                    # An update that checks no version is applied again, with another one: nothing looks in between.
                    condition = str(request.params.get("condition_expression"))
                    checked = {
                        name
                        for key, name in (request.params.get("expression_attribute_names") or {}).items()
                        if key in condition
                    }
                    applied = self.breaks.random() < 0.5 and (
                        request.params.get("version") is None or "version" in checked
                    )
                    fault = testing.inject_fault(
                        self.client, operation=request.operation, lose_response=applied, refuse_connection=not applied
                    )
                    try:
                        return await self.deliver(call, request, call_next)
                    finally:
                        fault.cancel()  # the deadline may have passed before the request met it
                return await self.deliver(call, request, call_next)

        # A caller that is cancelled does not take its request back. Nor does one whose deadline passes, on the
        # emulator, where nothing would tell whether the request arrives after the look at the table.
        context = contextvars.copy_context() if self.client.backend == "memory" else contextvars.Context()
        arriving = asyncio.create_task(arrive(), context=context)
        self.arriving.add(arriving)
        arriving.add_done_callback(self.arrived)
        return await asyncio.shield(arriving)

    def arrived(self, arriving: asyncio.Future[Any]) -> None:
        self.arriving.discard(arriving)
        if not arriving.cancelled():
            arriving.exception()  # seen: its caller may be gone

    async def land(self) -> None:
        await super().land()
        while self.arriving:
            await asyncio.wait(self.arriving)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        self.call = _TRY.get()
        await self.pause()
        self.call = _TRY.get()  # Cuts takes it before it awaits
        response = await super().__call__(request, call_next)
        await self.pause()
        return response


class SharedRound:
    """Three tasks that write two items through instances they share, on calls that are cut (ADR 0046).

    After every write that is applied, the table is compared with what it was before, and after every call the
    instances with what they were told. What must hold, however the tasks take turns:

    * a write that was answered was applied, and one that was refused was not; with a token once at most, without
      one twice only when it was made again after another write of the item;
    * no write of a versioned item takes anything back. Without a version (and for ``put()`` and batches, which
      check none), a write of the whole item may replace what its instance was never told of, and nothing else;
    * a versioned instance holds an item as it was stored, with the version it had;
    * guard items match the unique values after every write;
    * at the end every instance can be read again and saved.
    """

    TASKS = 3
    UPDATES = (
        "update()",
        "update(token=)",
        "update() by key",
        "transaction of updates",
        "transaction(token=)",
        "rewrite()",
    )
    WHOLE = ("save()", "transaction().save()", "put()", "batch_put()", "batch_writer()")
    UNCHECKED = ("put()", "batch_put()", "batch_writer()")  # they check no version
    REFUSALS = (
        dynamoxy.ConditionalCheckFailedError,
        dynamoxy.ItemNotFoundError,
        dynamoxy.TransactionCanceledError,
        dynamoxy.ThrottlingError,
        dynamoxy.IdempotentParameterMismatchError,
        dynamoxy.TransportError,
    )

    def __init__(
        self,
        client: dynamoxy.Client,
        look: Callable[[type[Any]], Awaitable[list[dict[str, Any]]]],
        *,
        seed: str,
        rate: float,
        model: type[Board] | None = None,
    ) -> None:
        self.random = random.Random(f"{seed}/shared")
        self.client = client
        self.look = look
        self.model: Any = model or self.random.choice(BOARDS)
        self.repository: Any = client.model(self.model)
        self.versioned = self.repository.schema.version_field is not None
        self.named = bool(self.repository.schema.unique_fields)
        self.result = Round(Violations(), Tally())
        self.cuts = SharedCuts(client, seed, rate, wrote=self.wrote, models=(self.model,))
        self.rate = rate
        self.serial = 0
        self.prefix = uuid.uuid4().hex[:12]  # MiniStack keeps the items and tokens of an earlier run of the seed
        self.trail: collections.deque[str] = collections.deque(maxlen=60)
        self.stored: list[dict[str, Any] | None] = [None, None]
        self.history: list[list[dict[str, Any] | None]] = [[None], [None]]
        self.versions: dict[str, dict[str, Any]] = {}
        self.last: list[Write | None] = [None, None]
        self.holders: list[Holder] = []
        self.repeated: set[str] = set()  # updates that nothing could tell were made before
        self.working: set[Write] = set()  # what tasks are asking for, between its calls too
        self.unsettled: list[Write] = []  # with a token, cut and given up

    # ---- the table ----

    def problem(self, text: str) -> None:
        trail = "\n      ".join(self.trail)
        self.result.violations.add(f"{self.model.__name__}: {text}\n      {trail}")

    def key(self, number: int) -> str:
        return f"{SECRET}-{self.prefix}-{number}"

    @staticmethod
    def entries(item: dict[str, Any] | None) -> list[str]:
        return [entry for name in ("log", "log0", "log1", "log2") for entry in (item or {}).get(name, ())]

    async def wrote(self, call: Try) -> None:
        """A request of ``call`` was applied: what changed?"""
        write, whole = call.write, call.write.kind in self.WHOLE
        table = {item["pk"]: item for item in await self.look(self.model)}
        for number in range(2):
            before, now = self.stored[number], table.get(self.key(number))
            if now == before:
                continue
            self.trail.append(f"  {write} (call {write.calls}) left item {number} as {self.shown(now)}")
            call.applied = True
            write.applied[number] += 1
            self.stored[number] = now
            self.history[number].append(now)
            if now is not None and self.versioned:
                self.versions[now["version"]] = now
            if write.applied[number] > 1 and write.kind in self.UPDATES:
                # Without a token, only the item tells an instance that its update was made before.
                if write.token is None and (self.last[number] is not write or not write.holders or write.excused):
                    self.repeated.add(write.name)
                else:
                    self.problem(f"{write} was applied {write.applied[number]} times")
            last, self.last[number] = self.last[number], write
            if number not in write.items:
                self.problem(f"{write} changed item {number}")
            if now is not None and before is None and write.kind not in ("create()", *self.WHOLE):
                self.problem(f"{write} created item {number}")
            if now is None:  # what its instances were told was of this item, and not of the next one with its key
                for holder in self.holders:
                    if holder.number == number:
                        holder.entries, holder.marks = set(), {}
                        for one in holder.calls:
                            one.entries[number], one.marks[number] = set(), {}
            if now is None or before is None:
                if now is None and "delete" not in write.kind:
                    self.problem(f"{write} deleted item {number}")
            else:
                self.compare(call, number, last, whole=whole)
        if self.named:
            guards = sorted(key for key in table if key.startswith("_unique#") and self.prefix in key)
            wanted = sorted(
                f"_unique#{self.model.__name__}#name#{one['name']}" for one in self.stored if one is not None
            )
            if guards != wanted:
                self.problem(f"{write} left the guards {guards}, not {wanted}")

    @staticmethod
    def shown(item: dict[str, Any] | None) -> str:
        if item is None:
            return "none"
        return " ".join(f"{name}={item[name]}" for name in sorted(item) if name not in ("pk", "label", "updated_at"))

    def compare(self, call: Try, number: int, last: Write | None, *, whole: bool) -> None:
        """Nothing that ``call`` may not take back is gone from the item that ``last`` left."""
        before, now = self.history[number][-2:]
        assert before is not None
        assert now is not None
        write, held = call.write, self.entries(now)
        lost = set(self.entries(before)) - set(held)
        back = {name for name in ("mark0", "mark1", "mark2") if now[name] < before[name]}
        if whole and (not self.versioned or write.kind in self.UNCHECKED):
            # An instance settles its own updates that were cut, rather than take back the last one.
            own = (
                {last.name} & call.cut.get(number, set())
                if last is not None and call.alone and "batch" not in write.kind
                else set()
            )
            lost &= call.entries.get(number, set()) | own & call.cut.get(number, set())
            lost = {
                name
                for name in lost
                if not self.was_dropped(number, lambda item, name=name: name in self.entries(item))
            }
            told = {name: call.marks.get(number, {}).get(name, 0) for name in back}
            back = {
                name
                for name in back
                if now[name] < told[name]
                and not self.was_dropped(number, lambda item, name=name: item[name] >= told[name])
            }
        if lost or back:
            self.problem(f"{write} took back {sorted(lost)} {sorted(back)} of item {number}")
        if len(set(held)) != len(held):
            again = {entry for entry in held if held.count(entry) > 1} - self.repeated
            if again:
                self.problem(f"item {number} holds {again} twice after {write}")

    def was_dropped(self, number: int, holds: Callable[[dict[str, Any]], bool]) -> bool:
        """Whether another write had dropped, before the last one, what an instance was told that the item ``holds``.

        A put of another copy may have replaced it, and a copy that wrote it again since brought it back: a put that
        goes on from the item in between takes nothing back that its own instance had stored.
        """
        held = False
        for item in self.history[number][:-1]:
            if item is not None and holds(item):
                held = True
            elif held and item is not None:
                return True
        return False

    # ---- the calls ----

    def next(self, task: int, kind: str) -> Write:
        self.serial += 1
        holder = self.random.choice(self.holders)
        holders = [holder]
        if kind.startswith("transaction") or kind == "delete_many()":
            other = [one for one in self.holders if one.number != holder.number]
            if other and self.random.random() < 0.6:
                holders.append(self.random.choice(other))
        write = Write(f"e{self.serial}", kind, task, holders, [one.number for one in holders])
        write.column = self.random.choice(["log", f"log{task}", f"log{task}"])
        write.mark = self.serial
        write.rename = self.named and self.random.random() < 0.3
        if "token" in kind or (kind.startswith("update") and self.random.random() < 0.3):
            write.token = uuid.uuid4().hex
        if kind in ("rewrite()", "update() by key"):
            write.holders = []
        if kind == "rewrite()":
            write.items = [0, 1]
        return write

    async def make(self, write: Write) -> Any:
        model, repository, name = self.model, self.repository, write.name
        items = [holder.instance for holder in write.holders]
        actions = [getattr(model, write.column).append([name])]
        if write.rename:
            actions.append(model.name.set(f"{self.prefix} {name}"))
        mark = f"mark{write.task}"
        if write.kind in self.WHOLE:
            for item in items:  # before anything is awaited: another task may read the instance again
                setattr(item, mark, write.mark)
                if write.rename and write.kind not in ("batch_put()", "batch_writer()") and len(items) == 1:
                    item.name = f"{self.prefix} {name}"
        match write.kind:
            case "update()" | "update(token=)":
                return await repository.update(items[0], *actions, token=write.token)
            case "update() by key":
                key = model.pk.eq(self.key(write.items[0]))
                return await repository.update(key, *actions, token=write.token)
            case "save()":
                return await repository.save(items[0])
            case "put()":
                return await repository.put(items[0])
            case "batch_put()":
                return await repository.batch_put([items[0]])
            case "batch_writer()":
                async with self.client.batch_writer() as writer:
                    await writer.put(items[0])
                    await self.cuts.pause()
                return None
            case "patch()":
                return await repository.patch(items[0], {mark: write.mark}, fields={mark})
            case "delete()":
                return await repository.delete(items[0])
            case "delete_many()":
                return await repository.delete_many(items)
            case "refresh()":
                return await repository.refresh(items[0])
            case "create()":
                return await repository.create(items[0])
            case "rewrite()":

                def transform(board: Any) -> Any:
                    column = getattr(board, write.column)
                    if name in column:
                        return None
                    column.append(name)
                    return board

                return await repository.rewrite(transform, segments=2, consistent=True)
        transaction = self.client.transaction(token=write.token)
        for item in items:
            if write.kind == "transaction().save()":
                transaction.save(item)
            else:
                transaction.update(item, *(actions if item is items[0] else actions[:1]))
        return await transaction.commit()

    async def call(self, write: Write) -> Any:
        """Makes ``write``, perhaps cut from outside, and checks its answer."""
        write.calls += 1
        call = Try(write, {}, {})
        starts = [len(self.history[number]) - 1 for number in range(2)]

        async def run() -> Any:
            _TRY.set(call)
            for holder in write.holders:
                self.enter(holder, call)
            with dynamoxy.deadline(limit) if limit is not None else contextlib.nullcontext():
                return await self.make(write)

        chance = self.random.random()
        limit = self.random.choice([0.0, 0.0003, 0.001]) if chance < self.rate / 4 else None
        self.trail.append(f"{write} (call {write.calls}){'' if limit is None else f' within {limit} s'}")
        running = asyncio.ensure_future(run())
        if self.rate / 4 <= chance < self.rate:
            for _ in range(self.random.randrange(60)):
                await asyncio.sleep(0)
            running.cancel()
        await asyncio.wait([running])
        for holder in write.holders:
            if call in holder.calls:  # not cancelled before it began
                holder.calls.remove(call)
        outcome = self.outcome(call, running)
        self.trail.append(f"{write} (call {write.calls}): {type(outcome).__name__} {outcome!r:.150}")
        if not isinstance(outcome, Refused | Unknown):
            self.answered(call, starts)
        elif isinstance(outcome, Unknown) and write.kind in self.UPDATES:
            for holder in write.holders:
                if write.name not in holder.missed:
                    holder.cut.add(write.name)
        for holder in self.holders:
            state = self.repository.schema.state(holder.instance)
            if state.stored == self.stored[holder.number] and not state.behind:
                self.learn(holder)
            self.coherent(holder, write)
        return outcome

    def enter(self, holder: Holder, call: Try) -> None:
        """``call`` starts, beside those of ``holder`` that other tasks are waiting for."""
        loose = (*self.WHOLE, "refresh()", "delete()", "delete_many()")
        for other in holder.calls:
            other.alone = call.alone = False
            if not self.versioned and (call.write.kind in loose or other.write.kind in loose):
                holder.mixed = True
        if all(other.write is not call.write for other in holder.calls):
            holder.missed.discard(call.write.name)
        holder.calls.append(call)
        call.cut[holder.number] = set(holder.cut)
        if holder.mixed:
            holder.entries, holder.marks = set(), {}
        told = holder.entries & set(self.held(holder)) if self.versioned else set(holder.entries)
        call.entries[holder.number], call.marks[holder.number] = told, dict(holder.marks)
        if self.versioned:  # it may hold an older item, which only its version tells
            marks = call.marks[holder.number]
            call.marks[holder.number] = {
                name: min(mark, getattr(holder.instance, name)) for name, mark in marks.items()
            }
        for write in self.working:
            if holder in write.holders and write is not call.write:
                write.excused |= call.write.kind != "transaction(token=)"
                call.write.excused |= write.kind != "transaction(token=)"

    def outcome(self, call: Try, running: asyncio.Future[Any]) -> Any:
        tally = self.result.tally
        if running.cancelled():
            tally.cancelled += 1
            return Unknown(asyncio.CancelledError())
        error = running.exception()
        if error is None:
            tally.done += 1
            return running.result()
        if SECRET in str(error):
            self.problem(f"{call.write}: the error quotes an item: {error!r}")
        partly = isinstance(error, dynamoxy.UnprocessedItemsError | dynamoxy.ItemsNotDeletedError)
        if isinstance(error, dynamoxy.WriteOutcomeUnknownError) or partly:
            tally.unknown += 1
            return Unknown(error)
        tally.refused += 1
        if isinstance(error, dynamoxy.UniqueConstraintError) or not isinstance(error, self.REFUSALS):
            trace = "".join(traceback.format_exception(error)[-4:])
            self.problem(f"{call.write} raised {type(error).__name__}: {error}\n{trace}")
        elif call.applied and not self.partial(call, error):
            self.problem(f"{call.write} was applied, and refused with {error!r}")
        assert isinstance(error, Exception)
        return Refused(error)

    def partial(self, call: Try, error: BaseException) -> bool:
        """Whether ``error`` says so by itself: a rewrite() that ends early, an item that was deleted since."""
        if call.write.kind == "rewrite()":
            return True
        gone = any(self.last_deleted(number, call.write) for number in call.write.items)
        return isinstance(error, dynamoxy.ItemNotFoundError) and gone

    def last_deleted(self, number: int, write: Write) -> bool:
        """Whether item ``number`` was deleted after ``write`` was applied to it."""
        history = self.history[number]
        applied = [at for at, item in enumerate(history) if write.name in self.entries(item)]
        return bool(applied) and None in history[applied[0] :]

    def answered(self, call: Try, starts: list[int]) -> None:
        write = call.write
        if write.kind == "refresh()":
            (holder,) = write.holders
            state = self.repository.schema.state(holder.instance)
            since = self.history[holder.number][starts[holder.number] :]
            if call.alone and not state.behind and state.stored is not None and state.stored not in since:
                self.problem(f"{write} left {self.shown(state.stored)}, which was not stored since it began")
            if call.alone:
                holder.mixed = False
            holder.cut.clear()  # it holds what they left, and knows nothing of one that arrives from now on
            holder.missed = {other.write.name for other in holder.calls}
            holder.entries = set(self.entries(state.stored)) & set(self.held(holder))
            holder.marks = {name: getattr(holder.instance, name) for name in ("mark0", "mark1", "mark2")}
            return
        if write.kind in ("delete()", "delete_many()"):
            for holder in write.holders:
                if (
                    None not in self.history[holder.number][starts[holder.number] :]
                    and not write.applied[holder.number]
                ):
                    self.problem(f"{write} was answered, and item {holder.number} is still there")
                holder.entries, holder.marks = set(), {}
            return
        if write.kind in self.UPDATES:
            for number in write.items:
                # A rewrite() may read the table while an item of it is deleted and created again.
                missed = write.kind == "rewrite()" and None in self.history[number][starts[number] :]
                if not write.applied[number] and not missed:
                    self.problem(f"{write} was answered, and did not change item {number}")
        for holder in write.holders:
            holder.cut.discard(write.name)  # its task was told
            if holder.mixed:
                continue
            state = self.repository.schema.state(holder.instance)
            # With a version, another item that was stored, also when an answer came after that of a later write.
            whole = call.alone or self.versioned or state.stored in self.history[holder.number][starts[holder.number] :]
            if whole and write.kind not in self.WHOLE and not state.behind:
                self.learn(holder)
            if write.kind in self.UPDATES:
                if write.name in self.held(holder):
                    holder.entries.add(write.name)
                elif call.alone and not state.behind and self.kept(call, holder.number):
                    self.problem(f"{write} was answered, and its instance does not hold it")
            else:
                mark = f"mark{write.task}"
                stored = any(one is not None and one[mark] == write.mark for one in self.history[holder.number])
                if not stored and write.kind not in ("batch_put()", "batch_writer()", "create()"):
                    self.problem(f"{write} was answered, and {mark}={write.mark} was never stored")
                if stored and getattr(holder.instance, mark) >= write.mark:
                    holder.marks[mark] = write.mark

    def learn(self, holder: Holder) -> None:
        """An instance became the item by an answer: what others had taken from it by then is no loss."""
        holder.entries &= set(self.held(holder))
        holder.marks = {name: min(mark, getattr(holder.instance, name)) for name, mark in holder.marks.items()}

    def kept(self, call: Try, number: int) -> bool:
        """Whether no one took back what ``call`` wrote since it was applied: any read of the item holds it."""
        held = [call.write.name in self.entries(item) for item in self.history[number]]
        return any(held) and all(held[held.index(True) :])

    def held(self, holder: Holder) -> list[str]:
        board = holder.instance
        return [*board.log, *board.log0, *board.log1, *board.log2]

    def coherent(self, holder: Holder, write: Write) -> None:
        """A versioned instance holds an item as it was stored, by its version; no task assigns the logs."""
        state = self.repository.schema.state(holder.instance)
        if state is None or state.stored is None or state.behind or not self.versioned:
            return
        stored = self.versions.get(state.stored["version"])
        if stored is None or stored != state.stored:
            self.problem(f"after {write} an instance has {self.shown(state.stored)}, not {self.shown(stored)}")
        elif holder.instance.version != stored["version"] or self.held(holder) != self.entries(stored):
            what = f"{self.held(holder)} with the version {holder.instance.version}"
            self.problem(f"after {write} an instance holds {what}, not {self.shown(stored)}")

    # ---- the tasks ----

    async def task(self, task: int, steps: int) -> None:
        kinds = ["update()"] * 4 + ["update(token=)"] * 5 + ["save()"] * 5 + ["patch()"] * 3 + ["refresh()"] * 3
        kinds += ["transaction of updates", "transaction(token=)", "transaction().save()", "update() by key"] * 2
        kinds += ["put()", "rewrite()", "delete()", "delete_many()"]
        kinds += ["batch_put()", "batch_writer()"] * (not self.named)  # which write no guard items
        for _ in range(steps):
            if self.result.violations:
                return
            if self.unsettled and self.random.random() < 0.15:  # another task's request, by its token
                write = self.random.choice(self.unsettled)
                await self.call(write)
                continue
            write = self.next(task, self.random.choice(kinds))
            if write.token is not None and self.random.random() < 0.2:  # the same request twice at once
                await asyncio.gather(self.call(write), self.call(write))
                continue
            await self.until_told(write)

    async def until_told(self, write: Write) -> None:
        """Calls until an answer, or gives up, as applications do."""
        self.working.add(write)
        try:
            await self.ask(write)
        finally:
            self.working.discard(write)

    async def ask(self, write: Write) -> None:
        for _ in range(self.random.choice([1, 2, 4])):
            outcome = await self.call(write)
            if not isinstance(outcome, Refused | Unknown):
                if "delete" in write.kind:
                    await self.create(write)
                return
            error = outcome.error
            if isinstance(outcome, Refused) and not isinstance(
                error, dynamoxy.ThrottlingError | dynamoxy.TransportError
            ):
                for holder in write.holders:
                    if self.stored[holder.number] is not None:
                        await self.call(Write(write.name, "refresh()", write.task, [holder], [holder.number]))
                if write.token is None:
                    return
        if write.token is not None:
            self.unsettled = [*self.unsettled[-3:], write]
        if any(self.stored[number] is None for number in write.items):
            await self.create(write)

    async def create(self, write: Write) -> None:
        """Items that were deleted, again: by new instances, while others still hold the ones that were deleted."""
        for number in write.items:
            if self.stored[number] is None:
                self.serial += 1
                await self.add(number, write.task)

    async def add(self, number: int, task: int) -> None:
        values = {"name": f"{self.prefix} new {self.serial} {number}"} if self.named else {}
        holder = Holder(number, self.model(pk=self.key(number), **values), f"h{self.serial}")
        name = f"c{self.serial}"
        outcome = await self.call(Write(name, "create()", task, [holder], [number]))
        if not isinstance(outcome, Refused):
            others = [one for one in self.holders if one.number == number][-2:]
            self.holders = [one for one in self.holders if one.number != number] + [*others, holder]

    async def run(self, steps: int) -> Round:
        self.main = asyncio.current_task()
        rate, self.rate, self.cuts.rate = self.rate, 0.0, 0.0
        for number in range(2):
            self.serial += 1
            await self.add(number, 0)
            if self.random.random() < 0.5:  # another instance of the item
                board = await self.repository.get_or_raise(self.model.pk.eq(self.key(number)), consistent=True)
                self.holders.append(Holder(number, board, f"g{self.serial}"))
        self.rate = self.cuts.rate = rate
        await asyncio.gather(*(self.task(number, steps) for number in range(self.TASKS)))
        self.rate = self.cuts.rate = 0.0
        await self.cuts.land()
        if not self.result.violations:
            await self.end()
        return self.result

    async def end(self) -> None:
        for write in self.unsettled:
            await self.call(write)
        for number in range(2):
            if self.stored[number] is None:
                self.serial += 1
                await self.add(number, 0)
        for holder in self.holders:
            for kind in ("refresh()", "save()"):
                self.serial += 1
                write = Write(f"e{self.serial}", kind, 0, [holder], [holder.number], mark=self.serial)
                outcome = await self.call(write)
                if isinstance(outcome, Refused | Unknown):
                    self.problem(f"at the end, {write} raised {outcome.error!r}")
        if self.named:
            report = await self.repository.verify_unique()
            if not report.ok:
                self.problem(f"guards do not match their items: {report}")
        left = {task for task in asyncio.all_tasks() if not task.get_name().startswith("dynamoxy-event")}
        if left := left - {asyncio.current_task(), self.main}:
            self.problem(f"tasks are left: {left}")


async def run_shared(
    client: dynamoxy.Client,
    direct: dynamoxy.Client,
    *,
    seed: str,
    steps: int,
    rate: float = 0.25,
    model: type[Board] | None = None,
    breaks: bool = False,
) -> Round:
    """A :class:`SharedRound` of ``steps`` steps for each task; ``direct`` reads the same store.

    ``breaks``: connections break too, and the in-memory ``client`` sends the requests again within a call.
    """

    async def look(model: type[Any]) -> list[dict[str, Any]]:
        if client.backend == "memory":
            return testing.items(client, model)
        return await direct.model(model).table.scan(consistent=True).all()

    shared = SharedRound(client, look, seed=seed, rate=rate, model=model)
    if breaks:
        shared.cuts.breaks = random.Random(f"{seed}/breaks")
    return await shared.run(steps)


# ---- a round --------------------------------------------------------------------------------


type ClientFactory = Callable[[], dynamoxy.Client]


async def prepare(direct: dynamoxy.Client) -> None:
    """Creates the tables and the items every round starts with."""
    await direct.create_tables(*MODELS)
    await direct.model(Stone).batch_put([Stone(pk=pk, sk=sk, text=text_of(sk)) for pk, sk in STONES])
    names = [f"{SECRET}-{kind}-{number}" for kind in ("token", "moved") for number in range(CounterActor.COUNTERS)]
    await direct.model(Counter).batch_put([Counter(pk=name) for name in names])
    await direct.model(Note).batch_put([Note(pk=f"{SECRET}-note-{number}") for number in range(NoteActor.NOTES)])


@dataclasses.dataclass
class Round:
    """What a round did."""

    violations: Violations
    tally: Tally


def watch(client: dynamoxy.Client, violations: Violations) -> None:
    """Every event of ``client`` must leave items out."""

    def check(event: dynamoxy.Event) -> None:
        if SECRET in event.message or SECRET in str(event.fields):
            violations.add(f"the event {event.kind} quotes an item: {event.message} {event.fields}")

    client.on("*", check)


def _actors(
    clients: list[dynamoxy.Client],
    thread: int,
    groups: int,
    seed: str,
    shared: Shared,
    result: Round,
    landing: float,
) -> list[Actor]:
    actors: list[Actor] = []
    for number in range(groups):
        client = clients[number % len(clients)]
        rest = (seed, client, result.violations, result.tally)
        name = f"t{thread}-{number}"
        actors += [DocActor(f"doc-{name}", *rest), MemberActor(f"member-{name}", *rest)]
        actors += [CounterActor(f"counter-{name}", *rest, shared=shared), ReaderActor(f"reader-{name}", *rest)]
        actors += [SheetActor(f"sheet-{name}", *rest, wait=lambda: asyncio.sleep(landing))]
        actors += [NoteActor(f"note-{name}", *rest, shared=shared, rewrites=thread == number == 0)]
    return actors


def run_round(
    proxy: HostileProxy | HostileTunnel,
    direct: ClientFactory,
    clients: list[dynamoxy.Client],
    *,
    seed: str,
    threads: int = 2,
    groups: int = 2,
    operations: int = 12,
    seconds: float | None = None,
    during: Callable[[], None] | None = None,
    landing: float = 0.05,
    pace: Callable[[], Awaitable[bool]] | None = None,
) -> Round:
    """Runs the workload through ``proxy`` and checks the tables, read with ``direct()``.

    Every thread runs an event loop with ``groups`` actors of each kind on the shared ``clients``,
    for ``operations`` steps each, or for ``seconds``. ``during`` runs in the calling thread
    meanwhile (outages). ``landing`` is how long a request whose client is gone may still be on its
    way, in seconds. ``pace`` is awaited before each step, and ends its actor when it returns False.
    The tables must be new ones (:func:`prepare`).
    """
    result = Round(Violations(), Tally())
    shared = Shared()
    everyone: list[Actor] = []

    def thread(index: int) -> None:
        async def main() -> None:
            actors = _actors(clients, index, groups, seed, shared, result, landing)
            everyone.extend(actors)
            until = None if seconds is None else time.monotonic() + seconds
            async with asyncio.TaskGroup() as group:
                for actor in actors:
                    group.create_task(actor.run(operations, until, pace))
            await asyncio.sleep(0.05)
            for task in asyncio.all_tasks() - {asyncio.current_task()}:
                result.violations.add(f"thread {index} left the task {task!r}")

        try:
            asyncio.run(main(), loop_factory=loops[index % len(loops)])
        except BaseException as error:  # reported with the round's violations
            result.violations.add(f"thread {index}: {''.join(traceback.format_exception(error))}")

    loops: list[Callable[[], asyncio.AbstractEventLoop]] = [asyncio.new_event_loop]
    with contextlib.suppress(ImportError):  # not on Windows
        import uvloop

        loops.append(uvloop.new_event_loop)
    started = [threading.Thread(target=thread, args=(index,)) for index in range(threads)]
    for worker in started:
        worker.start()
    if during is not None:
        during()
    for worker in started:
        worker.join()
    proxy.settle()

    async def check() -> None:
        async with direct() as client:
            for actor in everyone:
                await actor.check(client)
            counts = {counter.pk: counter.count for counter in await client.model(Counter).scan().consistent().all()}
            counts |= {note.pk: note.hits for note in await client.model(Note).scan().consistent().all()}
            for key, high in shared.high.items():
                low = shared.low.get(key, 0)
                if not low <= counts.get(key, 0) <= high:
                    result.violations.add(f"{key} counts {counts.get(key, 0)}, not {low} to {high}")
            for model in (Member, *NAMED):
                report = await client.model(model).verify_unique()
                if not report.ok:
                    result.violations.add(f"guards of {model.__name__} do not match their items: {report}")

    asyncio.run(check())
    return result


async def drop(direct: dynamoxy.Client) -> None:
    for model in MODELS:
        await direct.model(model).table.delete_table(missing_ok=True)
