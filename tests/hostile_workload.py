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
import dataclasses
import random
import threading
import time
import traceback
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, version
from tests.hostile import HostileProxy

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


MODELS = (Doc, Member, Counter, Transfer, Note, Stone)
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

    async def run(self, operations: int, until: float | None) -> None:
        """``operations`` steps, or steps until ``until`` (``time.monotonic()``)."""
        done = 0
        while done < operations if until is None else time.monotonic() < until:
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

        async def write() -> None:
            async with self.client.batch_writer() as writer:
                for doc in docs:
                    await writer.put(doc)

        outcome = await self.call("batch_writer()", write, write=True)
        self.told_batch("batch_writer()", {doc.sk: doc.value for doc in docs}, outcome)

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
    the instance settles (ADR 0044, 0046) unless more than its last four are pending.
    """

    PENDING = 4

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
        """A write that turns each value the item may hold (and the instance's) into ``wanted(value)``."""
        life = self.life
        before = {*life.may, (member.email, member.name)}
        conflicts = (dynamoxy.VersionConflictError,) if life.unsettled > self.PENDING else ()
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
        stored = wanted((member.email, member.name))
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
    clients: list[dynamoxy.Client], thread: int, groups: int, seed: str, shared: Shared, result: Round
) -> list[Actor]:
    actors: list[Actor] = []
    for number in range(groups):
        client = clients[number % len(clients)]
        rest = (seed, client, result.violations, result.tally)
        name = f"t{thread}-{number}"
        actors += [DocActor(f"doc-{name}", *rest), MemberActor(f"member-{name}", *rest)]
        actors += [CounterActor(f"counter-{name}", *rest, shared=shared), ReaderActor(f"reader-{name}", *rest)]
        actors += [NoteActor(f"note-{name}", *rest, shared=shared, rewrites=thread == number == 0)]
    return actors


def run_round(
    proxy: HostileProxy,
    direct: ClientFactory,
    clients: list[dynamoxy.Client],
    *,
    seed: str,
    threads: int = 2,
    groups: int = 2,
    operations: int = 12,
    seconds: float | None = None,
    during: Callable[[], None] | None = None,
) -> Round:
    """Runs the workload through ``proxy`` and checks the tables, read with ``direct()``.

    Every thread runs an event loop with ``groups`` actors of each kind on the shared ``clients``,
    for ``operations`` steps each, or for ``seconds``. ``during`` runs in the calling thread
    meanwhile (outages). The tables must be new ones (:func:`prepare`).
    """
    result = Round(Violations(), Tally())
    shared = Shared()
    everyone: list[Actor] = []

    def thread(index: int) -> None:
        async def main() -> None:
            actors = _actors(clients, index, groups, seed, shared, result)
            everyone.extend(actors)
            until = None if seconds is None else time.monotonic() + seconds
            async with asyncio.TaskGroup() as group:
                for actor in actors:
                    group.create_task(actor.run(operations, until))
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
            report = await client.model(Member).verify_unique()
            if not report.ok:
                result.violations.add(f"guards do not match their items: {report}")

    asyncio.run(check())
    return result


async def drop(direct: dynamoxy.Client) -> None:
    for model in MODELS:
        await direct.model(model).table.delete_table(missing_ok=True)
