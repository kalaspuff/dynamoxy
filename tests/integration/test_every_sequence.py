"""Every sequence of calls and assignments on one instance, compared with a plain model of the item.

Each call is answered, cut after it was applied, or cut before it was sent, and may be made again then; a ``save()``
ends each sequence.
A write may be refused, which loses nothing; what is stored must be what the calls and assignments make.
The sequences of two are all tried, and with ``HYPOTHESIS_PROFILE=long`` those of three (60,000 for each case, about a
minute); of a few steps that follow cut calls, those of four and five. Longer ones are drawn, by a fixed seed
(``tests/draws.py``), and by others in the Fuzz workflow every week.
Seeded rounds with tasks at once are in ``test_hostile_network.py``.
"""

from __future__ import annotations

import asyncio
import collections
import copy
import functools
import itertools
import os
import uuid
from typing import TYPE_CHECKING, Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Model, PartitionKey, PydanticModel, field, partition_key, testing
from tests.draws import drawn, replay

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

LENGTH = 3 if os.environ.get("HYPOTHESIS_PROFILE") == "long" else 2
#: How many longer sequences are drawn for each case.
DRAWN = int(os.environ.get("DYNAMOXY_SEQUENCES", "500" if LENGTH == 2 else "20000"))
WRITES = {"PutItem", "UpdateItem", "TransactWriteItems"}
FIELDS = ("clicks", "views", "note", "tags")

type Item = dict[str, Any]


class Sheet(Model, table="sheets"):
    sheet_id: Attr[str] = partition_key()
    clicks: Attr[int] = field(default=0)
    views: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    tags: Attr[list[int]] = field(default_factory=list)


class VersionedSheet(Model, table="versioned-sheets"):
    sheet_id: Attr[str] = partition_key()
    clicks: Attr[int] = field(default=0)
    views: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    tags: Attr[list[int]] = field(default_factory=list)
    version: Attr[str] = dynamoxy.version()


class EarlierSheet(VersionedSheet, table="earlier-sheets"):
    """Its item was stored before the model had a version (#559)."""


class RuledSheet(Sheet, table="ruled-sheets"):
    """Its patches read, change and save the whole item (ADR 0057)."""

    @dynamoxy.validator
    def check(self) -> None:
        assert self.clicks >= 0


class NamedSheet(Model, table="named-sheets"):
    """Its puts are transactions, with the guard of its unique value."""

    sheet_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    clicks: Attr[int] = field(default=0)
    views: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    tags: Attr[list[int]] = field(default_factory=list)


def tidy(note: str) -> str:
    return note.strip().casefold()


class TidySheet(PydanticModel, table="tidy-sheets"):
    """Its validators make other values of those that it is given, which an instance and an item may both hold.

    Pydantic runs them for a constructor, a read and an action, and not for an assignment.
    """

    model_config = pydantic.ConfigDict(str_strip_whitespace=True)

    sheet_id: Annotated[str, PartitionKey()]
    clicks: int = 0
    views: int = 0
    note: str = ""
    tags: list[int] = pydantic.Field(default_factory=list)

    @pydantic.field_validator("note", mode="before")
    @classmethod
    def fold(cls, note: Any) -> Any:
        return note.casefold() if isinstance(note, str) else note

    @pydantic.field_validator("tags")
    @classmethod
    def order(cls, tags: list[int]) -> list[int]:
        return sorted(tags, reverse=True)


class HookedSheet(Sheet, table="hooked-sheets"):
    """Hooks seal its note before each put, and open it once it is read or stored; its patches save the whole item."""

    @dynamoxy.before_save
    def seal(self) -> None:
        self.note = f"sealed:{opened(self.note)}"

    @dynamoxy.after_save
    @dynamoxy.after_load
    def open(self) -> None:
        self.note = opened(self.note)


def opened(note: str) -> str:
    return tidy(note.strip().removeprefix("sealed:"))


def meant(model: Any, item: Item) -> Item:
    """What ``model`` makes of the values of ``item``."""
    if model is TidySheet:
        return item | {"note": tidy(item["note"]), "tags": sorted(item["tags"])}
    return item | {"note": opened(item["note"])} if model is HookedSheet else item


#: What an update of each kind changes, and whether it replaces the value that was there.
UPDATES = {
    "set": ("clicks", True),
    "patch": ("clicks", True),
    "patch note": ("note", True),
    "add": ("clicks", False),
    "append": ("tags", False),
    "add views": ("views", False),
    "with token": ("views", False),
    "in transaction": ("views", False),
}
#: "set back": to the value that the instance began with, which is a change if it held another one since.
ASSIGNMENTS = ("assign", "assign note", "change in place", "set back", "set back in place")
#: With "+" the call is answered, with "!" it is cut once it was applied, with "-" before it is sent.
#: "again": the last call, if it was cut, is made once more, and answered.
STEPS = [*ASSIGNMENTS, "again", *(f"{kind}{end}" for kind in (*UPDATES, "save", "put", "refresh") for end in "+!-")]
#: With "~" the answer is lost, one read tells that the update was applied, and the next one, for its item, is cut. A
#: call that needs no more reads is answered.
STEPS += ["with token~", "in transaction~"]
#: The first update that was cut, made once more with its value and answered: another one, if a later write is stored.
STEPS += ["first again"]

#: Those of cut calls in a row, for longer sequences.
CUTS = ("assign", "set back", "again", "save!", "set!", "add!", "add views!")
#: Puts of which some arrive and some do not, around a value that is assigned and set back.
PUTS = ("assign", "set back", "put!", "put-", "set!")
#: With "*" the write is applied and the instance holds its item, and then the ``after_*`` hook is cut.
HOOKS = (*ASSIGNMENTS, "again", "save+", "put+", "add+")
HOOKS += tuple(f"{kind}*" for kind in ("set", "patch", "add", "append", "with token", "in transaction", "save", "put"))
#: Longer ones that lost a value once, or that the model of the item had wrong.
LOST = """\
set!, put!, assign, put-, set back
set!, change in place, put!, assign, put-, put-, set back
set!, save!, assign, put-, change in place, set back, set back in place, put!
change in place, set!, with token~, save!, assign, put-, set back
save!, set!, save!, assign, in transaction~, put-, set back, put-
append-, change in place, put-, in transaction~, set+
set-, assign, put-, in transaction~, patch note+"""


class Cut:
    """Cuts the call that runs, as ``end`` says."""

    def __init__(self) -> None:
        self.end = "+"
        self.on = WRITES
        self.reads = -1  # the reads since the write that may pass: it goes below before a write

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        cuts = request.operation in self.on
        if self.end == "~":
            if cuts:
                await call_next(request)  # one that is refused is answered
                self.reads = 1
                raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
            self.reads -= 1
            if self.reads == -1:
                raise asyncio.CancelledError
        if cuts and self.end == "-":
            raise asyncio.CancelledError
        response = await call_next(request)
        if cuts and self.end == "!":
            raise asyncio.CancelledError
        return response

    def hook(self, _instance: Any, _context: Any) -> None:
        if self.end == "*":
            raise asyncio.CancelledError


class Sequence:
    """One item, the instance of it that the calls are made with, and what the item must be."""

    def __init__(self, client: dynamoxy.Client, other: dynamoxy.Client, cut: Cut, model: Any) -> None:
        self.client, self.cut, self.model = client, cut, model
        self.sheets: Any = client.model(model)
        self.reader: Any = other.model(model)
        self.sheet_id = uuid.uuid4().hex
        self.sheet: Any = None
        self.item: Item = {}
        self.assigned: Item = {}  # and not stored
        self.first: Item = {}  # what the instance began with
        self.called: Item = {}  # what it held when the last write that may have stored a field was called
        #: Whether each was a change after that write, and one that it mixed with its own.
        self.after_call: dict[str, tuple[bool, bool]] = {}
        #: Assigned before a cut update changed a part of the value: neither is both, so a save() must be refused.
        self.mixed: set[str] = set()
        #: Of an instance that was never loaded: what was assigned since a cut call that may have stored that field. An
        #: update keeps it if one was a put, which may have stored the rest. Otherwise the instance is an address.
        self.since: Item = {}
        self.doubted: set[str] = set()  # those fields
        self.put = False
        self.at_puts: list[Item] = []  # what it held as each put was called
        self.seen = True  # the instance was made from the item, or a write of it told it about the item
        self.told = True  # whether the instance knows every update that was applied
        self.unknown = False  # whether the last write that was applied was cut
        self.refused = 0
        #: The last call, if it was cut: its kind, value and token, and whether it was applied.
        self.last: tuple[str, int, str, bool] | None = None
        #: The first update that was cut, and whether what it stored is what is stored, which no answer told.
        self.first_cut: tuple[str, int] | None = None
        self.first_stands = False
        self.token = ""

    async def begin(self, start: str) -> None:
        await self.start(start)
        self.first = self.shown()
        self.note_call(self.first, *FIELDS)

    async def start(self, start: str) -> None:
        names = {"name": self.sheet_id} if "name" in self.model.__annotations__ else {}
        new = self.model(sheet_id=self.sheet_id, clicks=5, tags=[9], **names)
        if start == "created":
            self.sheet = await self.sheets.create(new)
            self.item = await self.stored()
            return
        await self.reader.create(self.model(sheet_id=self.sheet_id, clicks=1, views=2, note="x", tags=[1], **names))
        await forget_version(self.reader, self.sheet_id)
        self.item = await self.stored()
        if start == "loaded":
            self.sheet = await self.sheets.get_or_raise(self.model.sheet_id.eq(self.sheet_id), consistent=True)
        else:
            self.sheet, self.seen, self.assigned = new, False, {"clicks": 5, "tags": [9]}

    async def stored(self) -> Item:
        sheet = await self.reader.get_or_raise(self.model.sheet_id.eq(self.sheet_id), consistent=True)
        if self.model is HookedSheet:
            item = await self.reader.table.get({"sheet_id": self.sheet_id})
            assert item["note"].startswith("sealed:"), "the hook did not see what is stored"
        return self.meant({name: getattr(sheet, name) for name in FIELDS})

    def assign(self, kind: str, value: int) -> None:
        name = {"assign": "clicks", "assign note": "note", "set back": "clicks"}.get(kind, "tags")
        if kind.startswith("set back"):
            if self.shown()[name] == self.first[name]:
                return  # it holds that value: nobody can tell that it was assigned again
            if name == "tags":
                self.sheet.tags[:] = self.first[name]
            else:
                setattr(self.sheet, name, self.first[name])
            if self.called[name] == self.first[name]:  # as if it had not been assigned since that call
                self.since.pop(name, None)
                assigned, mixed = self.after_call.get(name, (False, False))
                (self.mixed.add if mixed else self.mixed.discard)(name)
                if assigned:
                    self.assigned[name] = self.first[name]
                else:
                    self.assigned.pop(name, None)
                return
        elif name == "tags":
            self.sheet.tags.append(value)
        else:
            setattr(self.sheet, name, value if name == "clicks" else self.note(value))
        self.assigned[name] = self.shown()[name]
        if name in self.doubted:
            self.since[name] = self.assigned[name]
        self.mixed.discard(name)

    async def call(self, kind: str, value: int) -> None:
        model, sheets, sheet = self.model, self.sheets, self.sheet
        match kind:
            case "set":
                await sheets.update(sheet, model.clicks.set(value))
            case "add":
                await sheets.update(sheet, model.clicks.add(value))
            case "append":
                await sheets.update(sheet, model.tags.append([value]))
            case "add views":
                await sheets.update(sheet, model.views.add(value))
            case "with token":
                await sheets.update(sheet, model.views.add(value), token=self.token)
            case "in transaction":
                async with self.client.transaction() as tx:
                    tx.update(sheet, model.views.add(value))
            case "patch":
                await sheets.patch(sheet, {"clicks": value}, fields=[model.clicks])
            case "patch note":
                await sheets.patch(sheet, {"note": self.note(value)}, fields=[model.note])
            case _:
                await getattr(sheets, kind)(sheet)

    def note(self, value: int) -> str:
        return f"  Note {value} " if self.model in (TidySheet, HookedSheet) else f"note {value}"

    def meant(self, item: Item) -> Item:
        return meant(self.model, item)

    def changed(self, kind: str, value: int) -> Item:
        """The item with an update of ``kind``."""
        name, _ = UPDATES[kind]
        now = self.item[name]
        if kind == "append":
            return self.meant(self.item | {name: [*now, value]})
        if kind == "patch note":
            return self.item | {name: f"note {value}"}
        return self.item | {name: value if kind in ("set", "patch") else now + value}

    async def step(self, step: str, value: int) -> None:
        if step in ASSIGNMENTS:
            self.assign(step, value)
            return
        self.token = uuid.uuid4().hex
        if step == "first again":
            if self.first_cut is None:
                return
            kind, value = self.first_cut
            if self.first_stands:
                await self.again(kind, value)
                return
            step = f"{kind}+"
        if step == "again":
            if self.last is None:
                return
            kind, value, self.token, applied = self.last
            if applied and kind in UPDATES and kind != "in transaction":
                await self.again(kind, value)
                return
            step = f"{kind}+"
        kind, end, held, note = step[:-1], step[-1], self.shown(), self.sheet.note
        self.last = (kind, value, self.token, end != "-") if end != "+" and kind != "refresh" else None
        self.cut.reads = -1
        self.cut.end, self.cut.on = end, {"GetItem", "BatchGetItem"} if kind == "refresh" else WRITES
        try:
            await self.call(kind, value)
            answered = True
        except asyncio.CancelledError:
            answered = end == "*"  # as far as the instance goes
        except (dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError) as error:
            refusal = str(error)
            self.refused += 1
            self.last = None  # it was not cut
            assert await self.stored() == self.item, f"{step} was refused, and changed the item"
            if self.is_mixed(kind):
                assert "was not sent" in refusal, refusal
            elif kind in UPDATES:  # a transaction settles nothing: the item holds a write that was cut
                assert kind == "in transaction", f"{step} was refused: {refusal}"
                assert self.unknown, f"{step} was refused: {refusal}"
            assert self.shown() == held, f"{step} was refused, and changed the instance"
            assert self.sheet.note == note, f"{step} was refused, and left what its hook made"
            return
        except dynamoxy.WriteOutcomeUnknownError:
            assert end == "~", "only then an answer is lost"
            answered = False
        finally:
            self.cut.end = "+"
        # (One that was cut before it was sent has not found what an earlier put stored.)
        assert end == "-" or not self.is_mixed(kind), (
            f"{step} was made: the item holds one of two changes, the instance the other"
        )
        if answered and end != "*":
            self.last = None
        if answered:
            self.first_stands = False
        if kind != "refresh" and (answered or end in "!~"):
            self.first_stands = False
            await self.applied(kind, value)
            self.unknown = True
        if self.first_cut is None and end in "!-" and kind in UPDATES and kind not in ("with token", "in transaction"):
            self.first_cut, self.first_stands = (kind, value), end == "!"
        if kind in UPDATES:
            self.note_call(held, UPDATES[kind][0])
        elif kind != "refresh":
            self.note_call(held, *FIELDS)
            self.put = True
            self.at_puts.append(held)
        if kind != "refresh":
            self.doubted |= {UPDATES[kind][0]} if kind in UPDATES else set(FIELDS)
        if not answered:
            if step == "in transaction~" and issubclass(self.model, VersionedSheet):
                # It ends the updates that were cut before it: only the puts still count. Without a version they may
                # still arrive, and what was assigned since one of them stays a change (ADR 0066).
                since = self.since.items()
                self.since = {name: value for name, value in since if any(put[name] != value for put in self.at_puts)}
                self.doubted = set(FIELDS) if self.put else {"views"}
            assert self.shown() == held, f"{step} was cut, and changed the instance"
            return
        assert not self.sheet.note.startswith("sealed:"), f"{step} left what the hook made of the note"
        self.note_call(self.shown(), *FIELDS)
        if kind == "refresh":
            self.assigned = {}
        elif not self.seen:
            self.assigned = self.changed_address(kind)
        self.mixed, self.seen, self.told, self.unknown = set(), True, True, end == "*"
        assert self.shown() == self.item | self.assigned, f"the instance does not show the item after {step}"

    async def again(self, kind: str, value: int) -> None:
        """The same update as the cut one, which was applied: it returns as that would have, and writes nothing."""
        self.last, self.first_stands = None, False
        await self.call(kind, value)
        assert await self.stored() == self.item, f"{kind} was applied twice"
        name, whole = UPDATES[kind]
        if whole:  # this call came later than what was assigned
            self.assigned.pop(name, None)
        if not self.seen:
            self.assigned = self.changed_address(kind)
        self.mixed, self.seen, self.told, self.unknown = set(), True, True, False
        self.note_call(self.shown(), *FIELDS)
        assert self.shown() == self.item | self.assigned, f"the instance does not show the item after {kind} again"

    def changed_address(self, kind: str) -> Item:
        """What stays of an instance that was made from no item, once an update of ``kind`` was answered."""
        replaced, whole = UPDATES[kind]  # one that changes a part is refused, but for the one that was cut before
        return {name: value for name, value in self.since.items() if self.put and not (whole and name == replaced)}

    def note_call(self, held: Item, *fields: str) -> None:
        self.called = self.called | {name: held[name] for name in fields}
        self.after_call |= {name: (name in self.assigned, name in self.mixed) for name in fields}

    def shown(self) -> Item:
        return self.meant({name: copy.copy(getattr(self.sheet, name)) for name in FIELDS})

    def is_mixed(self, kind: str) -> bool:
        """Whether an update of ``kind`` changes a part of what the application changed too: neither would be both."""
        name, whole = UPDATES.get(kind, ("", True))
        changed = self.assigned if self.seen else self.since if self.put else {}
        return not whole and name in changed and changed[name] != self.item[name]

    async def applied(self, kind: str, value: int) -> None:
        now = await self.stored()
        if kind in UPDATES:
            assert now == self.changed(kind, value)
            name, whole = UPDATES[kind]
            whole = whole or self.assigned.get(name) == self.item[name]  # set back to what the item holds: no change
            self.item, self.told = now, False
            self.since.pop(name, None)
            if name in self.assigned:
                if whole:  # the update came later
                    del self.assigned[name]
                    self.mixed.discard(name)
                else:
                    self.mixed.add(name)
            return
        assert not self.mixed, "it stored one of two changes, and the other is lost without an error"
        if self.seen or not self.told:
            assert now == self.item | self.assigned
        else:  # a new instance replaces whatever is there
            assert now == {"clicks": 0, "views": 0, "note": "", "tags": []} | self.assigned
        self.item, self.assigned, self.seen = now, {}, True


async def forget_version(sheets: Any, sheet_id: str) -> None:
    """Makes the item one that was stored before its model had a version, if it is to be one."""
    if sheets.model_class is EarlierSheet:
        await sheets.table.update({"sheet_id": sheet_id}, dynamoxy.F("version").remove())


async def check(
    model: Any, start: str, sequences: Iterable[tuple[str, ...]], *, hooks: bool = False
) -> collections.Counter[bool]:
    """Plays each of the ``sequences``: how many had a refused call, and how many had none."""
    failed: dict[str, str] = {}
    outcomes: collections.Counter[bool] = collections.Counter()
    cut = Cut()
    async with (
        testing.memory_client(tables=(model,), retry=dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as other,
    ):
        client.use(cut)
        if hooks:
            client.hook("after_update", model)(cut.hook)
            client.hook("after_save", model)(cut.hook)
        for steps in sequences:
            sequence = Sequence(client, other, cut, model)
            await sequence.begin(start)
            try:
                for number, step in enumerate((*steps, "save+")):
                    await sequence.step(step, 3 * 10**number + number)
            except AssertionError as error:
                failed[", ".join(steps)] = (str(error) or "it stored something else").splitlines()[0]
            outcomes[sequence.refused > 0] += 1
    assert not failed, f"{len(failed)} of {outcomes.total()}, such as {dict(itertools.islice(failed.items(), 5))}"
    return outcomes


STARTS = pytest.mark.parametrize("start", ["loaded", "created", "never loaded"])
EACH_MODEL = pytest.mark.parametrize(
    "model", [Sheet, VersionedSheet, EarlierSheet, NamedSheet, RuledSheet, TidySheet, HookedSheet]
)


@pytest.mark.timeout(600 if LENGTH > 2 else 120)
@STARTS
@EACH_MODEL
async def test_no_sequence_of_calls_loses_or_repeats_a_change(model: Any, start: str) -> None:
    lengths = range(1, LENGTH + 1)
    sequences = itertools.chain.from_iterable(itertools.product(STEPS, repeat=length) for length in lengths)
    outcomes = await check(model, start, sequences)
    unseen = start == "never loaded" and issubclass(model, VersionedSheet)  # its save() never saw the item: refused
    if not unseen:
        assert outcomes[True] < outcomes.total() / 5, "most of them are made"


@pytest.mark.timeout(600 if LENGTH > 2 else 120)
@STARTS
@EACH_MODEL
async def test_no_sequence_of_cut_calls_in_a_row_loses_or_repeats_a_change(model: Any, start: str) -> None:
    await check(model, start, itertools.product(CUTS, repeat=LENGTH + 2))
    await check(model, start, itertools.product(PUTS, repeat=LENGTH + 2))
    await check(model, start, [tuple(steps.split(", ")) for steps in LOST.splitlines()])


@pytest.mark.timeout(120)
@STARTS
@EACH_MODEL
async def test_no_sequence_of_calls_whose_hook_is_cut_loses_or_repeats_a_change(model: Any, start: str) -> None:
    """A deadline ends an ``after_*`` hook: the instance holds the item, and what is assigned then is a change."""
    await check(model, start, itertools.product(HOOKS, repeat=3), hooks=True)


@pytest.mark.timeout(0 if "DYNAMOXY_SEQUENCES" in os.environ else 600 if LENGTH > 2 else 120)
@STARTS
@EACH_MODEL
async def test_no_long_sequence_of_calls_loses_or_repeats_a_change(model: Any, start: str) -> None:
    """Drawn from all of them: the message names the steps, for ``check()``."""
    draw = drawn(model.__name__, start)
    cuts = [*CUTS, *(step for step in STEPS if step in ASSIGNMENTS or step in ("put!", "append!", "patch note!"))]
    sequences = (tuple(draw.choices(draw.choice([STEPS, cuts]), k=draw.randint(4, 8))) for _ in range(DRAWN))
    name = "test_no_long_sequence_of_calls_loses_or_repeats_a_change"
    print("To replay it:", replay(f"'tests/integration/test_every_sequence.py::{name}[{model.__name__}-{start}]'"))
    await check(model, start, sequences)
    hooked = (tuple(draw.choices(HOOKS, k=draw.randint(4, 6))) for _ in range(DRAWN // 4))
    await check(model, start, hooked, hooks=True)


#: Calls and assignments around the change of another writer, which sets the clicks once in each sequence.
AROUND = ("assign", "save!", "save-", "put+", "batch_put!", "set!", "add views!", "add views+", "patch note+")
AROUND += ("with token+", "in transaction+")


@pytest.mark.timeout(600 if LENGTH > 2 else 120)
@STARTS
@EACH_MODEL
async def test_no_answered_update_lets_a_save_undo_what_another_writer_changed(model: Any, start: str) -> None:
    """Once an update of the instance was answered with the other writer's value, only who saw that value replaces it.

    The instance keeps what was assigned to the field before, and a ``save()`` or ``put()`` of it is refused. So it is
    when the update was cut, and the put finds it stored. Two puts ask for no such item: that of a batch, and that of
    an instance that was never read, in a model without a version.
    """
    blind = start == "never loaded" and not issubclass(model, VersionedSheet)
    undone: list[str] = []
    refused = 0
    cut = Cut()
    async with (
        testing.memory_client(tables=(model,), retry=dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as other,
    ):
        client.use(cut)
        # A batch writes no guards of unique values, and is refused for them.
        around = [step for step in AROUND if model is not NamedSheet or step != "batch_put!"]
        for steps in itertools.product(around, repeat=LENGTH + 1):
            for place in range(LENGTH + 2):
                sequence = Sequence(client, other, cut, model)
                await sequence.start(start)
                key, theirs, seen, told = model.sheet_id.eq(sequence.sheet_id), -1, False, False
                found = False  # whether an update stored that value with its own, and was answered or cut then
                for number, step in enumerate((*steps[:place], "theirs", *steps[place:], "save+", "put+")):
                    if step == "theirs":
                        theirs = 1000
                        table, address = sequence.reader.table, {"sheet_id": sequence.sheet_id}
                        item = await table.get(address, consistent=True)
                        if model is EarlierSheet and number % 2 and item is not None and "version" not in item:
                            # An older release of the application still runs, and stores none.
                            await table.update(address, dynamoxy.F("clicks").set(theirs))
                        else:
                            await sequence.reader.update(key, model.clicks.set(theirs))
                        continue
                    if step == "assign":
                        sequence.sheet.clicks = 10 + number
                        continue
                    kind, cut.end, cut.on = step[:-1], step[-1], {*WRITES, "BatchWriteItem"}
                    sequence.token = uuid.uuid4().hex
                    answered = applied = False
                    try:
                        if kind == "batch_put":
                            await sequence.sheets.batch_put([sequence.sheet])
                        else:
                            await sequence.call(kind, 10 + number)
                        answered = applied = True
                    except asyncio.CancelledError:
                        applied = cut.end == "!"
                    except (dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError):
                        refused += theirs > 0
                    finally:
                        cut.end = "+"
                    if theirs < 0:
                        continue
                    if (await sequence.stored())["clicks"] != theirs:
                        if (told if blind or kind == "batch_put" else found) and not seen and kind != "set":
                            undone.append(", ".join((*steps[:place], "theirs", *steps[place:], "save+", "put+")))
                        break  # it is not in the item any more
                    told, found = told or (answered and kind in UPDATES), found or (applied and kind in UPDATES)
                    seen = seen or sequence.sheet.clicks == theirs
    assert not undone, f"{len(undone)}, such as {undone[:5]}"
    assert refused, "some would have"


#: Calls of one instance and what others do around its delete(). "late": a put() is called, and its request held back;
#: "lands": it arrives once the item was deleted, and is answered, with "!" it is cut then. "renew": another writer
#: creates the item again. "delete, assign": the note is assigned its default while the delete() waits for its answer.
DELETED = ("assign", "assign note", "late", "lands", "lands!", "delete", "renew", "set", "add views", "patch note")
DELETED += ("save", "put", "delete, assign")
DELETES = ("delete", "delete_many", "with token", "in transaction", "batch_delete", "batch_writer")
REFUSED = (dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError, dynamoxy.ItemNotFoundError)


class DeletedSequence:
    """One instance whose item is deleted: what it holds then is no change, and what is assigned since is one."""

    def __init__(self, client: dynamoxy.Client, other: dynamoxy.Client, model: Any) -> None:
        self.client, self.model = client, model
        self.sheets: Any = client.model(model)
        self.reader: Any = other.model(model)
        self.sheet_id = uuid.uuid4().hex
        self.key = model.sheet_id.eq(self.sheet_id)
        self.sheet: Any = None
        self.item: Item | None = {}
        self.held: Item = {}  # what the instance shows
        self.unchanged: Item = {}  # what it was given last, or held as its item was deleted: the rest are changes
        self.knows = True  # whether the instance holds the version that is stored
        self.unknown = False  # whether a cut put() of it left the item
        self.late: tuple[asyncio.Task[Any], asyncio.Event, Item] | None = None
        self.landable = False  # whether the item was deleted since the late put() was called
        self.gone = False  # whether the instance was deleted, and has no item since
        self.unseen = False  # whether it holds changes that were made then
        self.deletes = itertools.count()

    def new(self, **values: Any) -> Any:
        names = {"name": self.sheet_id} if "name" in self.model.__annotations__ else {}
        return self.model(sheet_id=self.sheet_id, **names, **values)

    async def stored(self) -> Item | None:
        sheet = await self.reader.get(self.key, consistent=True)
        if sheet is not None and self.model is HookedSheet:
            item = await self.reader.table.get({"sheet_id": self.sheet_id})
            assert item["note"].startswith("sealed:"), "the hook did not see what is stored"
        return None if sheet is None else self.shown(sheet)

    def shown(self, sheet: Any) -> Item:
        return meant(self.model, {name: copy.copy(getattr(sheet, name)) for name in FIELDS})

    def takes(self, item: Item, changes: Item) -> None:
        """The instance was given ``item``, and keeps its ``changes``."""
        self.item, self.unchanged, self.held = item, dict(item), meant(self.model, item | changes)
        # (With a version, what was assigned without having seen another writer's item is not stored over it.)
        self.unseen = bool(changes) and (self.unseen or self.gone)
        self.knows, self.unknown, self.gone = True, False, False

    @property
    def changes(self) -> Item:
        return {name: value for name, value in self.held.items() if value != self.unchanged[name]}

    @property
    def checks_nothing(self) -> bool:
        """Whether its updates and deletes check no version: it has none, and no item that is known to have none."""
        return not issubclass(self.model, VersionedSheet) or (self.gone and self.sheet.version is None)

    @property
    def is_doubtful(self) -> bool:
        """Whether a late put() or a change was made while its item was gone: calls may be refused until a refresh()."""
        return (self.unknown or self.unseen) and issubclass(self.model, VersionedSheet)

    async def begin(self) -> None:
        self.sheet = await self.sheets.create(self.new(clicks=5, views=2, note="x", tags=[9]))
        if self.model is EarlierSheet:
            await forget_version(self.reader, self.sheet_id)
            await self.sheet.refresh()
        self.takes({"clicks": 5, "views": 2, "note": "x", "tags": [9]}, {})

    async def end(self) -> None:
        if self.late is not None:
            self.late[0].cancel()
            await asyncio.wait([self.late[0]])

    async def step(self, step: str, value: int) -> None:
        match step:
            case "assign":
                self.sheet.clicks = self.held["clicks"] = value
                self.sheet.tags.append(value)  # in place
                self.held["tags"] = [*self.held["tags"], value]
                self.held = meant(self.model, self.held)
            case "assign note":
                self.sheet.note = self.held["note"] = f"note {value}"
            case "late" if self.late is None:
                arrived, goes_on = asyncio.Event(), asyncio.Event()
                self.late = asyncio.create_task(self.sheets.put(self.sheet), name="late"), goes_on, dict(self.held)
                HELD_BACK[self.late[0]] = [arrived, goes_on, False]
                waits = asyncio.ensure_future(arrived.wait())
                await asyncio.wait([self.late[0], waits], return_when="FIRST_COMPLETED")
                self.landable = False
                if self.late[0].done():
                    assert self.is_doubtful, f"put() was refused: {self.late[0].exception()}"
                    self.late = None
            case "lands" | "lands!" if self.late is not None and self.landable and self.item is None:
                task, goes_on, item = self.late
                self.late, HELD_BACK[task][2] = None, step == "lands!"
                goes_on.set()
                await asyncio.wait([task])
                assert task.cancelled() == (step == "lands!")
                if step == "lands":
                    self.takes(item, self.changes)
                else:
                    self.item, self.knows, self.unknown = item, False, True
            case "delete" if self.item is not None:
                await self.delete()
            case "delete, assign" if self.item is not None:
                # Its default, or, after another one that was not saved, back to what is stored.
                await self.delete(self.item["note"] if self.held["note"] != self.item["note"] else "")
            case "renew" if self.item is None:
                await self.reader.create(self.new(clicks=value, note="theirs", tags=[value]))
                self.item, self.knows, self.unknown = await self.stored(), False, False
            case "set" | "add views" | "patch note" | "save" | "put":
                await self.write(step, value)
        shown = self.shown(self.sheet)
        assert shown == self.held, f"after {step} it holds {shown}, not {self.held}"
        assert await self.stored() == self.item, f"after {step} it is stored as {await self.stored()}, not {self.item}"

    async def delete(self, note: str | None = None) -> None:
        """``note``: what is assigned meanwhile."""
        held = copy.deepcopy(self.held)
        if note is not None:
            MEANWHILE.append(functools.partial(setattr, self.sheet, "note", note))
            self.held["note"] = note
        kinds = [kind for kind in DELETES if self.model is not NamedSheet or not kind.startswith("batch")]
        # (Only a delete of its own settles a put() that was cut.)
        kind = "delete" if self.unknown else kinds[next(self.deletes) % len(kinds)]
        known = self.knows or self.unknown or kind.startswith("batch") or self.checks_nothing
        try:
            match kind:
                case "delete":
                    await self.sheets.delete(self.sheet)
                case "delete_many":
                    await self.sheets.delete_many([self.sheet])
                case "with token":
                    await self.sheets.delete(self.sheet, token=uuid.uuid4().hex)
                case "in transaction":
                    async with self.client.transaction() as tx:
                        tx.delete(self.sheet)
                case "batch_delete":
                    await self.sheets.batch_delete([self.sheet])
                case _:
                    async with self.client.batch_writer() as writer:
                        await writer.delete(self.sheet)
        except (*REFUSED, dynamoxy.ItemsNotDeletedError):
            assert not known or self.is_doubtful, f"{kind} was refused"
            return
        assert known, f"{kind} deleted another writer's item"
        self.item, self.unchanged = None, held
        self.unknown, self.landable, self.gone = False, True, True

    async def write(self, step: str, value: int) -> None:
        model, sheets, sheet, now = self.model, self.sheets, self.sheet, self.item
        allowed = self.knows or self.unknown or self.checks_nothing
        changes, after = self.changes, None
        if self.late is not None and not self.landable and sheet.note.startswith("sealed:"):
            changes["note"] = self.held["note"]  # what the hook made for a put() under way counts as assigned (#561)
        match step:
            case "set":
                call, field_ = sheets.update(sheet, model.clicks.set(value)), "clicks"
                after = now and now | {"clicks": value}
            case "add views":
                call, field_ = sheets.update(sheet, model.views.add(value)), "views"
                after = now and now | {"views": now["views"] + value}
            case "patch note":
                call, field_ = sheets.patch(sheet, {"note": f"patch {value}"}, fields=[model.note]), "note"
                after = now and now | {"note": f"patch {value}"}
            case _:
                call, field_ = getattr(sheets, step)(sheet), ""
                after, changes = copy.deepcopy(self.held), {}
                # (With a version, a save() checks the one that was deleted.)
                if step == "put":
                    allowed = True
                elif issubclass(model, VersionedSheet):
                    new = now is None and sheet.version is None  # it saw no version: it is made anew
                    allowed = new or (
                        (self.knows or self.unknown) and now is not None and (not self.unknown or now == self.held)
                    )
        try:
            await call
        except REFUSED:
            assert not allowed or after is None or self.is_doubtful, f"{step} was refused"
            return
        # (A put() that is under way opens the note once it is answered.)
        assert self.late or not sheet.note.startswith("sealed:"), f"{step} left what the hook made of the note"
        # (A save() may also go on from the item of the late put(), which is the instance's own.)
        assert allowed or (step == "save" and self.is_doubtful), f"{step} replaced another writer's item"
        assert after is not None, f"{step} made an item"
        changes.pop(field_, None)
        self.takes(after, copy.deepcopy(changes))


#: By the task of a late put(): the events of its request's arrival and of its way on, and whether it is cut then.
HELD_BACK: dict[asyncio.Task[Any], list[Any]] = {}
#: What is done once the next write reached the table, before its answer does.
MEANWHILE: list[Callable[[], None]] = []


async def hold_back(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
    task = asyncio.current_task()
    assert task is not None
    if task not in HELD_BACK or request.operation not in WRITES:
        try:
            return await call_next(request)
        finally:
            if MEANWHILE and request.operation in {*WRITES, "DeleteItem", "BatchWriteItem"}:
                MEANWHILE.pop()()
    HELD_BACK[task][0].set()
    await HELD_BACK[task][1].wait()
    response = await call_next(request)
    if HELD_BACK[task][2]:
        raise asyncio.CancelledError
    return response


@pytest.mark.timeout(600 if LENGTH > 2 else 120)
@EACH_MODEL
async def test_no_sequence_around_a_delete_carries_what_it_ended_along(model: Any) -> None:
    """An update stores and shows no value that the instance held as its item was deleted (#548)."""
    failed: dict[str, str] = {}
    async with (
        testing.memory_client(tables=(model,), retry=dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as other,
    ):
        client.use(hold_back)
        count = 0
        for steps in itertools.product(DELETED, repeat=LENGTH + 2):
            if not {"delete", "delete, assign"} & set(steps):
                continue
            count += 1
            sequence = DeletedSequence(client, other, model)
            await sequence.begin()
            try:
                for number, step in enumerate((*steps, "save")):
                    await sequence.step(step, 3 * 10**number + number)
            except AssertionError as error:
                failed[", ".join(steps)] = (str(error) or "it raised").splitlines()[0]
            finally:
                await sequence.end()
                HELD_BACK.clear()
                MEANWHILE.clear()
    assert not failed, f"{len(failed)} of {count}, such as {dict(itertools.islice(failed.items(), 8))}"


async def test_an_item_without_a_version_refuses_what_one_with_a_version_does() -> None:
    """While nobody else writes the item: a refusal that says another writer changed it would be wrong (#559)."""
    # (A transaction whose answer was lost, and whose item could not be read, knows no version for the next one.)
    steps = [step for step in STEPS if step != "in transaction~"]
    sequences = itertools.chain(itertools.product(steps, repeat=2), itertools.product(CUTS, repeat=LENGTH + 1))
    differ: list[tuple[str, ...]] = []
    cut = Cut()
    async with (
        testing.memory_client(tables=(VersionedSheet, EarlierSheet), retry=dynamoxy.RetryPolicy.none()) as client,
        testing.memory_client(store=client.store) as other,
    ):
        client.use(cut)
        for played in sequences:
            refused: list[list[int]] = []
            for model in (VersionedSheet, EarlierSheet):
                sequence = Sequence(client, other, cut, model)
                await sequence.begin("loaded")
                refused.append([])
                for number, step in enumerate((*played, "save+")):
                    await sequence.step(step, 3 * 10**number + number)
                    refused[-1].append(sequence.refused)
            if refused[0] != refused[1]:
                differ.append(played)
    assert not differ, f"{len(differ)}, such as {differ[:5]}"
