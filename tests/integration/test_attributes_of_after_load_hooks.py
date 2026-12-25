"""What an ``after_load`` hook makes beside the fields follows the item that the instance holds (#562, ADR 0066)."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import itertools
import pickle
import random
import uuid
from collections import Counter
from typing import TYPE_CHECKING, Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, PydanticModel, field, partition_key, testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

loads: Counter[str] = Counter()
ticks = itertools.count()


class Parser:
    """An object of the application's that has no ``==``."""

    def __init__(self, text: str) -> None:
        self.text = text


class Note(Model, table="beside-notes"):
    note_id: Attr[str] = partition_key()
    raw: Attr[str] = field(default="")
    count: Attr[int] = field(default=0)

    @dynamoxy.after_load
    def parse(self) -> None:
        loads["Note"] += 1
        vars(self)["parsed"] = self.raw.split(",")
        vars(self)["parser"] = Parser(self.raw)
        vars(self)["at"] = next(ticks)  # which each load makes anew
        if self.raw.startswith("x"):
            vars(self)["marked"] = True

    @dynamoxy.before_save
    def write(self) -> None:
        if "parsed" in vars(self):
            self.raw = ",".join(vars(self)["parsed"])


class VersionedNote(Note, table="beside-versioned-notes"):
    version: Attr[str] = dynamoxy.version()


class PydanticNote(PydanticModel, table="beside-pydantic-notes"):
    note_id: Annotated[str, dynamoxy.PartitionKey()]
    raw: str = ""
    count: int = 0
    _parsed: list[str] = pydantic.PrivateAttr(default_factory=list)
    _cache: Any = pydantic.PrivateAttr(default=None)

    @property
    def parsed(self) -> list[str]:
        return self._parsed

    @dynamoxy.after_load
    def parse(self) -> None:
        self._parsed = self.raw.split(",")

    @dynamoxy.before_save
    def write(self) -> None:
        if self._parsed:
            self.raw = ",".join(self._parsed)


MODELS = pytest.mark.parametrize("model", [Note, VersionedNote, PydanticNote])


def parsed(note: Any) -> list[str]:
    return note._parsed if isinstance(note, PydanticNote) else vars(note)["parsed"]


def set_parsed(note: Any, value: Any) -> None:
    if isinstance(note, PydanticNote):
        note._parsed = value
    else:
        vars(note)["parsed"] = value


async def loaded(client: dynamoxy.Client, model: type[Any]) -> tuple[dynamoxy.Repository[Any], Any]:
    await client.create_tables(model)
    notes = client.model(model)
    await notes.table.put({"note_id": "1", "raw": "a,b"} | ({"version": "v0"} if model is VersionedNote else {}))
    return notes, await notes.get_or_raise({"note_id": "1"}, consistent=True)


async def update(notes: dynamoxy.Repository[Any], note: Any, *actions: Any) -> None:
    await notes.update(note, *actions)


async def with_a_token(notes: dynamoxy.Repository[Any], note: Any, *actions: Any) -> None:
    await notes.update(note, *actions, token=str(uuid.uuid4()))


async def in_a_transaction(notes: dynamoxy.Repository[Any], note: Any, *actions: Any) -> None:
    async with notes.client.transaction() as tx:
        tx.update(note, *actions)


UPDATES = pytest.mark.parametrize("call", [update, with_a_token, in_a_transaction])


async def raw(notes: dynamoxy.Repository[Any]) -> str:
    return (await notes.table.get({"note_id": "1"}, consistent=True) or {})["raw"]


@UPDATES
@MODELS
async def test_an_update_gives_the_instance_what_the_hook_makes_of_the_new_item(
    client: dynamoxy.Client, model: type[Any], call: Callable[..., Awaitable[None]]
) -> None:
    notes, note = await loaded(client, model)
    for text in ("x,y", "z", "x"):
        await call(notes, note, F("raw").set(text))
        assert (note.raw, parsed(note)) == (text, text.split(","))
        if model is not PydanticNote:
            assert vars(note)["parser"].text == text
            assert ("marked" in vars(note)) == text.startswith("x"), "what the hook makes no more is gone"
        note.count = 3
        await notes.save(note)
        assert await raw(notes) == text


@MODELS
async def test_a_patch_and_a_refresh_do_too(client: dynamoxy.Client, model: type[Any]) -> None:
    notes, note = await loaded(client, model)
    other = await notes.get_or_raise({"note_id": "1"}, consistent=True)
    set_parsed(other, ["p"])
    await notes.save(other)
    set_parsed(note, ["not", "saved"])
    await notes.refresh(note)
    assert (note.raw, parsed(note)) == ("p", ["p"])
    await notes.patch(note, {"count": 4}, fields=["count"])
    assert parsed(note) == ["p"]
    await notes.save(note)
    assert await raw(notes) == "p"


@UPDATES
@MODELS
async def test_what_was_assigned_stays_while_the_hook_makes_the_same(
    client: dynamoxy.Client, model: type[Any], call: Callable[..., Awaitable[None]]
) -> None:
    """The update changed nothing that it is made of."""
    notes, note = await loaded(client, model)
    parsed(note).append("c")  # in place
    await call(notes, note, F("count").add(1))
    assert parsed(note) == ["a", "b", "c"]
    set_parsed(note, ["mine"])
    await call(notes, note, F("count").add(1))
    assert parsed(note) == ["mine"]
    await notes.save(note)
    assert await raw(notes) == "mine"
    assert note.count == 2


@pytest.mark.parametrize("how", ["assigned", "in place"])
@pytest.mark.parametrize("write", ["save", "put", "batch_put", "batch_writer", "transaction"])
@MODELS
async def test_what_was_assigned_and_what_the_item_says_differ(
    client: dynamoxy.Client, model: type[Any], write: str, how: str
) -> None:
    """Nothing tells which one is meant: the instance keeps its own, and is not saved until it is read again."""
    notes, note = await loaded(client, model)
    if how == "assigned":
        set_parsed(note, ["mine"])
    else:
        parsed(note)[:] = ["mine"]

    async def store(one: Any) -> None:
        match write:
            case "batch_put":
                await notes.batch_put([one])
            case "batch_writer":
                async with client.batch_writer() as writer:
                    await writer.put(one)
            case "transaction":
                async with client.transaction() as tx:
                    tx.save(one)
            case _:
                await getattr(notes, write)(one)

    await notes.update(note, F("raw").set("x"))
    assert (note.raw, parsed(note)) == ("x", ["mine"])
    await notes.update(note, F("count").add(1))  # which changes nothing about it
    for one in (note, copy.copy(note), copy.deepcopy(note), pickle.loads(pickle.dumps(note))):
        if one is not note and write not in ("save", "put"):
            continue
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=r"refresh\(\)"):
            await (client.model(model).save(one) if write == "save" else store(one))
    assert await raw(notes) == "x"
    await notes.refresh(note)
    assert parsed(note) == ["x"]
    set_parsed(note, ["mine"])
    await store(note)
    assert await raw(notes) == "mine"


async def test_a_model_whose_hook_only_reads_is_never_refused(client: dynamoxy.Client) -> None:
    class Shown(Model, table="beside-shown"):
        note_id: Attr[str] = partition_key()
        raw: Attr[str] = field(default="")

        @dynamoxy.after_load
        def parse(self) -> None:
            vars(self)["parsed"] = self.raw.split(",")

    notes, note = await loaded(client, Shown)
    vars(note)["parsed"] = ["mine"]
    await notes.update(note, F("raw").set("x"))
    assert vars(note)["parsed"] == ["mine"]
    await notes.save(note)  # no before_save hook could store it
    assert await raw(notes) == "x"


async def test_an_object_that_cannot_be_compared_is_no_answer(client: dynamoxy.Client) -> None:
    class Awkward(list[str]):
        def __eq__(self, other: object) -> bool:
            raise RuntimeError("not now")

        __hash__ = None  # type: ignore[assignment]

    class Odd(Model, table="beside-odd"):
        note_id: Attr[str] = partition_key()
        raw: Attr[str] = field(default="")

        @dynamoxy.after_load
        def parse(self) -> None:
            vars(self)["parsed"] = Awkward(self.raw.split(","))

        @dynamoxy.before_save
        def write(self) -> None:
            self.raw = ",".join(vars(self)["parsed"])

    notes, note = await loaded(client, Odd)
    await notes.update(note, F("raw").set("x"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="parsed"):
        await notes.save(note)
    await notes.refresh(note)
    await notes.save(note)
    assert await raw(notes) == "x"


async def test_what_the_application_keeps_beside_the_fields_stays(client: dynamoxy.Client) -> None:
    notes, note = await loaded(client, Note)
    vars(note)["request"] = request = object()
    await notes.update(note, F("raw").set("x"))
    await notes.refresh(note)
    assert vars(note)["request"] is request, "no hook makes it"
    await notes.save(note)


async def test_a_hook_runs_once_more_only_where_it_made_something_else() -> None:
    class Plain(Model, table="beside-plain"):
        note_id: Attr[str] = partition_key()
        raw: Attr[str] = field(default="")
        count: Attr[int] = field(default=0)

        @dynamoxy.after_load
        def parse(self) -> None:
            loads["Plain"] += 1
            vars(self)["parsed"] = self.raw.split(",")

    async with testing.memory_client(tables=(Plain,)) as client:
        notes, note = await client.model(Plain).create(Plain(note_id="1", raw="a")), None
        del notes
        plain = client.model(Plain)
        note = await plain.get_or_raise(Plain.note_id.eq("1"))
        loads.clear()
        await plain.update(note, Plain.count.add(1))
        assert loads["Plain"] == 1
        await plain.update(note, Plain.raw.set("b"))
        assert loads["Plain"] == 3


@MODELS
async def test_tasks_that_share_an_instance_end_with_what_the_item_says(
    client: dynamoxy.Client, model: type[Any]
) -> None:
    notes, note = await loaded(client, model)
    await asyncio.gather(
        *(notes.update(note, F("count").add(1)) for _ in range(4)) if model is not VersionedNote else (),
        notes.update(note, F("raw").set("x,y")),
        return_exceptions=True,
    )
    await notes.refresh(note)
    assert parsed(note) == (await raw(notes)).split(",") == note.raw.split(",")


WRITES = frozenset({"PutItem", "UpdateItem", "TransactWriteItems"})


async def wrong_after(client: dynamoxy.Client, model: type[Any], seed: int, cut: dict[str, str]) -> object:
    """What one instance got wrong in random calls, of which some are cut before they are sent, or once applied.

    An update stores its own number, and a change of the attribute adds to it. A ``save()`` stores no older number
    over a newer one, and one that is answered has stored every change, or a ``refresh()`` or an update came after it.
    """
    rnd, notes = random.Random(seed), client.model(model)
    key = {"note_id": f"{model.__name__}-{seed}"}
    cut["end"] = "+"
    await notes.table.put(key | {"raw": "0"} | ({"version": "v0"} if model is VersionedNote else {}))

    async def stored() -> str:
        end, cut["end"] = cut["end"], "+"
        item = await notes.table.get(key, consistent=True)
        cut["end"] = end
        return (item or {})["raw"]

    note = await notes.get_or_raise(key, consistent=True)
    unsaved: list[str] = []
    steps: list[str] = []
    for number in range(1, rnd.randint(4, 8)):
        kind = rnd.choice(["change", "count", "raw", "patch", "transaction", "save", "put", "refresh"])
        cut["end"] = rnd.choice("+++!-")
        steps.append(kind + cut["end"])
        before, answered = await stored(), False
        with contextlib.suppress(
            asyncio.CancelledError, dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError
        ):
            match kind:
                case "change":
                    parsed(note).append(f"change{number}")
                    unsaved.append(f"change{number}")
                case "count":
                    await notes.update(note, F("count").add(1))
                case "raw":
                    await notes.update(note, F("raw").set(str(number)))
                case "patch":
                    await notes.patch(note, {"raw": str(number)}, fields=[F("raw")])
                case "transaction":
                    await in_a_transaction(notes, note, F("raw").set(str(number)))
                case "refresh":
                    await notes.refresh(note)
                    unsaved.clear()
                case _:
                    await getattr(notes, kind)(note)
            answered = True
        after = await stored()
        if kind in {"save", "put"}:
            missing = [change for change in unsaved if change not in after]
            if after.split(",")[0] != before.split(",")[0] or (answered and missing):
                return seed, steps, before, after, missing
            if after != before and not missing:
                unsaved.clear()
        if answered and kind in {"save", "put", "refresh"} and ",".join(parsed(note)) != after:
            return seed, steps, parsed(note), after
    return None


@pytest.mark.parametrize("model", [Note, VersionedNote])
async def test_no_save_brings_back_what_an_older_item_said(model: type[Any]) -> None:
    cut = {"end": "+"}

    async def cuts(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in WRITES and cut["end"] == "-":
            raise asyncio.CancelledError
        response = await call_next(request)
        if request.operation in WRITES and cut["end"] == "!":
            raise asyncio.CancelledError
        return response

    async with testing.memory_client(tables=(model,)) as client:
        client.use(cuts)
        for seed in range(1500):
            assert await wrong_after(client, model, seed, cut) is None
