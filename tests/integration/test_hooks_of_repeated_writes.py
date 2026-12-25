"""``before_save`` hooks see what a put stores, also when it is made again on the item of an earlier write (ADR 0066).

A ``save()`` or ``put()`` finds an earlier write of its instance that was cut, and is made on the item which that one
left. Its hooks run on that item with the application's changes: they encrypt it again, and make its fields from it.
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import datetime as dt
import enum
import functools
import random
import threading
from collections.abc import Callable, Sequence
from decimal import Decimal
from typing import Annotated, Any, NamedTuple

import pydantic
import pytest
from pydantic import Field

import dynamoxy
from dynamoxy import Attr, F, HookContext, Model, PartitionKey, PydanticModel, field, partition_key
from dynamoxy.repository import _is_given

ID = {"id": "1"}


class Card(Model, table="cards"):
    id: Attr[str] = partition_key()
    number: Attr[str] = field(default="")
    holder: Attr[str] = field(default="")
    search: Attr[str] = field(default="")  # made from the holder
    marks: Attr[list[str]] = field(default_factory=list)
    uses: Attr[int] = field(default=0)


class VersionedCard(Card, table="versioned-cards"):
    version: Attr[str] = dynamoxy.version()


class PydanticCard(PydanticModel, table="pydantic-cards"):
    id: Annotated[str, PartitionKey()]
    number: str = ""
    holder: str = ""
    search: str = ""
    marks: list[str] = Field(default_factory=list)
    uses: int = 0


def encrypt(card: Any, _: HookContext) -> None:
    if not card.number.startswith("#"):
        card.number = f"#{card.number[::-1]}"
    card.holder = card.holder.strip()
    card.search = card.holder.casefold()


def decrypt(card: Any, _: HookContext) -> None:
    if card.number.startswith("#"):
        card.number = card.number[:0:-1]


class Cut:
    """A middleware that cuts writes once they were applied, or before they are sent."""

    when = ""

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        when = self.when if request.operation in ("PutItem", "UpdateItem", "BatchWriteItem") else ""
        if when == "before":
            raise asyncio.CancelledError
        response = await call_next(request)
        if when == "after":
            raise asyncio.CancelledError
        return response


class Cards:
    def __init__(self, client: dynamoxy.Client, model: type[Any]) -> None:
        self.cut, self.repository = Cut(), dynamoxy.Repository(client, model)
        client.use(self.cut)
        client.hooks.add("before_save", encrypt, model=model)
        client.hooks.add("after_save", decrypt, model=model)
        client.hooks.add("after_load", decrypt, model=model)

    async def loaded(self, model: type[Any], **item: Any) -> Any:
        """An instance that was read, of an ``item`` stored before the hooks were what they are."""
        await self.repository.create_table()
        await self.repository.table.put({**ID, "number": "#4321", "holder": "Ada", "search": "ada", **item})
        return await self.repository.get_or_raise(dynamoxy.attr(model.id).eq("1"))

    async def cut_call(self, call: Any, when: str = "after") -> None:
        self.cut.when = when
        with pytest.raises(asyncio.CancelledError):
            await call
        self.cut.when = ""

    async def stored(self) -> dict[str, Any]:
        item = await self.repository.table.get(ID, consistent=True)
        assert item is not None
        return item


EACH_MODEL = pytest.mark.parametrize("model", [Card, VersionedCard, PydanticCard])
PUTS = pytest.mark.parametrize("put", ["save", "put"])


@EACH_MODEL
@PUTS
@pytest.mark.parametrize("first", ["update", "patch", "save", "put"])
async def test_what_a_hook_encrypts_is_never_stored_as_it_is(
    client: dynamoxy.Client, model: type[Any], first: str, put: str
) -> None:
    cards = Cards(client, model)
    card = await cards.loaded(model)
    number = "1234"
    if first == "update":
        await cards.cut_call(cards.repository.update(card, F("uses").add(1)))
    elif first == "patch":
        number = "5678"
        await cards.cut_call(cards.repository.patch(card, {"number": number}, fields=["number"]))
    else:
        card.number = number = "5678"
        await cards.cut_call(getattr(cards.repository, first)(card))
    card.marks.append("lost")
    await getattr(cards.repository, put)(card)
    item = await cards.stored()
    assert item["number"] == f"#{number[::-1]}"
    assert item["marks"] == ["lost"]
    assert item.get("uses", 0) == (first == "update")
    assert (card.number, card.marks, card.uses) == (number, ["lost"], first == "update")


@EACH_MODEL
@PUTS
@pytest.mark.parametrize("item", [{}, {"holder": " Ada "}, {"search": ""}], ids=["tidy", "untidy", "made before"])
async def test_what_a_hook_makes_of_an_older_value_undoes_no_cut_patch(
    client: dynamoxy.Client, model: type[Any], put: str, item: dict[str, Any]
) -> None:
    cards = Cards(client, model)
    card = await cards.loaded(model, **item)
    await cards.cut_call(cards.repository.patch(card, {"holder": "Bob"}, fields=["holder"]))
    # Its hook runs on the instance, and nothing is sent: what that leaves there is no assignment either.
    await cards.cut_call(getattr(cards.repository, put)(card), "before")
    card.uses += 1
    await getattr(cards.repository, put)(card)
    now = await cards.stored()
    assert (now["holder"], now["search"], now["uses"]) == ("Bob", "bob", 1)
    assert (card.holder, card.search, card.uses) == ("Bob", "bob", 1)


@EACH_MODEL
@PUTS
async def test_a_field_is_made_from_what_is_stored(client: dynamoxy.Client, model: type[Any], put: str) -> None:
    cards = Cards(client, model)
    card = await cards.loaded(model)
    card.holder = " Eve "
    await cards.cut_call(cards.repository.update(card, F("holder").set("Bob")))  # the later change of the field
    await getattr(cards.repository, put)(card)
    now = await cards.stored()
    assert (now["holder"], now["search"], card.holder, card.search) == ("Bob", "bob", "Bob", "bob")
    # What is assigned after a cut write is the later change.
    await cards.cut_call(cards.repository.patch(card, {"holder": "Cid"}, fields=["holder"]))
    card.holder = " Dan "
    await getattr(cards.repository, put)(card)
    now = await cards.stored()
    assert (now["holder"], now["search"], card.holder, card.search) == ("Dan", "dan", "Dan", "dan")


@EACH_MODEL
@PUTS
async def test_a_hook_that_counts_counts_each_call_once(client: dynamoxy.Client, model: type[Any], put: str) -> None:
    cards = Cards(client, model)

    def count(card: Any, _: HookContext) -> None:
        card.uses += 1
        card.marks.append(f"use {card.uses}")

    card = await cards.loaded(model)
    client.hooks.add("before_save", count, model=model)
    await cards.cut_call(getattr(cards.repository, put)(card))
    card.holder = "Bob"
    await getattr(cards.repository, put)(card)
    now = await cards.stored()
    assert (now["uses"], now["marks"], now["holder"]) == (2, ["use 1", "use 2"], "Bob")
    assert (card.uses, card.marks) == (2, ["use 1", "use 2"])
    await cards.cut_call(cards.repository.update(card, F("holder").set("Cid")))
    await getattr(cards.repository, put)(card)
    now = await cards.stored()
    assert (now["uses"], now["marks"], now["holder"]) == (3, ["use 1", "use 2", "use 3"], "Cid")


async def test_what_a_hook_waits_for_is_no_change_and_what_is_assigned_meanwhile_is(client: dynamoxy.Client) -> None:
    cards = Cards(client, Card)
    card = await cards.loaded(Card)
    await cards.cut_call(cards.repository.update(card, F("uses").add(1)))
    runs: list[Any] = []

    async def assign(seen: Any, _: HookContext) -> None:
        runs.append(seen)
        if len(runs) == 2:  # on the item that was found: another task changes the instance now
            await asyncio.sleep(0)
            card.holder = "Eve"

    client.hooks.add("before_save", assign, model=Card)
    await cards.repository.save(card)
    assert runs[0] is card
    assert runs[1] is not card
    assert (await cards.stored())["holder"] == "Ada"
    assert (card.holder, card.uses) == ("Eve", 1)
    await cards.repository.save(card)
    now = await cards.stored()
    assert (now["holder"], now["search"], now["uses"]) == ("Eve", "eve", 1)


@pytest.mark.parametrize("model", [Card, PydanticCard])
async def test_a_hook_finds_the_attributes_of_the_instance_that_are_no_fields(
    client: dynamoxy.Client, model: type[Any]
) -> None:
    cards = Cards(client, model)
    card = await cards.loaded(model)
    card.__dict__["actor"] = "Grace"
    seen: list[str] = []
    client.hooks.add("before_save", lambda one, _: seen.append(vars(one)["actor"]), model=model)
    await cards.cut_call(cards.repository.update(card, F("uses").add(1)))
    await cards.repository.save(card)
    assert seen == ["Grace", "Grace"]
    assert (await cards.stored())["uses"] == 1


@EACH_MODEL
@pytest.mark.parametrize("then", ["update", "patch", "transaction"])
@pytest.mark.parametrize("when", ["after", "before"])
@pytest.mark.parametrize("put", ["save", "put", "batch_put", "writer"])
async def test_an_answer_does_not_leave_what_the_hooks_of_a_cut_put_made(
    client: dynamoxy.Client, model: type[Any], put: str, when: str, then: str
) -> None:
    """The instance holds what the application gave it, not the encrypted text: stored by then, or still a change."""
    cards = Cards(client, model)
    repository = cards.repository
    card = await cards.loaded(model)
    card.number = "5678"

    async def write() -> None:
        async with client.batch_writer() as batch:
            await batch.put(card)

    calls: dict[str, Any] = {
        "save": lambda: repository.save(card),
        "put": lambda: repository.put(card),
        "batch_put": lambda: repository.batch_put([card]),
        "writer": write,
    }
    await cards.cut_call(calls[put](), when)
    if model is VersionedCard and when == "after" and (put in ("batch_put", "writer") or then == "transaction"):
        return  # which checks the version: another one is stored
    if then == "update":
        await repository.update(card, F("uses").add(1))
    elif then == "patch":
        await repository.patch(card, {"uses": 1}, fields=["uses"])
    else:
        async with client.transaction() as tx:
            tx.update(card, dynamoxy.attr(model.uses).add(1))
    assert (card.number, card.uses) == ("5678", 1)
    assert (await cards.stored())["number"] == ("#8765" if when == "after" else "#4321")
    await repository.save(card)
    assert card.number == "5678"
    item = await cards.stored()
    assert (item["number"], item["uses"]) == ("#8765", 1)


class Trimmed(dynamoxy.Model, table="trimmed-names"):
    """Its hook tidies the name after each update, also one that was assigned and not saved yet."""

    user_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    name: dynamoxy.Attr[str] = dynamoxy.field(default="")
    logins: dynamoxy.Attr[int] = dynamoxy.field(default=0)

    @dynamoxy.after_update
    def trim(self) -> None:
        self.name = self.name.strip()


async def test_a_hook_after_a_write_leaves_an_unsaved_value_a_change(client: dynamoxy.Client) -> None:
    """The hook's value counted as read from the item: the next update took it back, and no ``save()`` stored it."""
    await client.create_tables(Trimmed)
    users = client.model(Trimmed)
    user = await users.create(Trimmed(user_id="u1", name="ada"))
    user.name = " Ada "
    for logins in (1, 2):
        await users.update(user, Trimmed.logins.add(1))
        assert (user.name, user.logins) == ("Ada", logins)
    await users.save(user)
    assert (await users.get_or_raise(Trimmed.user_id.eq("u1"), consistent=True)).name == "Ada"


class Owned(dynamoxy.Model, table="owned-by-the-first"):
    row_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    name: dynamoxy.Attr[str] = dynamoxy.field(default="")
    owner: dynamoxy.Attr[str] = dynamoxy.field(default="")
    count: dynamoxy.Attr[int] = dynamoxy.field(default=0)
    times: dynamoxy.Attr[list[dt.datetime]] = dynamoxy.field(default_factory=list)


async def cut_after_a_put(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
    await call_next(request)
    raise asyncio.CancelledError


async def test_the_hooks_of_a_repeated_create_are_told_of_a_create(client: dynamoxy.Client) -> None:
    """Told of a ``save()``, a hook that sets a field of new items only left what it had made of the older value."""
    await client.create_tables(Owned)
    rows, told = client.model(Owned), []

    @client.hook("before_save", Owned)
    def own(row: Owned, context: dynamoxy.HookContext) -> None:
        if context.operation == "create":
            row.owner = f"owner of {row.name}"

    @client.hook("after_save", Owned)
    def tell(row: Owned, context: dynamoxy.HookContext) -> None:
        told.append(context.operation)

    row = Owned(row_id="1", name="Ada")
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await rows.create(row)
    remove()
    row.name = "Bob"
    await rows.create(row)
    stored = await rows.get_or_raise(Owned.row_id.eq("1"), consistent=True)
    assert (stored.name, stored.owner, told) == ("Bob", "owner of Bob", ["create"])


async def test_a_value_that_cannot_be_stored_does_not_fail_the_update_of_another_field(client: dynamoxy.Client) -> None:
    """Of a list that the hook of a cut put had changed: the update was applied, and raised an ``AttributeError``."""
    await client.create_tables(Owned)
    rows = client.model(Owned)

    @client.hook("before_save", Owned)
    def stamp(row: Owned, _: dynamoxy.HookContext) -> None:
        row.times.append(dt.datetime(2026, 1, 1, tzinfo=dt.UTC))

    row = await rows.create(Owned(row_id="1"))
    remove = client.use(cut_after_a_put)
    row.name = "Ada"
    with pytest.raises(asyncio.CancelledError):
        await rows.save(row)
    remove()
    wrong: Any = "x"
    row.times.append(wrong)
    await rows.update(row, Owned.count.add(1))
    assert (row.count, row.times[-1]) == (1, "x")
    with pytest.raises(dynamoxy.ValidationError, match="times"):
        dynamoxy.changes(row)


class Vault(dynamoxy.Model, table="vaults"):
    """Its hooks open a stored value into an attribute that is no field, and seal that again."""

    row_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    sealed: dynamoxy.Attr[str] = dynamoxy.field(default="")
    count: dynamoxy.Attr[int] = dynamoxy.field(default=0)

    @dynamoxy.after_load
    def open(self) -> None:
        vars(self)["secret"] = self.sealed.removeprefix("sealed:")

    @dynamoxy.before_save
    def seal(self) -> None:
        self.sealed = f"sealed:{vars(self).pop('secret')}"


class PydanticVault(dynamoxy.PydanticModel, table="pydantic-vaults"):
    row_id: Annotated[str, dynamoxy.PartitionKey()]
    sealed: str = ""
    count: int = 0
    _secret: str = ""

    @dynamoxy.after_load
    def open(self) -> None:
        self._secret = self.sealed.removeprefix("sealed:")

    @dynamoxy.before_save
    def seal(self) -> None:
        self.sealed, self._secret = f"sealed:{self._secret}", ""


@pytest.mark.parametrize("model", [Vault, PydanticVault])
@pytest.mark.parametrize("cut", ["of another field", "of the sealed value"])
@pytest.mark.parametrize("assigned", [True, False])
async def test_the_hooks_see_an_attribute_as_it_was_assigned(
    client: dynamoxy.Client, model: Any, cut: str, assigned: bool
) -> None:
    """It was sealed as loaded, and the ``save()`` lost what was assigned: a hook made it part of a field."""
    await client.create_tables(model)
    rows = client.model(model)
    name = "secret" if model is Vault else "_secret"
    first = model(row_id="1")
    (vars(first) if model is Vault else first.__pydantic_private__)[name] = "old"
    await rows.create(first)
    row = await rows.get_or_raise(model.row_id.eq("1"), consistent=True)
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await rows.update(row, model.count.add(1) if cut == "of another field" else model.sealed.set("sealed:cut"))
    remove()
    if assigned:
        (vars(row) if model is Vault else row.__pydantic_private__)[name] = "new"
    await rows.save(row)
    stored = await rows.table.get({"row_id": "1"}, consistent=True)
    assert stored is not None
    expected = "new" if assigned else ("old" if cut == "of another field" else "cut")
    assert (stored["sealed"], stored["count"]) == (f"sealed:{expected}", int(cut == "of another field"))


class Parsed:
    """What a text says, without an ``__eq__``."""

    def __init__(self, text: str) -> None:
        self.codec = Marker()  # a helper that holds nothing
        self.parts = [Part(part) for part in text.split(",")]
        self.whole = self  # as a tree refers to its root

    def text(self) -> str:
        return ",".join(part.text for part in self.parts)


class Part:
    __slots__ = ("__weakref__", "text")

    def __init__(self, text: str) -> None:
        self.text = text


class Parsing(dynamoxy.Model, table="parsed-notes"):
    row_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    raw: dynamoxy.Attr[str] = dynamoxy.field(default="")

    @dynamoxy.after_load
    @dynamoxy.after_save
    def parse(self) -> None:
        vars(self)["parsed"] = Parsed(self.raw)

    @dynamoxy.before_save
    def write(self) -> None:
        if "parsed" in vars(self):
            self.raw = vars(self)["parsed"].text()


@pytest.mark.parametrize("change", ["nothing", "in place", "in place, further on", "another"])
async def test_an_object_that_a_hook_made_of_the_item_undoes_no_cut_update(
    client: dynamoxy.Client, change: str
) -> None:
    """Such an object is equal to no other: made of the older item, it was taken for one that was assigned."""
    await client.create_tables(Parsing)
    rows = client.model(Parsing)
    await rows.create(Parsing(row_id="1", raw="a,b"))
    row = await rows.get_or_raise(Parsing.row_id.eq("1"), consistent=True)
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await rows.update(row, Parsing.raw.set("a,b,c"))
    remove()
    if change.startswith("in place"):
        vars(row)["parsed"].parts[-1 if "further" in change else 0].text = "c"
    elif change == "another":
        vars(row)["parsed"] = Parsed("c")
    await rows.save(row)
    expected = {"nothing": "a,b,c", "in place": "c,b", "in place, further on": "a,c", "another": "c"}[change]
    assert (await rows.get_or_raise(Parsing.row_id.eq("1"), consistent=True)).raw == expected


class Named(str):
    """A text with an attribute of its own."""

    def __init__(self, _: str) -> None:
        self.kind = "name"


@dataclasses.dataclass
class Holder:
    parsed: Any


class Pair(NamedTuple):
    parsed: Any
    text: Any


class Tree(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)
    parsed: Any


class Marker:
    pass


class Choice(enum.Enum):
    """Its members are what they are, whatever they hold."""

    KEEP = object()
    CLEAR = object()  # noqa: PIE796 - another one


class Picky:
    """Says that two are never equal, and holds nothing else that tells them apart."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __eq__(self, other: object) -> bool:
        return self is other

    __hash__ = None  # type: ignore[assignment]


class FailedError(Exception):
    kind = "failed"


class Rows(list[Any]):
    pass


def test_a_marker_is_itself_only() -> None:
    """The members of an enum are the same in two reads of the item, and what a hook makes for each read is not."""

    def given(value: Any, make: Callable[[], Any]) -> bool:
        return _is_given("name", value, {"name": make()}, {"name": make()})

    keep, clear = object(), Marker()
    for one, another in ((Choice.KEEP, Choice.CLEAR), (keep, object()), (clear, Marker()), (len, max)):
        for wrap in (lambda each: each, lambda each: [each], lambda each: Pair(Parsed("x"), each), Holder):
            assert given(wrap(one), functools.partial(wrap, one))
            assert not given(wrap(another), functools.partial(wrap, one)), (wrap, one)
    assert given(Marker(), Marker)
    assert given([object()], lambda: [object()])
    assert not _is_given("name", 1, {}, {})


class Node:
    """Of a tree, which knows its parent and holds a helper that holds nothing."""

    def __init__(self, parent: Any, children: Sequence[Any] = ()) -> None:
        self.parent, self.children, self.codec = parent, children, Marker()


@dataclasses.dataclass
class Leaf:
    parent: Any = dataclasses.field(repr=False)
    text: Any
    codec: Marker = dataclasses.field(default_factory=Marker)


def grown(seed: int, text: str, choice: Any = Choice.KEEP) -> Any:
    """An object of objects of many kinds, the same ones for each ``seed``, that holds the ``text`` once."""
    draw = random.Random(seed)
    root = Node(None)
    value: Any = text
    for _ in range(draw.randint(1, 6)):
        makes: Any = (lambda: 1, Marker, lambda: choice, lambda: root, lambda: Parsed("p"), lambda: Leaf(root, 2))
        wraps: Any = (
            lambda one, beside: [beside, one],
            lambda one, beside: {"a": beside, "b": one},
            lambda one, beside: Leaf(root, (one, beside)),
            lambda one, beside: Pair(one, beside),
            lambda one, beside: Rows([one, beside]),
            lambda one, beside: Node(root, [beside, one]),
            lambda one, beside: collections.deque([beside, one]),
            lambda one, beside: Tree.model_construct(parsed=[beside, one]),
        )
        value = draw.choice(wraps)(value, draw.choice(makes)())
    root.children = [value, choice]
    return draw.choice((root, value, {"root": root}, [value, root]))


def test_objects_of_objects_are_told_apart() -> None:
    for seed in range(3000):
        reads = {"name": grown(seed, "a")}, {"name": grown(seed, "a")}
        assert _is_given("name", grown(seed, "a"), *reads), f"grown({seed}) is what the item gives"
        assert not _is_given("name", grown(seed, "b"), *reads), f"grown({seed}) with another text was assigned"
        if isinstance(grown(seed, "a"), Node):
            assert not _is_given("name", grown(seed, "a", Choice.CLEAR), *reads), f"grown({seed}) has another marker"


@pytest.mark.parametrize(
    ("make", "says"),
    [
        (Parsed, True),
        (Named, True),
        (lambda text: Holder(Parsed(text)), True),
        (lambda text: {"parsed": [Parsed(text)]}, True),
        (lambda text: Rows([text]), True),
        (set, True),
        (FailedError, True),
        (Decimal, True),
        (lambda text: Pair(Parsed(text), "x"), True),
        (lambda text: Pair(Parsed("x"), text), True),
        (lambda text: collections.defaultdict(list, parsed=[Parsed(text)]), True),
        (lambda text: collections.deque([Parsed(text)]), True),
        (lambda text: Rows([Parsed(text)]), True),
        (lambda text: Tree(parsed=Parsed(text)), True),
        (Picky, False),
        (lambda _: threading.Lock(), False),
        (lambda _: lambda: None, False),
    ],
)
def test_objects_are_told_apart_by_what_they_hold(make: Any, says: bool) -> None:
    """What cannot be told is taken for another object: one that was assigned."""
    texts = ["1", "2", "12"] if make in (Decimal, set) else ["a,b", "a,c", "a,b,c", "c,b"]
    for one in texts:
        for other in texts:
            alike = _is_given("name", make(one), {"name": make(other)}, {"name": make(other)})
            assert alike == (says and one == other), (one, other)
