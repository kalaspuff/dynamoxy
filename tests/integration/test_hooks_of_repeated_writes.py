"""``before_save`` hooks see what a put stores, also when it is made again on the item of an earlier write (ADR 0066).

A ``save()`` or ``put()`` finds an earlier write of its instance that was cut, and is made on the item which that one
left. Its hooks run on that item with the application's changes: they encrypt it again, and make its fields from it.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import Annotated, Any

import pydantic
import pytest
from pydantic import Field

import dynamoxy
from dynamoxy import Attr, F, HookContext, Model, PartitionKey, PydanticModel, field, partition_key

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
@pytest.mark.parametrize("first", ["patch", "update", "nothing"])
@pytest.mark.parametrize("failure", ["throttled", "the second throttled", "the second cut", "hook", "invalid", "key"])
async def test_a_put_that_is_not_made_leaves_nothing_of_its_hooks(
    client: dynamoxy.Client, model: type[Any], put: str, first: str, failure: str
) -> None:
    """The next one took what they had made of the older values for assigned, and undid the cut ``patch()``."""
    cards = Cards(client, model)
    card = await cards.loaded(model)
    puts, fails = 0, True

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal puts
        puts += request.operation == "PutItem"
        if fails and request.operation == "PutItem" and puts == (2 if "second" in failure else 1):
            if failure == "the second cut":
                raise asyncio.CancelledError
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    def spoil(one: Any, _: HookContext) -> None:
        vars(one)["draft"] = "of the hook"
        if not fails:
            return
        if failure == "hook":
            raise RuntimeError("the hook's")
        if failure == "invalid":
            one.uses = "many"
        elif failure == "key":
            one.id = ""

    client.hooks.add("before_save", spoil, model=model)
    if first == "patch":
        change = {"number": "5678", "holder": "Bob"}
        # (Its hooks run on another instance.)
        fails = False
        await cards.cut_call(cards.repository.patch(card, change, fields=["number", "holder"]))
        fails = True
    elif first == "update":
        await cards.cut_call(cards.repository.update(card, F("uses").add(1)))
    client.use(fail)
    puts = 0
    card.marks.append("mine")
    held = {name: getattr(card, name) for name in ("id", "number", "holder", "search", "uses")}
    if first != "nothing" or "second" not in failure:
        with pytest.raises((dynamoxy.DynamoxyError, RuntimeError, asyncio.CancelledError, ValueError)):
            await getattr(cards.repository, put)(card)
        assert {name: getattr(card, name) for name in held} == held
        assert "draft" not in vars(card)
        assert card.marks == ["mine"]
    fails = False
    await getattr(cards.repository, put)(card)
    item = await cards.stored()
    number, search = ("#8765", "bob") if first == "patch" else ("#4321", "ada")
    assert (item["number"], item["search"], item["marks"]) == (number, search, ["mine"])
    assert item.get("uses", 0) == int(first == "update")
    assert card.number == opened(number)


def opened(number: str) -> str:
    return number[:0:-1]


@pytest.mark.parametrize("model", [Card, PydanticCard])
@pytest.mark.parametrize("failure", ["canceled", "throttled", "a later step", "after"])
async def test_a_transaction_that_is_not_made_leaves_nothing_of_the_hooks(
    client: dynamoxy.Client, model: type[Any], failure: str
) -> None:
    cards = Cards(client, model)
    card = await cards.loaded(model)
    card.number = "5678"

    async def throttle(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        raise dynamoxy.ThrottlingError("too many")

    if failure == "throttled":
        client.use(throttle)
    if failure == "after":  # it was made: what the instance holds is what is stored

        def raising(_: Any, __: HookContext) -> None:
            raise RuntimeError("the hook's")

        client.hooks.add("after_save", raising, model=model)
    tx = client.transaction()
    tx.put(card, condition=dynamoxy.attr(model.uses) == 9 if failure == "canceled" else None)
    if failure == "a later step":
        tx.put(model(id=""))
    with pytest.raises((dynamoxy.DynamoxyError, RuntimeError, ValueError)):
        await tx.commit()
    assert card.number == "5678"
    if failure != "throttled":
        assert (await cards.stored())["number"] == ("#8765" if failure == "after" else "#4321")


class Sealing(Model, table="sealing-cards"):
    """Its hook seals what it finds, also a second time."""

    id: Attr[str] = partition_key()
    number: Attr[str] = field(default="")
    email: Attr[str] = field(default="", unique=True)


class PlainSealing(Model, table="sealing-cards-without-guards"):
    id: Attr[str] = partition_key()
    number: Attr[str] = field(default="")


def seal(card: Any, _: HookContext) -> None:
    card.number = f"sealed({card.number})"


@pytest.mark.parametrize("how", ["save", "put", "transaction"])
async def test_a_read_that_fails_while_a_put_is_planned_leaves_nothing_of_its_hooks(
    client: dynamoxy.Client, how: str
) -> None:
    await client.create_tables(Sealing)
    client.hooks.add("before_save", seal, model=Sealing)
    cards = client.model(Sealing)
    card = Sealing(id="1", number="1234", email="a@example.com")

    async def throttle(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        raise dynamoxy.ThrottlingError("too many")

    async def write() -> None:
        if how == "transaction":
            async with client.transaction() as tx:
                tx.put(card)
        else:
            await getattr(cards, how)(card)

    remove = client.use(throttle)
    with pytest.raises(dynamoxy.ThrottlingError):
        await write()
    assert card.number == "1234"
    remove()
    await write()
    item = await cards.table.get(ID, consistent=True)
    assert item is not None
    assert item["number"] == "sealed(1234)"


@pytest.mark.parametrize("how", ["batch_put", "writer"])
@pytest.mark.parametrize("failure", ["throttled", "invalid"])
async def test_a_batch_that_fails_leaves_nothing_of_the_hooks(client: dynamoxy.Client, how: str, failure: str) -> None:
    await client.create_tables(PlainSealing)
    client.hooks.add("before_save", seal, model=PlainSealing)
    cards = client.model(PlainSealing)
    one, other = (PlainSealing(id=name, number=name * 4) for name in ("1", "2"))
    fails = True

    def spoil(card: Any, _: HookContext) -> None:
        if fails and card is other and failure == "invalid":
            card.id = ""

    client.hooks.add("before_save", spoil, model=PlainSealing)

    async def throttle(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if fails and failure == "throttled":
            left = request.params["requests"][1:]
            request.params["requests"] = request.params["requests"][:1]
            response = await call_next(request)
            response.output["unprocessed"] = left
            return response
        return await call_next(request)

    async def write(*each: PlainSealing) -> None:
        if how == "batch_put":
            await cards.batch_put(each)
            return
        writer = client.batch_writer()
        for card in each:
            await writer.put(card)
        await writer.flush()

    client.use(throttle)
    with pytest.raises((dynamoxy.DynamoxyError, ValueError)):
        await write(one, other)
    assert (other.id, other.number) == ("2", "2222")
    fails = False
    await write(other)
    item = await cards.table.get({"id": "2"}, consistent=True)
    assert item is not None
    assert item["number"] == "sealed(2222)"
    if how == "batch_put" and failure == "invalid":  # (A writer keeps the other in its queue.)
        assert one.number == "1111"
    if failure == "throttled":  # as far as the answer said, it was written
        assert one.number == "sealed(1111)"


@pytest.mark.parametrize("newer", ["refresh", "update"])
@pytest.mark.parametrize("when", ["hook", "request"])
async def test_a_failed_put_puts_no_older_value_over_what_another_task_read(
    client: dynamoxy.Client, newer: str, when: str
) -> None:
    cards = Cards(client, Card)
    card = await cards.loaded(Card)
    other = await cards.repository.get_or_raise(Card.id.eq("1"), consistent=True)
    fails = True

    async def renew() -> None:
        if newer == "refresh":
            await cards.repository.update(other, Card.holder.set("Grace"))
            await cards.repository.refresh(card)
        else:
            await cards.repository.update(card, Card.holder.set("Grace"))

    async def wait(one: Any, _: HookContext) -> None:
        if fails and when == "hook" and one is card:
            await asyncio.create_task(renew())

    async def throttle(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if fails and request.operation == "PutItem":
            if when == "request":
                await asyncio.create_task(renew())
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    client.hooks.add("before_save", wait, model=Card)
    client.use(throttle)
    with pytest.raises(dynamoxy.ThrottlingError):
        await cards.repository.save(card)
    assert card.holder == "Grace"
    fails = False
    await cards.repository.save(card)
    assert (await cards.stored())["holder"] == "Grace"


@pytest.mark.parametrize("model", [Card, PydanticCard])
@pytest.mark.parametrize("answered", ["save", "put", "batch_put", "transaction"])
@pytest.mark.parametrize("first", ["the answer", "the failure"])
@PUTS
async def test_a_failed_put_takes_nothing_from_an_answered_one(
    client: dynamoxy.Client, model: type[Any], put: str, answered: str, first: str
) -> None:
    """Another task's write of the instance stored what the hook had made: the next one made and stored another."""
    cards = Cards(client, model)
    card = await cards.loaded(model)
    made = iter(("first", "second"))

    def number(one: Any, _: HookContext) -> None:
        one.search = "made"
        if not one.marks:
            one.marks.append(next(made))

    client.hooks.add("before_save", number, model=model)
    arrived, goes_on = asyncio.Event(), asyncio.Event()

    async def hold(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "PutItem" and not arrived.is_set():
            arrived.set()
            await goes_on.wait()
            raise dynamoxy.ThrottlingError("too many")
        if request.operation != "GetItem" and first == "the failure" and not late.done():
            goes_on.set()
            await asyncio.wait([late])
        return await call_next(request)

    client.use(hold)
    late = asyncio.create_task(getattr(cards.repository, put)(card))
    await arrived.wait()
    if answered == "batch_put":
        await cards.repository.batch_put([card])
    elif answered == "transaction":
        async with client.transaction() as tx:
            tx.put(card)
    else:
        await getattr(cards.repository, answered)(card)
    goes_on.set()
    with pytest.raises(dynamoxy.ThrottlingError):
        await late
    assert card.marks == ["first"]
    await cards.repository.save(card)
    assert (await cards.stored())["marks"] == ["first"]


@pytest.mark.parametrize("model", [Card, PydanticCard])
@pytest.mark.parametrize("order", [(0, 1), (1, 0)], ids=["the first fails first", "the second fails first"])
@pytest.mark.parametrize("within", ["the request", "the hooks"])
async def test_two_puts_at_once_that_fail_leave_nothing_of_their_hooks(
    client: dynamoxy.Client, model: type[Any], order: tuple[int, int], within: str
) -> None:
    """The second seals nothing, as the first did: once both had failed, the next one undid the cut ``patch()``."""
    cards = Cards(client, model)
    card = await cards.loaded(model)
    await cards.cut_call(cards.repository.patch(card, {"number": "5678"}, fields=["number"]))
    tasks: list[asyncio.Task[Any]] = []
    goes_on, waits = [asyncio.Event(), asyncio.Event()], [asyncio.Event(), asyncio.Event()]
    fails = True

    async def wait() -> None:
        task = asyncio.current_task()
        if fails and task in tasks:
            waits[tasks.index(task)].set()
            await goes_on[tasks.index(task)].wait()

    async def slow(one: Any, _: HookContext) -> None:
        if within == "the hooks":
            await wait()

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if fails and request.operation == "PutItem":
            if within == "the request":
                await wait()
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    client.hooks.add("before_save", slow, model=model)
    client.use(fail)
    for each in waits:
        tasks.append(asyncio.create_task(cards.repository.put(card)))
        await each.wait()
    for each in order:
        goes_on[each].set()
        with pytest.raises(dynamoxy.ThrottlingError):
            await tasks[each]
    assert card.number == "1234"
    fails = False
    card.marks.append("mine")
    await cards.repository.save(card)
    item = await cards.stored()
    assert (item["number"], item["marks"]) == ("#8765", ["mine"])


async def test_a_put_that_waits_in_its_hooks_keeps_what_those_of_a_failed_one_made(client: dynamoxy.Client) -> None:
    """The first one's failure opened the number again, behind the hook of the second one that had seen it sealed."""
    cards = Cards(client, Card)
    card = await cards.loaded(Card)
    card.number = "5678"
    waits, goes_on, arrived, fail = (asyncio.Event() for _ in range(4))

    async def slow(one: Any, _: HookContext) -> None:
        if arrived.is_set():
            waits.set()
            await goes_on.wait()

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "PutItem" and not arrived.is_set():
            arrived.set()
            await fail.wait()
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    client.hooks.add("before_save", slow, model=Card)
    client.use(middleware)
    first = asyncio.create_task(cards.repository.put(card))
    await arrived.wait()
    second = asyncio.create_task(cards.repository.put(card))
    await waits.wait()
    fail.set()
    with pytest.raises(dynamoxy.ThrottlingError):
        await first
    goes_on.set()
    await second
    assert (await cards.stored())["number"] == "#8765"
    assert card.number == "5678"


async def test_a_put_called_first_keeps_what_the_hook_of_a_later_one_that_failed_made(
    client: dynamoxy.Client,
) -> None:
    """It found the number sealed by the later one, whose failure opened it while the first was in its next hook."""
    await client.create_tables(Card)
    tasks: list[asyncio.Task[Any]] = []
    waits, sealed, failed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def before(_: Any, __: HookContext) -> None:
        if asyncio.current_task() is tasks[0]:
            waits.set()
            await sealed.wait()

    async def behind(_: Any, __: HookContext) -> None:
        if asyncio.current_task() is tasks[0]:
            goes_on.set()
            await failed.wait()

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "PutItem" and asyncio.current_task() is tasks[-1] is not tasks[0]:
            sealed.set()
            await goes_on.wait()
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    goes_on = asyncio.Event()
    for hook in (before, encrypt, behind):
        client.hooks.add("before_save", hook, model=Card)
    client.hooks.add("after_save", decrypt, model=Card)
    client.use(fail)
    cards, card = client.model(Card), Card(id="1", number="5678")
    tasks.append(asyncio.create_task(cards.put(card)))
    await waits.wait()
    tasks.append(asyncio.create_task(cards.put(card)))
    with pytest.raises(dynamoxy.ThrottlingError):
        await tasks[1]
    failed.set()
    await tasks[0]
    item = await cards.table.get(ID, consistent=True)
    assert item is not None
    assert (item["number"], card.number) == ("#8765", "5678")


@pytest.mark.parametrize("late", ["save", "put"])
@pytest.mark.parametrize("counts", ["before it waits", "after it waited"])
@PUTS
async def test_a_put_whose_hooks_ran_longer_than_those_of_a_cut_one_counts_once(
    client: dynamoxy.Client, late: str, put: str, counts: str
) -> None:
    """Made again on the item that the cut one left, it counted from what its hook had made the first time."""
    cards = Cards(client, VersionedCard)
    card = await cards.loaded(VersionedCard)
    tasks: list[asyncio.Task[Any]] = []
    waits, goes_on = asyncio.Event(), asyncio.Event()

    async def count(one: Any, _: HookContext) -> None:
        one.uses += counts == "before it waits"
        if tasks and asyncio.current_task() is tasks[0] and not goes_on.is_set():
            waits.set()
            await goes_on.wait()
        one.uses += counts == "after it waited"

    client.hooks.add("before_save", count, model=VersionedCard)
    tasks.append(asyncio.create_task(getattr(cards.repository, late)(card)))
    await waits.wait()
    await cards.cut_call(getattr(cards.repository, put)(card))
    goes_on.set()
    await tasks[0]
    assert (await cards.stored())["uses"] == card.uses == 2


@pytest.mark.parametrize("failure", ["throttled", "hook", "throttled later"])
@pytest.mark.parametrize("late", ["save", "put"])
@PUTS
async def test_a_put_that_fails_after_a_cut_one_keeps_what_the_hook_of_that_one_made(
    client: dynamoxy.Client, late: str, put: str, failure: str
) -> None:
    """The cut one may have stored a token that its hook makes once: the next ``save()`` stored a second one."""
    cards = Cards(client, Card)
    card = await cards.loaded(Card)
    tasks: list[asyncio.Task[Any]] = []
    waits, goes_on, sent, cut = asyncio.Event(), asyncio.Event(), asyncio.Event(), asyncio.Event()
    made: list[str] = []

    async def token(one: Any, _: HookContext) -> None:
        if tasks and asyncio.current_task() is tasks[0]:
            waits.set()
            await goes_on.wait()
            if failure == "hook":
                raise dynamoxy.ThrottlingError("the hook's")
        if not one.marks:
            made.append(f"token {len(made)}")
            one.marks.append(made[-1])

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "PutItem" and asyncio.current_task() is tasks[0]:
            sent.set()
            await cut.wait()
            raise dynamoxy.ThrottlingError("too many")
        if request.operation == "PutItem" and failure == "throttled later" and not cut.is_set():
            goes_on.set()  # the hooks of the first one end before this one is cut
            await sent.wait()
        return await call_next(request)

    client.hooks.add("before_save", token, model=Card)
    client.use(fail)
    tasks.append(asyncio.create_task(getattr(cards.repository, late)(card)))
    await waits.wait()
    await cards.cut_call(getattr(cards.repository, put)(card))
    cut.set()
    goes_on.set()
    with pytest.raises(dynamoxy.ThrottlingError):
        await tasks[0]
    assert (await cards.stored())["marks"] == card.marks == ["token 0"]
    await getattr(cards.repository, put)(card)
    assert (await cards.stored())["marks"] == card.marks == ["token 0"]


@EACH_MODEL
@PUTS
@pytest.mark.parametrize("earlier", ["none", "cut before", "cut meanwhile"])
@pytest.mark.parametrize("failure", ["none", "throttled", "hook", "hook cut"])
async def test_what_is_assigned_while_a_hook_waits_is_stored(
    client: dynamoxy.Client, model: type[Any], put: str, earlier: str, failure: str
) -> None:
    """It counted as the hook's: made again on the item of a cut one, the put left it out, and a failed one undid it."""
    cards = Cards(client, model)
    card = await cards.loaded(model)
    tasks: list[asyncio.Task[Any]] = []
    waits, goes_on = asyncio.Event(), asyncio.Event()

    async def wait(one: Any, _: HookContext) -> None:
        if tasks and asyncio.current_task() is tasks[0] and not goes_on.is_set():
            one.uses += 1
            waits.set()
            await goes_on.wait()
            if failure == "hook":
                raise dynamoxy.ThrottlingError("the hook's")

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        first = bool(tasks) and asyncio.current_task() is tasks[0]
        if failure == "throttled" and request.operation == "PutItem" and first:
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    client.hooks.add("before_save", wait, model=model)
    client.use(fail)
    card.marks.append("first")
    if earlier == "cut before":
        await cards.cut_call(getattr(cards.repository, put)(card))
    tasks.append(asyncio.create_task(getattr(cards.repository, put)(card)))
    await waits.wait()
    if earlier == "cut meanwhile":
        await cards.cut_call(getattr(cards.repository, put)(card))
    card.holder = "Bob"
    card.marks.append("second")
    vars(card)["draft"] = "mine"
    if failure == "hook cut":
        tasks[0].cancel()
    goes_on.set()
    if failure == "none":
        await tasks[0]
    else:
        with pytest.raises(asyncio.CancelledError if failure == "hook cut" else dynamoxy.ThrottlingError):
            await tasks[0]
        assert (card.holder, card.marks) == ("Bob", ["first", "second"])
        if earlier != "cut meanwhile":
            assert card.uses == 0
        await getattr(cards.repository, put)(card)
    item = await cards.stored()
    assert (item["holder"], item["marks"]) == ("Bob", ["first", "second"])
    if failure != "none":  # else the hook that makes it had run
        assert item["search"] == "bob"
    assert (card.holder, card.marks, vars(card)["draft"]) == ("Bob", ["first", "second"], "mine")


@EACH_MODEL
@PUTS
@pytest.mark.parametrize("ends", ["the later first", "the earlier first"])
@pytest.mark.parametrize("waits", ["one", "both"])
async def test_two_puts_that_fail_put_back_what_both_hooks_made(
    client: dynamoxy.Client, model: type[Any], put: str, ends: str, waits: str
) -> None:
    """The later one's hook changed the field while the first one's waited, which had changed it before."""
    cards = Cards(client, model)
    card = await cards.loaded(model)
    vars(card)["draft"] = "mine"
    tasks: list[asyncio.Task[Any]] = []
    waiting, goes_on = [asyncio.Event(), asyncio.Event()], [asyncio.Event(), asyncio.Event()]

    async def count(one: Any, _: HookContext) -> None:
        if len(tasks) != 2 or goes_on[1].is_set() is goes_on[0].is_set() is True:
            return
        at = tasks.index(asyncio.current_task())  # type: ignore[arg-type]
        one.uses += 1
        one.marks.append(f"hook {at}")
        vars(one)["draft"] = f"hook {at}"
        waiting[at].set()
        if at == 0 or waits == "both":
            await goes_on[at].wait()

    async def call(at: int) -> None:
        if at:
            await waiting[0].wait()
        await getattr(cards.repository, put)(card)

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "PutItem" and tasks:
            raise dynamoxy.ThrottlingError("too many")
        return await call_next(request)

    client.hooks.add("before_save", count, model=model)
    client.use(fail)
    tasks += [asyncio.create_task(call(at)) for at in (0, 1)]
    await waiting[1].wait()
    for at in (1, 0) if ends == "the later first" else (0, 1):
        goes_on[at].set()
        with pytest.raises(dynamoxy.ThrottlingError):
            await tasks[at]
    assert (card.uses, card.marks, card.number, vars(card)["draft"]) == (0, [], "1234", "mine")


async def test_many_puts_at_once_that_fail_leave_nothing_of_their_hooks(client: dynamoxy.Client) -> None:
    cards = Cards(client, Card)
    card = await cards.loaded(Card)
    goes_on = asyncio.Event()

    async def fail(_: dynamoxy.Request, __: dynamoxy.CallNext) -> dynamoxy.Response:
        await goes_on.wait()
        raise dynamoxy.ThrottlingError("too many")

    client.use(fail)
    puts = [asyncio.create_task(cards.repository.put(card)) for _ in range(12)]
    await asyncio.sleep(0)
    goes_on.set()
    for one in await asyncio.gather(*puts, return_exceptions=True):
        assert isinstance(one, dynamoxy.ThrottlingError)
    assert card.number == "1234"


@pytest.mark.parametrize("key", ["same", "another"])
async def test_a_batch_writer_that_gives_up_two_puts_of_an_instance_leaves_nothing_of_their_hooks(
    client: dynamoxy.Client, key: str
) -> None:
    await client.create_tables(Card)
    client.hooks.add("before_save", encrypt, model=Card)
    client.hooks.add("after_save", decrypt, model=Card)

    async def leave(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "BatchWriteItem":
            response.output["unprocessed"] = request.params["requests"]
        return response

    client.use(leave)
    card, writer = Card(id="1", number="1234"), client.batch_writer()
    await writer.put(card)
    if key == "another":
        card.id = "2"
    await writer.put(card)
    with pytest.raises(dynamoxy.UnprocessedItemsError):
        await writer.flush()
    assert card.number == "1234"


class Numbered(Model, table="numbered-cards"):
    id: Attr[str] = partition_key()
    number: Attr[str] = field(default="")


async def test_a_batch_writer_that_gives_up_an_instance_used_again_leaves_nothing_of_its_hooks(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Numbered)
    names, fails = iter("1222"), False

    def make(card: Any, _: HookContext) -> None:
        card.id, card.number = next(names), f"sealed({card.number})"

    async def leave(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if fails and request.operation == "BatchWriteItem":
            response.output["unprocessed"] = request.params["requests"]
        return response

    client.hooks.add("before_save", make, model=Numbered)
    client.use(leave)
    card, writer = Numbered(id="0", number="1"), client.batch_writer()
    await writer.put(card)
    await writer.flush()
    card.number, fails = "2", True
    await writer.put(card)
    with pytest.raises(dynamoxy.UnprocessedItemsError):
        await writer.flush()
    assert card.number == "2"
    fails = False
    await writer.put(card)
    await writer.flush()
    item = await client.model(Numbered).table.get({"id": "2"}, consistent=True)
    assert item is not None
    assert item["number"] == "sealed(2)"


class Digested(dynamoxy.PydanticModel, table="digested-notes"):
    """Its hook takes the one attribute that is no field."""

    model_config = pydantic.ConfigDict(extra="allow")
    row_id: Annotated[str, dynamoxy.PartitionKey()]
    digest: str = ""
    count: int = 0

    @dynamoxy.before_save
    def make(self) -> None:
        password = (self.__pydantic_extra__ or {}).pop("password", None)
        if password is not None:
            self.digest = f"digest of {password}"


async def test_a_hook_that_takes_an_extra_attribute_finds_it_again(client: dynamoxy.Client) -> None:
    await client.create_tables(Digested)
    rows = client.model(Digested)
    row = await rows.create(Digested(row_id="1"))
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await rows.update(row, F("count").add(1))
    remove()
    setattr(row, "password", "secret")  # noqa: B010 - no field, which type checkers refuse
    await rows.save(row)
    item = await rows.table.get({"row_id": "1"}, consistent=True)
    assert item is not None
    assert (item["digest"], item["count"]) == ("digest of secret", 1)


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


def hold(row: Any, value: Any) -> None:
    """Assigns the secret of a vault, which is no field."""
    if isinstance(row, Vault):
        vars(row)["secret"] = value
    else:
        row._secret = value


REFUSED = "which no field declares, differs from what the hooks made of the stored item"


@pytest.mark.parametrize("model", [Vault, PydanticVault])
@PUTS
@pytest.mark.parametrize("cut", ["of another field", "of the sealed value", "of a put"])
@pytest.mark.parametrize("assigned", [True, False])
async def test_a_hook_seals_what_was_assigned_or_the_put_is_refused(
    client: dynamoxy.Client, model: Any, put: str, cut: str, assigned: bool
) -> None:
    """An attribute that the load of the item gives as well, by a hook: it was sealed as loaded, and the other lost."""
    await client.create_tables(model)
    rows = client.model(model)
    first = model(row_id="1")
    hold(first, "old")
    await rows.create(first)
    row = await rows.get_or_raise(model.row_id.eq("1"), consistent=True)
    calls = {
        "of another field": lambda: rows.update(row, model.count.add(1)),
        "of the sealed value": lambda: rows.update(row, model.sealed.set("sealed:cut")),
        "of a put": lambda: rows.save(row),
    }
    if cut == "of a put":
        row.count = 1
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await calls[cut]()
    remove()
    if assigned or cut == "of a put":  # (whose hook took the secret)
        hold(row, "new")
    before = await rows.table.get({"row_id": "1"}, consistent=True)
    if cut == "of the sealed value" or (assigned and cut == "of another field"):
        for _ in range(2):
            with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=REFUSED):
                await getattr(rows, put)(row)
            assert await rows.table.get({"row_id": "1"}, consistent=True) == before
            hold(row, "new")
        await rows.refresh(row)
        hold(row, "new")
    await getattr(rows, put)(row)
    stored = await rows.table.get({"row_id": "1"}, consistent=True)
    assert stored is not None
    secret = "old" if cut == "of another field" and not assigned else "new"
    assert (stored["sealed"], stored.get("count", 0)) == (f"sealed:{secret}", int(cut != "of the sealed value"))


class Account(dynamoxy.PydanticModel, table="accounts-with-a-password"):
    """Its hook hashes a password, which nothing sets but the application."""

    row_id: Annotated[str, dynamoxy.PartitionKey()]
    hashed: str = ""
    count: int = 0
    _password: str | None = None

    @dynamoxy.before_save
    def hash(self) -> None:
        if self._password is not None:
            self.hashed, self._password = f"hash of {self._password}", None


class CheckedAccount(Account, table="accounts-that-a-validator-reads"):
    @pydantic.model_validator(mode="after")
    def forget(self) -> CheckedAccount:
        self._password = None
        return self


class StartedAccount(Account, table="accounts-that-start"):
    def model_post_init(self, context: Any, /) -> None:
        super().model_post_init(context)
        self._password = None


class MadeAccount(Account, table="accounts-with-an-init"):
    def __init__(self, **values: Any) -> None:
        super().__init__(**values)
        self._password = None


@PUTS
@pytest.mark.parametrize("model", [Account, CheckedAccount, StartedAccount, MadeAccount])
async def test_a_password_that_a_hook_hashes_is_not_lost(
    client: dynamoxy.Client, model: type[Account], put: str
) -> None:
    """Every load gives a private attribute its default: that is no other value, unless code of the model sets it."""
    await client.create_tables(model)
    rows = client.model(model)
    row = await rows.create(model(row_id="1"))
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await rows.update(row, F("count").add(1))
    remove()
    row._password = "pw"
    if model is not Account:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=REFUSED):
            await getattr(rows, put)(row)
        await rows.refresh(row)
        row._password = "pw"
    await getattr(rows, put)(row)
    stored = await rows.table.get({"row_id": "1"}, consistent=True)
    assert stored is not None
    assert (stored["hashed"], stored["count"]) == ("hash of pw", 1)


class Open(dynamoxy.PydanticModel, table="open-notes"):
    """Keeps what it is given beside its fields as pydantic does."""

    model_config = pydantic.ConfigDict(extra="allow")
    row_id: Annotated[str, dynamoxy.PartitionKey()]
    made: str = ""
    count: int = 0

    @dynamoxy.before_save
    def make(self) -> None:
        self.made = f"made by {(self.__pydantic_extra__ or {}).get('actor')}"


class OpenedByAHook(Open, table="opened-notes"):
    @dynamoxy.after_load
    def tell(self) -> None:
        self.actor = "loaded"


@PUTS
@pytest.mark.parametrize("cut", ["update", "put"])
@pytest.mark.parametrize("model", [Open, OpenedByAHook])
async def test_a_hook_finds_the_extra_attributes_of_pydantic(
    client: dynamoxy.Client, model: Any, cut: str, put: str
) -> None:
    await client.create_tables(model)
    rows = client.model(model)
    await rows.create(model(row_id="1"))
    row = await rows.get_or_raise(model.row_id.eq("1"), consistent=True)
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await (rows.update(row, F("count").add(1)) if cut == "update" else rows.save(row))
    remove()
    row.actor = "Grace"
    if model is OpenedByAHook and cut == "update":
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=f"actor, {REFUSED}"):
            await getattr(rows, put)(row)
        await rows.refresh(row)
        row.actor = "Grace"
    await getattr(rows, put)(row)
    stored = await rows.table.get({"row_id": "1"}, consistent=True)
    assert stored is not None
    assert (stored["made"], stored["count"]) == ("made by Grace", int(cut == "update"))


class Parsed:
    """What a text says, without an ``__eq__``."""

    def __init__(self, text: str) -> None:
        self.parts = text.split(",")


class ComparedParsed(Parsed):
    def __eq__(self, other: object) -> bool:
        return isinstance(other, Parsed) and self.parts == other.parts

    __hash__ = None  # type: ignore[assignment]


class FailingParsed(Parsed):
    """As an array of numpy, whose comparison has no single answer."""

    def __eq__(self, other: object) -> bool:
        raise ValueError("ambiguous")

    __hash__ = None  # type: ignore[assignment]


class Parsing(dynamoxy.Model, table="parsed-notes"):
    row_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    raw: dynamoxy.Attr[str] = dynamoxy.field(default="")
    count: dynamoxy.Attr[int] = dynamoxy.field(default=0)
    kind = Parsed

    @dynamoxy.after_load
    @dynamoxy.after_save
    def parse(self) -> None:
        vars(self)["parsed"] = self.kind(self.raw)

    @dynamoxy.before_save
    def write(self) -> None:
        if "parsed" in vars(self):
            self.raw = ",".join(vars(self)["parsed"].parts)


@pytest.mark.parametrize("kind", [Parsed, ComparedParsed, FailingParsed])
@pytest.mark.parametrize("cut", ["update", "update of another field", "put"])
@pytest.mark.parametrize("change", ["nothing", "in place", "another"])
async def test_an_object_that_a_hook_made_of_the_item_undoes_no_cut_update(
    client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch, kind: type[Parsed], cut: str, change: str
) -> None:
    """Nothing tells one that was made of the older item from one that was assigned: they are not equal."""
    monkeypatch.setattr(Parsing, "kind", kind)
    await client.create_tables(Parsing)
    rows = client.model(Parsing)
    await rows.create(Parsing(row_id="1", raw="a,b"))
    row = await rows.get_or_raise(Parsing.row_id.eq("1"), consistent=True)
    calls = {
        "update": lambda: rows.update(row, Parsing.raw.set("a,b,c")),
        "update of another field": lambda: rows.update(row, Parsing.count.add(1)),
        "put": lambda: rows.put(row),
    }
    remove = client.use(cut_after_a_put)
    with pytest.raises(asyncio.CancelledError):
        await calls[cut]()
    remove()

    def edit() -> None:
        if change == "in place":
            vars(row)["parsed"].parts[0] = "c"
        elif change == "another":
            vars(row)["parsed"] = kind("c")

    edit()
    equal = kind is ComparedParsed and change == "nothing" and cut == "update of another field"
    if cut != "put" and not equal:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=f"parsed, {REFUSED}"):
            await rows.save(row)
        await rows.refresh(row)
        vars(row)["parsed"] = kind(row.raw)
        edit()
    await rows.save(row)
    loaded = "a,b,c" if cut == "update" else "a,b"
    expected = {"nothing": loaded, "in place": f"c{loaded[1:]}", "another": "c"}[change]
    stored = await rows.get_or_raise(Parsing.row_id.eq("1"), consistent=True)
    assert (stored.raw, stored.count) == (expected, int(cut == "update of another field"))
