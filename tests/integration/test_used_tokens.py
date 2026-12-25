"""What a used idempotency token says, and which writes go on after it was used up (ADR 0056).

DynamoDB keeps the token of a transaction it canceled for its condition: the identical request is
evaluated again, and another request with the token is refused though nothing was written (measured
in eu-north-1 on 2026-12-23, docs/parity, round 7). MiniStack forgets such a token, so these tests
run on the in-memory backend.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

import pytest

import dynamoxy
from dynamoxy import Attr, _tokens, field, partition_key, testing, updated_at, version
from tests.integration.test_retried_writes import cancel_at, cut

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


class Account(dynamoxy.Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)


class Timed(dynamoxy.Model, table="timed"):
    account_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)
    updated: Attr[datetime] = updated_at()


class Sheet(dynamoxy.Model, table="sheets"):
    sheet_id: Attr[str] = partition_key()
    hits: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    version: Attr[str] = version()


class Named(dynamoxy.Model, table="named"):
    """Its unique name makes the delete of an item another request once the item is gone."""

    named_id: Attr[str] = partition_key()
    name: Attr[str] = field(unique=True)
    hits: Attr[int] = field(default=0)


MODELS = (Account, Timed, Sheet, Named)


@pytest.fixture
async def store() -> AsyncIterator[dynamoxy.Client]:
    async with testing.memory_client(tables=MODELS) as client:
        yield client


@pytest.fixture
async def elsewhere(store: dynamoxy.Client) -> AsyncIterator[dynamoxy.Client]:
    """Another process: a client of the same tables that knows nothing of the first one's tokens."""
    async with testing.memory_client(store=store.store) as client:
        yield client


def token() -> str:
    return uuid.uuid4().hex


class Before:
    """Middleware: awaits what another writer does right before the next transactions are sent."""

    def __init__(self, client: dynamoxy.Client, *writes: Callable[[], Awaitable[Any]]) -> None:
        self.writes = list(writes)
        self.tokens: list[str] = []
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems":
            self.tokens.append(request.params["client_request_token"])
            if self.writes:
                await self.writes.pop(0)()
        return await call_next(request)


async def withdraw(client: dynamoxy.Client, model: Any, amount: int, used: str) -> Any:
    return await client.model(model).update(
        model.account_id.eq("a1"), model.balance.add(-amount), condition=model.balance >= amount, token=used
    )


async def test_a_refused_write_whose_request_is_the_same_is_made_once_it_can(store: dynamoxy.Client) -> None:
    await Account.create(store, account_id="a1", balance=5)
    used = token()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await withdraw(store, Account, 10, used)
    await store.model(Account).update(Account.account_id.eq("a1"), Account.balance.add(20))
    assert (await withdraw(store, Account, 10, used)).balance == 15
    assert (await withdraw(store, Account, 10, used)).balance == 15, "once"


@pytest.mark.parametrize("applied", [False, True])
async def test_a_mismatch_says_that_the_write_may_have_been_applied_or_canceled(
    store: dynamoxy.Client, applied: bool
) -> None:
    """The two look alike: the same error, which claims neither."""
    await Timed.create(store, account_id="a1", balance=20 if applied else 5)
    used = token()
    if applied:
        await withdraw(store, Timed, 10, used)
    else:
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await withdraw(store, Timed, 10, used)
    await store.model(Timed).update(Timed.account_id.eq("a1"), Timed.balance.add(20))
    testing.advance_time(store, 1)  # a later updated_at(), however coarse the clock is
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError) as caught:
        await withdraw(store, Timed, 10, used)
    error = caught.value
    assert "may have been applied" in str(error)
    assert "may have been canceled" in str(error)
    assert not error.retryable
    assert error.code == "IdempotentParameterMismatchException"  # pyrefly: ignore[missing-attribute]
    assert (await Timed.get_or_raise(store, Timed.account_id.eq("a1"))).balance == (30 if applied else 25)


async def test_a_versioned_write_is_made_again_with_its_token_after_a_conflict(
    store: dynamoxy.Client, elsewhere: dynamoxy.Client
) -> None:
    """The refused request names a version that is gone: nobody can apply it any more."""
    await Sheet.create(store, sheet_id="s1")
    stale = await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"))
    await elsewhere.model(Sheet).update(Sheet.sheet_id.eq("s1"), Sheet.note.set("theirs"))
    used, before = token(), Before(store)
    with pytest.raises(dynamoxy.VersionConflictError):
        await stale.update(Sheet.hits.add(1), token=used)
    again = await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"))
    await again.update(Sheet.hits.add(1), token=used)
    assert (again.hits, again.note) == (1, "theirs")
    assert before.tokens[0] == used
    assert before.tokens[1] != used
    # Made once more, from an item that another writer wrote since: it is refused rather than applied twice.
    await elsewhere.model(Sheet).update(Sheet.sheet_id.eq("s1"), Sheet.note.set("later"))
    for client in (store, elsewhere):
        repeated = await Sheet.get_or_raise(client, Sheet.sheet_id.eq("s1"))
        with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
            await repeated.update(Sheet.hits.add(1), token=used)
    assert (await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"))).hits == 1


async def first_version(store: dynamoxy.Client) -> Sheet:
    """An instance of an item stored before the model had a version."""
    sheet = await Sheet.create(store, sheet_id="s1")
    await store.model(Sheet).table.update({"sheet_id": "s1"}, dynamoxy.F("version").remove())
    await sheet.refresh()
    assert sheet.version is None
    return sheet


async def write_with(store: dynamoxy.Client, call: str, sheet: Sheet, used: str) -> None:
    sheets = store.model(Sheet)
    match call:
        case "update":
            await sheets.update(sheet, Sheet.hits.add(1), token=used)
        case "delete":
            await sheets.delete(sheet, token=used)
        case _:
            async with store.transaction(token=used) as tx:
                tx.create(Account(account_id="record"))
                if call == "save in transaction":
                    sheet.hits += 1
                    tx.save(sheet)
                elif call == "delete in transaction":
                    tx.delete(sheet)
                else:
                    tx.update(sheet, Sheet.hits.add(1))


CALLS = ("update", "delete", "save in transaction", "update in transaction", "delete in transaction")


@pytest.mark.parametrize("call", CALLS)
async def test_a_write_of_an_item_that_got_its_first_version_is_made_again_with_its_token(
    store: dynamoxy.Client, call: str
) -> None:
    """The refused request asks for an item without a version, which nobody makes of one that has one (#559)."""
    sheet, used, sent = await first_version(store), token(), Before(store)
    await store.model(Sheet).update(Sheet.sheet_id.eq("s1"), Sheet.note.set("theirs"))
    with pytest.raises((dynamoxy.VersionConflictError, dynamoxy.TransactionCanceledError)):
        await write_with(store, call, sheet, used)
    await sheet.refresh()
    await write_with(store, call, sheet, used)
    assert sent.tokens[0] == used
    assert sent.tokens[1] != used
    stored = await store.model(Sheet).get(Sheet.sheet_id.eq("s1"), consistent=True)
    assert (
        (stored is None) if "delete" in call else (stored is not None and (stored.hits, stored.note) == (1, "theirs"))
    )


@pytest.mark.parametrize("call", CALLS)
async def test_a_write_of_an_item_without_a_version_that_is_gone_keeps_its_token(
    store: dynamoxy.Client, call: str
) -> None:
    """An older release may create the item again without one: the refused request may be applied then."""
    sheet, used, sent = await first_version(store), token(), Before(store)
    table = store.model(Sheet).table
    await table.delete({"sheet_id": "s1"})
    with contextlib.suppress(dynamoxy.DynamoxyError):
        await write_with(store, call, sheet, used)
    await table.put({"sheet_id": "s1", "hits": 0})
    again = await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"), consistent=True)
    with contextlib.suppress(dynamoxy.DynamoxyError):
        await write_with(store, call, again, used)
    assert set(sent.tokens) == {used}


async def test_a_transaction_with_a_token_goes_on_after_a_version_conflict(store: dynamoxy.Client) -> None:
    await Sheet.create(store, sheet_id="s1")
    await Account.create(store, account_id="a1")
    used = token()

    async def commit(sheet: Sheet) -> None:
        async with store.transaction(token=used) as tx:
            tx.update(sheet, Sheet.hits.add(1))
            tx.update(Account.account_id.eq("a1"), Account.balance.add(1))

    stale = await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"))
    await store.model(Sheet).update(Sheet.sheet_id.eq("s1"), Sheet.note.set("theirs"))
    with pytest.raises(dynamoxy.TransactionCanceledError):
        await commit(stale)
    for _ in range(2):  # the second finds the first
        await commit(await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1")))
    assert (await Account.get_or_raise(store, Account.account_id.eq("a1"))).balance == 1


async def test_a_condition_that_may_hold_later_never_moves_on_to_another_token(
    store: dynamoxy.Client, elsewhere: dynamoxy.Client
) -> None:
    """The refused request may be sent again elsewhere, and be applied then: beside another token's, twice."""
    await Account.create(store, account_id="a1", balance=5)
    used, before = token(), Before(store)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await withdraw(store, Account, 10, used)
    await store.model(Account).update(Account.account_id.eq("a1"), Account.balance.add(20))
    await withdraw(store, Account, 10, used)
    await store.model(Account).update(Account.account_id.eq("a1"), Account.balance.add(1))
    await withdraw(elsewhere, Account, 10, used)
    assert (await Account.get_or_raise(store, Account.account_id.eq("a1"))).balance == 16
    assert set(before.tokens) == {used}


@pytest.mark.parametrize("beside", ["update", "raw update", "check", "condition"])
async def test_a_refused_transaction_of_deletes_is_not_done_because_another_writer_deleted_its_items(
    store: dynamoxy.Client, beside: str
) -> None:
    await Named.create(store, named_id="n1", name="a")
    await Account.create(store, account_id="a1")
    used = token()

    async def commit() -> None:
        condition = Named.name == "b" if beside == "condition" else None
        async with store.transaction(token=used) as tx:
            tx.delete(Named.named_id.eq("n1"), condition=condition)
            if beside == "update":
                tx.update(Account.account_id.eq("a1"), Account.balance.add(1), condition=Account.balance > 0)
            elif beside == "raw update":
                balance = dynamoxy.F("balance")
                tx.update_item("accounts", {"account_id": "a1"}, balance.add(1), condition=balance > 0)
            elif beside == "check":
                tx.check(Account, Account.account_id.eq("a1"), Account.balance > 0)

    with pytest.raises(dynamoxy.TransactionCanceledError):
        await commit()
    await store.model(Named).delete(Named.named_id.eq("n1"))
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await commit()
    assert (await Account.get_or_raise(store, Account.account_id.eq("a1"))).balance == 0


async def test_a_refused_delete_with_a_condition_is_not_done_because_another_writer_deleted_the_item(
    store: dynamoxy.Client,
) -> None:
    await Named.create(store, named_id="n1", name="a")
    named, used = store.model(Named), token()
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await named.delete(Named.named_id.eq("n1"), condition=Named.name == "b", token=used)
    await named.delete(Named.named_id.eq("n1"))
    with pytest.raises(dynamoxy.IdempotentParameterMismatchError):
        await named.delete(Named.named_id.eq("n1"), condition=Named.name == "b", token=used)


@pytest.mark.parametrize("earlier", ["update", "save"])
@pytest.mark.parametrize("call", ["delete", "delete if", "rename"])
async def test_a_write_after_a_cut_rename_is_made_with_its_token(
    store: dynamoxy.Client, earlier: str, call: str
) -> None:
    named, used = store.model(Named), token()
    item = await Named.create(store, named_id="n1", name="a")
    if earlier == "update":
        rename = named.update(item, Named.name.set("b"))
    else:
        item.name = "b"
        rename = named.save(item)
    await cut(store, "TransactWriteItems", rename)
    hooked: list[str] = []
    for point in ("before_delete", "before_update"):
        store.hooks.add(point, lambda _, context: hooked.append(context.operation), Named)

    async def write() -> None:
        if call == "rename":
            await named.update(item, Named.name.set("c"), token=used)
        else:
            await named.delete(item, condition=Named.name == "b" if call == "delete if" else None, token=used)

    sent = Before(store)
    await write()
    assert len(sent.tokens) == 1, "no request with the token was canceled"
    assert hooked == ["update" if call == "rename" else "delete"]
    stored = await named.get(Named.named_id.eq("n1"))
    assert (stored.name if stored is not None else None) == ("c" if call == "rename" else None)
    assert (await named.verify_unique()).ok
    if call == "rename":
        await write()
        assert item.name == "c"


@pytest.mark.parametrize("applied", [True, False])
async def test_a_cut_rename_repeated_after_a_later_write_sends_the_same_request(
    store: dynamoxy.Client, applied: bool
) -> None:
    named, used = store.model(Named), token()
    item = await Named.create(store, named_id="n1", name="a")
    if applied:
        await cut(store, "TransactWriteItems", named.update(item, Named.name.set("b"), token=used))
    else:
        remove = store.use(cancel_at("TransactWriteItems", nth=1, after=False))
        with pytest.raises(asyncio.CancelledError):
            await named.update(item, Named.name.set("b"), token=used)
        remove()
    await cut(store, "UpdateItem", named.update(item, Named.hits.add(1)), nth=2 if applied else 1)
    assert await named.update(item, Named.name.set("b"), token=used) is item
    assert (item.name, item.hits) == ("b", 1)
    stored = await named.get_or_raise(Named.named_id.eq("n1"), consistent=True)
    assert (stored.name, stored.hits) == ("b", 1)
    assert (await named.verify_unique()).ok


async def test_a_cut_delete_repeated_after_the_item_is_stored_again_deletes_nothing(store: dynamoxy.Client) -> None:
    named, used = store.model(Named), token()
    item = await Named.create(store, named_id="n1", name="a")
    await cut(store, "TransactWriteItems", named.delete(item, token=used))
    item.name = "b"
    await cut(store, "TransactWriteItems", named.put(item), nth=2)
    assert await named.delete(item, token=used) is None  # DynamoDB answers the first delete
    assert (await named.get_or_raise(Named.named_id.eq("n1"), consistent=True)).name == "b"


async def test_a_delete_after_a_cut_rename_that_is_cut_too_is_made_again(store: dynamoxy.Client) -> None:
    named, used = store.model(Named), token()
    item = await Named.create(store, named_id="n1", name="a")
    await cut(store, "TransactWriteItems", named.update(item, Named.name.set("b")))
    await cut(store, "TransactWriteItems", named.delete(item, token=used))
    assert await named.delete(item, token=used) is None
    assert not await named.exists(Named.named_id.eq("n1"))


async def test_a_delete_without_a_condition_is_done_once_its_item_is_gone(store: dynamoxy.Client) -> None:
    await Named.create(store, named_id="n1", name="a")
    named, used = store.model(Named), token()
    for _ in range(2):
        await named.delete(Named.named_id.eq("n1"), token=used)
    assert not await named.exists(Named.named_id.eq("n1"))


async def test_two_calls_with_one_token_apply_it_once(store: dynamoxy.Client) -> None:
    await Sheet.create(store, sheet_id="s1")
    stale = [await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1")) for _ in range(5)]
    await store.model(Sheet).update(Sheet.sheet_id.eq("s1"), Sheet.note.set("theirs"))
    used = token()

    async def call(sheet: Sheet) -> None:
        try:
            await sheet.update(Sheet.hits.add(1), token=used)
        except dynamoxy.VersionConflictError:
            await sheet.refresh()
            await sheet.update(Sheet.hits.add(1), token=used)

    await asyncio.gather(*(call(sheet) for sheet in stale), return_exceptions=True)
    assert (await Sheet.get_or_raise(store, Sheet.sheet_id.eq("s1"))).hits == 1


class Lossy:
    """Middleware: loses transactions and their answers, and delivers some of them late."""

    def __init__(self, client: dynamoxy.Client, chance: random.Random) -> None:
        self.chance = chance
        self.late: list[Callable[[], Awaitable[Any]]] = []
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation != "TransactWriteItems":
            return await call_next(request)
        fate = self.chance.choice(["", "", "", "lost", "answer lost", "late"])
        if fate == "late":
            self.late.append(lambda: call_next(request))
        if fate in ("", "answer lost"):
            response = await call_next(request)
            if not fate:
                return response
        raise asyncio.CancelledError


@pytest.mark.parametrize("model", [Sheet, Timed, Account])
async def test_processes_that_repeat_a_token_never_apply_it_twice(model: Any) -> None:
    """In any order, with another writer in between, and requests that arrive long after they were sent."""
    done = 0
    for seed in range(300):
        chance = random.Random(seed)
        async with contextlib.AsyncExitStack() as stack:
            store = await stack.enter_async_context(testing.memory_client(tables=(model,)))
            others = [await stack.enter_async_context(testing.memory_client(store=store.store)) for _ in range(3)]
            lossy = [Lossy(client, chance) for client in others]
            count = model.hits if model is Sheet else model.balance
            key = model.sheet_id.eq("k") if model is Sheet else model.account_id.eq("k")
            await store.model(model).create(model(**{"sheet_id" if model is Sheet else "account_id": "k"}))
            used, theirs, held = token(), 0, {}
            for _ in range(14):
                number = chance.randrange(3)
                mine = others[number].model(model)
                action = chance.random()
                if action < 0.3:  # another writer: it counts in thousands
                    await store.model(model).update(key, count.add(1000))
                    theirs += 1
                elif action < 0.45 and lossy[number].late:
                    with contextlib.suppress(dynamoxy.DynamoxyError):
                        await lossy[number].late.pop(0)()
                else:
                    if number not in held or chance.random() < 0.6:
                        held[number] = await mine.get_or_raise(key)
                    target = held[number] if model is Sheet or chance.random() < 0.3 else key
                    condition = count >= 2000 if model is not Sheet else None
                    with contextlib.suppress(dynamoxy.DynamoxyError, asyncio.CancelledError):
                        await mine.update(target, count.add(1), condition=condition, token=used)
            for one in lossy:
                for arrive in one.late:
                    with contextlib.suppress(dynamoxy.DynamoxyError):
                        await arrive()
            stored = await store.model(model).get_or_raise(key)
            total = stored.hits if model is Sheet else stored.balance
            assert total // 1000 == theirs, seed
            assert total % 1000 <= 1, f"applied {total % 1000} times (seed {seed})"
            done += total % 1000
    assert done > 30  # a repeat of a refused request with a timestamp is refused, too


def test_the_next_token_is_used_for_a_minute_and_the_last_ones_are_remembered(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000.0]
    monkeypatch.setattr(_tokens.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(_tokens, "REMEMBERED", 2)
    tokens = _tokens.UsedUpTokens()
    assert tokens.current("a") == "a"
    assert tokens.used_up("a", "a")
    second = tokens.current("a")
    assert second != "a"
    assert dynamoxy.transactions.check_token(second) == second
    assert tokens.used_up("a", "a")  # a call that was sent before the first was refused
    assert tokens.current("a") == second
    now[0] += _tokens.CARRY_ON - 1
    assert tokens.used_up("a", second)
    third = tokens.current("a")
    assert len({"a", second, third}) == 3
    now[0] += 2  # a minute since the first: other clients send "a", whose ten minutes go by
    assert tokens.current("a") == "a"
    assert not tokens.used_up("a", "a")
    now[0] += _tokens.WINDOW  # DynamoDB forgot it
    assert tokens.used_up("a", "a")
    assert tokens.current("a") == second
    assert tokens.used_up("b", "b")
    assert tokens.used_up("c", "c")
    assert tokens.current("a") == "a"
    assert tokens.current("c") != "c"
