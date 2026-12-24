"""Errors that come after a write was applied never read as the write's own (ADR 0054, ADR 0055).

A caller makes a write again after a ``TransportError``, and takes a refusal for "nothing was written":
neither may come from an ``after_*`` hook, nor from a later attempt of a write that an earlier one made.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import dynamoxy
from dynamoxy import ALL_FIELDS, Attr, Model, field, partition_key, testing

type Call = Callable[[dynamoxy.Repository[Any], Any], Awaitable[Any]]


class Account(Model, table="after-writes-accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)


class Handle(Model, table="after-writes-handles"):
    account_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)
    name: Attr[str] = field(unique=True, default_factory=lambda: uuid.uuid4().hex)


async def in_transaction(accounts: dynamoxy.Repository[Any], step: Callable[[dynamoxy.Transaction], object]) -> None:
    async with accounts.client.transaction() as tx:
        step(tx)


async def through_a_writer(accounts: dynamoxy.Repository[Any], account: Any) -> None:
    async with accounts.client.batch_writer() as batch:
        await batch.put(account)


def raised(account: Any) -> Any:
    account.balance += 10
    return account


UPDATES: dict[str, Call] = {
    "save": lambda accounts, account: accounts.save(raised(account)),
    "put": lambda accounts, account: accounts.put(raised(account)),
    "update": lambda accounts, account: accounts.update(account, accounts.model_class.balance.add(10)),
    "increment": lambda accounts, account: account.increment(accounts.model_class.balance, 10),
    "patch": lambda accounts, account: accounts.patch(account, {"balance": 110}, fields=ALL_FIELDS),
    "token": lambda accounts, account: accounts.update(
        account, accounts.model_class.balance.add(10), token=uuid.uuid4().hex
    ),
    "transaction update": lambda accounts, account: in_transaction(
        accounts, lambda tx: tx.update(account, accounts.model_class.balance.add(10))
    ),
    "transaction save": lambda accounts, account: in_transaction(accounts, lambda tx: tx.save(raised(account))),
}
BATCHES: dict[str, Call] = {
    "batch_put": lambda accounts, account: accounts.batch_put([raised(account)]),
    "batch_writer": lambda accounts, account: through_a_writer(accounts, raised(account)),
}


@pytest.mark.parametrize("model", [Account, Handle])
@pytest.mark.parametrize(
    "error",
    [dynamoxy.TransportError("unreachable"), dynamoxy.ConditionalCheckFailedError("the audit's own")],
    ids=["transport", "condition"],
)
async def test_a_dynamoxy_error_of_an_after_hook_says_that_the_write_was_applied(
    client: dynamoxy.Client, model: Any, error: dynamoxy.DynamoxyError
) -> None:
    await client.create_tables(model)
    accounts = client.model(model)
    for name, call in {**UPDATES, **({} if model is Handle else BATCHES)}.items():
        account_id = f"id-of-{name}"
        account = await accounts.create(model(account_id=account_id, balance=100))
        calls: list[str] = []

        async def audit(instance: Any, context: dynamoxy.HookContext, calls: list[str] = calls) -> None:
            calls.append(context.operation)
            raise error

        removes = [client.hooks.add(point, audit, model) for point in ("after_save", "after_update")]
        with pytest.raises(dynamoxy.AfterHookError) as caught:
            await call(accounts, account)
        for remove in removes:
            remove()
        failure = caught.value
        assert len(calls) == 1, name
        assert not failure.retryable, name
        assert not isinstance(failure, (dynamoxy.TransportError, dynamoxy.ServiceError)), name
        assert failure.error is failure.__cause__ is error, name
        assert failure.hook in ("after_save", "after_update"), name
        assert failure.function.endswith("audit"), name
        assert (failure.model, failure.key) == (model, {"account_id": account_id}), name
        assert "was applied" in str(failure), name
        assert account_id not in str(failure), name  # key values stay out of messages
        stored = await accounts.get_or_raise(model.account_id.eq(account_id), consistent=True)
        assert stored.balance == account.balance == 110, name


async def test_deletes_and_creates_say_so_too(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)

    def refuse(instance: Account, context: dynamoxy.HookContext) -> None:
        raise dynamoxy.ThrottlingError("the hook's")

    for point in ("after_save", "after_delete"):
        client.hook(point, Account)(refuse)
    key = Account.account_id.eq("a1")
    calls: dict[str, tuple[Call, bool]] = {
        "create": (lambda accounts, account: accounts.create(account), True),
        "delete": (lambda accounts, account: accounts.delete(account), False),
        "batch_delete": (lambda accounts, account: accounts.batch_delete([account]), False),
        "transaction delete": (
            lambda accounts, account: in_transaction(accounts, lambda tx: tx.delete(account)),
            False,
        ),
    }
    for name, (call, exists) in calls.items():
        account = Account(account_id="a1")
        if name != "create":
            await accounts.table.put({"account_id": "a1", "balance": 0})
            account = await accounts.get_or_raise(key, consistent=True)
        with pytest.raises(dynamoxy.AfterHookError) as caught:
            await call(accounts, account)
        assert isinstance(caught.value.error, dynamoxy.ThrottlingError), name
        assert await accounts.exists(key, consistent=True) is exists, name


async def test_errors_of_before_hooks_reads_and_the_application_stay_as_they_are(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    account = await accounts.create(Account(account_id="a1"))
    refused = dynamoxy.TransportError("unreachable")

    def refuse(instance: Account, context: dynamoxy.HookContext) -> None:
        raise refused

    def fail(instance: Account, context: dynamoxy.HookContext) -> None:
        raise LookupError("the application's own")

    remove = client.hooks.add("before_update", refuse, Account)
    with pytest.raises(dynamoxy.TransportError) as caught:  # nothing was written
        await account.increment(Account.balance)
    assert caught.value is refused
    remove()
    remove = client.hooks.add("after_update", fail, Account)
    with pytest.raises(LookupError):
        await account.increment(Account.balance)
    remove()
    client.hooks.add("after_load", refuse, Account)
    key = Account.account_id.eq("a1")
    with pytest.raises(dynamoxy.TransportError):
        await accounts.get(key)
    with pytest.raises(dynamoxy.AfterHookError, match=r"the update of Account was applied, .* after_load") as written:
        await accounts.update(key, Account.balance.add(1))
    assert (written.value.hook, written.value.error) == ("after_load", refused)
    assert ((await accounts.table.get({"account_id": "a1"}, consistent=True)) or {})["balance"] == 2


REFUSALS = ["ExpiredTokenException", "AccessDeniedException", "LimitExceededException", "ResourceNotFoundException"]


@pytest.mark.parametrize("code", REFUSALS)
@pytest.mark.parametrize("model", [Account, Handle])
async def test_a_write_refused_after_a_lost_answer_is_settled(model: Any, code: str) -> None:
    async with testing.memory_client(tables=(model,)) as client:
        accounts = client.model(model)
        operation = "TransactWriteItems" if model is Handle else "PutItem"
        testing.inject_fault(client, operation=operation, lose_response=True)
        testing.inject_fault(client, operation=operation, error=code)
        with testing.capture_events(client, "request.outcome_*") as events:
            account = await accounts.create(model(account_id="a1"))
        assert [event.kind for event in events] == [
            dynamoxy.EventKind.REQUEST_OUTCOME_UNKNOWN,
            dynamoxy.EventKind.REQUEST_OUTCOME_SETTLED,
        ]
        testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
        testing.inject_fault(client, operation="TransactWriteItems", error=code)
        async with client.transaction() as tx:
            tx.update(account, model.balance.add(1))
        assert (await accounts.get_or_raise(model.account_id.eq("a1"), consistent=True)).balance == 1

        # The credentials of the settling read are refused too: the write stays pending on its
        # instance, and the same call finds it applied once they work again.
        other = model(account_id="a2")
        testing.inject_fault(client, operation=operation, lose_response=True)
        testing.inject_fault(client, operation=operation, error=code)
        testing.inject_fault(client, operation="GetItem", error=code)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError, match=code) as caught:
            await accounts.create(other)
        assert not caught.value.retryable
        await accounts.create(other)
        assert other.is_loaded


async def test_an_empty_patch_never_has_an_unknown_outcome() -> None:
    async with testing.memory_client(tables=(Account,)) as client:
        accounts = client.model(Account)
        account = await accounts.create(Account(account_id="a1"))
        for target in (Account.account_id.eq("a1"), account):
            testing.inject_fault(client, operation="UpdateItem", lose_response=True)
            testing.inject_fault(client, operation="UpdateItem", error="throttling", times=9)
            with pytest.raises(dynamoxy.ThrottlingError) as caught:
                await accounts.patch(target, {}, fields=ALL_FIELDS)
            assert caught.value.retryable
            testing.clear_faults(client)
        testing.inject_fault(client, operation="UpdateItem", lose_response=True)
        with pytest.raises(dynamoxy.ItemNotFoundError):
            await accounts.patch(Account.account_id.eq("missing"), {}, fields=ALL_FIELDS)


def other_update(accounts: dynamoxy.Repository[Any], account: Any) -> Awaitable[Any]:
    return accounts.update(account, accounts.model_class.balance.add(7))


def patched(accounts: dynamoxy.Repository[Any], account: Any) -> Awaitable[Any]:
    return accounts.patch(account, {"balance": 5}, fields=ALL_FIELDS)


#: The calls of an instance that find an earlier write of it stored: the write that was cut
#: ("the same": the call itself), the call, and the balance stored once it is made again.
SETTLING: dict[str, tuple[Call, Call, int | None]] = {
    "save": (UPDATES["update"], lambda accounts, account: accounts.save(account), 110),
    "put": (UPDATES["update"], lambda accounts, account: accounts.put(account), 110),
    "another update": (UPDATES["update"], other_update, 117),
    "delete": (UPDATES["update"], lambda accounts, account: accounts.delete(account), None),
    "delete with a token": (
        UPDATES["update"],
        lambda accounts, account: accounts.delete(account, token=uuid.uuid4().hex),
        None,
    ),
    "empty patch": (UPDATES["update"], lambda accounts, account: accounts.patch(account, {}, fields=ALL_FIELDS), 110),
    "patch": (UPDATES["update"], patched, 5),
    "the same update": (UPDATES["update"], UPDATES["update"], 110),
    "the same patch": (patched, patched, 5),
}


class Versioned(Account, table="after-writes-versioned"):
    version: Attr[str] = dynamoxy.version()


class Audited(Versioned, table="after-writes-audited"):
    @dynamoxy.before_save
    def check(self) -> None:
        """Makes a patch one of the whole item, which settles an earlier write by itself."""


async def cut(client: dynamoxy.Client, call: Awaitable[Any], reads: int = 0) -> None:
    """Makes an update whose answer is lost, and which cannot be read back: it stays pending.

    ``reads``: how many times the call reads the item before it writes it.
    """
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    testing.inject_fault(client, operation="UpdateItem", error="AccessDeniedException")
    testing.inject_fault(client, operation="GetItem", error="AccessDeniedException", after=reads)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await call
    testing.clear_faults(client)


async def stored_balance(accounts: dynamoxy.Repository[Any]) -> int | None:
    return ((await accounts.table.get({"account_id": "a1"}, consistent=True)) or {}).get("balance")


@pytest.mark.parametrize("error", [dynamoxy.TransportError("the hook's"), LookupError("the application's")], ids=type)
@pytest.mark.parametrize("model", [Versioned, Audited])
@pytest.mark.parametrize("name", SETTLING)
async def test_a_hook_that_fails_as_an_earlier_write_is_settled_leaves_it_pending(
    name: str, model: Any, error: Exception
) -> None:
    earlier, call, after = SETTLING[name]
    async with testing.memory_client(tables=(model,)) as client:
        accounts = client.model(model)
        account = await accounts.create(model(account_id="a1", balance=100))
        await cut(client, earlier(accounts, account), reads=int(earlier is patched and model is Audited))
        left = await stored_balance(accounts)

        def refuse(instance: Any, context: dynamoxy.HookContext) -> None:
            raise error

        remove = client.hooks.add("after_load", refuse, model)
        with pytest.raises(type(error)) as caught:
            await call(accounts, account)
        assert caught.value is error, "no write of this call was applied"
        assert await stored_balance(accounts) == left
        remove()
        await call(accounts, account)  # finds the earlier write, and applies nothing twice
        assert await stored_balance(accounts) == after


@pytest.mark.parametrize("error", [dynamoxy.TransportError("the hook's"), LookupError("the application's")], ids=type)
@pytest.mark.parametrize("model", [Account, Versioned, Audited])
@pytest.mark.parametrize("name", ["another update", "save", "put", "patch", "the same update"])
async def test_a_write_that_settles_another_and_whose_hook_fails_is_done(
    name: str, model: Any, error: Exception
) -> None:
    """The instance holds both writes, a save() of it takes neither back, and the same call is another."""
    earlier, call, after = SETTLING[name]
    async with testing.memory_client(tables=(model,)) as client:
        accounts = client.model(model)
        account = await accounts.create(model(account_id="a1", balance=100))
        await cut(client, earlier(accounts, account))

        def fail(instance: Any, context: dynamoxy.HookContext) -> None:
            raise error

        removes = [client.hooks.add(point, fail, model) for point in ("after_update", "after_save")]
        with pytest.raises(dynamoxy.AfterHookError if isinstance(error, dynamoxy.DynamoxyError) else LookupError):
            await call(accounts, account)
        for remove in removes:
            remove()
        assert await stored_balance(accounts) == account.balance == after
        await accounts.save(account)
        assert await stored_balance(accounts) == after
        await accounts.update(account, model.balance.add(10))
        assert await stored_balance(accounts) == account.balance == (after or 0) + 10


@pytest.mark.parametrize("token", [None, "token"])
@pytest.mark.parametrize("error", [dynamoxy.TransportError("the hook's"), LookupError("the application's")], ids=type)
async def test_a_delete_that_settles_an_update_and_whose_hook_fails_is_done(
    error: Exception, token: str | None
) -> None:
    async with testing.memory_client(tables=(Versioned,)) as client:
        accounts = client.model(Versioned)
        account = await accounts.create(Versioned(account_id="a1", balance=100))
        await cut(client, UPDATES["update"](accounts, account))

        def fail(instance: Any, context: dynamoxy.HookContext) -> None:
            raise error

        client.hooks.add("after_delete", fail, Versioned)
        with pytest.raises(dynamoxy.AfterHookError if isinstance(error, dynamoxy.DynamoxyError) else LookupError):
            await accounts.delete(account, token=token)
        assert await stored_balance(accounts) is None
        assert not account.is_loaded


async def test_a_nested_write_of_a_before_hook_does_not_speak_for_the_write_it_comes_before(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Account, Handle)
    accounts, handles = client.model(Account), client.model(Handle)
    unreachable = dynamoxy.TransportError("unreachable")

    async def nested(instance: Any, context: dynamoxy.HookContext) -> None:
        await handles.create(Handle(account_id=uuid.uuid4().hex))

    def fail(instance: Any, context: dynamoxy.HookContext) -> None:
        raise unreachable

    account = await accounts.create(Account(account_id="a1"))
    client.hooks.add("after_save", fail, Handle)
    for point in ("before_save", "before_update", "before_delete"):
        client.hooks.add(point, nested, Account)
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "create": lambda: accounts.create(Account(account_id="a2")),
        "update": lambda: accounts.update(account, Account.balance.add(1)),
        "delete": lambda: accounts.delete(account),
        "transaction": lambda: in_transaction(accounts, lambda tx: tx.create(Account(account_id="a2"))),
        "batch_put": lambda: accounts.batch_put([Account(account_id="a2")]),
    }
    for name, call in calls.items():
        with pytest.raises(dynamoxy.TransportError) as caught:
            await call()
        assert caught.value is unreachable, name
        assert "Account, which was not written" in caught.value.__notes__[-1], name
        assert caught.value.__cause__ is None, name
    stored = {item["account_id"]: item["balance"] async for item in accounts.table.scan(consistent=True)}
    assert stored == {"a1": 0}

    # A hook that comes after the write still speaks for it, whatever its nested write met.
    client.hooks.add("after_save", nested, Transferred)
    await client.create_tables(Transferred)
    with pytest.raises(dynamoxy.AfterHookError) as outer:
        await Transferred.create(client, transfer_id="t1")
    assert outer.value.model is Transferred
    assert isinstance(outer.value.error, dynamoxy.AfterHookError)
    assert outer.value.error.error is unreachable


class Transferred(Model, table="after-writes-transfers"):
    transfer_id: Attr[str] = partition_key()


async def test_a_transaction_of_checks_never_has_an_unknown_outcome() -> None:
    async with testing.memory_client(tables=(Account,)) as client:
        await client.model(Account).create(Account(account_id="a1"))
        testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
        testing.inject_fault(client, operation="TransactWriteItems", error="AccessDeniedException")
        with (
            testing.capture_events(client, "request.outcome_*") as events,
            pytest.raises(dynamoxy.AccessDeniedError),
        ):
            async with client.transaction() as tx:
                tx.check(Account, Account.account_id.eq("a1"), Account.balance == 0)
        assert not events


async def test_a_batch_writer_that_a_hook_stops_wrote_its_flush_and_can_be_made_again() -> None:
    async with testing.memory_client(tables=(Account,)) as client:
        accounts, failing = client.model(Account), ["2"]

        def fail(instance: Account, context: dynamoxy.HookContext) -> None:
            if instance.account_id in failing:
                raise dynamoxy.TransportError("unreachable")

        client.hooks.add("after_save", fail, Account)

        async def write() -> None:
            async with client.batch_writer(flush_size=10) as batch:
                for number in range(25):
                    await batch.put(Account(account_id=str(number)))

        with pytest.raises(dynamoxy.AfterHookError) as caught:
            await write()
        assert caught.value.key == {"account_id": "2"}
        assert len([item async for item in accounts.table.scan()]) == 10
        failing.clear()
        await write()
        assert len([item async for item in accounts.table.scan()]) == 25


@pytest.mark.parametrize("mode", ["save", "delete"])
async def test_a_write_planned_again_whose_hook_fails_is_not_pending(mode: str) -> None:
    """The caller was told that the write was made: the same call again is another write (ADR 0046)."""
    async with testing.memory_client(tables=(Handle,)) as client:
        handles, failing = client.model(Handle), True

        def fail(_: Handle, __: dynamoxy.HookContext) -> None:
            if failing:
                raise ValueError("the hook")

        client.hooks.add("after_save", fail, Handle)
        client.hooks.add("after_delete", fail, Handle)
        failing = False
        handle = await handles.create(Handle(account_id="a1", name="Ada"))
        # Another writer changes the unique value, so that the instance's write is planned again.
        await handles.update(Handle.account_id.eq("a1"), Handle.name.set("Grace"))
        failing = True
        with pytest.raises(ValueError, match="the hook"):
            await getattr(handles, mode)(handle)
        failing = False
        again = handles.create(handle) if mode == "save" else handles.delete(handle, condition=Handle.balance == 0)
        with pytest.raises(dynamoxy.ConditionalCheckFailedError):
            await again
