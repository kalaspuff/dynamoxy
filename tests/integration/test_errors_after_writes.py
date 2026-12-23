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


SETTLING: dict[str, tuple[Call, bool]] = {
    # The call, and whether the write that was cut before it is the call itself: then it is applied.
    "save": (lambda accounts, account: accounts.save(account), False),
    "another update": (other_update, False),
    "delete": (lambda accounts, account: accounts.delete(account), False),
    "delete with a token": (lambda accounts, account: accounts.delete(account, token=uuid.uuid4().hex), False),
    "empty patch": (lambda accounts, account: accounts.patch(account, {}, fields=ALL_FIELDS), False),
    "patch": (lambda accounts, account: accounts.patch(account, {"balance": 5}, fields=ALL_FIELDS), False),
    "the same update": (UPDATES["update"], True),
}


class Audited(Account, table="after-writes-audited"):
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.before_save
    def check(self) -> None:
        """Makes a patch one of the whole item, which settles an earlier write by itself."""


@pytest.mark.parametrize("name", SETTLING)
async def test_a_hook_that_fails_before_the_calls_own_write_is_not_said_to_follow_it(name: str) -> None:
    call, same = SETTLING[name]
    async with testing.memory_client(tables=(Audited,)) as client:
        accounts = client.model(Audited)
        account = await accounts.create(Audited(account_id="a1", balance=100))
        # An update whose answer is lost, and which cannot be read back: it stays pending.
        testing.inject_fault(client, operation="UpdateItem", lose_response=True)
        testing.inject_fault(client, operation="GetItem", error="AccessDeniedException")
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await UPDATES["update"](accounts, account)
        testing.clear_faults(client)
        error = dynamoxy.TransportError("the hook's")

        def refuse(instance: Audited, context: dynamoxy.HookContext) -> None:
            raise error

        client.hooks.add("after_load", refuse, Audited)
        with pytest.raises(dynamoxy.DynamoxyError) as caught:
            await call(accounts, account)
        if same:
            assert isinstance(caught.value, dynamoxy.AfterHookError)
            assert caught.value.error is error
        else:
            assert caught.value is error, "nothing of this call was written"
        stored = await accounts.table.get({"account_id": "a1"}, consistent=True)
        assert (stored or {})["balance"] == 110  # by the earlier update alone
