"""Payments: all or nothing, never below zero, never twice, and the answers a caller can rely on."""

from __future__ import annotations

import asyncio
import random
from decimal import Decimal

import dynamoxy
import pytest
from dynamoxy import testing

from app import InvalidPaymentError, PaymentRequest, PaymentStatus, post_payment
from app.models import Account
from tests.support import balances, memory_store, stored_entries, stored_payments


def payment(payment_id: str = "p1", source: str = "a", target: str = "b", amount: str = "4") -> PaymentRequest:
    return PaymentRequest(payment_id, source, target, Decimal(amount))


async def test_a_payment_moves_money_and_writes_both_entries(store: dynamoxy.Client) -> None:
    result = await post_payment(store, payment())

    assert result.status is PaymentStatus.POSTED
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert [item["payment_id"] for item in stored_payments(store)] == ["p1"]
    entries = sorted((item["account_id"], item["direction"], item["amount"]) for item in stored_entries(store))
    assert entries == [("a", "debit", Decimal(4)), ("b", "credit", Decimal(4))]


async def test_the_same_payment_repeated_is_replayed_and_moves_nothing(store: dynamoxy.Client) -> None:
    assert (await post_payment(store, payment())).status is PaymentStatus.POSTED

    again = await post_payment(store, payment())

    assert again.status is PaymentStatus.REPLAYED
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert len(stored_payments(store)) == 1
    assert len(stored_entries(store)) == 2


async def test_the_same_id_with_other_content_is_a_conflict_and_moves_nothing(store: dynamoxy.Client) -> None:
    assert (await post_payment(store, payment())).status is PaymentStatus.POSTED

    for other in (payment(amount="5"), payment(target="c"), payment(source="b", target="a")):
        result = await post_payment(store, other)
        assert result.status is PaymentStatus.CONFLICT

    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert len(stored_entries(store)) == 2


async def test_not_enough_money_is_refused_with_nothing_written(store: dynamoxy.Client) -> None:
    result = await post_payment(store, payment(amount="10.01"))

    assert result.status is PaymentStatus.INSUFFICIENT_FUNDS
    assert balances(store) == {"a": Decimal(10), "b": Decimal(0)}
    assert stored_payments(store) == []
    assert stored_entries(store) == []


async def test_the_balance_never_goes_below_zero_and_may_reach_zero() -> None:
    store = memory_store({"a": Decimal("10.00"), "b": Decimal(0)})

    assert (await post_payment(store, payment("p1", amount="10"))).status is PaymentStatus.POSTED
    assert balances(store)["a"] == 0
    assert (await post_payment(store, payment("p2", amount="0.01"))).status is PaymentStatus.INSUFFICIENT_FUNDS
    assert balances(store) == {"a": Decimal(0), "b": Decimal(10)}


async def test_an_unknown_account_is_refused_and_creates_nothing(store: dynamoxy.Client) -> None:
    missing_target = await post_payment(store, payment(target="zz"))
    missing_source = await post_payment(store, payment(source="zz"))

    assert missing_target.status is PaymentStatus.UNKNOWN_ACCOUNT
    assert missing_target.reason == "the receiving account does not exist"
    assert missing_source.status is PaymentStatus.UNKNOWN_ACCOUNT
    assert missing_source.reason == "the paying account does not exist"
    assert {item["account_id"] for item in testing.items(store, Account)} == {"a", "b"}
    assert stored_payments(store) == []


async def test_a_lost_answer_is_settled_and_the_payment_is_made_once(store: dynamoxy.Client) -> None:
    fault = testing.inject_fault(store, operation="TransactWriteItems", lose_response=True, times=1)

    result = await post_payment(store, payment())

    assert fault.triggered == 1
    assert result.status is PaymentStatus.POSTED
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert (await post_payment(store, payment())).status is PaymentStatus.REPLAYED
    assert len(stored_payments(store)) == 1


async def test_a_lost_answer_that_never_ends_is_retry_safe(store: dynamoxy.Client) -> None:
    testing.inject_fault(store, operation="TransactWriteItems", lose_response=True, times=None)

    first = await post_payment(store, payment())
    testing.clear_faults(store)
    second = await post_payment(store, payment())

    assert first.status in (PaymentStatus.POSTED, PaymentStatus.UNAVAILABLE)
    assert second.status in (PaymentStatus.POSTED, PaymentStatus.REPLAYED)
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert len(stored_payments(store)) == 1
    assert len(stored_entries(store)) == 2


async def test_a_retryable_failure_is_unavailable_and_the_retry_posts_once(store: dynamoxy.Client) -> None:
    testing.inject_fault(store, operation="TransactWriteItems", error="unavailable", times=None)

    result = await post_payment(store, payment())
    assert result.status is PaymentStatus.UNAVAILABLE
    assert result.reason
    assert balances(store) == {"a": Decimal(10), "b": Decimal(0)}
    assert stored_payments(store) == []

    testing.clear_faults(store)
    assert (await post_payment(store, payment())).status is PaymentStatus.POSTED
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}


async def test_a_transaction_conflict_is_retried_then_unavailable_not_a_refusal(store: dynamoxy.Client) -> None:
    once = testing.inject_fault(store, operation="TransactWriteItems", error="conflict", times=1)
    assert (await post_payment(store, payment())).status is PaymentStatus.POSTED
    assert once.triggered == 1
    testing.clear_faults(store)
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}

    testing.inject_fault(store, operation="TransactWriteItems", error="conflict", times=None)
    result = await post_payment(store, payment("p2"))

    assert result.status is PaymentStatus.UNAVAILABLE
    assert result.reason == "another write met this payment; retry it"
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
    assert [item["payment_id"] for item in stored_payments(store)] == ["p1"]


async def test_a_non_retryable_failure_is_raised_not_answered(store: dynamoxy.Client) -> None:
    testing.inject_fault(store, operation="TransactWriteItems", error="access_denied", times=None)

    with pytest.raises(dynamoxy.DynamoxyError):
        await post_payment(store, payment())


async def test_concurrent_payments_keep_every_invariant() -> None:
    accounts = {"a": Decimal(50), "b": Decimal(50), "c": Decimal(50), "d": Decimal(50)}
    store = memory_store(accounts)
    rng = random.Random(7)
    requests: list[PaymentRequest] = []
    for index in range(60):
        source, target = rng.sample(sorted(accounts), 2)
        requests.append(payment(f"p{index % 45}", source, target, f"{rng.randint(1, 3000) / 100:.2f}"))
    results = await asyncio.gather(*(post_payment(store, request) for request in requests))

    final = balances(store)
    assert sum(final.values()) == sum(accounts.values())
    assert all(value >= 0 for value in final.values())
    stored = stored_payments(store)
    assert len({item["payment_id"] for item in stored}) == len(stored)
    posted = [request for request, result in zip(requests, results, strict=True) if result.status is PaymentStatus.POSTED]
    assert {item["payment_id"] for item in stored} == {request.payment_id for request in posted}
    assert len(stored_entries(store)) == 2 * len(stored)
    # A refusal read after another payment topped the account up is a retryable answer, not a 402.
    assert {result.status for result in results} <= {
        PaymentStatus.POSTED,
        PaymentStatus.REPLAYED,
        PaymentStatus.CONFLICT,
        PaymentStatus.INSUFFICIENT_FUNDS,
        PaymentStatus.UNAVAILABLE,
    }


@pytest.mark.parametrize(
    ("payment_id", "source", "target", "amount", "message"),
    [
        ("", "a", "b", Decimal(1), "payment_id must be"),
        ("x" * 65, "a", "b", Decimal(1), "payment_id must be"),
        ("p 1", "a", "b", Decimal(1), "payment_id must be"),
        ("p1", "a", "a", Decimal(1), "must be different"),
        ("p1", "a", "b", Decimal(0), "positive number"),
        ("p1", "a", "b", Decimal(-1), "positive number"),
        ("p1", "a", "b", Decimal("NaN"), "positive number"),
        ("p1", "a", "b", Decimal("1000000001"), "positive number"),
        ("p1", "a", "b", Decimal("0.001"), "whole cents"),
    ],
)
def test_a_bad_request_is_refused_before_any_call(
    payment_id: str, source: str, target: str, amount: Decimal, message: str
) -> None:
    with pytest.raises(InvalidPaymentError, match=message):
        PaymentRequest(payment_id, source, target, amount)
