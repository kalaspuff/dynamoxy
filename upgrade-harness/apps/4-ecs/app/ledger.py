"""Payments between two accounts: all or nothing, never below zero, never twice.

A payment is one DynamoDB transaction: its record (keyed by the payment id, created only if
absent), the debit of the paying account (only while it holds the amount), the credit of the
receiving account (only while it exists) and two ledger entries. Either all of it is stored or
none, so a repeat of the same id finds the record and never moves money again. The record also
answers the caller after a lost answer: a write whose outcome is unknown is settled by reading
the record, and the caller is told to retry only when it is not there.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Literal

import dynamoxy

from app.models import Account, LedgerEntry, Payment

_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_CENT = Decimal("0.01")
_MAX_AMOUNT = Decimal("1000000000")


class InvalidPaymentError(ValueError):
    """The request names something this service does not accept. Nothing was sent to DynamoDB."""


@dataclass(frozen=True, slots=True)
class PaymentRequest:
    """A payment as the caller asked for it, checked before any call.

    Raises:
        InvalidPaymentError: A name is not 1 to 64 letters, digits, ``.``, ``_``, ``:`` or ``-``,
            the accounts are the same, or the amount is not a positive number of whole cents up to
            1,000,000,000.
    """

    payment_id: str
    from_account: str
    to_account: str
    amount: Decimal

    def __post_init__(self) -> None:
        for name, value in (
            ("payment_id", self.payment_id),
            ("from_account", self.from_account),
            ("to_account", self.to_account),
        ):
            if not _NAME.fullmatch(value):
                raise InvalidPaymentError(f"{name} must be 1 to 64 letters, digits, '.', '_', ':' or '-'")
        if self.from_account == self.to_account:
            raise InvalidPaymentError("from_account and to_account must be different accounts")
        if not self.amount.is_finite() or self.amount <= 0 or self.amount > _MAX_AMOUNT:
            raise InvalidPaymentError("amount must be a positive number up to 1000000000")
        if self.amount != self.amount.quantize(_CENT):
            raise InvalidPaymentError("amount must have at most two decimals (whole cents)")


class PaymentStatus(StrEnum):
    """What a payment came to. The request layer maps each to an HTTP status."""

    POSTED = "posted"
    REPLAYED = "replayed"
    INSUFFICIENT_FUNDS = "insufficient_funds"
    CONFLICT = "conflict"
    UNKNOWN_ACCOUNT = "unknown_account"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class PaymentResult:
    """The answer to a payment. ``reason`` says why in words that hold no values or keys."""

    status: PaymentStatus
    reason: str = ""


async def post_payment(client: dynamoxy.Client, request: PaymentRequest) -> PaymentResult:
    """Posts a payment once, or tells what became of it.

    Returns ``POSTED`` when this call moved the money, ``REPLAYED`` when the same payment was
    posted before, ``CONFLICT`` when the id belongs to another payment, ``INSUFFICIENT_FUNDS``,
    ``UNKNOWN_ACCOUNT`` and ``UNAVAILABLE`` (the payment was not made and the caller may retry it
    with the same id).

    Raises:
        dynamoxy.DynamoxyError: A failure that is not retryable (a bug, or a permission missing).
            Retryable failures are returned as ``UNAVAILABLE``.
    """
    payment = Payment(
        payment_id=request.payment_id,
        from_account=request.from_account,
        to_account=request.to_account,
        amount=request.amount,
    )
    try:
        async with client.transaction() as tx:
            tx.create(payment)
            tx.update(
                Account.account_id.eq(request.from_account),
                Account.balance.add(-request.amount),
                condition=Account.balance >= request.amount,
            )
            tx.update(
                Account.account_id.eq(request.to_account),
                Account.balance.add(request.amount),
                condition=Account.account_id.exists(),
            )
            tx.create(_entry(request, request.from_account, "debit"))
            tx.create(_entry(request, request.to_account, "credit"))
    except dynamoxy.TransactionCanceledError as error:
        return await _explain_refusal(client, request, error)
    except dynamoxy.WriteOutcomeUnknownError as error:
        return await _explain_unknown(client, request, error)
    except dynamoxy.DynamoxyError as error:
        if not error.retryable:
            raise
        return _unavailable(error)
    return PaymentResult(PaymentStatus.POSTED)


def _entry(request: PaymentRequest, account_id: str, direction: Literal["debit", "credit"]) -> LedgerEntry:
    return LedgerEntry(
        account_id=account_id,
        entry_id=f"{request.payment_id}:{direction}",
        payment_id=request.payment_id,
        direction=direction,
        amount=request.amount,
    )


async def _explain_refusal(
    client: dynamoxy.Client, request: PaymentRequest, error: dynamoxy.TransactionCanceledError
) -> PaymentResult:
    try:
        stored = await Payment.get(client, Payment.payment_id.eq(request.payment_id), consistent=True)
        if stored is not None:
            return _same_or_conflict(stored, request)
        if any(reason.failed and reason.code == "TransactionConflict" for reason in error.cancellation_reasons):
            return PaymentResult(PaymentStatus.UNAVAILABLE, "another write met this payment; retry it")
        return await _explain_funds(client, request)
    except dynamoxy.DynamoxyError as read_error:
        if not read_error.retryable:
            raise
        return _unavailable(read_error)


async def _explain_unknown(
    client: dynamoxy.Client, request: PaymentRequest, error: dynamoxy.WriteOutcomeUnknownError
) -> PaymentResult:
    try:
        stored = await Payment.get(client, Payment.payment_id.eq(request.payment_id), consistent=True)
    except dynamoxy.DynamoxyError as read_error:
        if not read_error.retryable:
            raise
        return _unavailable(error)
    if stored is not None:
        return _same_or_conflict(stored, request)
    return _unavailable(error)


async def _explain_funds(client: dynamoxy.Client, request: PaymentRequest) -> PaymentResult:
    source = await Account.get(client, Account.account_id.eq(request.from_account), consistent=True)
    target = await Account.get(client, Account.account_id.eq(request.to_account), consistent=True)
    if source is None:
        return PaymentResult(PaymentStatus.UNKNOWN_ACCOUNT, "the paying account does not exist")
    if target is None:
        return PaymentResult(PaymentStatus.UNKNOWN_ACCOUNT, "the receiving account does not exist")
    if source.balance < request.amount:
        return PaymentResult(PaymentStatus.INSUFFICIENT_FUNDS, "the paying account holds less than the amount")
    return PaymentResult(PaymentStatus.UNAVAILABLE, "the balance changed while the payment was made; retry it")


def _same_or_conflict(stored: Payment, request: PaymentRequest) -> PaymentResult:
    same = (
        stored.from_account == request.from_account
        and stored.to_account == request.to_account
        and stored.amount == request.amount
    )
    if same:
        return PaymentResult(PaymentStatus.REPLAYED, "the payment was posted before")
    return PaymentResult(PaymentStatus.CONFLICT, "the payment id belongs to another payment")


def _unavailable(error: dynamoxy.DynamoxyError) -> PaymentResult:
    return PaymentResult(PaymentStatus.UNAVAILABLE, f"{type(error).__name__}: {error}")
