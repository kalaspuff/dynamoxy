"""The request for a payment, as a handler calls it: admitted, budgeted and answered.

``post_payment_request`` takes the request body (a mapping of JSON values) and returns the HTTP
status, the JSON body and the headers. It never raises for a request it can answer, so the
handler only writes the response. Every answer other than 200, 402 and 409 is logged with a
request id and the reason, which holds no values or keys.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

import dynamoxy

from app.ledger import InvalidPaymentError, PaymentRequest, PaymentResult, PaymentStatus, post_payment
from app.lifecycle import NotAccepting, Runtime

log = logging.getLogger("ledger.api")


@dataclass(frozen=True, slots=True)
class ApiResponse:
    status: int
    body: dict[str, object]
    headers: dict[str, str] = field(default_factory=dict[str, str])


def parse_payment(body: Mapping[str, object]) -> PaymentRequest:
    """Reads a payment from a request body. Raises :class:`InvalidPaymentError` with what to change."""
    try:
        payment_id = _text(body, "payment_id")
        from_account = _text(body, "from_account")
        to_account = _text(body, "to_account")
        amount_text = _text(body, "amount")
    except KeyError as error:
        raise InvalidPaymentError(f"{error.args[0]} is required") from None
    try:
        amount = Decimal(amount_text)
    except InvalidOperation:
        raise InvalidPaymentError("amount must be a decimal number, as text such as \"12.50\"") from None
    return PaymentRequest(payment_id, from_account, to_account, amount)


async def post_payment_request(runtime: Runtime, body: Mapping[str, object]) -> ApiResponse:
    """Posts the payment of a request within the request budget, and answers it."""
    request_id = secrets.token_hex(6)
    settings = runtime.settings
    try:
        payment = parse_payment(body)
    except InvalidPaymentError as error:
        return ApiResponse(400, {"error": "invalid_payment", "message": str(error)})
    try:
        async with runtime.admit(), asyncio.timeout(settings.request_budget_s):
            with dynamoxy.deadline(settings.database_deadline_s):
                result = await post_payment(runtime.client, payment)
    except NotAccepting as error:
        return _answer(request_id, 503, str(error), retry=True)
    except TimeoutError:
        return _answer(
            request_id,
            503,
            f"the request ran past its {settings.request_budget_s:g} s budget before DynamoDB answered",
            retry=True,
        )
    except dynamoxy.DynamoxyError as error:
        if not error.retryable:
            log.exception("payment request %s failed", request_id)
            return ApiResponse(500, {"error": "internal"})
        return _answer(request_id, 503, f"{type(error).__name__}: {error}", retry=True)
    return _respond(request_id, payment, result)


def _respond(request_id: str, payment: PaymentRequest, result: PaymentResult) -> ApiResponse:
    status = result.status
    if status in (PaymentStatus.POSTED, PaymentStatus.REPLAYED):
        return ApiResponse(
            200,
            {
                "payment_id": payment.payment_id,
                "from_account": payment.from_account,
                "to_account": payment.to_account,
                "amount": str(payment.amount),
                "replayed": status is PaymentStatus.REPLAYED,
            },
        )
    if status is PaymentStatus.INSUFFICIENT_FUNDS:
        log.info("payment request %s refused: %s", request_id, result.reason)
        return ApiResponse(402, {"error": "insufficient_funds"})
    if status is PaymentStatus.CONFLICT:
        log.info("payment request %s refused: %s", request_id, result.reason)
        return ApiResponse(409, {"error": "payment_id_in_use"})
    if status is PaymentStatus.UNKNOWN_ACCOUNT:
        log.info("payment request %s refused: %s", request_id, result.reason)
        return ApiResponse(404, {"error": "unknown_account", "message": result.reason})
    return _answer(request_id, 503, result.reason, retry=True)


def _answer(request_id: str, status: int, reason: str, *, retry: bool) -> ApiResponse:
    log.warning("payment request %s answered %d: %s", request_id, status, reason)
    headers = {"Retry-After": "1"} if retry else {}
    return ApiResponse(status, {"error": "unavailable", "retry": retry}, headers)


def _text(body: Mapping[str, object], name: str) -> str:
    value = body[name]
    if not isinstance(value, str):
        raise InvalidPaymentError(f"{name} must be a string")
    return value
