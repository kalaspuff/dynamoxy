"""A request: its budget of two seconds, the answers, the reasons in the log, and draining."""

from __future__ import annotations

import asyncio
import logging
import time
from decimal import Decimal

import dynamoxy
import pytest
from dynamoxy import testing

from app import Runtime, post_payment_request, start, stop
from app.api import parse_payment
from app.ledger import InvalidPaymentError
from tests.support import FAST, FakeClock, Pages, balances, build_runtime, stored_payments, without_credentials

BODY: dict[str, object] = {"payment_id": "p1", "from_account": "a", "to_account": "b", "amount": "4.00"}


async def test_the_answers_are_200_402_409_and_404(runtime: Runtime) -> None:
    posted = await post_payment_request(runtime, BODY)
    replayed = await post_payment_request(runtime, BODY)
    conflict = await post_payment_request(runtime, BODY | {"amount": "5"})
    short = await post_payment_request(runtime, BODY | {"payment_id": "p2", "amount": "50"})
    unknown = await post_payment_request(runtime, BODY | {"payment_id": "p3", "to_account": "zz"})

    assert (posted.status, posted.body["replayed"]) == (200, False)
    assert posted.body["amount"] == "4.00"
    assert (replayed.status, replayed.body["replayed"]) == (200, True)
    assert conflict.status == 409
    assert short.status == 402
    assert unknown.status == 404


async def test_a_body_that_is_not_a_payment_is_400_and_nothing_is_called(runtime: Runtime, store: dynamoxy.Client) -> None:
    missing = await post_payment_request(runtime, {"payment_id": "p1"})
    not_text = await post_payment_request(runtime, BODY | {"amount": 4})
    not_a_number = await post_payment_request(runtime, BODY | {"amount": "four"})

    assert [missing.status, not_text.status, not_a_number.status] == [400, 400, 400]
    assert missing.body["message"] == "from_account is required"
    assert stored_payments(store) == []


def test_parse_payment_names_what_to_change() -> None:
    with pytest.raises(InvalidPaymentError, match="amount must be a decimal number"):
        parse_payment(BODY | {"amount": "4,00"})


async def test_slow_dynamodb_answers_503_within_the_budget_and_says_why(
    runtime: Runtime, store: dynamoxy.Client, caplog: pytest.LogCaptureFixture
) -> None:
    fault = testing.inject_fault(store, operation="TransactWriteItems", latency=5, times=1)
    caplog.set_level(logging.WARNING, logger="ledger.api")

    started = time.monotonic()
    response = await post_payment_request(runtime, BODY)
    elapsed = time.monotonic() - started

    assert fault.triggered == 1
    assert response.status == 503
    assert response.headers == {"Retry-After": "1"}
    assert elapsed < 2.0, f"answered after {elapsed:.2f} s"
    assert balances(store) == {"a": Decimal(10), "b": Decimal(0)}
    assert stored_payments(store) == []
    assert "answered 503" in caplog.text
    assert "TransactWriteItems" in caplog.text


async def test_a_request_past_its_budget_is_cut_at_two_seconds(
    runtime: Runtime, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def hangs(client: dynamoxy.Client, request: object) -> None:
        await asyncio.sleep(30)

    monkeypatch.setattr("app.api.post_payment", hangs)
    caplog.set_level(logging.WARNING, logger="ledger.api")

    started = time.monotonic()
    response = await post_payment_request(runtime, BODY)
    elapsed = time.monotonic() - started

    assert response.status == 503
    assert 1.9 < elapsed < 2.2, f"answered after {elapsed:.2f} s"
    assert "2 s budget" in caplog.text


async def test_credentials_that_cannot_be_loaded_answer_503_with_the_reason(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    client = without_credentials(monkeypatch)
    pages = Pages()
    clock = FakeClock()
    runtime = build_runtime(client, clock=clock, page=pages)
    caplog.set_level(logging.WARNING, logger="ledger.api")

    started = time.monotonic()
    response = await post_payment_request(runtime, BODY)
    elapsed = time.monotonic() - started
    await stop(runtime)

    assert response.status == 503
    assert elapsed < 2.0, f"answered after {elapsed:.2f} s"
    assert "could not load AWS credentials" in caplog.text
    assert "nothing was sent to DynamoDB" in caplog.text


async def test_while_draining_new_requests_are_refused_and_running_ones_end(
    store: dynamoxy.Client, pages: Pages, clock: FakeClock
) -> None:
    testing.inject_fault(store, operation="TransactWriteItems", latency=0.3, times=1)
    runtime = await start(FAST, page=pages, client=store, clock=clock)
    running = asyncio.create_task(post_payment_request(runtime, BODY))
    await asyncio.sleep(0.05)

    stopping = asyncio.create_task(stop(runtime))
    await asyncio.sleep(0.01)
    refused = await post_payment_request(runtime, BODY | {"payment_id": "p9"})
    first = await running
    report = await stopping

    assert refused.status == 503
    assert first.status == 200
    assert (report.drained, report.cut, report.closed) == (True, 0, True)
    assert balances(store) == {"a": Decimal(6), "b": Decimal(4)}
