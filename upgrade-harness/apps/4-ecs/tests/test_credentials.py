"""Credential alerts: one warning, one critical under ten minutes, one resolved, and no request needed."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import dynamoxy

from app import Runtime, start, stop
from app.credentials import CredentialWatch
from tests.support import FAST, FakeClock, Pages, recovered, renewal_failed


def watch() -> CredentialWatch:
    return CredentialWatch(critical_left_s=600)


def drive(watch_: CredentialWatch, clock: FakeClock) -> list[str]:
    """Asks for the due alert until none is due, as the timer does, and returns their severities."""
    severities: list[str] = []
    while (alert := watch_.next_alert(clock.now)) is not None:
        severities.append(alert.severity)
        watch_.delivered(alert)
    return severities


def test_a_renewal_failure_pages_one_warning_however_often_it_is_reported() -> None:
    clock = FakeClock()
    state = watch()
    for _ in range(5):
        state.observe(renewal_failed(expires_in_s=3000), clock.now)

    assert drive(state, clock) == ["warning"]
    clock.advance(60)
    state.observe(renewal_failed(expires_in_s=2940), clock.now)
    assert drive(state, clock) == []


def test_the_warning_says_what_failed_and_how_long_is_left() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=1800, error="the container credentials endpoint answered 500"), clock.now)

    alert = state.next_alert(clock.now)

    assert alert is not None and alert.severity == "warning"
    assert alert.text == (
        "AWS credentials of the ledger cannot be renewed: the container credentials endpoint answered 500. "
        "The credentials in use expire in 30 minutes; payments work until then."
    )


def test_a_critical_page_follows_when_less_than_ten_minutes_are_left() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=1500), clock.now)
    assert drive(state, clock) == ["warning"]

    clock.advance(900)  # 600 s left: not yet under ten minutes
    assert drive(state, clock) == []

    clock.advance(1)  # 599 s left
    alert = state.next_alert(clock.now)
    assert alert is not None and alert.severity == "critical"
    assert alert.text == (
        "AWS credentials of the ledger still cannot be renewed: the container credentials endpoint answered 500. "
        "9 minutes are left before DynamoDB calls fail; payments fail after that."
    )
    state.delivered(alert)
    clock.advance(100)
    assert drive(state, clock) == []


def test_a_renewal_that_is_short_on_time_pages_warning_and_critical_at_once() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=120), clock.now)

    assert drive(state, clock) == ["warning", "critical"]


def test_recovery_pages_resolved_once_and_a_new_problem_pages_again() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=1500), clock.now)
    clock.advance(1000)
    assert drive(state, clock) == ["warning", "critical"]

    state.observe(recovered(), clock.now)
    assert drive(state, clock) == ["resolved"]
    assert drive(state, clock) == []

    state.observe(renewal_failed(expires_in_s=3000), clock.now)
    assert drive(state, clock) == ["warning"]


def test_a_problem_that_recovers_before_it_was_paged_pages_nothing() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=3000), clock.now)
    state.observe(recovered(), clock.now)

    assert drive(state, clock) == []


def test_credentials_that_do_not_expire_never_page_critical() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=None), clock.now)
    clock.advance(10_000)

    assert drive(state, clock) == ["warning"]
    assert state.ended(clock.now) is False


def test_expired_credentials_are_ended_and_say_so() -> None:
    clock = FakeClock()
    state = watch()
    state.observe(renewal_failed(expires_in_s=60), clock.now)
    clock.advance(61)

    alert = state.next_alert(clock.now)

    assert state.ended(clock.now) is True
    assert alert is not None and alert.severity == "warning"
    assert "have expired" in alert.text


async def test_the_timer_pages_without_any_request(pages: Pages, clock: FakeClock, store: dynamoxy.Client) -> None:
    runtime: Runtime = await start(FAST, page=pages, client=store, clock=clock)
    try:
        runtime.watch.observe(renewal_failed(expires_in_s=1500), clock.now)
        await _until(lambda: pages.severities == ["warning"])

        clock.advance(1000)
        await _until(lambda: pages.severities == ["warning", "critical"])

        runtime.watch.observe(recovered(), clock.now)
        await _until(lambda: pages.severities == ["warning", "critical", "resolved"])
        await asyncio.sleep(0.05)
        assert pages.severities == ["warning", "critical", "resolved"]
    finally:
        await stop(runtime)


async def test_a_page_that_fails_is_sent_again_and_only_once_delivered(
    pages: Pages, clock: FakeClock, store: dynamoxy.Client
) -> None:
    runtime = await start(FAST, page=pages, client=store, clock=clock)
    try:
        pages.fail_next = 2
        runtime.watch.observe(renewal_failed(expires_in_s=3000), clock.now)

        await _until(lambda: pages.severities == ["warning"])
        await asyncio.sleep(0.05)
        assert pages.severities == ["warning"]
    finally:
        await stop(runtime)


async def _until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            raise AssertionError("the page did not come")
        await asyncio.sleep(0.01)
