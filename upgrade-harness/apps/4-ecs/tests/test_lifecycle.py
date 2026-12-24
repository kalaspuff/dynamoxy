"""start() and stop(): a task serves only once its tables answer, and stops within ECS's 30 seconds."""

from __future__ import annotations

import time
from dataclasses import replace

import dynamoxy
import pytest
from dynamoxy import testing

from app import Settings, StartupError, liveness, readiness, start, stop
from app.models import Account, LedgerEntry
from tests.support import FAST, FakeClock, Pages, without_credentials


async def test_start_refuses_when_a_table_cannot_be_reached(pages: Pages, clock: FakeClock) -> None:
    client = testing.memory_client(tables=(Account, LedgerEntry))  # no payments table

    with pytest.raises(StartupError, match="the table payments cannot be reached"):
        await start(FAST, page=pages, client=client, clock=clock)


async def test_start_refuses_without_credentials_within_its_check_timeout(
    monkeypatch: pytest.MonkeyPatch, pages: Pages, clock: FakeClock
) -> None:
    client = without_credentials(monkeypatch)
    settings = replace(FAST, check_timeout_s=1.0)

    started = time.monotonic()
    with pytest.raises(StartupError, match="could not load AWS credentials"):
        await start(settings, page=pages, client=client, clock=clock)

    assert time.monotonic() - started < 4.0


async def test_start_builds_a_task_that_is_live_and_ready(store: dynamoxy.Client, pages: Pages, clock: FakeClock) -> None:
    runtime = await start(FAST, page=pages, client=store, clock=clock)
    try:
        assert liveness(runtime).status == 200
        assert readiness(runtime).status == 200
        assert runtime.dead_tasks() == []
    finally:
        report = await stop(runtime)
    assert report.closed is True


async def test_stop_closes_the_client_and_refuses_later_calls(store: dynamoxy.Client, pages: Pages, clock: FakeClock) -> None:
    runtime = await start(FAST, page=pages, client=store, clock=clock)

    report = await stop(runtime)

    assert (report.drained, report.cut, report.closed) == (True, 0, True)
    with pytest.raises(dynamoxy.ShutdownError):
        await store.table("accounts").describe()
    assert liveness(runtime).status == 503
    assert await stop(runtime) == report  # a second stop changes nothing


async def test_stop_reports_the_requests_it_had_to_cut(store: dynamoxy.Client, pages: Pages, clock: FakeClock) -> None:
    settings = replace(FAST, drain_timeout_s=0.2)
    runtime = await start(settings, page=pages, client=store, clock=clock)
    started = time.monotonic()
    async with runtime.admit():  # a request that does not end before the drain timeout
        report = await stop(runtime)
        elapsed = time.monotonic() - started

    assert (report.drained, report.cut, report.closed) == (False, 1, True)
    assert 0.2 <= elapsed < 1.5, f"stop took {elapsed:.2f} s"


def test_the_settings_leave_ecs_time_to_kill_the_task() -> None:
    with pytest.raises(ValueError, match="30 s ECS gives"):
        Settings(drain_timeout_s=23.0, close_timeout_s=5.0)
    with pytest.raises(ValueError, match="at most half of request_budget_s"):
        Settings(database_deadline_s=1.5, request_budget_s=2.0)
    with pytest.raises(ValueError, match="positive number of seconds"):
        Settings(request_budget_s=0)
    assert Settings().drain_timeout_s + Settings().close_timeout_s == 25.0
