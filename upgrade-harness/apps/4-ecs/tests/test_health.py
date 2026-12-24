"""Liveness and readiness: what takes a task out of the load balancer, and what does not."""

from __future__ import annotations

import asyncio

import dynamoxy
from dynamoxy import testing

from app import Runtime, liveness, readiness, stop
from tests.support import FakeClock, Pages, build_runtime, recovered, renewal_failed


async def test_a_running_task_is_live_and_ready(runtime: Runtime) -> None:
    assert liveness(runtime).status == 200
    assert readiness(runtime).status == 200


async def test_draining_is_not_ready_but_stays_live(runtime: Runtime) -> None:
    async with runtime.admit():  # a request still running keeps stop() draining
        stopping = asyncio.create_task(stop(runtime))
        await asyncio.sleep(0.01)

        assert liveness(runtime).status == 200
        check = readiness(runtime)
        assert check.status == 503
        assert check.reasons == ("the service is shutting down",)
    await stopping


async def test_a_stopped_task_is_neither_live_nor_ready(runtime: Runtime) -> None:
    await stop(runtime)

    assert liveness(runtime).status == 503
    assert readiness(runtime).status == 503


async def test_renewal_failing_with_time_left_keeps_the_task_ready(
    store: dynamoxy.Client, clock: FakeClock, pages: Pages
) -> None:
    runtime = build_runtime(store, clock=clock, page=pages)
    runtime.watch.observe(renewal_failed(expires_in_s=900), clock.now)

    clock.advance(600)
    check = readiness(runtime)

    assert check.status == 200
    assert check.reasons == ("the AWS credentials cannot be renewed, 300 s of credentials left",)
    assert liveness(runtime).status == 200


async def test_expired_credentials_that_cannot_be_renewed_withdraw_readiness_not_liveness(
    store: dynamoxy.Client, clock: FakeClock, pages: Pages
) -> None:
    runtime = build_runtime(store, clock=clock, page=pages)
    runtime.watch.observe(renewal_failed(expires_in_s=900), clock.now)

    clock.advance(901)
    check = readiness(runtime)

    assert check.status == 503
    assert check.reasons == ("the AWS credentials have expired and cannot be renewed: calls fail",)
    assert liveness(runtime).status == 200

    runtime.watch.observe(recovered(), clock.now)
    assert readiness(runtime).status == 200


async def test_a_short_table_check_failure_keeps_the_task_ready(
    store: dynamoxy.Client, clock: FakeClock, pages: Pages
) -> None:
    runtime = build_runtime(store, clock=clock, page=pages)
    testing.inject_fault(store, operation="DescribeTable", error="unavailable", times=None)
    await runtime.probe.check()

    clock.advance(0.2)  # the grace is 0.3 s in the tests
    assert readiness(runtime).status == 200

    testing.clear_faults(store)
    await runtime.probe.check()
    assert readiness(runtime).status == 200


async def test_a_table_check_failing_past_the_grace_withdraws_readiness(
    store: dynamoxy.Client, clock: FakeClock, pages: Pages
) -> None:
    runtime = build_runtime(store, clock=clock, page=pages)
    testing.inject_fault(store, operation="DescribeTable", error="unavailable", times=None)
    await runtime.probe.check()

    clock.advance(0.4)
    check = readiness(runtime)

    assert check.status == 503
    assert len(check.reasons) == 1
    assert check.reasons[0].startswith("DynamoDB has not answered the table check for 0.4 s: ")
    assert "ServiceUnavailable" in check.reasons[0]
