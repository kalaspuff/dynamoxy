"""Liveness and readiness for the load balancer. Neither one calls DynamoDB.

Liveness answers whether the process should be restarted: it stays 200 while requests drain,
and fails only when the process has stopped or one of its timers has died. A broken credentials
endpoint must not restart every task at once, so it is not a reason here.

Readiness answers whether the task should get requests. It fails while the process drains, once
the credentials in hand have expired and renewal has not recovered (calls fail), and when the
table checks have failed for longer than ``probe_grace_s``. While renewal fails but the credentials
still work, the task stays ready and says so.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.lifecycle import Runtime, State


@dataclass(frozen=True, slots=True)
class Check:
    """An HTTP status for the load balancer, and the reasons behind it (no values or keys)."""

    status: int
    reasons: tuple[str, ...] = ()


def liveness(runtime: Runtime) -> Check:
    if runtime.state is State.STOPPED:
        return Check(503, ("the process has stopped",))
    dead = runtime.dead_tasks()
    if dead:
        return Check(503, tuple(f"the background task {name} has stopped" for name in dead))
    return Check(200)


def readiness(runtime: Runtime) -> Check:
    if runtime.state is State.DRAINING:
        return Check(503, ("the service is shutting down",))
    if runtime.state is State.STOPPED:
        return Check(503, ("the service has stopped",))
    now = runtime.now()
    if runtime.watch.ended(now):
        return Check(503, ("the AWS credentials have expired and cannot be renewed: calls fail",))
    failing = runtime.probe.failing_for(now)
    if failing > runtime.settings.probe_grace_s:
        return Check(
            503,
            (f"DynamoDB has not answered the table check for {failing:.1f} s: {runtime.probe.last_error}",),
        )
    if runtime.watch.failing:
        left = runtime.watch.left(now)
        timing = "without an expiry" if left is None else f"{max(0, left):.0f} s of credentials left"
        return Check(200, (f"the AWS credentials cannot be renewed, {timing}",))
    return Check(200)
