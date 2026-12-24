"""Settings of the process: budgets and cadences, with the limits ECS sets."""

from __future__ import annotations

from dataclasses import dataclass

ECS_STOP_TIMEOUT_S = 30.0
"""Seconds ECS gives a task between SIGTERM and SIGKILL (the container's stopTimeout)."""


@dataclass(frozen=True, slots=True)
class Settings:
    """Budgets (seconds) and cadences of one process.

    Attributes:
        region: AWS region; ``None`` uses the standard configuration chain.
        request_budget_s: The whole of one request, answered 503 when it runs out.
        database_deadline_s: The time limit of the DynamoDB calls of a request. Kept under
            half the request budget: a write the limit cuts is settled by a read that runs for
            as long again.
        check_timeout_s: The table check that start() makes before the process is healthy.
        probe_interval_s: Pause between two table checks while the process runs.
        probe_timeout_s: Time limit of one table check.
        probe_grace_s: How long table checks may fail before readiness is withdrawn.
        alert_tick_s: How often the credential alerts are evaluated.
        critical_left_s: Time left before calls fail at which the warning becomes critical.
        drain_timeout_s: How long stop() waits for running requests to end.
        close_timeout_s: How long stop() waits for the client to close.
    """

    region: str | None = None
    request_budget_s: float = 2.0
    database_deadline_s: float = 0.9
    check_timeout_s: float = 10.0
    probe_interval_s: float = 5.0
    probe_timeout_s: float = 2.0
    probe_grace_s: float = 10.0
    alert_tick_s: float = 1.0
    critical_left_s: float = 600.0
    drain_timeout_s: float = 20.0
    close_timeout_s: float = 5.0

    def __post_init__(self) -> None:
        for name in (
            "request_budget_s",
            "database_deadline_s",
            "check_timeout_s",
            "probe_interval_s",
            "probe_timeout_s",
            "probe_grace_s",
            "alert_tick_s",
            "critical_left_s",
            "drain_timeout_s",
            "close_timeout_s",
        ):
            value = getattr(self, name)
            if not 0 < value < 1e6:
                raise ValueError(f"{name} must be a positive number of seconds, not {value!r}")
        if self.database_deadline_s * 2 > self.request_budget_s:
            raise ValueError("database_deadline_s must be at most half of request_budget_s")
        if self.drain_timeout_s + self.close_timeout_s > ECS_STOP_TIMEOUT_S - 5:
            raise ValueError("drain_timeout_s + close_timeout_s must leave 5 s of the 30 s ECS gives a task")
