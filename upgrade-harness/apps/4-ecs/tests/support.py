"""Helpers shared by the tests: a store with accounts, a fake clock and a recorder for pages."""

from __future__ import annotations

import socket
from decimal import Decimal
from typing import Any

import dynamoxy
import pytest
from dynamoxy import Event, EventKind, testing

from app.credentials import CredentialWatch
from app.lifecycle import Runtime, TableProbe
from app.models import Account, LedgerEntry, Payment
from app.settings import Settings

FAST = Settings(
    database_deadline_s=0.9,
    check_timeout_s=2.0,
    probe_interval_s=0.05,
    probe_timeout_s=1.0,
    probe_grace_s=0.3,
    alert_tick_s=0.01,
    drain_timeout_s=2.0,
    close_timeout_s=2.0,
)


class FakeClock:
    """A clock the test moves: deadlines of credentials and grace periods run on it."""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Pages:
    """Stands in for the product owner's page(): records every (severity, text) it is given."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.fail_next = 0

    def __call__(self, severity: str, text: str) -> None:
        if self.fail_next:
            self.fail_next -= 1
            raise OSError("the paging service did not answer")
        self.sent.append((severity, text))

    @property
    def severities(self) -> list[str]:
        return [severity for severity, _ in self.sent]


def memory_store(balances: dict[str, Decimal] | None = None) -> dynamoxy.Client:
    """An in-memory DynamoDB with the service's tables and the given accounts."""
    client = testing.memory_client(tables=(Account, Payment, LedgerEntry))
    opening = {"a": Decimal(10), "b": Decimal(0)} if balances is None else balances
    testing.load(client, *(Account(account_id=name, balance=value) for name, value in opening.items()))
    return client


def balances(client: dynamoxy.Client) -> dict[str, Decimal]:
    return {str(item["account_id"]): Decimal(str(item["balance"])) for item in testing.items(client, Account)}


def stored_payments(client: dynamoxy.Client) -> list[dict[str, Any]]:
    return testing.items(client, Payment)


def stored_entries(client: dynamoxy.Client) -> list[dict[str, Any]]:
    return testing.items(client, LedgerEntry)


def build_runtime(
    client: dynamoxy.Client, *, clock: FakeClock, page: Pages, settings: Settings = FAST
) -> Runtime:
    """A runtime without its timers: the test moves its clock and calls its checks itself."""
    return Runtime(
        settings=settings,
        client=client,
        watch=CredentialWatch(critical_left_s=settings.critical_left_s),
        probe=TableProbe(client, timeout_s=settings.probe_timeout_s, clock=clock),
        page=page,
        clock=clock,
    )


def renewal_failed(expires_in_s: int | None, error: str = "the container credentials endpoint answered 500") -> Event:
    """The event the client emits when credentials cannot be renewed (as the real one carries it)."""
    fields: dict[str, str] = {"source": "container", "error": error, "failures": "1"}
    if expires_in_s is not None:
        fields["expires_in_s"] = str(expires_in_s)
    return Event(EventKind.CREDENTIALS_RENEWAL_FAILED, "the AWS credentials could not be renewed", fields, "warning")


def recovered() -> Event:
    return Event(EventKind.CREDENTIALS_RECOVERED, "the AWS credentials were renewed", {}, "info")


def without_credentials(monkeypatch: pytest.MonkeyPatch) -> dynamoxy.Client:
    """A real client whose credentials cannot be loaded: no keys, and a container endpoint that is down."""
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", "/nonexistent/config")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:{closed_port()}/creds")
    return dynamoxy.Client(region="eu-west-1", endpoint_url=f"http://127.0.0.1:{closed_port()}")


def closed_port() -> int:
    """A port with nothing listening on it."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])
