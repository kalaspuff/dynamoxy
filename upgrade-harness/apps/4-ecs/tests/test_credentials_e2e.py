"""The whole chain: a client that loads its credentials from a container endpoint which then fails.

MiniStack (the AWS emulator of the test dependencies) answers DynamoDB. The container endpoint is
a local HTTP server that issues credentials which expire after LIFETIME seconds and, after the
test breaks it, refuses to renew them. The test watches the client's own events, the pages and the
readiness and payments, through the whole episode: working, renewal failing with time left,
expired, and recovered.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import dynamoxy
import pytest

from app import ApiResponse, Runtime, post_payment_request, readiness, start, stop
from app.models import Account, LedgerEntry, Payment
from tests.support import FAST, Pages, closed_port

LIFETIME = 30
"""Seconds the container credentials last: renewal is attempted at half of it."""

BODY: dict[str, object] = {"payment_id": "e2e-1", "from_account": "a", "to_account": "b", "amount": "1.00"}


@dataclass
class ContainerEndpoint:
    url: str
    broken: bool = False
    """When True, the endpoint answers 500 and issues no credentials."""


@pytest.fixture(scope="module")
def ministack() -> Iterator[str]:
    port = closed_port()
    env = dict(os.environ, GATEWAY_PORT=str(port), MINISTACK_HOST="127.0.0.1")
    binary = Path(sys.executable).with_name("ministack")
    process = subprocess.Popen([str(binary)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        _wait_for_port(port)
        yield f"http://127.0.0.1:{port}"
    finally:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=15)


@pytest.fixture
def container(monkeypatch: pytest.MonkeyPatch) -> Iterator[ContainerEndpoint]:
    endpoint = ContainerEndpoint(url="")
    server = ThreadingHTTPServer(("127.0.0.1", 0), _credentials_handler(endpoint))
    endpoint.url = f"http://127.0.0.1:{server.server_address[1]}/creds"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", "/nonexistent/config")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", endpoint.url)
    try:
        yield endpoint
    finally:
        server.shutdown()
        server.server_close()


async def test_renewal_failing_keeps_payments_then_expiry_withdraws_the_task_then_recovery_restores_it(
    ministack: str, container: ContainerEndpoint, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = dynamoxy.Client(region="eu-west-1", endpoint_url=ministack)
    await client.create_tables(Account, Payment, LedgerEntry)
    await Account.create(client, account_id="a", balance=Decimal(100))
    await Account.create(client, account_id="b", balance=Decimal(0))
    pages = Pages()
    settings = replace(
        FAST,
        check_timeout_s=10.0,
        probe_interval_s=0.5,
        probe_grace_s=5.0,
        alert_tick_s=0.1,
        critical_left_s=8.0,
    )
    runtime: Runtime = await start(settings, page=pages, client=client)
    try:
        container.broken = True  # renewal fails from now on

        await _until(lambda: runtime.watch.failing, timeout=LIFETIME)
        left = runtime.watch.left(runtime.now())
        assert left is not None and left > 0, "renewal must fail while the credentials still work"
        assert readiness(runtime).status == 200
        working = await post_payment_request(runtime, BODY)
        assert working.status == 200

        await _until(lambda: "critical" in pages.severities, timeout=LIFETIME)
        assert pages.severities[:2] == ["warning", "critical"]

        await _until(lambda: runtime.watch.ended(runtime.now()), timeout=LIFETIME)
        ended_check = readiness(runtime)
        assert ended_check.status == 503
        assert ended_check.reasons == ("the AWS credentials have expired and cannot be renewed: calls fail",)
        # The expiry is known to whole seconds, so the first refusals may come a moment later.
        refused = await _refused_payment(runtime, "e2e-2")
        assert refused.body == {"error": "unavailable", "retry": True}

        container.broken = False  # the endpoint is back: the next renewal works
        await _until(lambda: "resolved" in pages.severities, timeout=LIFETIME)
        assert readiness(runtime).status == 200
        again = await post_payment_request(runtime, BODY | {"payment_id": "e2e-3"})
        assert again.status == 200
    finally:
        report = await stop(runtime)
        assert report.closed is True
    assert pages.severities == ["warning", "critical", "resolved"]


def _credentials_handler(endpoint: ContainerEndpoint) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if endpoint.broken:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(b"{}")
                return
            expires = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=LIFETIME)
            body = json.dumps(
                {
                    "AccessKeyId": "AKIDTESTONLY",
                    "SecretAccessKey": "test-only-secret",
                    "Token": "test-only-token",
                    "Expiration": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    return Handler


def _wait_for_port(port: int, timeout: float = 30.0) -> None:
    import socket

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.1)
    raise AssertionError(f"MiniStack did not listen on port {port}")


async def _refused_payment(runtime: Runtime, payment_id: str) -> ApiResponse:
    """Posts until the answer is a refusal, which must come within the request budget each time."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10.0
    while True:
        started = loop.time()
        response = await post_payment_request(runtime, BODY | {"payment_id": payment_id})
        assert loop.time() - started < 2.0, "a request past expiry must end within its 2 s budget"
        if response.status == 503:
            return response
        assert response.status == 200, "before the credentials expire, payments go through"
        if loop.time() > deadline:
            raise AssertionError("the credentials did not expire in time")
        await asyncio.sleep(0.1)


async def _until(condition: Callable[[], bool], timeout: float) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            raise AssertionError("the episode did not reach the expected state in time")
        await asyncio.sleep(0.05)
