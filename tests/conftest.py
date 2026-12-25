"""Shared fixtures.

* ``name``: unique resource names, so tests never collide (also on a shared emulator).
* ``emulator_endpoint``: URL of the DynamoDB emulator (MiniStack). Uses
  ``DYNAMOXY_TEST_ENDPOINT_URL`` when set; otherwise starts MiniStack for the test session on a
  free port (no Docker: it is a pip package in the test dependency group), one per worker when
  the tests run in parallel (``-n auto``, pytest-xdist).
* ``backend`` / ``client_factory`` / ``client``: integration scenarios run once per backend - the
  in-memory DynamoDB and the emulator (marked ``e2e``, so ``pytest -m "not e2e"`` skips it).
  ``target`` tells which emulator it is (MiniStack, or LocalStack through
  ``DYNAMOXY_TEST_ENDPOINT_URL``; docs/parity shows how to run it).
  Emulator clients get a unique ``table_prefix`` per test, and their tables are deleted after it.

``DYNAMOXY_TEST_EVENT_LOOP=uvloop`` runs every async test on uvloop's event loop instead of
asyncio's (one CI job runs the runtime tests and the integration suite that way).
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from hypothesis import settings

import dynamoxy
from dynamoxy import testing
from tests import draws, socketpairs

if sys.platform == "win32":
    # Each event loop makes a pair, and CPython's waits without a limit for a connection that may never arrive.
    socket.socketpair = socketpairs.socketpair

# How to start the emulator ("{port}" is replaced by a free port) and how to tell it is ready.
EMULATOR_COMMAND = ["ministack"]
EMULATOR_ENV = {"GATEWAY_PORT": "{port}", "LOG_LEVEL": "WARNING"}
HEALTH_PATH = "/_ministack/health"

# HYPOTHESIS_PROFILE=long runs property tests with thousands of examples (the scheduled fuzzing
# workflow does); tests that set max_examples themselves keep it, but the state machines of
# test_model_invariants.py take the profile's.
settings.register_profile("long", max_examples=int(os.environ.get("HYPOTHESIS_MAX_EXAMPLES", "2000")), deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))


def pytest_report_header() -> str:
    return f"seed of the drawn cases: DYNAMOXY_TEST_SEED={draws.SEED} (tests/draws.py)"


FAST_RETRIES = dynamoxy.RetryPolicy(max_attempts=4, base_delay=0.001, max_delay=0.01)


EVENT_LOOPS = ("asyncio", "uvloop")


class UvloopLoops:
    """Runs async tests on uvloop's event loop (registered for ``DYNAMOXY_TEST_EVENT_LOOP=uvloop``)."""

    def pytest_asyncio_loop_factories(self, config: pytest.Config, item: pytest.Item) -> dict[str, Any]:
        import uvloop

        return {"uvloop": uvloop.new_event_loop}


def pytest_configure(config: pytest.Config) -> None:
    event_loop = os.environ.get("DYNAMOXY_TEST_EVENT_LOOP", "asyncio")
    if event_loop not in EVENT_LOOPS:
        raise pytest.UsageError(f"DYNAMOXY_TEST_EVENT_LOOP must be one of {', '.join(EVENT_LOOPS)}, not {event_loop!r}")
    if event_loop == "uvloop":
        try:
            import uvloop  # noqa: F401
        except ImportError as error:
            raise pytest.UsageError(
                "DYNAMOXY_TEST_EVENT_LOOP=uvloop needs uvloop installed (not on Windows)"
            ) from error
        config.pluginmanager.register(UvloopLoops(), "dynamoxy-uvloop")


def unique_name(prefix: str = "t") -> str:
    """A resource name that does not collide between tests."""
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


@pytest.fixture
def name() -> Callable[[str], str]:
    return unique_name


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _claim_port() -> tuple[int, Path]:
    """A free port that no other worker of this machine has claimed (one file per port, created exclusively).

    Workers pick ports by binding port 0 and closing it again, so two of them can pick the same one before
    either emulator binds it: the claim makes that impossible, and with it a health answer from another
    worker's emulator. The file stays until the emulator stops.
    """
    claims = Path(tempfile.gettempdir()) / "dynamoxy-test-ports"
    claims.mkdir(exist_ok=True)
    while True:
        port = _free_port()
        claim = claims / str(port)
        try:
            claim.touch(exist_ok=False)
        except FileExistsError:
            continue
        return port, claim


class EmulatorExitedError(RuntimeError):
    """The emulator process ended before it was healthy (usually: its port was taken)."""


def _log_tail(log: Path, lines: int = 40) -> str:
    try:
        text = log.read_text(errors="replace")
    except OSError as error:
        return f"(the log could not be read: {error})"
    return "\n".join(text.splitlines()[-lines:]) or "(the log is empty)"


def _wait_healthy(url: str, process: subprocess.Popen[bytes], log: Path, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise EmulatorExitedError(
                f"the emulator exited with code {process.returncode}; its log ends:\n{_log_tail(log)}"
            )
        try:
            with urllib.request.urlopen(f"{url}{HEALTH_PATH}", timeout=2) as response:
                healthy = response.status == 200
            if healthy:
                # A 200 may come from another worker's emulator on the same port, while ours is about to
                # exit because the port is taken: it must still be running a moment after the answer.
                time.sleep(0.5)
                if process.poll() is None:
                    return
                continue
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(
        f"the emulator at {url} did not become healthy within {timeout} seconds; its log ends:\n{_log_tail(log)}"
    )


def _stop(process: subprocess.Popen[bytes]) -> None:
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


START_ATTEMPTS = 4


def _start_emulator(directory: Path) -> tuple[str, subprocess.Popen[bytes], Path]:
    """Starts the emulator on a free port; a port taken between choosing and binding it means a fresh one.

    The port is chosen by binding port 0 and closing the socket again, so another worker's emulator
    (or an outgoing connection) can take it before the emulator binds it, and the emulator exits.
    Each attempt has its own log and state directories, so workers never share files either.
    """
    failure: EmulatorExitedError | None = None
    for attempt in range(START_ATTEMPTS):
        port, claim = _claim_port()
        workdir = directory / f"attempt-{attempt}"
        workdir.mkdir()
        command = [part.format(port=port) for part in EMULATOR_COMMAND]
        env = {**os.environ, **{key: value.format(port=port) for key, value in EMULATOR_ENV.items()}}
        # MiniStack keeps state and S3 data under /tmp by default.
        env.setdefault("STATE_DIR", str(workdir / "state"))
        env.setdefault("S3_DATA_DIR", str(workdir / "s3"))
        log = workdir / "emulator.log"
        with log.open("wb") as output:
            process = subprocess.Popen(command, env=env, stdout=output, stderr=subprocess.STDOUT)
        url = f"http://127.0.0.1:{port}"
        try:
            _wait_healthy(url, process, log)
        except EmulatorExitedError as error:
            failure = error
            claim.unlink(missing_ok=True)
            continue
        except BaseException:
            _stop(process)
            claim.unlink(missing_ok=True)
            raise
        return url, process, claim
    assert failure is not None
    raise RuntimeError(f"the emulator did not start in {START_ATTEMPTS} attempts; the last one: {failure}")


@pytest.fixture(scope="session")
def emulator_endpoint(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    configured = os.environ.get("DYNAMOXY_TEST_ENDPOINT_URL")
    if configured:
        yield configured.rstrip("/")
        return
    if shutil.which(EMULATOR_COMMAND[0]) is None:
        pytest.skip(f"{EMULATOR_COMMAND[0]} is not installed and DYNAMOXY_TEST_ENDPOINT_URL is not set")
    url, process, claim = _start_emulator(tmp_path_factory.mktemp("emulator"))
    try:
        yield url
    finally:
        _stop(process)
        claim.unlink(missing_ok=True)


@pytest.fixture(params=["memory", pytest.param("emulator", marks=pytest.mark.e2e)])
def backend(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture(scope="session")
def emulator_kind(emulator_endpoint: str) -> str:
    """``"ministack"`` or ``"localstack"`` (DynamoDB Local inside): what the emulator is.

    MiniStack answers LocalStack's health path too, so it is told apart by its own.
    """
    try:
        with urllib.request.urlopen(f"{emulator_endpoint}{HEALTH_PATH}", timeout=2) as response:
            return "ministack" if response.status == 200 else "localstack"
    except urllib.error.HTTPError as error:  # LocalStack: 501
        error.close()
        return "localstack"
    except OSError:
        return "localstack"


@pytest.fixture
def target(backend: str, request: pytest.FixtureRequest) -> str:
    """What a test runs against: ``"memory"``, ``"ministack"`` or ``"localstack"``.

    For the gaps of an emulator (docs/parity): LocalStack's free edition has no backups or
    point-in-time recovery, for example.
    """
    return "memory" if backend == "memory" else str(request.getfixturevalue("emulator_kind"))


type ClientFactory = Callable[..., dynamoxy.Client]


def emulator_client(endpoint: str, **options: Any) -> dynamoxy.Client:
    """A client for the emulator (dummy credentials, fast retries)."""
    options.setdefault("retry", FAST_RETRIES)
    return dynamoxy.Client(
        endpoint_url=endpoint,
        region="us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        **options,
    )


@pytest.fixture
async def client_factory(backend: str, request: pytest.FixtureRequest) -> AsyncIterator[ClientFactory]:
    """Creates clients on the parametrized backend and cleans up after the test."""
    created: list[dynamoxy.Client] = []
    endpoint = request.getfixturevalue("emulator_endpoint") if backend == "emulator" else None
    prefix = f"{unique_name('dx')}-"

    def factory(**options: Any) -> dynamoxy.Client:
        if endpoint is None:
            client = testing.memory_client(**options)
        else:
            options.setdefault("table_prefix", prefix)
            client = emulator_client(endpoint, **options)
        created.append(client)
        return client

    yield factory
    if endpoint is not None:
        cleaner = emulator_client(endpoint)
        try:
            for table in await cleaner.list_tables():
                if table.startswith(prefix):
                    await cleaner.table(table).delete_table(wait=False, missing_ok=True)
        finally:
            await cleaner.close()
    for client in created:
        await client.close()


@pytest.fixture
async def client(client_factory: ClientFactory) -> dynamoxy.Client:
    """A client on the parametrized backend."""
    return client_factory()
