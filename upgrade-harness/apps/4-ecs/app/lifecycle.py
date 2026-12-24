"""The start and stop of the process.

``start()`` builds the client once, checks that every table can be reached and only then returns
the :class:`Runtime`; the web framework serves requests from it. ``stop()`` withdraws readiness at
once, lets the requests that run end (up to ``drain_timeout_s``), stops the timers and closes the
client (up to ``close_timeout_s``): with the defaults that is 25 of the 30 seconds ECS gives.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from enum import StrEnum

import dynamoxy

from app.credentials import CredentialWatch, Page
from app.settings import Settings

log = logging.getLogger("ledger.lifecycle")

TABLES = ("accounts", "payments", "ledger_entries")
"""The tables of the service, as the models name them."""

type Clock = Callable[[], float]


class State(StrEnum):
    RUNNING = "running"
    DRAINING = "draining"
    STOPPED = "stopped"


class StartupError(RuntimeError):
    """start() could not reach a table, so the process must not serve requests."""


class NotAccepting(RuntimeError):
    """The process is draining or stopped and takes no new request."""


@dataclass(frozen=True, slots=True)
class StopReport:
    """What stop() achieved: whether every request ended, how many were cut, whether the client closed."""

    drained: bool
    cut: int
    closed: bool


class TableProbe:
    """Checks at a pause that every table answers, and how long it has not."""

    def __init__(self, client: dynamoxy.Client, *, timeout_s: float, clock: Clock) -> None:
        self._client = client
        self._timeout_s = timeout_s
        self._clock = clock
        self._failed_since: float | None = None
        self._last_error = ""

    async def check(self) -> None:
        for table in TABLES:
            try:
                with dynamoxy.deadline(self._timeout_s):
                    await self._client.table(table).describe()
            except dynamoxy.DynamoxyError as error:
                if self._failed_since is None:
                    self._failed_since = self._clock()
                self._last_error = f"{type(error).__name__}: {error}"
                return
        self._failed_since = None
        self._last_error = ""

    def failing_for(self, now: float) -> float:
        """Seconds the checks have failed in a row (0 while they answer)."""
        return 0.0 if self._failed_since is None else now - self._failed_since

    @property
    def last_error(self) -> str:
        return self._last_error


class Runtime:
    """What start() built: the client, the credential watch and the table probe, and the requests in flight."""

    def __init__(
        self,
        *,
        settings: Settings,
        client: dynamoxy.Client,
        watch: CredentialWatch,
        probe: TableProbe,
        page: Page,
        clock: Clock,
    ) -> None:
        self.settings = settings
        self.client = client
        self.watch = watch
        self.probe = probe
        self.state = State.RUNNING
        self._page = page
        self._clock = clock
        self._in_flight = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._tasks: dict[str, asyncio.Task[None]] = {}

    @property
    def in_flight(self) -> int:
        """Requests that were admitted and have not ended."""
        return self._in_flight

    @contextlib.asynccontextmanager
    async def admit(self) -> AsyncGenerator[None]:
        """Counts a request while it runs; raises :class:`NotAccepting` once stop() has begun."""
        if self.state is not State.RUNNING:
            raise NotAccepting("the service is shutting down")
        self._in_flight += 1
        self._idle.clear()
        try:
            yield
        finally:
            self._in_flight -= 1
            if self._in_flight == 0:
                self._idle.set()

    def dead_tasks(self) -> list[str]:
        """Names of the background tasks that ended while the process runs (none should)."""
        if self.state is State.STOPPED:
            return []
        return [name for name, task in self._tasks.items() if task.done()]

    def now(self) -> float:
        return self._clock()

    async def stop(self) -> StopReport:
        if self.state is State.STOPPED:
            return StopReport(drained=True, cut=0, closed=True)
        self.state = State.DRAINING
        drained = True
        try:
            async with asyncio.timeout(self.settings.drain_timeout_s):
                await self._idle.wait()
        except TimeoutError:
            drained = False
        cut = self._in_flight
        if cut:
            log.warning("stopping with %d request(s) still running", cut)
        await self._cancel_tasks()
        closed = True
        try:
            async with asyncio.timeout(self.settings.close_timeout_s):
                await self.client.close()
        except TimeoutError:
            closed = False
            log.warning("the client did not close within %s s", self.settings.close_timeout_s)
        self.state = State.STOPPED
        return StopReport(drained=drained, cut=cut, closed=closed)

    def begin(self) -> None:
        """Starts the table probe and the credential alerts; called once by start()."""
        self._tasks["table probe"] = asyncio.create_task(self._probe_loop(), name="table probe")
        self._tasks["credential alerts"] = asyncio.create_task(self._alert_loop(), name="credential alerts")

    async def _cancel_tasks(self) -> None:
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _probe_loop(self) -> None:
        while True:
            await self.probe.check()
            await asyncio.sleep(self.settings.probe_interval_s)

    async def _alert_loop(self) -> None:
        while True:
            await self._deliver_due_alert()
            await asyncio.sleep(self.settings.alert_tick_s)

    async def _deliver_due_alert(self) -> None:
        alert = self.watch.next_alert(self._clock())
        if alert is None:
            return
        try:
            await asyncio.to_thread(self._page, alert.severity, alert.text)
        except Exception:
            log.exception("the %s page could not be sent; it is tried again", alert.severity)
            return
        self.watch.delivered(alert)
        log.log(logging.WARNING if alert.severity != "resolved" else logging.INFO, "paged: %s", alert.text)


async def start(
    settings: Settings,
    *,
    page: Page,
    client: dynamoxy.Client | None = None,
    clock: Clock = time.monotonic,
) -> Runtime:
    """Builds the process once and checks that its tables can be reached.

    ``client`` is used as given (tests pass a memory client); start() then owns it and stop()
    closes it. Without one, a client is made from ``settings.region`` and the AWS chain.

    Raises:
        StartupError: A table could not be described within ``check_timeout_s``, or the credentials
            could not be loaded. The client is closed; the process must not serve requests.
    """
    connection = client if client is not None else dynamoxy.Client(region=settings.region)
    for table in TABLES:
        try:
            with dynamoxy.deadline(settings.check_timeout_s):
                await connection.table(table).describe()
        except dynamoxy.DynamoxyError as error:
            await connection.close()
            raise StartupError(f"the table {table} cannot be reached: {type(error).__name__}: {error}") from error
    watch = CredentialWatch(critical_left_s=settings.critical_left_s)
    connection.on("credentials.*", lambda event: watch.observe(event, clock()))
    runtime = Runtime(
        settings=settings,
        client=connection,
        watch=watch,
        probe=TableProbe(connection, timeout_s=settings.probe_timeout_s, clock=clock),
        page=page,
        clock=clock,
    )
    runtime.begin()
    log.info("started: %s tables reachable", len(TABLES))
    return runtime


async def stop(runtime: Runtime) -> StopReport:
    """Withdraws readiness, lets the running requests end and closes the client.

    Requests that start after stop() began get :class:`NotAccepting`. The report says what was
    cut, so the caller can log it before the process exits.
    """
    report = await runtime.stop()
    log.info("stopped: drained=%s cut=%d closed=%s", report.drained, report.cut, report.closed)
    return report
