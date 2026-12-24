"""Events: what dynamoxy does, for logging and hooks.

The Rust core records its events (retries, throttling, unprocessed batch items, table changes) in
a bounded buffer; the client pulls them and dispatches them on the event loop, so Rust threads
never call into Python. The Python layer adds its own events (every operation's outcome, the
client's lifecycle, hook failures).

Subscribe with :meth:`dynamoxy.Client.on`::

    @client.on("request.*")
    def log_retries(event: dynamoxy.Event) -> None:
        print(event.kind, event.fields)

Events are logged through the standard :mod:`logging` module, one logger per category
(``dynamoxy.request``, ``dynamoxy.operation``, ...). Fields carry names, ids, sizes and
durations - never item contents.
"""

from __future__ import annotations

import asyncio
import contextvars
import fnmatch
import inspect
import logging
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import report_failure, strings

if TYPE_CHECKING:
    from collections.abc import Iterable

__all__ = ["Event", "EventDispatcher", "EventHook", "EventKind", "LoggingConfig"]

_logger = logging.getLogger("dynamoxy")


class EventKind(StrEnum):
    """Every kind of event.

    The first members mirror ``EventKind`` in ``crates/dynamoxy-core/src/events.rs`` in the same
    order (``scripts/check_consistency.py`` checks it); the members after them are emitted by the
    Python layer.
    """

    REQUEST_RETRY = "request.retry"
    REQUEST_THROTTLED = "request.throttled"
    REQUEST_GAVE_UP = "request.gave_up"
    REQUEST_OUTCOME_UNKNOWN = "request.outcome_unknown"
    REQUEST_SLOW = "request.slow"
    REQUEST_QUEUED = "request.queued"
    BATCH_UNPROCESSED = "batch.unprocessed"
    BATCH_INCOMPLETE = "batch.incomplete"
    TABLE_CREATED = "table.created"
    TABLE_UPDATED = "table.updated"
    TABLE_DELETED = "table.deleted"
    CREDENTIALS_RENEWAL_FAILED = "credentials.renewal_failed"
    CREDENTIALS_RECOVERED = "credentials.recovered"
    # Emitted by the Python layer:
    CLIENT_CONNECTED = "client.connected"
    CLIENT_CLOSED = "client.closed"
    OPERATION_SUCCEEDED = "operation.succeeded"
    OPERATION_FAILED = "operation.failed"
    HOOK_FAILED = "hook.failed"
    EVENTS_DROPPED = "events.dropped"
    REQUEST_OUTCOME_SETTLED = "request.outcome_settled"
    ITEM_DECODE_FAILED = "item.decode_failed"
    ITEM_REWRITE_FAILED = "item.rewrite_failed"
    REWRITE_PROGRESS = "rewrite.progress"
    REWRITE_FINISHED = "rewrite.finished"
    STREAM_TABLE_SKIPPED = "stream.table_skipped"


#: Default level and description of the kinds the Python layer emits (the Rust kinds come from
#: ``dynamoxy._core.event_kinds()``).
PYTHON_EVENT_KINDS: dict[EventKind, tuple[str, str]] = {
    EventKind.CLIENT_CONNECTED: ("info", "The client connected to DynamoDB (or created its in-memory backend)."),
    EventKind.CLIENT_CLOSED: ("info", "The client was closed."),
    EventKind.OPERATION_SUCCEEDED: (
        "debug",
        "An operation succeeded (operation, table, duration, attempts, consumed capacity, item counts).",
    ),
    EventKind.OPERATION_FAILED: ("info", "An operation failed (operation, table, error code, attempts)."),
    EventKind.HOOK_FAILED: ("error", "An event hook raised an exception (the operation was not affected)."),
    EventKind.EVENTS_DROPPED: ("warning", "Core events were dropped because the event buffer was full."),
    EventKind.REQUEST_OUTCOME_SETTLED: (
        "info",
        "A model write or a transaction commit found that a write with an unknown outcome was applied by an "
        "earlier attempt (its write id is stored, or the item a delete removes with its guards is gone), and "
        "completed the call.",
    ),
    EventKind.ITEM_DECODE_FAILED: (
        "warning",
        "A read with an on_decode_error handler left out a stored item that does not decode (model, table, "
        "operation, the fields that failed).",
    ),
    EventKind.ITEM_REWRITE_FAILED: (
        "warning",
        "The transform, a hook or the save of an item failed in a rewrite() with an on_error handler (model, table, "
        "error class, and whether the item was written: an after_save hook fails after the write).",
    ),
    EventKind.REWRITE_PROGRESS: (
        "debug",
        "A rewrite() handled a page of a segment (model, table, segment, items read, written, skipped and failed "
        "so far).",
    ),
    EventKind.REWRITE_FINISHED: (
        "info",
        "A rewrite() reached the end of the table (model, table, items read, written, skipped and failed, duration).",
    ),
    EventKind.STREAM_TABLE_SKIPPED: (
        "warning",
        "streams.changes(client=...) skipped the records of a table that none of its models is stored in (table, the "
        "tables expected), once for each table of a call: often a wrong table_prefix or table_names.",
    ),
}

#: The hooks that the current code runs in, outermost first: the calls that a hook makes, also in the tasks it
#: starts, tell it nothing (see :meth:`EventDispatcher.dispatch_event`).
_RUNNING_HOOKS: ContextVar[tuple[EventHook, ...]] = ContextVar("dynamoxy_running_hooks", default=())

_LEVELS = {"debug": logging.DEBUG, "info": logging.INFO, "warning": logging.WARNING, "error": logging.ERROR}


@dataclass(frozen=True, slots=True)
class Event:
    """Something that happened.

    Attributes:
        kind: What happened.
        message: Human readable summary.
        fields: Structured context (names, ids, sizes, durations; never item contents): text in
            the core's events, Python values in ``operation.*``.
        level: Severity (``"debug"``, ``"info"``, ``"warning"``, ``"error"``).
        timestamp: When the Python layer received the event (seconds since the epoch).
    """

    kind: EventKind
    message: str
    fields: Mapping[str, Any] = field(default_factory=dict)
    level: str = "info"
    timestamp: float = field(default_factory=time.time)

    @property
    def category(self) -> str:
        """The part before the dot (``"request"`` for ``request.retry``)."""
        return self.kind.value.split(".", 1)[0]


type EventHook = Callable[[Event], None] | Callable[[Event], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class LoggingConfig:
    """How events are logged.

    Each event is logged to the logger ``dynamoxy.<category>`` at its level, with the event in
    ``record.dynamoxy`` and (by default) its fields in the message.

    Attributes:
        enabled: Log events at all.
        levels: Level overrides by kind or glob (``{"request.retry": "debug", "operation.*": "info"}``).
            An exact kind wins over globs, and of the globs that match a kind the longest wins
            (``"request.gave_*"`` over ``"request.*"``, which wins over ``"*"``); of globs as long,
            the first in the mapping.
        disabled: Kinds or globs never logged, as a list or tuple.
        include_fields: Append ``key=value`` fields to the message.
    """

    enabled: bool = True
    levels: Mapping[str, str] = field(default_factory=dict)
    disabled: tuple[str, ...] = ()
    include_fields: bool = True

    def __post_init__(self) -> None:
        if isinstance(self.levels, str) or not isinstance(self.levels, Mapping):
            raise TypeError(
                f"LoggingConfig.levels takes a dict of levels by kind or glob, got {type(self.levels).__name__}"
            )
        object.__setattr__(self, "disabled", strings(self.disabled, "LoggingConfig.disabled"))
        for pattern, level in self.levels.items():
            if level not in _LEVELS:
                raise ValueError(f"LoggingConfig.levels[{pattern!r}] must be one of {sorted(_LEVELS)}, got {level!r}")

    def level_for(self, kind: EventKind, default: str) -> str | None:
        """The level to log ``kind`` at, or ``None`` when it is not logged."""
        if not self.enabled or any(fnmatch.fnmatchcase(kind.value, pattern) for pattern in self.disabled):
            return None
        levels = self.levels
        exact = levels.get(kind.value)
        if exact is not None:
            return exact
        chosen: str | None = None
        longest = -1
        for pattern, level in levels.items():
            if len(pattern) > longest and fnmatch.fnmatchcase(kind.value, pattern):
                chosen, longest = level, len(pattern)
        return default if chosen is None else chosen


def _default_levels() -> dict[EventKind, str]:
    from dynamoxy._core import event_kinds

    levels = {EventKind(name): level for name, level, _ in event_kinds()}
    levels.update({kind: level for kind, (level, _) in PYTHON_EVENT_KINDS.items()})
    return levels


class _Route:
    """Where events of one kind go: the matching hooks and the logger (cached per kind)."""

    __slots__ = ("hooks", "level", "logger")

    def __init__(self, hooks: tuple[EventHook, ...], logger: logging.Logger | None, level: int) -> None:
        self.hooks = hooks
        self.logger = logger
        self.level = level


class EventDispatcher:
    """Routes events to logging and hooks. A failing hook never breaks the library.

    Sync hooks run inline; async hooks run as tasks on the event loop (``drain()`` waits for
    those of the current loop).
    """

    def __init__(self, logging_config: LoggingConfig | None = None, *, max_tasks: int = 1000) -> None:
        self.logging: LoggingConfig = logging_config if logging_config is not None else LoggingConfig()
        self._hooks: list[tuple[str, EventHook]] = []
        self._tasks: set[asyncio.Task[None]] = set()
        # Async hook tasks running at once (Client(hook_tasks=...)): past it, events are dropped
        # for async hooks rather than starting ever more tasks.
        self._max_tasks = max_tasks
        #: Events not delivered to an async hook because ``hook_tasks`` were running.
        self.dropped_hooks: int = 0
        self._dropping = 0  # dropped since the last report
        self._levels = _default_levels()
        self._on_change: Callable[[], None] | None = None
        # Routes by kind for the logging configuration in `_routes_logging` and the current hooks
        # (pattern matching is the costly part; logger levels are still checked on every event).
        self._routes: dict[EventKind, _Route] = {}
        # A route computed while a hook was added or removed (another thread's call) must not be
        # stored: it would miss the hook until the next change. Changes bump the version.
        self._routes_version = 0
        self._routes_lock = threading.Lock()
        self._routes_logging: LoggingConfig | None = None
        self._routes_levels: dict[str, str] = {}

    def on_change(self, callback: Callable[[], None]) -> None:
        """Calls ``callback`` whenever the set of wanted kinds may have changed."""
        self._on_change = callback

    def subscribe(self, pattern: str | EventKind, hook: EventHook) -> Callable[[], None]:
        """Calls ``hook`` for every event whose kind matches ``pattern`` (a kind or a glob).

        Returns:
            A function that removes the subscription.

        Raises:
            ValueError: ``pattern`` matches no event kind (probably a typo).
        """
        text = pattern.value if isinstance(pattern, EventKind) else pattern
        if not any(fnmatch.fnmatchcase(kind.value, text) for kind in EventKind):
            known = ", ".join(kind.value for kind in EventKind)
            raise ValueError(f"event pattern {text!r} matches no event kind; kinds: {known}")
        entry = (text, hook)
        self._hooks.append(entry)
        self._changed()

        def unsubscribe() -> None:
            if entry in self._hooks:
                self._hooks.remove(entry)
                self._changed()

        return unsubscribe

    def _changed(self) -> None:
        with self._routes_lock:
            self._routes_version += 1
            self._routes.clear()
        if self._on_change is not None:
            self._on_change()

    def _route(self, kind: EventKind) -> _Route:
        config = self.logging
        # The configuration is frozen, but its `levels` mapping could still be changed in place.
        if self._routes_logging is not config or self._routes_levels != config.levels:
            with self._routes_lock:
                self._routes_version += 1
                self._routes.clear()
                self._routes_logging = config
                self._routes_levels = dict(config.levels)
        route = self._routes.get(kind)
        if route is None:
            version = self._routes_version
            hooks = tuple(hook for pattern, hook in self._hooks if fnmatch.fnmatchcase(kind.value, pattern))
            level = config.level_for(kind, self.level(kind))
            logger = None if level is None else logging.getLogger(f"dynamoxy.{kind.value.split('.', 1)[0]}")
            route = _Route(hooks, logger, _LEVELS[level] if level is not None else 0)
            with self._routes_lock:
                if self._routes_version == version:
                    self._routes[kind] = route
        return route

    def level(self, kind: EventKind) -> str:
        """The default level of ``kind``."""
        return self._levels.get(kind, "info")

    def wants(self, kind: EventKind) -> bool:
        """Whether an event of ``kind`` would be logged or reach a hook (cheap to build otherwise)."""
        route = self._route(kind)
        if route.hooks:
            return True
        logger = route.logger
        return logger is not None and logger.isEnabledFor(route.level)

    def wanted(self) -> list[EventKind]:
        """The core kinds somebody listens to (only these are recorded by the core).

        Logging is cheap to filter in Python, so every core kind that logging may want is enabled.
        """
        from dynamoxy._core import event_kinds

        core = [EventKind(name) for name, _, _ in event_kinds()]
        return [
            kind
            for kind in core
            if self.logging.level_for(kind, self.level(kind)) is not None
            or any(fnmatch.fnmatchcase(kind.value, pattern) for pattern, _ in self._hooks)
        ]

    def emit(
        self, kind: EventKind, message: str, fields: Mapping[str, Any] | None = None, *, isolated: bool = False
    ) -> None:
        """Builds and dispatches an event (Python-side kinds; ``isolated``: hooks run in an empty context)."""
        if not self.wants(kind):
            return
        event = Event(kind=kind, message=message, fields=dict(fields or {}), level=self.level(kind))
        self.dispatch_event(event, isolated=isolated)

    def dispatch(self, raw: Iterable[tuple[str, str, Mapping[str, str]]]) -> None:
        """Delivers raw events from the core.

        Their hooks run in an empty context: the core's events are delivered by whichever call
        or task drains them next, whose context (a ``dynamoxy.use()`` scope, a ``collect()``
        block, the current span) is not the one of the call they are about.
        """
        for name, message, fields in raw:
            try:
                kind = EventKind(name)
            except ValueError:  # a newer core with kinds this Python layer does not know
                continue
            event = Event(kind=kind, message=message, fields=dict(fields), level=self.level(kind))
            self.dispatch_event(event, isolated=True)

    def dispatch_event(self, event: Event, *, isolated: bool = False) -> None:
        """Logs ``event`` and calls the hooks that match it (each in an empty context when ``isolated``).

        A hook is not called for what its own calls emit: an ``operation.failed`` hook whose audit write fails
        would be called for that failure, write again, and so on for as long as writes fail. It gets the error
        of its call, and the event is logged and reaches the other hooks.
        """
        self._log(event)
        hooks = self._route(event.kind).hooks
        if not hooks:
            return
        # An isolated event is about another call than the one that delivers it.
        running = () if isolated else _RUNNING_HOOKS.get()
        for hook in hooks:
            if hook in running:
                continue
            context = contextvars.Context() if isolated else None
            try:
                self._call(hook, event, context)
            except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - a failing hook must never break the library
                # (A CancelledError is the hook's own, of a cancelled task's result(): nothing here awaits.)
                self._hook_failed(event, hook, error, isolated=isolated)

    def _call(self, hook: EventHook, event: Event, context: contextvars.Context | None) -> None:
        """Calls ``hook``, and starts the task of an async one, as code that this hook runs."""
        if context is not None:
            context.run(_RUNNING_HOOKS.set, (hook,))
            result = context.run(hook, event)
            if isinstance(result, Awaitable):
                self._schedule(event, hook, result, context)
            return
        token = _RUNNING_HOOKS.set((*_RUNNING_HOOKS.get(), hook))
        try:
            result = hook(event)
            if isinstance(result, Awaitable):
                self._schedule(event, hook, result)
        finally:
            _RUNNING_HOOKS.reset(token)

    def _schedule(
        self, event: Event, hook: EventHook, result: Awaitable[None], context: contextvars.Context | None = None
    ) -> None:
        async def run() -> None:
            try:
                await result
            except Exception as error:  # noqa: BLE001 - a failing hook must never break the library
                self._hook_failed(event, hook, error, isolated=context is not None)
            except asyncio.CancelledError:
                # Nothing in dynamoxy cancels hooks: their event loop ended (asyncio.run() of a
                # Lambda invocation) or the application cancelled the task. Not silently.
                _logger.warning(
                    "event hook %s for %s was cancelled before it finished (did its event loop end? "
                    "await client.wait_for_hooks() before it does)",
                    getattr(hook, "__qualname__", repr(hook)),
                    event.kind.value,
                )
                raise
            except (KeyboardInterrupt, SystemExit):
                raise  # stops the event loop, as asyncio means it to
            except BaseException as error:  # noqa: BLE001 - not left in the task, where nobody retrieves it
                self._hook_failed(event, hook, error, isolated=context is not None)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # no running loop: run to completion now
            asyncio.run(run())
            return
        if len(self._tasks) >= self._max_tasks:
            self._drop(event, hook, result)
            return
        task = loop.create_task(run(), name=f"dynamoxy-hook-{event.kind.value}", context=context)
        self._tasks.add(task)
        task.add_done_callback(self._finished)

    def _drop(self, event: Event, hook: EventHook, result: Awaitable[None]) -> None:
        """Drops ``event`` for the async ``hook``: ``hook_tasks`` of them are running."""
        if inspect.iscoroutine(result):
            result.close()  # never awaited, on purpose
        self.dropped_hooks += 1
        self._dropping += 1
        if self._dropping == 1:
            _logger.warning(
                "dropping events for async hooks: %d hook tasks are running (Client(hook_tasks=...)); "
                "first dropped: %s for %s",
                self._max_tasks,
                event.kind.value,
                getattr(hook, "__qualname__", repr(hook)),
            )

    def _finished(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        if self._dropping and len(self._tasks) <= self._max_tasks // 2:
            _logger.warning("dropped %d events for async hooks while hook_tasks were running", self._dropping)
            self._dropping = 0

    def _hook_failed(self, event: Event, hook: EventHook, error: BaseException, *, isolated: bool = False) -> None:
        name = getattr(hook, "__qualname__", repr(hook))
        if event.kind is EventKind.HOOK_FAILED:  # never recurse
            _logger.error("event hook %s failed while handling hook.failed: %r", name, error)
            return
        failure = Event(
            kind=EventKind.HOOK_FAILED,
            message=f"event hook {name} failed for {event.kind.value}: {error!r}",
            fields={"hook": name, "event": event.kind.value, "error": type(error).__name__},
            level=self.level(EventKind.HOOK_FAILED),
        )
        self._log(failure, exc_info=error)
        running = () if isolated else _RUNNING_HOOKS.get()  # as in dispatch_event()
        for pattern, other in list(self._hooks):
            if other != hook and other not in running and fnmatch.fnmatchcase(failure.kind.value, pattern):
                context = contextvars.Context() if isolated else None  # as the failed hook's event
                try:
                    self._call(other, failure, context)
                except (Exception, asyncio.CancelledError):
                    _logger.exception("event hook %r failed for hook.failed", other)

    def _log(self, event: Event, exc_info: BaseException | None = None) -> None:
        try:
            self._write_log(event, exc_info)
        except Exception as error:  # noqa: BLE001 - a logging handler or filter that raises must not break a call
            report_failure(f"log {event.kind.value}", error)

    def _write_log(self, event: Event, exc_info: BaseException | None) -> None:
        if event.level == self.level(event.kind):
            route = self._route(event.kind)
            logger, level = route.logger, route.level
            if logger is None:
                return
        else:
            level_name = self.logging.level_for(event.kind, event.level)
            if level_name is None:
                return
            logger = logging.getLogger(f"dynamoxy.{event.category}")
            level = _LEVELS[level_name]
        if not logger.isEnabledFor(level):
            return
        message = event.message
        if self.logging.include_fields and event.fields:
            message = f"{message} " + " ".join(f"{key}={value}" for key, value in event.fields.items())
        logger.log(level, "%s", message, extra={"dynamoxy": event}, exc_info=exc_info)

    def pending(self) -> list[asyncio.Task[None]]:
        """Async hooks still running on this event loop, except the calling task.

        Hooks started on another event loop are left out: they can only finish on theirs. The
        calling task is left out so that a hook may wait for the others (``await client.close()``
        in a hook) without waiting for itself.
        """
        loop = asyncio.get_running_loop()
        current = asyncio.current_task()
        # A copy first: hooks of other event loops add and discard tasks from their threads.
        tasks = list(self._tasks)
        return [task for task in tasks if task is not current and task.get_loop() is loop and not task.done()]

    async def drain(self) -> None:
        """Waits for async hooks that are still running on this event loop (see :meth:`pending`).

        Hooks that the awaited ones start are waited for too. Cancelling ``drain()`` does not
        cancel the hooks.
        """
        while pending := self.pending():
            await asyncio.wait(pending)
