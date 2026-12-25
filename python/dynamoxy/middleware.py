"""Extension points around operations: middleware and lifecycle hooks.

Middleware wraps every DynamoDB call; lifecycle hooks run around model writes, deletes and loads.

**Middleware** wraps each call to DynamoDB. It sees the :class:`Request` (operation, table,
the parameters of the call, which it may change) and returns the :class:`Response`::

    async def tenant_guard(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        # None: a transaction, client.batch_writer(), a batch of several tables or PartiQL (see request.params).
        if request.table is None or not request.table.startswith(current_tenant()):
            raise PermissionError(request.table or request.operation)
        return await call_next(request)


    client.use(tenant_guard)

Typical uses: auditing, access control, caching ``GetItem``, custom retries, fault injection.

**Lifecycle hooks** run around model persistence: ``before_save``/``after_save`` (create, put,
save, batch puts), ``before_update``/``after_update`` (updates of instances, including
``add()``, ``increment()`` and ``decrement()``), ``before_delete``/``after_delete`` and
``after_load``. Declare them on the model (decorated methods, see :func:`dynamoxy.before_save`)
or on the client for any model::

    @client.hook("after_update", User)
    async def audit(user: User, context: dynamoxy.HookContext) -> None: ...
"""

from __future__ import annotations

import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import maybe_await
from dynamoxy.errors import AfterHookError, DynamoxyError

if TYPE_CHECKING:
    from dynamoxy.client import Client
    from dynamoxy.results import CallStats
    from dynamoxy.schema import HookPoint

__all__ = ["CallNext", "HookContext", "HookRegistry", "Middleware", "Request", "Response"]


@dataclass(eq=False)
class Request:
    """One call to DynamoDB, as middleware sees it.

    Attributes:
        operation: The DynamoDB operation (``"PutItem"``).
        method: The native method that performs it (``"put_item"``).
        table: The physical table name, when the call targets one table.
        params: Keyword arguments of the call (DynamoDB's parameters in snake_case, plain Python
            values). Middleware may change them.
        model: The model class, when a repository made the call.
        context: Free-form data shared by the middleware of this call.
    """

    operation: str
    method: str
    table: str | None
    params: dict[str, Any]
    model: type[Any] | None = None
    context: dict[str, Any] = field(default_factory=dict)


@dataclass(eq=False)
class Response:
    """The result of a call: DynamoDB's response (snake_case, plain Python values) and its cost.

    Attributes:
        output: The response.
        stats: Attempts, throttles, requests and duration.
    """

    output: Any
    stats: CallStats


type CallNext = Callable[[Request], Awaitable[Response]]
type Middleware = Callable[[Request, CallNext], Awaitable[Response]]


@dataclass(frozen=True, slots=True)
class HookContext:
    """What a client-level lifecycle hook is told about the operation.

    Attributes:
        operation: ``"create"``, ``"put"``, ``"save"``, ``"update"``, ``"delete"``,
            ``"batch_put"``, ``"batch_delete"`` or ``"load"`` (a write in a transaction reports
            its own operation).
        model: The model class.
        client: The client.
    """

    operation: str
    model: type[Any]
    client: Client


type ClientHook = Callable[[Any, HookContext], Any]


def _after_hook_error(
    point: HookPoint, hook: Callable[..., Any], instance: Any, operation: str, error: DynamoxyError
) -> AfterHookError:
    """The error of a write that was applied, whose ``hook`` then failed with ``error`` (ADR 0054)."""
    from dynamoxy.schema import schema_of

    model = type(instance)
    try:
        key = schema_of(model).key_of(instance)
    except Exception:  # noqa: BLE001 - the hook may have changed the instance: the key is only a help
        key = None
    function = getattr(hook, "__qualname__", None) or type(hook).__name__
    return AfterHookError(
        f"the {operation} of {model.__name__} was applied, and then its {point} hook {function} failed "
        f"({type(error).__name__}: {error}): do not make the write again",
        hook=point,
        function=function,
        model=model,
        key=key,
        error=error,
    )


class HookRegistry:
    """Client-level lifecycle hooks."""

    def __init__(self) -> None:
        self._hooks: list[tuple[HookPoint, type | None, ClientHook]] = []
        # Matching hooks, and whether any hook runs, by (point, model class); rebuilt when hooks
        # are added or removed (a model's own hooks never change).
        self._matches: dict[tuple[HookPoint, type[Any]], tuple[ClientHook, ...]] = {}
        self._any: dict[tuple[HookPoint, type[Any]], bool] = {}
        # What a call computed while another thread added or removed a hook is not cached: it
        # could miss the hook until the next change. Changes bump the version.
        self._version = 0
        self._lock = threading.Lock()

    def add(self, point: HookPoint, hook: ClientHook, model: type[Any] | None = None) -> Callable[[], None]:
        """Registers ``hook`` (sync or async) for ``point``, for one model or every model.

        Returns:
            A function that removes the hook.

        Raises:
            ValueError: ``point`` is not a hook point.
        """
        from dynamoxy.schema import HOOK_POINTS

        if point not in HOOK_POINTS:
            raise ValueError(f"unknown hook point {point!r}; use one of {', '.join(HOOK_POINTS)}")
        entry = (point, model, hook)
        self._hooks.append(entry)
        self._changed()

        def remove() -> None:
            if entry in self._hooks:
                self._hooks.remove(entry)
                self._changed()

        return remove

    def _changed(self) -> None:
        with self._lock:
            self._version += 1
            self._matches.clear()
            self._any.clear()

    def _cache[V](
        self, cache: dict[tuple[HookPoint, type[Any]], V], key: tuple[HookPoint, type[Any]], version: int, value: V
    ) -> V:
        with self._lock:
            if self._version == version:
                cache[key] = value
        return value

    def _matching(self, point: HookPoint, model: type[Any]) -> tuple[ClientHook, ...]:
        hooks = self._matches.get((point, model))
        if hooks is None:
            version = self._version
            hooks = tuple(
                hook
                for entry_point, target, hook in self._hooks
                if entry_point == point and (target is None or issubclass(model, target))
            )
            self._cache(self._matches, (point, model), version, hooks)
        return hooks

    def matching(self, point: HookPoint, model: type[Any]) -> list[ClientHook]:
        """The hooks for ``point`` that apply to ``model`` (subclasses included)."""
        return list(self._matching(point, model))

    async def run(self, point: HookPoint, instance: Any, context: HookContext) -> None:
        """Runs the model's own hooks, then the client's hooks.

        A ``before_*`` hook that made a write of its own, whose ``after_*`` hook failed, raises what
        that one met: an ``AfterHookError`` would say that the write it comes before was applied.

        Raises:
            AfterHookError: A hook that runs after a write failed with a dynamoxy error, which would
                read as the write's own.
        """
        from dynamoxy.schema import schema_of

        model = type(instance)
        hooks: list[tuple[Callable[..., Any], tuple[Any, ...]]] = [
            (method, (instance,)) for method in schema_of(model).hooks.get(point, ())
        ]
        hooks += [(hook, (instance, context)) for hook in self._matching(point, model)]
        nested: DynamoxyError
        for hook, arguments in hooks:
            try:
                await maybe_await(hook(*arguments))
                continue
            except DynamoxyError as error:
                if not point.startswith("before_"):
                    raise _after_hook_error(point, hook, instance, context.operation, error) from error
                nested = error
                while isinstance(nested, AfterHookError) and nested.error is not None:
                    nested = nested.error
                if nested is error:
                    raise
                nested.add_note(f"in the {point} hook of {model.__name__}, which was not written: {error}")
            raise nested  # here, so that the error does not become its own context

    def run_sync(self, point: HookPoint, instance: Any, context: HookContext, *, written: str | None = None) -> None:
        """Runs ``after_load`` hooks, which must be synchronous.

        ``written``: the operation that wrote the item loaded, if one did.

        Raises:
            TypeError: A hook returned an awaitable.
            AfterHookError: A hook failed with a dynamoxy error on an item just ``written``.
        """
        from dynamoxy.schema import schema_of

        model = type(instance)
        hooks: list[tuple[Callable[..., Any], tuple[Any, ...]]] = [
            (method, (instance,)) for method in schema_of(model).hooks.get(point, ())
        ]
        hooks += [(hook, (instance, context)) for hook in self._matching(point, model)]
        for hook, arguments in hooks:
            try:
                result = hook(*arguments)
            except DynamoxyError as error:
                if written is None:
                    raise
                raise _after_hook_error(point, hook, instance, written, error) from error
            if isinstance(result, Awaitable):
                close = getattr(result, "close", None)
                if close is not None:
                    close()
                raise TypeError(f"{point} hooks must be synchronous (they run while items are decoded)")

    def has(self, point: HookPoint, model: type[Any]) -> bool:
        """Whether any hook would run for ``point`` and ``model``."""
        found = self._any.get((point, model))
        if found is None:
            from dynamoxy.schema import schema_of

            version = self._version
            found = bool(schema_of(model).hooks.get(point)) or bool(self._matching(point, model))
            self._cache(self._any, (point, model), version, found)
        return found
