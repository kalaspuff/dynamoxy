"""Internal helpers (not part of the public API)."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
import sys
import traceback
import typing
import warnings
import weakref
from datetime import timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, Self, cast, overload

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

__all__ = [
    "MAX_COUNT",
    "MAX_SECONDS",
    "MISSING",
    "LoopLocal",
    "Missing",
    "count",
    "deprecated",
    "deprecated_backport",
    "maybe_await",
    "number_text",
    "report_failure",
    "seconds",
    "stored_identity",
    "strings",
]


def deprecated_backport(
    message: str, /, *, category: type[Warning] = DeprecationWarning, stacklevel: int = 1
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """``warnings.deprecated`` (PEP 702, Python 3.13) for functions, for Python 3.12.

    The decorated function warns with ``message`` on every call, pointing at the caller.
    """

    def decorator(function: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(function)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            warnings.warn(message, category, stacklevel=stacklevel + 1)
            return function(*args, **kwargs)

        function.__deprecated__ = wrapper.__deprecated__ = message  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        return wrapper

    return decorator


if TYPE_CHECKING:
    # Type checkers ship typing_extensions, whatever is installed: they flag every use.
    from typing_extensions import deprecated
elif sys.version_info >= (3, 13):
    from warnings import deprecated
else:
    deprecated = deprecated_backport


class Missing:
    """Sentinel type for "no value given" (``None`` is a valid value)."""

    _instance: Any = None

    def __new__(cls) -> Self:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING: Any = Missing()


class LoopLocal[T]:
    """Holds one value per running event loop (for loop-bound asyncio primitives).

    asyncio locks, events and queues bind to the loop that first uses them. Clients may be
    used from several loops (e.g. one per test), so loop-bound helpers are created per loop.
    """

    def __init__(self, factory: Callable[[], T]) -> None:
        self._factory = factory
        self._values: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, T] = weakref.WeakKeyDictionary()

    def get(self) -> T:
        """Returns the value for the running loop, creating it on first use."""
        loop = asyncio.get_running_loop()
        try:
            return self._values[loop]
        except KeyError:
            value = self._factory()
            self._values[loop] = value
            return value


#: The longest duration the core waits for anything (about 31 years): longer ones mean no limit.
MAX_SECONDS = 1e9


@overload
def seconds(value: float | timedelta, name: str, *, allow_zero: bool = False) -> float: ...
@overload
def seconds(
    value: float | timedelta | None, name: str, *, allow_zero: bool = False, optional: Literal[True]
) -> float | None: ...
def seconds(
    value: float | timedelta | None, name: str, *, allow_zero: bool = False, optional: bool = False
) -> float | None:
    """Validates a duration given as seconds or ``timedelta`` and returns float seconds.

    ``float("inf")`` is :data:`MAX_SECONDS`: no limit.

    Raises:
        TypeError: The duration is ``None`` (unless ``optional``), a ``bool`` or a ``str``.
        ValueError: The duration is negative (or zero when not allowed), or NaN.
    """
    if value is None and optional:
        return None
    if value is None or isinstance(value, (bool, str, bytes)):
        given = "None" if value is None else f"{type(value).__name__} {value!r}"
        raise TypeError(f"{name} must be a number of seconds or a timedelta, got {given} (float('inf') means no limit)")
    result = value.total_seconds() if isinstance(value, timedelta) else float(value)
    if result != result:
        raise ValueError(f"{name} must be a number of seconds, got {value!r}")
    if result < 0 or (result == 0 and not allow_zero):
        bound = "non-negative" if allow_zero else "positive"
        raise ValueError(f"{name} must be a {bound} number of seconds, got {value!r}")
    return MAX_SECONDS if result == float("inf") else result


#: The message of dynamoxy's own cancellations: a reader that has all it needs cancels its requests ahead.
_NOT_NEEDED = "dynamoxy needs no answer to this request any more"


def cancel_unneeded(task: asyncio.Task[Any], *, cancelled: bool) -> None:
    """Cancels a background request of a read that ends.

    When the read ends because it was ``cancelled`` itself, so was the request, and it is reported as such. The
    read notes that: ``sys.exception()`` may be one that its caller handles, in a cleanup.
    """
    task.cancel(None if cancelled else _NOT_NEEDED)


def was_unneeded(error: asyncio.CancelledError) -> bool:
    """Whether :func:`cancel_unneeded` cancelled the request, and not somebody who wanted its answer."""
    return error.args == (_NOT_NEEDED,)


def report_failure(what: str, error: Exception) -> None:
    """Logs that telling of a call failed (an event, a log line, a metric, a span; ``what`` it could not do).

    Telling never replaces the call's own result or error. When logging is what fails (a handler or
    filter that raises), the traceback goes to ``sys.stderr``, as ``logging`` does it.
    """
    try:
        logging.getLogger("dynamoxy").error("dynamoxy could not %s (the call was not affected)", what, exc_info=error)
    except Exception:  # noqa: BLE001 - see above
        if logging.raiseExceptions:
            with contextlib.suppress(Exception):
                traceback.print_exception(error)


def strings(value: Iterable[str], name: str) -> tuple[str, ...]:
    """Validates a list of names and returns it as a tuple.

    A ``str`` is itself a sequence of ``str``, which no type checker flags: ``"batch.*"`` would be
    seven names, one of them ``"*"``.

    Raises:
        TypeError: The value is one ``str``, or holds something else than ``str``.
    """
    if isinstance(value, (str, bytes)):
        raise TypeError(f"{name} takes a list of names, not one {type(value).__name__}: write [{value!r}]")
    names = tuple(value)
    for item in names:
        if not isinstance(item, str):
            raise TypeError(f"{name} takes names (str), got {type(item).__name__} {item!r}")
    return names


#: The largest count the core takes (its counts are 32-bit on every platform).
MAX_COUNT = 2**32 - 1


def count(value: int, name: str, *, minimum: int = 1, hint: str = "") -> int:
    """Validates a count: an ``int`` (not a ``bool`` or a ``float``) of at least ``minimum``.

    Raises:
        TypeError: The value is not an ``int``.
        ValueError: The count is below ``minimum`` (``hint`` follows the message) or above
            :data:`MAX_COUNT`.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__} {value!r}")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}{hint}, got {value}")
    if value > MAX_COUNT:
        raise ValueError(f"{name} must be at most {MAX_COUNT}, got {value}")
    return value


async def maybe_await[T](value: T | Awaitable[T]) -> T:
    """Awaits ``value`` when it is awaitable (sync or async callbacks)."""
    if inspect.isawaitable(value):
        return await value
    return value


#: The exponents of DynamoDB's numbers (``Decimal.adjusted()``): magnitudes from 1E-130 to below
#: 1E+126 (and zero).
NUMBER_EXPONENTS = range(-130, 126)


def number_out_of_range(value: Decimal) -> str | None:
    """Why DynamoDB cannot store a finite ``Decimal``, or ``None`` when it can by its magnitude.

    Checked before anything expands the number: ``Decimal("1e999999999")`` is 11 characters, and
    its digits written out (``format(value, "f")``, ``int(value)``) take a gigabyte and seconds.
    """
    if value.is_zero() or value.adjusted() in NUMBER_EXPONENTS:
        return None
    return "outside DynamoDB's number range (magnitudes from 1E-130 to 9.9999999999999999999999999999999999999E+125)"


def negated(number: float | Decimal) -> float | Decimal:
    """``-number``, exact: ``-`` rounds a ``Decimal`` to the application's decimal context."""
    if isinstance(number, Decimal) and number:
        return number.copy_negate()
    return -number


def number_text(value: float | Decimal) -> str:
    """The text DynamoDB stores a number as: no exponent, no trailing fractional zeros, ``0`` for zero.

    ``Decimal("1.50")``, ``1.5`` and ``Decimal("15E-1")`` are all ``"1.5"``; ``1e16`` is
    ``"10000000000000000"``. Floats are converted by the core, exactly as when they are stored
    (its shortest representation breaks ties differently from ``repr()``).
    """
    if isinstance(value, int):
        return int.__repr__(value)  # str() of an (int, Enum) member is its name
    if isinstance(value, float):
        from dynamoxy import _core

        return _core.value_to_wire(value)["N"]
    if value.is_zero():
        return "0"  # whatever its exponent: 0E+999999999 written out is a billion zeros
    problem = number_out_of_range(value) if value.is_finite() else "not a finite number"
    if problem is not None:
        raise ValueError(f"DynamoDB cannot store this number: {problem}")
    text = Decimal.__format__(value, "f")  # a subclass's own format is not the number
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


def request_identity(value: Any) -> Any:
    """:func:`stored_identity` of a value nothing validated yet (a transaction's, batch's or cursor's key).

    A number DynamoDB cannot store raises ``ValidationError``, as the request would, not
    ``ValueError``.
    """
    try:
        return stored_identity(value)
    except ValueError as error:
        from dynamoxy.errors import validation_error

        raise validation_error(str(error)) from None


def stored_identity(value: Any) -> Any:
    """A hashable form of a stored value that compares like DynamoDB compares values.

    Numbers are equal when DynamoDB's canonical numbers are (``5``, ``5.0`` and
    ``Decimal("5.00")``), sets are unordered and maps compare by their members.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return ("N", number_text(value))
    if isinstance(value, (set, frozenset)):
        return frozenset(stored_identity(element) for element in value)
    if isinstance(value, (list, tuple)):
        # Marked, as numbers and maps are: the list ["N", "5"] is not the number 5.
        return ("L", tuple(stored_identity(element) for element in value))
    if isinstance(value, dict):
        return ("M", frozenset((name, stored_identity(element)) for name, element in value.items()))
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    return value


class _ClosedTypedDictMeta(type):
    """Builds a TypedDict from a class statement that also passes PEP 728's ``closed=``."""

    def __new__(
        cls, name: str, bases: tuple[type, ...], namespace: dict[str, Any], *, total: bool = True, closed: bool = False
    ) -> Any:
        del bases, closed  # closed: for type checkers, which read typing_extensions.TypedDict
        make = cast("Callable[..., Any]", typing.TypedDict)  # its functional form, with the statement's values
        result = make(name, namespace.get("__annotations__", {}), total=total)
        result.__doc__ = namespace.get("__doc__")
        result.__module__ = namespace["__module__"]
        result.__qualname__ = namespace.get("__qualname__", name)
        return result


#: ``class X(TypedDict, closed=True)`` at runtime: typing.TypedDict takes ``closed=`` (PEP 728) only
#: from Python 3.15; before, this stand-in builds the same TypedDict without it. Type checkers read
#: ``typing_extensions.TypedDict`` instead (``if TYPE_CHECKING:``), and refuse unknown keys.
ClosedTypedDict: Any = (
    typing.TypedDict if sys.version_info >= (3, 15) else type.__new__(_ClosedTypedDictMeta, "TypedDict", (), {})
)


#: How much of a name that the data gives messages show.
_SHOWN_NAME = 64


def shown_name(key: object) -> str:
    """A key of the data as messages name it: names that are no identifiers are quoted, and long ones cut."""
    text = key if isinstance(key, str) else f"<{type(key).__name__}>"
    short = text if len(text) <= _SHOWN_NAME else f"{text[:_SHOWN_NAME]}..."
    return short if text.isidentifier() or not isinstance(key, str) else repr(short)
