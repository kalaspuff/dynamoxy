"""The exception hierarchy. Every dynamoxy error derives from :class:`DynamoxyError`.

Errors raised by the Rust core are defined in the native module and re-exported here; errors
that only the Python layer raises are defined below and derive from the same base classes.

Every error has ``.retryable`` (whether the same call may succeed later). Errors returned by
DynamoDB also carry ``.code`` (e.g. ``"ConditionalCheckFailedException"``), ``.message``,
``.operation``, ``.request_id`` and ``.status_code``; errors of a call carry ``.attempts``,
``.throttles``, ``.requests`` and ``.duration``.

::

    DynamoxyError
    ├── ConfigurationError
    ├── ValidationError                  (.errors: field errors for model validation)
    │   ├── InvalidCursorError           a cursor query.after() cannot continue
    │   └── ItemTooLargeError            an item over DynamoDB's 400 KB limit
    ├── ItemDecodeError                  a stored item does not match its model (.errors, .key)
    │   └── StreamRecordError            a stream record cannot become a change
    ├── ItemNotFoundError                get_or_raise() found nothing
    ├── ServiceError
    │   ├── ConditionalCheckFailedError  (.item)
    │   │   ├── ItemAlreadyExistsError   create() of an existing key
    │   │   ├── VersionConflictError     optimistic locking: the item changed meanwhile
    │   │   └── UniqueConstraintError    a unique value is taken (.field, .value)
    │   ├── TransactionCanceledError     (.cancellation_reasons, .errors)
    │   ├── ThrottlingError              (.reasons: ThrottlingReason, which table or index limit)
    │   ├── ReplicatedWriteConflictError a global table's write met one in another Region
    │   ├── ClockSkewError               the host's clock is more than 5 minutes off
    │   ├── ResourceNotFoundError, ResourceInUseError, LimitExceededError, AccessDeniedError, ...
    ├── UnprocessedItemsError            a managed batch could not finish (.unprocessed, .error)
    ├── ItemsNotDeletedError             delete_many() left items (.failed, .deleted, .error)
    ├── TransportError                   a network failure or a timeout: safe to try again
    ├── WriteOutcomeUnknownError         a write may have been applied, or not (.item)
    ├── AfterHookError                   an after_* hook failed; the write was applied (.hook, .error)
    ├── CredentialsError, ShutdownError
"""

from __future__ import annotations

import copy
import copyreg
import dataclasses
import pickle
import threading
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

from dynamoxy import _core
from dynamoxy._core import (
    AccessDeniedError,
    BackupError,
    ClockSkewError,
    ConditionalCheckFailedError,
    ConfigurationError,
    CredentialsError,
    DuplicateItemError,
    DynamoxyError,
    IdempotentParameterMismatchError,
    InternalServerError,
    ItemCollectionSizeLimitExceededError,
    ItemTooLargeError,
    LimitExceededError,
    ReplicatedWriteConflictError,
    ResourceInUseError,
    ResourceNotFoundError,
    ServiceError,
    ShutdownError,
    ThrottlingError,
    TransactionCanceledError,
    TransactionConflictError,
    TransactionInProgressError,
    TransportError,
    ValidationError,
    WriteOutcomeUnknownError,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = [
    "AccessDeniedError",
    "AfterHookError",
    "BackupError",
    "CancellationReason",
    "ClockSkewError",
    "ConditionalCheckFailedError",
    "ConfigurationError",
    "CredentialsError",
    "DuplicateItemError",
    "DynamoxyError",
    "FailedDelete",
    "FieldError",
    "IdempotentParameterMismatchError",
    "InternalServerError",
    "InvalidCursorError",
    "ItemAlreadyExistsError",
    "ItemCollectionSizeLimitExceededError",
    "ItemDecodeError",
    "ItemNotFoundError",
    "ItemTooLargeError",
    "ItemsNotDeletedError",
    "LimitExceededError",
    "ReplicatedWriteConflictError",
    "ResourceInUseError",
    "ResourceNotFoundError",
    "ServiceError",
    "ShutdownError",
    "StreamRecordError",
    "ThrottlingError",
    "ThrottlingReason",
    "TransactionCanceledError",
    "TransactionConflictError",
    "TransactionInProgressError",
    "TransportError",
    "UniqueConstraintError",
    "UnprocessedItemsError",
    "ValidationError",
    "VersionConflictError",
    "WriteOutcomeUnknownError",
]

# Class-level defaults: ValidationError carries field errors when raised by model validation, and
# ConditionalCheckFailedError the key of the item when raised by a model write.
ValidationError.errors = ()
ConditionalCheckFailedError.key = None
# The physical name of the table a ResourceNotFoundError of an item, query or table call names.
ResourceNotFoundError.table = None


@dataclass(frozen=True, slots=True)
class FieldError:
    """One problem found by model validation.

    Attributes:
        path: Where the problem is (``"email"``, ``"address.zip"``, ``"tags[2]"``).
        message: What is wrong and what is allowed.
        value: The offending value (left out of ``str()`` and ``repr()``: values may be personal
            data, and messages end up in logs).
    """

    path: str
    message: str
    value: Any = field(default=None, repr=False)

    def __str__(self) -> str:
        return f"{self.path}: {self.message}"

    def __reduce__(self) -> tuple[Any, ...]:
        # A validation error crosses process boundaries (multiprocessing, task queues) with its
        # field errors also when a value that failed validation does not pickle (a function, a
        # lock): the pickle leaves such a value out.
        value = self.value
        try:
            pickle.dumps(value)
        except Exception:  # noqa: BLE001 - whatever does not pickle
            value = None
        return (FieldError, (self.path, self.message, value))

    def __copy__(self) -> FieldError:
        return self  # immutable

    def __deepcopy__(self, memo: dict[int, Any]) -> FieldError:
        return FieldError(self.path, self.message, copy.deepcopy(self.value, memo))


def validation_error(message: str, errors: Sequence[FieldError] = ()) -> ValidationError:
    """Creates a :class:`ValidationError` carrying field errors (``.errors``)."""
    error = ValidationError(message)
    error.errors = tuple(errors)
    error.message = message
    return error


@dataclass(frozen=True, slots=True)
class MissingTable:
    """A table a call names, as :func:`name_missing_table` describes it."""

    physical: str
    logical: str | None = None
    model: type[Any] | None = None


def name_missing_table(
    error: ResourceNotFoundError,
    tables: Sequence[MissingTable],
    *,
    location: str,
    table_prefix: str,
    check: str,
    create: bool = True,
) -> None:
    """Rewrites the message of a ``ResourceNotFoundException`` to name the table and what to check.

    DynamoDB answers a call of a table that does not exist with "Requested resource not found",
    without the table's name: the message names it (its physical name, and the model and logical
    name that gave it), where it was looked for, and the usual fixes. ``.table`` holds the
    physical name when the call names one table; the code, request id and retry classification
    stay as they were, and so does ``.message`` (DynamoDB's). ``location`` says where the table
    was looked for, ``check`` which settings of the client choose it, and ``create`` whether to
    suggest creating it (not for calls that describe or delete a table).
    """
    if not tables:
        return
    original = str(error)
    operation = getattr(error, "operation", None)
    service = f"{error.code}: {error.message}" if getattr(error, "code", None) else original

    def describe(table: MissingTable) -> str:
        text = repr(table.physical)
        origin: list[str] = []
        if table.model is not None:
            origin.append(table.model.__name__)
        if table.logical is not None and table.logical != table.physical:
            if table.physical == f"{table_prefix}{table.logical}" and table_prefix:
                origin.append(f"table {table.logical!r} with table_prefix {table_prefix!r}")
            else:
                origin.append(f"table {table.logical!r} in table_names")
        return f"{text} ({', '.join(origin)})" if origin else text

    models = [table.model.__name__ for table in tables if table.model is not None]
    if models:
        creation = f"await client.ensure_tables({', '.join(dict.fromkeys(models))})"
    elif len(tables) == 1:
        creation = f"await client.table({(tables[0].logical or tables[0].physical)!r}).create(...)"
    else:
        creation = "client.ensure_tables() of their models"
    if len(tables) == 1:
        subject = f"table {describe(tables[0])} does not exist"
        error.table = tables[0].physical
    else:
        subject = f"a table of the request does not exist, one of {', '.join(describe(table) for table in tables)}"
    prefix = f"{operation} failed: " if operation else ""
    advice = f"create it ({creation}), or check {check}" if create else f"check the table name and {check}"
    error.args = (f"{prefix}{subject} {location}: {advice} ({service})",)


class ItemDecodeError(DynamoxyError):
    """A stored item does not match its model (wrong types, missing required attributes).

    The data in the table is wrong, or the model is, not what the caller passed: it is no
    :class:`ValidationError`, so that a handler that answers invalid input with a 400 leaves it to
    become a server error.

    Attributes:
        model: The model the item was decoded into.
        key: The primary key of the item, when known.
        errors: A :class:`FieldError` for each attribute that does not fit, with the stored value in
            ``.value`` (never in the message).
    """

    def __init__(self, message: str, *, model: type[Any] | None = None, key: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.model = model
        self.key = key
        self.message: str | None = message
        self.errors: tuple[FieldError, ...] = ()


class InvalidCursorError(ValidationError):
    """A cursor that ``query.after()`` cannot continue.

    It is not one dynamoxy produced, or it continues a query of another partition (or table or
    index). Raised before any request. A cursor comes from a client, so answer it as invalid input (400).
    ``.errors`` holds one :class:`FieldError` for ``cursor``, without its value (a cursor holds
    key values).
    """


class StreamRecordError(ItemDecodeError):
    """A DynamoDB Streams record cannot be turned into a change (``dynamoxy.streams.changes()``).

    An image does not fit its model, the record is malformed, or its model cannot be told (a
    ``KEYS_ONLY`` record whose key fits several models). Report :attr:`sequence_number` as the
    batch item failure of a Lambda function (``{"batchItemFailures": [{"itemIdentifier": ...}]}``)
    to have the record retried, or skip it.

    Attributes:
        model: The model the record was decoded into, when known.
        key: The primary key of the item (``dynamodb.Keys``), when known.
        sequence_number: The record's ``dynamodb.SequenceNumber``.
        event_id: The record's ``eventID``.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type[Any] | None = None,
        key: dict[str, Any] | None = None,
        sequence_number: str | None = None,
        event_id: str | None = None,
    ) -> None:
        super().__init__(message, model=model, key=key)
        self.sequence_number = sequence_number
        self.event_id = event_id


class ItemNotFoundError(DynamoxyError):
    """No item has the requested key (raised by ``get_or_raise``).

    Attributes:
        model: The model (or ``None`` for table-level reads).
        key: The key that was looked up.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type[Any] | None = None,
        key: dict[str, Any] | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.model = model
        self.key = key
        self.message: str | None = message
        _copy_service_fields(self, cause)


def condition_failed(
    message: str, item: dict[str, Any] | None, key: dict[str, Any] | None, cause: BaseException | None = None
) -> ConditionalCheckFailedError:
    """A :class:`ConditionalCheckFailedError` with the stored ``item`` and the ``key`` written.

    It carries the service fields of ``cause`` (``.request_id``, ``.attempts``, ...).
    """
    error = ConditionalCheckFailedError(message)
    error.item = item
    error.key = key
    error.message = message
    _copy_service_fields(error, cause)
    return error


def token_mismatch(cause: IdempotentParameterMismatchError) -> IdempotentParameterMismatchError:
    """The error of a used idempotency token that no item explains: what it may mean, and what to do."""
    message = (
        "the token was used by another request in the last 10 minutes, and no item shows that it was this write. It "
        "may have been applied, and its items written since; it may have been canceled, and DynamoDB keeps such a "
        "token too; or the token names another write. Nothing of this call was applied: read the items (or the "
        "record that the transaction creates) before you send it with another token"
    )
    error = IdempotentParameterMismatchError(message)
    _copy_service_fields(error, cause)
    error.message = message  # pyrefly: ignore[missing-attribute]
    return error


def _copy_service_fields(target: DynamoxyError, source: BaseException | None) -> None:
    if source is None:
        return
    for name in ("code", "operation", "request_id", "status_code", "attempts", "throttles", "requests", "duration"):
        value = getattr(source, name, None)
        if value is not None:
            setattr(target, name, value)


class ItemAlreadyExistsError(ConditionalCheckFailedError):
    """``create()`` found an item with the same primary key.

    Attributes:
        model: The model class.
        key: The primary key.
        item: The existing item when DynamoDB returned it, else ``None``.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type[Any] | None = None,
        key: dict[str, Any] | None = None,
        item: dict[str, Any] | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.model = model
        self.key = key
        self.item = item
        self.message: str | None = message
        _copy_service_fields(self, cause)


class VersionConflictError(ConditionalCheckFailedError):
    """Optimistic locking failed: the stored item changed since it was loaded.

    The stored version is not the one this instance was loaded with (someone else saved it
    meanwhile), or the item was deleted.

    Reload the item, re-apply the change and save again.

    Attributes:
        model: The model class.
        key: The primary key.
        expected_version: The version token the write expected.
        item: The stored item when DynamoDB returned it, else ``None``.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type[Any] | None = None,
        key: dict[str, Any] | None = None,
        expected_version: str | None = None,
        item: dict[str, Any] | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.model = model
        self.key = key
        self.expected_version = expected_version
        self.item = item
        self.message: str | None = message
        _copy_service_fields(self, cause)


class UniqueConstraintError(ConditionalCheckFailedError):
    """A value of a ``unique=True`` attribute is already used by another item.

    Also raised by a write that removes or changes a value whose guard item another item owns
    (stored data in which two items hold the value): ``item`` is then that guard item, and its
    ``_owner`` the other item's key.

    Attributes:
        model: The model class.
        field: The Python name of the unique attribute.
        value: The value that is taken.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type[Any] | None = None,
        field: str = "",
        value: Any = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.model = model
        self.field = field
        self.value = value
        self.message: str | None = message
        self.item: dict[str, Any] | None = None
        _copy_service_fields(self, cause)


class AfterHookError(DynamoxyError):
    """A write was applied, and then one of its ``after_*`` hooks failed with a dynamoxy error.

    The hook's own error (of a call it made, say) is not the write's: a ``TransportError`` of the
    hook does not mean that the write can be made again, nor its ``ConditionalCheckFailedError``
    that the write was refused. So it is never ``.retryable``, whatever ``.error`` is: do what the
    hook should have done, not the write. Also raised for an ``after_load`` hook that fails on the
    item a write returned. Exceptions of the application's own that a hook raises are not wrapped.

    Attributes:
        hook: The hook point (``"after_update"``).
        function: The name of the hook's function (``"Account.audit"``).
        model: The model class of the instance written.
        key: The primary key of the item written, when known.
        error: The hook's error, also the exception's ``__cause__``.
    """

    def __init__(
        self,
        message: str,
        *,
        hook: str = "",
        function: str = "",
        model: type[Any] | None = None,
        key: dict[str, Any] | None = None,
        error: DynamoxyError | None = None,
    ) -> None:
        super().__init__(message)
        self.message: str | None = message
        self.hook = hook
        self.function = function
        self.model = model
        self.key = key
        self.error = error
        if error is not None:
            self.__cause__: BaseException | None = error


class UnprocessedItemsError(DynamoxyError):
    """A managed batch did not make every write or read every key; the others were done.

    Items are left when DynamoDB still returned them unprocessed after every retry round
    (sustained throttling), when a request failed with a retryable error (throttling, 5xx, a
    lost connection) after its attempts in every round, or when a request failed with an error
    that is not retried (validation, access denied, a missing table) or a clock skew error the
    request's own retry did not fix, which stops the batch: the
    requests in flight finish and no other is sent. Nothing is lost silently: ``.unprocessed``
    lists what was not done. Batch writes are unconditional, so sending them again is safe (a
    write whose request timed out may already have been made).

    Attributes:
        unprocessed: ``(kind, item_or_key)`` pairs, kind ``"put"``, ``"delete"`` or ``"get"``.
        error: The error of the request that failed, also the exception's ``__cause__`` (unless
            an ``after_*`` hook failed, which is then the cause), or ``None`` when DynamoDB
            returned the items unprocessed. ``.retryable`` follows it:
            ``False`` after an error that is not retried.
    """

    retryable: bool = True

    def __init__(
        self,
        message: str,
        *,
        unprocessed: list[tuple[Literal["put", "delete", "get"], dict[str, Any]]] | None = None,
        error: DynamoxyError | None = None,
    ) -> None:
        super().__init__(message)
        self.unprocessed: list[tuple[Literal["put", "delete", "get"], dict[str, Any]]] = (
            unprocessed if unprocessed is not None else []
        )
        self.message: str | None = message
        self.error = error
        if error is not None:
            self.retryable: bool = error.retryable
            self.__cause__: BaseException | None = error


def unprocessed_items_error(
    what: str, unprocessed: list[tuple[str, dict[str, Any]]], output: Mapping[str, Any]
) -> UnprocessedItemsError:
    """The error of a managed batch that left ``unprocessed`` (``what``: ``"writes of users"``).

    ``unprocessed`` pairs a kind the core or the batch named (``"put"``, ``"delete"`` or ``"get"``)
    with the item or key. ``output`` is the batch's: the ``error`` of its request that failed, if
    one did, and its ``stats`` (attempts, throttles, requests, duration), which the error carries.
    """
    error: DynamoxyError | None = output.get("error")
    reason = "throttling" if error is None else str(error)
    kinds = cast("list[tuple[Literal['put', 'delete', 'get'], dict[str, Any]]]", unprocessed)
    incomplete = UnprocessedItemsError(
        f"{len(unprocessed)} {what} stayed unprocessed ({reason})", unprocessed=kinds, error=error
    )
    stats = output.get("stats")
    if stats is not None:  # None: a middleware answered the batch
        incomplete.attempts, incomplete.throttles, incomplete.requests, incomplete.duration = stats
    return incomplete


@dataclass(frozen=True, slots=True)
class FailedDelete:
    """An item that ``delete_many()`` did not delete: one of :attr:`ItemsNotDeletedError.failed`.

    Attributes:
        target: The instance or key, as it was given.
        key: The key of the item as stored.
        error: Why it was not deleted, as ``delete()`` would raise it (:class:`VersionConflictError`,
            :class:`UniqueConstraintError`, what its ``before_delete`` hook raised, ...). ``None``: it was not tried, as
            the call stopped before (see :attr:`ItemsNotDeletedError.error`).
    """

    target: Any = field(repr=False)
    key: dict[str, Any] = field(repr=False)
    error: Exception | None = None


class ItemsNotDeletedError(DynamoxyError):
    """``delete_many()`` did not delete every item; the others were deleted, with their guard items.

    Unlike :class:`UnprocessedItemsError`, whose writes are unconditional, it holds items whose conditions failed. Don't
    send their keys to a batch write, which would leave their guard items. Making the same call again is safe. It
    helps where ``.retryable`` is true; an item that another writer changed (:class:`VersionConflictError`) has to be
    read again first.

    Attributes:
        failed: A :class:`FailedDelete` for each item that was not deleted, or may not have been
            (:class:`WriteOutcomeUnknownError`).
        deleted: How many items were deleted.
        error: What stopped the call before every item was tried (throttling after the retries, a transport error, a
            missing permission), also the exception's ``__cause__`` unless an ``after_delete`` hook failed, whose error
            is the cause then. ``None``: every item was tried, and each one's own error says why it stays.
    """

    def __init__(
        self,
        message: str,
        *,
        failed: Sequence[FailedDelete] = (),
        deleted: int = 0,
        error: Exception | None = None,
    ) -> None:
        super().__init__(message)
        self.message: str | None = message
        self.failed: tuple[FailedDelete, ...] = tuple(failed)
        self.deleted = deleted
        self.error = error
        # Whether the same call may succeed later: an unknown outcome settles then, too.
        reasons = [one.error if one.error is not None else error for one in self.failed]
        self.retryable: bool = bool(reasons) and all(
            isinstance(reason, WriteOutcomeUnknownError) or getattr(reason, "retryable", False) for reason in reasons
        )


@dataclass(frozen=True, slots=True)
class ThrottlingReason:
    """Why DynamoDB throttled a request: one of :attr:`ThrottlingError.reasons`.

    Attributes:
        reason: ``<Table|Index><Read|Write><Limit>``, the limit being
            ``ProvisionedThroughputExceeded`` (the provisioned capacity),
            ``AccountLimitExceeded`` (the account's per-table quota in on-demand mode),
            ``KeyRangeThroughputExceeded`` (one partition: a hot key) or
            ``MaxOnDemandThroughputExceeded`` (the table's or index's configured maximum):
            ``"TableWriteKeyRangeThroughputExceeded"``, ``"IndexReadProvisionedThroughputExceeded"``, ...
        resource: The ARN of the throttled table or index, when DynamoDB names it.
    """

    reason: str
    resource: str | None = None


@dataclass(frozen=True, slots=True)
class CancellationReason:
    """Why one operation of a canceled transaction failed.

    Attributes:
        index: Position of the operation in the transaction.
        code: ``"None"`` (did not fail), ``"ConditionalCheckFailed"``, ``"TransactionConflict"``,
            ``"ValidationError"``, ``"ThrottlingError"``, ``"DuplicateItem"``, ...
        message: Details from DynamoDB.
        item: The item as it was, when the operation asked for it on condition failure (left out
            of ``repr()``).
        error: A specific error for this operation when its condition failed:
            ``ItemAlreadyExistsError``, ``VersionConflictError``, ``UniqueConstraintError`` or
            ``ItemNotFoundError`` where dynamoxy knows what the condition meant, else
            ``ConditionalCheckFailedError`` for the condition of the operation (``tx.check()``,
            ``condition=``), with ``.item`` and ``.key`` (``None`` for a ``put_item()``,
            which writes an item rather than a key); ``ItemTooLargeError`` for an item over the
            limit; ``None`` otherwise.
        operation: A description of the operation (``"put User"``), when known.
        step: Position of the transaction's operation (``tx.create()``, ``tx.check()``, ...) that
            planned this one, when known. It differs from ``index`` when dynamoxy adds operations
            (the guard items of unique values), which share the step of the write that owns them.
    """

    index: int
    code: str
    message: str | None = None
    item: dict[str, Any] | None = field(default=None, repr=False)
    error: DynamoxyError | None = None
    operation: str | None = None
    step: int | None = None

    @property
    def failed(self) -> bool:
        """Whether this operation failed."""
        return self.code != "None"


def item_too_large(
    message: str | None, operation: str | None = None, cause: BaseException | None = None
) -> ItemTooLargeError | None:
    """The :class:`ItemTooLargeError` of a cancellation reason whose message is DynamoDB's for the item limit.

    It carries the service fields of ``cause`` (the canceled transaction: ``.request_id``,
    ``.attempts``, ...), with the reason's own ``.message``.
    """
    if not message or not _core.is_item_size_message(message):
        return None
    error = ItemTooLargeError(f"{operation}: {message}" if operation else message)
    _copy_service_fields(error, cause)
    error.message = message  # pyrefly: ignore[missing-attribute]
    return error


def check_item_size(item: Mapping[str, Any], what: str) -> None:
    """Refuses a stored item over DynamoDB's item size limit before any request.

    Raises:
        ItemTooLargeError: The item's size (attribute names and values, as DynamoDB counts
            them) is over 400 KB. The message gives the sizes, not values.
    """
    size, limit = _core.item_size(item)
    if size > limit:
        message = (
            f"{what} is too large: {size:,} bytes, over DynamoDB's item limit of {limit:,} bytes (400 KB, "
            "attribute names included): keep large values elsewhere (S3) and store a reference"
        )
        error = ItemTooLargeError(message)
        error.errors = ()  # pyrefly: ignore[missing-attribute]
        error.message = message  # pyrefly: ignore[missing-attribute]
        raise error


def cancellation_reasons(error: TransactionCanceledError) -> list[CancellationReason]:
    """The reasons of a canceled transaction as :class:`CancellationReason` objects.

    Also available as ``error.cancellation_reasons``. For transactions of
    :class:`dynamoxy.Transaction` the reasons name each operation (``"create Order"``) and carry
    a specific ``error`` where dynamoxy knows what the failed condition meant.
    """
    explained = getattr(error, "_explained_reasons", None)
    if explained is not None:
        return list(explained)
    raw = getattr(error, "reasons", None) or []
    reasons: list[CancellationReason] = []
    for index, entry in enumerate(raw):
        if isinstance(entry, CancellationReason):
            reasons.append(entry)
            continue
        code, message, item = entry
        reasons.append(CancellationReason(index=index, code=code, message=message, item=item))
    return reasons


# The native class gets the explained view as a property, and an empty ``errors`` default
# (``Transaction`` sets the specific errors of the operations it planned).
setattr(TransactionCanceledError, "cancellation_reasons", property(cancellation_reasons))  # noqa: B010
TransactionCanceledError.errors = ()  # pyrefly: ignore[missing-attribute]


def _round_trips(value: object) -> bool:
    try:
        pickle.loads(pickle.dumps(value))  # noqa: S301 - our own value, unpickled to check it
    except Exception:  # noqa: BLE001 - whatever does not pickle or unpickle
        return False
    return True


def _picklable(value: object, active: frozenset[int] = frozenset()) -> object:
    # Leaves out only what does not pickle: the fields of a dataclass and the items of a tuple, list
    # or dict (a key's value, an item's attribute), else the value itself. Whatever it rebuilds is
    # checked as a whole (a dict key may not pickle), and a container met again inside itself is
    # left out, so the result always pickles.
    if _round_trips(value):
        return value
    if id(value) in active:
        return None
    inner = active | {id(value)}
    rebuilt: object
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        fields = {
            field.name: _picklable(getattr(value, field.name), inner)
            for field in dataclasses.fields(value)
            if field.init
        }
        try:
            rebuilt = dataclasses.replace(value, **fields)
        except Exception:  # noqa: BLE001 - a field the dataclass does not accept as None
            return None
    elif type(value) is tuple:
        rebuilt = tuple(_picklable(item, inner) for item in value)
    elif type(value) is list:
        rebuilt = [_picklable(item, inner) for item in value]
    elif type(value) is dict:
        rebuilt = {key: _picklable(item, inner) for key, item in value.items()}
    else:
        return None
    return rebuilt if _round_trips(rebuilt) else None  # the class or a dict key may not pickle


def _reduce_error(error: BaseException) -> tuple[Any, ...]:
    # An error crosses process boundaries (multiprocessing, task queues) as itself. Unpickling
    # creates it without calling its constructor (an application's subclass may take more
    # arguments than the message) and restores its attributes. A value that does not pickle, or
    # does not unpickle, is left out (None): the model class of a model defined in a function, a
    # unique value of a type that does not pickle. ``__reduce__`` does not know which pickler calls
    # it, so the check uses the standard one; values that only cloudpickle sends (lambdas, classes
    # defined in functions) are left out under it too, so that a process that has cloudpickle
    # loaded still sends errors through ``pickle``.
    state = vars(error)
    # The check pickles the state with a pickler of its own, which does not know the objects the
    # outer one has seen: an error met again inside its own check (an error that holds itself)
    # gives its state unchecked, the inner pickler's memo resolves the cycle, and the outer check
    # handles what fails.
    checking: set[int] = _checking.__dict__.setdefault("errors", set())
    if id(error) not in checking:
        checking.add(id(error))
        try:
            if not _round_trips(state):
                state = {name: _picklable(value) for name, value in state.items()}
        finally:
            checking.discard(id(error))
    return (copyreg.__newobj__, (type(error), *error.args), state)  # pyrefly: ignore[missing-attribute]  # ty: ignore[missing-attribute]


# The errors whose pickle this thread is checking (pickles run in several threads: a
# multiprocessing queue's feeder thread, a thread pool).
_checking = threading.local()


def _blank[E: BaseException](error: E, args: tuple[Any, ...]) -> E:
    # A new instance of the error's class, created without calling its constructor, like unpickling.
    cls = type(error)
    return cast("E", cls.__new__(cls, *args))  # ty: ignore[redundant-cast]


def _copy_error[E: BaseException](error: E) -> E:
    copied = _blank(error, error.args)
    vars(copied).update(vars(error))
    return copied


def _deepcopy_error[E: BaseException](error: E, memo: dict[int, Any]) -> E:
    copied = _blank(error, copy.deepcopy(error.args, memo))
    memo[id(error)] = copied
    vars(copied).update(copy.deepcopy(vars(error), memo))
    return copied


# Every dynamoxy error, native or defined above, derives from the native base class. Copies keep
# every attribute: only pickles leave out what does not pickle.
setattr(DynamoxyError, "__reduce__", _reduce_error)  # noqa: B010
setattr(DynamoxyError, "__copy__", _copy_error)  # noqa: B010
setattr(DynamoxyError, "__deepcopy__", _deepcopy_error)  # noqa: B010
