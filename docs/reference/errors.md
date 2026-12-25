# Errors reference

Errors of calls and of data derive from `dynamoxy.DynamoxyError` and are exported from `dynamoxy`
(and `dynamoxy.errors`). Mistakes in the calling code raise Python's `ValueError` or `TypeError`: a bad
option, an `update()` without actions or of an immutable field, an unknown index.
`scripts/check_consistency.py` verifies that every name in `dynamoxy.errors.__all__` is documented
here, with the `.retryable` of its class.

Every error has `.retryable`: whether the same call may succeed later, without a change in the
call or the host: whether retrying can help. dynamoxy already retried retryable errors according
to the client's `RetryPolicy` before raising them; a clock skew error its own retry did not fix
is not retryable (only fixing the host's clock helps). Errors returned by
DynamoDB also carry `.code` (`"ConditionalCheckFailedException"`, or
`"TransactionCanceledException"` when a model's unique fields made the write a transaction), `.message`, `.operation`
(`"PutItem"`), `.request_id` and `.status_code`; errors of a call carry `.attempts`,
`.throttles` (attempts DynamoDB throttled), `.requests` (requests sent: 1 for a single call,
several for a managed batch) and `.duration` (seconds, retries included).

Messages name models, fields, attributes and types, but never keys, unique values or stored
values (except the random tokens of a `version()`): those may be personal data, and messages end up in logs. The errors carry them as
attributes (`.key`, `.item`, `.value`, `FieldError.value`), and the messages say where to look
(`User does not exist (see .key)`). DynamoDB's own messages (`.message` of service errors) are
passed on as DynamoDB words them, without the attribute values they quote (`(values left out)`); a
few quote other parts of the request (`Value 'b' at 'backupName' failed to satisfy constraint`).

```text
DynamoxyError
├── ConfigurationError
├── ValidationError                         .errors: tuple[FieldError, ...]
│   ├── InvalidCursorError
│   └── ItemTooLargeError
├── ItemDecodeError                         .errors: tuple[FieldError, ...], .model, .key
│   └── StreamRecordError                   .sequence_number, .event_id
├── ItemNotFoundError
├── ServiceError
│   ├── ConditionalCheckFailedError         .item
│   │   ├── ItemAlreadyExistsError
│   │   ├── VersionConflictError
│   │   └── UniqueConstraintError
│   ├── TransactionCanceledError            .cancellation_reasons, .errors
│   ├── TransactionConflictError, TransactionInProgressError, IdempotentParameterMismatchError
│   ├── ThrottlingError                     .reasons: tuple[ThrottlingReason, ...]
│   ├── ReplicatedWriteConflictError
│   ├── ResourceNotFoundError, ResourceInUseError, LimitExceededError
│   ├── ItemCollectionSizeLimitExceededError, DuplicateItemError, BackupError
│   └── AccessDeniedError, ClockSkewError, InternalServerError
├── UnprocessedItemsError                   .unprocessed, .error
├── ItemsNotDeletedError                    .failed: tuple[FailedDelete, ...], .deleted, .error
├── TransportError
├── WriteOutcomeUnknownError                .item
├── AfterHookError                          .hook, .function, .model, .key, .error
├── CredentialsError
└── ShutdownError
```

## Base classes

| Error | Retryable | Raised when |
| --- | --- | --- |
| `DynamoxyError` | — | Base class of every dynamoxy error |
| `ServiceError` | depends | DynamoDB returned an error; subclasses name the common ones, others keep the `.code` |

## Validation and data

| Error | Retryable | Raised when |
| --- | --- | --- |
| `ConfigurationError` | no | The client cannot connect with its configuration, usually because no region is configured, or because `AWS_ENDPOINT_URL` or a profile names an endpoint that no request can be sent to. Options that are wrong by themselves raise `ValueError` or `TypeError` in `Client(...)` |
| `ValidationError` | no | A value, key, expression or request is invalid: model validation (before any I/O; `.errors` lists every `FieldError`), local checks (limits, sizes, names; query mistakes such as a `where()` on another attribute than the sort key, `is_in()` in it, or a query filter on a key attribute, with a `FieldError` for the field and a message that says what to write instead), names and values that `patch()` refuses (a `FieldError` for each, by the name in the dict) or DynamoDB's `ValidationException` |
| `InvalidCursorError` | no | `query.after(cursor)` got a cursor that dynamoxy did not produce (or one longer than any key needs), or one of another partition, or one whose key is outside the query's sort key condition (another entity's listing of the partition, another range; checked when the query runs) (for model reads, also one without the key attributes of the query), or one of a segment of a parallel scan given to another segment, another number of segments, a whole scan or a query; with `Client(cursor_secret=...)` also any cursor not sealed by one of its secrets, or sealed for another operation, table, index, partition or scan segment; raised before any request, with a `FieldError` for `cursor` (without its value) in `.errors`. A `ValidationError`: answer it as invalid input (400) |
| `ItemTooLargeError` | no | A whole item that a model write, a transaction or a batch writes is over DynamoDB's 400 KB limit: refused before any request (`a Blob item is too large: 500,021 bytes, ...`; a batch writer refuses it in `put()` and keeps the other writes queued). Otherwise DynamoDB refused an item over its 400 KB limit, which counts the item's entries in the table's local indexes too (`Item size has exceeded the maximum allowed size`, or `... to update ...` for `UpdateItem`); a `ValidationError`. A transaction that DynamoDB canceled for it carries one in the operation's `CancellationReason.error` and in `.errors`, and a batch in `UnprocessedItemsError.error`. Store large values elsewhere (S3) and keep a reference |
| `FieldError` | — | Not an exception: one problem of a `ValidationError` or an `ItemDecodeError` (`.path`, `.message`, `.value`; `str()` and `repr()` leave the value out) |
| `ItemDecodeError` | no | A stored item does not match its model (missing required attributes, wrong types): the data in the table is wrong, not the caller's input, so it is no `ValidationError` ([ADR 0052](../adr/0052-a-stored-item-that-does-not-decode-is-no-validation-error.md)). After a write the message says that the write was applied; `.model`, `.key`, and `.errors` with each stored value in `FieldError.value`. Reads stop at the first such item, unless `on_decode_error(handler)` (queries, scans, collections) or `batch_get(keys, on_decode_error=handler)` hands it over and goes on |
| `StreamRecordError` | no | `dynamoxy.streams.changes()` cannot turn a record into a change: an image does not fit its model, the record is malformed or not a DynamoDB Streams record, or a record without images fits the keys of several models; `.sequence_number` and `.event_id` of the record (report it in `batchItemFailures`), `.model`, `.key`, `.errors` |
| `ItemNotFoundError` | no | `get_or_raise()`, `Query.one()`, or `update()` of an item that does not exist (without `upsert`); `.model`, `.key` (`None` from `Query.one()`) |

## Conditions and concurrency

| Error | Retryable | Raised when |
| --- | --- | --- |
| `ConditionalCheckFailedError` | no | A `condition=` did not hold; `.item` is the stored item when DynamoDB returned it, `.key` the key of the item a model write targeted. Also a `save()`, `put()` or batch put of an instance whose earlier write was applied and could not be read back or loaded, or, without a `version()`, that two `update()` calls at once changed the same attribute of, or whose unsaved change would undo what another writer stored in that field or that holds an attribute beside its fields that differs from what an `after_load` hook made of the item that an `update()` left, cut or answered (`.item` is `None`; nothing was sent): `refresh()` it (`consistent=False` is not enough) and try again, or set such a field with an `update()`; `refresh()` replaces an attribute that is no field and that an `after_load` hook makes: assign it again. So does a `create()`, `put()`, `save()`, `update()` or `patch()` of an instance whose last 20 writes were all cut, the oldest of them an update, unless it is another attempt of one of those with its `token=`; a `delete()` and a batch put are sent |
| `ItemAlreadyExistsError` | no | `create()` found an item with the same key; `.model`, `.key`, `.item` |
| `VersionConflictError` | no | Optimistic locking failed: the stored version is not the one the instance was loaded with, or the item was deleted, or an earlier write of the instance was applied and could not be read back or loaded, or an attribute that is no field differs from what an `after_load` hook made of the item (as above); `.model`, `.key`, `.expected_version`, `.item`. Reload, re-apply, save again |
| `UniqueConstraintError` | no | A value of a `unique=True` attribute is used by another item; `.model`, `.field`, `.value`. Also raised by a write that would delete the guard item of a value another item owns (two items hold it); `.item` is that guard |
| `TransactionCanceledError` | only when every failed operation hit a conflict or throttling (retried first) | DynamoDB canceled a transaction. `.cancellation_reasons` (or `dynamoxy.cancellation_reasons(error)`) lists a `CancellationReason` per operation; `.errors` holds the specific error of each failed condition: those of model operations, and a `ConditionalCheckFailedError` for a failed `tx.check()` or `condition=` |
| `CancellationReason` | — | Not an exception: `.index`, `.code` (`"None"` when that operation did not fail, `"ConditionalCheckFailed"`, `"TransactionConflict"`, `"DuplicateItem"`, ...), `.message`, `.item`, `.error`, `.operation`, `.step` (the position of the `tx.*()` call that planned it; `.index` counts the guard items of unique values too), `.failed` |
| `TransactionConflictError` | yes | A single write met a transaction that is updating its item. A transaction that meets a conflict raises `TransactionCanceledError` instead, with the reason `TransactionConflict` |
| `TransactionInProgressError` | yes | A transaction with the same idempotency token is still running |
| `IdempotentParameterMismatchError` | no | An idempotency token was used by another request in the last 10 minutes, and no item shows that it was this write: it was applied and its items written since, it was canceled (DynamoDB keeps that token too), or the token names another write. Nothing of this call was applied. Read the items; [a used token](../guides/errors-and-retries.md#a-used-token) |
| `DuplicateItemError` | no | A PartiQL `INSERT` targets an existing item |
| `ReplicatedWriteConflictError` | yes | A write to a global table with multi-Region strong consistency (MRSC) met a write of the same item in another Region (`ReplicatedWriteConflictException`) on every attempt; nothing was applied, so writes that must not apply twice are retried too |
| `ItemsNotDeletedError` | when each item's reason is, or its outcome is unknown | `delete_many()` left items; the others are deleted, with their guard items. `.failed` holds a `FailedDelete` for each, `.deleted` counts the others, and `.error` is what stopped the call or its last request (also `__cause__`, unless an `after_delete` hook failed), `None` when each item's own error says why it stays. The same call again is safe; an item that another writer changed has to be read again first. Don't send the keys to a batch write: it would leave their guard items |
| `FailedDelete` | — | Not an exception: one item of `ItemsNotDeletedError.failed`: `.target` (the instance or key as given), `.key`, and `.error`, as `delete()` would raise it (`VersionConflictError`, `UniqueConstraintError`, what a `before_delete` hook raised, `WriteOutcomeUnknownError`, ...), or `None` when it was not tried |

## Capacity and resources

| Error | Retryable | Raised when |
| --- | --- | --- |
| `ThrottlingError` | yes | DynamoDB throttled the request (`ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded`) on every attempt; `.reasons` holds a `ThrottlingReason` for each limit DynamoDB names (empty when it names none), and the message ends with them |
| `ThrottlingReason` | — | Not an exception: `.reason`, `<Table\|Index><Read\|Write><Limit>` with the limit `KeyRangeThroughputExceeded` (a hot partition key), `ProvisionedThroughputExceeded`, `AccountLimitExceeded` or `MaxOnDemandThroughputExceeded` (`"TableWriteKeyRangeThroughputExceeded"`), and `.resource`, the ARN of the table or index (`None` when DynamoDB leaves it out) |
| `UnprocessedItemsError` | yes, unless `.error` is not | A managed batch still had unprocessed items after `batch_max_rounds` rounds, or a request of it failed (`.error`: a retryable error in every round, or one that stops the batch: one that is not retried, or a clock skew error its own retry or the batch's resend did not fix, which is not retryable); `.unprocessed` lists the `(kind, item_or_key)` pairs that were not done |
| `ResourceNotFoundError` | no | The table does not exist, or the index that `delete_index()` names (a query or scan of a missing index raises `ValidationError`, backups `BackupError`). For item, query, batch, transaction and `DescribeTable`/`DeleteTable` calls the message names the table (its physical name, the model and logical name with the `table_prefix` that gave it), where it was looked for (region, endpoint or the in-memory store) and what to do (create it; for `DescribeTable`, `DeleteTable` and `DescribeTimeToLive`, check its name); `.table` is the physical name when the call names one table, and `.message` stays DynamoDB's. A managed batch (`batch_put()`, `batch_get()`, `batch_writer()`) of a missing table raises `UnprocessedItemsError` with such an error in `.error` |
| `ResourceInUseError` | no | The table exists already or is being created, updated or deleted |
| `LimitExceededError` | when operations run at once | `LimitExceededException`. Too many control-plane operations at once (`Only 10 tables can be created, updated, or deleted simultaneously`, the account's 500): retried with throttling's backoff, raised when still refused. Not retried: one online index at a time per table (`Only 1 online index can be created or deleted simultaneously per table`: wait for the index to become active, as `ensure_tables()` does), and quotas (tables per account, 50 tags, throughput decreases a day) |
| `ItemCollectionSizeLimitExceededError` | no | An item collection of a table with local indexes exceeds 10 GB |
| `BackupError` | no | A backup or point-in-time recovery operation failed (backup missing, PITR disabled, restore target exists, or a new table's backups not available after five minutes) |

## Access, transport and lifecycle

| Error | Retryable | Raised when |
| --- | --- | --- |
| `AccessDeniedError` | no, unless refused credentials were not loaded again yet | The credentials are not allowed to perform the request (IAM), or DynamoDB refused them: expired, invalid, or a wrong signature for another reason than the clock. Expired and unknown ones (`ExpiredTokenException`, `UnrecognizedClientException`) of the credential chain are loaded again and the attempt is retried once, at once: the error is raised when that is refused too, and is `.retryable` only when the call ended before that retry (`max_attempts=1`, `total_timeout`), as the next call loads them. A proxy's 403 is a `ServiceError` with the code `UnknownError`, or a `TransportError` when it refuses the tunnel to an `https://` endpoint such as AWS's |
| `ClockSkewError` | until its retry was refused | DynamoDB refused the request's signature because the host's clock differs from DynamoDB's by more than 5 minutes (`InvalidSignatureException: Signature expired: ...` or `Signature not yet current: ...`, or a signature error other than `AccessDeniedException` whose response's `Date` is more than 5 minutes off the local clock). The AWS SDK corrects its clock from the response and the attempt is retried once, at once; this error is raised when that retry is refused too, with `.retryable` `False`: retrying cannot help until the clock is fixed. It is `True` only when the call ended before its clock skew retry (`max_attempts=1`, the attempts or the retry budget ran out, `total_timeout`), as the next request is signed with the corrected clock. Synchronize the host's clock (NTP) |
| `CredentialsError` | when the source was slow or down | There were no valid AWS credentials to sign the request with, or DynamoDB refused those in hand and others could not be loaded, so nothing was applied. `.retryable` is `True`, and the call retried within its attempts and time, when their source timed out, refused the connection, or answered 5xx or a throttle, and also when the call's `timeout` passed while it waited for them. It is `False` when none are configured, the profile cannot be used, the SSO session has ended or STS refused. A failing `credential_process` or an unreadable token file is retryable once the client has loaded credentials before. The message names the source and what to do, and leaves out what it answered or printed ([ADR 0063](../adr/0063-credentials-are-renewed-ahead-by-no-call.md)) |
| `InternalServerError` | yes | DynamoDB failed internally (HTTP 5xx) on every attempt of a read (a write may have been applied: `WriteOutcomeUnknownError`) |
| `TransportError` | yes, but not for an answer with a malformed value | A network failure, a timeout (`timeout`, `connect_timeout`) or an answer that cannot be read (empty, cut short, not DynamoDB's) on every attempt of a read, or of a write that was never sent (one that may have been applied: `WriteOutcomeUnknownError`). Also a `wait_until_active()` that timed out. A failure to connect says so in one line with the endpoint and the cause (`GetItem failed: cannot connect to http://localhost:8000: Connection refused (os error 111)`, `DNS lookup failed: ...`, `TLS handshake failed: ...`, `the proxy did not connect to it`), not the AWS SDK's chain of errors |
| `WriteOutcomeUnknownError` | no | A write may have been applied, and no answer said whether it was: an attempt timed out, lost its connection, got a 5xx or an answer that cannot be read, and the write was not sent again (it would apply twice: `ADD` of a number, `list_append`, a change of a list's element), or the next attempt failed its condition, or returned old values or none, which the earlier attempt may have caused, or a later attempt was refused for a reason that says nothing about the earlier one (an expired token, permissions, a missing table, a limit; the message names it), or the attempts ran out without an answer (throttled, or the last one timed out or got a 5xx). Also a write with a `token=` whose item could not be read after it: an update that was applied, as the message says, or a repeat that is not the same request. `.item` is the item DynamoDB returned to that next attempt, or, after a model write's settlement read, the item as stored now. Neither a `TransportError` nor a `ConditionalCheckFailedError`: trying again as after those may apply the write twice. Answer a 504, and repeat the call with its `token=`, or read the item |
| `AfterHookError` | no | A write was applied, and then one of its `after_*` hooks (or an `after_load` hook, on the item the write returned) failed with a dynamoxy error, in `.error` and `__cause__`. `.hook` is the hook point, `.function` the hook's name, `.model` and `.key` the item written. Don't make the write again, also when `.error.retryable`: do what the hook should have done. Other exceptions of a hook are raised as they are ([ADR 0054](../adr/0054-an-after-hooks-error-is-not-the-writes.md)) |
| `ShutdownError` | no | The client was closed, or the interpreter is exiting; create a new client |
