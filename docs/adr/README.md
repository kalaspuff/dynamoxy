# Architecture decision records

An ADR records a decision that shapes dynamoxy, with its context and consequences. Write one
when a change alters a layer boundary, a stored or wire format, a default with behavioural
impact, or a guarantee (an invariant in [architecture.md](../architecture.md)). Number them in
order (`NNNN-short-title.md`) and list them below; `scripts/check_consistency.py` checks the list.

Status values: **Accepted** (or **Accepted, amended by NNNN** when a later ADR adjusts it),
**Superseded by NNNN**, **Deprecated**.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-rust-core-python-api.md) | Rust core for protocol, timing and I/O; Python for models and application objects | Accepted |
| [0002](0002-aws-sdk-transport-own-retries.md) | The AWS SDK for Rust as transport, with dynamoxy's own retries | Accepted, amended by 0033, 0035 and 0038 |
| [0003](0003-in-memory-dynamodb.md) | An in-memory DynamoDB in the core, held to parity with the emulator | Accepted |
| [0004](0004-expressions-built-in-python.md) | Expressions are built in Python and parsed, validated and evaluated in Rust | Accepted |
| [0005](0005-unique-constraints-guard-items.md) | Unique attributes with guard items written in transactions | Accepted, amended by 0013 |
| [0006](0006-attr-descriptors-dataclass-transform.md) | Fields are `Attr[T]` descriptors declared with `dataclass_transform` | Accepted |
| [0007](0007-repositories-over-active-record.md) | Repositories (data mapper) instead of active record | Accepted, amended by 0011 |
| [0008](0008-stored-formats.md) | Stored formats: codecs, sortable timestamps, entity types, cursors | Accepted, amended by 0013, 0019, 0025 and 0031 |
| [0009](0009-timestamp-formats.md) | Timestamps with a `Z` suffix (`"iso_z"`), chosen per model with `datetime_format` | Accepted |
| [0010](0010-asyncio-bridge.md) | An own asyncio bridge: results delivered through per-loop ports, in-memory calls polled inline | Accepted |
| [0011](0011-instances-remember-their-repository.md) | Model instances remember the repository that read or wrote them and persist themselves through it | Accepted, amended by 0017, 0024 and 0029 |
| [0012](0012-reads-of-partial-indexes.md) | Model reads of indexes that hold only some attributes: the type attribute is projected, entries are never decoded into instances | Accepted, amended by 0021 |
| [0013](0013-stored-forms-read-back-as-written.md) | Stored numbers and timestamps read back as written: canonical numbers in guards and templates, UTC for formatted datetimes, exact epochs | Accepted |
| [0014](0014-writes-keep-undeclared-attributes.md) | Writes of loaded instances keep the attributes their model does not declare | Accepted |
| [0015](0015-stored-values-decode-exactly.md) | Stored values decode exactly to their declared type, or raise `ItemDecodeError` | Accepted |
| [0016](0016-writes-store-a-write-id.md) | Model writes store a random write id (`_wid`), so a retry recognises its own earlier attempt | Accepted, amended by 0036 |
| [0017](0017-models-create-items-with-an-explicit-client.md) | Models create items with an explicit client: `Model.create(client, ...)`, typed like the constructor | Accepted, amended by 0018, 0023 and 0029 |
| [0018](0018-models-read-items-with-an-explicit-client.md) | Models read items with an explicit client: `Model.get(client, ...)` and `Model.query(client, ...)` | Accepted, amended by 0023, 0029 and 0039 |
| [0019](0019-missing-attributes-read-as-none-or-empty-sets.md) | A missing attribute reads as `None` or an empty set where the field can hold one, not as the field's default | Accepted, amended by 0026 |
| [0020](0020-documents-keep-undeclared-keys.md) | Documents read from an item keep the map keys their class does not declare | Accepted |
| [0021](0021-index-reads-follow-dynamodbs-refusals.md) | Filters and projections of indexes follow DynamoDB's refusals, measured against it; queries of an index without the type attribute fail | Accepted |
| [0022](0022-versions-are-random-tokens.md) | Versions are random tokens, new on every write, so a stale instance never matches again | Accepted |
| [0023](0023-models-scan-and-instances-create-themselves.md) | `Model.scan(client)`, and instances create themselves with `instance.create(client)` | Accepted, amended by 0029 |
| [0024](0024-stream-records-decode-into-model-changes.md) | DynamoDB Streams records decode into changes of models (`dynamoxy.streams`); `from_item()` refuses guard items and other models' items | Accepted, amended by 0025 and 0028 |
| [0025](0025-entities-by-sort-key-prefix-or-field-value.md) | Entities of existing layouts are told apart by a sort key prefix (`SortKeyPrefix`) or a field value (`FieldValue`) | Accepted |
| [0026](0026-ttl-fields-follow-their-annotation.md) | `ttl()` fields follow their annotation: `None` (no expiry) only where declared, and items without the attribute read the default | Accepted |
| [0027](0027-reads-by-key-find-the-models-own-items.md) | Reads by key find only the model's own items: where another model's item or a guard item has the key, `get()` returns `None`, `exists()` `False`, `get_or_raise()` raises `ItemNotFoundError`; queries of a guard item's partition read nothing | Accepted, amended by 0028 and 0032 |
| [0028](0028-models-without-an-entity-read-the-items-no-other-model-claims.md) | A model without an entity reads the items no other model of its table claims (by entity name, `FieldValue` or `SortKeyPrefix`), and refuses writes at the keys of other models' sort key prefixes | Accepted, amended by 0041 |
| [0029](0029-a-default-client-for-model-calls.md) | A default client for model calls: `dynamoxy.use(client)` (a scope of the current context) and `dynamoxy.set_default_client(client)` (process-wide); a client passed explicitly wins | Accepted, amended by 0043 |
| [0030](0030-refused-key-values-raise-validation-error.md) | Key values a field refuses (and keys outside a `SortKeyPrefix`) raise `ValidationError` with `.errors`, as the constructor does; mistakes in how a call is made stay `ValueError` | Accepted, amended by 0034, 0037 and 0041 |
| [0031](0031-sealed-cursors.md) | `Client(cursor_secret=...)` seals cursors: encrypted (AES-256-GCM-SIV) and bound to the query's operation, table, index and partition; unsealed cursors are refused while a secret is set | Accepted, amended by 0043 |
| [0032](0032-writes-refuse-keys-of-guard-items.md) | Model writes refuse a partition key value that starts with `_unique#` (the guard items' key space) with `ValidationError`, before any request | Accepted |
| [0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md) | A client-wide retry budget (`RetryPolicy(budget=500)`: 5 tokens a retry after throttling, 14 any other) and a longer backoff after throttling and between rounds of unprocessed items (`throttle_base_delay=1.0`, `throttle_max_delay=20.0`) | Accepted, amended by 0038 and 0040 |
| [0034](0034-query-mistakes-raise-dynamodbs-error-before-the-request.md) | Query mistakes DynamoDB refuses (`where()` on a non-key field, `is_in()` in it, a query filter on a key) raise its `ValidationError` before the request, saying what to change; missing tables and refused connections name the table and the endpoint | Accepted, amended by 0041 |
| [0035](0035-bounded-connections.md) | A client bounds its requests in flight, and so its HTTP connections (`max_connections=128`, a slot per attempt before its timer starts), and closes connections idle for `connection_idle_timeout` (30 s) | Accepted, amended by 0040 |
| [0036](0036-model-transactions-settle-by-write-id.md) | Model writes that run as transactions (unique guards, `client.transaction()`) settle an unknown outcome by the write id in their item; deletes of unique models without a version or condition by the item being gone | Accepted |
| [0037](0037-key-template-values-hold-no-separator.md) | Text values of fields that key templates read hold none of the template's separators (`ValidationError` before any request; `KeyTemplate(..., allow_separators=[...])` allows them), and stored keys given directly must fit their template | Accepted |
| [0038](0038-classify-clock-skew-limits-and-replicated-write-conflicts.md) | Clock skew errors are retried once at once and raise `ClockSkewError`; `LimitExceededException` is retried (as throttling) when operations run at once; `ReplicatedWriteConflictException` is a retryable conflict that applied nothing; `ThrottlingError.reasons` keeps DynamoDB's throttling reasons | Accepted, amended by 0043 |
| [0039](0039-model-classmethods-for-every-read-by-key.md) | `get_or_raise`, `exists` and `batch_get` are model classmethods with the optional client of `get`, and part of the model API; `count` stays on the repository and on queries | Accepted |
| [0040](0040-how-long-a-call-takes-with-the-defaults.md) | A wait for a `max_connections` slot ends after the attempt's `timeout`; a transaction canceled by throttling backs off as throttling; `total_timeout` stays off by default, and the guides state how long a call takes with the defaults | Accepted |
| [0041](0041-the-last-refused-keys-raise-validation-error.md) | Keys another model claims, template values stored as no attribute, numbers out of range in keys compared before the request, `consistent=True` on a global index, and query filters or global index projections of attributes the index does not hold raise `ValidationError`, not `ValueError` | Accepted |
| [0042](0042-one-clock-for-tests-of-the-memory-backend.md) | The memory backend has a clock tests set and move (`testing.set_time`, `advance_time`), read by every time it keeps and by the models' timestamps; `purge_expired()` defaults to it, else to Python's clock | Accepted |
| [0043](0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md) | A clock skew error is not retryable once its retry was refused too; a scan cursor of one segment continues only that segment (bound when sealed, recorded when not); model calls without a client raise `RuntimeError` | Accepted |
| [0044](0044-call-deadlines.md) | `dynamoxy.deadline(seconds)` bounds the calls of a block as `total_timeout` does (whichever ends first), with `reason="deadline"`; the read that settles a write cut at it gets the block's length again; a `create()`/`put()`/`save()`/`update()`/`delete()` of an instance cancelled after it was sent is settled by the instance's next one of its kind (its write id stays on the instance; the same update is not applied twice) | Accepted, amended by 0046 |
| [0045](0045-a-type-complete-api-for-strict-applications.md) | The public API is type-complete (`pyright --verifytypes` at 100% in CI, docs and suite checked in strict mode); conditions are typed `Condition`, not `bool`, so a comparison of the wrong type is refused; `field()` defaults must fit the field | Accepted, amended by 0047 |
| [0046](0046-retried-writes-by-key-transactions-and-other-kinds.md) | Updates and deletes take `token=` (an idempotency key of the application's) and run as a one-operation transaction with that `ClientRequestToken`; a transaction with a token settles a repeat DynamoDB refuses (`IdempotentParameterMismatchError`) or no longer knows by the write ids the token derives; instances of a transaction cut after it was sent keep their writes pending; writes of one instance settle each other's whatever their kind | Accepted |
| [0047](0047-typed-key-values.md) | Reads by key take values of fields, `User.get(client, User.user_id.eq("u1"))`, so that type checkers refuse a misspelled field, a value of another type and another model's field; plain values and keyword arguments are deprecated until 0.10 | Accepted |
