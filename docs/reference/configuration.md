# Configuration reference

Every option of the public configuration surface. `scripts/check_consistency.py` compares the
parameters listed here, and their defaults, with the code's.
Durations accept seconds (`float`) or `timedelta`; `float("inf")` and durations longer than about
31 years (1e9 seconds) mean no limit and are capped there. Counts are `int`s (not `float`s or `bool`s) of
at most 4,294,967,295; other types raise `TypeError` when the object is created.

## `Client(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `region` | `None` | AWS region; default: `AWS_REGION`, `AWS_DEFAULT_REGION`, then the profile's ([Deployment](../guides/deployment.md#region)) |
| `endpoint_url` | `None` | A DynamoDB-compatible endpoint (DynamoDB Local, MiniStack, VPC endpoint); must start with `http://` or `https://` and name a host in ASCII, without credentials (`user:password@`). Default: `AWS_ENDPOINT_URL_DYNAMODB` or `AWS_ENDPOINT_URL`, else AWS |
| `profile` | `None` | Named AWS profile. Credentials and `AWS_REGION` of the environment win over it ([Deployment](../guides/deployment.md#credentials)) |
| `credentials` | `None` | Static `Credentials`; default: the AWS credential chain (environment, profiles, SSO, web identity, container and instance roles), whose credentials are [renewed ahead of their expiry](../guides/deployment.md#credentials-in-production). Static ones are never renewed |
| `timeout` | `10.0` | Time limit of one attempt of a request, connecting included |
| `connect_timeout` | `3.1` | Time limit to establish a connection |
| `max_connections` | `128` | Requests the client has in flight at once, and so its HTTP connections; an attempt waits for a slot before its `timeout` starts, for at most `timeout` (then a retryable `TransportError` that sent nothing) and never past `total_timeout`; a wait of 100 ms or longer, and one that ends without a slot, emits `request.queued`. `None`: no limit ([ADR 0035](../adr/0035-bounded-connections.md)) |
| `connection_idle_timeout` | `30.0` | Seconds an idle HTTP connection stays open for the next request before it is closed |
| `retry` | `RetryPolicy()` | How throttling, server errors, transaction and replicated write conflicts, concurrent-operation limits, clock skew and timeouts are retried, and the client's retry budget |
| `table_prefix` | `""` | Prefix added to every logical table name (`"prod-"`) |
| `table_names` | `None` | Explicit physical names for logical table names (overrides the prefix) |
| `consumed_capacity` | `"TOTAL"` | Capacity reporting requested from DynamoDB: `"TOTAL"`, `"INDEXES"` or `"NONE"` |
| `batch_concurrency` | `4` | Requests of one managed batch sent in parallel |
| `batch_max_rounds` | `8` | Rounds for unprocessed batch items before they are reported (`UnprocessedItemsError`); a request of `batch_get()` that read some of its keys counts as none |
| `slow_operation_threshold` | `None` | Requests slower than this emit `request.slow`: each of a managed batch's, not the batch |
| `telemetry` | `Telemetry()` | OpenTelemetry settings; `None` disables spans and OpenTelemetry metrics |
| `logging` | `None` | `LoggingConfig`; default: every event to the `dynamoxy.*` loggers at its default level |
| `event_buffer` | `10000` | Core events buffered for hooks before new ones are dropped (`events.dropped`) |
| `hook_tasks` | `1000` | Async event hooks running at once (one task per event and hook); past it, events are dropped for async hooks (`client.events.dropped_hooks`, a logged warning) |
| `store` | `None` | A `MemoryStore`: use the in-memory DynamoDB instead of AWS (see `dynamoxy.testing`) |
| `cursor_secret` | `None` | Seal `page.cursor` (encrypted with AES-256-GCM-SIV, bound to the operation and the query's table, index and partition; `after()` refuses other cursors): a random secret of at least 32 bytes, or a list whose first item seals and all open ([ADR 0031](../adr/0031-sealed-cursors.md)) |

## `RetryPolicy(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `max_attempts` | `4` | Attempts per request, the first included; `1` disables retries (`RetryPolicy.none()`), but a managed batch still sends what is left in later rounds, unless `batch_max_rounds=1` |
| `base_delay` | `0.05` | Seconds before the first retry; doubles with every attempt, with full jitter (a `timedelta` is stored as float seconds) |
| `max_delay` | `5.0` | Longest delay between attempts, in seconds; at least `base_delay` |
| `retry_timeouts` | `True` | Retry requests that timed out, lost their connection or got an answer that cannot be read. Such a write may have been applied: writes that would apply twice are not sent again, and an answer the earlier attempt may have caused raises `WriteOutcomeUnknownError` (see [writes with unknown outcome](../guides/errors-and-retries.md#writes-with-unknown-outcome)). When `False`, nothing is sent again after such an attempt, nor after one that failed to connect: writes that may have been applied raise `WriteOutcomeUnknownError`, reads a retryable `TransportError`, and managed batches report the chunk's items in `UnprocessedItemsError` (`.error`) instead of sending them in a later round. Attempts that got no credentials because their source was slow or down sent nothing: they are retried too, and with `False` the first one raises a retryable `CredentialsError` |
| `total_timeout` | `None` | Time limit of a call across its attempts and delays, in seconds: no retry starts when its delay would end past it, and the last attempt's timeout is cut to the time left; the call raises its last error, or `WriteOutcomeUnknownError` for a write that may have been applied. A managed batch is one call; the read that settles a model write has the limit to itself again. Waiting for a table is not limited by it, only each request sent meanwhile: `wait_until_active()` and the calls that wait like it have their own timeout, and `enable_point_in_time_recovery()` and `create_backup()` wait up to five minutes for the backups of a new table (`dynamoxy.deadline()` ends that wait). `None`: only `max_attempts` and `timeout` bound a call, and `batch_max_rounds` a batch ([how long that is](../guides/errors-and-retries.md#timeouts)) |
| `throttle_base_delay` | `1.0` | Seconds before the first retry after throttling, and before the second round of a managed batch's unprocessed items; doubles each time, with full jitter ([ADR 0033](../adr/0033-a-retry-budget-and-longer-backoff-for-throttling.md)) |
| `throttle_max_delay` | `20.0` | Longest delay after throttling and between rounds of unprocessed items, in seconds; at least `throttle_base_delay` |
| `budget` | `500` | Tokens of the client's retry budget, shared by all its calls: a retry after throttling takes 5, one after a conflict (of a transaction, or a replicated write) or for want of valid credentials none, any other retry 14; a call that succeeds gives one back (or those of its last retry that took any). A managed batch sending a failed request again in a new round takes them too. With too few left, calls stop retrying (`request.gave_up` with `reason="retry_budget"`, `batch.incomplete` for batches). At least `14`; `None` disables it |

`with dynamoxy.deadline(seconds):` limits the calls of a block as `total_timeout` limits every call
([Timeouts](../guides/errors-and-retries.md#timeouts)).

## `Credentials(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `access_key_id` | required | Access key id |
| `secret_access_key` | required | Secret access key (hidden in `repr`) |
| `session_token` | `None` | Session token of temporary credentials (hidden in `repr`) |

## `Telemetry(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `tracing` | `True` | Create a span per DynamoDB call (needs `opentelemetry-api`) |
| `metrics` | `True` | Record OpenTelemetry metrics per call |
| `tracer_provider` | `None` | Tracer provider; default: the global one |
| `meter_provider` | `None` | Meter provider; default: the global one |
| `record_expressions` | `False` | Add expressions (placeholders only, never values) to spans as `db.query.text`; PartiQL statements as written |

`Telemetry.disabled()` turns both off.

## `LoggingConfig(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `enabled` | `True` | Log events at all |
| `levels` | `{}` | Level overrides by kind or glob (`{"request.*": "debug"}`): `"debug"`, `"info"`, `"warning"`, `"error"`; an exact kind wins over globs, then the longest matching glob |
| `disabled` | `()` | Kinds or globs that are not logged |
| `include_fields` | `True` | Append the structured fields to log messages (`key=value`) |

Hooks registered with `client.on()` receive events regardless of logging settings.

## `class Model(..., table=...)`

Class keywords of `dynamoxy.Model` and `dynamoxy.PydanticModel` subclasses. `dynamoxy.Document`
subclasses take `datetime_format` too.

| Parameter | Default | Description |
| --- | --- | --- |
| `table` | inherited | Logical table name; models without one are abstract (fields only, for inheritance) |
| `entity` | the class name with `type_attribute` (given or inherited), else `None` | Entity name stored in the type attribute, for several models in one table; for a layout without one, `dynamoxy.SortKeyPrefix("round#")` (the model's items are those whose sort key starts with it) or `dynamoxy.FieldValue("record_type", "plan")` (an attribute of their own, which may be a field). Without one, a model of a table that other models with an entity share reads the items that none of them claims ([ADR 0028](../adr/0028-models-without-an-entity-read-the-items-no-other-model-claims.md)) |
| `type_attribute` | `"_type"` with `entity`, else `None` | Attribute that stores the entity name |
| `abstract` | `False` | A base model that is not stored itself |
| `datetime_format` | inherited, else `"iso"` | How `datetime` fields and automatic timestamps are stored unless a field chooses a codec: `"iso"` (`2026-10-13T08:48:47.966937+00:00`), `"iso_z"` (`2026-10-13T08:48:47.966937Z`), `"epoch"` or `"epoch_ms"` (numbers). Both ISO styles are always read |
| `write_ids` | inherited, else `True` | Each model write stores an id in `_wid` (a random one when it runs alone, with its unique guard items too; one derived from the token in a `client.transaction()`), so that a write whose attempt may have been applied recognises it instead of raising `WriteOutcomeUnknownError` ([ADR 0016](../adr/0016-writes-store-a-write-id.md), [ADR 0036](../adr/0036-model-transactions-settle-by-write-id.md)) |

## `field(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `default` | none (required) | Value used when none is given |
| `default_factory` | `None` | Creates the value when none is given (`list`, `set`, `uuid4`, ...); a function of one parameter gets the values of the fields declared before it (of a dynamoxy `Model`, also stored values of later ones when an item without the attribute is read), typed `dict[str, object]` (`lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)`) |
| `template` | `None` | Derive the value from other fields (`"STATUS#{status}"`, or a `KeyTemplate`); not a constructor argument: an instance has it from its first write, and each write renders it again. Text values of the fields it reads must not contain its separators (`#`) unless `KeyTemplate(..., allow_separators=[...])` names them. As an index key or with `unique=True`, a template that can give two items one text raises `TypeError` (see [`KeyTemplate`](#keytemplate)) |
| `from_key` | `False` | Read the field from the table's stored key, whose template has it ([guide](../guides/single-table-design.md#values-that-only-the-keys-hold)). `True`: writes do not store it, and conditions, filters, projections and updates of it raise `ValidationError`. `"if_missing"`: read from the key where an item lacks the attribute, and stored by writes of the whole item. Keys that could be taken apart in two ways raise `TypeError` when the class is defined |
| `init` | `True` | For type checkers only: templated fields pass `init=False` implicitly |
| `attribute_name` | the field name | DynamoDB attribute name |
| `codec` | from the annotation | How the value is stored (`dynamoxy.codecs`) |
| `unique` | `False` | No two items may have the same value (guard items, transactions) |
| `min_length` | `None` | Minimum length of strings, lists, sets and maps |
| `max_length` | `None` | Maximum length |
| `pattern` | `None` | Regular expression strings must match entirely |
| `ge` | `None` | Values must be greater than or equal to this |
| `gt` | `None` | Values must be greater than this |
| `le` | `None` | Values must be less than or equal to this |
| `lt` | `None` | Values must be less than this |
| `validators` | `()` | Callables `value -> value` raising `ValueError`. They run after the constraints; a write of the whole item (`put()`, `create()`, `save()`) checks the constraints on what they returned, `update()` and the constructor do not |
| `immutable` | `False` | `update()` of the value, and writes of a loaded instance that changed it, raise `ValueError`; `put()` of a new instance over a stored item replaces it |
| `description` | `None` | Documentation of the field |
| `repr` | `True` | Show the field in `repr()` |

## `partition_key(...)`

The partition key; `sort_key(...)` takes the same parameters. Key attributes are stored as
strings, numbers or bytes.

| Parameter | Default | Description |
| --- | --- | --- |
| `default` | none (required) | Value used when none is given |
| `default_factory` | `None` | Creates the value (`lambda: uuid4().hex`) |
| `template` | `None` | Build the key from other fields (`"CUSTOMER#{customer_id}"`, or a [`KeyTemplate`](#keytemplate); values hold none of its separators, and no two items can get one key) |
| `init` | `True` | For type checkers only |
| `attribute_name` | the field name | DynamoDB attribute name |
| `codec` | from the annotation | How the value is stored |
| `min_length` | `None` | Minimum length |
| `max_length` | `None` | Maximum length |
| `pattern` | `None` | Regular expression the value must match entirely |
| `validators` | `()` | Callables `value -> value` raising `ValueError` |
| `description` | `None` | Documentation of the field |

## `sort_key(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `default` | none (required) | Value used when none is given |
| `default_factory` | `None` | Creates the value |
| `template` | `None` | Build the key from other fields (`"ORDER#{order_id}"`, or a [`KeyTemplate`](#keytemplate); values hold none of its separators, and no two items can get one key) |
| `init` | `True` | For type checkers only |
| `attribute_name` | the field name | DynamoDB attribute name |
| `codec` | from the annotation | How the value is stored |
| `min_length` | `None` | Minimum length |
| `max_length` | `None` | Maximum length |
| `pattern` | `None` | Regular expression the value must match entirely |
| `validators` | `()` | Callables `value -> value` raising `ValueError` |
| `description` | `None` | Documentation of the field |

## `KeyTemplate(...)`

The `template=` of a field as an object, for the options below ([guide](../guides/single-table-design.md#separators-in-values)).
A template of a table key, an index key or a `unique` value that can give two items one text raises `TypeError` when the
model is first used ([ADR 0067](../adr/0067-a-key-says-its-values.md)).

| Parameter | Default | Description |
| --- | --- | --- |
| `template` | required | The text with its placeholders (`"ORDER#{order_id}"`, `"DAY#{at:%Y-%m-%d}"`) |
| `allow_separators` | `()` | Fields whose text values may hold the template's separators |
| `allow_ambiguous` | `False` | Accept a template that can give two items one key, for stored keys that have this form: the application keeps them apart |

## `created_at(...)`

A `datetime` set on the first write (a `put()` of a new instance over a stored item is one); `updated_at(...)` takes the same parameters and is set on
every write.

| Parameter | Default | Description |
| --- | --- | --- |
| `init` | `False` | For type checkers only: not a constructor argument |
| `attribute_name` | the field name | DynamoDB attribute name |
| `format` | the model's `datetime_format` | `"iso"` or `"iso_z"` (sortable text ending in `+00:00` or `Z`), `"epoch"` or `"epoch_ms"` (numbers) |
| `description` | `None` | Documentation of the field |

## `updated_at(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `init` | `False` | For type checkers only: not a constructor argument |
| `attribute_name` | the field name | DynamoDB attribute name |
| `format` | the model's `datetime_format` | `"iso"`, `"iso_z"`, `"epoch"` or `"epoch_ms"` |
| `description` | `None` | Documentation of the field |

## `version(...)`

A random token (`Attr[str]`), new on every write, for optimistic locking.

| Parameter | Default | Description |
| --- | --- | --- |
| `init` | `False` | For type checkers only: not a constructor argument |
| `attribute_name` | the field name | DynamoDB attribute name |
| `description` | `None` | Documentation of the field |

## `ttl(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `default` | none (required) | Often `None`, no expiry, in a field declared `X \| None`: `expires_at: Attr[datetime \| None] = ttl(default=None)`; a field declared without `None` refuses it, and reads its default for stored items without the attribute |
| `default_factory` | `None` | Creates the value when none is given; a function of one parameter gets the values of the fields declared before it, typed `dict[str, object]` (`lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)`) |
| `attribute_name` | the field name | DynamoDB attribute name (stored as epoch seconds) |
| `description` | `None` | Documentation of the field |

## `GlobalIndex(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | the class attribute name | Index name |
| `partition_key` | required | Field (or field name) of the index partition key |
| `sort_key` | `None` | Field (or field name) of the index sort key |
| `projection` | `Projection.all()` | `Projection.all()`, `Projection.keys_only()`, `Projection.include(...)`, `"ALL"`, `"KEYS_ONLY"` |
| `throughput` | `None` | `Throughput` for provisioned tables |

## `LocalIndex(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | the class attribute name | Index name |
| `sort_key` | required | Field (or field name) of the alternative sort key |
| `projection` | `Projection.all()` | Copied attributes |

## `Throughput(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `read` | required | Read capacity units |
| `write` | required | Write capacity units |

## `Billing(...)`

Use `Billing.on_demand()` (the default) or `Billing.provisioned(read, write)`.

| Parameter | Default | Description |
| --- | --- | --- |
| `mode` | `"PAY_PER_REQUEST"` | `"PAY_PER_REQUEST"` or `"PROVISIONED"` |
| `throughput` | `None` | `Throughput` of provisioned tables |

## `IndexDefinition(...)`

An index of `Table.create()` (dict-level tables).

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | required | Index name |
| `kind` | required | `"global"` or `"local"` |
| `partition_key` | required | `(attribute, type)`, type `"S"`, `"N"` or `"B"` |
| `sort_key` | `None` | `(attribute, type)` |
| `projection` | `Projection.all()` | Copied attributes |
| `throughput` | `None` | `Throughput` of provisioned tables |

## `client.create_tables(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `models` | required | Model classes (positional); models sharing a table are merged |
| `billing` | on demand | `Billing` |
| `wait` | `True` | Wait until each table is active; a new one with a `ttl()` field is waited for in any case |
| `exist_ok` | `False` | Skip tables that exist instead of raising `ResourceInUseError`, but enable the models' Time to Live on one that has none |
| `stream` | `None` | Stream view type: `"NEW_AND_OLD_IMAGES"`, `"NEW_IMAGE"`, `"OLD_IMAGE"`, `"KEYS_ONLY"` |
| `deletion_protection` | `False` | Turn on deletion protection |
| `tags` | `None` | Tags for every table |

`client.ensure_tables(*models, billing=None, wait=True)` creates missing tables, global indexes
and TTL settings and never deletes anything.

## `Table.create(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `partition_key` | required | `(attribute, type)` |
| `sort_key` | `None` | `(attribute, type)` |
| `indexes` | `()` | `IndexDefinition`s |
| `billing` | on demand | `Billing` |
| `stream` | `None` | Stream view type |
| `ttl_attribute` | `None` | Enable Time to Live on this attribute |
| `table_class` | `None` | `"STANDARD"` or `"STANDARD_INFREQUENT_ACCESS"` |
| `deletion_protection` | `False` | Turn on deletion protection |
| `tags` | `None` | Tags |
| `encryption_key` | `None` | Customer managed KMS key (id, ARN or alias) |
| `wait` | `True` | Wait until the table is active |

## `testing.memory_client(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `store` | a new `MemoryStore` | Share a store between clients to share data |
| `tables` | `()` | Model classes whose tables the client gets at once, without awaiting, as `testing.create_tables()` creates them (`ACTIVE`, TTL enabled, the client's `table_prefix`) |
| `options` | — | Any other `Client` option (keyword arguments); `retry` defaults to short delays |

## `testing.create_tables(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `target` | — | An in-memory client (its physical names) or `MemoryStore` (logical names) |
| `models` | — | Model classes (positional); models sharing a table are merged |
| `exist_ok` | `False` | Skip tables that exist instead of raising `ResourceInUseError` |

## `testing.inject_fault(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `target` | required | An in-memory client or `MemoryStore` |
| `operation` | `None` | DynamoDB operation (`"PutItem"`, one `dynamoxy operations` lists); every operation when omitted |
| `table` | `None` | Physical table name, or a model class (its table's name in `target`); every table when omitted. It need not exist yet. A call matches when it uses the table, also among others (a batch or transaction of several tables, a PartiQL statement on it) |
| `error` | `None` | `"throttling"`, `"request_limit"`, `"internal"`, `"unavailable"`, `"conflict"`, `"replicated_write_conflict"`, `"access_denied"` or any DynamoDB error code (with `message`, a clock skew error is `error="InvalidSignatureException", message="Signature expired: ..."`). `"conflict"` cancels a transaction, as DynamoDB does (`TransactionCanceledError`, the reason of its first operation on `table` being `TransactionConflict`), and fails other calls with `TransactionConflictError` |
| `message` | `None` | Error message |
| `unprocessed` | `False` | Batch operations return requests unprocessed: those of `table` when it is given (the others are processed), else every request |
| `latency` | `None` | Seconds to wait before the call runs |
| `lose_response` | `False` | The call runs, then its response is lost (a `TransportError`, which the client retries), as when a connection drops after a write was applied |
| `refuse_connection` | `False` | The call fails before its request is sent, as when the connection is refused (a `TransportError` that sent nothing: the client retries every write, and nothing is applied) |
| `times` | `1` | Number of calls affected, at least 1; `None`: every matching call until the fault is cancelled or cleared |
| `after` | `0` | Matching calls to let through before the fault affects one |
| `throttling_reasons` | `None` | With `error`: the `ThrottlingReasons` of the throttling error (`["TableWriteKeyRangeThroughputExceeded"]`), which `ThrottlingError.reasons`, `request.throttled` events and spans carry; each names the ARN of `table` when it is given |

Give exactly one of `error`, `unprocessed`, `latency`, `lose_response` and `refuse_connection`. It
returns the `testing.Fault`: `triggered` (calls affected), `remaining`, `pending` and
`fault.cancel()`. Mistakes (a misspelt operation or error shortcut, `times` below 1, a table name
DynamoDB refuses or one without the client's `table_prefix`) raise `ValueError` before anything is
stored.

## Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `DYNAMOXY_WORKER_THREADS` | one per CPU, at least 2 and at most 4 | Threads that run the I/O of every client of the process (HTTP, TLS, signing, JSON), outside the GIL. A whole number of at least 1; anything else is ignored. Read once, when the process makes its first call. When to change it: [Deployment](../guides/deployment.md#worker-threads) |

The AWS SDK reads its own variables (`AWS_REGION`, `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, ...;
[Deployment](../guides/deployment.md) has the credential chain). `AWS_SDK_UA_APP_ID` names the application in the
user agent of its requests (`app/<name>`), next to `lib/dynamoxy/<version>`, which dynamoxy adds.
`HTTPS_PROXY` applies to `https://` endpoints and `HTTP_PROXY` to `http://` ones, a local `http://127.0.0.1` one too,
unless `NO_PROXY` lists them. `AWS_MAX_ATTEMPTS` and `AWS_RETRY_MODE` are ignored: `RetryPolicy` decides.
