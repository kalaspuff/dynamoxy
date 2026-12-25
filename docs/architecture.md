# Architecture

dynamoxy has three layers: a Rust core that speaks DynamoDB (`crates/dynamoxy-core`), a thin PyO3
binding (`crates/dynamoxy-py`, built into `dynamoxy._core`) and the Python API
(`python/dynamoxy`). The core owns protocol, timing and I/O; Python owns application objects:
models, validation, hooks, middleware, logging and OpenTelemetry. Read this document before any
non-trivial change. It defines the layers, the pipelines and the invariants every change must
preserve. Decisions behind it are recorded in [docs/adr](adr/README.md).

## Layers

```text
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│ Python API  python/dynamoxy                                                              │
│                                                                                          │
│  models.py  attributes.py  _pydantic.py   declare models (Attr descriptors / pydantic),  │
│                                           Model.create/get/query([client], ...), instances│
│  schema.py  codecs.py                     ModelSchema: fields, keys, templates, indexes,  │
│                                           encode/decode/validate (per model, cached)      │
│  repository.py  transactions.py  batch.py  plan writes (_WritePlan), run hooks, guards    │
│  query.py  collection.py  table.py        reads, cursors, dict-level API, table admin    │
│  constraints.py                           unique guard items                             │
│  streams.py                               DynamoDB Streams records → changes of models   │
│  expressions.py                           typed paths → expression strings + placeholders │
│  client.py  middleware.py                 Client: lifecycle, call pipeline, factories    │
│  events.py  telemetry.py  results.py      events/logging/hooks, OpenTelemetry, collect() │
│  errors.py  testing.py  __main__.py       error tree, test helpers, CLI                  │
│  pytest_plugin.py                         fixtures for applications' tests (opt-in)      │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ Binding  crates/dynamoxy-py → dynamoxy._core (abi3, CPython ≥ 3.12)                      │
│                                                                                          │
│  runtime.rs   one Tokio runtime per process, asyncio bridge, fork reset, atexit shutdown  │
│  client.rs    CoreClient (one async method per DynamoDB operation), MemoryStore           │
│  convert.rs   Python values ⇄ AttributeValue, outputs → dicts; errors.rs: exception tree  │
├──────────────────────────────────────────────────────────────────────────────────────────┤
│ Core  crates/dynamoxy-core (no Python)                                                   │
│                                                                                          │
│  client.rs    validated config, retries + backoff, attempt timeouts, events, metrics,     │
│               managed batches (chunking, concurrency, unprocessed rounds), table waiters  │
│  backend/     Backend trait (port) with two adapters:                                     │
│    aws/       AWS SDK for Rust (SDK retries off); errors.rs classifies every SDK error    │
│    memory/    an in-memory DynamoDB: items, indexes, expressions, limits, transactions,   │
│               PartiQL subset, TTL, backups, fault injection                               │
│  expr/        DynamoDB expression language: parser, evaluator, update, projection,        │
│               reserved words                                                              │
│  value/ types/ AttributeValue/Number/item sizes; operation inputs and outputs             │
│  events.rs metrics.rs retry.rs config.rs error.rs                                         │
└──────────────────────────────────────────────────────────────────────────────────────────┘
```

The core can be used and tested from Rust alone. The binding contains conversions and the
asyncio bridge only: no logic.

## Pipelines

### A model write (`repository.create/put/save/update/delete`)

The instance methods (`user.save()`, `user.update(...)`, `user.add(...)`, `user.increment(...)`,
`user.delete()`, ...) call these on the repository the instance is bound to (see "Bound
instances" below); `add`/`increment`/`decrement` only build the update action.
`User.create(client, ...)` constructs the instance and calls `client.model(User).create(...)`
([ADR 0017](adr/0017-models-create-items-with-an-explicit-client.md)), and `user.create(client)`
calls it with an instance built already; `User.get(client, ...)`, `User.get_or_raise(...)`,
`User.exists(...)`, `User.batch_get(...)`, `User.query(client, ...)` and `User.scan(client)` call
the repository's methods of those names
([ADR 0018](adr/0018-models-read-items-with-an-explicit-client.md),
[ADR 0023](adr/0023-models-scan-and-instances-create-themselves.md),
[ADR 0039](adr/0039-model-classmethods-for-every-read-by-key.md)). The client builds one
plain repository per model, on first use, and returns it afterwards. Called without a client,
they take the innermost `dynamoxy.use(client)` scope (a `ContextVar` in `client.py`), else the
process-wide `dynamoxy.set_default_client(client)` (one module-level reference, the only global
mutable state dynamoxy keeps on purpose), and raise `RuntimeError` before any I/O without either
([ADR 0029](adr/0029-a-default-client-for-model-calls.md),
[ADR 0043](adr/0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md)).

1. **Python, `repository.py`**: run `before_*` hooks (model methods, then client hooks), validate the
   instance (`ModelSchema.validate`: codecs, constraints, validators), compute
   automatic fields (`created_at`, `updated_at`, `version`) and derived (templated) attributes.
   A write of a loaded instance refuses a changed key or immutable value, and keeps the
   attributes of the stored item that no field declares. Updates render derived attributes from
   the values they set (`updated_at` and the version token included), or, for arithmetic and
   functions, from the update evaluated on the item as last read (`_core._apply_update`). A field
   that the item lacks is rendered as what the item reads as (its default), on condition that the
   item lacks it still. An update by key reads the item for fields that neither the key nor an
   action gives. An upsert renders the attributes that no action touches from its defaults, on condition that there is no
   item or it has them ([ADR 0068](adr/0068-an-upsert-goes-by-the-items-values.md)).
2. **Python, `_plan_*`**: build a `_WritePlan`: one operation (put, update or delete with its
   condition: key existence for `create`, version for `save`, the caller's condition) or, for
   models with unique attributes, a transaction with guard puts and deletes
   (`constraints.py`). Unique writes of instances that were not loaded first read the stored
   item (one consistent `GetItem`) to learn the old values. A write outside a transaction whose
   plan a failed condition shows to be outdated (guards of the values an instance was loaded
   with, and no version or condition of its own; or a read that found no item, and one is
   stored now) reads the item and is planned once more (`_WritePlan.outdated`); upserts are
   not, and their error, like a transaction's, says to `refresh()` the instance.
3. **Python, `expressions.py`**: render conditions and update actions to expression strings
   with `#aN`/`:vN` placeholders. No user value ever appears in an expression string.
4. **Python, `client.call`**: middleware chain (skipped when there is none) → OpenTelemetry span
   (only when an SDK records spans) → native call.
5. **Binding**: convert parameters to core types, run the future on the Tokio runtime (in-memory
   clients poll it once on the calling thread first); the result is converted to Python on the
   event loop's thread (see the concurrency model).
6. **Core, `client.rs`**: validate, send through the backend with a per-attempt timeout; wait for a
   `max_connections` slot; retry retryable errors (throttling, 5xx, transaction and replicated
   write conflicts, concurrent-operation limits, timeouts, answers that cannot be read, a credential source that
   was slow or down; a clock skew error, and refused credentials, once, at once) with exponential backoff and full jitter (longer after throttling), while
   `total_timeout` and, except after a conflict, the client's retry budget allow; emit events; record
   metrics; return the output with `OperationStats`. After an attempt that may have been applied (a timeout, a lost
   connection, a 5xx, an answer that cannot be read; not a failure to connect, which sent nothing:
   `Error::Transport { sent: false }`), only writes that apply once even when sent twice are sent
   again, and an answer that attempt may have caused (a failed condition, old values), or no answer
   when the attempts run out, or a refusal that says nothing about that attempt (credentials, a missing
   table, a limit: `answers_nothing`, [ADR 0055](adr/0055-a-refusal-after-a-lost-answer-settles-nothing.md)), is `OutcomeUnknown` (`WriteOutcomeUnknownError`). Table operations
   settle a refusal of the next attempt, or no answer, by describing the table (`run_settled`: their
   own table exists, is gone, shows the change), and `CreateBackup` and restores are not sent
   again after an attempt that may have been applied. `close()` refuses new calls; calls in progress finish their retries, and their lookups.
7. **Backend**: AWS SDK call (errors classified in `aws/errors.rs`) or the in-memory backend. Credentials of the
   chain come from `aws/credentials.rs`, in place of the SDK's cache: a call starts their renewal well before they
   expire and does not wait for it, one detached task loads them for all calls, and there is no timer
   ([ADR 0063](adr/0063-credentials-are-renewed-ahead-by-no-call.md)). `aws/identity.rs` keeps a renewal from changing who the client is, and `aws/credential_source.rs` runs the SDK's chain
   and says what its failures mean.
8. **Python**: map failures to specific errors (`explain_failure`: `ItemAlreadyExistsError`,
   `VersionConflictError`, `UniqueConstraintError`, `ItemNotFoundError`), finalize the
   instance (assign the returned item, record it and the repository in its `ModelState`), deliver buffered events,
   record the `OperationRecord` (collectors, OpenTelemetry metrics), run `after_*` hooks (a dynamoxy error of one is an
   `AfterHookError`: the write was applied, [ADR 0054](adr/0054-an-after-hooks-error-is-not-the-writes.md)).

### What an instance holds

An instance is an item, and the application's changes on top ([ADR 0066](adr/0066-an-instance-is-an-item-and-the-changes-on-top.md)). `ModelState.last`
is the item that it was given last, `ModelState.given` the values that came with that item and are not what it says (an `after_load` hook's), and
`ModelSchema.unsaved()` compares the values with both: what differs is a change. Four parts of `repository.py` keep to that rule, and a new kind of write uses them:

- **`_Basis`** is made as a write is called: the item that the instance holds, and which attributes the write stores (`stores`; `None`: all of them).
- **`_take()`** gives an instance the item that a write left, or that a later call found, and puts back what `_kept()` says the write did not store. It
  also decides when the instance is behind its item: after answers of tasks that share it, and when a change would undo what another writer stored (`_contradicted()`). `_apply()` is the shorter way of a put, whose values the instance holds. Without a version,
  `_take_changes()` gives it only what the put changed when another answer came first. An answer whose item is not taken ends the changes that it stored (`_end_changes()`).
- **`_View`** is what a call writes on when it finds an earlier write of its instance stored: that write's item with the changes on top, in an instance of its own.
  The application's instance is not touched before the call is answered.
- **`ModelState.pending`** lists the writes whose outcome is unknown, each with its basis. `_end_pending()` ends those that an answered write knew of; an update that may
  still arrive stays as `late`, which the next put looks for.

### Bound instances

Every instance a repository decodes or writes keeps a `ModelState` (in its `__dict__`; a pydantic model in a slot, since pydantic validates
the `__dict__` of an instance as input): `stored`,
the item as last read or written (used for optimistic locking, unique guard transitions and
derived attributes), and `repository`, the repository that did it. Both are set together, by
`_decode` for reads and by `_apply`/`_assign_written` for writes ([ADR 0011](adr/0011-instances-remember-their-repository.md)).
Each schema compiles a decoder of its own (`_compile_decoder`, generated code like a
dataclass's `__init__`) that reads an item's field values in one pass, starting from a copy of
the defaults instances can share, so that a sparse item (a projection) costs little per missing
attribute; an item it cannot decode goes through `_decoded_values`, which reports every problem,
so both give the same values and errors.
Fields declared with `from_key` are read from the key attributes by the schema's `KeyParser`s
(`_keyparsing.py`, [ADR 0061](adr/0061-fields-read-from-stored-keys.md)), which only the decoders of such models call; those with
`from_key=True` are in `ModelSchema.fields` but not in `.attributes`, as items do not hold them.
Building a schema refuses key templates that can render one text for two sets of values (`_ambiguity.py`,
[ADR 0067](adr/0067-a-key-says-its-values.md)): what the values of a codec look like in a key is described there only, for the parsers too.
A projection read with `as_model=True` decodes partial instances (`decode_partial`): bound, not
loaded, with the key of their item as read in `ModelState.partial`, so that writes of the whole
item, upserts and `copy()` refuse them and updates and deletes plan by that key; a write that
returns the item, or `refresh()`, makes them complete (a transaction reads the item for it).
Transactions and batch writers write an instance through its repository when it belongs to
their client. Model classes hold no client; instances nobody read or wrote are unbound (their
methods go through `client.model()` of the current default client, which binds them), and
pickles drop the repository.

### A transaction (`client.transaction()`)

Operations are registered without I/O. `commit()` plans each one with the same `_plan_*`
functions as the repository (so hooks, validation, guards and versions behave identically),
refuses two operations on one item (a guard item included) before the transaction is sent, checks the
100-operation limit, and sends one `TransactWriteItems` with an idempotency token (reused by the
core's retries). An application's token that a canceled transaction used up is sent as one derived from it
(`_tokens.py`, [ADR 0056](adr/0056-what-a-used-token-says.md)). On cancellation, each reason is mapped back to the operation that produced it and
explained (`cancellation_reasons`, `errors`). On success, an updated instance whose version the
commit checked is refreshed by evaluating the update on the item as loaded with the core's
evaluator (`_core._apply_update`), without an extra read: the item was the one loaded. Any other
updated instance (unversioned, or never loaded, whose item another writer may have changed since)
is read as stored now; if that read fails or finds nothing, the instance forgets its stored copy.
The transaction was applied, so a failed read does not make `commit()` raise (an item read back that does not load does).

### A query (`repository.query(...)`)

1. **Python**: resolve the index, take the key values (`Order.customer_id.eq("c1")`) by field name
   (`ModelSchema.named_values`) and render them through templates (`ModelSchema.index_key`); add `begins_with` for templated sort keys with a constant prefix
   (replaced by a `where()` condition, since DynamoDB takes one sort key condition), and an
   entity filter (`_type`) or guard-item filter where needed (`repository._reader_options`); a
   model without an entity leaves out the items other models of its table claim, by their
   entity names and sort key prefixes (`ModelSchema.rest_claims`, from the registry of models).
   Such filters are kept apart from the caller's filters, which are checked against what an
   index holds. A guard-item filter is left out where DynamoDB refuses one, on the key
   attributes of what a query reads. Conditions no request can express (a sort key prefix once
   `where()` replaced it, an entity on a key attribute of what a query reads) are checked on the
   client (`query.ItemCheck`, which names the attributes it reads): projections read those
   attributes too, where the index holds them, and `count()` of a read with checks it can apply
   reads the keys and those attributes instead of sending `Select=COUNT`, and counts the items
   that pass.
2. Each page is one `Query` call (`Limit` = `page_size`, or what a `limit` still needs, four
   times more after a page that filters or checks left short, at most `page_size`);
   `LastEvaluatedKey` becomes an opaque cursor (`query.encode_cursor`: base64url JSON of typed
   values; sealed with AES-256-GCM-SIV in the core, `seal.rs`, and bound to the query when the
   client has a `cursor_secret`, ADR 0031), and a page cut at the limit gets the key of its last item. The items a page returns
   are decoded into model instances (`after_load` hooks run), or hydrated with `BatchGetItem`:
   entries of a global index that does not hold every field are never decoded into instances,
   and reads of such a local index ask for every attribute (`Select=ALL_ATTRIBUTES`).
   With `prefetch(n)`, a task (`_ReadAhead`) sends the requests of the next pages, at most `n`
   ahead of the page being read, while the reader hydrates, decodes and hands over pages in
   order; it uses an answer only when its `Limit` is the one the reader would have sent (checks
   on the client may have removed items), and makes the requests itself otherwise.
   With `on_decode_error(handler)` (ADR 0048), a page's items are decoded one by one: one that
   does not decode is reported (`query.emit_decode_error`: `item.decode_failed`, then the
   handler) and takes no place in the limit; a page the limit cuts ends after its last item
   returned, so its cursor leaves the items not decoded yet to the next page.

### A rewrite (`repository.rewrite(transform)`)

`_rewriting.py` runs one task per segment of a parallel scan: read a page, rewrite its items one
after the other, each with an `Edit` (below), then move the segment's place in the cursor, report,
and read the next ([ADR 0049](adr/0049-rewriting-stored-items.md)). An item that is gone is skipped. The first
error stops the other segments after the item they are at. `ReadBudget` spaces the scan's requests: each
reserves the most a page can cost until its answer says what it did.

### Many deletes (`repository.delete_many(targets)`)

`_deleting.py` plans each delete with `Repository._plan_delete()`, as `delete()` does, after one `BatchGetItem` for up to 100 targets that were
not loaded ([ADR 0062](adr/0062-delete-many-items-with-their-guards.md)). A few workers take *packs* from that one planner,
up to 100 operations each. The items that a canceled pack names leave it, and the rest is sent again. An item that left is
reported (a version conflict), or deleted alone by `Repository._delete()`, which plans again and settles earlier writes. A pack whose outcome
is unknown is settled by reading its items. Errors that are not about an item stop the call. Instances that were deleted keep
the delete as pending when the call raises, so that the same call again finds it.

### An edit: read, change, save (`_editing.Edit`)

`rewrite()`, for each item, and `patch()`, for a model with rules or hooks of the whole item, share one loop
([ADR 0057](adr/0057-edits-write-what-changed.md)). `Edit.run()` gives the item as stored to a function, and
calls the public `Repository.save()` of the instance it returns with the condition `Unchanged`, which holds that item. For
it `Repository._plan_put()`, alone or in a transaction, plans with `_plan_changes()`: the item is prepared as for every `save()`, and
`render()` makes an `UpdateItem` of the attributes that differ from that item, on condition that the stored item is
`unchanged()`, which compares the write id, what is written, the fields and the other attributes (100 at most). Nothing is sent when
nothing differs; changes that do not fit into an expression become a put on the same condition. A failed condition reads the
item again (consistently) and starts over; one that finds the item as it was read is the caller's condition, and is raised.
`Unchanged.written` tells an error that came after the write from the write's own.

### A partial update (`repository.patch(target, values)`, `dynamoxy.changes(instance)`)

`_patching.py` turns a dict, or the difference between an instance and its item as a read gives it, into
update actions; `Repository.update()` plans and writes them ([ADR 0050](adr/0050-partial-updates-from-data-and-from-an-instance.md)).
Their values are validated there: `_plan_update` does not validate a `CheckedSet` again. For a model with
`before_save` hooks or rules of the whole item (`ModelSchema.validates_whole`), `Repository._patch_whole()` assigns the
values to an instance of its own in an `Edit`, whose item must read back (`read_back()`) before it is written, and
`changes()` makes its actions from the item as a `save()` would store it (`_as_saved()`). A cut patch of an instance stays pending on it as
an update does, with the values it was called with (`_WritePlan.patch`). A plan without
actions (an empty patch) is an `UpdateItem` with a condition and no update expression, which changes nothing.
What an instance holds shares no list, map or set with `ModelState.stored` (`schema._shares`), so that changes
in place show.

### Events

The core records events in a bounded buffer (`events.rs`) only for kinds the Python layer
enabled (`set_event_filter`: what the `LoggingConfig` and hooks want). Python drains the buffer
synchronously after every call and in the event pump task (which waits for a signal, then
drains), and routes events to loggers and hooks (`events.py`). Rust threads run no Python code.

## Invariants

These are relied upon across layers; tests cover each of them.

1. **Fail fast before I/O.** Model validation, key rendering, expression building, limits
   (100 transaction operations, 25/100 batch requests, 100 `IN` values) and option combinations
   are checked locally, with messages that say what to change (PartiQL's statements and their number by DynamoDB).
2. **No hidden I/O on import or construction.** Importing does nothing; a `Client` connects on
   first use or in `async with`. `pydantic` is imported only when used, and `opentelemetry` by the first `Client`.
3. **Everything is bounded.** The event buffer (`event_buffer`), batch concurrency
   (`batch_concurrency`), unprocessed-item rounds (`batch_max_rounds`), retries
   (`RetryPolicy`: attempts, `total_timeout`, the retry `budget`) and requests in flight and
   HTTP connections (`max_connections`) have limits. Overflow and exhaustion are reported (`events.dropped`,
   `batch.incomplete`, `request.gave_up`, `UnprocessedItemsError`), never silent.
4. **Nothing is silently dropped.** Every batch item ends written or reported in
   `UnprocessedItemsError.unprocessed`, also when a chunk's request fails (a batch never fails
   as a whole while some of its chunks were written); every failed request raises with its attempts and duration;
   every transaction cancellation explains each operation. Retries never apply a write twice
   that would then have another effect (they store the same values again, also over another writer's write made in
   between), and never report a failure that an earlier attempt of the same call may have caused.
5. **Values never appear in expressions.** All user values travel as expression attribute
   values and all names as placeholders, so reserved words and injection are non-issues.
6. **Unique guards stay consistent.** Every write that sets, changes or removes a unique value,
   and every delete of an item that has one, updates the item and its guard items in one transaction. Batch writes of
   such models are refused.
7. **Optimistic locking is checked on every write of a loaded versioned instance** (`save`,
   `update`, `delete`, in repositories and transactions alike). One loaded from an item that has
   no version yet requires that it still has none (`Repository._no_version_yet()`).
8. **Both backends behave the same.** The in-memory backend models DynamoDB's semantics, limits,
   error codes and capacity; integration tests run every scenario on both it and MiniStack
   (Python) and the Rust parity scenarios run on both (`tests/emulator.rs`).
9. **Events are cheap when unused.** A disabled kind costs one atomic load in Rust; Python
   builds one of its own only when logging or a hook wants it (`EventDispatcher.wants`).
10. **Fork safety.** One Tokio runtime per process; a forked child gets a fresh runtime, and
    clients used before the fork refuse to work in the child.
11. **Clean interpreter exit.** An `atexit` hook stops the runtime before finalization; later
    awaitables raise `ShutdownError` (`tests/unit/test_lifecycle.py`).
12. **Instances know where they are stored.** Every read and write through a repository
    records the stored item and the repository on the instance; instance methods, transactions
    and batch writers write through that repository. Model classes never hold a client; a
    default client only fills in a missing argument, never replaces a bound repository.
13. **Stored formats are API.** Codecs (`codecs.py`), guard item keys (`constraints.py`), the
    entity type attribute (`_type`), write ids (`_wid`) and cursors are formats: changing one is a breaking change
    that needs an ADR, a migration path and a changelog entry.
14. **Secrets and payloads are never logged.** Events carry operation names, table names,
    counts, codes and durations; `Credentials` hide secrets in `repr`; spans record expressions
    only on request (the names of a projection always) and never values. Error messages name models, fields and types, never keys
    or values: errors carry those as attributes (`.key`, `.value`, `.item`, `FieldError.value`).
15. **Cancellation is safe at every await.** A cancelled call raises its cancellation (never
    swallows it: `asyncio.timeout()` and `TaskGroup` depend on it) and leaves no task, slot,
    lock or scope behind. Beyond what `before_*` hooks assign (a refused `save()` or `put()` puts it back), instances change only once their write is known to be applied, and
    every instance of an applied write is final, or has forgotten its stored copy, before the first await after it (`after_*`
    hooks, read-backs: `_WritePlan.apply` before `.after`). What is not sent yet can be sent
    again (`commit()`, batch writers requeue). `tests/integration/test_cancellation.py` cancels
    the operations at their await points.

## Concurrency model

- **One Tokio multi-thread runtime per process** (`runtime.rs`), created lazily, reset after
  `fork()`, shut down at exit. Every awaitable from `_core` runs there and resolves on the asyncio
  loop that awaited it ([ADR 0010](adr/0010-asyncio-bridge.md)).
- **The asyncio bridge** (`runtime.rs`): runtime threads never take the GIL (but for loops without `add_reader`, below). A finished call's
  outcome (a `Deferred` that builds the Python result) is queued on the `Port` of its event loop;
  the first one after a drain writes a byte to a socket pair the loop watches (`add_reader`),
  and the loop's thread builds the queued results and resolves the futures, about a
  millisecond at a time (large pages convert in steps; a drain that runs out of time schedules
  itself again with `call_soon`), so other tasks run in between. When a loop registers its
  port, the ports of loops closed since release their pending calls and close their socket
  pairs, also when something keeps such a loop alive. Loops without
  `add_reader` are woken with `call_soon_threadsafe` from a blocking thread. In-memory clients
  poll each call once on the calling thread (without the GIL); a call that finishes there needs
  no other thread, and its awaitable (`Ready`) still yields to the loop once, like real I/O.
  Cancelling an awaitable aborts its task.
- **The core client is `Send + Sync`**: the backend is shared behind `Arc`, metrics are atomics,
  the event buffer is a `parking_lot::Mutex<VecDeque>` held only for push/drain (never across
  `.await`), with a `tokio::sync::Notify` for waiters.
- **Managed batches** run up to `batch_concurrency` requests at once (`JoinSet`), and send
  unprocessed items again for up to `batch_max_rounds` rounds with backoff. A read that read some of
  its keys and left others counts as no round: DynamoDB leaves keys for its size limits too
  ([ADR 0058](adr/0058-a-batch-read-that-read-something-was-not-throttled.md)). A request that fails with a retryable error after
  its attempts leaves its chunk unprocessed for the next round; one that fails with an error that
  is not retried, or with a clock skew error its own retry did not fix, stops the batch: no other chunk is sent, the chunks in flight are awaited (never
  aborted, so their outcome is known), and the result reports what is left with the error
  (`BatchWriteResult::error`). A batch of one chunk,
  and every batch of the in-memory backend (which applies one request at a time anyway), sends its
  chunks from the calling task.
- **The in-memory backend** keeps tables behind a lock; each operation (including a whole
  transaction) is applied atomically: it reads ranges of keys (a partition, a scan segment,
  the rest of a PartiQL page) and keeps table and index sizes as items change, so describing a table, a
  page of a PartiQL `SELECT` and item collection metrics cost the same whatever the table's size.
- **Python**: dynamoxy starts no threads, but one `Client` may be used from several event loops,
  also loops of several threads (a thread pool of a synchronous framework, each with its own
  `asyncio.run()`). Each loop has its own connect lock (`LoopLocal`), and a `threading.Lock`
  (`_connect_guard`) decides between loops that connect at once: the first core client stays,
  the others are closed unused, and `close()` sets `closed` under the same lock, so no connect
  installs a core client on a closed client. Async hooks run as tasks of the loop whose call
  delivered their event; `close()` drains those of its own loop, and `wait_for_hooks()` waits
  for them where a loop is about to end (a Lambda invocation).
  The process-wide registries (models by table, entity claims) and the caches of event routes
  and lifecycle hooks are read without a lock from any thread: writers take a lock, and a cache
  stores what it computed only when no hook was added or model declared meanwhile. Threads that use
  a model first at once each build its schema, without a lock, and all go on with the one that is
  stored first.

## Extension points

| Extension | How | Where |
| --- | --- | --- |
| Field storage | `codec=` / `UseCodec(...)`, any object with the `Codec` interface | `codecs.py` |
| Validation | field constraints, `validators=`, `@dynamoxy.validator`, pydantic | `attributes.py`, `models.py` |
| Lifecycle hooks | model methods (`@before_save`, `@after_update`, ...) or `client.hook(point, Model)` | `models.py`, `middleware.py` |
| Middleware | `client.use(async def mw(request, call_next))` | `middleware.py`, `client.py` |
| Event hooks | `client.on("kind.*", hook)` | `events.py` |
| Logging | `LoggingConfig`, `dynamoxy.*` loggers, `record.dynamoxy` | `events.py` |
| Tracing and metrics | `Telemetry(tracer_provider=..., meter_provider=...)` | `telemetry.py` |
| Domain repositories | subclass `Repository[Model]` | `repository.py` |
| Test doubles | `MemoryStore`, `testing.inject_fault`, `snapshot`, `restore`, `load`, `load_items`, `items`, `purge_expired`, `capture_events` | `testing.py` |
| pytest fixtures | `dynamoxy_client`, `dynamoxy_store`, `dynamoxy_models`, `dynamoxy_seed` | `pytest_plugin.py` (opt-in; the only module that imports pytest) |

## Where things live

| Concern | Rust | Python |
| --- | --- | --- |
| Errors | `error.rs`, `backend/aws/errors.rs` | `errors.py` (re-exports `_core` errors, adds model errors) |
| Configuration | `config.rs` (serde, `deny_unknown_fields`) | `Client`, `RetryPolicy`, `Telemetry`, `LoggingConfig` with `to_core()` |
| Events | `events.rs` (`event_kinds!`) | `events.py` (`EventKind`, same order, plus Python kinds) |
| Metrics | `metrics.rs` | `results.MetricsSnapshot`, `telemetry.py` |
| Expressions | `expr/` (parse, validate, evaluate) | `expressions.py` (build) |
| Values | `value/` | `convert.rs` (binding), `codecs.py` |
| Tests | `#[cfg(test)]` modules, `tests/emulator.rs` | `tests/unit`, `tests/integration` (both backends), `tests/e2e` |
