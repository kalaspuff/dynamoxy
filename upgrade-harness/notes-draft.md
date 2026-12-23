### Upgrading to 0.9.0

Items that 0.8.1 stored read, and are written back, byte for byte as before: every codec, key template,
guard item, version and timestamp format was compared, in both directions. No migration is needed, and
0.8.1 and 0.9.0 can work on one table while you deploy, or roll back, except as said under
[During the deploy](#during-the-deploy). Follow the notes from top to bottom; the first list is what no
error, warning or type checker will tell you.

#### What changes without an error

- **A model of a `SortKeyPrefix` no longer reads items under another model's longer prefix.** With
  `"plan#"` and `"plan#step#"` in one table, `Plan` queries, scans, counts and reads by key returned the
  steps too, and now leave them out. An item that was stored as a `Plan` under such a key reads as a step only,
  and writing one raises `ValidationError`.
- **A transaction made again with its `token=` succeeds when the first one was applied, also when the two
  differ** (another amount, a new `updated_at()`, even another order next to the same counter), as long as an
  item both write still holds the write id of the first. The second is then not written. It raised `IdempotentParameterMismatchError`. Where a client could reuse a key for another
  request, store the request in the same transaction and compare it
  ([retrying a request](docs/guides/errors-and-retries.md#retrying-a-request)).
- **A batch writer whose `async with` block raised sends nothing more by itself.** Writes queued on it
  afterwards stay queued, also past `flush_size`, until `flush()` or the next `async with` block.
- **Failing calls take longer**: up to 7 s of backoff after throttling with four attempts (was 0.35 s) and
  up to 71 s between a managed batch's rounds. Calls also stop retrying early once the client's retry
  budget is spent. Set `RetryPolicy(total_timeout=...)` where a caller waits, and `budget=None` in batch
  jobs that must retry every call
  ([ADR 0033](docs/adr/0033-a-retry-budget-and-longer-backoff-for-throttling.md)).
- **A client has at most `max_connections=128` requests in flight.** Further calls wait for a slot, for at
  most the attempt's `timeout`; raise it (or pass `None`) for more concurrency per client
  ([ADR 0035](docs/adr/0035-bounded-connections.md), [0040](docs/adr/0040-how-long-a-call-takes-with-the-defaults.md)).
  `scan().segments(n)` reads 16 segments at once, not all `n` (`concurrency=`).
- **A write repeated on the same instance after a timeout or cancellation finds its first attempt**: a
  second `create()` returns where it raised `ItemAlreadyExistsError`, and a `save()` or `update()` where it raised
  `VersionConflictError`. Transactions settle an unknown outcome the same way
  ([ADR 0046](docs/adr/0046-retried-writes-by-key-transactions-and-other-kinds.md)).
- **Transactions and batch writes store the write id `_wid` too**, about 20 bytes an item, which
  streams, exports and `client.table(...)` reads show. Single writes already did.
- **`ttl()` fields and epoch datetimes hold whole seconds (or milliseconds) once set or written**, as they
  are stored and read. The instance you wrote kept the fraction until it was read again.
- **After a transaction's `update()` of an instance without a version, dynamoxy reads the item** (one more
  consistent `GetItem`), so the instance shows other writers' changes.
- **Hooks of the core's events (`request.*`, `batch.*`) no longer see the `dynamoxy.use()` client of a
  request.** Model calls in them use the default client, or raise `RuntimeError`, which is reported as
  `hook.failed`: give them a client.

#### Before the deploy

**1. Check the values you have stored.** Text values of fields that a template reads must not contain the
template's separators (`#` in `"ORDER#{order_id}"`), in key templates and in any `field(template=...)`
([ADR 0037](docs/adr/0037-key-template-values-hold-no-separator.md)). Stored items with such values still
come out of queries and scans, and `update()` and `delete()` of those instances work, but `save()` and
`put()` raise `ValidationError`, and so does every read or write that names the item by the value
(`Order.get(client, Order.order_id.eq("2019#17"))`, or a query of a partition `"a#b"`). This lists them, with 0.9.0
installed, reading only:

```python
async def refused_values(client: dynamoxy.Client, *models: type[Any]) -> None:
    for model in models:
        async for item in client.model(model).scan():
            try:
                dynamoxy.schema_of(model).validate(item)
            except dynamoxy.ValidationError as error:
                print(model.__name__, item.primary_key(), [problem.path for problem in error.errors])
```

For each field it names, allow the values with
`KeyTemplate("ORDER#{order_id}", allow_separators=["order_id"])` as the `template=`, or
write the items anew under other values. 0.8.1 does not know `allow_separators`: the change ships with 0.9.0. Email addresses may contain `#`: check fields that hold them even
if no stored value does yet. Also look for

- items of a `SortKeyPrefix` model under another model's longer prefix (above). Only you can tell a plan stored as
  `plan#step#1` from a step, by its attributes; read them as dicts
  (`client.table("plans").scan().filter(F("sk").begins_with("plan#step#"))`), and store them under
  another key with `client.table("plans").put(...)` and `.delete(...)`;
- partition keys that start with `_unique#`, the guard items' key space, which every model write
  refuses ([ADR 0032](docs/adr/0032-writes-refuse-keys-of-guard-items.md)).

**2. Change what you catch.** Type checkers do not see these, and a handler nobody tests answers 500
where it answered 400. `ValidationError` is not a `ValueError`.

- **`ValueError` became `ValidationError`** for invalid input: key values a field refuses, a `None` key
  value, keys outside a `SortKeyPrefix` or claimed by another model, template values stored as no
  attribute, invalid cursors (`InvalidCursorError`), two sort key conditions, and query mistakes that DynamoDB would
  refuse (`consistent=True` on a global index, a query filter or a global index projection of an
  attribute the index does not hold). Catch `dynamoxy.ValidationError` where you caught `ValueError`, which stays
  for mistakes in the call: a missing key argument, an unknown index, or a `limit()` or `page_size()` below 1.
  Check a page size from a request yourself
  ([ADR 0030](docs/adr/0030-refused-key-values-raise-validation-error.md),
  [0034](docs/adr/0034-query-mistakes-raise-dynamodbs-error-before-the-request.md),
  [0041](docs/adr/0041-the-last-refused-keys-raise-validation-error.md)). Values that DynamoDB cannot store
  raise it too, in transactions, batches and cursors, where they raised `TypeError` or `ValueError`.
@@DECODE@@
- **Cursors of another query raise `InvalidCursorError` before the request**: of another partition or
  sort key range, and of another segment, number of segments or a whole scan given to
  `scan().segment(i, n)` ([ADR 0043](docs/adr/0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md)).
- **Model calls without a client raise `RuntimeError`**, where the classmethods raised `TypeError`.
- **New classes**: `ClockSkewError` for a refused signature of a host whose clock is off (was
  `AccessDeniedError`; `.retryable` is `False` once dynamoxy's own retry was refused too), and
  `ReplicatedWriteConflictError` (was `ServiceError`)
  ([ADR 0038](docs/adr/0038-classify-clock-skew-limits-and-replicated-write-conflicts.md)).

**3. Change your models.**

- **Naive datetimes in nested pydantic models** (`default_factory=datetime.now`) are refused, as a model's
  own fields refuse them: use `datetime.now(UTC)`. They were stored as times in the time zone of the
  process; what is stored reads as before.
- **`get_or_raise`, `exists` and `batch_get` are model API names**: a field of that name raises `TypeError`
  at class creation; rename it and keep the stored name with `attribute_name=`
  ([ADR 0039](docs/adr/0039-model-classmethods-for-every-read-by-key.md)).

**4. Change your tests.**

- `testing.inject_fault(client, error="conflict")` cancels a transaction: the commit raises
  `TransactionCanceledError`, not `TransactionConflictError`.
- `testing.inject_fault()` checks its arguments and returns a `testing.Fault` instead of `None`: a misspelt
  operation or error, `times` below 1, or a table name without the client's `table_prefix` raise `ValueError` (#190).
- With a `retry=` of your own, tests that inject throttling set `throttle_base_delay=0` and
  `throttle_max_delay=0`; `testing.memory_client()` already waits only briefly.
- The in-memory backend follows DynamoDB's table rules (one TTL change an hour, no `DeleteTable` while an
  index is being created, point-in-time restores within the window): tests that toggle TTL twice or
  restore to "now" need to change.

**5. Give reads by key values of fields.** This is most of the edits, and the least urgent: the old forms
work until 0.10, with a `DeprecationWarning`, and type checkers refuse them now. If your tests turn
warnings into errors, run them with `-W ignore::DeprecationWarning` until the steps above pass
([ADR 0047](docs/adr/0047-typed-key-values.md)).

| 0.8.1 | 0.9.0 |
| --- | --- |
| `User.get(client, "u1")`, also `get_or_raise()`, `exists()` | `User.get(client, User.user_id.eq("u1"))` |
| `Order.query(client, customer_id="c1")`, also `count()` and collections | `Order.query(client, Order.customer_id.eq("c1"))` |
| `Order.query(client, index=Order.by_status, status=PAID)` | `Order.query(client, Order.status.eq(PAID), index=Order.by_status)` |
| `users.batch_get(["u1", "u2"])` | `users.batch_get([User.user_id.eq(i) for i in ("u1", "u2")])` |
| `User.key("u1")`, `dynamoxy.Get(User, "u1")` | `User.key(User.user_id.eq("u1"))`, `dynamoxy.Get(User, User.user_id.eq("u1"))` |
| pydantic: `accounts.get("a1")` | `accounts.get(dynamoxy.attr(Account.account_id).eq("a1"))` |

Keys given as a `dict` (`users.get({"user_id": "u1"})`) stay as they are, and so do keys of writes.

**6. Run your type checkers.** Annotations are stricter, and nothing here changes at runtime
([ADR 0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).

- Conditions are typed `Condition`, not `Condition | bool`: compare enum fields with their members
  (`Order.status == OrderStatus.PAID`), and annotate forwarded parameters `Condition | None`.
- Conditions and update actions belong to their model: another model's are refused.
- A `default=` or `default_factory=` must fit the field's type, and a factory of the other fields' values
  gets them as `object`: narrow them with `cast()`.

#### During the deploy

Processes of both versions may read and write the same items, in any order: versioned saves and
updates, unique values, transactions, counters and batch writes lose nothing, and each version reads what the other wrote.
Query cursors, and cursors of whole scans, work in both. These do not:

- **Tokens.** A model transaction repeated by the other version with the same `token=` is never applied
  twice within DynamoDB's 10 minutes, but raises `IdempotentParameterMismatchError`, whichever version came first.
  A queue that then keeps retrying applies it again once the 10 minutes are over. Let consumers take the error as
  "done already" and read the item, or drain the queue and wait 10 minutes before you
  switch its consumers, all at once.
- **Cursors of scan segments** (`scan().segment(i, n)`): 0.9.0 continues those of 0.8.1, but 0.8.1 raises
  `ValueError` for those of 0.9.0. Upgrade all workers of an export at once; to roll back, start it over.
- **Pickled instances** (a cache, a task queue): 0.9.0 loads those of 0.8.1, but 0.8.1 raises `TypeError` for
  those of 0.9.0. Use another cache key, or store `to_item()`.
- **Do not set `cursor_secret` yet**: 0.8.1 cannot read sealed cursors, and clients' plain ones stop working.
- **Do not run `rewrite()` yet**: transactions and batch writes of 0.8.1 leave the write id as it was, so
  a rewrite can miss an attribute they add that no field of the model declares, and a `save()` by 0.8.1 of
  an item without a version writes back what it read before.

#### After the deploy

Once no 0.8.1 process is left:

1. **Run `repair_unique()` for each model with unique fields.** An `update()` by 0.8.1 of a field that a
   unique *template* reads (`email_key = field(template="{tenant}#{email}", unique=True)`) left the old value reserved and the new
   one free. 0.9.0 writes such items without an error, but leaves the old guards:
   `verify_unique()` shows what is wrong, and `repair_unique()` fixes it
   ([constraints](docs/guides/constraints-and-concurrency.md)).
2. List the refused values again (step 1): 0.8.1 may have stored more of them meanwhile.
3. Turn on `cursor_secret`, if you want sealed cursors: clients that hold a plain cursor get
   `InvalidCursorError` and start from the first page
   ([sealed cursors](docs/guides/reading-data.md#sealed-cursors)).
4. Run backfills with `rewrite()`.
5. Watch `request.gave_up` and `request.queued` events, and the share of 400s.

