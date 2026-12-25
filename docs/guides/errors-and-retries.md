# Errors and retries

## What to catch

Most code needs only a few errors; the [errors reference](../reference/errors.md) lists them
all.

<!-- example: setup
import contextlib
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str] = field(min_length=1)


@dataclass
class Response:  # what a web framework would return
    status: int
    body: Any


def conflict(message: str) -> Response:
    return Response(409, message)


def bad_request(errors: dict[str, str]) -> Response:
    return Response(400, errors)


def created(user: User) -> Response:
    return Response(201, user.to_dict())


client = dynamoxy.testing.memory_client(tables=(User,))
users = client.model(User)
-->

```python
async def register(user_id: str, email: str, name: str) -> Response:
    try:
        user = await users.create(User(user_id=user_id, email=email, name=name))
    except dynamoxy.UniqueConstraintError:
        return conflict("email already registered")
    except dynamoxy.ItemAlreadyExistsError:
        return conflict("user exists")
    except dynamoxy.ValidationError as error:
        return bad_request({field_error.path: field_error.message for field_error in error.errors})
    except dynamoxy.WriteOutcomeUnknownError:  # the user may exist now, or not
        return Response(504, "unknown whether you are registered: look before you try again")
    except dynamoxy.DynamoxyError as error:
        if not error.retryable:
            raise
        return Response(503, "try again later")
    return created(user)
```

| You see | It means | Usually |
| --- | --- | --- |
| `ValidationError` | invalid input (before I/O) or a request DynamoDB rejected | 400 |
| `ItemTooLargeError` (a `ValidationError`) | an item over DynamoDB's 400 KB limit | 413, or store the value elsewhere |
| `ItemDecodeError` | a stored item does not fit its model: the data in the table is wrong, not the request (no `ValidationError`) | 500, and an alert: let it reach your error monitoring |
| `ItemNotFoundError` | `get_or_raise`/`one`/`update` found nothing | 404 |
| `ItemAlreadyExistsError`, `UniqueConstraintError` | conflicts with stored data | 409 |
| `VersionConflictError` | concurrent modification | reload and retry, or 409 |
| `ConditionalCheckFailedError` | your business condition failed | depends |
| `TransactionCanceledError` | see `.cancellation_reasons` / `.errors` | depends |
| `ThrottlingError`, `TransportError`, `InternalServerError`, `ReplicatedWriteConflictError` | still failing after retries | 503, retry later |
| `WriteOutcomeUnknownError` | a write may have been applied, and nothing says whether (not `.retryable`, and no `TransportError`) | 504, saying so: [repeat it with the same token, or read](#writes-with-unknown-outcome) |
| `AfterHookError` | the write was applied, and then an `after_*` hook of it failed with the dynamoxy error in `.error` (not `.retryable`) | 500, and an alert: the write is done, [the hook's work](modeling.md#lifecycle-hooks) is not |
| `CredentialsError` | no credentials, or DynamoDB refused them and no others came: nothing was applied. `.retryable` when their source was slow or down, not when none is configured or the source refused | 503, retry later; else 500, and an alert: [fix the configuration](deployment.md#credentials-in-production) |
| `ClockSkewError` | the host's clock is more than 5 minutes off, still after a retry (not `.retryable`) | 500, and an alert: fix the clock (NTP) |

All dynamoxy errors are classes of `dynamoxy.errors` (also exported by `dynamoxy`), the module
tracebacks name, and derive from `DynamoxyError`. They say whether retrying may help
(`.retryable`). Service errors keep DynamoDB's `.code`, `.message` and `.request_id` (quote it in
support cases). Errors pickle with their attributes, so they reach the caller of a worker process
or task queue as themselves. Unpickling does not call the error's constructor, so your own
subclasses of dynamoxy's errors may take more arguments than the message: their attributes come
back from the pickle. A value that does not pickle, or does not unpickle, is left out (`None` in
the unpickled error), at the finest level that works: a `FieldError.value` such as a function, the
`.model` of a model class defined inside a function, or one value in a `.key` or `.item` dict
(the rest of the dict stays). The check uses the standard `pickle` module, also when the error is
sent by cloudpickle (Ray, Dask, PySpark), which could send such values: an error never fails to
pickle because of an attribute, whichever pickler sends it. Copies (`copy.copy`,
`copy.deepcopy`) keep every attribute.

Messages are safe to log: they name models, fields and types, never keys or values, which may be
personal data. Keys of maps are data too: a message names a map's member by its position,
`scores: .<key 1>: expected int, got str` (pydantic's own checks say `scores.<key>`), and
`FieldError.value` holds the map. The errors carry those as attributes, and the messages say where: `User does not
exist (see .key)`, `User.email: the value is already used by another item (see .value)`. Log
`error.key` yourself only when your keys are not personal data. `FieldError.value` holds the value
that failed validation or decoding (`str()` and `repr()` leave it out).

## Mistakes that say what to change

Common mistakes fail with a message that names the field, the table or the endpoint and says what
to write instead, before any request where dynamoxy can tell:

| Mistake | What it raises |
| --- | --- |
| `where()` on an attribute that is not the sort key, `is_in()`, `!=`, `\|`, `~`, a function other than `begins_with()`, a comparison with another attribute or several conditions in it, `begins_with()` on a number | `ValidationError`, before the request: `Entry.query().where(): amount is not the sort key of the table (seq), and DynamoDB's key conditions take the sort key only: filter on amount with .filter()` |
| `filter()` of a query on a key attribute of what it reads | `ValidationError`, before the request: `... seq is the sort key of the table: put its condition in .where()` |
| `between()` with its lower bound above its upper bound (in `where()` or `filter()`) | `ValidationError`, before the request, without the bounds |
| `users.query(User.email.eq(...))` without `index=` | `ValueError`: `User: the key needs User.user_id.eq(...); User.email.eq(...) gives the partition key of index 'by_email': query it with index=User.by_email` |
| a table that does not exist (no `ensure_tables()`, another `table_prefix`, region or endpoint) | `ResourceNotFoundError` naming the table: `GetItem failed: table 'prod-users' (User, table 'users' with table_prefix 'prod-') does not exist in region eu-west-1: create it (await client.ensure_tables(User)), or check the client's region, endpoint_url and table_prefix (...)`; `.table` is `"prod-users"` |
| a wrong `endpoint_url` or a server that is not running | `TransportError`, after the retries: `GetItem failed: cannot connect to http://localhost:8000: Connection refused (os error 111)` |

The query mistakes raise the `ValidationError` DynamoDB would answer them with (it raised it before
too, with a message that named the wrong attribute or none), so code that catches
`ValidationError` around queries keeps working; `.errors` holds a `FieldError` for the field.

## Automatic retries

The core retries retryable failures with exponential backoff and full jitter:

- throttling (`ProvisionedThroughputExceededException`, `ThrottlingException`,
  `RequestLimitExceeded`),
- server errors (HTTP 5xx, `InternalServerError`, `ServiceUnavailable`),
- `TransactionConflictException` and transactions canceled only by conflicts or throttling,
- `ReplicatedWriteConflictException`: a write to a global table with multi-Region strong
  consistency met a write of the same item in another Region (nothing was applied),
- `LimitExceededException` when too many control-plane operations run at once (`Only 10 tables
  can be created, updated, or deleted simultaneously`, the account's 500 concurrent operations),
  with the backoff and budget cost of throttling,
- clock skew: a signature DynamoDB refused because the host's clock is more than five minutes off
  (`InvalidSignatureException: Signature expired: ...`, or a signature error whose response's
  `Date` is more than five minutes from the local clock). The AWS SDK corrects its clock from that response,
  so the attempt is retried once, at once; a second refusal raises `ClockSkewError`, which says
  to synchronize the clock (NTP), rather than `AccessDeniedError` (a managed batch then ends
  with its items unprocessed, rather than sending them again in new rounds),
- credentials that DynamoDB refused (`ExpiredTokenException`, `UnrecognizedClientException`), unless they were given as
  `Client(credentials=)`: they are loaded again and the attempt is retried once, at once; a second
  refusal raises `AccessDeniedError`,
- credentials that could not be loaded because their source was slow or down (a timeout, a refused
  connection, a 5xx; unless `RetryPolicy(retry_timeouts=False)`). This only happens without valid ones in hand: they are [renewed well
  ahead](deployment.md#credentials-in-production),
- timeouts, connection failures and answers that cannot be read (unless
  `RetryPolicy(retry_timeouts=False)`). A `200 OK` that is empty, cut short, damaged or not
  DynamoDB's (the page of a proxy or load balancer in between), or any answer that does not match
  the CRC32 DynamoDB sends with it, is such a lost answer, a `TransportError`, never a success.

Conditional failures, validation errors and missing permissions are never retried, nor are missing credentials or the
`LimitExceededException`s that waiting a few seconds does not fix: a table creates or deletes one
online index at a time, which takes minutes (`ensure_tables()` waits for each index before the
next), and quotas (tables per account, tags, throughput decreases a day) need a change. Each retry emits
`request.retry` (and `request.throttled`); a call that gives up emits `request.gave_up`, whose
`reason` says why: `max_attempts`, `retry_budget` (see below), `total_timeout`, `deadline` or
`max_connections` (no slot was free for the retry within `timeout`; see [Timeouts](#timeouts)).

<!-- example: setup
assert (await register("u1", "ada@example.com", "Ada")).status == 201
assert (await register("u2", "ada@example.com", "Bo")).status == 409
assert (await register("u3", "cy@example.com", "")).status == 400
-->

```python
dynamoxy.Client(retry=dynamoxy.RetryPolicy(max_attempts=8, base_delay=0.1, max_delay=10, budget=None))  # batch jobs
dynamoxy.Client(retry=dynamoxy.RetryPolicy.none(), timeout=0.5)                          # tight latency budgets
```

`max_attempts` counts the attempts of a request. A managed batch sends what a request left, or what
failed with a retryable error, again in up to `Client(batch_max_rounds=8)` rounds: a batch without any
retry needs `batch_max_rounds=1` too. A read that got some of its keys and left others goes on without
counting as a round ([Batches](#batches)).

The delay before retry *r* (the first retry is 1) is random between 0 and
`min(max_delay, base_delay * 2^(r-1))`. After throttling (a transaction canceled because one
of its operations was throttled too), and between the rounds of a managed batch's unprocessed
items, `throttle_base_delay` and `throttle_max_delay` take their place (1 s
and 20 s by default, as in the AWS SDKs): a partition or table at its limit needs time, not
another request at once. A throttled call with the default four attempts waits up to 7 s in
all; bound it with `total_timeout` where latency matters.

A client also has a retry budget, shared by all its calls ([ADR
0033](../adr/0033-a-retry-budget-and-longer-backoff-for-throttling.md)): `RetryPolicy(budget=500)`
tokens, of which a retry after throttling takes 5, one after a conflict or for want of valid credentials none, and any other retry
14. A call that succeeds gives one back (or, after retries, the tokens of its last retry that took
any), and a call (or managed batch) that ends
before it sends a retry it took tokens for, because it was cancelled in the backoff (an
`asyncio.timeout()`) or got no `max_connections` slot, gives that retry's tokens back. When too few are left, calls stop retrying
and raise their error at once (`request.gave_up` with `reason="retry_budget"`), so an outage or
a throttled table does not get every call sent `max_attempts` times. `budget=None` disables it,
for a batch job that should retry every call however the others fare.

```python
dynamoxy.Client(retry=dynamoxy.RetryPolicy(budget=None, throttle_max_delay=60))  # a nightly import
```

### A hot item

Transactions that write one item at the same time conflict: DynamoDB runs one and refuses the
others (`TransactionConflict`), and refuses a single write of an item that a transaction is writing.
dynamoxy retries them up to `max_attempts` times. These retries take nothing from the retry budget
([ADR 0051](../adr/0051-conflicts-take-nothing-from-the-retry-budget.md)), so a popular item does
not stop the retries of calls on other items; a transaction canceled by throttling too takes a
throttling retry's tokens. The rest is up to the application, because an item takes one transaction
at a time, about 100 a second when each takes 10 ms:

- **Answer what still fails.** `TransactionCanceledError` with `.retryable` true, or
  `TransactionConflictError`, means that nothing was applied and that the same request may succeed
  later: a 503 with `Retry-After`, not a 409.
- **Give a burst more attempts.** The default four wait 0.35 s in all, too short for hundreds of
  requests that arrive together. Of 300 simulated transactions on three items, 32% succeeded with
  four attempts and 99% with eight, the slowest after 7 s. Bound that with `total_timeout`, and use
  a client of its own for these calls if the others should give up sooner.
- **Write the item without a transaction where one write is enough.** Single updates of an item do not
  conflict with each other: DynamoDB runs them one after another. A conditional update takes a place
  without a transaction, and without reading the item first (below).
- **Spread or queue what stays above the limit.** More attempts only add load then. Split a counter
  over several items and add them up when reading, give each seat an item of its own, or put the
  writes in a queue with one consumer per item.

<!-- example: setup
class Slot(dynamoxy.Model, table="slots"):
    slot_id: Attr[str] = partition_key()
    free: Attr[int]


slots = dynamoxy.testing.memory_client(tables=(Slot,)).model(Slot)
await slots.create(Slot(slot_id="mon-18", free=1))
-->

```python
dynamoxy.Client(retry=dynamoxy.RetryPolicy(max_attempts=8, total_timeout=5))  # bursts on popular items

try:
    await slots.update(Slot.slot_id.eq("mon-18"), Slot.free.add(-1), condition=Slot.free > 0)
except dynamoxy.ConditionalCheckFailedError:
    ...  # no place left
```

<!-- example: setup
assert (await slots.get_or_raise(Slot.slot_id.eq("mon-18"))).free == 0
-->

### Why DynamoDB throttled

DynamoDB says why it throttled a request: `ThrottlingError.reasons` holds a
`dynamoxy.ThrottlingReason` for each limit it hit, with `.reason` (`<Table|Index><Read|Write><Limit>`)
and `.resource` (the ARN of the table or index). The limit tells what to change:

| Limit in `.reason` | What hit it | Usually |
| --- | --- | --- |
| `KeyRangeThroughputExceeded` | one partition: a hot partition key | spread the writes over more key values (write sharding), cache hot reads |
| `ProvisionedThroughputExceeded` | the table's or index's provisioned capacity | raise it, or use auto scaling or on-demand mode |
| `AccountLimitExceeded` | the account's per-table quota in on-demand mode | ask AWS for a higher quota |
| `MaxOnDemandThroughputExceeded` | the table's or index's configured on-demand maximum | raise `max_read_request_units`/`max_write_request_units` |

An `Index...` reason names a global secondary index: its writes are throttled when the index
cannot keep up, which throttles the table's writes too. The reasons are also in the
`request.throttled` events of every throttled attempt (field `reasons`: `TableWriteKeyRangeThroughputExceeded
arn:aws:dynamodb:...:table/users`, comma-separated), in the error's message and, with
OpenTelemetry, in the span's `dynamoxy.throttling_reasons`. They name tables and limits, never
keys or values.

<!-- example: setup
dynamoxy.testing.inject_fault(
    client,
    operation="GetItem",
    error="ThrottlingException",
    throttling_reasons=["TableReadKeyRangeThroughputExceeded"],
    times=4,
)
hot_keys: list[dynamoxy.ThrottlingReason] = []
-->

```python
try:
    await users.get(User.user_id.eq("u1"))
except dynamoxy.ThrottlingError as error:
    hot_keys = [reason for reason in error.reasons if reason.reason.endswith("KeyRangeThroughputExceeded")]
```

<!-- example: setup
assert hot_keys and hot_keys[0].reason == "TableReadKeyRangeThroughputExceeded"
-->

## Timeouts

`timeout` limits each attempt (default 10 s), `connect_timeout` the connection within it (default
3.1 s; an attempt that times out before it has one sent nothing), and an attempt waits for one of the client's `max_connections` slots for at most `timeout` too
(when none is free by then, a first attempt raises a retryable `TransportError` that sent
nothing, and a retry ends the call with the error it retried; `request.gave_up` has
`reason="max_connections"`). Without
`total_timeout`, the defaults bound a call as follows ([ADR
0040](../adr/0040-how-long-a-call-takes-with-the-defaults.md)):

| What happens | How long the call takes at most |
| --- | --- |
| DynamoDB answers at once with a retryable error (5xx, a conflict) | 4 attempts and up to 0.35 s of delays |
| DynamoDB throttles every attempt | 4 attempts and up to 7 s of delays (3.5 s on average) |
| Every attempt hangs (an endpoint that does not answer) | 4 × 10 s, about 40 s |
| The same, and every slot is taken by other hanging calls | 4 × (10 s wait + 10 s attempt), about 80 s |
| A model write whose outcome stays unknown | the write, then one consistent read to settle it (bounded the same way) |
| A managed batch whose items stay unprocessed | 8 rounds, up to 71 s of delays between them, plus its requests |
| A managed batch whose attempts all hang | 8 rounds of 4 × 10 s, about 320 s, plus the delays |

That suits batch jobs and workers, not a web request. `RetryPolicy(total_timeout=...)` bounds a
call: no retry starts when its delay would end past the limit, a wait for a slot ends at it, and
the last attempt's timeout is cut to the time that is left. The call then ends as when its
attempts run out: it raises the last attempt's error, or `WriteOutcomeUnknownError` for a write
that may have been applied, and `request.gave_up` says why (`reason="total_timeout"`). A model
write settles an unknown outcome afterwards, by its write id, in a consistent read with a
`total_timeout` of its own, so such a write can take up to twice the limit. A managed batch is
one call: its rounds stop at the limit, and what is left is reported unprocessed
(`batch.incomplete`).

```python
dynamoxy.Client(timeout=1, retry=dynamoxy.RetryPolicy(total_timeout=2.5))  # an API with a 3 s budget
```

For a limit of some calls only, or one that depends on the request (the time a web request or
a Lambda invocation has left), use `dynamoxy.deadline(seconds)` ([ADR
0044](../adr/0044-call-deadlines.md)): every call that starts in its block, and in tasks created
inside it, ends by the deadline as by `total_timeout` (whichever comes first), with the same
errors and `reason="deadline"`. Blocks nest, and the earliest deadline wins. A time below 0 has
passed: its calls raise a retryable `TransportError` and are not sent. The read that
settles a model write cut at the deadline gets the block's length again, so such a write takes
up to twice it.

```python
async def rename(user: User, name: str, remaining: float) -> None:
    # What the request has left, less a total_timeout (2.5 s, to settle a cut write) and 0.5 s to answer.
    with dynamoxy.deadline(remaining - 3):
        user.name = name
        await user.save()
```

Prefer `total_timeout` and `dynamoxy.deadline()` to `asyncio.timeout()` around a call. Cancelling
a call cancels its remaining attempts at once, but a write already sent may still be applied by
DynamoDB, and the caller only gets `TimeoutError` (or `asyncio.CancelledError`): no
`WriteOutcomeUnknownError`, no settlement by write id and no `request.gave_up`; `dynamoxy.collect()`,
metrics and spans record it as failed with `"CancelledError"`. Keep `asyncio.timeout()` for code that awaits other
things too, set a little later than a `dynamoxy.deadline()` within it.

## Cancellation

An asyncio application cancels calls all the time: a client disconnects, an `asyncio.timeout()`
ends, a `TaskGroup` sibling fails, the service shuts down. dynamoxy lets the cancellation through
(`asyncio.CancelledError`, or the `TimeoutError` of the `asyncio.timeout()`), never swallows it,
and leaves no task, connection slot or scope behind: the next call on the client works. What the
cancelled call leaves depends on when it was cut:

- **Before a write was sent** (a `before_*` hook, the read a write of a unique attribute plans
  with, a wait for a connection slot, a retry's delay before the first attempt): nothing was
  written, and the instance is as it was. Doing it again is safe. A transaction cancelled while
  it plans (its `before_*` hooks and reads) can be committed again; once its commit started the
  request, commit a new transaction (with the same `token=` to make it the same request).
- **After a write was sent**: DynamoDB may have applied it, and nothing tells which. The table
  is consistent either way: an item and its unique guards are written in one transaction, so a
  guard never stays without its item, nor an item without its guards. The instance still holds
  its old version, but its write stays pending on it, and the instance's next write settles it
  ([ADR 0046](../adr/0046-retried-writes-by-key-transactions-and-other-kinds.md), [ADR 0066](../adr/0066-an-instance-is-an-item-and-the-changes-on-top.md)):
  when that write's condition fails on the item the pending write left (its write id included;
  another writer's write that kept the id is still a conflict), the pending write was applied,
  and its answer has come now (`request.outcome_settled`). Then
  a `create()` of the same values returns as created, a `save()`/`put()` of the same values with
  the same condition returns as saved, and the same `update()` (actions and
  condition) returns without applying its actions twice, unless another writer wrote the item in between: without a `version()`,
  [it counts twice then](#an-update-made-again-after-another-writers). Two with a different `token=` each are two updates. Any other write is made on the item that the earlier one left:
  a `save()`/`put()` writes that item with [your other changes](writing-data.md#unsaved-changes-and-updates) on top, on the version it stored, another update
  applies on top, and a `delete()` deletes it. A `save()`/`put()` whose values were not made from the item that a cut update left
  (the instance was never read, or its item was deleted since) is refused with `ConditionalCheckFailedError` until a `refresh()`,
  if it would undo a part of that update. So it is, without a `version()`, after two different `update()`
  calls were cut in a row, when the second one set a field that you had assigned before it and the item shows the first one only: the second may have come before it, and nothing tells
  which value is the later one. A `delete()` that finds the item gone after a cut
  delete returns as deleted. A call that is refused or cut again leaves the instance as it was, and its next write settles
  again. An instance keeps its last 20 pending writes. When that many were cut in a row, and the oldest is an
  `update()` or a `patch()`, the next `create()`, `put()`, `save()`, `update()` or `patch()` is refused before it is
  sent, with `ConditionalCheckFailedError` (`VersionConflictError` for a model with a `version()`): forgetting that
  update could count it twice. A `delete()`, a batch put (which replaces the item whatever the pending writes did) and
  another attempt of a pending write with its `token=` are sent.
  `refresh()` the instance, which shows what the cut writes did. An older `create()`, `put()` or `save()` is forgotten:
  in a model with a `version()`, the next `save()` can then raise `VersionConflictError` for a write of the
  instance's own, and a `refresh()` helps there too. All this holds for an
  `update(token=...)` or `delete(token=...)` of the instance and for the
  writes of a `client.transaction()` too. A `client.transaction()` settles
  nothing itself: a `tx.put()`/`tx.save()`/`tx.update()` of an instance whose cut `update()` was applied is
  canceled (`TransactionCanceledError`; `ConditionalCheckFailedError` for an update in a transaction
  with a `token=`) rather than replace what the update did, or apply it twice; write the
  instance alone first, or `refresh()` it, which ends its pending writes. A write after a cut
  `delete()` is not settled: it fails or succeeds as it would have had the delete answered. A
  write by key, or of an instance read again (the retry of a web request), has nothing pending:
  give it an idempotency `token=` ([Retrying a request](#retrying-a-request)), or bound the
  write with `dynamoxy.deadline()` rather than cancel it, which settles it.
- **After a transaction was applied, in its `after_*` hooks or the read of an updated
  instance**: every instance written is final before the first hook runs; an instance whose
  read was cut forgets its stored copy, and the hooks
  that had not run yet do not run. Its writes stay pending as well, since the call did not say
  that they were applied: the same `update()` made again is not applied twice (but [after another writer's write](#an-update-made-again-after-another-writers)). After an `update()` that runs as a
  transaction of its own, as one of a unique field, an instance that held no `version()` yet (it was made, not read) [has to be refreshed](#an-instance-behind-its-item)
  before it is saved: it has the new version, and may lack what another writer changed since it was read.

Only a call that was cut leaves a write pending: cancelled, past its deadline, or ended with
`WriteOutcomeUnknownError`. An error that an `after_*` hook raises says that the write was made:
nothing is pending then, and the same `update()` made again is another update, in a transaction too.
So does an update whose item does not load: an `after_load` hook that raises, or an
`ItemDecodeError`. Its instance does not hold what the update left, and
[has to be refreshed](#an-instance-behind-its-item) before it is saved.

A batch writer keeps the writes of a flush that was cancelled queued, and the next flush sends
the same items again (batch writes are unconditional, so that is safe). Batch writes settle nothing: a
batch put of an instance with a pending write replaces the item whatever that write did, and
leaves the instance's pending writes as they were. An abandoned `async for` over a
query or scan, a parallel scan or a prefetching read stops its requests.

### What an instance cannot see

A request that was cut may still be on its way, and reach DynamoDB seconds later. Nothing tells a client that
it will, so three things can happen without an error. A `version()` prevents the first two, but for a `put()`:

- **A cut `save()` or `put()` that arrives after later writes replaces them**, those of other writers and of the
  instance itself, also when the same `save()` is made again meanwhile and answers for it. With a `version()`, a late `save()` finds another version and is refused. A `put()`
  checks none in any model: give it a `condition=`, or `save()`. A `refresh()` does not help, as it can run before
  the late write arrives.
- **A cut `update()` that arrives while the same one is made again with a `token=`** (or in a
  `client.transaction(token=...)`) counts beside it. Such a transaction looks for the cut update with a read before it
  is sent, and does not see one that arrives between that read and its commit. With a `version()` the
  transaction is refused then. So is one that creates a [record of the request](#retrying-a-request), if every
  attempt creates it. Or give the first attempt the token too: all attempts with one token are applied once.
- **A `delete(token=...)` made again deletes what is there now** when the first attempt was never applied, with
  every update made since. That is what any `delete()` does: the token keeps a delete from being applied twice, and says
  nothing about which state of the item you meant. Say that with a `condition=`, or delete an instance of a model
  with a `version()`.

#### An update made again after another writer's

An `update()` that was cut may have been applied. The instance recognizes it by the write id that it left in the item, and every
later write of the item leaves another id, also one that changes other attributes. So **without a `version()`, the same `update()` made
again counts twice, without an error, when another writer wrote the item in between**. A loop that retries a counter with several writers is
the usual case. Two things avoid it:

- **One `token=` for all attempts**, made before the first one. DynamoDB knows the request then, whoever wrote since. This is
  the way for a counter.
- **A `version()`**: the repeat raises `VersionConflictError`. That does not say whether the first attempt was applied, so read the item and decide
  from what it holds. A loop that only loads it and adds again counts twice as well.

<!-- example: setup
import asyncio
import contextlib


class Counter(dynamoxy.Model, table="counters"):
    counter_id: Attr[str] = partition_key()
    visits: Attr[int] = field(default=0)


await client.create_tables(Counter)
counters = client.model(Counter)
counter = await counters.create(Counter(counter_id="c1"))
-->

```python
async def count_visit(counter: Counter) -> Counter:
    token = str(uuid.uuid4())  # before the loop: one for all attempts
    for _ in range(3):
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(1):
                return await counters.update(counter, Counter.visits.add(1), token=token)
    raise TimeoutError("nothing tells whether the visit was counted")


assert (await count_visit(counter)).visits == 1
```

An update by key counts twice in such a loop even when nobody else writes, as no instance knows of the first attempt: it needs the token
too ([Retrying a request](#retrying-a-request)).

#### Tasks that share an instance

**Two tasks that write one instance at once** are two writers. Each write that was cut stays pending, but only the one
that was stored last can be recognized: when both of two `update()` calls were cut and applied, the earlier one counts twice
when it is made again. So does a cut `update()` that is made again after the answer of another task's write, or its `refresh()`, showed the
instance what the first attempt had stored: nothing tells the repeat from a second update. Without a `version()`, it is enough that another task's `update(token=...)` is
answered while the repeat waits. Give each a `token=`, write by key, or put both into one `update()`. The answer of one task's write gives the instance
its item, and what another task assigned stays on top, as after a write of its own. A `refresh()` of one task drops what another assigned and did not save yet.
A `save()`, `put()` or `create()` that was called already, alone or in a transaction, and still waits for a `before_save` hook or for
the steps before it, is refused then, as it would store nothing of what was replaced: `ConditionalCheckFailedError`, or
`VersionConflictError` with a `version()`, before anything is sent. So it is when another task's `update()` set the same field meanwhile.
The instance refuses to be saved until a `refresh()`: make the change
again after it. Batch puts do not check this.

Without a version, updates of different attributes at once are safe: `asyncio.gather()` of two `update()` calls and then a `save()` undoes neither,
in whatever order the answers come. When two updates change the same attribute at once, nothing tells which value is the later one,
and the instance is [behind its item](#an-instance-behind-its-item): `save()` is refused until a `refresh()`. So is a `save()` that finds a cut `update()`
applied after another task's `refresh()` or update was answered. That is all it notices. A `save()` of one task
that is sent together with another write of the instance can still replace what that one stored, as the save of any other writer can. Two `put()` calls that overlap may be applied in either order,
and no answer says in which: the instance holds what the later call stored, and the table may hold the other one's item.
After an `update()` or `patch()` of the instance that was cut, two `put()` calls that overlap, or two `save()` calls without a `version()`, can also undo that update,
though both are answered and the instance still shows it ([#577](https://github.com/kalaspuff/dynamoxy/issues/577)). Await one before the other, or `refresh()` the instance after the cut call. With a `version()`, such
a `save()` is refused.
Don't save one instance from two tasks at the same time at all when its `before_save` hooks change it: the hooks of the two calls work on the same values, so a value that a hook
encrypts can be stored as it is, or a cut `patch()` be undone. Give each task a copy, or load the item anew ([#569](https://github.com/kalaspuff/dynamoxy/issues/569)).

A few more cases are rare, and telling them apart would make every write slower or harder to follow:

| What happens | What avoids it |
| --- | --- |
| Without a `version()`, another writer changes a value and changes it back: a `save()` cannot see that it was changed. | A `version()` |
| Without a `version()`, a copy or pickle of an instance, made after a `save()` or `batch_put()` of it was cut, does not know of that write. A field that is set back to its old value on the copy, and then an `update()` of the copy, leave the cut write's value in the field. | A `version()`, or `refresh()` the copy first |
| Without a `version()`, a `save()` is refused, though nothing is lost, after three calls of one instance overlapped, or two that changed the same attribute. | `refresh()`, or an instance for each task |
| A `save()` is refused, though you assigned nothing, after an `update()` of the instance was answered while a `put()` or `save()` of it was under way whose `before_save` hook changes a field, and another writer had changed that field ([#561](https://github.com/kalaspuff/dynamoxy/issues/561)). Nothing is lost. | `refresh()`, or an instance for each task |
| In a model whose `before_save` and `after_load` hooks change a field, three calls in a row of an instance that was made and never loaded are cut: a `patch()`, an `update()` in a transaction and a `save()`. An `add()` to a field that you assigned is then made, not refused. The stored number is right, but the next answered `update()` can drop the assigned one ([#570](https://github.com/kalaspuff/dynamoxy/issues/570)). | `refresh()` the instance after a cut call, then assign again |
| Without a `version()`, in a model with `unique` fields, the first `update(token=...)` after a cut `save()` that arrives meanwhile raises `IdempotentParameterMismatchError`. The update was not applied. | `refresh()` the instance after the cut `save()`. After the error too, and then give the update a new token |
| A codec writes another text each time (it encrypts, say) for a type without `__eq__`: once another writer changed the field, a `save()` after an `update()` is refused, though you assigned nothing. | An `__eq__` of the type that compares the value |

A model whose items have several writers, or whose instances are written again after a timeout, should have a
[`version()`](constraints-and-concurrency.md#optimistic-locking).

## Retrying a request

A web request whose write timed out (`dynamoxy.deadline()`, a gateway's timeout) or whose client
went away is often sent again, by the client or a queue: the retry is a new request, which reads
its instances again, so nothing of the first attempt is pending on them. Two things keep it from
being applied twice, both by the request's idempotency key (an `Idempotency-Key` header, a message id):

- **A record of the request**, created in the transaction that does its work, as in the `transfer`
  below. It lasts, tells a repeat from another request with the same key, and is what a repeat is
  answered from. It is there exactly when the work was done: a request that was refused (too little money)
  leaves none, and can be sent again with the same key once it can be done. Prefer it for money, orders and queues.
- **A token**: `token=key` of `update()`, `delete()` and `client.transaction()` (1 to 36 characters
  of ASCII; hash another key). It needs no item, but holds for 10 minutes, cannot tell another payload, and does not
  always tell a write that was applied from one that was refused ([below](#a-used-token)). It
  is DynamoDB's `ClientRequestToken`, unique across the account, and names one write or one
  transaction: another write with it is refused with `IdempotentParameterMismatchError`, so give the
  writes of a request that are not in one transaction tokens of their own (`f"{key}:debit"`).
  [Make it once](#one-token-for-each-request), before the first attempt.

<!-- example: setup
from datetime import datetime

from dynamoxy import updated_at


class Account(dynamoxy.Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal]
    updated: Attr[datetime] = updated_at()


class Transfer(dynamoxy.Model, table="transfers"):
    transfer_id: Attr[str] = partition_key()
    account_id: Attr[str]
    amount: Attr[Decimal]


await client.create_tables(Account, Transfer)
accounts = client.model(Account)
account = await accounts.create(Account(account_id="a1", balance=Decimal(100)))
request_id, amount = str(uuid.uuid4()), Decimal(10)
-->

```python
async def withdraw(request_id: str, account_id: str, amount: Decimal) -> Account:
    # Sent again with the same request_id, it is not applied twice.
    return await accounts.update(Account.account_id.eq(account_id), Account.balance.add(-amount), token=request_id)


assert (await withdraw(request_id, "a1", amount)).balance == 90
assert (await withdraw(request_id, "a1", amount)).balance == 90  # the retry
```

### One token for each request

A token made for each attempt protects nothing: two different tokens name two writes, and both can be applied.

<!-- example: skip: wrong on purpose -->

```python
# Wrong: when the first attempt was applied and its answer lost, the second one withdraws again.
for _ in range(3):
    with contextlib.suppress(dynamoxy.WriteOutcomeUnknownError):
        return await accounts.update(Account.account_id.eq("a1"), Account.balance.add(-10), token=str(uuid.uuid4()))
```

Make it outside whatever repeats the call. When a caller sends the request again, only the caller can do that: take its
idempotency key.

```python
async def withdraw_once(account_id: str, amount: Decimal) -> Account:
    token = str(uuid.uuid4())  # one for all attempts
    for _ in range(3):
        with contextlib.suppress(dynamoxy.WriteOutcomeUnknownError):
            return await accounts.update(Account.account_id.eq(account_id), Account.balance.add(-amount), token=token)
    raise TimeoutError("it may have been withdrawn")
```

<!-- example: setup
await accounts.create(Account(account_id="often-tried", balance=Decimal(100)))
dynamoxy.testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
dynamoxy.testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=3)  # the first call is cut
assert (await withdraw_once("often-tried", Decimal(10))).balance == 90
dynamoxy.testing.clear_faults(client)
-->

### What a token costs and tells

A write with a token runs as a transaction of that one operation with the token as its
`ClientRequestToken`: it costs twice the write units, an update by key, or of an instance of a
model without a version, reads the item back, and
a delete returns `None` (a transaction returns no item). When that read fails, the update raises
`WriteOutcomeUnknownError`, whose message says that it was applied: the same call returns the item
(not of a model with `write_ids=False` and a timestamp: read it). An instance then holds
its old values, and [has to be refreshed](#an-instance-behind-its-item) before it is saved. When the
item was deleted before it was read back, the update raises `ItemNotFoundError`. Within 10 minutes
DynamoDB applies a
token once, whatever other writers do meanwhile; a retry while the first attempt is still running
waits for it. When the retry is not the same request (an `updated_at()` timestamp, a version
loaded since), dynamoxy settles it by the write id the token derives
([ADR 0046](../adr/0046-retried-writes-by-key-transactions-and-other-kinds.md)): the item holding
it shows the first attempt applied, and the call returns the item as stored. If another writer
wrote the item in between, nothing can show it, and the retry raises
`IdempotentParameterMismatchError` ([a used token](#a-used-token)). When the item cannot be read, the retry raises `WriteOutcomeUnknownError`: make it again.
After 10 minutes DynamoDB forgets the token, and the write id settles the retry only while
nothing else wrote the item: don't retry with a token that old.

### A used token

DynamoDB keeps the token of a transaction that it refused, too. So
`IdempotentParameterMismatchError` says that the token was used by another request in the last 10
minutes, and that no item shows what became of it. One of these is true, and nothing tells which:

- the write was applied, and another writer wrote its item since;
- it was refused (a condition that did not hold, a missing item), and nothing was written;
- the token names another write.

It is no proof that the write was made, and none that it was not: read the items and decide from what
they hold, or ask the caller to. Don't send the write with a new token unread: that may apply it twice.
What a repeat of a *refused* write gets depends on its request:

- **The same request** (by key, of a model without `updated_at()`) is evaluated again: refused again, or
  made once its condition holds.
- **Another request** (a new timestamp) is refused until the 10 minutes are over, though nothing was
  written: "not enough money" cannot be asked again with the same token once there is some. The 10 minutes
  start anew each time the first request is sent again and refused again.
- **After a `VersionConflictError`** (also a transaction canceled for a version), the client that was told of
  it goes on with the same token for a minute: load the item again
  and make the call again. The refused request cannot be applied any more, so this never applies it twice.

A delete leaves no item to tell. An item that is gone answers the repeat of a delete, and of a transaction
that only deletes, unless it has a condition or a version: the first request may have been refused,
and another writer have deleted the item since.

A write that may be refused and asked for again takes a record instead
([ADR 0056](../adr/0056-what-a-used-token-says.md)): `transfer` below can be repeated with its key as
soon as there is money.

A token cannot tell a changed payload from a retry when the write id settles it: the same key sent
with another amount to the same item returns the item the first request wrote, and applies nothing.
A record can:

```python
async def transfer(request_id: str, account_id: str, amount: Decimal) -> Transfer:
    wanted = Transfer(transfer_id=request_id, account_id=account_id, amount=amount)
    try:
        async with client.transaction() as tx:
            tx.create(wanted)
            tx.update(Account.account_id.eq(account_id), Account.balance.add(-amount), condition=Account.balance >= amount)
    except dynamoxy.TransactionCanceledError:
        # Whatever canceled it, also a conflict with a copy that ran at the same time:
        made = await Transfer.get(client, Transfer.transfer_id.eq(request_id), consistent=True)
        if made is None:
            raise  # it was not made: too little money, or a conflict to try again
        if (made.account_id, made.amount) != (account_id, amount):
            raise ValueError("this key was used for another transfer") from None  # 409 or 422
        return made
    return wanted


first = await transfer(request_id, "a1", amount)
assert await transfer(request_id, "a1", amount) == first
assert (await accounts.get_or_raise(Account.account_id.eq("a1"), consistent=True)).balance == 80
```

<!-- example: setup
await accounts.create(Account(account_id="a9", balance=Decimal(5)))
try:
    await transfer("later", "a9", Decimal(10))
except dynamoxy.TransactionCanceledError:
    pass
else:
    raise AssertionError
await accounts.update(Account.account_id.eq("a9"), Account.balance.add(Decimal(20)))
for _ in range(2):  # the refused one is made with its key now, once
    await transfer("later", "a9", Decimal(10))
assert (await accounts.get_or_raise(Account.account_id.eq("a9"), consistent=True)).balance == 15
-->

`create()` needs no token: its condition refuses a second item (`ItemAlreadyExistsError`), and
a `save()` or `put()` writes the same values again.

### An instance behind its item

A transaction returns no item, so an update that runs as one reads the item back: an update with a
token, one of a unique field, one in `client.transaction()` of a model without a version. When the
update was applied and that read fails (throttled, no permission; for a model with a `version()`, cancelled), or the item does not load, the
instance does not hold what is stored, and saving it would take the update back, or another
writer's change. Until it is read again, every write of the whole item (`save()`, `put()`, a batch
put, a put or save in a transaction) raises `ConditionalCheckFailedError`, or `VersionConflictError`
for a model with a `version()`, without sending anything. Handle it as any conflict: `refresh()`,
make the change again and save.

- The refusal can follow a call that returned normally: an update of a unique field, and a
  transaction's commit, succeed when only their read back failed.
- A consistent `refresh()` (the default) ends it, and so does an `update()` that answers with the
  item, or a `delete()`. `refresh(consistent=False)` does not: such a read may predate the update.
- `update()` and `delete()` are sent. With a `version()` they raise `VersionConflictError` when the
  instance still holds the version from before the update that it is behind.
- A role without `dynamodb:GetItem` can neither read back nor refresh: these updates leave each
  instance so. Allow `GetItem`, or change the items with `update()` only.

A `save()` or `put()` raises the same errors for a field that you had assigned and another writer changed (without a `version()`, once an answered `update()` showed that
write; with one, a `put()` checks nothing and replaces the value). That refusal ends
[field by field](writing-data.md#unsaved-changes-and-updates), also by an `update()` that sets the field.

## Writes with unknown outcome

An attempt that times out, loses its connection, gets a 5xx or an answer that cannot be read may
have been applied (DynamoDB: "the operation may have succeeded or failed"). A throttled or refused attempt applies nothing,
and neither does one that never left the process: a failure to connect (connection refused, DNS,
TLS handshake, connect timeout, no file descriptors for the socket). Such attempts are sent
again whatever the write, increments too, and never leave the outcome unknown; when all of them
fail to connect, the call raises the last one's retryable `TransportError`. An attempt whose
`timeout` ends while it is still connecting is one of them.
After an attempt that may have been applied, dynamoxy never reports a conflict that the write
may have caused itself, and never sends one again that would then have another effect:

- Transactions are sent again: their idempotency token makes the second attempt return the
  first one's result.
- Writes that apply once even when sent twice are sent again: `put()`, `delete()`, and updates
  that only `SET` values, `REMOVE` attributes or add to and remove from sets. Without a
  condition, the second attempt also replaces what another writer stored in between. Each attempt of an
  update stores a `version()` of its own, so that an instance read between two of them never passes
  its version check on what another writer stored since.
- Updates that would apply twice are not sent again (`add()` and `increment()` of numbers,
  `append()`, `SET n = n + 1` in PartiQL): the call raises `WriteOutcomeUnknownError`. So does
  every change of a list's element: `remove()` of one, and `delete()` of all that the set in it
  holds, move the next element into its place, and `set()` and `add()` past the end append.
  Changes inside a map in a list (`F("lines", 0, "tags").add({"new"})`) are sent again.
- When the next attempt fails its condition (`create()`, version checks, `condition=`, a
  PartiQL `INSERT`), the earlier attempt may have caused it: the call raises
  `WriteOutcomeUnknownError`, whose `.item` is the item DynamoDB returned, instead of
  `ItemAlreadyExistsError` or `VersionConflictError`. Old values that the next attempt returns
  (`return_old=True`, `return_values="ALL_OLD"` or `"UPDATED_OLD"`) may be the earlier attempt's
  own write, or the absence of the item it deleted or of the values it removed, and raise it too.
- When the attempts run out without an answer that says whether the write was applied (the
  later attempts were throttled, or the last attempt itself timed out, got a 5xx or an answer that
  cannot be read), the call raises `WriteOutcomeUnknownError` too, not the last attempt's
  `ThrottlingError` or `InternalServerError`: those say that nothing was applied, and invite a retry
  that could apply the write twice. This holds for one attempt as well (`RetryPolicy.none()`), and
  for transactions, whose later attempts would only return the earlier one's result.
- When a later attempt is refused for a reason that says nothing about the earlier one (a token that
  expired in between, permissions, a table that is gone, a limit), the call raises
  `WriteOutcomeUnknownError` with the refusal in its message, not `AccessDeniedError` or
  `ResourceNotFoundError` ([ADR 0055](../adr/0055-a-refusal-after-a-lost-answer-settles-nothing.md)).
  An invalid request, a used token and a canceled transaction do tell, and raise their own errors (but an invalid `update()`,
  whose expression DynamoDB can refuse for the item as the lost attempt left it, raises `WriteOutcomeUnknownError`).
- An unknown outcome may still change: a request that was cut can be on its way, and reach DynamoDB
  after later calls. A version check or a condition refuses it then where the item changed, but an
  unconditional `put()` replaces what was written since, and a `create()` stores its item once a
  `delete()` removed the one a second `create()` stored.

Table operations follow the same rule, settled by looking at the table:

- `create_tables()`/`CreateTable`: when the next attempt finds the table existing, dynamoxy
  describes it; if it has the key, key types and indexes the request asks for, the earlier
  attempt created it and the call succeeds. `DeleteTable` succeeds when the table is gone.
- `UpdateTable` (`add_index()`, `delete_index()`, `update_settings()`) and `UpdateTimeToLive`
  (`enable_time_to_live()`, `disable_time_to_live()`): when the next attempt is refused (an index
  that already exists, "TimeToLive is already enabled", a table still updating), the call
  succeeds if the description shows every change it asks for. A refusal that the table does not
  explain stands (an index of that name with another key); when the table cannot be described,
  or is still changing without showing the change, the call raises `WriteOutcomeUnknownError`.
- `create_backup()` and the restores (`restore_backup()`, `restore_to()`) are not sent again: a
  second backup would be a duplicate, and a second restore would fail on the table the first one
  created. They raise `WriteOutcomeUnknownError`, whose message names the backup or the table to
  look for. So does `delete_backup()` when the backup is gone after such an attempt (its
  description went with it).
- Tags and point-in-time recovery settings are sent again: they apply once however often they
  are sent.
- When no later attempt answers (the attempts run out, the last one itself timed out, or
  `retry_timeouts=False` stops after the first), the table is described the same way: a table
  that is the one requested, is gone, or shows the change settles the call as a success. The
  call raises the attempt's retryable `TransportError` only when the table shows that nothing
  was applied (the table to delete is still there, the change is not there and nothing is
  changing, the backup to delete is still available), so sending it again is safe. When it
  cannot tell, it raises `WriteOutcomeUnknownError`: also for a `CreateTable` that finds no
  table, since `DescribeTable` may not see a table just created yet.

These lookups are part of the call: they also run after `client.close()`, which lets calls in
progress finish.

Model writes settle most of these themselves. Each write that runs alone stores a random id in
the item (`_wid`, [ADR 0016](../adr/0016-writes-store-a-write-id.md)); when the outcome is
unknown, the repository looks at the item DynamoDB returned with the failed condition, or reads
it with strong consistency when no answer returned it (an update not sent again, or attempts
that ran out). If the item holds this write's id, the write was applied:
`create()`, `put()`, `save()`, `update()` and `increment()` succeed, run their hooks once and
emit `request.outcome_settled`.

Writes that run as a transaction settle the same way
([ADR 0036](../adr/0036-model-transactions-settle-by-write-id.md)). A model with `unique` fields
writes its item and guard items in one `TransactWriteItems` when a write sets, changes or
removes a unique value; a transaction is applied whole or not at all, so the item holding this
write's id proves that the guards were written too. A delete of such a model, which deletes the
item with its guards, succeeds when a consistent read finds the item gone, unless it checks a
version or a condition of yours, which a missing item cannot tell. A `client.transaction()`
stores in each item it puts or updates an id derived from its client request token, and
`commit()` succeeds when one of those items holds its id. `repair_unique()` succeeds for a fix
whose guard item is as the fix leaves it.

The outcome stays unknown when another writer wrote in between, for deletes of models without
`unique` fields and deletes that check a version or a condition, for transactions that
delete and put or update nothing, for the dict-level API, and for models declared with
`write_ids=False`. A transaction that only checks conditions writes nothing: its outcome is never
unknown, and it raises the last attempt's error.

`WriteOutcomeUnknownError` is an error of its own
([ADR 0053](../adr/0053-an-unknown-outcome-is-no-transport-error.md)): no `ConditionalCheckFailedError`,
so code that handles lost races does not mistake a write that happened for one, and no
`TransportError`, so code that tries again after connection trouble does not apply a write twice. It
is not `.retryable`. Each one emits `request.outcome_unknown`. Reads have no outcome to lose: they
raise the last attempt's error.

What to do with one depends on the write:

- **It has a token** (`token=`, see [Retrying a request](#retrying-a-request)): make the same call
  again with the same token, within 10 minutes. It returns what the first one wrote, or writes it now.
  It may raise `IdempotentParameterMismatchError` instead: the first call was applied and another writer
  changed the item since, or it was refused ([a used token](#a-used-token)). Read the item.
- **It has none:** read the item (`consistent=True`) and decide from what it holds. Repeat it
  unread only when applying it twice changes nothing that matters.

Tell the caller of an API the same: a 504 says that the outcome is open, and its body how to find
out. A `.retryable` error is a 503, which speaks of this request only: an earlier one with the same
id may have been applied, so don't answer that nothing happened, and ask for the same id again.
Derive the token from everything that tells one write from another, not from the caller's id alone, so
that a mismatch does not mean that the id was used for another one. It still means only that nobody can
tell, so don't answer that the write was made:

```python
async def withdrawal(request_id: str, account_id: str, amount: Decimal) -> Response:
    # The token names this withdrawal: the same id for another account is another one.
    token = str(uuid.uuid5(uuid.NAMESPACE_OID, repr(("withdraw", account_id, request_id))))
    try:
        account = await withdraw(token, account_id, amount)
    except dynamoxy.WriteOutcomeUnknownError:
        return Response(504, "it may have been withdrawn: send this request again with the same id")
    except dynamoxy.IdempotentParameterMismatchError:
        # An earlier request with this id was applied, and the account written since, or it was refused.
        return Response(409, "this id was used, and may have been withdrawn: check the account before you use another id")
    except dynamoxy.DynamoxyError as error:
        if not error.retryable:
            raise
        return Response(503, "try again later with the same id")
    return Response(200, account.to_dict())
```

<!-- example: setup
async def unanswered(times: int) -> Response:
    dynamoxy.testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    dynamoxy.testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=3)
    dynamoxy.testing.inject_fault(client, operation="GetItem", error="throttling", times=times)
    return await withdrawal("req-504", "a1", Decimal(10))


async def balance() -> Decimal:
    return (await accounts.get_or_raise(Account.account_id.eq("a1"), consistent=True)).balance


assert (await unanswered(4)).status == 504
dynamoxy.testing.clear_faults(client)
assert await balance() == 70
for fault in ("throttling", "TransactionInProgressException"):  # repeats that are not answered: withdrawn all the same
    dynamoxy.testing.inject_fault(client, operation="TransactWriteItems", error=fault, times=4)
    assert await withdrawal("req-504", "a1", Decimal(10)) == Response(503, "try again later with the same id")
    dynamoxy.testing.clear_faults(client)
assert (await withdrawal("req-504", "a1", Decimal(10))).status == 200
assert await balance() == 70  # once
assert (await withdrawal("req-505", "a1", Decimal(10))).status == 200  # another writer
assert (await withdrawal("req-504", "a1", Decimal(10))).status == 409  # refused by its token: applied before
assert await balance() == 60
await accounts.create(Account(account_id="a2", balance=Decimal(100)))
assert (await withdrawal("req-504", "a2", Decimal(10))).body["balance"] == 90  # another account's: made, not only answered
try:
    await withdrawal("req-506", "a3", Decimal(10))  # canceled: there is no such account
except dynamoxy.ItemNotFoundError:
    pass
else:
    raise AssertionError
await accounts.create(Account(account_id="a3", balance=Decimal(100)))
assert (await withdrawal("req-506", "a3", Decimal(10))).status == 409  # sent again: not made, and not said to be
assert (await accounts.get_or_raise(Account.account_id.eq("a3"), consistent=True)).balance == 100
-->

`RetryPolicy(retry_timeouts=False)` sends nothing again after a timeout, a lost connection or
an answer that cannot be read.
A write whose attempt may have been applied raises `WriteOutcomeUnknownError`, which model writes
settle by their write id as above; reads and batch writes raise the attempt's `TransportError`, which is `.retryable`
because sending them again is safe. Table operations describe the table first, as above, and
raise that `TransportError` only when the table shows that nothing was applied;
`create_backup()` and the restores raise `WriteOutcomeUnknownError`. A managed batch does not send such a chunk again
in a later round either: the other chunks go on, and `UnprocessedItemsError` reports the chunk's
items with that `TransportError` in `.error`. An attempt that got no credentials sent nothing: its retryable
`CredentialsError` ends the call, or the chunk, in the same way.

## Batches

`delete_many()` is no batch write: its deletes have conditions, and `ItemsNotDeletedError` says for each item it left why
([Deleting many items](constraints-and-concurrency.md#unique-values)).

Managed batches retry unprocessed items for `batch_max_rounds` rounds. `BatchGetItem` also leaves keys
unprocessed when a request asks for more than 1 MB of one partition, or 16 MB in all, and doesn't
say why it left them. So only a round that read none of its keys counts, and waits as after throttling;
after one that read some, `batch_get()` asks for the rest at once or after a short delay. A chunk whose request
fails with a retryable error (throttling, 5xx, a lost connection) after its attempts is sent
again in the next round, while the other chunks go on. A request that fails with an error that
is not retried (validation, access denied, a missing table), or with a clock skew error its own
retry did not fix, stops the batch: no other chunk is sent, and the requests in flight finish. Either way, if items remain, `UnprocessedItemsError`
is raised: `.unprocessed` lists the `(kind, item_or_key)` pairs that were not done (everything
else was), and `.error` (also `__cause__`) holds the request's error, `None` when DynamoDB
returned the items unprocessed. `.retryable` follows that error. Nothing is silently dropped,
and since batch writes are unconditional, writing `.unprocessed` again is safe.

<!-- example: setup
class Event(dynamoxy.Model, table="events"):
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()


events = client.model(Event)  # its table is missing
items = [Event(stream="s1", seq=seq) for seq in range(30)]
left: list[Any] = []
-->

```python
try:
    await events.batch_put(items)
except dynamoxy.UnprocessedItemsError as error:
    if isinstance(error.error, dynamoxy.ResourceNotFoundError):
        ...  # the table is missing: nothing of .unprocessed was written
    left = [item for kind, item in error.unprocessed]
```

<!-- example: setup
assert len(left) == 30
-->
