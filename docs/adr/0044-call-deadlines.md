# 0044: A deadline for the calls of a block, `dynamoxy.deadline()`, and cancelled writes settled by the next one

Status: Accepted

## Context

`RetryPolicy(total_timeout=...)` bounds every call of a client the same way. Applications need
tighter limits for some calls: a web request with a 3 s budget of which some is spent already, a
Lambda invocation with `context.get_remaining_time_in_millis()` left, a flush at shutdown. The
only tool was `asyncio.timeout()` around the call, which cancels the task wherever it is: a
write already sent may still be applied, and the caller gets a `CancelledError`/`TimeoutError`
with no `WriteOutcomeUnknownError`, no settlement by write id ([ADR
0036](0036-model-transactions-settle-by-write-id.md)), no `request.gave_up` and no failed call in metrics
(issues #337 and #358). Running the same model write again then fails on its own write
(`VersionConflictError`, `ItemAlreadyExistsError`).

## Decision

* `with dynamoxy.deadline(seconds):` sets a deadline for every DynamoDB call that starts in the
  block, and in tasks created inside it (a `ContextVar`, like `dynamoxy.use()`). Blocks nest; the
  earliest deadline wins. `deadline(0)` is allowed (calls are not sent).
* The core treats it as `total_timeout`, whichever ends first: the binding's
  `CoreClient.with_deadline(seconds)` runs the call in a task-local deadline
  (`dynamoxy_core::with_deadline`), which `Client::deadline()` combines with `total_timeout` and a
  managed batch's deadline. The last attempt is cut to the time left, no retry, wait for a
  `max_connections` slot or round of a managed batch starts past it, and the call raises the
  error it raises at `total_timeout`: the last attempt's error, a retryable `TransportError`
  ("not sent", or no answer to a read), or `WriteOutcomeUnknownError` for a write that may have
  been applied. `request.gave_up` and `batch.incomplete` say `reason="deadline"`, and messages
  name "the call's deadline" rather than `total_timeout`.
* The consistent read that settles a model write (or a `client.transaction()` commit, or a
  `repair_unique()` fix) whose outcome is unknown gets the block's length again, from the
  moment it starts: the write was usually cut exactly at the deadline, and a read that is never
  sent settles nothing. This is what `total_timeout` does (the read has a `total_timeout` of
  its own), so a write in a block can take up to twice its length.
* Waiters (`table.wait_until_active()`, ...) keep their own `timeout`.
* A `create()`, `put()` or `save()` of an instance that is cancelled, or fails, after it may
  have been sent stays on the instance as a pending write (`ModelState.pending`, the last four,
  not copied or pickled). The instance's next one of these settles them: when its condition
  fails and the stored item is exactly the item a pending write stored (its write id included),
  the conflict is that write, which was applied. That write then ends as if its answer had
  come: the instance takes its version and timestamps, and its `after_save` hooks run. A
  `create()` returns then; a `put()`/`save()` writes the instance's current values again on
  that version (absolute values: writing them twice is idempotent). `request.outcome_settled`
  says so. A successful write clears the pending writes. A write that was not applied never
  matches (ids are random), and neither does another writer's write that kept the id (a batch
  put of a loaded instance, ADR 0016), whose version or values differ: both stay a
  `VersionConflictError`. `update()`, `delete()` and transactions keep the old behaviour: an
  update's actions may be relative (`ADD`), so writing them again could apply them twice.

## Consequences

* Applications bound a request's calls without cancelling them: a model write cut at the
  deadline is settled by its write id when it was applied, and raises a classified error
  otherwise, which `explain_failure` and the guides already cover. `asyncio.timeout()` stays the
  tool for code that awaits other things too, set a little after the deadline.
* A deadline is per-context state; nothing outside a block changes, and a client passed to
  another context does not carry it.
* A request handler that retries a cancelled `save()` or `create()` of the same instance no
  longer fails on its own write. An instance that holds a pending id costs nothing until its
  next write conflicts. A cancelled `update()` or `delete()` still leaves the outcome to the
  application (read the item), as the guides say (issue #337).
