# 0043: `retryable` after a refused clock skew retry, scan cursors bound to their segment, and one exception for a missing client

Status: Accepted (amends [0029](0029-a-default-client-for-model-calls.md), [0031](0031-sealed-cursors.md) and [0038](0038-classify-clock-skew-limits-and-replicated-write-conflicts.md))

## Context

The integration review of 0.9.0 (issue #328) found three inconsistencies:

* `ClockSkewError.retryable` was always `True`, also after the client had used its one clock
  skew retry ([ADR 0038](0038-classify-clock-skew-limits-and-replicated-write-conflicts.md)) and
  DynamoDB had refused the request signed with the corrected clock too; so was the
  `UnprocessedItemsError` of a managed batch such an error ended. An application that retries
  on `.retryable` kept sending requests that fail until the host's clock is fixed.
* A cursor of `scan().segment(0, 2)` was taken by `segment(1, 2)`: the in-memory backend
  returned nothing, and sealed cursors ([ADR 0031](0031-sealed-cursors.md)) did not bind the
  segment. DynamoDB's documentation says a Scan with `ExclusiveStartKey` "must specify the same
  segment whose previous Scan returned" it, but not what it does with another one: it refuses the
  key where the segment does not hold it, and takes it where it does (measured on 2026-12-23,
  after this decision; round 5 in [docs/parity](../parity/README.md)), and then the result is
  not the rest of the cursor's segment.
* Without a client, the model classmethods (`Model.get()`, `create()`, `query()`, ...) raised
  `TypeError`, and the methods of unbound instances and `dynamoxy.current_client()` raised
  `RuntimeError` ([ADR 0029](0029-a-default-client-for-model-calls.md)).

## Decision

* `.retryable` says whether retrying the same call can help. A clock skew error is not retryable
  once a request signed after the SDK corrected its clock was refused too: the call's own retry,
  or a managed batch's resend of a request whose call did not retry it
  (`ServiceError::skew_persists`). It stays retryable when the call ended before that retry
  (`max_attempts=1`, attempts, budget or `total_timeout` spent): the next request is signed with
  the corrected clock. An `UnprocessedItemsError` follows its `.error`, as before. A managed batch
  sends a request again after a clock skew error only while it is retryable (once), where it
  looked at the number of attempts.
* A cursor of one segment of a parallel scan continues only that segment, checked before the
  request with `InvalidCursorError` (a `ValidationError`): sealed cursors of a segment add
  `segment` and `index/total` to their associated data, and unsealed cursors of a segment are
  `{"key": <key>, "segment": [index, total]}` (base64url JSON; a key's members are attribute
  values, objects, so the forms cannot be confused). `after()` refuses a cursor that records
  another segment, another number of segments, or a segment for a whole scan or a query;
  `segment()` called after `after()` checks the cursor again. Cursors of whole scans and queries
  keep their format, sealed and unsealed, and an unsealed cursor without a segment is taken by a
  segment read as before (a segment read cannot tell it from one of its own written before this
  change). `decode_cursor()` returns the key of both forms.
* Every model call that needs a client and has none raises `RuntimeError` before any I/O:
  classmethods, `instance.create()` and the methods of unbound instances, as
  `dynamoxy.current_client()` does. A missing client is missing state, not a wrong argument;
  passing something else than a `dynamoxy.Client` where the client goes stays a `TypeError`.
  The messages say what to do: pass the client, or set one with `with dynamoxy.use(client):` or
  `dynamoxy.set_default_client(client)`.

## Consequences

* Retry loops built on `.retryable` stop at a host whose clock is off, and the message says to
  synchronize it.
* A segment's cursor given to the wrong worker fails at once instead of returning a wrong page.
  The unsealed format of segment cursors is new; such cursors written before it read as before.
  A forged unsealed cursor can still claim any segment: sealing is what binds cursors.
* Code that caught `TypeError` for a model call without a client catches `RuntimeError`
  (breaking; dynamoxy has no released users of 0.9.0's optional client yet).
* If DynamoDB turns out to accept another segment's start key and return something meaningful,
  the check can be relaxed without a format change.
