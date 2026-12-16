# 0040: How long a call takes with the defaults

Status: Accepted (amends [0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md) and [0035](0035-bounded-connections.md))

## Context

Several changes of one release bound a call in different ways: `RetryPolicy(total_timeout=...)`
([0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md) gave throttling a backoff of 1 s
doubling to 20 s), `max_connections` ([0035](0035-bounded-connections.md)), and settlement of
unknown outcomes by write id ([0036](0036-model-transactions-settle-by-write-id.md)). Taken
together, with the defaults (`max_attempts=4`, `timeout=10`, `total_timeout=None`,
`max_connections=128`):

* an attempt's wait for a slot had no limit at all without `total_timeout`: when every slot is
  held by calls that hang (an endpoint that stopped answering), every other call of the client
  waited as long as they did, and queued calls behind them longer still;
* a call whose attempts hang takes about 4 × 10 s; a throttled one waits up to 7 s between its
  attempts; a managed batch whose items stay unprocessed waits up to 71 s between its 8 rounds;
* a model write whose outcome stays unknown is followed by a consistent read, a call of its own
  with its own retries and `total_timeout`;
* a transaction canceled because one of its operations was throttled was retried after
  `base_delay` (50 ms), as a conflict, at a conflict's cost in the retry budget: 0033's longer
  backoff applied only to `ThrottlingException` and `ProvisionedThroughputExceededException`.

## Decision

* A wait for a `max_connections` slot ends after the attempt's `timeout` when no earlier deadline
  ends it. A first attempt that gets no slot raises a retryable `TransportError` that sent
  nothing; a retry that gets none ends the call with the error it retried (`request.gave_up` with
  `reason="max_connections"`). A saturated client then fails calls within `timeout` instead of
  holding them, so a call without `total_timeout` takes at most about
  `max_attempts × 2 × timeout` plus delays.
* A retryable canceled transaction one of whose operations failed with `ThrottlingError` or
  `ProvisionedThroughputExceeded` backs off as after throttling (`throttle_base_delay`,
  `throttle_max_delay`) and takes a throttling retry's 5 tokens; one canceled by conflicts only
  keeps `base_delay`.
* `total_timeout` stays `None` by default. A default limit would bound web requests, but it
  would also end managed batches and long imports, which are one call each, with items reported
  unprocessed. The guides show the limits each default gives (errors-and-retries guide,
  "Timeouts") and recommend `total_timeout` (with a shorter `timeout`) for latency-bound paths.
* A settlement read keeps a `total_timeout` of its own: a read within what is left of the write's
  limit would never run after the limit ended the write, which is when an outcome is most often
  unknown. A model write that settles can take up to twice `total_timeout`, which the guides say.

## Consequences

* Calls of a client whose slots are all taken for longer than `timeout` fail with a retryable
  `TransportError` (`sent=False`) instead of waiting. Raise `max_connections`, or lower `timeout`,
  when this happens under normal load.
* The default bounds are documented in one table, which the docs keep in step with the defaults.
