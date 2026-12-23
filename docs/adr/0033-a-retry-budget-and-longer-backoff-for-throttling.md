# 0033: A client-wide retry budget, and a longer backoff for throttling

Status: Accepted (amends [0002](0002-aws-sdk-transport-own-retries.md)), amended by [0038](0038-classify-clock-skew-limits-and-replicated-write-conflicts.md), [0040](0040-how-long-a-call-takes-with-the-defaults.md), [0051](0051-conflicts-take-nothing-from-the-retry-budget.md) (conflicts take no tokens) and [0058](0058-a-batch-read-that-read-something-was-not-throttled.md) (a batch read that read some of its keys is no round and does not wait as throttled)

## Context

ADR 0002 turned the AWS SDK's retries off and gave dynamoxy its own: exponential backoff with
full jitter, `max_attempts` per call, one `base_delay`/`max_delay` for every error. Two parts of
the SDK's standard retry mode were lost with it (issue #173):

* **A retry budget.** The SDK keeps a token bucket per client (500 tokens; a retry after
  throttling takes 5, any other retry 14; a success gives one back). Without one, every call
  retries `max_attempts` times whatever happens to the others: during an outage or heavy
  throttling, a busy service multiplies its own load by up to `max_attempts`, which keeps the
  table throttled and the outage longer.
* **A longer backoff for throttling.** Throttling waited as briefly as a 5xx: with the defaults
  (0.05 s base, four attempts) a throttled call gave up after at most about 350 ms of backoff,
  too short for a partition or table at its limit. The SDK waits up to 1 s (doubling, capped at
  20 s) after throttling and 25 ms after other errors.

## Decision

* `RetryPolicy(budget=500)`: each client (in-memory clients too) has a bucket of `budget`
  tokens, shared by all its calls. A retry after throttling takes 5 tokens, any other retry 14
  (the SDK's values, which are not configurable). A call that succeeds at once gives back one
  token, and one that succeeds after retries gives back its last retry's tokens. A call that
  finds too few tokens left gives up with the error it has: `request.gave_up` with
  `reason="retry_budget"`. `budget=None` turns the budget off; a budget must hold at least
  14 tokens, one retry of any kind. Managed batches resend unprocessed items in new rounds
  without taking tokens, because DynamoDB answered those requests. A request that failed with a
  retryable error is a retry when a new round sends it again: it takes tokens like one, and a
  spent budget ends the batch's rounds (`batch.incomplete` with `reason="retry_budget"`), the
  requests left reported unprocessed.
* `RetryPolicy(throttle_base_delay=1.0, throttle_max_delay=20.0)`: the backoff after
  throttling, and between the rounds of a managed batch's unprocessed items (which are
  throttling that DynamoDB reports item by item), is the SDK's. Other errors keep `base_delay`
  and `max_delay` (0.05 s and 5 s).
* Retry classification, events per attempt and the per-attempt timeout stay as ADR 0002 decided.
  Adaptive client-side rate limiting (the SDK's `client_rate_limiter`) is left for later.

## Consequences

* An outage costs at most about `budget / 14` retries (35 by default), not `max_attempts - 1`
  per call; calls then fail at once with their first error until successes refill the budget.
  Applications that need every call retried (batch jobs against a table they alone use) pass
  `budget=None`.
* A throttled call waits longer: up to 1 + 2 + 4 seconds with four attempts (3.5 s on average)
  where it waited up to 0.35 s. Latency-bound paths cap it with `total_timeout` or
  `throttle_max_delay`. A managed batch whose items stay unprocessed waits up to about 70 s (35 s on average)
  over `batch_max_rounds=8` rounds before it reports them, unless `total_timeout` ends it sooner.
* Tests that inject throttling set the throttle delays too; `dynamoxy.testing.memory_client()`
  shortens them as it does the others.
