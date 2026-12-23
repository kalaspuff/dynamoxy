# 0038: Retry clock skew, concurrent-operation limits and replicated write conflicts; keep throttling reasons

Status: Accepted (amends [0002](0002-aws-sdk-transport-own-retries.md)'s retry classification and [0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md)), amended by [0043](0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md) (`retryable` of a clock skew error its retry did not fix) and [0051](0051-conflicts-take-nothing-from-the-retry-budget.md) (conflicts take no tokens)

## Context

dynamoxy classifies every DynamoDB error code in one place (`ErrorKind`), and the
classification decides whether a call retries and which exception it raises. Issue #184 found
four cases where a call failed although a retry would succeed, or dropped what the caller needed:

* **Clock skew.** SigV4 refuses a request signed more than five minutes away from DynamoDB's
  clock (`InvalidSignatureException: Signature expired: ...`). It was access denied, never
  retried, and `AccessDeniedError` told users to fix IAM. The AWS SDK measures the skew from
  every response's `Date` header and signs later requests with the corrected time, so the next
  attempt succeeds.
* **`LimitExceededException`** was never retried. DynamoDB sends it for too many control-plane
  operations at once (a retry seconds later succeeds; the SDKs count it as throttling), but also
  for one online index at a time per table (minutes: `ensure_tables()` already waits for each
  index) and for quotas (tables per account, tags), which no retry fixes.
* **`ReplicatedWriteConflictException`** (global tables with multi-Region strong consistency) was
  `Other` and never retried, although nothing was applied and AWS says it can be retried.
* **Throttling reasons** (`ThrottlingReasons`: which limit of which table or index) were dropped,
  though they tell a hot key from an index or a table at its capacity.

## Decision

* `ErrorKind::ClockSkew`: an `InvalidSignatureException` whose message starts with `Signature
  expired` or `Signature not yet current`, `RequestTimeTooSkewed`, and, in the AWS adapter, a
  signature error (`InvalidSignatureException`, `SignatureDoesNotMatch`, `AuthFailure`,
  `RequestTimeTooSkewed`) whose response's `Date` is more than five minutes from the local clock,
  what SigV4 accepts. The SDK's list also has `AccessDeniedException`, and its threshold is four
  minutes; both are left out here: the local clock stays off after the SDK corrects its own, so
  an IAM denial, or a wrong key on a host 4 to 5 minutes off, would read as skew on every call. Such an attempt is retried once,
  at once (no backoff: the SDK already corrected its clock), and takes a non-throttling retry's
  14 tokens from the budget; a second one in the same call ends it. Python raises the new
  `ClockSkewError` (a `ServiceError`, not an `AccessDeniedError`: the fix is the clock, not IAM),
  whose message says to synchronize the clock. Other signature errors stay `AccessDeniedError`.
* `LimitExceededException` stays `LimitExceededError`, and is retryable when its message says
  operations run at once (`simultaneous` or `concurrent`, without `index`): with throttling's
  backoff (`throttle_base_delay`, `throttle_max_delay`) and a throttling retry's 5 tokens, as the
  SDKs count it. It is not counted as a throttle (`.throttles`, `request.throttled`), which stay
  about capacity. One index at a time and quotas are not retried.
* `ErrorKind::ReplicatedWriteConflict`, raised as the new `ReplicatedWriteConflictError`: retryable
  like a transaction conflict (`base_delay` backoff, 14 tokens). It applied nothing, so it is not
  an outcome that may have been applied: writes that must not be sent twice are retried after it,
  and it settles nothing about an earlier attempt.
* Throttling errors keep `ThrottlingReasons` (`ServiceError::throttling_reasons`, from the SDK's
  modeled `ProvisionedThroughputExceededException`, `ThrottlingException` and
  `RequestLimitExceeded`): Python's `ThrottlingError.reasons` is a tuple of
  `dynamoxy.ThrottlingReason(reason, resource)`, the message ends with the reason codes,
  `request.throttled` events carry them with the table or index ARN in a `reasons` field, and
  OpenTelemetry spans of failed calls in `dynamoxy.throttling_reasons`. Reason codes and ARNs are
  not payload (no keys or values).
* The in-memory backend's faults can carry throttling reasons
  (`testing.inject_fault(..., throttling_reasons=[...])`); the other cases are injected by code
  and message.

## Consequences

* A host whose clock drifted loses one round trip per call until it is fixed, instead of
  failing every call, and the error that remains names the clock.
* Control-plane bursts (deploys that create many tables) finish instead of failing; table
  changes that wait minutes still fail at once, as before.
* MRSC writes survive conflicts between Regions without the caller retrying, and never leave an
  unknown outcome for them.
* Code that caught `AccessDeniedError` for an expired signature, or `ServiceError` for a
  replicated write conflict, now gets `ClockSkewError` or `ReplicatedWriteConflictError` (both
  `ServiceError`s).
