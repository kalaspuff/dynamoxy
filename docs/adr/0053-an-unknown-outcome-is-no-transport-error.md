# 0053: A write with an unknown outcome is no transport error

Status: Accepted (amends [0044](0044-call-deadlines.md))

## Context

`WriteOutcomeUnknownError` was a subclass of `TransportError`, since a lost connection or a timeout is
what usually causes it. They ask for opposite answers. After a `TransportError` nothing was applied, or
applying it again is safe: it is `.retryable`, and a web handler answers a 503. A
`WriteOutcomeUnknownError` says that a write may have been applied: trying an increment again may
apply it twice, and a 503 tells the caller that nothing happened.

A handler that catches `TransportError` to try again caught both, unless it looked at `.retryable` or
named the subclass first. The error was not always about the transport either: a 5xx, a condition that
fails after a lost answer and throttling after one raise it too.

## Decision

* `WriteOutcomeUnknownError` derives from `DynamoxyError`. `.item`, `.operation`, `.message`,
  `.retryable` (`False`), the call's costs (`.attempts`, ...) and the message stay.
* No common base class and no deprecation, for the reasons of
  [0052](0052-a-stored-item-that-does-not-decode-is-no-validation-error.md).
* `ConditionalCheckFailedError` and `ServiceError` keep their subclasses: a taken unique value *is* a failed
  condition, and what is right for the base class is right for them, only less specific.
* The guides' handlers answer it with a 504 that says the outcome is open and how to close it: repeat
  the call with the same token, or read. They answer a 503 by `.retryable`, not by naming classes.

## Consequences

* `except TransportError` means that the call can be made again. Code that wants both names both.
* dynamoxy itself never relied on the subclass: settling, transactions and `repair_unique()` name
  the error, `rewrite()` still ends at one with a cursor before the item, managed batches never raise
  it (their puts and deletes are sent again), and the core decides what to retry before the error exists.
  Telemetry's `error.type` names the class, as before.
