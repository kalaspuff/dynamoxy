# 0054: An error of an after hook is not the write's

Status: Accepted

## Context

`after_save`, `after_update` and `after_delete` hooks run once DynamoDB has applied the write, and an
`after_load` hook runs on the item an update by key returns. What such a hook raised reached the
caller as it was. When the hook made a call of its own (an audit record, a counter) that could not
connect, `update()` raised that `TransportError`, `.retryable` and all: the caller made the update again,
as [0053](0053-an-unknown-outcome-is-no-transport-error.md) says one may, and applied it twice. A
hook's `ConditionalCheckFailedError` read as "nothing was written", its `ValidationError` as the caller's
bad input.

## Decision

* A dynamoxy error of a hook that runs after a write reaches the caller as `AfterHookError`, a
  `DynamoxyError` of its own that is never `.retryable`. Its message says that the write was applied and
  which hook failed; `.hook`, `.function`, `.model` and `.key` name them, and `.error` (also
  `__cause__`) is the hook's error. An application's subclasses of dynamoxy's errors are wrapped too: they are
  caught by the same `except` clauses.
* Every write goes through it, since `HookRegistry` raises it: single writes, `patch()`, writes with a token,
  transactions, managed batches, batch writers and `rewrite()`. `rewrite()` judges it by `.error`:
  throttling or a lost connection in a hook ends the rewrite, as in a save.
* Other exceptions of a hook pass through as they are. No handler of dynamoxy's errors takes them
  for the write's, and an application that raises its own class in a hook wants to catch it.
* `before_*` hooks and `after_load` hooks of reads keep raising their errors as they are: nothing was
  written. So does an `after_load` hook on the item that an earlier, cut write of the instance left,
  while the call's own write is yet to be made on it, and one on the item an empty `patch()` found.
* Hooks still run in order and stop at the first that fails, and the instance holds what was written.

## Alternatives

* **Leave the error and add a note** (`add_note()`): code reads the class and `.retryable`, not notes.
* **Set `.retryable` to `False` on the hook's error**: `except TransportError` and
  `except ConditionalCheckFailedError` still take it for the write's.
* **Log the error and return**: a hook that publishes or audits would fail without its caller knowing.
* **`WriteOutcomeUnknownError`**: the outcome is known, and its answer (repeat with the token) makes nothing better.
* **Wrap every exception**: breaks applications that catch their own classes, for no gain in safety.

## Consequences

* `except TransportError` around a write no longer catches a hook's. A handler that answers a 503 by
  `.retryable` lets it through as a 500, which is right: the write is done, and the hook's work is not.
* Work that must happen with the write belongs in its transaction, or in a stream's consumer, not in an
  after hook.
* Middleware is not covered: one that makes a call after `call_next` raises that call's error as its own.
