# 0055: A refusal after a lost answer settles nothing

Status: Accepted (amends [0044](0044-call-deadlines.md), [0036](0036-model-transactions-settle-by-write-id.md))

## Context

When an attempt of a write may have been applied and a later one is throttled, times out or is refused for
the clock, the outcome is unknown: the call settles it by the write id, or raises
`WriteOutcomeUnknownError`. Every other error of the later attempt was raised as the write's. But an
`AccessDeniedError` because the token expired between two attempts says nothing about the first attempt.
The write read as refused, no `request.outcome_unknown` was emitted, and nothing stayed pending on the instance.

## Decision

After an attempt of an item write, a transaction or a PartiQL write that may have been applied, an error of a
later one ends the call as the write's only when it tells about the earlier one:

* `IdempotentParameterMismatchException` and `TransactionCanceledException`: DynamoDB would have answered a
  transaction that was applied with its result, by its token.
* `ValidationException` of a put, a delete or a transaction: the request is invalid as it is, and was before.
* A failed condition and a PartiQL `DuplicateItem` may be the earlier attempt's doing, and are unknown
  outcomes with their item, as before.

Every other error settles nothing: expired or refused credentials, permissions, the clock, a missing table,
limits, a full item collection, and codes dynamoxy does not know. So does the `ValidationException` of an
update or a PartiQL statement, which may be about the item as another writer left it (a path that is gone, an
operand of another type). The write settles by its write id, or raises `WriteOutcomeUnknownError` with the
refusal in its message. `CreateTable`, `DeleteTable`, `UpdateTable` and `UpdateTimeToLive` describe the table after
any of these.

An update without actions whose condition requires the item (`patch(key, {})`) writes nothing, so its
outcome is never unknown: it raises the last attempt's error, as a read does. Nor is that of a transaction
that only checks conditions.

## Consequences

* An item write or a transaction is reported as refused when the refusal shows that no earlier attempt
  applied it.
* Batch writes, tags and point-in-time recovery settings still raise the refusal, although an earlier
  attempt may have been applied: they are sent again as they are, and apply once however often that is.
* A first attempt that was refused raises its error as before; so do refusals after attempts that sent
  nothing (a failed connection) or were themselves answered.
* With credentials that stay refused, the settling read is refused too: the call raises
  `WriteOutcomeUnknownError`, whose message names the refusal, and the write stays pending on its instance.
