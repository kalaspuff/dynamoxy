# 0036: Model writes that run as transactions settle their unknown outcome by write id

Status: Accepted, amended by [0055](0055-a-refusal-after-a-lost-answer-settles-nothing.md) (refusals after a lost answer) (amends [0016](0016-writes-store-a-write-id.md))

## Context

ADR 0016 settles an unknown outcome of a model write by the write id (`_wid`) the write stores in
its item, and leaves transactions out: "a transaction's token makes its retries exact". The token
makes the retries exact, but it does not settle a call whose attempts run out after one that may
have been applied: the call raises `WriteOutcomeUnknownError` (issue #290).

A model with `unique` fields writes its item and its guard items as one `TransactWriteItems`
whenever a write sets, changes or removes a unique value (`create()`, `put()`, a `save()` or
`update()` that changes one), and deletes the item with its guards in one too. So exactly the
writes where duplicates matter most (sign-ups by email, slugs) raised `WriteOutcomeUnknownError`
after a lost response followed by throttling, although they were applied, while the same faults
on other models settled.

The options were:

1. Settle by the write id in the transaction's item, with a consistent `GetItem`, as single
   writes do. A transaction is applied whole or not at all, so the item holding this write's id
   proves that its guard puts and deletes were applied too. It costs one read, only when the
   outcome is unknown.
2. Send the same transaction again with the same `ClientRequestToken` once the attempts ran out,
   within DynamoDB's 10-minute window: success means applied (now or earlier). But it repeats a
   request the retry policy just gave up on, and on the same outage it stays unknown again.

## Decision

Option 1, for every write the repository plans as a transaction:

* A model write that runs alone stores its random write id in the item also when it runs as a
  transaction with guard items (it did already). When the core reports an unknown outcome, the
  repository reads the item with strong consistency: if it holds this write's id, the call
  succeeds, runs its hooks once and emits `request.outcome_settled`, and `update()` returns the
  item as read. Otherwise the outcome stays unknown, with `WriteOutcomeUnknownError.item` the
  item as stored now.
* A delete of a model with `unique` fields (the item and its guards, one transaction) can store
  no id. When its only conditions are that the item still holds the unique values it read (no
  version, no condition of the caller), it succeeds when the consistent read finds the item
  gone: if another writer deleted it first, the delete planned again would have found nothing
  and succeeded too, and the guards went with the item either way. It returns the item it read,
  as transaction deletes do. A delete that checks a version or a condition stays unknown: the
  item that is gone cannot tell whether that held.
* Operations of `client.transaction()` that put or update a model item store a write id too,
  derived from the transaction's client request token and the operation's position (the token
  the application gives, or a random one per transaction), like the versions of ADR 0022: the
  transaction planned again with the same idempotency token sends the same request, as DynamoDB
  requires. When `commit()` meets an unknown outcome, it reads those items with strong
  consistency, one by one, until one holds its id: then the whole transaction was applied, every
  instance is finalized and its hooks run. A transaction that only deletes and checks, or whose
  models store no id (`write_ids=False`), stays unknown.
* A fix of `repair_unique()` writes guard items only. It is idempotent, so its unknown outcome
  settles when a consistent read finds the guard item as the fix leaves it (created for, or given
  to, the item that holds the value, or deleted).

## Consequences

* `create()`, `put()`, `save()` and `update()` of models with `unique` fields, their deletes
  without a version or condition, and `client.transaction()` commits with model puts or updates
  succeed after a lost response whose retries ran out, instead of raising
  `WriteOutcomeUnknownError`. The stateful property tests require it.
* Items written by `client.transaction()` now hold a `_wid` (ADR 0016's consequences on the
  attribute apply); a batch write still stores none. An application that sends a transaction
  again with the same token more than ten minutes later gets it applied again by DynamoDB, with
  the same ids: a later unknown outcome of it may then be settled by the ids of the first.
* Deletes of models without `unique` fields, which are single `DeleteItem` calls, keep ADR 0016's
  behaviour (unknown when no answer came).
