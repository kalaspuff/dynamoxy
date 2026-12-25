# 0056: A used idempotency token says neither "applied" nor "canceled"

Status: Accepted (amends [0046](0046-retried-writes-by-key-transactions-and-other-kinds.md); what it says of a
`patch()` that read its item is gone with [0057](0057-edits-write-what-changed.md), which refuses `token=` there)

## Context

ADR 0046 took it that DynamoDB keeps the `ClientRequestToken` only of a transaction that succeeded, as
the in-memory backend and MiniStack did. Measured in eu-north-1 on 2026-12-23
([docs/parity](../parity/README.md), round 7), it keeps the token of a transaction it canceled
for its condition as well:

- the identical request is evaluated again: canceled again, or applied once its condition holds;
- another request with the token gets `IdempotentParameterMismatchException` for ten minutes, though
  nothing was written.

Two things followed. dynamoxy planned a write again with the token of its own canceled transaction (a
versioned instance whose earlier write had been cut, a `patch()` that met another writer) and was refused.
And the guides read a mismatch as "this write was made": the example answered 200 for a withdrawal
that had been refused, and that nobody made.

## Options

1. **Let every canceled write move on to a token derived from the application's.** An application wants
   this: after "not enough money", the same request id should work once there is money. But a
   copy of the refused request, sent by another process or still on its way, is evaluated again under the first
   token, and is applied when its condition holds by then: twice, once under each token.
2. **A request token that includes the request's content**, so that another request is another token. A
   repeat with a new timestamp would then be applied again once another writer replaced the write id: the
   case that tokens exist for.
3. **A marker item per token**, written by the transaction: only an applied write leaves one, which is the
   exact answer. ADR 0046 left it out, since dynamoxy does not put items of its own into the application's
   table. The application can: that is the record of a request.
4. **Move on only when the canceled request can never be applied**, and say what is unknown otherwise.

## Decision

Option 4, and the guides lead with the record of option 3.

- A canceled transaction that required a version its item no longer has can never be applied: a version is
  not stored a second time. Its token is *used up*: DynamoDB refuses every other request with it, and
  the one it knows cannot succeed. The client then sends the write's next request with a token derived
  from the application's (a UUID of it and a count). A `patch()` that DynamoDB canceled does the same when
  the item no longer has the write id that its condition named. Write ids and versions still derive from
  the application's token, so that a repeat anywhere finds an applied write by its id.
- So can one that required that its item has no version yet (stored before the model had one), once the item has one
  ([#559](https://github.com/kalaspuff/dynamoxy/issues/559)). Only a writer that does not know the version and replaces the whole item, such as a `put()` of an older
  release, takes it away again. That also takes what the write made with the derived token stored in that item, though not in the others of its transaction. We accept that. An item that
  is gone does not use the token up: an older release may create it again without a version.
- The client remembers used-up tokens, not the instance, so that a loop that loads the item again after a
  `VersionConflictError` can use its token again. It goes on with the derived token for a minute: other processes
  send the application's token, whose ten minutes run since its first request at the earliest, so that a write applied
  with a derived one is protected against their repeats for nine minutes at least. It remembers the last
  10,000 such tokens; one it forgot is refused, never applied twice.
- Any other failed condition (`balance >= amount`, an item that has to exist or not) may hold later. Its
  token stays the application's: the identical request is evaluated again, and another one is refused. A
  `patch()` raises the refusal in this case rather than send another request.
- An instance without a version whose earlier write was cut may hold unique values that the write replaced, and
  its next write is guarded on them. Values can come back, so a request canceled for them is not used up. With a
  `token=`, `update()` and `delete()` read the item first and settle the earlier write, so that the first request
  sent with the token is the right one. They do not settle a write made after a cut request with that token: only
  the identical request is answered then. When the earlier write lands only after that read, the token is refused.
- Deletes store no write id. That every item is gone still answers a repeat that deletes them and asks
  for nothing else, whoever deleted them. It does not when the transaction has another operation, a condition or a
  version: the earlier one may have been refused, and another writer have deleted the items since. The instance whose
  own delete was cut is the exception it is without a token.
- A mismatch that no item's write id explains stays `IdempotentParameterMismatchError`, not
  `.retryable`. Its message says that the write may have been applied and its items written since, that it
  may have been canceled, or that the token names another write, and to read the items.
  `WriteOutcomeUnknownError` was considered: it asks for the same call again, which is right after a lost
  answer and useless here, where it is refused until the ten minutes are over. When the items cannot be read, it is
  still what is raised, since the same call can then tell.

- That a version is not stored a second time holds also for an item that is deleted and created again: versions are random
  ([0022](0022-versions-are-random-tokens.md)), not counters that start over (#441). Only the very request that stored
  a version can store it again: a late copy of a `create()` that lands after a delete, or a transaction whose token is
  used again after ten minutes. For a write to be applied twice, such a copy would have to land after the delete that canceled the write,
  after the write was made with a derived token and after a second delete, and then a late copy of the canceled
  request too, within its ten minutes. We accept that.

## Consequences

- A write that may be refused and asked for again (a payment, a reservation) belongs in a transaction
  that creates a record of the request, without a `token=`: the record is there exactly when the write
  was made. A token suits writes that are not refused, or whose caller can live with "nobody can tell".
- A repeat of a refused write that is the same request (by key, of a model without `updated_at()`) works
  as soon as its condition holds. With a timestamp it is another request.
- What a repeat gets after a version conflict depends on the process: the one that was told of the conflict goes on,
  another one gets the mismatch. Neither applies the write twice.
- A canceled transaction whose answer was lost leaves a used token that nobody was told of: the mismatch
  is the true answer then.
- Round 8 (eu-north-1, 2026-12-23) measured the rest. DynamoDB keeps the token after a cancellation for a
  `TransactionConflict` too, and `ExecuteTransaction` keeps it as `TransactWriteItems` does. The ten minutes start
  anew when the identical request is evaluated again, so a repeated refused request holds its token for longer,
  but a repeat of an applied one does not. A request refused for a table key, or as a whole, uses no token.
  Throttling was not measured. None of it changes the decision: dynamoxy moves on only after a failed condition,
  and a token that lasts longer protects for longer.
