# 0046: Retried writes by key and transactions settle by an idempotency token; writes of one instance settle each other's

Status: Accepted (amends [0044](0044-call-deadlines.md); amended by [0056](0056-what-a-used-token-says.md): DynamoDB keeps the
token of a canceled transaction)

## Context

A web request that times out (`dynamoxy.deadline()`, `total_timeout`, a cancelled task) and is
retried is the common case in production. Since ADR 0044 an instance's `create()`, `put()`,
`save()`, `update()` or `delete()` cut after it was sent stays pending on the instance, and its
next write of the same kind settles it. Three cases were left (issue #337):

* Updates and deletes by key (`users.update(User.key("u1"), ...)`, `users.delete(key)`) have no
  instance to keep the pending write on, and a retried request usually loads a new instance
  anyway: what the first attempt kept in memory is gone.
* `client.transaction()` commits cut after they were sent: their instances were not settled by a
  later write. A transaction sent again with the same `token=` is idempotent for 10 minutes, but
  only when it is the same request: automatic timestamps (`updated_at()`) and a version loaded
  since make the repeat another request, which DynamoDB refuses with
  `IdempotentParameterMismatchError`; after 10 minutes it is applied again.
* A `save()` after a cut `update()`, or an `update()`/`delete()` after a cut `save()`, raised
  `VersionConflictError` for the instance's own write.

## Options

1. **A write id of the application's, stored in the item** (`write_id=`): the write stores it
   (or an id derived from it) in `_wid` and requires that the item does not hold it yet, so that
   a repeat fails its condition and is settled. Cheap (one write), and it works however late the
   repeat comes, but only while nothing else wrote the item: a counter that other requests
   increment meanwhile holds another id, and the repeat is applied twice, which is the case that
   matters most (payments, stock counts). Keeping several ids per item would change the stored
   format of every item.
2. **DynamoDB's `ClientRequestToken`**: the write runs as a transaction of one operation with the
   application's token. DynamoDB applies a token once for 10 minutes whatever other writers do
   meanwhile, and answers a repeat while the first is in flight with
   `TransactionInProgressException` (retried). It costs twice the write units, returns no item
   (an update by key reads it back), and only an identical request is answered as the same.
3. **An error that tells the application to re-read** (a specific `RetriedWriteError`): honest,
   but it leaves the hard part (was my increment applied?) to every application, which is what
   the issue asks dynamoxy to stop doing.
4. **A marker item per token** in the table (written in the same transaction): exact for any
   time, but it puts foreign items into the application's table, which scans, exports and
   key schemas of other types (number partition keys) do not expect.

## Decision

Option 2, with option 1's write id as the settlement of what DynamoDB answers differently, and
the instance's pending writes of ADR 0044 extended to transactions and to writes of other kinds.

* `repository.update(target, ..., token=...)` and `repository.delete(target, token=...)` (also
  `instance.update(..., token=)` and `instance.delete(token=)`) take an idempotency key of the
  application's, 1 to 36 characters, such as the id of the request that asked for the write. The
  write runs as `client.transaction(token=token)` with that one operation: a failed condition
  raises the error the write alone raises (`ItemNotFoundError`, `VersionConflictError`,
  `ConditionalCheckFailedError`, `UniqueConstraintError`); an update by key reads the item back
  (consistently) and returns it, raising `ItemNotFoundError` when another writer deleted it
  since, and `WriteOutcomeUnknownError` when the read fails, as does the update of an instance whose
  item it reads back (of a model without a version); a delete returns `None`, since a transaction returns no item. Like any transaction, it
  does not plan again when another writer changes the unique values it read: its condition fails,
  and the caller retries. `create()`, `put()` and `save()` take no token: an instance's own
  pending writes settle them, a `create()` is idempotent by its condition, and a transaction with
  a token is there for the rest.
* A transaction with a token settles a repeat that DynamoDB does not answer as the same request.
  Its writes store ids derived from the token and their position (ADR 0036), and its puts and
  updates also require that the item does not hold that id yet:
  * `IdempotentParameterMismatchError`: the transaction succeeds when an item it puts or updates
    holds the id the token derives for it (read consistently), or, for a transaction of deletes
    only, when every item it deletes is gone (none with a version or a condition of the caller's, unless
    the instance's own delete was cut: ADR 0056). Otherwise the error stands: the token was used for
    another write, the items were written since, or the earlier transaction was canceled, and
    nothing tells which (ADR 0056).
  * A cancellation whose failed condition returned an item that holds the id this transaction
    derived for it (a repeat after the 10 minutes, when nothing wrote the item since): the
    transaction succeeds.
  * Settled, its instances become their items as stored now (an instance whose item no longer
    holds its id forgets its stored copy, but for an `update(token=)`, which answers with the item
    as stored now) and its `after_*` hooks run. They are never evaluated on what the instance held:
    a retry may hold an older copy than the one the first attempt changed, and would carry the
    item's version with values that are not the item's. A repeat answered as the same request
    returns as applied, as before.
* The request of a transaction with a token names no pending writes of its instances: its repeat, whose
  instance has others, or none as it was read again, must be the same request. An update in it
  of an instance with pending updates reads the item before the transaction is sent, and raises
  `ConditionalCheckFailedError` when one of them left it, which `update(token=)` settles. One that
  lands between that read and the commit is not seen.
* A transaction whose commit is cut once its request may have been sent (cancelled, or
  `WriteOutcomeUnknownError` that its write ids did not settle) keeps each instance's write
  pending on the instance, as a write alone does; so does one cancelled after it was applied, while
  it reads its items back or runs its `after_*` hooks. An error of such a hook, or of loading the item
  (an `after_load` hook, a value that does not decode), does not: it tells the
  caller that the write was made, so nothing stays pending, and the same call again is another
  write (alone and in a transaction, with a version or without). The instance's next write settles it by the
  rules of ADR 0044. A commit that succeeds clears its instances' pending writes,
  but for one with a token: it may be a repeat, which writes nothing, and writes cut after its first
  attempt may be stored on top of it. The others stay pending then, and so does one that the call
  settled and whose item is still stored.
* Writes of an instance settle each other's, whatever their kind (the latest pending write that
  left the item as it is now):
  * a `create()`, `put()` or `save()` that finds a pending `update()` applied makes the instance
    what the update's answer would have made it (the item it left) with the fields changed since
    the update was called on top, and writes that on the version the update stored (a `create()`
    only over the update's item). A `put()` (and a `save()` of a model without a version) of an
    instance with pending updates requires that the item holds none of their write ids, so that
    it settles them rather than replace what an update did with values that never saw it;
  * an `update()` that finds a pending `create()`/`put()`/`save()` applied applies on that item;
  * a `delete()` that finds a pending write applied is made again on that item.
  A call that asks for what the pending write did (the same `update()`; a `create()`, `put()` or
  `save()` of the values the instance held then, with the same condition) returns, and leaves the
  other pending writes pending, since they may still land. (The first version wrote a conditional
  `save()` again, whose condition its own first attempt had made false.)
  Generally, settling a pending write makes the instance what that write's answer would have
  made it, with the fields changed since it was called on top; for a `put()`/`save()` of the
  values the instance still holds, that is the instance's values, as ADR 0044 had it. A settling
  write that is cut in turn counts as called with the instance as it was before the call, which
  it is restored to. Until the new write answers the instance stays as it was, and a cut leaves
  both pending. The request of a cut write may still be on its way, and be applied on the item an
  earlier pending write left just before the settling write: that one then fails its condition,
  and the instance is put back as it was and settles the write that landed instead. A
  write after a cut `delete()` is not settled: the item is gone, and the write fails or succeeds
  as it would had the delete answered.
* An `update(token=)` or `delete(token=)` of an instance settles its pending writes as the
  write without a token does: when its transaction is canceled on the item a pending write left,
  the instance becomes what that write's answer would have made it, and the same update returns,
  another one or the delete is made again on that item with a token derived from it (ADR 0056); a delete that finds
  the item gone after a cut delete returns as deleted. (The first version raised
  `VersionConflictError` for the instance's own write; the second sent the token of its
  canceled transaction again, which DynamoDB refuses.)
* An instance never carries a version, or passes for up to date, with values that it neither read nor
  computed from what is stored. When dynamoxy knows that a write of the instance was applied and
  cannot read its item back, the instance is behind it (`ModelState.behind`), and so is one that
  an update answers with, evaluated on the item its plan read, and one whose update left an item that
  does not load (an `after_load` hook that raises, a value that does not decode). An update of such an
  instance is never evaluated on its values, also when its version is the item's. Until it is read again, deleted, or a
  write of it answers with the item, it refuses every write of the whole item: `save()`, `put()`,
  batch puts, and the puts and saves of a transaction. The error is a `ConditionalCheckFailedError`,
  with a version a `VersionConflictError`: what a conflict raises, so that a handler that refreshes
  and tries again handles it, though nothing was sent. `create()`, which replaces nothing, and
  `update()` are not refused. Only a caller that was told that the write was applied leaves an
  instance behind: one that was cut stays pending, which is enough to settle it. An instance that
  holds only the fields a projection read stays so until a write answers. The answer of a write that was planned
  before the instance fell behind (`ModelState.fell`) does not end it: that write may be the older one. An update answered while
  the instance is behind makes it fall behind anew, so that an older item, of a write or a `refresh()` under way, does not end it either.
  *Alternative*: a `save()` that reads the item first and puts the fields the application changed on
  top. It was built and taken out again: it needs to know what the instance was loaded with, through
  cut writes and hooks, and each case missed is a lost change, for a failure that is rare and whose
  caller has usually just been told of it. One rule for every write of the whole item is also easier
  to explain than one for `save()` and another for batch puts.
* The call that settles a pending write and writes again on top of it runs its `before_*`
  hooks once, before the write that found the earlier one, as it runs its `after_*` hooks once
  (one call, one run of each hook; the first version ran the `before_*` hooks again for the
  write on top, and a hook that counts or appends stored its change twice).
* Tasks may share an instance. The answer of a write ends the pending writes that it was planned with, and
  not one that was cut meanwhile: that one stays pending, or its call made again would apply it twice. (The first
  version forgot it.) An answer that comes late may give the instance an older item. For a model with a version, values and version therefore stay together: a
  put or save that is answered after another task's read or update leaves the instance as that made it, and behind its item. A write is made
  on top of an earlier cut one only while the instance holds what it held when that one was made, or that one's own
  item; otherwise it is a version conflict. The same call made again still settles. A `refresh()` reads again
  (up to 10 times) when another task wrote the instance meanwhile, and what is assigned after it is compared with what it read. Of two updates
  that were both cut and applied, only the later one can be recognized by the item: a token is for that.
* The answers of updates of a shared instance without a version (#484). One that comes after another write of the instance was answered is
  compared with what the instance was planned from and holds now. It is taken as it is when it holds what changed since: it is the newer item.
  Otherwise the instance takes over only the attributes that this update set. (The first version took every answer whole, so that the answer that
  came last could be of the older item, and a `save()` undid an answered update.) When both changed one attribute to
  different values, their order is unknown, and the instance is behind its item. `updated_at()`, the write id and rendered
  attributes do not count, as every update sets them. The late answer of a `save()` is not compared: without a version, a save and another write at once are
  two writers, of which the last one wins in the table as well.
* What an update stores is only what it sets, so when a `put()` or `save()` finds a cut update applied, two kinds of values are put on top of the
  item it left: those assigned since the update was called, and those assigned before it that differ from the item the instance was
  read as. (The first version compared with the values at the call only: what was assigned before a cut update was dropped, and `save()`
  answered as if it had stored it.) An update can also change a part of a value that was assigned or changed in place before it (a member of a map, an
  element, an `add()` to a number): the instance shows one change, the item holds the other, and nothing tells what both make. The `save()` is
  refused then, with nothing changed, until a `refresh()`. Merging them was not tried: it would need a rule for every action. With a version it is
  also refused, as a conflict, when the instance was never loaded and holds assigned values: they were not made from the item that the update found. What a read or another task's answer gave the instance since is no change of the application's, and
  is not put on top: it would take back what the update did. Without a version, nothing tells then whether the instance's values or the
  item found are newer, so the instance is behind its item and the write is refused. For the same reason a call that is cut puts the
  instance back as it was only while no other task's answer has come. (An answered write was lost in each of these cases before; a soak of
  tasks that share instances, `run_shared` in `tests/hostile_workload.py`, found them.)
* A put of an instance (`create()`, `put()`, `save()`, alone or in a transaction) stores what the instance holds once its item is
  prepared, which is after its `before_save` hooks and the steps before it. When another task's answer or read replaced meanwhile what
  the application had assigned before the call, the put is refused before anything is sent, and the instance is behind its item: the put was answered before,
  and stored nothing of the assignment. A value that a hook or a task assigned since is stored. An update still replaces what is assigned and not
  being saved ([#505](https://github.com/kalaspuff/dynamoxy/issues/505)).
* A cut write carries what the cut updates before it had set (`_WritePlan.settled`): the item shows only the last write, and a `save()`
  that settles that one must not take the values that the instance still holds from before the others for changes. Whether an update that another
  task made at the same time came before the last one, nothing tells, unless it was pending already when that one was planned: a `save()` that would
  store an older value of what it set is refused. `tests/integration/test_every_sequence.py` compares all sequences of calls on one instance with a plain model of the item.
* "The fields changed since it was called" compare with a deep copy of the instance's fields
  taken when the write is kept pending, not on every call. A write alone keeps references to the
  values it was called with (cheap) and copies, as its call ends, the value it was called with
  for a field assigned while it was in flight (another task that shares the instance, a
  `before_*` hook), so that the assignment counts as a change since, and the current value for
  the others; a list, set or dict changed in place while the write was in flight counts as part
  of the write. A write of a transaction copies them when it is planned, since the application
  may change the instance before the commit. Copying on every write cost 140-220 µs per write of
  a model with large lists and maps (9-25% of the write on the in-memory backend).

## Consequences

* A web handler makes its writes safe to retry by passing the request's idempotency key (an
  `Idempotency-Key` header, a message id) as `token=` to updates and deletes by key and to
  `client.transaction()`. Within 10 minutes a retry is never applied twice, whatever other
  writers did meanwhile; after that, only while nothing else wrote the items.
* A retry within 10 minutes after another writer wrote the item, whose request differs (models
  with `updated_at()`), raises `IdempotentParameterMismatchError`: dynamoxy cannot show from the item
  that the write was applied. A retry after a canceled attempt raises it too, since DynamoDB keeps that
  token as well, so that it does not mean "done": the application reads its items, or keeps a
  record of each request (ADR 0056).
* A token names one write or one transaction, as DynamoDB's `ClientRequestToken` does: a
  second, different write with it raises `IdempotentParameterMismatchError` and is not applied.
  The guides tell handlers with several writes to put them in one transaction or derive one
  token per write. Deriving
  the request token from the key and the item was left out: two writes of one item in a request
  would still collide, and the token the application passes would not be the one DynamoDB sees.
* A `put()` (or unversioned `save()`) in a transaction of an instance with a pending update
  requires the same as alone, that the item holds none of the update's write ids: a transaction
  settles nothing, so it is canceled (`TransactionCanceledError`) rather than replace what the
  update did; the instance's next write alone settles the update, and a consistent `refresh()`, after which
  the instance holds what its cut writes did, ends its pending writes.
* Token writes cost twice the write units, and an update by key one strongly consistent read.
* Retrying an instance's writes in any order no longer fails on its own earlier write; only a
  write that another writer's write followed still raises its conflict.
* An instance keeps its last 20 pending writes (four before 0.9.1). One that forgets a cut `update()` would apply it
  twice when it is made again, or take it back with a put, and without a version nothing tells (#441). So an instance whose list is
  full, with an update as its oldest entry, refuses the next `create()`, `put()`, `save()`, `update()` or `patch()`
  before it is sent, until a consistent `refresh()`: a `ConditionalCheckFailedError`, with a version a `VersionConflictError`.
  Not another attempt of a pending write with its token, which is that write, nor a `delete()`: these do not
  push the update out when they are cut. Nor a batch put, which replaces the item by intent, whatever the pending writes did,
  and leaves them pending. The latest delete is kept beyond the 20, so that the same delete made again is settled.
  A consistent `refresh()` that finds no item drops the updates of a full list, as none of them left one. A forgotten put or save stored what the instance held, and does no harm without
  a version. *Alternatives*: refusing after four, which fails a loop that tries again through a short outage; and an unlimited list,
  which holds two copies of the item for each attempt for as long as an outage lasts.
* Left as they are, since no client can close them (#441); the guide on errors and retries says what prevents them. A cut
  request that arrives after later writes of a model without a version is not refused, and DynamoDB has no way to call it
  back. A cut update that lands between the read and the commit of a transaction with a token is applied beside it: a condition that
  names it would make the repeat another request. And `delete(token=)` made again, when the first was never applied,
  deletes the item as it is now, as every delete does; refusing it would break the retry that the token is for.
