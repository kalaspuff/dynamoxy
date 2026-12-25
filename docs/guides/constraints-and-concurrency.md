# Constraints and concurrency

DynamoDB guarantees two things natively: primary keys are unique, and a write can be conditional
on the item's current state. dynamoxy builds the common invariants of applications on those.
They hold within one Region: on a global table, see [Global tables](deployment.md#global-tables)
for what each replication mode keeps.

## Unique values

<!-- example: setup
import asyncio
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, field, partition_key
-->

```python
class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    handle: Attr[str | None] = field(default=None, unique=True)
```

**Unique within a scope.** A unique value is unique across the model's items. To make it
unique per tenant (or per organization, per account), make a templated field of the scope and
the value unique:

```python
from dynamoxy import sort_key


class TenantUser(dynamoxy.Model, table="tenant_users"):
    tenant_id: Attr[str] = partition_key()
    user_id: Attr[str] = sort_key()
    email: Attr[str]
    # "ada@example.com" once per tenant; `email` itself is not unique.
    email_key: Attr[str] = field(
        template=dynamoxy.KeyTemplate("EMAIL#{tenant_id}#{email}", allow_separators=["email"]), unique=True
    )
```

Every write renders the field again, `update()` of `email` too (`TenantUser.email.set(...)`),
and moves its guard with it. A `#` is legal in an email address, and `allow_separators` takes it: one value of a
template may hold the separator, as the other still tells where it begins. The tenant's id may not: one with a `#` raises
`ValidationError` ([ids that people choose](patterns.md#multi-tenancy)).

**How it works.** For each unique value, dynamoxy stores a *guard item* in the same table, keyed
by the value (`pk = "_unique#User#email#ada@example.com"`; `sk = "_unique"` when the table has a
sort key). Reads of the model never return guard items: scans leave them out, reads by key find
no item at a guard's key (`get()` returns `None`, `exists()` `False`), and a query of a guard's
partition reads nothing, so no read tells whether a value is taken
([ADR 0027](../adr/0027-reads-by-key-find-the-models-own-items.md)), and every model write
refuses a partition key value that starts with `_unique#` with `ValidationError`, before any
request, so a key value from a request cannot address a guard
([ADR 0032](../adr/0032-writes-refuse-keys-of-guard-items.md)). The guard's key holds the
value as it is, so exports, backups and streams of the table carry it: keep secrets out of
unique fields. A write that sets or changes
a unique value is a transaction:

| Operation | Transaction |
| --- | --- |
| `create`/`put`/`save` with a new value | the item + `Put guard if not exists` |
| changing a value | the item + `Put new guard if not exists` + `Delete old guard` |
| removing a value (`None`) | the item + `Delete old guard` |
| `delete` | `Delete item` + `Delete guards` |

Each guard records the key of the item that owns it (`_owner`), and a guard is only deleted when
it is missing or owned by the item written. When two items hold one value, which the guards
cannot prevent for items stored before the field became unique (or written by other tools), a
write that would remove or change the value of the item that does not own the guard is refused
with `UniqueConstraintError`: its message says that the guard belongs to another item, and
`.item["_owner"]` holds that item's key. Nothing is written, and the other item keeps its guard.
If the owner holds the same value, change or delete the owner first: its writes succeed, and
once its value is gone the other item's writes do too (until then they are refused the same way,
since each of them would remove the owner's guard). If the owner is gone or
holds another value (deleted by another tool, or expired by TTL, which leaves its guards), the
guard is stale: `repair_unique(skip_duplicates=True)` deletes it (see below), and the write succeeds.

**Verifying and repairing guards.** `verify_unique()` compares a model's items with its guard
items in one consistent scan of the table, and `repair_unique()` fixes what it can:

<!-- example: setup
client = dynamoxy.testing.memory_client(tables=(User,))
await User.create(client, user_id="u1", email="ada@example.com")
-->

```python
users = client.model(User)
report = await users.verify_unique(segments=4)  # parallel scan
report.missing     # values one item holds without a guard: (.field, .value, .key)
report.orphaned    # guards their value's item does not own (.reason, .owner, .holder)
report.duplicates  # values several items hold (.keys, .owner): change the data
report.invalid     # values that cannot be unique (collections in Any fields)
repair = await users.repair_unique(report)  # or repair_unique() to scan again
repair.created     # the missing guards it created
repair.deleted     # orphaned guards it deleted, and those it gave to their value's item:
repair.reassigned
repair.skipped     # fixes whose data changed since the scan: verify again
```

Each fix is a small transaction that holds only while the data is as the scan saw it. A missing
guard is created only if it is still missing (`attribute_not_exists`) and the item still holds
the value, so a repair cannot take a value that a live writer just took. An orphaned guard,
whose owner is gone or holds another value, is deleted, or given to the one item that holds its
value, only while it and its owner are unchanged. When several items hold the value, it is deleted
and none of them gets a guard, as only you can say which one keeps the value. Guards of attributes that are no longer unique
are deleted. A fix whose conditions fail is `skipped` (the data changed since the scan: verify
again), and running a repair again changes nothing. Values that several items hold need a change of
the data (the steps are below): `repair_unique()` raises `ValueError` before writing anything, unless
`skip_duplicates=True` (or `dry_run=True`, which lists the fixes and writes nothing). Reports
hold values and keys, so do not log them. The scan reads the whole table (strong consistency,
projected to the keys, the type and unique attributes and the guards' owners) and holds it in
memory; each fix costs one transaction of two or three operations. Up to 16 fixes run at once,
but fixes that touch one item (an item with several unique values, the owner of several guards)
run one after another, since DynamoDB cancels concurrent transactions on one item.

**Adding `unique=True` to a field with stored items.** The items stored before have no guards,
so the constraint holds only for values written after the change:

1. Deploy the model with `unique=True`: new writes claim their values from then on.
2. Run `repair_unique(skip_duplicates=True)`. It deletes the stale guards that would refuse the
   next step.
3. Run `verify_unique()` and resolve its `duplicates`: change the values until one item holds
   each. Where a duplicate has an `.owner`, change or delete that item first.
4. Run `repair_unique()` until its `skipped` and `duplicates` are empty and `verify_unique().ok`
   holds.

Run steps 2 to 4 after a rename of the entity type or of a unique field's stored name
(`attribute_name=`), which changes every guard key, after imports and restores, and when other
tools wrote the table.

A taken value cancels the transaction and raises `UniqueConstraintError` (`.field`, `.value`);
nothing is written. `None` values have no guard (several items may have no handle), and
`update(user, User.handle.set(None))` removes the value and its guard. Numbers are guarded as
DynamoDB stores them: `5`, `5.0` and `Decimal("5.00")` are the same value, and a float read
back as the `Decimal` it was stored as is the same value too. Strings, numbers, binary values
and booleans can be unique; `unique=True` on a set, list, map or document field is a
`TypeError` when the model is used, and a collection stored in an `Any` field raises
`ValueError` before any write, since a guard key needs one text for the value.

A `delete()` of an item that is not stored has no guards to delete and writes nothing, unless it
has a `condition=`: then it checks the condition on the missing item, as DynamoDB does for any
delete. `users.delete("u1", condition=User.name == "Ada")` raises `ConditionalCheckFailedError`
when there is no item `u1`, and the same `tx.delete(...)` cancels its transaction.

A write of an instance whose unique values another writer changed since it was loaded reads the
stored item and writes again when nothing else of the write can have failed: `put()`, and
`save()`, `update()` and `delete()` of unversioned models, without a `condition=`. `put()`
replaces what is stored and moves the guards with it, as it promises, and `update()` and
`delete()` change or delete the item with the guards of its values as stored now. When another
writer deleted the item, they behave as for other models: `put()` and `save()` store it again,
`delete()` returns `None` and `update()` raises `ItemNotFoundError`. A transaction cannot read
again: such a write cancels it with a `ConditionalCheckFailedError` that says to `refresh()` the
instance and retry. Upserts (`update(..., upsert=True)`) of such an instance raise that error too
instead of writing again. An upsert of a loaded instance that leaves one of its unique values to
the item never creates one: when another writer deleted the item, it raises
`ConditionalCheckFailedError` (`.item` is `None`), as the item it would create lacked that value and its
guard. `create()` the instance then. An upsert that sets a unique
value and finds no item creates it only if it is still missing: when another writer created it
since the read, the upsert reads it and writes again, deleting the guard of the value it
replaces (in a transaction, it cancels with a `ConditionalCheckFailedError` that says to retry).

Such a write (`put()`, `save()`, `update()` or `delete()`) reads and writes again as long as other
writers keep changing the item, up to ten times, with a short random delay from the second time on, so that many tasks that update one
item at once all get through: concurrent changes of a unique value, and concurrent updates of a
field a key template reads (`Player.score.add(1)` with a `rank` rendered from the score), whose
plan requires the values it rendered from. When other writers still changed the item each time,
the write raises a `ConditionalCheckFailedError` that says so and to retry.

**Costs and requirements.**

- A write that sets, changes or removes a unique value is a transaction: 2x write capacity on the table (index writes are
  not doubled), plus a guard write per value set or removed (two per changed one). So are the `create()` and `delete()` of an item that has one. A `save()` or `update()` that leaves the unique values of a
  loaded instance as they are is a plain `PutItem` or `UpdateItem` at the usual price. A delete or change of an instance that was not loaded first reads the stored item to
  find the old values (one consistent read); a write of a loaded instance whose unique values
  changed meanwhile costs that read and a second transaction.
- The table's partition key must be a string attribute (guards share it).
- Batch writes are refused (they cannot be transactional). `delete_many()` deletes many items with their guards
  (below).
- `update()` must set unique fields with `set()` or `remove()`. A removed value has no guard,
  also when the field reads back its default.
- An `update()` of a unique field reads the item back, unless the instance's version was checked. When
  only that read fails, the update returns normally, and a later `save()` or `put()` of the instance
  raises `ConditionalCheckFailedError` (`VersionConflictError` with a version) until you `refresh()` it;
  without the `dynamodb:GetItem` permission you never can
  ([an instance behind its item](errors-and-retries.md#an-instance-behind-its-item)).
- Guards are skipped by repository reads; dict-level scans and exports see them (`pk` starts with
  `_unique#`).
- Only writes made by dynamoxy maintain guards. If other services write the table, they must
  follow the same protocol, or uniqueness is not guaranteed. The same holds for items stored
  before a field became `unique=True`: they have no guards.

**Deleting many items.** `delete_many()` deletes instances, keys, or what a query or scan returns, with their guards. It
packs the deletes into transactions of up to 100 operations, 50 items with one unique value each:

<!-- example: setup
users = client.model(User)
await users.create(User(user_id="u2", email="bob@example.com"))
stale_accounts = await users.scan(consistent=True).all()
-->

```python
try:
    deleted = await users.delete_many(stale_accounts)  # or keys, or users.scan().filter(...)
except dynamoxy.ItemsNotDeletedError as error:
    if error.error is not None:
        raise  # throttling, the network, a missing permission: make the same call again later
    for failed in error.failed:
        failed.error  # VersionConflictError: another writer changed .target since it was read
```

<!-- example: setup
assert await users.scan(consistent=True).all() == []
-->

- Each delete has the conditions of `delete()`: the version of an instance, the unique values, the owner of each guard. It
  is not one transaction for all: DynamoDB cancels a transaction in which one condition fails, so the items it names are
  taken out and the rest is sent again. The call raises `ItemsNotDeletedError` once every other item is deleted.
- **What to do with the report.** `.failed` has the `target`, `key` and `error` of each item that was not deleted, and
  `.deleted` counts the others. `VersionConflictError`: read the item again (`refresh()`, or run your query again) and decide
  whether it still has to go; `.error.item` is `None` when it is gone already. `UniqueConstraintError`: another item owns its
  guard (see above). An error of your `before_delete` hook: the hook kept the item. `.error` of the report itself is set
  when the call stopped early, for a reason that all items share; the items it did not try have the error `None`.
- **Making the same call again is safe**, also after an unknown outcome, a cancellation or a crash: keys whose item is gone
  count as deleted, and so do the instances that a first call which raised had deleted. An instance with a `version()` that another call deleted, or a
  first call that returned, is reported with a `VersionConflictError`. Expect some when the instances come from a global index, which may still list what is gone: skip the failures
  whose `.error` is a `ConditionalCheckFailedError` with `.item` `None`. An item whose outcome is unknown is
  reported with `WriteOutcomeUnknownError`, never as deleted; the same call again tells. `.retryable` says whether
  that can delete more.
- `before_delete` and `after_delete` hooks run for each instance, as for `delete()`. An `after_delete` hook that fails does not stop
  the others: its error is raised at the end. Items are not decoded, and keys have no instance and run no hooks.
- Up to 4 transactions run at once (`concurrency=`). Sustained throttling ends the call after at most 60 of the 500 tokens of
  the client's retry budget (more with a higher `concurrency=`), so that other calls can still retry.
- It costs what one `delete()` each costs in write units (twice that without unique values), in fewer requests: 1,000 items with one unique value take 20 requests rather
  than 1,000, and 4,000 write units either way. Keys and instances that were not loaded are read first (100 in a request). A refused
  transaction uses its write units too, and costs one more request.

[ADR 0062](../adr/0062-delete-many-items-with-their-guards.md) has the reasons and the measurements, and the single-table guide
[a recipe that deletes an item collection](single-table-design.md#deleting-an-item-collection).

**Who holds a value.** `UniqueConstraintError` says that a value is taken, not by which item. Where the answer to a duplicate is the item that is there
(a job that is queued already), read it by an index on the field, which may lag behind by a moment, or make the claim an item of your own: a
`Claim` keyed by the value, with the owner's id as a field, that is created and deleted in the transactions that create and finish the
owner. It can be read consistently, and checked with `tx.check()`.

**Case-insensitive uniqueness.** Normalize the value before it is stored, with a validator:
`email: Attr[str] = field(unique=True, validators=(str.lower,))`. Lookups by the value run the
validator too: with `by_email = GlobalIndex(partition_key=email)`,
`query(User.email.eq("Ada@Example.com"), index=User.by_email)` finds `ada@example.com`.

The validator changes the address that is stored and shown. To keep it as the person typed it, store it in a field of its
own, and make the other one unique:

<!-- example: setup
await client.table("readers").create(partition_key=("reader_id", "S"))
-->

```python
class Reader(dynamoxy.Model, table="readers"):
    reader_id: Attr[str] = partition_key()
    email: Attr[str]  # as typed
    email_key: Attr[str] = field(unique=True, validators=(str.casefold,))


readers = client.model(Reader)
await readers.create(Reader(reader_id="r1", email="Ada@Example.com", email_key="Ada@Example.com"))
await readers.update(Reader.reader_id.eq("r1"), Reader.email.set("Bo@x.io"), Reader.email_key.set("Bo@x.io"))
```

Set both in every write, best in one method of a repository. A `before_save` hook can derive the second field for `create()`, `put()`,
`save()` and `patch()`, but **an `update()` runs no `before_save` hook**: `Reader.email.set(...)` alone would leave the old address reserved, and the
new one free for others.

## Optimistic locking

Add `version: Attr[str] = dynamoxy.version()`. The version is a random token (16 hex digits),
new on every write. When an instance was loaded (read, or written by dynamoxy), `save()`,
`update()` and `delete()` of that instance add the condition `version = <loaded version>`. If
someone else wrote the item meanwhile, `VersionConflictError` is raised and nothing changes.
Since a token never repeats, this also holds when the item was replaced by a `put()` of an
instance that was not loaded, or deleted and created again: a counter would start over there,
and a stale instance would match it again
([ADR 0022](../adr/0022-versions-are-random-tokens.md)).

A version also protects an item from requests that arrive late. A `save()` that timed out may still be on its way,
and reach DynamoDB after other writes. Without a version it replaces them, and no error says so; with one it is
refused ([What an instance cannot see](errors-and-retries.md#what-an-instance-cannot-see)). And an `update()` that is made again after a
timeout counts twice without one, [when another writer wrote the item in between](errors-and-retries.md#an-update-made-again-after-another-writers).

<!-- example: new-namespace: the User of this section has a version and tags -->

<!-- example: setup
import asyncio
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, field, partition_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    tags: Attr[set[str]] = field(default_factory=set)
    version: Attr[str] = dynamoxy.version()
-->

```python
async def add_tag(users: dynamoxy.Repository[User], user_id: str, tag: str) -> User:
    for attempt in range(5):
        user = await users.get_or_raise(User.user_id.eq(user_id), consistent=True)
        user.tags = user.tags | {tag}
        try:
            return await users.save(user)
        except dynamoxy.VersionConflictError:
            await asyncio.sleep(0.01 * 2**attempt)
    raise RuntimeError("too much contention")
```

The instance methods check the version the same way: `await user.save()`, `user.update(...)`,
`user.add(...)`, `user.increment(...)` and `user.delete()` raise `VersionConflictError` for a
stale instance, and `await user.refresh()` reloads it before you re-apply the change.

Prefer atomic updates when the change does not depend on the current value:
`await users.update(User.user_id.eq(user_id), User.tags.add({tag}))` needs no read and no retry.

A version that a client sent back (an HTTP `If-Match` with the version it read) needs no read
first: condition the update by key on it.

```python
async def tag_if_unchanged(users: dynamoxy.Repository[User], user_id: str, tag: str, expected: str) -> User | None:
    try:
        return await users.update(User.user_id.eq(user_id), User.tags.add({tag}), condition=User.version == expected)
    except dynamoxy.ItemNotFoundError:
        return None  # 404
    # ConditionalCheckFailedError: answer 412 here (409 is for other conditions); its .item holds what is stored now
```

Every write gives the item a new version and `updated_at`, an update by key of a counter
included: a comment counter on an article makes the version every editor holds stale, and moves
the article in an index sorted by `updated_at`. Keep hot counters in an item of their own.

`save()` of a *new* instance (never loaded) of a versioned model fails with `VersionConflictError` if
the key exists (`create()` says `ItemAlreadyExistsError`). Use `put()` to overwrite unconditionally.

Items stored before the model had a `version()` field load with `version` `None`. Every write of
such an instance (`save()`, `update()`, `patch()`, `delete()`, `delete_many()` and those of a transaction) requires that
the item still exists without a version, and a `save()` or an update stores its first version. `VersionConflictError` says that
another writer wrote it first, or deleted it (`ItemNotFoundError` for an update of a deleted item). So adding `version()` to a model protects
its old items from the first write on. An instance that you made and never loaded names no item that could have a version, so its `update()` and
`delete()` check none, as those by key.

**Adding a `version()` to a model in use takes two deployments.** Processes that still run the older model keep an item's version as it is when they
write it, so a `save()` of a newer process does not notice their changes, and can undo them. First deploy the field, while the code changes such items by `update()`, which
stores only its own actions; deploy the code that relies on the version, a `save()` of what was read, once no process runs the older model.

Versions are not counters: to count writes, keep a counter of your own
(`User.edits.increment()`). The operations of a transaction with an idempotency token
(`client.transaction(token=...)`) derive their version tokens from the token, so that the same
transaction planned again sends the same request (see [Transactions](transactions.md)).

## Conditions as business rules

Every write of one item takes `condition=`. Typical rules:

<!-- example: setup
class Account(dynamoxy.Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal]


class Order(dynamoxy.Model, table="orders"):
    order_id: Attr[str] = partition_key()
    status: Attr[str]


class Counter(dynamoxy.Model, table="counters"):
    counter_id: Attr[str] = partition_key()
    hits: Attr[int] = field(default=0)


client = dynamoxy.testing.memory_client(tables=(User, Account, Order, Counter))
await User.create(client, user_id="u1")
await add_tag(client.model(User), "u1", "vip")
accounts, orders, counters = client.model(Account), client.model(Order), client.model(Counter)
account_id, amount, user_id, window = "a1", Decimal(30), "u1", "2026-12-15T10:00"
await Account.create(client, account_id=account_id, balance=Decimal(100))
order = await Order.create(client, order_id="o1", status="paid")
-->

```python
# Never overdraw.
await accounts.update(
    Account.account_id.eq(account_id), Account.balance.add(-amount), condition=Account.balance >= amount
)

# State machines: only move forward.
await orders.update(order, Order.status.set("shipped"), condition=Order.status == "paid")

# Rate limiting with a counter per window.
await counters.update(
    Counter.key(Counter.counter_id.eq(f"{user_id}#{window}")),
    Counter.hits.add(1),
    condition=Counter.hits.not_exists() | (Counter.hits < 100),
    upsert=True,
)
```

`ConditionalCheckFailedError.item` contains the stored item, so you can tell the user why without
another read.

## Immutable fields

`field(immutable=True)` fields cannot change once stored: `update()` actions on them raise
`ValueError`, and so do `put()`, `save()` and batch puts of a loaded instance whose value changed.
A `put()` of a new instance replaces the stored item whole, its immutable values included: use
`create()` for an item that must not exist yet.
Keys are always immutable, and so are the fields a key template uses: `update()` actions on
them raise `ValueError`, and so does every write but `create()` through a loaded instance whose key changed.

## Idempotency

- Conditional creates are naturally idempotent: create an item keyed by the request or message id
  (`ProcessedMessage(message_id=...)`) in the same transaction as the effect.
- Transactions, `update()` and `delete()` take `token=`: a retry within 10 minutes is not
  applied twice, but cannot always tell a write that was applied from one that was refused (see [transactions](transactions.md) and
  [retrying a request](errors-and-retries.md#retrying-a-request)).
- dynamoxy's own retries reuse the transaction token and never retry conditional failures.
