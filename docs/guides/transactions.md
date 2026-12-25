# Transactions

`TransactWriteItems` applies up to 100 writes and checks atomically: all of them or none. dynamoxy
wraps it so that model writes inside a transaction behave exactly like repository writes.

<!-- example: setup
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class Customer(dynamoxy.Model, table="customers"):
    customer_id: Attr[str] = partition_key()
    name: Attr[str]
    version: Attr[str] = dynamoxy.version()


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()
    total: Attr[Decimal]


class Account(dynamoxy.Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal]


class Inventory(dynamoxy.Model, table="inventory"):
    sku: Attr[str] = partition_key()
    stock: Attr[int]


class Cart(dynamoxy.Model, table="carts"):
    cart_id: Attr[str] = partition_key()


class Coupon(dynamoxy.Model, table="coupons"):
    code: Attr[str] = partition_key()
    redeemed: Attr[bool] = field(default=False)


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()


client = dynamoxy.testing.memory_client(tables=(Customer, Order, Account, Inventory, Cart, Coupon, User))
customer = await Customer.create(client, customer_id="c1", name="Ada")
customer.name = "Ada Lovelace"
account = await Account.create(client, account_id="a1", balance=Decimal(100))
await Inventory.create(client, sku="sku-1", stock=3)
cart = await Cart.create(client, cart_id="cart-1")
code = "WELCOME"
await Coupon.create(client, code=code)
order = Order(customer_id="c1", order_id="o1", total=Decimal(40))
-->

```python
async with client.transaction() as tx:
    tx.create(order)                                   # fails the transaction if the key exists
    tx.save(customer)                                  # optimistic locking
    tx.update(account, Account.balance.add(-order.total), condition=Account.balance >= order.total)
    tx.update(Inventory.sku.eq("sku-1"), Inventory.stock.add(-1))
    tx.delete(cart)
    tx.check(Coupon, Coupon.code.eq(code), Coupon.redeemed == False)  # noqa: E712 - an expression
```

A key of several fields is a tuple in every step by key: `tx.check(Order, (Order.customer_id.eq("c1"), Order.order_id.eq("o1")), ...)`.

The transaction commits when the block ends without an exception; an exception in the block
discards it. Without the block, call `await tx.commit()`. Registering an operation does no I/O:
validation, hooks and planning run at commit, in order.

## Operations

| Method | Operation |
| --- | --- |
| `create(item, condition=)` | put that fails if the key exists |
| `put(item, condition=)` | put |
| `save(item, condition=)` | put with the version check |
| `update(instance_or_key, *actions, condition=, model=, upsert=)` | update (`model=` for a key without key values, unless the actions name model attributes) |
| `delete(instance_or_key, condition=, model=)` | delete (`model=` for a key without key values) |
| `check(Model, key, condition)` | condition check without a write |
| `put_item(table, item)`, `update_item(table, key, *actions)`, `delete_item(table, key)`, `check_item(table, key, condition)` | dict-level operations on logical table names |

Unique guards, versions, timestamps and derived keys are included automatically. Guard items
count toward the 100-operation limit, which dynamoxy checks before sending.

## After the commit

Instances you wrote are updated: created and saved instances get their automatic fields, and
updated instances are refreshed. An instance whose version the update checked (a loaded
instance of a versioned model) applies the update to the item as it was loaded (with the same
evaluator the in-memory DynamoDB uses), so `account.balance` is the new balance without another
read: the version proves that nobody wrote the item in between. Other updated instances (of
models without a version, or never loaded) read their item after the commit, one consistent
`GetItem` each, since other clients may have written it between your read and the commit: the
instance then holds what is stored, and a later `save()` of a versioned one cannot replace
values it never saw. The commit succeeded either way, so `commit()` does not raise for this (but for an item that does not decode, an
`ItemDecodeError` that says that the update was applied): if that read fails or the item is gone, the instance forgets its stored copy, as if it had not been
loaded. After a read that failed it holds values from before the commit, so that `save()`, `put()`, a batch
put, or a put or save in another transaction raises `ConditionalCheckFailedError`, or
`VersionConflictError` for a model with a version, until you `refresh()` it
([an instance behind its item](errors-and-retries.md#an-instance-behind-its-item)).

Every instance is updated before the first `after_*` hook runs. When the commit is cancelled
after DynamoDB applied it (`asyncio.timeout()`, a cancelled request), the instances are final
all the same: an instance whose read was cut forgets its stored copy, and so do the ones after
it, which are not read; the `after_*` hooks that had not run yet do not run. The writes stay
pending on their instances, so that the same `update()` made again is not applied twice (a model with `write_ids=False` cannot tell, nor can one without a `version()`
[once another writer wrote the item](errors-and-retries.md#an-update-made-again-after-another-writers): give all attempts one `token=`). A commit cancelled
(or failing in a `before_*` hook) while it plans, before it sends its request, can be committed
again: nothing was written. One cancelled later (waiting for a connection slot, or after its
request left) raises "committed already": commit a new transaction, with the same `token=` to
make it the same request. [Cancellation](errors-and-retries.md#cancellation) says what a cancelled write leaves.

A transaction writes each instance through the repository it is bound to (when it uses the
transaction's client), so instances stay bound to the repository that read them:
`await account.save()` after the commit still goes through your `AccountRepository`.

Update hooks (`before_update`/`after_update`) run for updates of instances, like save and delete
hooks for theirs. `after_*` hooks run once the transaction is committed: a dynamoxy error of one
raises `AfterHookError`, not `.retryable`, and the transaction was applied.

## When a transaction is canceled

```python
try:
    async with client.transaction() as tx:
        ...
except dynamoxy.TransactionCanceledError as error:
    for reason in error.cancellation_reasons:
        print(reason.index, reason.operation, reason.code, reason.error)
    first = error.errors[0] if error.errors else None
```

- `reason.code` is DynamoDB's code: `"None"` (this operation was fine), `"ConditionalCheckFailed"`,
  `"TransactionConflict"`, `"ValidationError"`, `"ThrottlingError"`, `"DuplicateItem"`, ...
- `reason.operation` names the operation (`"create Order"`, `"check Coupon"`, `"put events"`).
- `reason.index` is the position in the request, which holds the guard items of unique values
  too; `reason.step` is the position (from 0) of the `tx.*()` call that planned the operation (a guard's
  is its owner's), so match reasons to your calls by `step`.
- `reason.item` is the stored item when a condition failed (`None` when no item has the key):
  a dict as DynamoDB holds it (attribute names, numbers as `int` or `Decimal`, timestamps as
  stored text, dynamoxy's own attributes such as `_wid` included), not an instance. Decode it
  with the model's repository: `client.model(Account).from_item(reason.item)`.
- `reason.error` is the specific error of every failed condition: `ItemAlreadyExistsError`,
  `VersionConflictError`, `UniqueConstraintError` or `ItemNotFoundError` where dynamoxy knows
  what the condition meant, else `ConditionalCheckFailedError` for the condition of a
  `tx.check()` or a `condition=` (with `.item`, and `.key` for checks, updates and deletes; a
  `tx.put_item()` carries the whole item, not a key).
- `error.errors` lists those specific errors.

Transactions canceled only because of conflicts with other transactions, or because an
operation was throttled, are retried automatically (with the same token); after throttling with
the throttling backoff. When the attempts run out, the commit raises `TransactionCanceledError` with
`.retryable` true. Conflict retries take nothing from the client's retry budget, so many transactions
on one item do not stop the retries of other calls, but the item still takes one transaction at a
time: [a hot item](errors-and-retries.md#a-hot-item) says what an application does about it.

When a commit's attempts run out after one whose answer was lost, the outcome is unknown. If the
transaction puts or updates a model item, `commit()` reads those items (consistently) and succeeds
when one holds the write id the transaction stored in it: a transaction is applied whole or not
at all. Otherwise (deletes without a put or an update, models with `write_ids=False`, another writer
wrote the items since, or simply the transaction was not applied: an item without the write id
cannot tell a commit that was not applied from one another writer overwrote) it raises
`WriteOutcomeUnknownError`
([ADR 0036](../adr/0036-model-transactions-settle-by-write-id.md),
[errors and retries](errors-and-retries.md#writes-with-unknown-outcome)).

## What an instance holds before the commit

A `version()`, `created_at()` and `updated_at()` get their values as the block ends and the transaction is sent. Inside the block they are still `None`,
or those of the item as it was loaded, so a record of the request cannot hold them. Store what identifies the result (the
order's id) in the record, read the item when the request is repeated, and answer with it as it is by then. Where a repeat must
give the first answer to the letter, build that answer from values that you set yourself: a `datetime` field that the application gives, and for an
`If-Match` a number (`revision`) that each write sets to one more, on the condition that it is still the one that was read.

## Idempotency tokens

Every commit sends a client request token (generated, or `client.transaction(token=...)`; 1 to 36
ASCII characters, such as a UUID, and unique per logical operation across the account and region).
DynamoDB treats a repeated request with the same token within 10 minutes as the same transaction:
it succeeds without being applied again. A *different* transaction with a used token raises
`IdempotentParameterMismatchError`, also when the first one was canceled and wrote nothing. The version tokens of versioned models and the write ids
(`_wid`) of the items it puts or updates derive from the token, so the same transaction planned
again is the same request. A repeat that is not the same request (an `updated_at()` timestamp, a
version loaded since: the retry of a web request reads its instances again) is settled by those
write ids: when an item holds the id the token derives for it, the earlier transaction was
applied, and `commit()` succeeds, its instances becoming their items as stored
([ADR 0046](../adr/0046-retried-writes-by-key-transactions-and-other-kinds.md)). When none does, the repeat
raises `IdempotentParameterMismatchError`: the earlier transaction was applied and another writer wrote the
items since, or it was canceled, and nothing tells which
([a used token](errors-and-retries.md#a-used-token)). The same request again after a cancellation
is evaluated again, and one canceled for a version that the item no longer has can be planned again with its
token, by the client that was told, for a minute. After 10 minutes
DynamoDB forgets the token; the transaction's puts and updates also require that their item does
not hold the id yet, so a repeat then succeeds without being applied while nothing else wrote the
items, and is applied again otherwise. For a guarantee that lasts, create an item keyed by the
operation id in the same transaction (`tx.create(Transfer(transfer_id=...))`: a repeat fails with
`ItemAlreadyExistsError` in `error.errors`, whenever it comes). `update()` and `delete()` alone
take a token too (`users.update(key, ..., token=request_id)`: a transaction of one operation,
see [Retrying a request](errors-and-retries.md#retrying-a-request)).

A commit cut after its request was sent (cancelled, or `WriteOutcomeUnknownError`) keeps each
instance's write pending on the instance: the instance's next write alone settles it, as after a
write of its own ([errors and retries](errors-and-retries.md#cancellation)), and `refresh()`
ends it. A transaction settles nothing: a `tx.put()`, `tx.save()` or `tx.update()` of an instance whose cut
`update()` was applied is canceled (`TransactionCanceledError`, as a version check fails; a
`tx.update()` of a transaction with a `token=` raises `ConditionalCheckFailedError` before it is sent,
so that a repeat stays the same request) rather than replace what the update did, or apply it twice; write the instance alone, or `refresh()` it, first.

## Limits and costs

- 100 operations, 4 MB in total (`ValidationError`: "Transaction payload size cannot exceed 4MB"; a
  transactional read of more than 4 MB: "Payload in response is too large."), and each item at
  most once per transaction. Guard items count: two steps that take one unique value, or free a
  value another step takes, write its guard item twice. `commit()` refuses such a transaction
  before the write, with a `ValidationError` naming the steps and the item (DynamoDB refuses two raw steps on one
  item, naming none); split it in two.
- `commit()` plans the steps one after the other, and reads the item of each `delete()` or `update()` by key that may
  change a unique value: a transaction over 100 operations is refused only once it is planned, one of more than 200 steps before the
  first hook and read. Bound a list of ids that a client sends before you add a step for each.
- Every operation costs twice the table's capacity of the same non-transactional write; the
  index entries it writes cost what they cost outside a transaction (a put of an item with one
  global index: 2 units on the table and 1 on the index).
- Items may be in different tables of the same account and region.
- A transaction conflicts with other transactions and writes on the same items; DynamoDB cancels
  one of them (`TransactionConflict`). Keep an item that every request writes (a counter, the
  number of places left) out of transactions where you can, or split it
  ([a hot item](errors-and-retries.md#a-hot-item)).

## Transactional reads

<!-- example: setup
await User.create(client, user_id="u1")
-->

```python
user, stored_order, missing = await client.transact_get(
    dynamoxy.Get(User, User.user_id.eq("u1")),
    dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("o1")),
    dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("nope")),
)
```

Up to 100 items read as one consistent snapshot, returned as a tuple in the order of the reads
(`None` for missing ones), at twice the cost of consistent reads. Type checkers know the model of
each item for up to six reads (`User | None`, `Order | None`, ...).
