# Application patterns

## Repositories

A repository owns persistence for one aggregate. Subclass `Repository` and give it methods named
after your domain; services call those methods and never build queries themselves.

<!-- example: setup
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Self

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class OrderStatus(StrEnum):
    NEW = "new"
    PAID = "paid"


class Line(dynamoxy.Document):
    sku: Attr[str]
    quantity: Attr[int]


class Cart(dynamoxy.Model, table="carts"):
    cart_id: Attr[str] = partition_key()
    customer_id: Attr[str]
    lines: Attr[list[Line]] = field(default_factory=list)


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()
    status: Attr[OrderStatus] = field(default=OrderStatus.NEW)
    lines: Attr[list[Line]] = field(default_factory=list)
    reminders: Attr[int] = field(default=0)

    @classmethod
    def from_cart(cls, cart: Cart, payment_id: str) -> Self:
        return cls(customer_id=cart.customer_id, order_id=payment_id, lines=list(cart.lines))


class Stock(dynamoxy.Model, table="stock"):
    sku: Attr[str] = partition_key()
    available: Attr[int] = field(ge=0)
-->

```python
class OrderRepository(dynamoxy.Repository[Order]):
    async def recent_for(self, customer_id: str, limit: int = 20) -> list[Order]:
        return await self.query(Order.customer_id.eq(customer_id)).descending().limit(limit).all()

    async def mark_paid(self, order: Order) -> Order:
        return await self.update(order, Order.status.set(OrderStatus.PAID), condition=Order.status == OrderStatus.NEW)
```

Why: queries depend on key design, which changes as access patterns evolve; keeping them in one
class keeps the rest of the code stable, makes cost reviews easy (every query is in one place)
and makes services trivially testable with the memory client.

Construct repositories once from the shared client (`OrderRepository(client)`) and inject them.
`client.model(Order)` returns a plain `Repository[Order]` when you need no extra methods.

Instances remember the repository that read or wrote them, so code that already holds an
instance can write it directly (`await order.save()`, `await order.increment(Order.reminders)`,
`await order.delete()`). These calls go through that repository, overrides included, so a
repository that adds auditing or tenant checks to `save()` sees them too. Keep queries and
operations that encode business rules (`mark_paid` above) as repository methods.

## Services and the unit of work

Services implement use cases. When a use case changes several items, use one transaction as the
unit of work so that either everything or nothing happens:

<!-- example: setup
class CartRepository(dynamoxy.Repository[Cart]):
    pass
-->

```python
class CheckoutService:
    def __init__(self, client: dynamoxy.Client) -> None:
        self.client = client
        self.orders = OrderRepository(client)
        self.carts = CartRepository(client)

    async def checkout(self, cart: Cart, payment_id: str) -> Order:
        order = Order.from_cart(cart, payment_id)
        async with self.client.transaction() as tx:  # the order is the record of the payment: made once
            tx.create(order)
            tx.delete(cart)
            for line in order.lines:
                tx.update(Stock.sku.eq(line.sku), Stock.available.add(-line.quantity),
                          condition=Stock.available >= line.quantity)
        return order
```

<!-- example: setup
client = dynamoxy.testing.memory_client(tables=(Cart, Order, Stock))
await Stock.create(client, sku="sku-1", available=5)
cart = await Cart.create(client, cart_id="cart-1", customer_id="c1", lines=[Line(sku="sku-1", quantity=2)])
order = await CheckoutService(client).checkout(cart, "3f1c2b9e-5a7d-4e8f-9b0a-1c2d3e4f5a6b")
assert (await OrderRepository(client).mark_paid(order)).status == OrderStatus.PAID
assert (await Stock.get(client, Stock.sku.eq("sku-1"))) == Stock(sku="sku-1", available=3)
-->

The order's id is the payment's, so a repeat is canceled with an `ItemAlreadyExistsError` in
`error.errors`: answer it with that order, as in [retrying a request](errors-and-retries.md#retrying-a-request).
A checkout that was refused (too little stock) left no order, and can be repeated with the same payment.

Keep transactions small (they are limited to 100 operations and conflict with concurrent writers)
and free of slow work: compute everything first, then commit.

## Web applications

Create the client in the application's lifespan, share it, and close it at shutdown:

<!-- example: setup
from fastapi import Depends, FastAPI, Request


@dataclass
class Settings:
    table_prefix: str = "dev-"


settings = Settings()
-->

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    async with dynamoxy.Client(table_prefix=settings.table_prefix) as client:
        app.state.orders = OrderRepository(client)
        yield


app = FastAPI(lifespan=lifespan)


def orders(request: Request) -> OrderRepository:
    repository: OrderRepository = request.app.state.orders  # app.state is untyped: declare it
    return repository


@app.get("/customers/{customer_id}/orders")
async def list_orders(customer_id: str, cursor: str | None = None, repo: OrderRepository = Depends(orders)) -> dict[str, object]:
    page = await repo.query(Order.customer_id.eq(customer_id)).descending().page_size(20).after(cursor).page()
    return {"items": [order.to_dict() for order in page.items], "cursor": page.cursor}
```

Code that calls models without a client (`await Order.get(Order.customer_id.eq(...),
Order.order_id.eq(...))`) needs a default client in request handlers. A `dynamoxy.use(client)` block
in the lifespan does not reach them: ASGI servers such as Uvicorn run the lifespan in a task of its
own, and requests in other tasks, which never see the lifespan's context. Set the process-wide
default there instead, and clear it before the client closes:

<!-- example: new-namespace: another version of the lifespan above -->

<!-- example: setup
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal

from fastapi import FastAPI

import dynamoxy
from dynamoxy import Attr, partition_key


@dataclass
class Settings:
    table_prefix: str = "dev-"


settings = Settings()
-->

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    async with dynamoxy.Client(table_prefix=settings.table_prefix) as client:
        dynamoxy.set_default_client(client)
        try:
            yield
        finally:
            dynamoxy.set_default_client(None)
```

Or wrap each request in `use()` with a middleware, for example to pick a client per request:

<!-- example: setup
from starlette.types import ASGIApp, Receive, Scope, Send
-->

```python
class DefaultClient:
    def __init__(self, app: ASGIApp, client: dynamoxy.Client) -> None:
        self.app, self.client = app, client

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        with dynamoxy.use(self.client):
            await self.app(scope, receive, send)
```

Map errors to responses in one exception handler:

<!-- example: setup
from fastapi import Request
from fastapi.responses import JSONResponse

app = FastAPI()
-->

```python
@app.exception_handler(dynamoxy.DynamoxyError)
async def answer(request: Request, error: dynamoxy.DynamoxyError) -> JSONResponse:
    reason = error
    if isinstance(error, dynamoxy.TransactionCanceledError) and error.errors:
        reason = error.errors[0]  # the condition that failed: a tx.create() of an existing key, say
    if isinstance(reason, dynamoxy.ItemNotFoundError):
        return JSONResponse({"error": "not found"}, 404)
    if isinstance(reason, dynamoxy.ConditionalCheckFailedError):  # also exists, version conflict, value taken
        return JSONResponse({"error": "conflict"}, 409)
    if isinstance(reason, dynamoxy.ValidationError):
        return JSONResponse({"errors": [{"field": e.path, "message": e.message} for e in reason.errors]}, 422)
    if isinstance(reason, dynamoxy.WriteOutcomeUnknownError):
        return JSONResponse({"error": "the change may have been made: repeat it with the same key, or look"}, 504)
    if reason.retryable:  # the same request may succeed later
        return JSONResponse({"error": "try again later"}, 503, headers={"Retry-After": "1"})
    raise error
```

<!-- example: setup
request = Request({"type": "http"})
unknown, conflict = dynamoxy.WriteOutcomeUnknownError("?"), dynamoxy.VersionConflictError("?")
assert (await answer(request, unknown)).status_code == 504
assert (await answer(request, conflict)).status_code == 409
assert (await answer(request, dynamoxy.TransportError("?"))).status_code == 503
hook_failed = dynamoxy.AfterHookError("?", error=dynamoxy.TransportError("?"))
try:
    await answer(request, hook_failed)
except dynamoxy.AfterHookError as error:
    assert error is hook_failed
else:
    raise AssertionError
-->

Answer 412 rather than 409 where the condition is the version of an `If-Match` header. To say *which* step of a transaction
was refused (the stock or the credit limit), look at `error.cancellation_reasons` where the transaction is made: `reason.step` is the
position of the `tx.*()` call, from 0, and `reason.code == "ConditionalCheckFailed"` says that its condition failed
([transactions](transactions.md)).

A 504 leaves the outcome open: the caller repeats the request with the same idempotency key
([Retrying a request](errors-and-retries.md#retrying-a-request)), or reads what is there. What is
left, `ItemDecodeError` among it, becomes a 500 that your monitoring sees: a stored item that does
not fit its model is nothing a caller can fix. So does an `AfterHookError`, whatever the hook met: the
write was applied, and a 503 would have it made again.

## Message consumers

Consumers usually get at-least-once delivery. Make handlers idempotent:

<!-- example: setup
@dataclass
class Message:
    id: str
    account: str
    amount: Decimal


class Processed(dynamoxy.Model, table="processed"):
    message_id: Attr[str] = partition_key()


class Balance(dynamoxy.Model, table="balances"):
    account: Attr[str] = partition_key()
    amount: Attr[Decimal]


client = dynamoxy.testing.memory_client(tables=(Processed, Balance))
await Balance.create(client, account="a1", amount=Decimal(0))
-->

```python
async def handle(message: Message) -> None:
    async with client.transaction() as tx:
        tx.create(Processed(message_id=message.id))   # a second delivery cancels the transaction
        tx.update(Balance.account.eq(message.account), Balance.amount.add(message.amount))
```

<!-- example: setup
message = Message(id="m1", account="a1", amount=Decimal(5))
await handle(message)
try:
    await handle(message)  # delivered again
except dynamoxy.TransactionCanceledError as error:
    assert isinstance(error.errors[0], dynamoxy.ItemAlreadyExistsError)
assert (await Balance.get(client, Balance.account.eq("a1"))) == Balance(account="a1", amount=Decimal(5))
-->

Catch `TransactionCanceledError` and check whether the `Processed` create failed with
`ItemAlreadyExistsError` (duplicate: acknowledge) or something else (retry).

## Read models and counters

Maintain aggregates when writing instead of counting when reading: an `update(..., add(1))` on a
summary item in the same transaction as the write keeps them consistent and makes reads O(1).

One item takes one transaction at a time: writers that meet on a summary item are canceled with `TransactionConflict`, and retried. Where many
write at once (a counter of a whole queue or tenant), split it: key the summary by its name and a shard from 0 to 7, chosen from a hash of
the written item's id, and add up the shards in one `query()` ([a hot item](errors-and-retries.md#a-hot-item)).

## Evolving data

- Adding a field: give it a default; old items decode with it. `X | None` and set fields read
  old items as `None` and an empty set instead, which is how they store those values: to give
  old items the default, [rewrite them](#rewriting-stored-items).
- Renaming a field: keep the stored name with `attribute_name=`.
- Changing a field's type: items stored with the old type raise `ItemDecodeError` (reading is
  exact). Convert them with a rewrite, and until it is done declare both types
  (`Attr[int | str]`) or a `codec=` that converts, so that the application reads both.
- Changing a shape: upgrade in `@dynamoxy.after_load`, write back lazily on the next save, and
  rewrite the rest (a transform that returns every item).
- Items the new model cannot decode (a required field missing, a value its enum lacks): hooks run
  only after a successful decode, so a rewrite gives such items to `on_decode_error`. A model of
  the old shape with the same `entity=` (`class CustomerV1(Model, table="crm", entity="Customer")`)
  reads the old items on its own; don't give both to one `client.collection()` or
  `streams.changes()`, which refuse two models of one entity type with `TypeError`.
- Changing keys or templates: create a new table (or new items), dual-write, backfill, switch
  reads, then remove the old data.
- Changing a timestamp format (`datetime_format`, `format=`): ISO text in either style is read,
  so attributes that are only read and written switch freely (each item is rewritten on its next
  save). Keys, templates, conditions and unique values compare stored text: change those like keys.

### Rewriting stored items

`Repository.rewrite()` runs a backfill: it scans the model's items, gives each to a function, and
saves what the function returns, writing only the attributes that changed. Deploy code that reads both shapes and writes the new one first,
so that nothing brings the old shape back.

<!-- example: setup
from typing import Any

from dynamoxy import field


class Customer(dynamoxy.Model, table="crm-customers"):
    customer_id: Attr[str] = partition_key()
    credit: Attr[Decimal]
    plan: Attr[str | None] = field(default=None)


class Run(dynamoxy.Model, table="backfills"):
    name: Attr[str] = partition_key()
    cursor: Attr[str | None] = field(default=None)


client = dynamoxy.testing.memory_client(tables=(Customer, Run))
customers = client.model(Customer)
await customers.table.put({"customer_id": "c1", "credit": 5})
await customers.table.put({"customer_id": "c2", "credit": "7.50"})  # the old type
await customers.table.put({"customer_id": "c3", "credit": "9", "plan": "enterprise"})
-->

```python
def add_plan(customer: Customer) -> Customer | None:
    if customer.plan is not None:
        return None  # leave it as it is: it has one, or an earlier run gave it one
    customer.plan = "free"
    return customer


def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Customer | None:
    if not isinstance(item.get("credit"), str):
        return None  # something else is wrong with it: it counts as failed
    customer = customers.from_item({**item, "credit": Decimal(item["credit"])})
    return add_plan(customer) or customer  # add_plan() is not called for it, and may have nothing to do


async def keep_cursor(progress: dynamoxy.RewriteResult) -> None:
    await client.model(Run).put(Run(name="plans", cursor=progress.cursor))


result = await customers.rewrite(
    add_plan,
    segments=4,  # segments of the table read and written at once
    max_read_units=200,  # per second, for all of them, so that production traffic keeps its capacity
    on_decode_error=convert,
    on_progress=keep_cursor,
)
print(result.read, result.written, result.skipped, result.failed)
```

<!-- example: setup
assert (result.read, result.written, result.cursor) == (3, 3, None)
assert {c.customer_id: c.plan async for c in customers.scan()} == {"c1": "free", "c2": "free", "c3": "enterprise"}
-->

**After a crash**, pass the last cursor that `on_progress` was given: `rewrite(..., after=cursor)`
continues with the segments of the run that made it. A cursor is never past an item that was not
handled. The pages in progress when the run ended (at most `page_size` items per segment) are given
to the function again, and so is an item that another writer changed meanwhile. The function must
therefore recognise an item that needs nothing any more, as `add_plan` does; one that adds 1 to a
counter would add it twice. A cursor of `None` means that the whole table was handled.

**What the function may do.** It can run more than once for an item, so it changes the instance and
returns it, and does not write that same item in another way: not with `save()`, an update by key, a
transaction or a batch. Such a write can look like another writer's; the function is then given the item
again, up to 8 times, and the rewrite of the item fails with a `ConditionalCheckFailedError` or a
`VersionConflictError`. A function that has to write the item itself returns `None`. One that returns another instance than
it was given, such as `repository.from_item(copy)`, is refused in the same way when the `_wid` or the version of that copy is not
the stored item's, or is missing (`to_item()` has no `_wid`): to restore a backup, set the fields of the given instance. What it does to
other items must bear being repeated: `put()` a copy, rather than add 1 to a total.

**Other writers** keep their changes. An item is written only while it is the item that was read; one
that changed is read again and given to the function again (up to 8 times), and one that was deleted
stays deleted. What tells is the write id, which every write of a dynamoxy model changes, the version
if there is one, and up to 100 attributes: those that change, those of the other fields (missing ones too), and the
others that the item had.

Only what changed is written, so an attribute that no field declares stays, also when another application added it a moment
ago. Two limits are left, both for writers that **leave the write id** (other tools and applications,
`client.table(...)`, PartiQL, models with `write_ids=False`, batch writes and
transactions of dynamoxy before 0.9 to a model that has neither a `version()` nor an `updated_at()`):

- When they change an attribute that is not among the 100 compared, the function is not called again. The attribute is kept, unless
  the function changes it too: of more than about 100 changes to one item, those past the 100 replace theirs. If the function reads more than that, compare what it read in an update by key, and return `None`.
- When the changes of one item do not fit into an update expression (4 KB, about 300 attributes at once), the whole item is
  put on the same condition. An attribute that no field declares, added since the item was read, is lost then.

**What it writes and costs.** An item that the function returns unchanged is not written and counts as skipped: its version,
its `updated_at` and its write id stay, and `after_save` hooks do not run. What a read already changes is written, once: a
default for a field that the item lacks, a time stored in another format, what an `after_load` hook upgraded. (So don't return
items of a model whose `after_load` hook masks a field: the mask would be stored.) A field that a hook or a codec stores
differently each time (encryption with a nonce) is always a change. A write costs the write units of a `put()` of the item, twice in the
transaction that a changed unique value needs, and those of the indexes that change. `max_read_units` does not limit writes. Each
segment writes one item after the other, so `segments` does: start with one and add more while the table's write capacity allows it.

**`updated_at()`** moves for each item written. With `keep_updated_at=True` it stays as stored, for a backfill that
is no change to the item's readers; the version and the write id still change, for other writers.

**A dry run** is a function that counts and returns `None`, as `on_decode_error` must then. `dynamoxy.changes(item)` says
which fields the function changed (not the defaults that a write would add; once it changed one, also those that a `before_save` hook changes):

```python
wanted: set[str] = set()  # a set: an item may be given twice


def note(customer: Customer) -> None:
    changed = add_plan(customer)
    if changed is not None and dynamoxy.changes(changed):
        wanted.add(customer.customer_id)


await customers.rewrite(note)
print(len(wanted))
```

**Items that fail.** Without a handler, the first item that does not decode, or that the function, a
hook or the write refuses, ends the rewrite with its error. `on_decode_error` may return the item
converted (`repository.from_item(converted)`), which replaces the stored one, or `None`, which
leaves it and counts it as failed. It cannot change a value that the key is made from, as the
function cannot: DynamoDB cannot change keys. What it raises, `from_item()` included, ends the
rewrite, also with `on_error`: catch it, and return `None` for an item it cannot convert. `on_error` is given the error and the instance of the others
(`ValidationError`, `UniqueConstraintError`, an item that kept changing, what the function raised),
and the rewrite goes on; an item whose `after_save` hook raised was written, and counts as such. The next run finds
nothing to change in that item and skips it, so its hook does not run again: do what it missed in `on_error`.
Throttling after the retries, network failures, missing permissions and
unknown outcomes always end it: continue from the cursor.

**The service meanwhile** meets items in the old shape until the rewrite is done. An `update()` by key of
one is applied, and then raises `ItemDecodeError`, because the item it returns does not decode: don't make
it again when the message says that the update was applied (an update that reads the item first fails before it). Give the field a codec that reads both shapes and writes the new one. `client.table(...).update()`
decodes nothing, but knows nothing of the model either: it leaves `version()` as it was, so a stale `save()`
overwrites it, leaves the guard items of `unique` fields, and creates an item that is missing.

Convert only the items you recognise. A model without `entity=` in a table that other models share is
given every item that no model *known to the process* claims: also those of an entity type whose
model it did not import. A handler that converts whatever it is given stores them as its own model.
Check the item (`item.get("_type")`, the form of its key), or import every model of the table.

**Cost.** Every item is read, and each one that changes is written with `save()`: version, timestamps,
unique guards and hooks as documented, and attributes no field declares are kept. `max_read_units`
limits the scan (no second takes more, but for the rest of one page of at most 1 MB; a low limit
lets fewer segments read at once), not the writes: each segment writes one item at a time, so `segments` bounds
those. The scan is eventually consistent; `consistent=True` doubles its cost. Progress is also
logged as `rewrite.progress` and `rewrite.finished`, and each failed item as `item.decode_failed` or
`item.rewrite_failed`, without values or keys.

To rewrite items over several processes, or with a filter, use a scan of your own
(`scan().segment(i, n)`), and guard the `save()` of a model without a version with a condition:
alone, it brings deleted items back. [examples/backfill.py](../../examples/backfill.py) is a
complete backfill that continues where it stopped.

## Multi-tenancy

Put the tenant in the partition key (`template="TENANT#{tenant_id}#USER#{user_id}"`, or a partition key field `tenant_id` and a
sort key `user_id`), take it from the session, and enforce
it in one place, either a repository base class that requires `tenant_id`, or middleware that
checks `request.params["key"]`/`key_condition_expression` values against the current tenant.

A tenant's id that is made by your system (a UUID, a number) needs nothing more. One that **people choose** may hold the
`#` of a template, and every call for that tenant raises `ValidationError` then. Encode it once, where the session is read, to text without separators:

```python
from base64 import urlsafe_b64encode


def tenant_key(name: str) -> str:
    """The tenant's id as the keys hold it: letters, digits, `-` and `_`."""
    return urlsafe_b64encode(name.encode()).decode().rstrip("=")


assert "#" not in tenant_key("acme #1")
```

Then `tenant_id` holds this form in every model. Keep the name as it was chosen in an attribute of the tenant's own item. Choose no separator that the
encoding uses: `#`, not `-` or `_`.
