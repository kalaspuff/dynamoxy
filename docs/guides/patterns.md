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
        async with self.client.transaction(token=payment_id) as tx:  # a UUID: at most 36 characters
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

Map errors to responses in one exception handler (`ItemNotFoundError` → 404,
`UniqueConstraintError`/`ItemAlreadyExistsError`/`VersionConflictError` → 409,
`ValidationError` → 400 or 422 with `.errors`, `TransactionCanceledError` by its first specific
error in `.errors` when it has one, else 503 when `.retryable`; it is not a
`ConditionalCheckFailedError` itself).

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

## Evolving data

- Adding a field: give it a default; old items decode with it. `X | None` and set fields read
  old items as `None` and an empty set instead, which is how they store those values: to give
  old items the default, backfill it with a scan job
  (`await item.update(Model.field.set_if_not_exists(default))` for each item).
- Renaming a field: keep the stored name with `attribute_name=`.
- Changing a field's type: items stored with the old type raise `ItemDecodeError` (reading is
  exact). Rewrite them first (a scan of `repository.table` returns dicts), or declare both types
  (`Attr[int | str]`), or a `codec=` that converts, until every item is rewritten.
- Changing a shape: upgrade in `@dynamoxy.after_load`, write back lazily on the next save, and
  backfill with a scan job (`scan().segment(i, n)` per worker, `save()` each item).
- Items the new model cannot decode (a required field missing, a value its enum lacks): hooks
  run only after a successful decode, and a model scan raises `ItemDecodeError` at the first such
  item (`scan().on_decode_error(handler)` reads the others and gives such items to `handler`,
  [items that do not decode](reading-data.md#items-that-do-not-decode)). To rewrite them, scan the
  table's dicts (`repository.table.scan().segment(i, n)`), convert each one,
  bind it with `repository.from_item(converted)` keeping its `version` (so `save()` checks the
  version; an item without one is saved only while it still has none), call
  `instance.validate()` (reads check no constraints), and `save(condition=...)` on the old
  values it was converted from. A `VersionConflictError` or `ConditionalCheckFailedError` means
  the live application changed the item meanwhile: read it and convert again. Deploy readers of
  both shapes before the backfill, so old writers don't bring the old shape back. A model of the
  old shape with the same `entity=` (`class CustomerV1(Model, table="crm", entity="Customer")`)
  reads the old items on its own; don't give both to one `client.collection()` or
  `streams.changes()`, which refuse two models of one entity type with `TypeError`.
- Changing keys or templates: create a new table (or new items), dual-write, backfill, switch
  reads, then remove the old data.
- Changing a timestamp format (`datetime_format`, `format=`): ISO text in either style is read,
  so attributes that are only read and written switch freely (each item is rewritten on its next
  save). Keys, templates, conditions and unique values compare stored text: change those like keys.

## Multi-tenancy

Put the tenant in the partition key (`template="TENANT#{tenant_id}#USER#{user_id}"`) and enforce
it in one place, either a repository base class that requires `tenant_id`, or middleware that
checks `request.params["key"]`/`key_condition_expression` values against the current tenant.
