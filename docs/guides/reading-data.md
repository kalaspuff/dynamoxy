# Reading data

## From the model or its repository

Models read their own items, with the client as the first argument:

<!-- example: setup
from datetime import UTC, datetime
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    visits: Attr[int] = field(default=0)

    by_email = dynamoxy.GlobalIndex(partition_key=email)


class Customer(dynamoxy.Model, table="shop", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]


class Order(dynamoxy.Model, table="shop", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    status: Attr[str] = field(default="new")
    placed_at: Attr[datetime] = field(default_factory=lambda: datetime.now(UTC))

    by_customer = dynamoxy.GlobalIndex(partition_key="customer_id", sort_key=placed_at)
    by_status = dynamoxy.GlobalIndex(partition_key=status, projection=dynamoxy.Projection.keys_only())


class Entry(dynamoxy.Model, table="entries"):
    account_id: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    amount: Attr[Decimal]


class Sale(dynamoxy.Model, table="sales"):
    sale_id: Attr[str] = partition_key()
    amount: Attr[Decimal]
    vat: Attr[Decimal]

    @property
    def gross(self) -> Decimal:
        return self.amount + self.vat


client = dynamoxy.testing.memory_client(tables=(User, Order, Entry, Sale))
users, orders, entries = client.model(User), client.model(Order), client.model(Entry)
await User.create(client, user_id="u1", email="ada@example.com", visits=120)
await User.create(client, user_id="u2", email="bo@example.com")
await Customer.create(client, customer_id="c1")
await orders.batch_put(Order(customer_id="c1", order_id=f"o{n}", status="paid") for n in range(1, 4))
await entries.batch_put(Entry(account_id="a1", seq=seq, amount=Decimal(seq % 7)) for seq in range(90, 260))
await client.model(Sale).batch_put(Sale(sale_id=f"s{n}", amount=Decimal(n), vat=Decimal(n) / 4) for n in range(10))
-->

```python
user = await User.get(client, User.user_id.eq("u1"))  # None when missing
order = await Order.get(client, Order.customer_id.eq("c1"), Order.order_id.eq("o1"), consistent=True)
recent = await Order.query(client, Order.customer_id.eq("c1")).descending().limit(10).all()
ada = await User.query(client, User.email.eq("ada@example.com"), index=User.by_email).first()
busy = await User.scan(client).filter(User.visits > 100).all()  # reads the whole table
ada = await User.get_or_raise(client, User.user_id.eq("u1"))  # ItemNotFoundError when missing
known = await User.exists(client, User.user_id.eq("u1"))
many = await User.batch_get(client, [User.user_id.eq("u1"), User.user_id.eq("u2")])  # missing keys are skipped
```

`User.get(client, ...)` is `client.model(User).get(...)`, `User.query(client, ...)` is
`client.model(User).query(...)` and `User.scan(client)` is `client.model(User).scan()`: the
same arguments, the same results, and instances bound to `client.model(User)`, so their
`save()`, `update()` and `delete()` work. Type checkers know the results: `User | None`,
`Query[User]` and `Scan[User]`. `User.get_or_raise(client, ...)`, `User.exists(client, ...)` and
`User.batch_get(client, keys)` are the repository's methods of those names in the same way
(`User`, `bool` and `list[User]`). Everything else on this page (`count`, projections, parallel
scans, ...) is a method of the repository, `users = client.model(User)`, of its queries and
scans, or of your own repository subclass. `client.model(User)` returns the same repository every time,
so calling it where you need it costs a dictionary lookup.

The client is optional: `User.get(User.user_id.eq("u1"))`, `User.get_or_raise(...)`,
`User.exists(...)`, `User.batch_get(keys)`, `User.query(...)` and `User.scan()` use the client of
the current `dynamoxy.use(client)` block, else the one `dynamoxy.set_default_client(client)` set,
with the same results and types ([getting started](getting-started.md#without-passing-the-client)).
A first positional argument of `get` is the client only when it is a `dynamoxy.Client`; a key value
never is one.

## Single items

Reads by key take a value of each key field, made by `eq()` on the model's attribute, in any order.
Type checkers refuse a misspelled field, a value of another type and another model's field
(`User.get(client, User.user_id.eq(3))`), as they do for constructor arguments. What they cannot see
raises `ValueError` before any request: a missing sort key, a field that is no key, an index read
with the table's key ([ADR 0047](../adr/0047-typed-key-values.md)). `eq()` makes a key value; in
`where()`, `filter()` and `condition=`, `==` makes a condition. Keys of several fields go to
`batch_get()` as tuples (`(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`). For a field
chosen at runtime, `dynamoxy.F("user_id").eq("u1")` names it by its attribute, unchecked. Annotate a
key value you pass around `dynamoxy.KeyValue[User]`. Fields of pydantic models go through
`dynamoxy.attr()`: `Wallet.get(client, dynamoxy.attr(Wallet.wallet_id).eq("w1"))`, typed `KeyValue[object]`, as such a path belongs to no model.

Plain values (`users.get("u1")`, `users.batch_get(["u1"])`) and keyword arguments
(`orders.query(customer_id="c1")`) raise `TypeError`; type checkers refuse them too.

```python
user = await users.get(User.user_id.eq("u1"))  # None when missing
user = await users.get(User.user_id.eq("u1"), consistent=True)  # strongly consistent (2x read cost)
user = await users.get_or_raise(User.user_id.eq("u1"))              # ItemNotFoundError
order = await orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))
# Any number of keys: the order is kept, and missing items are skipped.
# A key given twice is read once: the list holds the same instance in both places.
found = await users.batch_get([User.user_id.eq("u1"), User.user_id.eq("u2")])
await users.refresh(user)                          # reload in place (consistent by default)
```

In a table that several models share, a read by key finds the model's own items only, as queries
do: where another model's item has the key, `get()` returns `None`, `exists()` `False`,
`batch_get()` skips it, and `get_or_raise()` raises `ItemNotFoundError` naming the other model
(see [single-table design](single-table-design.md)). The guard items of unique values read as no
item the same way (see [constraints](constraints-and-concurrency.md)).

Key values are validated like the stored values, so a field's validators apply: with `email:
Attr[str] = field(validators=(str.lower,))` as an index key,
`users.query(User.email.eq("Ada@Example.com"), index=User.by_email)` finds the item stored with
`ada@example.com`. A value the field refuses raises `ValidationError` before any request, with its
`FieldError` in `.errors`, as the constructor does (see [constraints and
validators](modeling.md#constraints-and-validators)).

A value of the key field itself is the key as stored. For a key built by a template it must have the
template's form: `orders.get(Order.pk.eq("CUSTOMER#c1"), Order.sk.eq("ORDER#o1"))`, or better the
template's fields, `orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`. A value that
the template cannot have rendered (`orders.get(Order.pk.eq("c1"), Order.sk.eq("o1"))`) raises
`ValidationError` before any request, naming the fields to pass, rather than reading nothing; and
text values of the template's fields must not contain its separators (`#`), which would address
another item (see [single-table design](single-table-design.md#separators-in-values)).

## Consistency

Reads are eventually consistent by default: a read right after a write may (rarely) miss it.
`consistent=True` makes a read strongly consistent (`get`, `get_or_raise`, `exists`, `batch_get`, `query`, `scan`, `count`):
it reflects every write that succeeded before it, at twice the read cost. Use it when you must
read your own write, or refresh after writing (writes already refresh instances from DynamoDB's
response).

```python
latest = await entries.query(Entry.account_id.eq("a1"), consistent=True).all()  # same as .consistent()
everyone = await users.scan(consistent=True).all()
total = await orders.count(Order.customer_id.eq("c1"), consistent=True)
```

Global secondary indexes are only eventually consistent: `consistent=True` on one raises
`ValidationError` before any request (a dict-level read's: from DynamoDB). The table and local secondary indexes support it, and
`.hydrate()` reads the full items consistently when its query is consistent.

## Queries

A query targets one partition key value of the table or an index, optionally narrowed by a sort
key condition:

```python
query = (
    entries.query(Entry.account_id.eq("a1"))  # the partition key (or its template's fields)
    .where(Entry.seq.between(100, 200))    # sort key: =, <, <=, >, >=, between, begins_with
    .filter(Entry.amount > 0)              # any condition on other attributes
    .descending()                          # highest sort keys first
    .limit(50)                             # at most 50 items in total
)
```

Ways to consume it:

| Call | Returns |
| --- | --- |
| `async for item in query` | every item, page by page |
| `await query.all()` | a list of every item |
| `await query.first()` | the first item or `None` |
| `await query.one()` | exactly one item (`ItemNotFoundError` / `ValueError` otherwise) |
| `await query.count()` | the number of matching items (`Select=COUNT`, no items transferred) |
| `await query.exists()` | whether any item matches |
| `await query.page()` | one `dynamoxy.Page[M]` (`items`, `cursor`, `has_more`, `count`, `scanned_count`, ...) |
| `query.pages()` | an async iterator of pages |

Queries are immutable: every builder method returns a new query.

`where()` takes the one sort key condition DynamoDB allows per query: combine bounds with
`between()` (two `where()` calls, or a sort key value given to `query()` and a `where()`, raise
`ValidationError`). For a templated sort key with a constant prefix (`"ORDER#{order_id}"`), the
`where()` condition replaces the `begins_with` dynamoxy adds otherwise.

**A range of a field in a templated sort key**, such as the time in `"ENTRY#{at}#{entry_id}"`, is a range of the key's text: `where()` on the field
itself is refused with a message that shows the form, and a `filter()` would read, and pay for, every entry. Write the bounds as the key begins, with times in UTC:

<!-- example: setup
from datetime import UTC, datetime


class LogEntry(dynamoxy.Model, table="log-entries"):
    pk: Attr[str] = partition_key(template="LOG#{log_id}")
    sk: Attr[str] = sort_key(template="ENTRY#{at}#{entry_id}")
    log_id: Attr[str]
    at: Attr[datetime]
    entry_id: Attr[str]


await client.create_tables(LogEntry)
for day in (1, 7, 8):
    await LogEntry.create(client, log_id="l1", at=datetime(2026, 5, day, tzinfo=UTC), entry_id="e")
start, end = datetime(2026, 5, 1, tzinfo=UTC), datetime(2026, 5, 8, tzinfo=UTC)
-->

```python
def bound(at: datetime) -> str:
    return f"ENTRY#{at.astimezone(UTC).isoformat(timespec='microseconds')}"  # as the template renders `at`


# From start up to, but without, end: the key of an entry at `end` goes on after its time, so it sorts behind the bound.
week = await LogEntry.query(client, LogEntry.log_id.eq("l1")).where(LogEntry.sk.between(bound(start), bound(end))).all()
```

<!-- example: setup
assert [entry.at.day for entry in week] == [1, 7]
-->

`LogEntry.sk.begins_with("ENTRY#2026-05")` is a whole month. Numbers sort so only when the template pads them (`{seq:08d}`).

What DynamoDB refuses in the conditions of a query is refused before the request, with a `ValidationError` that names
the field and says what to write instead: a `where()` on another attribute than the sort key of what
the query reads (a field that is the sort key of a local or global index with the same partition key
gets the `index=` to query it with), `is_in()`, `!=`, `|`, `~` or conditions joined with `&` in
`where()`, `begins_with()` on a number sort key, `between()` with its lower bound above its upper
bound, and a `filter()` on the partition or sort key of what the query reads (scans filter on any
attribute, and an index query on the table's keys). A query by an index's partition key without
`index=` (`users.query(User.email.eq(...))`) raises `ValueError` saying which `index=` to add.

### Filters cost reads

A filter is applied after DynamoDB reads items: filtered items still consume read capacity, and a
page can come back empty with a cursor. Design keys and indexes so that the key condition does
most of the selection.

### Sort order

Items come back in sort key order: strings by UTF-8 bytes, numbers numerically, bytes
bytewise. `datetime` fields store sortable text, so time ranges work with `between()`.

## Pagination with cursors

<!-- example: setup
def send_to_client(items: list[Entry], cursor: str | None) -> None: ...


cursor_from_client = (await query.page_size(25).page()).cursor
-->

```python
page = await query.page_size(25).page()
send_to_client(page.items, page.cursor)          # cursor: str | None

next_page = await query.page_size(25).after(cursor_from_client).page()
```

- `page_size(n)` is DynamoDB's `Limit`: the number of items *evaluated* per request (before
  filters). A request also stops after reading 1 MB.
- `limit(n)` caps the items returned in total. `page()` evaluates at most `n` items (like
  `page_size(n)`), so a page never holds more than the limit. Iteration, `all()`, `first()` and
  `pages()` request what the limit still needs, also with filters: after a page that filters left
  short, the next request asks for four times what is still missing, and four times more after each other such page (at most `page_size(n)` when
  it is set), so a selective filter takes a few requests where a whole 1 MB page would evaluate,
  and charge for, far more items than the limit returns. Only the items returned are decoded. The
  page `pages()` cuts at the limit gets a cursor right after its last item, so continuing with it
  skips nothing.
- `cursor` is `None` when DynamoDB says there is nothing more. A cursor can be set even when the
  next page turns out empty.
- A cursor that dynamoxy did not produce, one of a query of another partition (another
  tenant's, say), or, in a model read, one whose key does not hold the key attributes of what
  the query reads raises `InvalidCursorError` (a `ValidationError`) before any request: answer
  it as invalid input (400). A cursor of another query of the same partition (a users listing's
  cursor given to the projects listing of one tenant) raises it too, when the query runs, if its
  key is outside the query's sort key condition (an index whose sort key does not tell them apart accepts it). Dict-level reads leave the key attributes to DynamoDB (their key
  names would take a `DescribeTable` request). Cursors longer than any key needs (65,536 characters) are refused before they are
  decoded.
- By default, cursors are base64url JSON of the last evaluated key: URL-safe, but anyone can read
  the key values in them and change them. A cursor whose key is outside the query's sort key
  condition (another entity's listing of the partition, another range) raises
  `InvalidCursorError` before the request, sealed or not; within the condition a client can
  start anywhere, and the query's own conditions still decide what it returns. The partition key
  of the query must come from your own code, never from a cursor.

### Sealed cursors

Give the client a `cursor_secret` and it seals every cursor it hands out: encrypted and
authenticated (AES-256-GCM-SIV), and bound to the operation (query or scan), the query's table,
index and partition (and a sort key value its key condition fixes, and a scan's segment). Clients can no longer read the key values in a cursor (an
email address in a key), forge one, or take one to another partition or index; `after()` refuses anything
else, unsealed cursors included, with `InvalidCursorError`
([ADR 0031](../adr/0031-sealed-cursors.md)).

<!-- example: no-run: reads a secret from the environment and connects to AWS -->
```python
import os

import dynamoxy

client = dynamoxy.Client(
    region="eu-west-1",
    # A random secret of at least 32 bytes: python -c "import secrets; print(secrets.token_urlsafe(32))"
    cursor_secret=os.environ["CURSOR_SECRET"],
)
```

- Keep the secret with your other application secrets, and give every instance of the service
  the same one: a cursor one instance sealed opens on another.
- To rotate, pass a list: `cursor_secret=[new, old]`. The first seals new cursors, every one
  opens them; drop the old secret once the cursors sealed with it no longer matter.
- Turning sealing on (or changing the only secret) invalidates the cursors clients hold: they get
  `InvalidCursorError` (400) and start from the first page.
- Cursors do not expire, and a cursor of staging does not open in production (other table
  names). A raw `LastEvaluatedKey` passed to `after()` as a `dict` is trusted code's and is not
  sealed.

### Reading ahead

Iteration, `pages()` and `all()` ask for a page only when the previous one has been handed
over, so each page costs its round trip plus what happens to it: decoding, hydration, and the
work your loop does with it. `prefetch(pages=1)` requests up to `pages` pages ahead: the request
for the next page starts as soon as a page arrives, so its round trip overlaps with that work.

<!-- example: setup
async def migrate(order: Order) -> None: ...
-->

```python
async for order in orders.query(Order.customer_id.eq("c1")).prefetch():  # exports, backfills, migrations
    await migrate(order)
paid = await orders.query(Order.status.eq("paid"), index="by_status").hydrate().prefetch(2).all()
```

Pages, cursors, limits and errors are those of a read without it; an error of a request made
ahead is raised when the read reaches its page. The requests ahead (like the segments of a
parallel scan) are made in a task beside the reader, and so their middleware runs there: when it
cancels that task, the read raises `asyncio.CancelledError`, as it does when the same middleware
cancels a read without `prefetch()`. When a read stops early (`break`, `first()`, a
limit), the requests ahead are cancelled, but up to `pages` pages may have been read for
nothing, and their read capacity is consumed. With a round trip of 5 ms and 5 ms of work per
page, 20 pages took 340 ms one after the other and 185 ms with `prefetch()` (in memory, with
injected latency); a loop that does nothing with its pages gains little. `page()` and `count()`
make one request at a time, and a parallel scan (`segments(n)`) overlaps its segments already.

## Indexes and projections

```python
await orders.query(Order.customer_id.eq("c1"), index=Order.by_customer).descending().first()
await orders.query(Order.status.eq("paid"), index="by_status").hydrate().all()   # fetch full items
await orders.query(Order.customer_id.eq("c1")).project(Order.order_id, Order.status).all()  # dicts
```

Global secondary indexes are eventually consistent and cannot be read with `consistent=True`
(see [Consistency](#consistency)).

### Partial instances

`.project(..., as_model=True)` returns instances of the model that hold the attributes read,
plus the key attributes, which are always read, instead of dicts. An aggregation over many items
then reads only what it needs and keeps the model's properties and methods:

```python
sales = await client.model(Sale).scan().segments(8).project(Sale.amount, Sale.vat, as_model=True).all()
revenue = sum((sale.gross for sale in sales), Decimal(0))  # a property of Sale
```

The fields left out take what a missing attribute reads as (`None`, an empty set, their
default), and required ones stay unset: reading one raises `AttributeError` with a message that
says it was not read (pydantic's `model_construct()` builds such instances of pydantic models).
A default whose factory takes the other values (`default_factory=lambda values: ...`) is computed
only from the values the projection read, for a field it read; it stays unset otherwise, since
the defaults of fields left out are not the stored values.
A partial instance is bound to its repository but not loaded, and keeps the key of its item as
read. `update()`, `delete()` and `refresh()` work on it by that key (unique guards and derived
attributes are read from the stored item, and the version is checked when it was read);
`update()` and `refresh()` leave it complete, with the item as stored, also in transactions,
while after `delete()` it stays partial. `create()`, `put()`, `save()`, upserts, batch puts,
transaction writes (`batch_writer().put()` at once), `copy()` and `copy.replace()` of it raise
`ValueError`, since they would store (or copy and validate) made-up values of the fields it did
not read; `copy.copy()` duplicates it, still partial. `after_load` hooks do not run for partial
instances, and
`as_model=True` takes whole attributes (`Sale.amount`, not `Sale.lines[0]`). It also reads the
entries of a `KEYS_ONLY` or `INCLUDE` global index as instances, from the attributes the index
holds.

Entries of an index with a `KEYS_ONLY` or `INCLUDE` projection hold only some attributes:

- Model reads of such a *global* index raise `ValueError` before any request, unless they add
  `.hydrate()` (the full items, with `BatchGetItem`) or `.project(...)` (dicts of the attributes
  the index holds, or [partial instances](#partial-instances) with `as_model=True`): a complete
  instance made from an entry would show defaults instead of the stored values, and writing it
  would store them. `count()` and `exists()` need neither.
- Model reads of such a *local* index ask DynamoDB for every attribute (`Select=ALL_ATTRIBUTES`),
  and its `.project(...)` may name attributes the index does not hold: DynamoDB reads the rest
  from the table, at the cost of a read of each item besides the index entries (a 1 MB page
  holds fewer items too).
- `.project(...)` of a *global* index that names an attribute the index does not hold raises
  `ValidationError`, since DynamoDB refuses it, unless the query adds `.hydrate()`: then the index is
  read for the keys and the attributes come from the full items.
- A filter on an attribute an index does not hold raises `ValidationError` in a query, global or
  local (DynamoDB refuses it, also when the query reads the items from the table), and
  `ValueError` in a scan of a global index (it filters the entries and would never match). A scan of a local index that
  returns the items it reads from the table filters them; one that counts, hydrates or projects
  only what the index holds filters the entries, and raises `ValueError` too. Otherwise filter the
  hydrated items in Python, or project the attribute into the index.
- For models with an entity type (single-table design), dynamoxy projects the type attribute
  into such indexes when it creates them, and their reads filter on it. DynamoDB refuses queries
  of an index that does not hold it (created by other tools, or by dynamoxy 0.2) with a
  `ValidationError` ("does not project one or more filter attributes: [_type, _type]"): add the
  type attribute to its projection, which means creating the index again. Scans of such an index
  read entries without a type, and `.hydrate()` checks the entity of the full items
  ([ADR 0021](../adr/0021-index-reads-follow-dynamodbs-refusals.md)).

## Scans

<!-- example: setup
worker_index = 0
-->

```python
async for user in users.scan().filter(User.visits > 100):  # or User.scan(client).filter(...)
    ...
total = await users.scan().count()
everything = await users.scan().segments(8).all()        # parallel segments
mine = await users.scan().segment(worker_index, 8).all() # one segment per worker process
```

Scans read the whole table (or index) and cost accordingly. Use them for maintenance jobs,
exports and migrations, not request paths. Repository scans only return the model's items (entity
filter in shared tables, guard items excluded). `segments(n)` splits the scan into `n` segments
and reads 16 of them at once, each to its end before the next one starts, so `n` sets how the
table is split and `concurrency=` how many Scan requests are in flight:
`users.scan().segments(1000, concurrency=32)`. Choose both in code or configuration, never from a
request. `segments(n)` reads every segment from its start: continue a scan with one segment's
cursor, `.segment(index, total).after(cursor)`. A segment's cursor continues only that segment:
another segment, another number of segments or a whole scan refuses it with `InvalidCursorError`
before any request (an unsealed cursor records its segment, a sealed one is bound to it).

## Items that do not decode

Stored values decode exactly or not at all ([ADR 0015](../adr/0015-stored-values-decode-exactly.md)):
an item written with another type, or without a required field, raises `ItemDecodeError`, and a
query, scan or `batch_get()` that meets one stops there, before it returns any item of that page
(`.project(...)` to dicts returns such a value as stored).
A migration, an export or a report that must read the others gives such items to a handler:

<!-- example: setup
from typing import Any

await users.table.put({"user_id": "u3", "email": "cy@example.com", "visits": "many"})  # another writer
-->

```python
set_aside: list[dict[str, Any]] = []


async def report(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
    set_aside.append(item)  # as stored; error.key and error.errors say which item and what is wrong


readable = await users.scan().on_decode_error(report).all()
found = await users.batch_get([User.user_id.eq("u1"), User.user_id.eq("u3")], on_decode_error=report)
```

<!-- example: setup
assert [item["user_id"] for item in set_aside] == ["u3", "u3"]
assert [user.user_id for user in found] == ["u1"]
await users.table.delete({"user_id": "u3"})
-->

- Queries, scans and the reads of a collection take `.on_decode_error(handler)`, `batch_get()` an
  argument of that name. The handler is a function of the error and the item as stored, sync or
  async; it is called for one item at a time (one per segment in a parallel scan), when the page
  that holds the item is decoded, before the page's items are returned.
- Each item left out also emits `item.decode_failed` (a warning) with the table, the model and the
  names of the fields: never values or keys.
- An item left out does not count toward `limit()`, so `first()` returns the first item that
  decodes. A cursor is never past an item that was neither returned nor given to the handler:
  reading on from it loses none, and repeats none.
- What the handler raises ends the read, before its page is returned: continue from the cursor of
  the page before, and the handler is given that page's items again. Leaving a parallel scan early
  (`break`) cancels the handlers its other segments are running; reaching its limit waits for them.
- `count()` and `exists()` decode nothing, and count such items too. A `batch_get()` whose keys
  DynamoDB left unprocessed raises `UnprocessedItemsError` before it calls the handler, and returns none
  of the items it read. For a partial answer (a list page under a deadline), make a call for each 100 keys
  with `asyncio.gather()`, and catch the error in each: only that call's keys are missing.

## Counting

`await users.count()` scans the model's items; `await orders.count(Order.customer_id.eq("c1"))`
counts a partition with a query. Both read every matching item (without transferring them), and
ignore a `.project(...)`. A read whose items dynamoxy checks on the client, for a condition on a key
attribute of what a query reads (where DynamoDB refuses filters: the prefix of a model's sort keys
once `where()` replaced it, or the entities of a collection that mixes entity names and sort key
prefixes), transfers the keys and what the checks read instead, at the same read capacity, and
counts the items that pass, as iterating it returns them. A parallel scan counts every segment from
its start, so `scan().segments(n).after(cursor).count()` raises `TypeError`, as iterating it does.
For counters that must be cheap, maintain them in an item with `update(..., X.count.add(1))`.

## Collections

`client.collection(Customer, Order)` reads several entity types of one table at once and decodes
each item into its model by the type attribute:

```python
items = await client.collection(Customer, Order).query(Customer.customer_id.eq("c1")).all()
customer = next(item for item in items if isinstance(item, Customer))
```
