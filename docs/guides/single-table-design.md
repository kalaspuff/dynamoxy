# Single-table design

Single-table design stores several entity types in one table, so that related items share a
partition and one query returns them together. dynamoxy supports it with entities, key
templates, derived index keys and collections.

<!-- example: setup
from datetime import UTC, datetime
from enum import StrEnum

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, field, partition_key, sort_key


class OrderStatus(StrEnum):
    NEW = "new"
    PAID = "paid"
-->

```python
class Customer(Model, table="app", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    name: Attr[str]


class Order(Model, table="app", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    status: Attr[OrderStatus] = field(default=OrderStatus.NEW)
    placed_at: Attr[datetime]
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    gsi1sk: Attr[str] = field(template="{placed_at}")

    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)
```

## Entities

`entity="Order"` stores the entity name in a type attribute (`_type` by default;
`type_attribute=` changes it). Repository reads filter on it, so `orders.scan()` returns orders
only, and collections use it to decode mixed results. Entity names are part of the stored format:
renaming one needs a data migration.

### Entities of an existing layout

Tables designed without dynamoxy usually tell their rows apart without a `_type`: by a prefix of
the sort key (`round#0001`, `message#...`), or by an attribute of their own that is often an
index key (`record_type = "plan"`). Declare such entities as they are stored, and their items
need no migration (where their keys hold values that no attribute does, see
[Values that only the keys hold](#values-that-only-the-keys-hold)):

```python
class Round(dynamoxy.Model, table="plans", entity=dynamoxy.SortKeyPrefix("round#")):
    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    number: Attr[int] = field(default=0)


class Plan(dynamoxy.Model, table="plans", entity=dynamoxy.FieldValue("record_type", "plan")):
    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    record_type: Attr[str] = field(template="plan")
    title: Attr[str] = field(default="")

    by_type = dynamoxy.GlobalIndex("by-type", partition_key=record_type, sort_key=sk)
```

- `SortKeyPrefix(prefix)`: queries of the model add `begins_with` on the sort key to the key
  condition (a check on the client once `where()` replaces it), scans and other indexes filter on
  it, and writes, keys (also of `get()`) and sort key values of queries that do not start with the
  prefix raise `ValidationError` before any request, since they would address another entity's
  item. The sort key must be text. Where one prefix starts another (`order#` and `order#line#`),
  the longest one that fits an item has it: reads of the `order#` model leave the lines out
  (queries of the table check that on the client, so `count()` reads the keys of the items), and
  its writes refuse their keys.
- `FieldValue(attribute, value)` works like `type_attribute=attribute, entity=value`: reads filter
  on it and every write stores it. Unlike a type attribute, it may be a field, so that an index can
  be declared on it; the field then holds the value as a constant template,
  `field(template="plan")`, which nothing can set to another entity's. A query of an index whose
  partition key it is reads the partition of the model's value (another value's partition holds
  none of the model's items: such a query reads nothing, without a request). A query of an index
  whose sort key it is selects the model's items with that constant, and checks the entity on the
  client once `where()` replaces the condition (or a sort key value is given), since DynamoDB
  refuses a filter on a key attribute of what a query reads.
- Collections, reads by key, `from_item()` and `dynamoxy.streams.changes()` tell the items apart
  the same way: an item whose sort key starts with a model's prefix is that model's (the longest
  prefix wins), also for a model with a type attribute that the item does not carry, and
  `from_item()` of another model's item raises `ItemDecodeError` naming it.

Reads by key see the model's own items, as queries and scans do
([ADR 0027](../adr/0027-reads-by-key-find-the-models-own-items.md)). Where the item with a key is
another model's (its type attribute names another model of the table, or another model's sort
key prefix claims it), `get()` returns `None`, `exists()` returns `False`, `batch_get()` and
`client.transact_get()` skip it as a missing key, and `get_or_raise()` and `refresh()` raise
`ItemNotFoundError`, whose message names the other model. So a table that holds many rows of one
entity and a settings row under a well-known id reads ids from user input without a special case:

<!-- example: setup
class Run(Model, table="runs", entity="Run"):
    run_id: Attr[str] = partition_key()


class Settings(Model, table="runs", entity="Settings"):
    run_id: Attr[str] = partition_key(default="settings")


client = dynamoxy.testing.memory_client(tables=(Customer, Order, Round, Plan, Run, Settings))
await Settings.create(client)
run_id = "settings"
-->

```python
await client.model(Run).get(Run.run_id.eq(run_id))  # None where run_id is "settings", the Settings row's id
```

Writes by key are not checked against the entity before they are made: an update of another
model's key is applied, and then raises `ItemDecodeError` saying so. In a transaction, `batch_delete()` and `delete_many()` (of a
model without `unique` fields), such an update or delete by key raises nothing. A model without an entity
refuses the keys that another model's sort key prefix claims (below).

A subclass of a model is a model of its own (`class Admin(Member, entity="Admin")`), with its own
repository: a repository of `Member` raises `TypeError` for an `Admin` instance, which it would
store as a `Member` without the subclass's fields, and finds no `Member` where an `Admin` is
stored. Write and read such items through `client.model(Admin)`, or a collection.

### The table's other rows

A layout often keeps one or two rows under a fixed or prefixed sort key (a thread's header, its
tags) next to many rows whose sort keys are ids or hashes without a common prefix (its replies).
Declare entities for the prefixed rows and none for the rest: a model without an entity reads as
its own the items that no other model of its table claims, by an entity name, a `FieldValue` or a
`SortKeyPrefix`
([ADR 0028](../adr/0028-models-without-an-entity-read-the-items-no-other-model-claims.md)).

<!-- example: setup
threads = client.table("threads")
await threads.create(partition_key=("thread", "S"), sort_key=("sk", "S"))
await threads.put({"thread": "t", "sk": "header", "title": "Welcome"})
await threads.put({"thread": "t", "sk": "tag#news", "tag": "news"})
await threads.put({"thread": "t", "sk": "01JF3X", "body": "Hello"})
-->

```python
class Header(dynamoxy.Model, table="threads", entity=dynamoxy.SortKeyPrefix("header")):
    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(default="header")
    title: Attr[str]


class Tagged(dynamoxy.Model, table="threads", entity=dynamoxy.SortKeyPrefix("tag#")):
    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    tag: Attr[str]


class Reply(dynamoxy.Model, table="threads"):  # no entity: the table's other rows
    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()  # ids, without a common prefix
    body: Attr[str]


await client.model(Reply).get(Reply.thread.eq("t"), Reply.sk.eq("header"))  # None: that item is a Header
replies = await client.model(Reply).query(Reply.thread.eq("t")).all()  # the replies, not the header or tags
```

<!-- example: setup
assert [reply.body for reply in replies] == ["Hello"]
-->

- Reads by key find no item where another model claims the item, as for models with an entity
  (above), and `from_item()` of such an item raises `ItemDecodeError` naming the model.
- Queries and scans leave such items out: with a filter where DynamoDB takes one, and with a check
  on the client where it does not, as for the other models' prefixes in a query of the table (no
  key condition says "does not begin with"). The items left out still consume read capacity, and
  `count()` of such a query transfers the keys of the items it reads. On an index that does not
  hold another model's type attribute, only `hydrate()` tells that model's entries apart.
- Writes refuse a key that another model's sort key prefix claims, with `ValidationError` before any
  request (`Reply.create(client, thread="t", sk="header", body="...")`): the item would be a
  `Header`, which reads of `Reply` leave out. A key holds no type attribute, so a write by key
  cannot tell an item that another model claims by its entity name or `FieldValue`: as for models
  with an entity, an update or delete by key of such an item is applied, and then raises
  `ItemDecodeError` saying so, or nothing in a transaction or batch.
- `dynamoxy.streams.changes()` gives it the items that no other model of the table claims, also a
  model that was not given (an entity name that no model has is skipped when a model with `entity=` is given too), and `verify_unique()` audits its own items only.
- The other models are those defined for the table: a model defined later claims its items from
  then on. Two models without an entity in one table still read each other's items.

## Key templates

`template="ORDER#{order_id}"` renders the key from other fields with their stored form (enums as
values, datetimes as ISO text, numbers as text). Numbers are rendered as DynamoDB stores them
(`Decimal("1.50")` as `1.5`, also in union and `Any` fields) and datetimes formatted with a spec (`{placed_at:%Y-%m}`) are
formatted in UTC, so an item read back renders the same key. DynamoDB sorts keys as text, where `EVENT#10` comes before
`EVENT#9`: pad a number that a sort key orders by (`template="EVENT#{seq:08d}"`). Templated fields:

- are never passed to the constructor and are recomputed on every write: on the instance they are
  `None` before the first one, and keep the old text after a change of a field they use until the next;
- are rendered, not parsed: items must store the fields a template uses, unless those are declared
  with `from_key` (see [Values that only the keys hold](#values-that-only-the-keys-hold));
- are recomputed by `update()` when a field they use changes, including `updated_at` and
  `version` (dynamoxy reads the item first if the template needs a field that an update by key neither sets
  nor has in its key; an instance that was not loaded counts as a key, since its values need not be the
  stored ones). Changes by arithmetic or functions (`add`, `increment`, `set(path + 1)`,
  `set_if_not_exists`) are evaluated on the item as dynamoxy last read it, and the update
  requires that the fields it took from that item are unchanged (for a loaded versioned instance,
  its version check does, and a stale one raises `VersionConflictError`). When another writer
  changed them since, `update()` reads the item again and renders the attribute from it; in a
  transaction the operation fails (`ConditionalCheckFailedError` among the cancellation reasons);
- accept the fields they use in reads: `orders.get(Order.customer_id.eq("c1"),
  Order.order_id.eq("o1"))`, `orders.query(Order.customer_id.eq("c1"))`,
  `Order.key(Order.customer_id.eq(...), Order.order_id.eq(...))`. A sort key may repeat fields of
  the partition key (`"ORG#{org_id}"` and `"MEMBER#{org_id}#{user_id}"`):
  `memberships.query(Membership.org_id.eq("o1"), Membership.user_id.eq("u1"))` selects the sort key
  too.

When a model's sort key template starts with a constant (`"ORDER#"`) and a query gives only the
partition key, dynamoxy adds `begins_with(sk, "ORDER#")`, so
`orders.query(Order.customer_id.eq("c1"))` does not return the customer profile. A `where()`
condition replaces it, since DynamoDB takes one sort key condition per query:
`orders.query(Order.customer_id.eq("c1")).where(Order.sk.begins_with("ORDER#2026-05"))`. The entity
type still keeps other models out (`Order.sk >= "ORDER#2026"` would reach the profile otherwise).

### Separators in values

The characters of a template's own text that are not letters or digits (`#` in
`"ORDER#{order_id}"`) are its separators, and the text values (and the text of lists and maps) of the fields it reads must not
contain them: `order_id="5#LINE#1"` would render the sort key of another item (a line of order 5),
and a write would replace it. Such a value raises `ValidationError` before any request, wherever
the field's values are checked: the constructor (of native models; a pydantic model's is
pydantic's, and the write refuses the value), every write, update actions and keys built from
field values. Its `.errors` hold a `FieldError` for the field, and the message names the separator,
not the value ([ADR 0037](../adr/0037-key-template-values-hold-no-separator.md)). Numbers,
datetimes, UUIDs and enum members are not checked; characters the template does not use (`@`,
`-`, `/`) are values like any other.

An `update()` checks what it computes too, once it knows the value: a copied field (`Order.label.set(Order.note)`), a list that
`append()` made longer, a member of a map. Values that it leaves as they are may hold a separator, as items stored before the template had it do.

**Put a separator between any two values.** Letters and digits separate nothing, as every text holds them:
`"T{tenant_id}U{user_id}"` renders `T1U2U3` for tenant `1` with user `2U3` and for tenant `1U2` with user `3`. A user
who chooses such an id would read and replace the other tenant's item. dynamoxy refuses such a template of a table key, an index
key or a `unique` value with `TypeError` when the model is first used, and the message shows two sets of values with one key. Write
`"T#{tenant_id}#U#{user_id}"`.

Values that cannot run into each other need no separator, and stay allowed: UUIDs, dates and ISO times, a number beside a
letter (`"T{tenant_id}U{n}"`), members of an `Enum` of which none starts another, text with a `pattern=` or of a fixed length
(`min_length=2, max_length=2`), and a padded number whose bounds fit its width (`{n:03d}` with `ge=0, le=999`; without
them, 1000 has four digits). Constraints do not count if the field has validators too, which may change the value after them.
Pydantic's lengths and bounds count as well, and writes then check them again, also of an instance from `model_copy(update=...)`. Its
`pattern=` does not count: put a separator there, or use a fixed length. An `update()` whose arithmetic (`add()`) breaks a bound that an
index key or unique value relies on raises `ValidationError` before anything is written.
What a codec of your own writes is not known: put a separator beside it, and let it write none.

A format that cuts text (`{user_id:.8}`) or pads it (`{user_id:>8}`) gives different values one text on its own. That is
not refused, as it may be meant (`{created_at:%Y-%m}`, a partition for each month): don't use one where the key has to tell the values apart.

Where a table's keys have such a form already, name the choice, and make sure in your code that no two items get one key
(here, by issuing the ids yourself):

```python
class LegacyMember(dynamoxy.Model, table="legacy"):
    pk: Attr[str] = partition_key(
        template=dynamoxy.KeyTemplate("T{tenant_id}U{user_id}", allow_ambiguous=True)
    )
    tenant_id: Attr[str]
    user_id: Attr[str]
```

For the table's key and `unique` values, your code then has to keep the values apart. The key of an index may be shared, but a query for one pair of
values returns the items of the other pair too: filter on the fields as well
(`.filter((Entry.region == region) & (Entry.branch == branch))`).

A separator would change the keys of the stored items; [the upgrade notes](../../CHANGELOG.md#ambiguous-key-templates)
say how to move them ([ADR 0067](../adr/0067-a-key-says-its-values.md)).

A layout whose values must hold a separator names their fields in a `dynamoxy.KeyTemplate`. One field of a
template can do so, as the separators of the others still tell the values apart; with two, the template needs `allow_ambiguous=True` as well:

```python
class StoredFile(dynamoxy.Model, table="app", entity="StoredFile"):
    pk: Attr[str] = partition_key(template="DRIVE#{drive_id}")
    sk: Attr[str] = sort_key(template=dynamoxy.KeyTemplate("FILE#{path}", allow_separators=["path"]))
    drive_id: Attr[str]
    path: Attr[str]
```

Items stored before with such values (or by another writer) read as before: queries return them,
and reads by their stored key find them. Writing the value again is refused, as a new one is.

### Stored keys

A value of the key field itself is the key as stored: `orders.get(Order.pk.eq("CUSTOMER#c1"),
Order.sk.eq("ORDER#o1"))`. It must have the template's form, its text in order with anything in
place of each field, and a constant template must be given as itself: a field value where the stored
key belongs, as in `orders.get(Order.pk.eq("c1"), Order.sk.eq("o1"))`, raises `ValidationError`
before any request, naming the fields to pass instead (`Order.customer_id.eq(...)`). It would
address an item that no write of the model stores.

### Values that only the keys hold

Another service may have written items whose keys hold values that no attribute does:
`DEVICE#<id>` and `EVT#<time>#<number>`. Declare those fields with `from_key=True`, and they are read
from the stored key ([ADR 0061](../adr/0061-fields-read-from-stored-keys.md)):

<!-- example: setup
from datetime import UTC, datetime
from decimal import Decimal

devices = client.table("devices")
await devices.create(partition_key=("pk", "S"), sort_key=("sk", "S"))
await devices.put({"pk": "DEVICE#d1", "sk": "EVT#2026-05-01T12:00:00.000000+00:00#000007", "celsius": Decimal("21.5")})
await devices.put({"pk": "DEVICE#d1", "sk": "EVT#2026-05-02T12:00:00.000000+00:00#000008", "celsius": Decimal("19")})
-->

```python
class Reading(dynamoxy.Model, table="devices", entity=dynamoxy.SortKeyPrefix("EVT#"), write_ids=False):
    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    sk: Attr[str] = sort_key(template="EVT#{at}#{seq:06d}")
    device_id: Attr[str] = field(from_key=True)
    at: Attr[datetime] = field(from_key=True)
    seq: Attr[int] = field(from_key=True)
    celsius: Attr[Decimal]


readings = client.model(Reading)
latest = await readings.query(Reading.device_id.eq("d1")).descending().first()  # latest.at, latest.seq
may = readings.query(Reading.device_id.eq("d1")).where(Reading.sk.begins_with("EVT#2026-05"))
```

<!-- example: setup
assert latest is not None and (latest.at, latest.seq) == (datetime(2026, 5, 2, 12, tzinfo=UTC), 8)
assert await may.count() == 2
await latest.save()
assert set((await devices.scan().all())[1]) == {"pk", "sk", "celsius"}
-->

- **Writes keep the layout.** The fields are not stored. For items without any attribute the old
  service does not know, also turn off write ids (`write_ids=False`) and tell the entity by
  `SortKeyPrefix` or `FieldValue`, since an entity name adds `_type`. An attribute that happens to have the
  field's name is kept, and not read.
- **Reads take the fields** as they take any field of a template, in `get()`, `query()`, `batch_get()`
  and writes by key. Partial instances and entries of a `KEYS_ONLY` index have them too.
- **DynamoDB cannot see them.** A condition, filter, projection or update of such a field raises
  `ValidationError` before any request, rather than match nothing. Compare the stored key instead
  (`Reading.sk.begins_with(...)`, `between()`), or the instances in Python. A `unique` field, an index key and
  `Projection.include()` need an attribute, and are refused when the class is defined. For an index on such a value,
  add an attribute that is stored: `device: Attr[str] = field(template="{device_id}")`.
- **Templates that leave doubt are refused** when the class is defined, with a `TypeError` that says why: a separator must always stand
  between any two values, at most one of a key's values may hold a separator (`allow_separators`, or the `:` of a
  datetime in `"{at}:{seq}"`), and a format must not lose a part of the value (`{at:%Y-%m}`).
- **Keys must have the form that the model writes.** A key that does not match the template, or that holds a
  value in another form (`12:00:00Z` where the field writes `12:00:00.000000+00:00`, `7` where it writes
  `000007`), raises `ItemDecodeError`. Its message names the key's attribute and never the
  key. If it loaded, `get()` with the values it shows would not find it. Declare the field with a codec that writes the stored form
  (or as `str`):

```python
class Seconds(dynamoxy.codecs.DateTimeCodec):
    """Times as ``2026-05-01T12:00:00Z``."""

    def validate(self, value: object) -> datetime:
        return super().validate(value).replace(microsecond=0)  # as a read returns it

    def encode(self, value: datetime) -> str:
        return str(super().encode(value))[:19] + "Z"


class Alarm(dynamoxy.Model, table="devices", entity=dynamoxy.SortKeyPrefix("ALARM#"), write_ids=False):
    pk: Attr[str] = partition_key(template="DEVICE#{device_id}")
    sk: Attr[str] = sort_key(template="ALARM#{at}")
    device_id: Attr[str] = field(from_key=True)
    at: Attr[datetime] = field(from_key=True, codec=Seconds())
```

<!-- example: setup
await devices.put({"pk": "DEVICE#d1", "sk": "ALARM#2026-05-01T12:00:00Z"})
(alarm,) = await client.model(Alarm).query(Alarm.device_id.eq("d1")).all()
assert alarm.at == datetime(2026, 5, 1, 12, tzinfo=UTC)
-->

To move such a table to stored fields, declare them `field(from_key="if_missing")`. Items that have the
attribute read it, and others read the key. Every write of a whole item stores the fields (an `update()` writes
only what it is given), and `await readings.rewrite(lambda item: item)` adds them to the items that lack them. While
some do, conditions on the fields stay refused, and an index that leaves the attributes out needs `hydrate()`; remove `from_key` when the rewrite is done.

## Generic indexes

Overloaded index keys (`gsi1pk`, `gsi1sk`) let one index serve several access patterns. Declare
them as templated fields and the index on them; query by the template's fields:

<!-- example: setup
orders = client.model(Order)
await Customer.create(client, customer_id="c1", name="Ada")
await Order.create(client, customer_id="c1", order_id="o1", status=OrderStatus.PAID, placed_at=datetime.now(UTC))
-->

```python
paid = await orders.query(Order.status.eq(OrderStatus.PAID), index=Order.by_status).all()
```

Models that should not appear in an index simply have no such fields (sparse index). An item
stays out of it too while a field the template uses is `None`, or a value its codec stores as
no attribute (an empty set, or `""` with a codec that stores it as nothing): the derived
attribute is then not stored at all, on writes and updates alike, and a query of the index with
such a value raises `ValidationError` before any request, since no item can have that key.

An index with a `KEYS_ONLY` or `INCLUDE` projection of a model with an entity type also holds
the type attribute when dynamoxy creates it, so that queries can filter on it (DynamoDB refuses
queries of an index that does not hold it). Read the full items
with `.hydrate()`, or dicts with `.project(...)` (see
[indexes and projections](reading-data.md#indexes-and-projections)).

## Collections

```python
items = await client.collection(Customer, Order).query(Customer.customer_id.eq("c1")).all()
for item in items:
    match item:
        case Customer():
            ...
        case Order():
            ...
```

<!-- example: setup
assert len(paid) == 1 and len(items) == 2
-->

A collection reads a partition (or scans the table) once and decodes each item by its entity.
When its models have partitions of different forms (`TEAM#{id}`, `PERSON#{id}`), the partition is that of the model whose
field you give: `Person.id.eq("1")` reads `PERSON#1`. When that model's key needs other fields too, the first model that can
make a key of the fields given does.
Items of entities not in the collection are skipped.

## Deleting an item collection

A tenant is often one partition: its documents, its members, their settings. Guard items of unique values are not in it (each
has a partition of its own), and a batch write of the members' keys would leave them behind, so the emails would stay taken.
Read the collection, delete the items of models with unique values with
[`delete_many()`](constraints-and-concurrency.md#unique-values), and the others in batches:

<!-- example: setup
class Member(Model, table="tenants", entity="Member"):
    pk: Attr[str] = partition_key(template="TENANT#{tenant_id}")
    sk: Attr[str] = sort_key(template="MEMBER#{member_id}")
    tenant_id: Attr[str]
    member_id: Attr[str]
    email: Attr[str] = field(unique=True)


class Document(Model, table="tenants", entity="Document"):
    pk: Attr[str] = partition_key(template="TENANT#{tenant_id}")
    sk: Attr[str] = sort_key(template="DOC#{document_id}")
    tenant_id: Attr[str]
    document_id: Attr[str]


client = dynamoxy.testing.memory_client(tables=(Member, Document))
for number in range(130):
    await Member.create(client, tenant_id="t1", member_id=f"m{number}", email=f"m{number}@example.com")
    await Document.create(client, tenant_id="t1", document_id=f"d{number}")
-->

```python
async def delete_tenant(client: dynamoxy.Client, tenant_id: str) -> None:
    """Deletes every item of a tenant, guard items included. Safe to call again."""
    members, documents = client.model(Member), client.model(Document)
    everything = client.collection(Member, Document).query(Member.tenant_id.eq(tenant_id), consistent=True)
    for _ in range(5):
        items = await everything.all()
        if not items:
            return
        await documents.batch_delete(item for item in items if isinstance(item, Document))
        try:
            await members.delete_many(item for item in items if isinstance(item, Member))
        except dynamoxy.ItemsNotDeletedError as error:
            if error.error is not None:
                raise  # throttling, the network, a permission: run the job again later
            # Other writers changed some members since the query: the next pass reads them again.
    raise RuntimeError(f"tenant {tenant_id} is still written to")


await delete_tenant(client, "t1")
```

<!-- example: setup
assert await client.table("tenants").scan(consistent=True).all() == []
-->

- Stop the writes first: mark the tenant as `deleting` in an item outside of the partition, and have the application refuse writes for it.
  An item created behind the query would otherwise stay.
- The last pass reads the partition once more, and ends the job only when nothing is left. A job that crashed or was cancelled runs
  again from the start: what is gone is not read again.
- The collection has to name every model of the partition: it skips the items of others.
- Instances are deleted on condition of their `version()`. To delete whatever is stored now, pass keys instead:
  `members.delete_many([(Member.tenant_id.eq(m.tenant_id), Member.member_id.eq(m.member_id)) for m in found])`. `delete_many()`
  reads them again for their guards, and runs no hooks.
- For a partition that does not fit into memory, handle each page: `async for page in everything.pages():` and `page.items`.

## Creating the table

`client.create_tables(Customer, Order)` merges the models of a table: key schema, attribute
definitions and every index. Models sharing a table must agree on key attribute names and types
(dynamoxy raises `TypeError` otherwise).

## Tips

- Start from access patterns: list every query the application needs, then design keys.
- Keep partition keys high-cardinality; avoid one hot partition for all writes.
- Use `begins_with` on sort keys for hierarchies (`ORDER#2026-05#o1`).
- Keep item collections (all items of one partition key) below 10 GB when using local indexes.
