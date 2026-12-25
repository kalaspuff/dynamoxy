# Low-level access

Models are the main API, but some tasks need raw items: migrations, admin tools, tables owned by
other services, or data whose shape varies.

## The dict-level table API

<!-- example: setup
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key

client = dynamoxy.testing.memory_client()
await client.table("legacy").create(partition_key=("pk", "S"), sort_key=("sk", "N"))
new_items = [{"pk": "b", "sk": n} for n in range(30)]
old_keys = [{"pk": "c", "sk": 1}]
keys = [{"pk": "b", "sk": 1}, {"pk": "b", "sk": 2}]
-->

```python
from dynamoxy import F

table = client.table("legacy")   # logical name (prefix and table_names apply)

await table.put({"pk": "a", "sk": 1, "data": {"x": 1}}, condition=F("pk").not_exists())
item = await table.get({"pk": "a", "sk": 1}, consistent=True, projection=["data"])
new = await table.update({"pk": "a", "sk": 1}, F("data", "x").add(1), return_values="ALL_NEW")
old = await table.delete({"pk": "a", "sk": 1}, return_old=True)

rows = await table.query(F("pk") == "a", F("sk") >= 10, index=None).filter(F("data").exists()).all()
everything = await table.scan().segments(4).all()
await table.batch_write(puts=new_items, deletes=old_keys)
found = await table.batch_get(keys)
```

Items are dicts of plain Python values: `str`, `int`/`Decimal` (numbers read back as `int` when
whole, else `Decimal`), `float` (written), `bytes`, `bool`, `None`, `list`, `dict`, `set`
(non-empty, of one type). Paths are untyped (`F("a", "b")`, `F("list")[0]`), but conditions and
update actions work exactly like typed paths.

`update()` creates the item when it is missing, like DynamoDB's `UpdateItem`, unless its actions
only remove attributes or set elements: then DynamoDB stores nothing and returns no attributes
(`None`).

`query()` and `scan()` take `index=` and `consistent=True` like repositories. A table does not know
which of its indexes are global, so DynamoDB itself refuses a consistent read of a global secondary
index (`ValidationError`).

### Batches of raw items

`batch_write()` takes any number of writes, each key once: DynamoDB refuses a request (25 writes) that
names a key twice, and dynamoxy sends the requests of a larger batch in parallel, so that of two writes of
one key either could be the one stored. A batch of more than 25 writes that has one raises
`ValidationError` before anything is sent, with their positions (`puts[31] has the same key as puts[4]`).
Remove one, or use `client.batch_writer()` and give `put_item()` the item's `key=`: the last write wins.

dynamoxy looks up the table's key attributes for that check, once per client and table, with
`DescribeTable`. A role without `dynamodb:DescribeTable` can still write: the check is left out, and you
have to keep the keys apart yourself.

## PartiQL

<!-- example: setup
await client.table("prod-users").create(partition_key=("user_id", "S"))
await client.table("prod-users").batch_write(puts=[{"user_id": "u1", "visits": 0}, {"user_id": "u2", "visits": 0}])
-->

```python
rows = await client.execute('SELECT * FROM "prod-users" WHERE user_id = ?', "u1")
await client.execute('UPDATE "prod-users" SET visits = visits + ? WHERE user_id = ?', 1, "u1")
responses = await client.execute_transaction([  # (statement, parameters) pairs
    ('UPDATE "prod-users" SET visits = visits + ? WHERE user_id = ?', [1, "u1"]),
    ('UPDATE "prod-users" SET visits = visits + ? WHERE user_id = ?', [1, "u2"]),
])
results = await client.batch_execute([('SELECT * FROM "prod-users" WHERE user_id = ?', ["u1"])])
```

Statements use physical table names (`client.table_name("users")`) and `?` parameters (never
format values into statements). `execute()` follows `NextToken` and returns every row.

`ORDER BY` takes the partition and sort key of the table or index (`ASC` or `DESC`). DynamoDB
then runs one query per partition key value, so the `WHERE` clause must name them
(`pk = ?`, `pk IN [?, ?]`), and with several the partition key must be ordered too:
`... WHERE pk IN [?, ?] ORDER BY pk, sk DESC`. Name the sort key as well: with `ORDER BY pk`
alone, DynamoDB returns each partition in descending order of the sort key. The in-memory backend
applies the same rules (MiniStack sorts by one key only, without them).
DynamoDB reads some 250 words as keywords, among them `count`, `date`, `group`, `key`, `size` and `value`:
put double quotes around the name of an attribute (`SELECT "size"`, `SET "count" = ?`), which is never wrong.
Pass a list or map to `SET` as one parameter: `SET tags = ?` runs, `SET tags = [?]` is refused.
A nested path is returned under its last name: `SELECT profile.city` gives `{"city": ...}`, and
`SELECT tags[0]` gives `{"tags[0]": ...}`.
A `SELECT` of an index (`FROM "prod-users"."by_email"`) is refused (`ValidationError`, "does not
project") when its `WHERE` clause is keyed on the index's partition key and filters on attributes
the index does not hold, and, for a global index, when its projection names them; a local index
fetches the attributes of its projection from the table. An unkeyed `WHERE` clause scans the
index and matches nothing on attributes it does not hold. The in-memory backend does the same.
`execute_transaction()` is all-or-nothing, and like every transaction it names each item at most
once (`ValidationError` otherwise); `batch_execute()` reports an error per statement.

## DynamoDB's typed JSON

<!-- example: setup
record = {"dynamodb": {"NewImage": {"pk": {"S": "a"}, "blob": {"B": "aGk="}}}}
-->

```python
wire = dynamoxy.to_wire({"n": Decimal("1.5"), "tags": {"a"}})   # {"n": {"N": "1.5"}, "tags": {"SS": ["a"]}}
item = dynamoxy.from_wire(record["dynamodb"]["NewImage"])       # DynamoDB Streams, Lambda, exports
json_safe = dynamoxy.to_wire(item, base64_binary=True)          # binary as base64 text
```

Use these to exchange items with boto3's low-level client, DynamoDB Streams and S3 exports. They
take any mapping, and refuse what DynamoDB would with `ValidationError`: a typed value that is not
one (`{"N": 5}`, `{"NULL": false}`, an empty `{"SS": []}`), base64 that is not strict standard
base64, text that is not valid Unicode (a lone surrogate) and numbers out of DynamoDB's range.
To turn stream records into changes of models, use `dynamoxy.streams.changes()` ([Streams and
Lambda](streams.md)); one image into a model: `User.from_item(dynamoxy.from_wire(image))`, or
`client.model(User).from_item(...)` for an instance bound to the repository.

## Calls without a wrapper

`client.call(method, operation, **params)` performs any native operation through the middleware,
telemetry and event pipeline; repositories and tables are built on it. Parameters mirror the
DynamoDB API in snake_case (see `python/dynamoxy/_core.pyi`). Prefer the typed APIs; this is the
escape hatch. Parameters the typed APIs leave out are here, for example
`return_item_collection_metrics=True` of writes to tables with local indexes: `put_item`,
`update_item` and `delete_item` return the metrics of the item's collection, and
`batch_write_item` and `transact_write_items` a list of them per table.

<!-- example: setup
class Event(dynamoxy.Model, table="events"):
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    at: Attr[str | None] = field(default=None)

    by_at = dynamoxy.LocalIndex(sort_key="at")


await client.create_tables(Event)
-->

```python
output = await client.call(
    "batch_write_item",
    "BatchWriteItem",
    request_items={"events": [("put", {"stream": "s", "seq": 1})]},
    return_item_collection_metrics=True,
)
output["item_collection_metrics"]  # {"events": [{"item_collection_key": {...}, "size_estimate_range_gb": [...]}]}
```
