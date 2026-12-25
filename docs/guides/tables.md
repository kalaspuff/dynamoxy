# Tables

## Names

Models declare logical table names (`table="users"`). The client maps them to physical names:
`Client(table_prefix="prod-")` makes `users` → `prod-users`; `table_names={"users":
"legacy_users"}` maps single names (without the prefix). `client.table_name("users")` returns the
physical name. See [Deployment](deployment.md#environments-sharing-an-account) for environments
sharing an account.

## Creating and evolving

<!-- example: setup
from datetime import UTC, datetime

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field()

    by_email = dynamoxy.GlobalIndex(partition_key=email)


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default=None)


client = dynamoxy.testing.memory_client()
-->

```python
await client.create_tables(User, Order, billing=dynamoxy.Billing.on_demand(), tags={"team": "core"})
await client.ensure_tables(User, Order)
```

- `create_tables()` creates each table with its key schema, every global and local index from the
  models, and Time to Live on `ttl()` fields; it waits until the tables are active.
  `exist_ok=True` skips existing tables, also a table that another process creates at the same
  time (replicas or test workers starting together), without checking them, but enables the
  models' Time to Live on a skipped table that has none (what a `create_tables()` cancelled after
  creating the table left off; with `wait=False` not on one that is still being created). That needs `DescribeTimeToLive` and `UpdateTimeToLive`; a role
  without them, or a Time to Live changed within the hour, only logs a warning, and never fails the
  startup: `ensure_tables()` checks what exists.
- `ensure_tables()` creates missing tables and adds missing global indexes (one at a time, as
  DynamoDB requires, waiting for each backfill) and TTL settings. With `wait=False` it waits only
  where DynamoDB needs it: for a table it created before enabling TTL, and for each index before
  adding the next one (also for one an earlier call left backfilling), but not for the last. It never deletes indexes or
  tables, and raises `TypeError` when what exists differs from the models in a way it cannot
  change: the key schema of the table or of an index with the same name (the attributes or their
  types), an index whose projection holds less than the models declare (`KEYS_ONLY` or `INCLUDE`
  where they expect `ALL`, or an `INCLUDE` without an attribute they include, such as `_type`), or
  the TTL attribute. It raises before it changes that table (tables handled earlier in the same
  call may already be created or changed). An index that holds more than the
  models declare is accepted. A table that another process creates at the same time is checked
  like an existing one, and the Time to Live and indexes that another process
  enables or adds at the same time are accepted (it waits for those indexes as for its own).
- Indexes with a `KEYS_ONLY` or `INCLUDE` projection of models with an entity type also project
  the type attribute (`_type`), which model queries filter on.

In production, prefer infrastructure as code (CloudFormation, CDK, Terraform). The definitions
dynamoxy would use are available for generating it:

```python
for definition in dynamoxy.table.definitions_for([User, Order]):
    print(definition.name, definition.partition_key, definition.sort_key, definition.indexes, definition.ttl_attribute)
```

## Table operations

<!-- example: setup
await client.table("events").create(partition_key=("stream", "S"), sort_key=("seq", "N"))
await client.table("events-2025").create(partition_key=("stream", "S"), sort_key=("seq", "N"))
-->

```python
table = client.table("events")

description = await table.describe()          # keys, indexes (status, backfilling), billing, stream, counts
await table.exists()
await table.update_settings(billing=dynamoxy.Billing.provisioned(10, 5))  # global indexes get 10/5 too
await table.update_settings(stream="NEW_AND_OLD_IMAGES")   # stream=False disables it
await table.update_settings(deletion_protection=True, table_class="STANDARD_INFREQUENT_ACCESS")
await table.add_index(dynamoxy.IndexDefinition(name="by_kind", kind="global", partition_key=("kind", "S")))
await table.delete_index("by_kind")
await client.table("events-2025").delete_table()  # another table: `events` has deletion protection now
names = await client.list_tables()
```

A switch from on-demand to provisioned billing gives every global index the table's capacity,
since DynamoDB needs capacity for each of them; switches between provisioned capacities change
the table's only, and a switch back to on-demand drops the indexes' capacity. `add_index()` gives
an index added to a provisioned table the table's capacity too, unless its definition or
`billing=` gives another.

DynamoDB changes a table one step at a time: it refuses to read or write the items of a table it
is still creating, as if the table did not exist (`ResourceNotFoundError`), to change it
(`ResourceInUseError`; for Time to Live, `enable_time_to_live()` raises `ValidationError`, as it
describes it first, and a native `UpdateTimeToLive` `ResourceNotFoundError`) and to add an index
while another is being created (`LimitExceededError`, "Only 1 online index can be created or
deleted simultaneously per table"), also during the minutes of its backfill when the table reads
`ACTIVE` again; so it does the deletion of another index. The index being created can be deleted
while it backfills. `create_tables()` and `ensure_tables()` wait for each step before the next; with
`wait=False` on your own calls, call `table.wait_until_active()` before the next change. On the
in-memory backend a new table or index reads `CREATING` at first and `ACTIVE` after a
`DescribeTable` or two (as when polling until it is active), so tests catch a missing wait.

DynamoDB also refuses to delete a table it is still creating or updating, or one of whose indexes
is being created or deleted ("Cannot delete table while indexes are being created, updated, or
deleted"). `delete_table()` and `client.delete_tables()` then wait until the table and its
indexes are active and delete it, also with `wait=False` (which skips waiting for the deletion
only).

Adding an index takes minutes (DynamoDB took up to 506 seconds for one of a single item) to hours for a large table. The calls that change an existing table wait for up to
an hour, and those that create one for 300 seconds; then they raise `TransportError`, while DynamoDB goes on: `ensure_tables()` again,
or `table.wait_until_active(timeout=...)`, waits on.

`wait_until_active(timeout=...)` and the calls that wait go on after an outage of some seconds, once DynamoDB has described the table.
A table that cannot be described at all, as with a wrong endpoint, is reported at once.

## Time to Live

```python
await table.enable_time_to_live("expires_at")   # no-op when already enabled on it
ttl = await table.time_to_live()                 # TimeToLive(status, attribute)
```

<!-- example: no-run: DynamoDB allows one TTL change of a table an hour, and the block above made one -->
```python
await table.disable_time_to_live()               # an hour after the last change at the earliest
```

DynamoDB allows one change of a table's Time to Live an hour: a second `enable_time_to_live()` or
`disable_time_to_live()` within the hour (the one `create_tables()` or `ensure_tables()` makes
counts) raises `ValidationError` ("its TTL was changed less than an hour ago"), and so does the
in-memory backend; calls that change nothing (enabling it on the attribute it is enabled on,
disabling it when disabled) send only `DescribeTimeToLive` and are always accepted.

DynamoDB deletes expired items in the background, typically within days; reads still return them
until then. Deletions by TTL appear in streams as service deletions (`Change.expired` of
[`dynamoxy.streams`](streams.md)).

## Backups and point-in-time recovery

```python
await table.enable_point_in_time_recovery(recovery_period_days=35)
state = await table.continuous_backups()           # earliest/latest restorable times
await table.restore_to("events-restored", at=state.earliest_restorable)  # at=None: the latest

backup = await table.create_backup("before-migration")
await table.backups()
await client.table("events-copy").restore_backup(backup.arn)
await table.delete_backup(backup.arn)
```

DynamoDB has no backups of a new table for a while after it is active, and refuses both
`enable_point_in_time_recovery()` and `create_backup()` until then. They wait for it, for up to five
minutes or until the end of a `dynamoxy.deadline()` block, and then raise `BackupError`
(`ContinuousBackupsUnavailableException`): nothing was changed, so call them again later. A
`total_timeout` limits each of their requests, not the wait.

A restore takes DynamoDB minutes for a small table too, and can take hours for a large one. `restore_backup()` and
`restore_to()` wait for up to an hour (`timeout=` in seconds, or a `timedelta`) and then raise `TransportError`, while DynamoDB goes on:
don't restore again, which is refused as the table exists, but wait on with `table.wait_until_active(timeout=...)` of the new
table. With `wait=False` they return at once.

`restore_backup(billing=...)` gives the new table another billing mode. DynamoDB restores an on-demand table as a provisioned one only with a
capacity for each global index too, so `restore_backup()` gives each of them the table's, as `table.update_settings(billing=...)` does. It asks for the
backup's indexes first (`DescribeBackup`), which the caller must be allowed to do. The indexes of a table that was provisioned keep their capacity.

Restores create new tables; indexes and settings come from the backup, but TTL, tags, streams
and auto scaling must be configured again. A point-in-time restore reads the table as it was at
`at`, between the earliest restorable time (when recovery was enabled, or the start of the
recovery period) and the latest, which is about five minutes behind the current time: without
`at` it restores to the latest, so the writes of the last five minutes are not in the copy. DynamoDB
also takes an `at` between the latest restorable time and the current one, but don't rely on the
copy to hold the writes since; an `at` before the earliest or in the future raises `BackupError`
(`InvalidRestoreTimeException`). The in-memory backend keeps the history of a table with
point-in-time recovery enabled (every write of the recovery period, in memory) and restores the
same way.

## Tags

```python
await table.tag({"team": "payments", "cost-center": "42"})
await table.untag("cost-center")
tags = await table.tags()
```
