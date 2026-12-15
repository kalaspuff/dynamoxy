# 0027: Reads by key find only the model's own items

Status: Accepted, amended by [0028](0028-models-without-an-entity-read-the-items-no-other-model-claims.md) and [0032](0032-writes-refuse-keys-of-guard-items.md)

## Context

Models of one table tell their items apart by their entity (`entity=`: a type attribute, a
`FieldValue` or a `SortKeyPrefix`). Queries and scans of a model leave the other models' items
out, and collections dispatch them by model. Reads by key raised `ItemDecodeError` for an item
that another model of the table stores (decoded as this model, its `save()` would have stored it
as this one): `get()`, `get_or_raise()`, `batch_get()`, `refresh()` and `client.transact_get()`.
`exists()` checked only that an item had the key, and returned `True` for it.

A table that holds many rows of one entity and one row of another under a well-known id (runs
by id, and a settings row) shares one key space. Each read of a run by an id from user input
needed a special case for the settings id, and one such id failed a whole `batch_get()`
(migration feedback on dynamoxy 0.6.0).

The guard items of unique values share the table too, under partition keys that name the value
(`_unique#User#email#ada@example.com`), and [ADR 0005](0005-unique-constraints-guard-items.md)
says that repository reads exclude them. Scans leave them out, and `from_item()` and
`streams.changes()` refuse and skip them, but reads by key did not: at a guard's key, `exists()`
returned `True` and `get()` raised `ItemDecodeError`. A query of a guard's partition returned it
too, where no filter can leave it out (DynamoDB refuses filters on the key attributes a query
reads), and its `count()` counted it. An application that passes an id from user input to such
reads told whether a unique value (an email address) is taken.

## Decision

* Reads by key find no item where the item with the key is not the model's: another model's
  (its type attribute names another model of the table, another model's sort key prefix claims
  it while it has no type attribute, or its sort key does not start with the model's own
  `SortKeyPrefix`), or a guard item (its partition key starts with `_unique#`). There, `get()`
  (and `Model.get()`) returns `None`, `exists()` returns `False`, `batch_get()` and
  `client.transact_get()` treat the key as missing, and `get_or_raise()` and `refresh()` raise
  `ItemNotFoundError`. Its message names another model whose item has the key, and says nothing
  of a guard item, as for a missing item.
* A query of a guard item's partition (the table's partition key, or an index keyed on it, with a
  value that starts with `_unique#`), of a model or of a collection, reads nothing, and sends no
  request: such a partition holds the guard item only, and a `count()`, which checks nothing on
  the client, would count it.
* Items given to decode, `Model.from_item()` and `Repository.from_item()`, still raise
  `ItemDecodeError` for another model's item or a guard item
  ([ADR 0024](0024-stream-records-decode-into-model-changes.md)): the caller handed over an item
  that is not the model's.
* Writes by key do not change: they are not checked against the entity before they are made,
  and an update of another model's item raises `ItemDecodeError` once it was applied.

## Consequences

* `get()`, `exists()` and `batch_get()` agree with each other and with queries: an id from user
  input needs no special case for another entity's well-known id, and no read of a model tells
  whether a unique value is taken.
* Code that caught `ItemDecodeError` from a read by key to detect another model's item gets
  `None` or `ItemNotFoundError` now; `client.model(Other).get(...)` reads that item.
* Items that no model of the table claims (entity names that no model declares, such as an
  entity renamed since) are still read as the model's.
* Partition keys that start with `_unique#` belong to guard items: an item of a model stored
  under one (writes refuse it since [ADR 0032](0032-writes-refuse-keys-of-guard-items.md)) is not
  read by key or by query, as `from_item()` and
  `streams.changes()` already refused and skipped it.
* A key holds one item, whichever model's: `create()` of a key that holds another model's item
  fails with `ItemAlreadyExistsError`, although `get()` found no item of the model there.
