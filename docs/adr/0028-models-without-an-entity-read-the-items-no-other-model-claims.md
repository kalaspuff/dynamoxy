# 0028: A model without an entity reads the items no other model of its table claims

Status: Accepted (amends [0024](0024-stream-records-decode-into-model-changes.md) and
[0027](0027-reads-by-key-find-the-models-own-items.md)), amended by [0041](0041-the-last-refused-keys-raise-validation-error.md)

## Context

Models of one table tell their items apart by their entity: an entity name or a `FieldValue`
in a type attribute, or a `SortKeyPrefix` of the sort key
([ADR 0025](0025-entities-by-sort-key-prefix-or-field-value.md)), and reads of such a model leave
the other models' items out ([ADR 0027](0027-reads-by-key-find-the-models-own-items.md)). A model
without an entity (no `entity=`) had no such rule: its reads by key, queries and scans took every
item they read as its own.

A common layout keeps one or two rows under a fixed or prefixed sort key (a thread's header, its
tags) next to many rows whose sort keys are ids or hashes without a common prefix (its replies).
Only the prefixed rows can declare an entity; the rest have none to declare. At the header's key,
`get()` of a reply raised `ItemDecodeError` and `exists()` returned `True`, and one such key
failed a whole `batch_get()`. A query of the thread's partition raised `ItemDecodeError` on the
header, so it could not be used at all while prefixed items shared the partition: the replies
needed the special cases that ADR 0027 removed for models with an entity (migration feedback on
dynamoxy 0.7.0). A reply written at such a key was an item that collections, `from_item()` and
`streams.changes()` read as the header's model.

## Decision

* A model without an entity reads as its own the items that no other model of its table claims.
  Another model claims an item when the item's type attribute holds that model's entity name
  (`entity="Admin"`, or the value of a `FieldValue` in its attribute), or when the item's sort
  key starts with that model's `SortKeyPrefix` (the longest prefix wins, as in ADR 0025). The
  other models are those defined for the same table: a model defined later claims its items from
  then on.
* Reads by key treat a claimed item as another model's, as ADR 0027 does for models with an
  entity: `get()` (and `Model.get()`) returns `None`, `exists()` returns `False`, `batch_get()`
  and `client.transact_get()` skip the key, and `get_or_raise()` and `refresh()` raise
  `ItemNotFoundError`, naming the other model and how it claims the item
  (`its sort key starts with 'header'`). `from_item()` raises `ItemDecodeError`.
* Queries and scans leave claimed items out: with a filter (`NOT begins_with(sk, :prefix)`,
  `NOT #kind IN (...)`) where DynamoDB takes one, and with a check on the client where it does
  not. That is the sort key of a query whose key condition reads it (no key condition says "does
  not begin with", and DynamoDB refuses filters on the key attributes of what a query reads), and
  a type attribute that an index may not hold. `count()`, `exists()` and projections apply the
  checks too.
* Writes of the model refuse a key that another model's sort key prefix claims, and an item
  whose type attribute holds another model's entity name, with `ValueError` before any request
  (create, put, save, update and upserts, delete, batch and transaction writes): stored, the item
  would be the other model's, and reads of the model would not find it. `SortKeyPrefix` models
  refuse keys outside their prefix the same way, also for reads; a model without an entity
  refuses them for writes only, so that a read of a key from user input finds no item rather
  than raising.
* A key holds no type attribute, so a write by key cannot tell an item that another model
  claims by its entity name or `FieldValue`. As ADR 0027 decided for models with an entity, such
  writes are not checked against the stored item before they are made: an update or delete by
  key of another model's item is applied, and then raises `ItemDecodeError` saying so, and a
  `put()` replaces it with an item of the model.
* `streams.changes()` gives the model without an entity the items that no other model of its
  table claims, also a model that was not given: those records are skipped, as records of entity
  names that were not given are.
* `verify_unique()` and `repair_unique()` audit the items of the model only: values that other
  models' items hold are not its unique values. This holds for `SortKeyPrefix` models too, whose
  audit took the other models' items as theirs.

## Consequences

* A table that holds a few rows of prefixed or typed models and many rows without a common
  prefix reads and queries the many through their model without special cases:
  `await client.model(Reply).get(thread_id, reply_id)` returns `None` where `reply_id` is
  `"header"`.
* Where other models of the table have sort key prefixes, a query of the table by the model
  without an entity checks each item's sort key on the client: the other models' items still
  consume read capacity, a page can come back short (limits ask the next request for more), and
  `count()` reads the keys of the items instead of their number.
* An index that does not hold another model's type attribute (`KEYS_ONLY`, or an `INCLUDE`
  without it) cannot tell that model's entries apart: `hydrate()` checks the items it reads,
  while projections and counts of the index take such entries as the model's.
* Code that read other models' items through the model without an entity (to migrate them, for
  example) reads them through those models, or through `client.table(...)`.
* Models with an entity read by key as before: an item without their type attribute that no
  prefix claims is still theirs (ADR 0027), also where the table has a model without an entity,
  whose item it may be.
* Two models without an entity in one table still take each other's items, since nothing tells
  them apart, and a collection still needs an entity for each of its models.
