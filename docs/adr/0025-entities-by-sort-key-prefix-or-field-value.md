# 0025: Entities of existing layouts are told apart by a sort key prefix or a field value

Status: Accepted (amends [0008](0008-stored-formats.md) and [0024](0024-stream-records-decode-into-model-changes.md))

## Context

Models of one table tell their items apart by dynamoxy's type attribute (`_type`, or another
name with `type_attribute=`), which every write stores and reads filter on. Applications that
move an existing single-table layout to dynamoxy have none: their rows are told apart by a
prefix of the sort key (`round#0001`, `plan#0001`) or by an attribute of their own, often an
index key (`record_type = "header"`). `type_attribute=` could not name a field, so a model could
not declare an index on its own discriminator, and without entity types a scan of one model, or
a query of a partition, returned the other models' rows, which failed to decode; every such read
needed a hand-written condition, and collections could not be used (migration feedback on
dynamoxy 0.5.1).

## Decision

* `entity=` also takes `dynamoxy.SortKeyPrefix(prefix)` and `dynamoxy.FieldValue(attribute,
  value)`. Neither stores anything dynamoxy did not store before: existing items need no
  migration, and writes keep their format.
* `SortKeyPrefix`: the model's items are those whose sort key (text) starts with the prefix.
  Queries that read the table's sort key as their own add `begins_with` to the key condition
  (unless a templated sort key's longer prefix selects the items already), and check it on the
  client once `where()` replaces it; scans and other indexes filter on it, and queries whose key
  condition reads it otherwise check it on the client. Keys and writes whose sort key does not
  start with the prefix are refused before any request, since they would address another
  entity's item.
* `FieldValue`: the type attribute and entity value, with the attribute allowed to be a field of
  the model, which must be a constant template of the value: a derived field, which writes store
  and nothing (an assignment, an update) can set to another entity's value. Queries of an index
  keyed on the attribute check the entity on the client, since DynamoDB refuses filters on key
  attributes of what a query reads.
* An item belongs to the model whose prefix its sort key starts with, the longest one: in
  collections, `from_item()` (which refuses it as another model's) and `streams.changes()`, also
  for records without images, where a prefix decides before keys that several models fit. A
  model with a type attribute refuses an item without one that another model's prefix claims.
  Where a model's prefix starts another model's longer one (`order#` and `order#line#`), reads of
  the first leave the items of the second out as a model without an entity leaves out claimed
  items ([ADR 0028](0028-models-without-an-entity-read-the-items-no-other-model-claims.md)):
  scans filter, queries that read the sort key check it on the client, reads by key find no item,
  and its writes refuse such keys.
* Prefixes and field values are part of the stored format as entity names are: changing one
  needs a data migration.

## Consequences

* An existing layout reads through models and collections without hand-written conditions.
* Two models of a table may not share a prefix; a collection's prefixed models share the table's
  sort key, and its models with entity names one type attribute.
* Reads that check entities on the client evaluate (and pay for) the other entities' items too;
  limits still bound them, growing after pages the checks left short.
