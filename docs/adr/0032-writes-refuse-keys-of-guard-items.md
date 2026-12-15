# 0032: Model writes refuse partition key values in the guard items' key space

Status: Accepted (amends [0027](0027-reads-by-key-find-the-models-own-items.md))

## Context

Guard items of unique values share the model's table, keyed `_unique#<Entity>#<attribute>#<value>`
(ADR 0005). ADR 0027 made reads find nothing at a guard's key, but left writes as they were: an
item of a model stored under such a key was written, then never read. Key values come from
requests (a user id, a slug), so a model whose partition key is a plain string, or a template that
starts with a field, let a client address a guard item through an ordinary write: a `delete()`,
`update()`, `put()` or `save()` at that key removed or replaced another item's guard, which frees
a unique value its owner holds, and a `create()` there took a value before its owner registered.

## Decision

* Every model write (`create`, `put`, `save`, `update`, upserts, `delete`, their forms in
  transactions and batches, and writers of models without unique attributes that share the
  table), and a transaction's `tx.check()`, whose failure would return the guard item and tell
  whether its value is taken, refuse a key or item whose partition key value starts with `_unique#`, with a
  `ValidationError` whose `FieldError` names the partition key field, before any request. The
  message names the prefix, not the value. It is a key
  value the model refuses, as ADR 0030 decided for other refused key values.
* The check is made where writes already check keys against other models' claims
  (`ModelSchema.check_claims`), so every write path has it, and whatever the table holds: a table
  without unique attributes today may get them later.
* Reads stay as ADR 0027 decided: no item at a guard's key, no error, so that no read tells
  whether a value is taken. The dict-level API (`client.table(...)`) is not a model's and stays
  unchecked: it is for trusted code, and sees guard items.
* How guard items are keyed does not change.

## Consequences

* An application can pass key values from requests to model writes without checking for the
  prefix itself.
* Items of a model that were stored under such a key before (which no read returned) can only be
  removed with the dict-level API.
