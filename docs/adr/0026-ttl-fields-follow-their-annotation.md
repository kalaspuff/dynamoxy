# 0026: `ttl()` fields follow their annotation, as other fields do

Status: Accepted (amends [0019](0019-missing-attributes-read-as-none-or-empty-sets.md))

## Context

A `ttl()` field holds the time after which DynamoDB may delete the item. The application sets
it, and it is a constructor argument, unlike the automatic fields whose values dynamoxy sets on
writes (`created_at()`, `updated_at()`, `version()`). Its codec was always optional, whatever
its annotation, and [ADR 0019](0019-missing-attributes-read-as-none-or-empty-sets.md) reads a
missing attribute as `None` in "automatic and derived fields", which included it. So a field
declared `expires_at: Attr[datetime]`:

* accepted `None`, in the constructor, on assignment and in updates, which stores no attribute:
  the item never expires;
* read a stored item without the attribute (written by an older version, or by another writer)
  as `None`, also with a `default_factory=lambda values: ...`, which the usage guide shows for
  TTL fields and which fills such items in any other field; the next `save()` wrote the item
  back without an expiry. Pydantic models (`Annotated[datetime, TTL()]`) failed to decode such
  an item instead, since pydantic refused the `None`.

The `ttl()` docstring said that, like any field, it is required unless it has a default
(migration feedback on dynamoxy 0.6.0).

## Decision

* A `ttl()` field can be `None` only when its annotation says so (`Attr[datetime | None]`,
  `Annotated[datetime | None, TTL()]`). ADR 0019's rule for fields that can be `None` then
  applies: a missing attribute reads as `None`, no expiry, and upserts by key give the field no
  default.
* Declared without `None`, the field refuses `None`. A stored item without the attribute reads
  its default (a factory that takes values computes it from the stored values), and raises
  `ItemDecodeError` when it has none. `remove()` and `set(None)` are refused as for other
  required fields, and an upsert by key writes the default with `if_not_exists` where it can
  compute it from the values the upsert knows an item holds, and is refused when nothing sets a
  field without a default.
* The automatic fields of ADR 0019 are those whose values dynamoxy sets on writes
  (`created_at()`, `updated_at()`, `version()`); they still read a missing attribute as `None`.
* The stored format does not change: TTL attributes are epoch seconds, and `None` is no
  attribute.

## Consequences

* A model whose items must all expire says so with its annotation (`Attr[datetime]`), and every
  write stores an expiry. An item stored without one gets it at its next write, or at an upsert
  by key that can compute it.
* A breaking change for TTL fields declared without `None`: an item without the attribute raises
  `ItemDecodeError` where the field has no default (it read `None`), `None` is refused, and an
  upsert by key must set such a field. Declare `Attr[datetime | None]` where items may have no
  expiry.
