# 0008: Stored formats: codecs, sortable timestamps, entity types, cursors

Status: Accepted, amended by [0013](0013-stored-forms-read-back-as-written.md), [0019](0019-missing-attributes-read-as-none-or-empty-sets.md), [0025](0025-entities-by-sort-key-prefix-or-field-value.md) and [0031](0031-sealed-cursors.md)

## Context

What dynamoxy writes is read later by other versions of dynamoxy, other services and analytics.
Formats must be stable, interoperable and useful in keys.

## Decision

* Values are stored as native DynamoDB types where one exists (numbers as `N`, sets as sets,
  maps as `M`); numbers keep exact decimal precision.
* `datetime` is stored as fixed-width ISO 8601 text in UTC with microseconds
  (`2026-01-02T03:04:05.000000+00:00`), so lexical order is time order in sort keys; naive
  datetimes are rejected. Epoch formats are opt-in, and TTL attributes are epoch seconds. ADR 0009
  adds the opt-in `Z` style (`2026-01-02T03:04:05.000000Z`).
* Enums store their values; `None` and empty sets store nothing.
* The entity type attribute is `_type` (configurable) holding the entity name.
* Unique guard keys follow ADR 0005.
* Cursors are base64url-encoded JSON of the typed `LastEvaluatedKey`; they are opaque to users and
  not signed. ADR 0031 adds sealed cursors, encrypted and bound to their query, for clients with a
  `cursor_secret`.

## Consequences

* Items written by dynamoxy are readable by any DynamoDB client.
* Changing any of these formats is a breaking change: keep reading the old format, add an ADR,
  and call it out in the changelog.
