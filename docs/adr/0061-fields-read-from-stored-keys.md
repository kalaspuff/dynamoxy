# 0061: A field may be read from the stored key, by a parser that accepts only what the model writes

Status: Accepted (amends [0037](0037-key-template-values-hold-no-separator.md))

## Context

Many tables that dynamoxy did not design hold values in their keys only: `DEVICE#<id>` / `EVT#<time>#<uuid>`, and no
`device_id`, `time` or `event_id` attribute (issue #281). Templates were rendered and never parsed, so every read of such
an item through a model with templates raised `ItemDecodeError`. Applications declared the keys as plain text and built and
split them by hand.

Parsing is only safe when a key can be taken apart in one way, and when what is read is found again by its values. A
model that reads `at` from `EVT#2026-05-01T12:00:00Z#…` but renders `…T12:00:00.000000+00:00…` would load the item, find
nothing with `get(at)`, and store a second item with `put()`.

## Decision

* **The option is the field's**: `field(from_key=True)`, and `dynamoxy.FromKey()` for pydantic models. An item can hold some of a key's
  values as attributes and not others, and what the option changes is the field: how it is read, whether it is stored, and where it
  may be named. The alternatives said less. `partition_key(template=..., parse=True)` needs a second option for what writes do, on
  both keys, and hides at the field that conditions on it are refused. `field(stored=False)` does not say where the value comes from.
* **`from_key=True` does not store the field; `from_key="if_missing"` does.** Not storing is the default because a layout belongs to
  every program that uses the table: an attribute that dynamoxy adds is one that the other service does not know, never updates and may refuse,
  and that some items have and others lack, so that a filter on it finds a part of them. The field is then no attribute at all: an attribute of
  that name in an item is kept like any other that no field declares (ADR 0014), and never read. `"if_missing"` is for moving a table to
  stored fields: the attribute counts where an item has it, every write of a whole item stores it, and
  `rewrite(lambda item: item)` adds it to the items that lack it.
* **A template that leaves doubt is refused as the class is defined**, with a `TypeError` that names the reason. The rule of ADR 0037 is needed and is not
  enough: it says that *text* values hold no separator, not that a separator stands between two values, nor what the text of other types holds. So:
  * a separator stands between any two placeholders (`{a}{b}` and `{a}x{b}` are refused);
  * at most one placeholder of a key may hold a separator: one named in `allow_separators`, or one whose type writes it (`:` in a datetime, `-` in a UUID).
    One such value is found from both ends; two are not;
  * a format spec is refused when it can lose a part of the value (`{at:%Y-%m}`). `{n:d}` and `{n:08d}` of an `int` lose nothing;
  * an empty value is an empty text between its separators, which is one way to read it.

  What a codec of the application's writes cannot be known from the declaration. Its keys are parsed again as they are rendered, and one that does not give
  the values back is a `ValidationError`.
* **A stored key is accepted only if rendering the values found gives the same text.** Everything else (another number of values, text
  that a codec does not read, another form of the same value: `Z` for `+00:00`, an upper-case UUID, `7` for `007`, a
  text that the field's validators change) is an `ItemDecodeError` whose `.errors`
  name the key field. The message says that the form differs and that a `codec=` can write it. It never holds the key or a part of it.
* **Templates that start alike** (`ORDER#{id}`, `ORDER#{id}#LINE#{n}`) are no doubt for the parser: no value of the first holds a `#`, so it refuses the lines.
  Which model an item belongs to is still said by the entity (ADR 0028).
* **What needs an attribute refuses the field.** Conditions, filters, `where()`, projections and update actions that name it raise `ValidationError` before any
  request, in both modes, since some items lack the attribute: DynamoDB would match nothing, without an error. Names given as text (`F("at")`, `dynamoxy.condition()`)
  are refused for `from_key=True` in the calls of a model. `unique=True`, an index key and `Projection.include()` are refused as the class is defined.

## Consequences

* Reads by key and queries take the fields as they take any field of a template; every index holds the table's key, so partial instances and entries of a
  `KEYS_ONLY` index have them too. An index that leaves out an `"if_missing"` attribute does not hold the whole item (it cannot say whether
  the item lacks it), and needs `hydrate()` as any other.
* A key is parsed only for the fields that an item lacks: items that have every `"if_missing"` attribute load whatever the form of their key.
* Byte for byte the old layout also needs `write_ids=False` (otherwise writes add `_wid`), and `SortKeyPrefix` or `FieldValue` rather than an entity name, which adds `_type`.
* A model without the option runs the code it ran before: the parser is part of the generated decoder of the models that use it only. Reading three values from the
  keys costs about 2 µs per item.
* A layout that writes another form than dynamoxy's codecs (ISO times without fractions) needs a codec of a few lines, which the guide shows. Accepting several forms was left out: the key of a value must be one text.
* Fields are read from the table's key only. The keys of indexes are derived attributes (`field(template=...)`), which are rendered and never parsed.
