# 0037: Key template values hold no separator, and stored keys given directly fit their template

Status: Accepted (amends [0030](0030-refused-key-values-raise-validation-error.md)), amended by [0067](0067-a-key-says-its-values.md)

## Context

Key templates (`sort_key(template="ORDER#{order_id}")`) put field values into keys as they are.
A value that holds the template's separator can make one item's key equal another's: with
`"ORDER#{order_id}"` (entity `Order`) and `"ORDER#{order_id}#LINE#{n}"` (entity `Line`) in one
table, an `Order` whose `order_id` is `5#LINE#1` has the key of line 1 of order 5, and a `put()`
of it replaces that line, since writes by key don't check the stored type (ADR 0027). Partition
templates with two fields collide in the same way: `ORG#{org}#USER#{user}` renders one key for
(`a`, `b#USER#c`) and (`a#USER#b`, `c`). Key values usually come from requests, and the guides
only advised a `pattern=` (issue #301, found by the security review).

The other way around, a positional key value is the key as stored: `Shop.key("s1")` for
`partition_key(template="SHOP#{shop_id}")` was `{"pk": "s1", ...}`, and `shops.get("s1",
"PROFILE")` returned `None` for a stored shop `s1` with no request that could ever find it; writes
by such a key reached an item no read of the model finds (issue #292).

Options for the separator:

1. Refuse a value that holds a separator of the template, before any request.
2. Escape separators in values when rendering. Keys would change for every value that holds the
   escape character, and stored keys are a format (ADR 0008): items written before would no
   longer be found, and `begins_with` prefixes of partial values would need the same escaping.
3. Condition writes of models with an entity on `attribute_not_exists(pk) OR _type = :entity`.
   It costs a condition on every write, does not cover models without an entity or two values of
   one entity's partition template, and fails at the request rather than when the value arrives.

For positional values: refuse a value the template cannot have rendered, or render the template
from it when the template has one field. Rendering would give positional values two meanings
(stored key or field value) and guess between them.

## Decision

- The characters of a key template's literal text that are not letters or digits are its
  separators (`#` in `"ORDER#{order_id}#LINE#{n}"`). A text value (`str`, not an enum member) of
  a field that a template reads must not contain them: the field's check refuses it with
  `ValidationError` (the message names the separator and the template, not the value), wherever
  values are checked: constructors and assignments of native models, every write (pydantic
  models included), update actions (`set()` and `set_if_not_exists()`), and keys built from field
  values. This holds for derived index keys (`field(template="TEAM#{team}")`) too. A primary key
  field without a template of its own that a template reads (`user_id` of
  `field(template="USER#{user_id}")`) addresses its item by its own value: keys of reads and
  writes by key take a value with a separator, so stored items stay reachable, while writes of
  the whole item refuse it. Values with a format spec are checked before
  formatting; other types (numbers, datetimes, UUIDs, enums) are not checked. (Since 0.10, lists, maps
  and sets of a field such as `Attr[Any]` are: they render as their text, with the text inside them.)
  Since 0.11, an update also checks the values that DynamoDB computes, before it renders a key from them: a copied field, a changed list or map
  ([#537](https://github.com/kalaspuff/dynamoxy/issues/537)). A value that the update leaves as it is stored is not checked.
- A layout whose values must hold a separator names their fields in
  `KeyTemplate("FILE#{path}", allow_separators=["path"])`, passed as `template=`, and takes on
  telling its values apart.
- A key value given directly for a templated primary key field (positionally, by the key field's
  name, as a stored key dict or `query(key=...)`) must have the template's form: its literal text
  in order, anything in place of each placeholder; a constant template must be given as itself.
  Otherwise `ValidationError` before any request, naming the fields to pass instead
  (`shop_id=...`). Index keys are left to queries, which read nothing for a value no item has.
- Stored items are read as before: decoding checks nothing, so items whose values hold a
  separator (written before, or by another writer) still read by query and by their stored key.
  Writing such a value again (a `save()` of the loaded instance) is refused, as a new one is.

## Consequences

- An application can no longer address another entity's item through a separator in a value
  from a request, without a `pattern=` of its own.
- Breaking: values that hold a separator, and positional key values that do not fit their
  template, raise `ValidationError`. Applications that stored such values on purpose name the
  fields in `allow_separators`; items already stored are read as before.
- Each check costs a scan of the value for the template's few separators, only for fields that
  templates read, and a scan of each templated key given directly for the template's texts in
  order (linear in its length: no regular expression that a crafted value could make backtrack).
