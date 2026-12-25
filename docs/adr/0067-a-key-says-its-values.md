# 0067: A key template that can give two items one key is refused

Status: Accepted (amends [0037](0037-key-template-values-hold-no-separator.md))

## Context

`"T{tenant_id}U{user_id}"` renders `T1U2U3` for tenant `1` with user `2U3` and for tenant `1U2` with user `3`. Where users choose their
own ids, one of them can read and replace the item of another tenant (issue #520). ADR 0037 refuses values that hold a separator
of their template, but such a template has none. The guides said so since 0.10.0, and nothing stopped it.

Models that read fields from keys (`from_key`, ADR 0061) refuse such templates by a simple rule: a separator between any two values, and one value
at most that may hold one. That is what their parser needs, but it is stricter than safety: `"{order_id}{line_id}"` of two UUIDs, `"T{tenant_id}U{n}"` with a
number, or `"{day:%Y%m%d}{user_id}"` give no two items one key, and are stored in tables today.

## Decision

* **A template is refused exactly when two sets of values can render one text**, with a `TypeError` when the model is first used, as other
  declarations are. The check (`_ambiguity.py`) describes the texts that each field can have as an automaton, from its codec, its format spec and its
  constraints, joins them with the texts of the template, and looks for a text with two readings. The error shows the shortest: two sets of values and their common key.
* **What a value can be counts, not only its type**: a UUID, a date and an ISO time have a fixed form; members of an `Enum` or `Literal` are compared one by one; `ge`/`le`,
  `min_length`/`max_length` and `pattern` are used. `{n:03d}` alone has no fixed width, as 1000 has four digits: with `ge=0, le=999` it has. Constraints
  followed by a validator that may change the value are not used, nor pydantic's where the model does not validate assignments. Where a template is safe only by pydantic's
  lengths and bounds, writes run pydantic's own validators of those fields, as pydantic does not check what `model_copy(update=...)` and `model_construct()` put into an instance.
* **An update checks what it renders a key from.** `add()` and other computed values are not validated otherwise, so an `update()` that renders such an index key or unique value again
  checks the fields whose constraints the key relies on, and raises `ValidationError` before it writes. Keys that are safe without constraints cost nothing more.
  When that item is what an earlier attempt of the instance or token left, which was cut, the request is sent all the same, on a condition that cannot hold: it only finds that attempt ([ADR 0046](0046-retried-writes-by-key-transactions-and-other-kinds.md)).
* **Pydantic's `pattern` does not count.** It is of the syntax of Rust's regular expressions, which differs from Python's, so a second reading of it could accept a key that is not safe, or run
  a user's value through a pattern in exponential time that pydantic matches in linear time. Such a template needs a separator, a fixed length or `allow_ambiguous=True`.
* **What is compared is the text of each value.** `{created_at:%Y-%m}` gives all times of a month one text, which is its purpose, and is no fault of the template.
* **Table keys, keys of indexes and `unique` values are checked**, each by itself. In an index, a query for one tenant would return items of another; two unique values with one text would share a guard, so that
  one item keeps the other out. A partition key is checked although a sort key may tell the items apart: a query reads the partition.
* **Templates that are only stored are not checked** (`field(template="{first_name} {last_name}")`). Nothing is found, kept out or replaced by their text, and texts that
  are equal are no fault there. The same field is checked once an index or `unique=True` makes a key of it.
* **`KeyTemplate(..., allow_ambiguous=True)` keeps such a template**, for tables whose keys have the form already. It stands in the template, so that the choice shows
  where the key is read. It is not refused on a template that is safe, unlike other options without an effect (ADR 0065): whether one is safe depends on the types and constraints of other
  fields, and a later version may recognise more of them.
* **`allow_separators` does not imply it.** With one such field, the separators of the others still tell the values apart: `"FILE#{path}#{name}"` is accepted when `path` may hold a `#`. With
  two, `a#b`, `c` and `a`, `b#c` have one key, which needs `allow_ambiguous=True` too.
* **The rule of `from_key` stays**, as its parser relies on separators, and `allow_ambiguous` does not relax it. Both know what each codec writes from one place.

What a codec of the application's writes cannot be known from the declaration. Its text counts as any text without the separators of the template: with a separator beside it, the template is
accepted, and that the codec writes none is up to its author, as before.

## Consequences

* Breaking: an application with such a key gets a `TypeError` until it adds a separator, constrains a value or names the option. Stored items are read as before; a separator changes the
  keys, so that items have to be moved. The upgrade notes say how.
* The check takes a fraction of a millisecond per template, once per model. Calls do nothing more, but for writes of models whose constraints a key relies on.
* Some templates that are safe are refused, as the check errs on the side of refusal: names of months and platform-dependent directives of `strftime` count as any text, a pattern with a
  back reference or `IGNORECASE` too, and years count as four digits (years before 1000 may have fewer on some platforms, and are the one exception to the rule).
* Models are checked one at a time. That two models of one table don't render the same keys is up to their prefixes and entities (ADR 0027, 0028).
