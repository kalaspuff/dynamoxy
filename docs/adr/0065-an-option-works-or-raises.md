# 0065: An option of a field works, or raises

Status: Accepted

## Context

Field options come from three places: the specifiers of native models, the `Annotated` markers of pydantic models and `UseCodec`.
Python accepts any of them anywhere, and dynamoxy read each where it expected it. What stood elsewhere had no effect and no error:
`Annotated[str, Unique()] | None` stored duplicates, `created_at()` ignored the codec of its annotation, `max_length=` of an `int` limited nothing,
and `version()` in a nested document stayed empty. An application learns of that from its data.

## Decision

* An option either works where it is written or raises a `TypeError` that names the field and says what to write instead
  (`dynamoxy/_declarations.py`).
* It works only where one reading is possible: `UseCodec` names the storage of the type it annotates, so it applies under `| None`, in
  type aliases, in collections and to automatic timestamps. The other markers describe the field, and count at the outside of its annotation only. Taking up a
  `Unique()` inside `| None` would have changed what a deployed model does, without the guard items of the stored values.
* Two options that contradict each other raise, whichever used to win.
* The model of a table may be nested in an item as a copy of its own item: its options say nothing there, by design.
* `Annotated` metadata of other libraries is left alone, as Python's typing rules ask.

An automatic timestamp whose codec was ignored has stored items in the model's format. A `DateTimeCodec` reads those too; where the numbers of
two epoch formats could not be told apart, the declaration is refused.

## Consequences

* Models that 0.9 accepted can raise: the changelog's upgrade notes list what is refused.
* A new option needs a place in these checks: where it has an effect, and what it contradicts.
