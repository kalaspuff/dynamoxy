# 0048: Reads report stored items that do not decode, when asked to

Status: Accepted (amends [0015](0015-stored-values-decode-exactly.md))

## Context

A stored value decodes exactly or raises `ItemDecodeError` (ADR 0015). For an application read that
is right: a wrong value is worse than an error. For a migration, an export or an audit it means that
one old item stops a whole scan, query or `batch_get()`, before any item of its page is returned
(#194). Such jobs had to scan dicts and decode, page and split the table themselves.

What a read can do with such an item:

* **Return it among the others**, as a `list[User | ItemDecodeError]` or a marker object. Every
  consumer of the read then has to tell the two apart, and `first()`, `one()` and `limit()` lose
  their meaning.
* **Collect the errors** (`errors="collect"`), on the page or on the query. Iteration has no page to
  look at, a query is an immutable value that several tasks may run at once, and a table whose items
  are all of the old shape fills memory with them.
* **Call a handler**. It works the same for iteration, `all()`, pages, parallel segments and
  `batch_get()`, keeps nothing in memory, and collecting is one line in it.

## Decision

* `.on_decode_error(handler)` on queries, scans and collection reads, and `on_decode_error=` of
  `batch_get()`, which has no builder. It is opt-in: without it, reads raise as before.
* The handler is called with the `ItemDecodeError` and the item as stored, may be sync or async (as
  hooks and middleware are), and is awaited before the read goes on. Items of one page are reported
  one at a time and in order, those of a parallel scan one at a time per segment.
* What a handler returns is not used. A read that let it return a replacement would return instances
  that no stored item has.
* What it raises, a cancellation included, ends the read as an error of the request would.
* Each item left out emits `item.decode_failed` (warning), before the handler is called, with the
  operation, the table, the model and the field names. Not the error's text: a pydantic validator
  may quote the value in it.
* Limits and cursors follow one rule: a cursor is never past an item that was neither returned nor
  given to the handler. An item left out takes no place in a `limit()`, and a page that the limit
  cuts ends right after its last item returned: items after it, whether or not they decode, belong
  to the next page. A parallel scan claims a place in its limit per item that decoded, not per item
  read, and a limit reached waits for the handlers still running.
* `count()` and `exists()` decode nothing, and keep counting such items.
* `batch_get()` raises `UnprocessedItemsError` before it decodes anything, as before, so a handler
  never hears of an item twice because the call was repeated for the keys left.

## Consequences

* Reads without a handler are unchanged, page decoding included.
* With a handler, items are decoded one by one, without the page decoder's shortcut.
* A handler that fails in the middle of a page is given the page's earlier items again when the read
  continues from the page before: reports are at least once across a failure, and once otherwise.
* The handler holds item contents, which dynamoxy never logs: what it does with them is the
  application's responsibility.
