# 0064: A batch writer writes the item as it was at put()

Status: Accepted

## Context

`BatchWriter.put()` prepared the whole item to refuse a bad one at once, threw it away, and the flush prepared it again from the
instance as it was then: twice the CPU of `batch_put()` (53 µs an item against 25). It also made the natural loop wrong,
`event.seq = n; await batch.put(event)`: every queued write was the last item. That was first silent, then refused with an error (#482).

## Decision

`put()` prepares the item once, and the flush sends that (30 µs an item).

* **Hooks.** `before_save` runs in `put()`, before the item is validated and encoded, and may change everything, the key too. A
  hook or a validation that raises refuses that one item. `before_delete` runs in `delete()`, so that it sees the item that is deleted. A write
  that a later one of its key replaces has run its `before_*` hook, but never its `after_*` hook. An `after_*` hook is given the
  instance, or one of the item as written when the instance was reused since.
* **`updated_at()`, `version()` and the write id** are made in `put()`. A flush that was cut and is made again sends the same item, so an
  application that read it in between holds the version that is stored.
* **The instance** gets its times, version and stored copy when the write is answered, if it still has that key. What was
  assigned since stays, and counts as an unsaved change. An instance whose key changed is left as it is.
* **Reuse.** The answer of a flush makes an instance a stored one, whose key cannot change. So that the loop works across flushes, a
  `put()` of an instance that only batch writers wrote, and whose key changed since, starts a new item: `created_at()`, `updated_at()` and `version()` start
  empty again. One that was read, or written in another way, is refused as everywhere (`ValueError`).
* **Pending writes** ([ADR 0046](0046-retried-writes-by-key-transactions-and-other-kinds.md)): none, as before. The writes of a cut flush stay in the queue, those that
  `UnprocessedItemsError` reports leave it, and neither touches the instance.
* **A later write of the instance wins.** The old behaviour was better in one case: after `batch.put(user)` and an answered `save(user)`, `update(user, ...)`
  or `delete(user)`, sending what was queued would undo that write. Such a put is left out, as one replaced by a newer
  put is. What counts is that the write was made after the put, not that it was answered after it: an instance counts its queued puts, and a
  write remembers the count it was made at. An update had replaced the unsaved values of the instance before, too, so nothing more is lost. An instance known to be behind its item is refused
  at the flush, as before. Another instance's write of the item, or one by key, is replaced: batch writes have no conditions.
* **Memory.** The queue holds each encoded item: `flush_size` times 400 KB at most. Texts and binary values are shared with the
  instance, so 100 items of 300 KB of text take 0.7 KB more each. A limit in bytes was left out: `flush_size` is one.

## Alternatives

* Computing only the size in `put()`: it needs the encoded item.
* Taking over the item into the instance in `put()`: an instance would hold a version that nothing stored, and its `save()` would fail.
* Preparing the item again when the instance changed: which of two states is written would depend on when a flush happens.
