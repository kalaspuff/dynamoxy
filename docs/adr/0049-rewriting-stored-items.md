# 0049: Rewriting stored items

Status: Accepted. Amended by [ADR 0057](0057-edits-write-what-changed.md): the `save()` writes only the attributes
that changed, and nothing for an item that did not.

## Context

A model changes, and the items stored before have to follow. The guides told applications to scan and
`save()` each item, or, for items that no longer decode, to scan dicts, convert, bind, validate and
save them on a condition (#194). Each application then wrote pagination, parallel segments, a
capacity limit, conflict retries and resumption by hand, and two mistakes were easy:

* `save()` of a model without a version has no condition. A backfill that writes an item some time
  after it read it replaces what another writer changed in between, and stores again an item that was
  deleted.
* A cursor stored when a page was read, not when its items were written, skips them after a crash.

## Decision

`Repository.rewrite(transform, ...)` scans the model's items and saves what `transform` returns
(`None`: the item stays as it is).

* **It writes with `save()`**, one item at a time per segment. Batch writes would be cheaper to
  send, but take no conditions, guards or versions.
* **An item is written only while it is the one that was read.** The write carries a condition on the
  write id (which every model write changes), on the attributes of the fields, missing ones included,
  and on the other attributes read, besides the version check of every `save()`. The version alone is
  what `save()` relies on, and is not enough here: a migration is run while an older application, not
  dynamoxy's, still writes the table and leaves the version as it is. Alternatives: the write id alone misses writers that are not dynamoxy models,
  and items stored without one; `attribute_exists` of the key alone only keeps deleted items deleted.
  The condition compares 100 attributes at most, since DynamoDB takes 300 operators in an expression.
  It cannot tell that an attribute no field declares was *added* by a write that leaves the write id:
  DynamoDB has no condition for "no other attributes". Such writes are those of anything but a model,
  and every write of a model with `write_ids=False` (a newer version of it that declares the
  attribute, say). Batch writes used to be among them; since 0.9 they store a new id as well
  ([ADR 0016](0016-writes-store-a-write-id.md)). The guides say so.
* **A conflict reads the item again** (consistently) and gives it to `transform` again, up to 8 times
  with a short random delay. An item that is gone is skipped.
* **Items are handled at least once.** The cursor holds a place per segment, which moves on once
  every item of a page was handled. It is reported to `on_progress` after each page, since a process
  that dies returns nothing. Exactly once would need a marker written with each item; a `transform`
  that recognises an item it changed is simpler, and the guides ask for it.
* **The cursor fixes the split**: it records the model, the table and each segment's scan cursor, so a
  run that continues takes the number of segments from it. The scan cursors are sealed as any other
  when the client has a `cursor_secret`. A rewrite has 256 segments at most: they run at once, and
  the cursor grows with them.
* **Errors end the rewrite unless a handler takes them**, as reads do (ADR 0048). `on_decode_error` is
  the reads' handler with one addition: it may return the item converted
  (`repository.from_item(converted)`), which is written on the condition that the stored item is still
  the one it was given. A rewrite is what such items are waiting for, and only here is there a write
  for a replacement to go to. A conversion that changes what the key is made from is refused, as
  `save()` refuses it of a loaded instance: the item would contradict its own key. What the handler raises ends the rewrite, as it ends a read:
  there is no instance to give to `on_error`, and it can return `None`. `on_error` gets what the transform, a hook or the write of one item
  raised; when that was an `after_save` hook, the item was written, and counts as written. Failures of the service, the network, credentials and unknown outcomes always end the run:
  the next item would meet them too, and going on would move the cursor past every item.
* **The function changes the instance and returns it, and writes the same item in no other way.** That is a
  rule for it, not something `rewrite()` checks. Write ids tell most writes that the function makes through its instance
  from another writer's, but not updates by key, table writes, or any write of a model without write ids. Recording the writes made while the
  function runs was tried: known by table name and key, a copy to the table of the same name in another region counted as
  a write of the item, and an update by key after a `refresh()`, or through `client.table()`, was still missed. A function
  that breaks the rule is given the item again, up to 8 times, and the last error carries a note that
  names this as a possible cause.
* **`max_read_units`** is per second over all segments, measured from the capacity DynamoDB reports.
  What a page costs is known only once it was read, and one small page says nothing of the next:
  each request reserves the most that a page can cost, and below that the segments read one at a
  time. No second takes more than the limit and the rest of one page. Reserving what the last page
  cost let every segment start at once after a small one. Pages are 100 items by default, not 1 MB: that keeps bursts
  small, the time between an item's read and its write short, and what a crash repeats little.
* **On the repository only**, like `count()` and `verify_unique()`: it is a maintenance job.

## Consequences

* A backfill is a function and one call, also for items the new model cannot decode, and the same
  code continues after a crash.
* A write sends the item twice (as the new item and as the condition's
  values); write capacity is that of a plain `PutItem`.
* Each run has its own counts. A rewrite over several processes, or of a filtered part of a table, is
  still a scan of the application's own.
