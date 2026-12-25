# 0059: Snapshots of the in-memory store hold its data, not what calls left behind

Status: Accepted

## Context

Test suites want the same seeded data in every test, isolated from the other tests (issue #182). Writing it
again costs 17 to 37 µs per item, and an emptied shared store (`clear()`) has none. A copy inside the Rust core is some
thirty times faster, but it has to say what a copy is: a store also keeps pending faults, the idempotency
tokens of transactions, backups, a clock and tables that are still `CREATING`, and clients may be
calling it while it is replaced.

## Options

1. **An opaque snapshot object** that only `restore()` takes. Every test then shares one store, so a task
   that outlives its test writes into the next one's data.
2. **A snapshot is a store.** A test opens a client of its own copy, or restores a shared store to it.
3. **Copy on write** (tables behind an `Arc`, or persistent maps), which makes a snapshot nearly free. It
   touches every write path of the backend.

For tokens: copy them, as DynamoDB would remember them, or leave them out.

## Decision

* Option 2: `MemoryStore.snapshot()` returns an independent `MemoryStore`, and
  `MemoryStore.restore(snapshot)` makes a store hold a copy of what another holds. `copy.copy()` and
  `copy.deepcopy()` of a store are snapshots too: two stores that share half of their state help nobody. The
  guides lead with a copy for each test, and keep `restore()` for clients that outlive a test.
* A plain copy, not option 3: 10,000 items with an index take 3 ms to copy and 5 ms to restore, 20,000
  take 12 ms, and the seeds of most suites well under 0.1 ms. Copy on write can come later without a change of
  the API.
* A snapshot holds what a store was given: tables with items, index entries, settings, status and recovery
  history, backups, the clock, and the region and account that its ARNs name.
* It holds neither pending faults nor tokens, and `restore()` drops those of the store it restores, as
  `clear()` does. A fault belongs to the test that injected it, and its handle counts the calls of one store.
  A token lasts ten minutes, so a copied one would refuse a test's transaction or not depending on
  how long ago the session was seeded.
* `restore()` copies the snapshot without holding the restored store's lock and then swaps the whole state
  under it. A request sees one state or the other, two stores can be restored from each other at the
  same time, and a store from itself.

## Consequences

* A request that waits out an injected latency is applied to the restored state. A call of several requests can
  meet both states: a test that needs more isolation takes a copy.
* A test that repeats a transaction of the seed with the same token sends a new one, unlike DynamoDB
  within ten minutes (a model write finds its write id while the item still holds it, and is not applied again). It makes the first request itself to test the repeat.
* Times in a snapshot stay as they were: on the system clock, a table whose Time to Live the seed changed
  refuses another change for an hour, as it would without the snapshot.
