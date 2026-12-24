# Notes

The whole of `given/GUIDE.md` was read before writing code. No library source or docstrings were read.

## Where the guide did not tell me, or let me guess wrong

1. **Writing the same items twice.** Wanted: rerunning an hour gives identical items with `batch_put`. Guessed: a model with no `version`, `created_at` or `updated_at` stores only its fields. True: every model write stores a random `_wid`, so a rerun gave items that differ in `_wid` (a test comparing `testing.items()` failed). The fix is `write_ids=False` on `ClaimHistory`. Read: section 5 "Batches" (says nothing of `_wid`), section 13 "Retries and unknown outcomes" ("Model writes store a random write id (`_wid`)", and `write_ids=False` only as a case that cannot settle), section 9 (`write_ids=False` only for old layouts). The guide never shows where `write_ids=False` goes; I guessed a class keyword, which worked.
2. **Does `tx.save()` refresh the saved instance's version?** I need to cache the instance I saved. Guessed yes, from section 8 "Updated instances are refreshed after the commit" (it says "updated", not "saved"). Tried it: the saved instance has the new version.
3. **A changed duplicate that keeps the version check.** Section 3 (`copy.replace` is a duplicate with loaded state, sharing lists, sets and maps) was enough and right. It means cached objects must get new containers, never in-place changes. `copy.copy` and `item.copy()` next to it are easy to confuse.
4. **Which errors a transaction with a stale `save()` raises.** Section 8 says `error.errors` holds `VersionConflictError`. Confirmed by trying: `TransactionCanceledError`, `.retryable` False.
5. **What a transaction raises after lost answers and faults.** Tried on the memory client: a single lost response is settled and succeeds; `internal` on every attempt gives `WriteOutcomeUnknownError`; conflicts and throttling on every attempt give retryable errors. Sections 13 and 16 predicted this.
6. **Recording "what changed in an hour".** The guide shows Streams (section 11) but nothing for a process that cannot consume them. An `update()` cannot put the resulting state into another item of the same transaction, so every write is a read-modify-write `tx.save()` plus `tx.put()` of the journal entry, at twice the write units. The guide's rule 3 ("prefer `update()` with atomic actions") does not fit once a second item must hold the resulting values.
7. **Small things found by trying.** Table names need 3 characters (my probe used `c`). A claim reaches `ItemTooLargeError` after about 100 notes of 4,000 characters (expected from the 400 KB limit of section 17).
8. **Testing setup.** The guide's test example is `async def` tests and does not say which pytest plugin or `asyncio_mode` it needs. `pytest-asyncio` was installed; I set `asyncio_mode = "auto"`.

## Decisions about failures and repeated calls

- **Acknowledge only after the commit.** Any failure (unknown claim, throttling, unknown outcome, item too large, failed `ack`, cancel at stop) leaves the message unacknowledged.
- **Redelivery is harmless by the data itself.** Documents and calls are sets of message ids (counters are their sizes), notes are a map by message id, and each label keeps the time and id of its newest message, so an older "set" cannot undo a newer "remove". No idempotency records or tokens, and no 10-minute window.
- **One way to write.** Cached claim, changed duplicate, `tx.save` (version checked) with the journal entry. On a conflict: read and decide again, at most 10 times, then `ContentionError`. No claim is ever written from an unchecked old state. On any error the claim leaves the cache.
- **Skipping a write from a cached state is safe**: ids are never removed and label stamps only grow.
- **Adjuster wins** by a `decisions` counter that the estimate is bound to; another assessment (`assessments`) also makes it stale. Intake during an estimate does not discard it (a busy claim would never be assessed); it is assessed again on the next pass. After 3 stale rounds it waits for the next pass.
- **The web page must use `record_decision`.** A direct write of its own would not raise `decisions` and would not be journaled.
- `record_decision` repeated after an unknown outcome applies the same values again. A repeat that arrives after another adjuster's decision overwrites it; there is no request id.
- A recomputed estimate may change the estimate or status the adjuster set, because it was computed from a state that includes them. If the product owner means that an adjuster's estimate is final, that needs a flag.
- **Report**: built from the journal (state after the last write in each hour), so a rerun gives the same items. It refuses an hour that ended less than 5 minutes ago. An hour is judged by the writer's clock. The journal expires after 30 days (the table's TTL must be enabled, as `ensure_tables` does). Every process writes the report; the items are equal.
- **Stop**: intake takes no new message, both loops get 7 s, then are cancelled with 1 s more. An estimator that swallows cancellation is abandoned by `run_worker`, but could still delay the end of `asyncio.run`.

## Limits to tell the product owner

- A claim is one item of at most 400 KB. A full claim refuses new notes and ids, and those messages stay in the queue. Configure a dead-letter queue (also needed for messages about claims that do not exist) or move notes to their own table.
- "Touched" means a queue message handled by this process. Assessing or re-reading does not keep a claim in memory.
- Claims that the other process or an adjuster closed leave memory at the next assessment pass.
- Each assessment pass re-reads the held claims with one `batch_get`.
