# 0062: Delete many items with their guards

Status: Accepted

## Context

`batch_delete()` refuses models with unique attributes, since `BatchWriteItem` has no conditions and cannot delete an item and its
guard items together. So deleting a tenant with 130 users took 130 transactions, and an application had to write the loop itself: a semaphore, and a
second pass for the users that changed meanwhile (#282).

## Options

1. **`batch_delete()` takes such models.** One name for "many deletes". But for other models it is unconditional: an instance's
   version is not checked, and its `UnprocessedItemsError` lists writes that may be sent again as they are. The same call would check
   versions, or not, depending on whether some field of the model is unique, and a handler that sends `.unprocessed` to a batch write
   would leave the guard items.
2. **One transaction for all**, or an error. It fits no more than 50 items, and one conflict keeps all of them.
3. **A method of its own**, `delete_many()`, that is `delete()` for each of many items.

## Decision

Option 3. What `delete()` guarantees for an item, `delete_many()` does: the same plan and conditions, the same hooks, the same
errors, one for each item. `batch_delete()` stays as it was, and its refusal names `delete_many()`. The new method takes
models without unique attributes too, where it is the delete that checks versions.

* **Packs.** Deletes are packed in the order given, up to 100 operations. DynamoDB's limit of 4 MB counts the request, for a delete its key and
  its condition (measured, [docs/parity](../parity/README.md)), which 100 deletes never reach. Two items that hold one unique value
  (stored data that breaks the constraint) never share a transaction, nor run at once: the second waits for the others.
* **A canceled pack.** DynamoDB names the operations that failed. Those items leave the pack and the rest is sent again. An
  instance with a stale version is reported. An item without a version is read again and deleted alone, as `delete()` does. An
  item that met another transaction (after the client's own retries) is tried alone, last.
* **Outcomes.** A pack is sent again by the client with its `ClientRequestToken`, which settles most lost answers. One that stays unknown
  is settled by a consistent read when the item being gone is all that was asked for ([0036](0036-model-transactions-settle-by-write-id.md)).
  With a version it stays unknown, as for `delete()`: another writer may have changed the item and deleted it. Such an item is reported with
  `WriteOutcomeUnknownError`, never as deleted. A token of the application's would not help: a repeat packs other items
  together, which is another request.
* **The same call again** is safe. A key whose item is gone is deleted. When a call raises or is cancelled, each instance that it deleted, or
  may have, keeps that delete as pending ([0044](0044-call-deadlines.md)), so that a repeat with the same instances counts it as deleted rather than
  as another writer's conflict, and an `after_delete` hook that ran does not run again.
* **The report.** `ItemsNotDeletedError` is not an `UnprocessedItemsError`, whose handlers may send what is left again unconditionally. It
  has the target, key and error of each item. An item that was not tried has no error of its own: the report's `.error` says what stopped the call.
* **What stops the call.** Throttling after the client's retries, transport errors, permissions: what the next transaction would meet as well.
  No other transaction starts. At four at once that takes 60 of the retry budget's 500 tokens under throttling, and 168 when DynamoDB fails with
  a 5xx or a timeout. Conflicts take none ([0051](0051-conflicts-take-nothing-from-the-retry-budget.md)).
* **All targets are read first**, also a query's: a query that fails deletes nothing, a key given twice is found, and reading does not run beside the deletes.

## Measurements

1,000 items of about 250 bytes with one unique value, on MiniStack 1.6.4 on the same machine (2026-12-23), median of three runs:

| | requests | write units | time |
| --- | --- | --- | --- |
| `delete()` each, 4 at once | 1,000 | 4,000 | 389 ms |
| `delete()` each, 16 at once | 1,000 | 4,000 | 380 ms |
| `delete_many()`, 1 transaction at once | 20 | 4,000 | 173 ms |
| `delete_many()`, 4 at once (the default) | 20 | 4,000 | 136 ms |
| `delete_many()`, 8 or 16 at once | 20 | 4,000 | 141 ms, 136 ms |
| `delete_many()` by key, 4 at once | 20, and 10 reads | 4,000 | 157 ms |

The emulator handles one request at a time and has no network in between, so the times say little about AWS, where each request also waits
for a round trip. The requests and write units are what DynamoDB counts.

With items that another writer changed, spread evenly over the 1,000:

| changed | with a version: requests, left | without: requests (reads included), left |
| --- | --- | --- |
| 1 | 21, 1 | 23, 0 |
| 5 | 25, 5 | 35, 0 |
| 20 | 40, 20 | 80, 0 |
| 100 | 40, 100 | 240, 0 |

A transaction that DynamoDB refuses costs one more request, however many of its items it names. The most is therefore one in each of the 20
transactions: twice the requests, and up to 200 write units for each refusal, which DynamoDB charges for canceled transactions too (the emulators do not count them;
calculated). Each changed item without a version costs another read and transaction, less than `delete()` of that stale instance.

The worst case is a DynamoDB that names one item in each answer. Each refusal still takes one item out, so 50 stale items of one transaction take
50 requests, as many as one each. An item that other transactions keep busy costs 8 attempts more: 4 of its pack and 4 alone.

## Consequences

* Deleting a collection is a query and one call for each model with unique fields. The single-table guide has the recipe.
* Items are deleted in no set order, and not together. A reader may see some of them gone.
* The default concurrency is low on purpose. A tenant's items are often one partition, which takes 1,000 write units a second; 1,000 small items need 2 seconds
  of that. More at once is throttled rather than faster.
* Memory holds every target. For more, an application makes a call for each page.
* There is no `condition=`, and no counterpart for writes: neither was asked for.
