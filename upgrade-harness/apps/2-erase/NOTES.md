# Notes

I read the whole guide (`given/GUIDE.md`) before writing code. I did not read the package's source or docstrings; everything below that the guide did not settle I tried against the memory client (dynamoxy 0.9.1). Nothing was run against MiniStack or AWS.

## Where the guide fell short or let me guess wrong

1. **Deleting an item that does not decode can leave its unique value taken for ever.** Wanted: to know what `delete_many()` / `delete()` do with a bad item. Guessed: they refuse it (`ItemDecodeError` in `.failed`), or delete item and guards together. True: `delete_many([key])` of a member whose stored `email` was a number deleted the item, reported success, and left the guard of the old e-mail (`_unique#...#email#...`). Delete by key of a model whose non-unique field is bad was applied, guards included. I had read section 6 ("Delete many items", "guards included ... on the conditions of `delete()`", "A guard is only deleted by a write of the item that owns it") and section 5 on `on_decode_error`; none says what a delete does with an item that does not decode. This matters for an erasure: the app never deletes an item it cannot decode; it reports it. Delete by key of an account item was also seen to raise "the delete was applied, but the item it returned does not decode": an exception from a delete that did happen, which section 14's `ItemDecodeError` row does not mention. The account is therefore read before it is deleted.
2. **`delete_many()` with a query that has `on_decode_error`** skips the bad items (handler called) and returns the count of the others, with no `ItemsNotDeletedError`. Plausible from section 4, but section 6 does not say it, and "`.deleted`/`.failed`" reads as if everything left over is reported. I page through the query myself and collect the handler's items.
3. **What `delete_many()` returns.** Guessed: items deleted ("returns how many"). True: a key of an item that does not exist counts too (`delete_many([missing_key])` returned 1). The report therefore does not add up return values; it is the total counted before deleting minus what is still there.
4. **An item already deleted, passed as a loaded versioned instance,** fails with `VersionConflictError` ("was deleted after it was loaded"). Section 6 says "items changed"; fine, but it means an overlapping second run reports spurious failures for that run.
5. **"50 items with one unique value in a transaction"** (section 6): members have two (e-mail, badge), so 33 per transaction. I wrote a test expecting 50 first. The rule (100 operations, guards included) follows from section 8, but a member without a badge makes the number vary.
6. **`ItemsNotDeletedError.failed` when `.error` is set** lists also the items never attempted, each with the same error. The guide ("the call stopped early") left this open. So a failure list after a throttled run holds up to a page of items that have nothing wrong with them; `stopped_by` tells them apart.
7. **A two-field key in `tx.delete`.** I guessed `tx.delete(Ref.account_id.eq(a), Ref.key_hash.eq(h))`, as `get()` takes them: `TypeError`. Section 4 does say "A key of two fields is two arguments in `get()` and `exists()`, a tuple in `batch_get()` and in writes"; section 8's `tx.delete`/`tx.update` examples all have one-field keys (`tx.check` with `Order` is not shown). My miss, but an easy one; the type checkers would have caught it too had I run them first.
8. **`tx.update()` by key of a unique field.** Section 6 says a transaction raises when another writer changed unique values "of a loaded instance" and says nothing of by-key updates. Tried: it works and moves the guard, and a missing item raises `ItemNotFoundError` from the commit, not `TransactionCanceledError`. In the end I use `tx.save()` of a loaded, versioned member.
9. **Conflicts on a `tx.check` that many transactions share.** Every join checks the account item. 200 concurrent joins on the memory backend had no `TransactionConflict`. I expect real DynamoDB to cancel some (my knowledge of DynamoDB, not tested here); section 8 says a transaction that meets another is canceled, and section 16 says memory calls "interleave as on DynamoDB", which made me think a test could show it. It did not.
10. **Table names need 3 characters** (DynamoDB's rule): `table="t"` in a probe failed. Not dynamoxy's to document, noted for completeness.

Things the guide answered well: the delete order for a partition with several models (section 6), `consistent=True` queries, guards being freed in the same transaction, `update()` by key of an old-shaped item being applied and then raising.

## Decisions about failures and repeated calls

- **Ids come from the caller** (`account_id`, `member_id`): a repeat of `sign_up`, `add_member` or `create_api_key` with the same values returns the stored item; different values raise. An erased account id cannot be reused (checked against the erasure record in the sign-up transaction), so a late job can never hit a new account.
- **Lost answers** of the transactions are settled by the library; tested with `lose_response`.
- **Conflicts and throttling** that outlast the client's retries propagate as `TransactionCanceledError` with `.retryable`; the caller repeats. `change_member_email` retries 3 times on a stale member.
- **Fencing:** the account is set to `erasing` first; every add and change checks `active` inside its own transaction. `look_up_api_key` answers None for such an account (two consistent reads).
- **Counts** are stored before the first delete, by `create()` of the job record, so kills, restarts and two runs at once do not change them.
- **An item that cannot be erased** (does not decode, its guard belongs to another item, its key item belongs to another account) stays, is listed with a reason that holds no values, and the account stays, closed, with its subdomain and billing e-mail still taken, until someone repairs the data and runs the job again. This is a product decision to confirm: the brief wants both "everything erased" and "which could not be".
- **A store failure** (throttling after retries, access denied, network) ends the run; the report says why in `stopped_by`. If the store fails before any delete, or while writing the report itself, `erase_account` raises and is run again.
- **`time_budget`** stops between pages; the first page of members and of keys is always processed. If a budget is tiny and a whole first page is failing items, runs make no progress.

## Limits not tested or not covered

- All of an account's items are in one partition. 50,000 members deleted transactionally is a lot of write units on one partition key; expect throttling, hence several runs. Not measured; the largest test has 1,200 members.
- The failure list is held in memory and returned whole.
- Data changed by other tools (a stored e-mail that no longer matches its guard) can still leave a stale guard; `verify_unique()` finds it, and is a full scan, so the job does not run it.
- Items in an account's partition with a missing or unknown `_type` are not seen.
