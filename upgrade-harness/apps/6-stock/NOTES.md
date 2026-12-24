# NOTES: stock service on dynamoxy 0.9.1

What the guide (given/GUIDE.md, read in full before coding) did not settle for me, or where I guessed
or tried something. Sections are the guide's own (3 Modeling, 4 Reading, 5 Writing, 6 Unique values,
8 Transactions, 9 Single-table, 13 Retries, 14 Errors, 16 Testing, 10 Tables).

## Models and the stock invariant

1. **Keeping reserved within on hand.** I wanted `condition=Stock.reserved + n <= Stock.on_hand`.
   I did not try whether DynamoDB-style comparisons of two attributes or arithmetic work; the guide
   shows only attribute-against-value conditions (section 5 and 8). I guessed they do not, and did
   not verify. I chose a stored `available` field (= on_hand - reserved) that every write changes
   together, so each reserve is `condition=Stock.available >= n`. Read: section 5 (update actions,
   `set(User.visits + 10)` shows arithmetic only in actions).

2. **Index field references.** My first `GlobalIndex(partition_key=supplier_id, ...)` raised
   `NameError`: a field annotated without a specifier has no class attribute yet. Section 3 says to
   refer to it by name. I had skimmed past that; the string form works.

3. **Non-empty key-like text.** `Delivery.warehouse` and `article` are not keys, so the guide's
   rule against `""` in key attributes did not apply; an empty value was stored. I added
   `field(min_length=1)` (section 3, `field()` options). Lesson: check non-key text too.

## Writes

4. **`update()` of a missing item.** I expected UpdateItem's create-on-missing behaviour. Both a
   plain `update()` and a `tx.update()` of a missing row fail: in a transaction it shows up as a
   cancellation reason `ItemNotFoundError` on that step. Needed `upsert=True` (section 5). Upsert
   stored the defaults of fields I did not set (`reserved = 0`), which my count correction later
   relied on (see 10). Not stated in the guide's section 14 row, which says only "update() of a
   missing item" -> `ItemNotFoundError`.

5. **Transaction step numbers.** `reason.step` counts the `tx.*()` calls from 0 (my `tx.create()`
   was step 0). The guide says "their position" and does not say the base. Verified by a probe. The
   type of `reason.step` is `int | None`; pyright strict made me handle `None`.

6. **Refusals and ownership in one transaction.** I put the order's `create()` as step 0 and one
   stock update per line after it. An `ItemAlreadyExistsError` at step 0 means a repeat; a
   `ConditionalCheckFailedError` at step n means line n is short, with `reason.item["available"]`
   from the stored row. This matched the guide (section 8, "match reasons ... by `reason.step`")
   and worked on the first try.

7. **Repeats.** `reserve()` with the same order id: the transaction's create fails, and I return
   the stored status instead of checking stock again. A repeat with other lines is `OrderConflict`
   (my decision: the order id names one order). A lost answer is settled by the library's write
   ids (`testing.inject_fault(lose_response=True)` on `TransactWriteItems`): reserved once.

8. **Ship and release.** The order's status change and every stock change are one transaction;
   its condition is `Order.status == "reserved"`. A refused transaction re-reads the order: if it
   already has the wanted status, that is success (repeat); otherwise `OrderStateError`. I chose
   reads with `consistent=True` for the order.

9. **Apply a delivery once.** The marker is a separate item (`DeliveryApplied`), not a field of the
   delivery: a re-import of the file puts the delivery item whole (section 5: a put replaces the
   item), which would have erased a flag. The marker create in the transaction decides; a repeat
   gets `ItemAlreadyExistsError` at step 0 and returns False. Decision: a delivery applied with the
   quantity it had at that time; a later re-import with another quantity does not change the stock.

10. **Count correction.** Conditions: `on_hand == shown` and `reserved == reserved_read`, then
    `on_hand.set(counted)`, `available.set(counted - reserved)`. An unset `reserved` makes
    `Stock.reserved == 0` false (a comparison with a missing attribute is false, section 4), so
    every correction would be refused silently. Every row I create does store `reserved`, so this
    does not bite, but a row written by other tools would be refused forever. Not tested.
    For a missing row I use `not_exists()` conditions and `upsert=True`.

11. **Testing "the stock moved during the count".** My first try slowed `GetItem` with
    `latency=0.2`. The latency delays the call *before* it executes, so the read already saw the
    reservation and the correction succeeded. Slowing `UpdateItem` (after the read) gave the window.
    The guide says `latency=` "widens a race window" and does not say when it applies.

## Reading

12. **Consistent reads on a GSI.** I wrote `consistent=True` on the supplier index queries; it
    raised `ValidationError`. Section 4 says so; I had not carried it over. Removed.

13. **Pagination.** `page_size(50).limit(50).page()` gives 50 items and a cursor; `after(cursor)`
    continues; last page has `cursor` None. Sealed cursors need `cursor_secret` on the client.
    `testing.memory_client(**options)` takes the client options (I read its signature with
    `inspect`; the guide's section 16 does not say it). A tampered cursor (one middle character
    changed) and a cursor of another supplier are `InvalidCursorError`. A flip in the last base64
    character can leave the bytes unchanged (padding bits), so my test changes a middle character.

## Batches and the import

14. **`batch_put()` return and unprocessed items.** `batch_put()` returns None and raises
    `UnprocessedItemsError` with `.unprocessed` as `("put", stored_dict)` pairs. Section 5 says
    so; I used `delivery_id` from the stored dict to map back to line numbers. Fine.

15. **Duplicate keys in a batch, silent loss.** Two lines with the same `delivery_id` in one batch
    (and across chunks, and across the file): the last one is written and nothing reports the
    other. The guide says "the last one is kept" (section 5). For a file that is a real gap in
    "reports exactly which lines could not be stored": I did not find a way to detect duplicates
    across a two-million-line file without memory that grows with it. Open problem. A delivery id
    is assumed unique per line.

16. **Too-large items refuse the whole batch.** An item over 400 KB makes `batch_put()` raise
    `ItemTooLargeError` before any request (section 14 says batches refuse it; it does not say the
    rest of the batch is refused too). I fall back to one item per call for that chunk, so only the
    large line is rejected. Tested.

17. **csv field limit.** `csv` raises `csv.Error` for a field over 131,072 characters, which is
    below DynamoDB's 400 KB, and ends the reader. The reader goes on with the next line after the
    error, so I reject that line and continue (not in the guide; I found it by running a 140,000
    character line). A multi-line record that fails may leave its later lines as records of their
    own. Accepted.

18. **Import memory and speed.** One `Row` is reused; chunks of 1,000 instances and a bounded queue
    (4 workers). Rejects are written as they happen. 50,000 lines in 1.5 s on the memory backend
    (not DynamoDB; not measured against the real service). The tracemalloc peak includes the
    memory store's own items. I did not test a 2,000,000-line file.

19. **The `Row` of the brief.** The brief said the reused `Row` code already exists. It is not in
    this directory (only given/), so I wrote `Row` myself: a mutable dataclass with `load()`.

20. **Restarts.** The import has no checkpoint: a started-again import writes every line again
    (puts with the same content, safe because applied markers are separate). Tested: a second run
    gives 500 items, not 1000.

21. **Unrecoverable errors.** An error other than per-line and unprocessed-item errors (missing
    table, permission) ends the import (TaskGroup). Lines done so far are stored or rejected; the
    rest are not reported. The rejects file then lacks lines. Caller must rerun the file.

## Catalogue

22. **Removing a supplier.** `delete_many(query)` on the supplier's index query was the obvious
    tool, and section 6 says it frees guards with the items. Its `ItemsNotDeletedError` gives
    `.failed` (`FailedDelete.key` is the stored key dict) and `.error`. I raise when `.error` is set
    (stopped run) and report `left` otherwise. To test "left" I injected `error="conflict"` on
    `TransactWriteItems` for every attempt. I did not check whether `delete_many` reads the whole
    query into memory for 30,000 articles (the signature takes an iterable or async iterable).

23. **Index lag.** A global index can lag behind a write (section 4). An article added just before
    `remove_supplier` may be missed and keep its EAN code. I documented it in the docstring and did
    not fix it; a fix needs a scan or a read after a short wait. Open.

24. **Unique EAN codes and the "codes free at once" rule.** Unique guards are deleted by
    `delete_many`, in the same transaction as the item (section 6). A new article with the same
    EAN succeeds right after the removal (tested).

## Errors and failures in general

25. **Error classes.** `ValidationError` is not a `ValueError` (section 14). I catch both where
    input is parsed. `ItemTooLargeError` is a `ValidationError`.

26. **Decisions on failures.** Stock refusals are results (`ReserveResult.short`,
    `CountResult.corrected`), not exceptions. Invariant violations, unknown orders and wrong states
    raise. Lost answers are not retried by my code; the library settles them. A `TransactionCanceledError`
    with a conflict and no failed conditions re-raises (503 for the caller to retry).

27. **Repeats.** Reserve, ship, release and apply are safe to repeat with the same arguments. A
    count correction is not idempotent by design: a repeat after a success is refused (the stock
    moved), which the scanner must show.

## Tooling

28. **Five checks.** pyright strict, mypy strict, pyrefly, ty all pass on `app tests`. pytest is
    `asyncio_mode = "auto"` (pytest-asyncio is in the venv; the guide's examples do not say how async
    tests run). `tests/__init__.py` is needed for mypy since tests import `tests.conftest`.

29. **Not done.** No real DynamoDB or MiniStack run. No 2,000,000-line import. No ship/release
    concurrency beyond one pair of calls. No migration of an existing schema.

## Where I read the installed package instead of the guide

30. Signatures with `inspect` (Repository.update/batch_put/delete_many/get, Transaction.update/
    create/delete, Client.__init__, testing.memory_client, testing.inject_fault), the docstring of
    `ItemsNotDeletedError` and `FailedDelete`, and the fields of `FieldError`. Each was needed for
    an argument name or an attribute the guide does not list. I did not read any other source.
