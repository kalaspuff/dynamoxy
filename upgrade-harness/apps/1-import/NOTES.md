# NOTES: nightly supplier catalogue import (dynamoxy 0.9.1)

What I read first: the whole of `given/GUIDE.md` (sections 1 to 17) and `given/README.md`.
Beyond the guide I read installed docstrings and signatures in `.venv` only where noted below:
`dynamoxy/batch.py` (the BatchWriter class comment, `put()` and `delete()`), `dynamoxy/errors.py`
(`UnprocessedItemsError`, `FieldError`), `dynamoxy/testing.py` (`memory_client`, `items`,
`inject_fault`), and `dynamoxy/client.py` (`batch_writer`, `table_prefix`).

## Where the guide left me guessing, or where I had to try something out

1. **What a failed batch reports, and which write it names.** Wanted: each write that was not
   stored, with its line number in the file. Guessed: the `put()` that raised the error might not be
   in `.unprocessed`. Found by trying it: it is. With every BatchWriteItem failing, the flush at the
   100th `put()` raised, and its `.unprocessed` held those 100 writes, the 100th included. Read:
   guide section 5 ("Batches") and section 14 (`UnprocessedItemsError`), plus the BatchWriter
   docstring in `batch.py`. The guide says what is reported but not which `put()` raised it, so I
   checked.

2. **The shape of the unprocessed entries.** Wanted: a way back from an unprocessed write to its
   line. The guide says they are "stored dicts (match them to your data by key)". I could not match
   on the key alone, because one sku may appear on several lines. So each product stores its `line`
   attribute, and I read `line`, `supplier_id` and `sku` back from the entries. Found by trying it:
   values come back as plain `str` and `int` (a `Decimal(1)` price came back as `int`), and
   `error.error` is the request's exception. The guide does not say that `.error` can be `None`, so
   I guard for it.

3. **Duplicate keys across flushes.** The guide says that a batch keeps the last of two writes to
   one key, and that "a flush waits for an earlier one still sending the same key". The second
   statement sits under "Tasks can share a writer". I assumed that one task's flushes obey it too.
   Found by trying it: 1,000 lines over 7 skus, with concurrent flushes, leave the last line of each
   sku, and so does a run with 2 ms of latency on each write. Read: the BatchWriter class comment
   in `batch.py`, which says the flushes of one key wait for each other.

4. **Reusing one object across batch puts.** Guide section 5 says a batch writer writes the item as
   it was at `put()`, and that what you assign afterwards is an unsaved change. I relied on that for
   the "family" reuse. Consecutive lines that differ only in sku and stock mutate one `Product`
   between puts. The test `test_consecutive_lines_of_one_family_keep_their_own_values` checks that
   each product keeps its own stock. The guide is clear on this; I note it because the whole
   memory-saving design depends on it.

5. **A key from the file reached a query and crashed the job (my bug, the guide was right).** A
   supplier id with `#` in it is refused when the product is built (`must not contain '#'`). My first
   version recorded the supplier before building the product, so the removal query ran with that
   value and raised `ValidationError` out of the whole import. Fix: a supplier is recorded only once
   its product is accepted by `put()`. The guide does say that key values are validated before any
   request (sections 3 and 4). I had not applied that rule to the set of suppliers I query later.

6. **Querying one shard of a templated partition key.** The supplier's products are spread over 16
   partitions with the key template `SUPPLIER#{supplier_id}#{shard}` (a `shard` field that
   `zlib.crc32` derives from the sku, so every process agrees). Guide section 9 and section 4 say a
   query may pass the template's fields. I passed `Product.supplier_id.eq(...)` and
   `Product.shard.eq(...)` with `consistent=True`, which works. The guide does not say whether the
   stored key form (`Product.partition.eq("SUPPLIER#S1#03")`) is preferred; I did not try it.

7. **Consistent reads for the removal pass.** The guide says the table's reads can be made
   consistent, and that global indexes cannot (section 4). I used the table, not an index, because an
   eventually consistent read could show this run's product as an earlier version and remove it. The
   reason is written in the code. Not in the guide: how long a write can take to show in a read.

8. **Batch retries absorb small faults.** I wrote a seeded test that injects 1 to 30
   `BatchWriteItem` faults. Zero writes failed in every trial, because the batch's retry rounds
   (`batch_max_rounds`, section 13) recovered them. The test only exercises the failure path with 40
   or more faults. The guide does say the rounds retry unprocessed items, but not that a few faults
   never reach the caller.

9. **Retries are logged to stderr by default.** Without any logging setup, each failed batch request
   prints an ERROR line on stderr (`dynamoxy.request`, "BatchWriteItem failed after 4 attempts").
   Section 15 says events go to `dynamoxy.*` loggers and does not say what happens when none is
   configured. I left the default on, since an operator of a nightly job should see these. The
   failure tests print a lot as a result.

10. **Table name length.** `memory_client(tables=(Product,))` with a table named `p` fails at once
    with CreateTable's "must have length greater than or equal to 3". The guide does not give the
    table name rules. This is DynamoDB's rule, not dynamoxy's.

11. **Which async test plugin.** The guide shows `async def test_...` with no fixture or plugin.
    The venv has pytest-asyncio 1.5.0, so I used it with `asyncio_mode = "auto"` in `pyproject.toml`.
    The guide does not say which plugin it expects.

12. **pyrefly configuration.** With no `pyrefly.toml`, pyrefly reads `[tool.mypy]` from
    `pyproject.toml` and prints a notice saying so. It passes with that. Not in the guide.

13. **Unprocessed `delete()`s in a batch.** I counted removals as the number of queued deletes minus
    the entries in `.unprocessed`. That assumes the `delete()` that raised is in the list, as the
    `put()` was in item 1. Tested with a refused removal (150 stale products, all removals refused):
    removed 0, not removed 150, then a restart removes 150. The guide shows `batch.delete` with an
    `await`, and accepts an instance.

## Decisions about failures and repeated calls

- **A broken line** (wrong field count, bad price, non-finite price, stock that is not a whole
  number, a time without a UTC offset or not ISO 8601, an empty sku or name, text that is not UTF-8,
  a record the csv module cannot read, or a product the model refuses) is recorded with its line
  number and reason, and reading goes on. Blank lines are skipped. A header without a required
  column is a `CatalogueFormatError`, and nothing is written. Column names match loosely
  ("Supplier ID", "updated time", "updated_at" for "updated time").
- **A write the store did not accept** is recorded with its line number, sku and the request's
  error's class. Whatever the failures, "not stored" means not stored: the product keeps whatever
  it had before, which may be an older version.
- **Duplicates**: the last line of a sku wins. If a later line of the same sku was stored, an
  earlier failed write is dropped from the report. If the stored product came from an earlier line,
  the report says so ("the stored product is from line N"), because the last line did not land.
- **Removal is all or nothing for the run.** Products of a supplier that is in the file, and that
  carry another run, are removed only when the import had no rejected line and no product that was
  not stored. Otherwise nothing is removed, and the report says why. A single broken line therefore
  holds back removals for every supplier until the file is fixed. I chose this because a rejected
  line may be a product that is still listed, and deleting it would do harm. Per-supplier blocking is
  possible but needs the supplier of each broken line, which a broken line may not have.
- **A check that DynamoDB cannot answer** (the query for removals, or the job dying) raises a
  `DynamoxyError`, or the exception of the job, and nothing is removed. A failed `GetItem` in
  the settle step is reported as "not checked" for that product, and it counts as not stored.
- **Restarts.** Every product written by a run carries the run's name, and a restart must give the
  same name. A restart writes the same items again (each `put()` writes the whole item, so the
  writes are the same), and then the removals run as usual. A restart with a different name works
  too, but then products of the earlier name are removed as long as the new run is complete. There
  is no checkpoint: a restart reads and writes the whole file again.
- **The count of stored products** is exact, not the number of acknowledged writes: after the
  writes, the job reads each supplier's shards and counts the products that carry this run's name.
  That costs a read of every product of those suppliers, which is also what the removal pass needs.
- **A job that dies** removes nothing. The writes it made stay, and the restart completes them.
  Tested by making the parser raise partway through a file.
- **No locking.** Two imports of the same supplier at once are not supported.
- **Not handled:** a stored product of a listed supplier that does not decode (`ItemDecodeError`)
  stops the removal pass, and so the job. Only this job writes these items, so I did not add
  `on_decode_error`. Untested.
- **Not handled:** a supplier with no lines in tonight's file keeps its products, because the file
  cannot say which supplier it was meant for. Confirm with the product owner that an empty file for a
  supplier should not remove its products. Not confirmed.
- **Speed:** I could not measure DynamoDB here. On the in-memory backend, 20,000 lines take about 0.6
  s with parsing included (`test_a_large_file_is_imported_line_by_line`). That is not a DynamoDB
  figure.
- **Memory:** the file is read line by line through the csv module. What the job keeps is the
  rejected lines, the failed writes (one per product that failed), the set of suppliers, and one
  product per family. A field over 128 KB is a broken line (csv's limit).

## Results

- `.venv/bin/python -m pytest -q`: 46 passed.
- `.venv/bin/pyright --pythonpath .venv/bin/python app tests` (strict): 0 errors.
- `.venv/bin/mypy --strict app tests`: no issues.
- `.venv/bin/pyrefly check app tests`: 0 errors.
- `.venv/bin/ty check app tests`: all checks passed.
