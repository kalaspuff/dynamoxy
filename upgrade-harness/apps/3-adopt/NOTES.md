# Notes

I read the whole guide and the README before writing code.

## Where the guide did not tell me, or let me guess wrong

1. **A time without microseconds in a key read with `from_key`.**
   - Wanted: `TRIP#2026-11-03T07:15:00Z#t-81f2`.
   - Guessed: the template `TRIP#{start:%Y-%m-%dT%H:%M:%SZ}#{trip_id}`, since section 9 says "templates format datetimes with a spec (`{placed_at:%Y-%m}`)".
   - True: `TypeError` when the class is defined ("the format may leave a part of the value out"). A `codec=` is needed.
   - The guide (section 9, existing layouts) says "give the field a `codec=` that writes the stored form", but not how to write a datetime codec. No built-in format writes whole seconds (section 3, "Timestamp formats"). `datetime_format="iso_z"`, which section 9 suggests for an old service, writes `.000000Z` and would not match.
   - I read the source of `dynamoxy.codecs.DateTimeCodec` (`inspect.getsource`) to learn which methods to override (`encode`, `validate`).

2. **Empty values in a hand-written key.**
   - Wanted: `TRIP#2026-11-05T07:00:00Z#` to count as broken.
   - Guessed: a `from_key` field with `min_length=1` would refuse it on read.
   - True: it decodes with `trip_id == ""`. Section 3 says constraints do not run on reads, but I had not connected that with fields parsed from keys, and section 9 only speaks of keys "in another form".
   - Found by trying. Fixed with a codec (`IdCodec`) whose `decode` refuses `""`.

3. **Keeping the old layout needs `write_ids=False`.**
   - The guide says so only inside the `from_key` bullet of section 9 ("with `write_ids=False` and `SortKeyPrefix` writes keep the old layout exactly"). `_wid` appears in sections 8 and 13.
   - The `SortKeyPrefix` bullet, which is where someone adopting a table starts, does not mention it. Someone without `from_key` fields could miss it and write `_wid` into the old service's items.
   - I did not guess wrong, and tests assert the exact attributes of every item written.

4. **What `write_ids=False` costs.** Section 13 says which calls then raise `WriteOutcomeUnknownError`. Confirmed by trying:
   - A `create()` with a lost response raises it.
   - An `update()` with a `condition=` and a lost response raises it. Section 13 does not name this case (a `SET` is re-sent, then its own condition fails).
   - An `update()` by key without a condition succeeds.
   - A `client.transaction()` with a lost response is applied once and returns normally.

5. **A server error on a create of an existing key.** My first test expected the "already exists" error after an injected `internal` error. It gets `WriteOutcomeUnknownError`, as section 13 says ("never a conflict error"). The mistake was mine.

6. **`SortKeyPrefix` on a query of `gsi1`.** Section 9 says "queries add `begins_with`, scans filter", but not what happens on an index with another sort key. Tried: a `DAY#` item planted under `DRIVER#d` is left out of the driver query.

7. **Broken keys and `on_decode_error`.** Section 4 speaks of stored items that do not decode. I tried that a key the template cannot parse reaches the handler too: it does, for `TRIP#yesterday#x`, `.000Z`, `+01:00`, a missing id and an extra `#`.

8. **Async tests.** Section 16 shows `async def test_...` but does not say which pytest plugin runs them. I looked in `site-packages`, found `pytest-asyncio` and set `asyncio_mode = "auto"`.

Clear and right in the guide: `from_key`, upsert in a transaction with `add`, `reason.step` and `code`, `exists()` counting items that do not decode (section 4), cursors refused for another partition.

## Failures and repeated calls

| Operation | Decision |
| --- | --- |
| Register | A create on condition that the key is free. After an unknown outcome the item is read: equal content counts as success, other content as "exists". Two identical registrations at once could then both succeed. |
| Change plate or status | `SET` by key, safe to repeat. A missing vehicle is refused and not created. If the stored item does not decode, `ItemDecodeError` is raised although the change was applied. |
| Record trip | One transaction: create the trip (if absent), add to `odo`, upsert the day. The trip item is the only record of the request, so no new item type is needed and a repeat at any later time is a `DUPLICATE`. Same key with another km or driver: `TripConflictError`. Unknown outcome: read the trip, which exists only if it was counted. Other errors: the device sends it again. |
| Paged reads | Items that do not decode are logged (field names only) and left out. |
| Month report | Lists broken items. Any service error fails the whole report. It is not one snapshot, so an open day can differ while trips arrive. |
| Idle job | Writes only while `status` and `odo` are as read, so a status change or a trip made at the same moment wins. An outage stops it with an `ExceptionGroup`; running it again is safe. |

## Assumptions to confirm with the product owner

- **`odo` becomes fractional** (120334 + 41.7 = 120375.7). This is exact and counts once, and Node has one number type, but check that the old service shows or validates it correctly. Rounding each trip would drift.
- **The old service writes trip keys as shown** (UTC, whole seconds, `Z`). Keys in another form are reported as broken, left out of listings and sums, and a device's resend of such a trip would be counted again.
- **A trip that the old service stored is taken as counted.** A repeat sent here adds nothing, even if the old service failed to add it. The month report shows the day's mismatch, but not an `odo` mismatch.
- **Only `active` vehicles become `idle`** (`from_statuses` changes that). A newly registered vehicle without trips becomes idle on the first night.
- **A 0 km trip** does not change `odo`, so one recorded at the very moment of the idle job's write does not stop it.
- **A day is the UTC day** of the trip's start.
- **The report compares km within 0.001**, in case the old service added totals in floating point.
- **The report reads all of a vehicle's trips and summaries**, because a broken key belongs to no month. Cost grows with history. Keys that do not start with `TRIP#` or `DAY#` (such as `trip#...`) are not seen.
- **Page tokens:** give the production client a `cursor_secret`. Without one, callers can read and edit the keys in a token. The services also do not check that the caller may see the VIN or driver asked for; the API layer must.
- **Tables:** the services never call `ensure_tables()`. It is used only through the in-memory client in tests.
- **Not run against real DynamoDB or an emulator**, only the in-memory backend.
