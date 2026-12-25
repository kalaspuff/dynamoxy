# 0005: Unique attributes with guard items written in transactions

Status: Accepted, amended by [0013](0013-stored-forms-read-back-as-written.md)

## Context

Applications need unique values besides the primary key (emails, handles). DynamoDB only
guarantees key uniqueness. Global secondary indexes are eventually consistent and cannot enforce
uniqueness.

## Decision

* For each value of a `unique=True` attribute, store a guard item in the same table with
  partition key `_unique#<Entity>#<attribute>#<value>` (and sort key `_unique` when the table has
  one).
* Every write that sets, changes or removes a unique value, and every delete, runs as a
  transaction containing the item and the guard puts (`attribute_not_exists`) and deletes.
* Each guard item records the key of the item that owns it (`_owner`). Guard deletes are
  conditional on the guard being missing or owned by the written item
  (`attribute_not_exists(<pk>) OR (_owner.<pk> = :pk AND _owner.<sk> = :sk)`): when stored data
  breaks the constraint (items stored before the field became unique, or by other writers), a
  write of one item must not remove the guard of another item that holds the same value. The
  write is refused with `UniqueConstraintError` instead; a silent skip is not possible inside the
  transaction.
* `Repository.verify_unique()` compares items and guards in one scan, and
  `Repository.repair_unique()` creates missing guards and deletes or reassigns orphaned ones.
  Each fix is a transaction conditioned on the data being as scanned (the guard still missing or
  unchanged, the item still holding the value, the old owner unchanged), so a repair running next
  to live writers never takes or frees a value they hold; values several items hold are reported,
  never resolved automatically. A guard of such a value whose owner is gone, holds another value or
  cannot be read refuses the writes of every holder, so it counts as orphaned too, and
  `repair_unique(skip_duplicates=True)` deletes it. No holder gets a guard before it is the only one.
* Batch writes of such models are refused; `update()` requires `set()`/`remove()` for unique
  fields so the new value is known.
* Repository reads exclude guard items.

## Consequences

* Uniqueness holds as long as all writers use dynamoxy (or the same protocol).
* Such writes cost twice the write capacity and an extra write per changed value, and need the
  old value (from the loaded instance or one consistent read).
* The guard key format is a stored format (ADR 0008): changing it needs a migration.
