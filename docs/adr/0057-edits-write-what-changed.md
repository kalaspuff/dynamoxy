# 0057: rewrite() and patches with rules write what changed, through save()

Status: Accepted. Amends [ADR 0049](0049-rewriting-stored-items.md) (what a rewrite writes) and
[ADR 0050](0050-partial-updates-from-data-and-from-an-instance.md) (patches of models with rules of the whole
item or `before_save` hooks), and removes the case of `patch()` from [ADR 0056](0056-what-a-used-token-says.md).

## Context

Two calls read an item, change it and write it while it is the one that was read: `rewrite()`, for each item, and
`patch()`, for a model whose rules or `before_save` hooks need the whole item. Each had a loop of its own, and
each paid for the way it wrote:

* `rewrite()` replaced the whole item. DynamoDB has no condition for "no other attributes", so an attribute that no
  field declares, added between the read and the write by a writer that leaves the write id, was lost (#412).
  An item that the function returned unchanged was written all the same, with a new version and time.
* `patch()` ran validators and hooks on a copy, translated the difference into update actions and gave them to
  `update()`. Most of what the reviews of #403 found was in that translation: values encrypted with a nonce, the first
  value of an immutable field, items created by an upsert, recognising its own write after a cut (#422). `before_save`
  hooks ran without the `after_save` hooks that belong to them, and tokens needed a case of their own (#447).

Options:

1. **One loop, one write**: read, change, `save()`, where that `save()` sends what differs from the item as read.
2. **Refuse only the rare combinations** of `patch()` (`upsert=`, `token=`) and leave the rest. That removes the
   creation path, but keeps the translation, and does nothing for `rewrite()`.
3. **Leave `patch()`** and change `rewrite()` alone: two loops, and two answers to "what may another writer do".

No release has `patch()` or `rewrite()` yet, so what they do can still change without a migration.

## Decision

Option 1. `_editing.Edit` reads an item, gives it to a function, and saves the instance it returns, again from the start
when another writer changed the item meanwhile (8 times at most). `rewrite()` runs one for each item, and `patch()` one
whose function assigns the values.

* **It is an ordinary `save()`** of a loaded instance: validation, hooks, guards, versions, `updated_at`, derived
  attributes, immutable fields, write ids. Its `condition=` is that the item is still the one that was
  read, with the caller's own. The condition also knows that item (`_editing.Unchanged`): the repository that saves the very
  instance of the edit on it renders an `UpdateItem` of the attributes that differ.
  A separate "partial save" on the public API was left out: an application that wants one has `changes()`.
* **An override that passes `condition=` on is never protected less than by a plain condition**, whatever it writes with it: an
  `update()` with `changes()`, a transaction with a journal entry, a put of a copy. (With a condition added, `condition & other`, a save stays what it is.) These are
  ordinary writes on that condition. Writes of a copy, by another client, to another table or under another key (a
  mirror, a history item) have nothing to do with the edit. Nor does the edit follow what an override writes besides: an
  `update()` of the item before `super().save(condition=condition)` makes that fail. An earlier version kept the item in a hidden state of
  the instance and followed such writes; each review found another one that it did not see. After the save the item is
  read again when the instance does not tell what was stored, for what `patch()` returns and `rewrite()` counts.
* **The condition covers what was read**: the write id, the version, `updated_at`, the unique values, the attributes that the write changes, those of the
  other fields (missing ones too) and the rest of the item, 100 at most, in this order. A field that nobody here changed may still
  have decided what the function or a validator did, so comparing only what is written is not enough. An attribute that the
  condition cannot see (added since, declared by no field; or past the 100) stays, unless the write changes it: of more than about
  a hundred changes, those past the 100 can overwrite a change by a writer that leaves the write id.
* **An item that does not change is not written**, and `after_save` hooks do not run. The write id, the version and
  `updated_at` alone are no change, nor are derived fields whose template names them, unless the item has no version or time
  yet, or a rewrite with `keep_updated_at=True` sets the time itself. A caller's `condition=` is still
  checked, by an `UpdateItem` that writes nothing. A field that a hook or a codec stores differently each time (a
  nonce) is a change on every write, as for every `save()`: a rewrite is how such fields get a new key.
* **`patch()` leaves alone what only a read changed, `rewrite()` writes it.** A read may give a field in another form than stored:
  masked or upgraded by an `after_load` hook, a default the item lacks, a time in another format. `patch()` is told the fields to change, so
  it stores those, what is made of them, and what a hook or a validator changed then; a patch of the title must not store the
  mask of another field. `rewrite()` is given an instance to store and not told what its function set: it writes what a `save()` of
  that instance would. Such changes are often the purpose of a rewrite (the guide upgrades old shapes in `after_load` and returns every item),
  and a mask and an upgrade look alike, so leaving them out would skip these items without an error. The guide warns not to
  return items of a model whose hook masks a field.
* **More changes than an expression takes** (4 KB) are a put of the whole item on the same condition. Splitting them would
  show readers half of a change.
* **`patch()` of a model with such rules is a `save()`** of an instance of its own. So `before_save` and `after_save` hooks run,
  not an update's; an overridden `save()` sees the patch and the caller's condition, and an overridden `update()` does
  not. The whole item has to be valid, as for `save()`: a stored value that breaks a rule made since refuses every
  patch until it is repaired. Other models keep one `update()` and no read.
* **`upsert=True` and `token=` are refused for these models** (`TypeError`, before any request, also for `{}`), as
  `patch_actions()` is. `save()` has neither. A creation from request data is `create()`, which validates all of it,
  and a retry with a token is a transaction that saves the item. The refusal does not depend on the data, so the first test finds it.
* **The instance given to `patch()` is a target, not a source.** The item is read (also for a loaded instance) and the values are assigned to
  what was read. The instance stays as it is until the patch is stored, and becomes the item then. Its version is
  checked first. This costs a read that ADR 0050 saved, and takes away the case in which a stale instance refused a
  valid patch.
* **A cut write settles as before** (ADRs 0036, 0044, 0046). The client settles a lost answer by the write id. A cut patch stays
  pending on its instance: the same patch again finds the item it left, runs `after_save` and returns; any other call goes on from that
  item. A rewrite that was cut gives the item to the function again, which recognises it (ADR 0049).
* **`rewrite(keep_updated_at=True)`** leaves `updated_at` as stored (#412): a backfill is often no change that readers
  should see. Not taken from #412: *a dry run*, which would have to run hooks and overridden `save()` methods, whose
  effects dynamoxy cannot hold back; a function that counts and returns `None` says what it would do. *A limit on write
  units*: what a write costs depends on the item's size, indexes and guards, is known only afterwards, and is not returned by
  `save()`, which applications override. Each segment writes one item at a time, so `segments` limits the writes; the guide says so.

## Consequences

* One path decides what a conflict is, when an item is read again and what a write contains; `_patching` only makes values. `changes()`
  still compares values, since its actions go into an `update()` of the application's.
* A write sends the new value of what changed and the old one of what is compared. Its capacity is that of a put: DynamoDB
  charges an update for the whole item. An item that needs nothing costs its read only.
* What another writer changes past the 100 compared attributes is not seen: a rule was then checked with the older value.
  Only the put of more than 4 KB of changes can still lose an attribute that the condition does not see.
* A guarded write (unique fields) is a transaction, which returns no item: the instance after a `patch()` does not hold what
  others added since the read, as after an `update()`.
* The same patch made again after a cut one that was applied writes nothing, so an overridden `save()` is not called for it, but
  `after_save` hooks run: what must see every patch (an audit) belongs in a hook. Without write ids nothing tells that the earlier
  one was applied, and a hook that counts runs again.
* A patch by key with a lost outcome has no instance that remembers it. Sent again it sets the same values, and a hook
  that counts runs again.
