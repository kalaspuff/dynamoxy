# 0050: Partial updates from data, and of an instance's changes

Status: Accepted

## Context

Every PATCH endpoint and admin form updates some fields from a dict, and dynamoxy had no call for it (#193).
Applications wrote `users.update(key, *(getattr(User, name).set(value) for name, value in body.items()))`:
untyped, an `AttributeError` for unknown names, `ValueError` (a server error) for keys, one problem at a
time, and any field of the model open to the client. After changing a loaded instance, the only write was
`save()`, which replaces the whole item: right with a version, a lost update without one.

## Decision

### `Repository.patch(target, values, *, fields, condition, upsert, token)`

* **On the repository, not on models**: every model method takes a name away from fields.
* **It makes update actions and calls `self.update()`.** Guards, versions, timestamps, derived attributes,
  write ids, tokens and settlement are the update's, and overrides of `update()` (auditing, tenant checks)
  see patches. `patch_actions()` gives the actions for transactions, instead of a `Transaction.patch()`.
* **Everything refused is in one `ValidationError`, before any request.** `update()` raises `ValueError` for
  a key or an immutable field, a mistake of the code that calls it; here the names are input. Errors carry
  the name as given, since that is what the sender knows. Names that are no field's are quoted and cut to
  64 characters in messages.
* **`fields=` limits what a call may change.** What a client may set (not its role) is the application's to
  say. It is optional, because a body class often says it already; the guides use both.
* **Values are validated as assignments, once.** For a pydantic model the field's pydantic validator gets the
  value as given (conversions, `mode="before"` validators, strictness), which `update()` cannot do for
  `set()`, whose value is encoded first. The actions are marked, so that the update does not validate them
  again: a validator that is not idempotent would be applied twice.
* **Aliases and names are both taken.** Request JSON has aliases, `model_dump()` has names. A key that is one
  field's name and another's alias is refused, as are two keys for one field: guessing would write the
  wrong field.
* **`None` empties optional fields and is refused by all others**, as an assignment refuses it. Removing the
  attribute of a field with a default would make `null` mean "reset to the default", a surprise for a role
  or a plan. `update(User.plan.remove())` still says that explicitly.
* **Nested objects are replaced.** A merge (RFC 7396) reads well for flat objects, but needs the parent map to
  exist, has no answer for lists, and stores an object that nobody validated as a whole. Replacing is what
  an assignment does, in one sentence.
* **`{}` writes nothing**, and is checked and answered like an update: an `UpdateItem` without an update
  expression, on the condition that the item exists, has the instance's version and passes `condition=`.
  A read would need the condition evaluated locally and another IAM permission than the patch itself. Raising
  would make every handler special-case an empty body, and moving `updated_at` would record a change that did
  not happen. A patch with the values stored already is a write: telling would take a read. `update()` without
  actions stays an error, since `user.name = "Ada"; await user.update()` would lose the change.
* **An upsert that leaves required fields without a value** is a `ValidationError` naming them, for the same
  reason as above.

### `dynamoxy.changes(instance)`

* **A function that returns actions**, so that they go into an update by instance (version checked), by key, in
  a transaction, or next to other actions.
* **A field changed when its stored form differs from the one a read of the loaded item gives.** Comparing with
  the stored attributes alone calls changes what only reads differently: another text of a datetime, a missing
  attribute's default, what a validator or an `after_load` hook makes of the value. A hook that decrypts would
  make `changes()` store the plain text. So the loaded item is decoded again, hooks included, but only when a
  field differs from the attribute. A snapshot at each load would cost every read a deep copy.
* **Whole fields.** Two writers of one map or list overwrite each other; nested actions would need the parents
  to exist, and list positions shift.
* **A default that each read makes anew** (`default_factory=uuid4`, also of a member of a nested document), where
  the item has no value: decoding again gives another one. Models with such fields remember what each read made
  (`ModelState.made`), so only a value that the application set is a change. The other models pay nothing.
* **It validates as `save()` does**, model validators included, since a changed list was never assigned.

Loaded instances shared lists and maps inside `Any` and JSON values with the stored item they remember, so a
change in place changed both and could not be seen. The schema now copies those on decoding and encoding; other
types were converted into new collections already.

## Consequences

* `patch`, `patch_actions` and `changes` are public API; a repository subclass with a method of the first two
  names overrides it.
* Reads and writes of `Any` and JSON fields copy their lists and maps once more.
* Rules over several fields are not checked by `patch()`, as by `update()`: the guides say to load, assign and
  save.
