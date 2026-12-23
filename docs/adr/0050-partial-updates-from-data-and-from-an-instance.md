# 0050: Partial updates from data, and of an instance's changes

Status: Accepted. Amended by [ADR 0057](0057-edits-write-what-changed.md): a patch of a model with rules of the whole
item or `before_save` hooks is a `save()` of the item as read, without `upsert=` and `token=`. What is said below of
hooked copies, upserts and tokens of such patches is history; it still holds for `changes()`.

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
* **`fields=` limits what a call may change, and is required.** What a client may set (not its role, not when
  the item expires) is the application's to say, and a call that says nothing would allow all of it: recipes
  are copied, so the short form must be the safe one. `ALL_FIELDS` says "every field an update can change"
  in a word that a review finds. It is a constant, not a string such as `"*"`, which type checkers cannot tell
  from an iterable of names.
* **Values are validated as assignments.** For a pydantic model the field's pydantic validator gets the
  value as given (conversions, `mode="before"` validators, strictness), which `update()` cannot do for
  `set()`, whose value is encoded first. The actions are marked, so that the update does not validate them
  again: a validator that is not idempotent would be applied twice.
* **Each value is validated as it reads back, too**: put in its stored form, decoded and given to pydantic, as
  the next read does. The two differ for a `Decimal` in an `Any` field, whole seconds of a TTL, a set
  that becomes `None`, and the output of a validator that breaks its own rule. `after_load` hooks are not part of
  the check where the item is not read: they change instances, and rules belong in validators.
* **A patch never stores an item that its model refuses to read.** Rules of several fields (pydantic's model
  validators and validators with a `ValidationInfo`, `@dynamoxy.validator`) cannot run on one value, and
  reads of pydantic models run them: `{"end": 0}` stored under a `start` of 1 would make every read and scan
  of the item fail. A model with such rules is read (a loaded instance has its item), changed and validated
  as loading, assigning and saving would, all new values at once; the result is decoded as a read would, and
  written on condition that the item is unchanged, or the patch starts again (8 times at most, as `rewrite()`).
  Unchanged is compared by attributes (`unchanged()`), not by the version alone, which writers other than
  dynamoxy leave as it is. Models without such rules keep the single write. Alternatives: documenting the
  gap leaves it open to the untrusted data this call is for; refusing such models takes `patch()` from
  those that need it most; translating rules into conditions is not possible for Python code.
* **`before_save` hooks run**, on the copy that is validated, for the same models' sake: a hook that encrypts or
  normalizes a field decides what may be stored, and a patch that skipped it would store plain text. Refusing
  a field that `after_load` changed would miss hashed passwords (no `after_load`) and fields that were empty.
  Fields that a hook or a validator derives from the patched ones are written with them. A hook that makes
  another text each time (a nonce) is no change of the fields it was not asked to change: they are compared
  as a read gives them. The hooks may run several times, and for a write that then fails.
* **An upsert creates the item as the hooks left it**: the update's completion takes the fields that the patch does
  not name from the hooked copy, not from the caller's instance, which still holds what a hook removed (a password
  it hashed). For such a model, an item that exists gets the patch alone, no other value of the instance.
* **An immutable field without a value can get its first one** from a hook or a validator, as in `save()`: the
  data may not name such a field, but a hook that fills a field added later must not make its items
  impossible to patch. The update requires that the item still has none, also for the actions of `changes()`.
* **Only a write that was not applied is made again.** The update tells when it was applied, since an
  `after_update` hook or an `update()` override may raise the very errors that a lost race raises.
* **A loaded instance refuses nothing by itself**: it may be stale, so the item is read before its values
  refuse the patch. That is a `VersionConflictError` when a versioned item changed.
* **`patch_actions()` refuses models with either** (`TypeError`): it has no item, and the caller's transaction is
  no place for a condition it does not see. Loading, assigning and `tx.save()` does the same there.
* **`update()` does not check such rules**, and its documentation says so: its values are the code's, many of its
  actions (`add`) have no value to check, and a read before each would take away what it is for.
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
  field differs from the attribute. A codec that encodes the same value differently each time (a nonce) is
  recognised by encoding the loaded value once more, and its values are compared themselves. A snapshot at each load would cost every read a deep copy.
* **Whole fields.** Two writers of one map or list overwrite each other; nested actions would need the parents
  to exist, and list positions shift.
* **A default that each read makes anew** (`default_factory=uuid4`, also of a member of a nested document), where
  the item has no value: decoding again gives another one. Models with such fields remember what each read made
  (`ModelState.made`), so only a value that the application set is a change. The other models pay nothing.
* **It stores what `save()` would store** in the fields that changed: they are validated, since a changed list was
  never assigned, and `before_save` hooks and model validators run as above, on a copy of the instance. An
  asynchronous hook cannot run in a function, and leaving it out would store what it guards: `TypeError`.
* **It needs the client**, whose hooks may encrypt a field: an unpickled instance, which has none, is refused
  unless a client is set, rather than compared without them.
* **It does not guard the item**: an update by key of a model without a version writes the changes over what other
  writers stored since, and rules of several fields were checked with the values as loaded. An instance of a
  versioned model is checked by its version.

Loaded instances shared lists and maps inside `Any` and JSON values with the stored item they remember, so a
change in place changed both and could not be seen. The schema now copies those on decoding and encoding; other
types were converted into new collections already.

## Consequences

* `patch`, `patch_actions`, `changes` and `ALL_FIELDS` are public API; a repository subclass with a method of the first two
  names overrides it.
* Reads of `Any` fields and writes of `Any` and JSON fields copy their lists and maps once more. The copy
  cannot wait until `changes()` needs it: by then the application has changed the values in place.
* A patch of a model with rules or hooks of the whole item costs a read more, needs `dynamodb:GetItem`, and can
  fail with `ConditionalCheckFailedError` under steady contention. An item that does not decode cannot be
  patched (`ItemDecodeError`): `update()` or `rewrite()` repairs it.
* With `token=`, such a patch sent again after another writer changed the item raises
  `IdempotentParameterMismatchError`: its condition names another item. It is not applied twice. Without write ids
  that is so for a plain retry too, since nothing tells that the item is the one the first attempt left. A model
  that turns write ids off gives that up; remembering tokens elsewhere would cost a second item for each patch.
* Without write ids, a change of an attribute past the 100 compared is not seen. DynamoDB takes 300 operators in a
  condition, and splitting it over a transaction is not possible for one item.
* A validator that takes a `ValidationInfo` runs on the value alone first, without the other fields in `info.data`. One
  that converts its input only with their help refuses the patch. Leaving that check to the whole item would report
  such a value apart from the others, after a read.
