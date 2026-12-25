# Writing data

## Choosing a write

| Method | Stored item | Fails when | Typical use |
| --- | --- | --- | --- |
| `create(item)` | new item | the key exists (`ItemAlreadyExistsError`) | inserts |
| `put(item)` | replaces whatever is stored | a unique value is taken, or `condition=` | idempotent upserts of whole items |
| `save(item)` | replaces | the stored version differs (`VersionConflictError`) | read-modify-write of versioned models |
| `update(item_or_key, *actions)` | changes attributes in place | item missing (`ItemNotFoundError`, unless `upsert=True`) | counters, partial changes |
| `patch(item_or_key, values, fields=...)` | changes the fields that a dict names | as `update()`; names or values that a request may not write (`ValidationError`) | PATCH endpoints, admin forms |
| `delete(item_or_key)` | removes it | version (instances) or `condition=` | deletes |
| `delete_many(items_or_keys)` | removes each, as `delete()` | reports the items it could not delete (`ItemsNotDeletedError`) | many items of a model with unique fields |

All writes run hooks (updates and deletes by key have no instance to run them on), validate, maintain automatic and derived fields and unique guards,
and refresh the instance from DynamoDB's response. After a write, an instance shows the stored item, with the
changes on top that the write did not store ([Unsaved changes and updates](#unsaved-changes-and-updates)).

A write of an instance that was loaded (read or written by dynamoxy) keeps what it was loaded
with:

- Its key cannot change (nor a field that a key template uses): `put()`, `save()`, `update()`,
  `delete()`, batch puts and deletes and transactions raise `ValueError` before any I/O, so no
  write reaches another item. Write a copy as a new item
  (`await orders.create(order.copy(customer_id="c2"))`, of a pydantic model `model_copy(update={...})`) and delete the old one. `refresh()`
  reloads the item the instance was loaded from, which undoes such a change.
- `immutable=True` fields keep their stored value: a changed one raises `ValueError` when it would be written. A field
  that the stored item does not have yet can get its first value.

## Creating from the model

`Model.create(client, ...)` builds an instance from field values and writes it as a new item,
in one call:

<!-- example: setup
import dynamoxy
from dynamoxy import Attr, F, field, partition_key, sort_key


class Address(dynamoxy.Document):
    city: Attr[str]


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str]
    name: Attr[str]
    status: Attr[str] = field(default="active")
    nickname: Attr[str | None] = field(default=None)
    visits: Attr[int] = field(default=0)
    credits: Attr[int] = field(default=100)
    score: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    history: Attr[list[str]] = field(default_factory=list)
    stats: Attr[dict[str, int]] = field(default_factory=dict)
    address: Attr[Address] = field(default_factory=lambda: Address(city="Malmö"))


class PageStats(dynamoxy.Model, table="page-stats"):
    page: Attr[str] = partition_key()
    title: Attr[str]
    views: Attr[int] = field(default=0)


class Event(dynamoxy.Model, table="events"):
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()


client = dynamoxy.testing.memory_client(tables=(User, PageStats, Event))
users, stats, events = client.model(User), client.model(PageStats), client.model(Event)
-->

```python
ada = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
# the same as: ada = await client.model(User).create(User(user_id="u1", ...))
await ada.increment(User.visits)                      # `ada` is stored and bound

bo = User(user_id="u2", email="bo@example.com", name="Bo")
await bo.create(client)                               # an instance built already
```

`user.create(client)` writes an instance you built (or got from elsewhere) as a new item, like
`client.model(User).create(user)`: it returns the instance itself, now stored, with its automatic
fields set, and bound to `client.model(User)`. It takes no field values and no condition; for a
condition, use `client.model(User).create(user, condition=...)`.

- The values are validated like constructor arguments, before any I/O, and type checkers
  check them like the constructor's: names, types and required fields.
- It fails like `create()` when the key exists (`ItemAlreadyExistsError`) or a unique value is
  taken (`UniqueConstraintError`), and runs the `before_save` and `after_save` hooks.
- The instance it returns is bound to `client.model(User)`, a plain repository. Code that
  relies on the overrides of a repository subclass (auditing, tenant checks) calls
  `UserRepository(client).create(...)` instead.
- The client comes first and positionally, so a field may be named `client`. Models hold no
  client ([ADR 0017](../adr/0017-models-create-items-with-an-explicit-client.md)). The client is
  optional: `await User.create(user_id="u1", ...)` and `await bo.create()` use the client of the
  current `dynamoxy.use(client)` block, else the process-wide `dynamoxy.set_default_client(client)`,
  and raise `RuntimeError` before any I/O without one
  ([ADR 0029](../adr/0029-a-default-client-for-model-calls.md)).

## Writing through an instance

An instance that a repository read or wrote remembers that repository, so it can write itself:

```python
user = await users.get_or_raise(User.user_id.eq("u1"))
user.name = "Ada"
await user.save()                                     # users.save(user)
await user.save(condition=User.status == "active")

await user.increment(User.visits)                     # +1, atomic; a missing number counts as 0
await user.decrement(User.credits, 10, condition=User.credits >= 10)
await user.add(User.tags, "vip")                      # sets: one element, or a set of elements
await user.add(User.history, "signed-in")             # lists: appended, created when missing
await user.add(User.score, 5)                         # numbers
await user.increment(User.stats["logins"])            # nested paths
await user.update(User.name.set("Ada"), User.nickname.remove())  # any update actions
await user.refresh()                                  # reload in place
await user.delete()                                   # users.delete(user)
```

| Instance method | Does |
| --- | --- |
| `save(condition=)` | `repository.save(item, ...)`: creates the item or replaces it, with the version check for versioned models |
| `delete(condition=)` | `repository.delete(item, ...)`: returns the item as it was stored, or `None` |
| `update(*actions, condition=, upsert=)` | `repository.update(item, *actions, ...)` |
| `add(path, value, condition=)` | an update that adds to a number, adds set elements or appends to a list |
| `increment(path, amount=1, condition=)`, `decrement(...)` | an update of a number: `ADD` for attributes, `SET p = if_not_exists(p, 0) + n` for nested paths (the item must have the map) |
| `refresh(consistent=True)` | `repository.refresh(item)` |

- They call the repository's own methods, so everything on this page applies (validation,
  hooks, versions, unique guards, automatic and derived fields), and so do the overrides of your
  repository subclasses: an instance read by a `UserRepository` saves through it.
- Every read binds instances (`get`, queries, scans, `batch_get`, `transact_get`, collections,
  `refresh`), and so does every write (`create`, `put`, `save`, `update`, batch writes,
  transactions). An instance stays with the repository, and client, that last read or wrote it;
  transactions and batch writers keep that binding.
- New instances are not bound until a repository writes them: `await user.create(client)` (or
  `users.create(user)`, `save`/`put`, `User.create(client, ...)`) first. `copy()` results (of native models) and unpickled instances
  are not bound either. Their methods go through `client.model(User)` of the current client (a
  `dynamoxy.use(client)` block, else `dynamoxy.set_default_client(client)`), exactly as
  `client.model(User).save(user)` and the others would, which binds them; without a current
  client they raise `RuntimeError` before any I/O.
- `add`, `increment` and `decrement` check the value against the attribute before any I/O, and
  type checkers check it too: `increment(User.name)` raises `TypeError`,
  `increment(User.visits, 0.5)` a `ValidationError`.
- Like every update of an instance, they check the version of versioned models. For hot
  counters that should not conflict with other writers, update by key:
  `await users.update(User.user_id.eq("u1"), User.visits.increment())`.
- The instance is refreshed from DynamoDB's result after each of them.

## Update actions

<!-- example: setup
user = await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
-->

```python
await users.update(
    user,
    User.visits.add(1),                       # ADD (numbers and sets; missing counts as 0 / empty)
    User.name.set("Ada"),                     # SET a value
    User.score.set(User.score + 5),           # arithmetic: + and -
    User.nickname.remove(),                   # REMOVE
    User.tags.delete({"old"}),                # DELETE elements from a set
    User.history.append_or_create(["login"]), # list_append, creating the list if missing
    User.address["city"].set("Lund"),         # nested paths
)
```

| Action | Expression |
| --- | --- |
| `path.set(value)` | `SET path = :v` (value, another path, `path + n`, `path - n`) |
| `path.set_if_not_exists(value)` | `SET path = if_not_exists(path, :v)` |
| `path.if_not_exists(default)` | an operand: `User.n.set(User.n.if_not_exists(0) + 1)` |
| `path.add(value)`, `increment(n)`, `decrement(n)` | `ADD path :v` |
| `path.remove()` | `REMOVE path` |
| `path.delete(values)`, `discard(values)` | `DELETE path :set` |
| `path.append(list)`, `prepend(list)` | `SET path = list_append(...)` (the list must exist) |
| `path.append_or_create(list)` | `SET path = list_append(if_not_exists(path, :empty), :v)` |

Rules from DynamoDB: one action per path, no overlapping paths (`a` and `a.b`), key attributes
cannot change. dynamoxy also refuses updates of the fields a key template uses (they are part of
the key), of derived (templated) and `immutable` fields, and of unique fields with anything but
`set()`/`remove()`.

`None` means "no attribute" for model fields, as in `put()` and `save()`: `User.nickname.set(None)`
removes the attribute (it never stores DynamoDB's `NULL`). A `NULL` that another writer stored
reads as `None` too, so `User.nickname == None` matches items without the attribute or with a
`NULL`, and `!= None` matches the others; also of a field that cannot be `None`, whose items
another writer may have stored without it. Untyped paths (`F("x")`) keep DynamoDB's `NULL`.
Empty sets are no attribute too (DynamoDB has none, and a `NULL` would make later `add()` and
`delete()` of the set fail): `User.tags.set(set())` and `User.tags.remove()` empty a set field,
and `User.tags == set()` compares like `== None`.

`remove()` also works on a field that is not optional but has a default
(`text: Attr[str] = field(default="")`, `labels: Attr[list[str]] = field(default_factory=list)`):
the item then stores no attribute, and reads back the default, as items written before the field
existed do, so derived attributes, unique guards (none for a removed value) and the refreshed
instance follow the default. Fields without a default refuse it (`is required and cannot be
removed`), since an item without the attribute would not decode, and so do fields whose default
comes from a factory other than an empty value's (`list`, `dict`, `set`, ...): each read of such
an item calls it again, and `uuid4`, `datetime.now` or a function of yours may give another value
each time, as may a factory that takes the values of other fields
(`default_factory=lambda values: ...`, of native and pydantic models). Set a value instead, or
declare a fixed default with `default=`.

An update of an item that lacks a field with a default (stored before the model had it) renders the
derived attributes that use the field from the default, as `save()` does. A fixed default stays out
of the item: an update stores what its actions name. A default that each read makes anew, and a
missing `created_at()`, is stored with them, so that the item goes on reading the value that its key
has. When another writer stores the field meanwhile, the update is made again with that value (or is
a `VersionConflictError`, for an instance with a `version()`). An item that lacks a required field
of the template raises `ItemDecodeError`, and nothing is written.

`increment()`, `decrement()` and arithmetic (`User.score + 5`) check their operand against the
field: an `int` field takes integers (`User.visits.increment(0.5)` raises `ValidationError`), a
`timedelta` field durations.

Templated attributes are rendered again when an update changes a field they use, including the
automatic ones: a template of `updated_at` or `version` (`"{status}#{updated_at}"`) follows every
update. A text that the update copies from another field (`set(User.nickname)`) or adds to a list
or map must not contain the template's [separators](single-table-design.md#separators-in-values),
and when another writer changes the copied field meanwhile, the update is made again with its new
value. Arithmetic may leave a value outside the field's constraints; if an index key or unique value
relies on them, the update raises `ValidationError` instead, before it writes.

Values you `set()` are validated like constructor arguments (type, constraints such as `ge` or
`pattern`, validators; for pydantic models the field's pydantic validators, see
[pydantic](pydantic.md)), and removing a required field is refused, all before any I/O. Arithmetic
(`add`, `increment`, `set(path + n)`) happens in DynamoDB and cannot be checked locally: guard it
with a condition (`condition=Account.balance >= amount`). The same goes for the length of a list, set or map that `append()`, `add()`, `delete()` or a path changes.
Without the condition, an item outside the constraints is stored: a pydantic model cannot read it (`ItemDecodeError`), and other models refuse its next `save()`.

`update()` checks each value alone, since it trusts the code that calls it: rules of several fields
(`@dynamoxy.validator`, pydantic's model validators and validators that take a `ValidationInfo`) and
`before_save` hooks do not run. An update can store an item that such a rule refuses, and a pydantic model
then cannot read it (`ItemDecodeError`). Where the model has such rules, use
[`patch()`](#partial-updates-from-a-dict) or change an instance and `save()` it, or guard the update with
a condition that says the rule (`Event.end.set(end), condition=Event.start <= end`).

`update()` of an instance checks its version (for versioned models) and refreshes it; `update()` of
a key (`User.user_id.eq("u1")`) only needs the key, so it suits hot counters. Keys can also be given
as field values: `devices.update({"device_id": device_uuid}, ...)`.

### Unsaved changes and updates

After a write, an instance shows the item as stored, with the changes of yours on top that the write did not store.
A `save()` or `put()` stores all of the instance. An `update()` or `patch()` stores what its actions name, and what you
assigned to other fields stays in the instance, for the next `save()`:

```python
user.name = "Ada Lovelace"
await users.update(user, User.visits.add(1))    # stores the visit, not the name
assert dynamoxy.changes(user)                   # the name is still a change
await users.save(user)                          # stores it
```

This holds for `update(token=...)` and for the updates of a transaction too. When you assigned a field that the update changes as well:

- **An action that replaces the value wins**: `set()` to a value or from other attributes, `remove()` and every field of a `patch()`. The update came after the
  assignment.
- **An action that depends on the attribute's stored value is refused** before anything is sent: `add()`, `increment()`, `append()`, a member of a
  map or document. The item would hold one of the two changes, and the instance the other. The error is a `ConditionalCheckFailedError`
  (`VersionConflictError` with a `version()`) and names the field: `save()` the instance first, or `refresh()` it to drop your change. Nothing is refused when
  the instance already holds what the update makes of the stored value.

When another writer changed a field that you had assigned, and the instance learns of it by the answer of an `update()`, your value was not made
from the stored one. The instance keeps it, but `save()` and `put()` are refused with the same error, as they would undo the other write. It names the
fields. Set each with an `update()`, which stores your value whatever the item holds, or assign the stored value to drop yours: the `save()` then stores
the other changes. Or `refresh()` the instance, which drops them all, change it again and save. Only an answer can tell this. A model without a `version()` whose instance
is saved right after the assignment [replaces what others stored](constraints-and-concurrency.md#optimistic-locking), as before. One instance that would be refused
refuses its whole `batch_put()`, before anything is sent. A default that another writer stored in an item without the attribute does not count as a change.

An answered `delete()` ends what the instance held, in a transaction or a batch too. A `put()` directly after it still stores the whole instance, and so does a `save()` of a
model without a `version()`. But once another writer created the item again, an `update()` or `patch()` of the instance gives it that item, and only what you assigned since
you called the `delete()` stays on top, for the next `save()`. What
another task assigns before an async `before_delete` hook has returned counts as the hook's, which ends with the delete. A field that
is set back to its stored value while the `delete()` waits counts as unchanged if another call of the instance is answered meanwhile
([#580](https://github.com/kalaspuff/dynamoxy/issues/580)): leave an instance alone until its `delete()` is answered.

So do not put values on an instance that must not be stored. Two kinds of code did so safely while an update dropped them, and now store them
with the next `save()` of that instance:

- **Input that is not checked yet**: `user.status = form["status"]` for all fields, then an `update()` of the allowed ones. Use
  [`patch()` with `fields=`](#partial-updates-from-a-dict), which refuses any other field and assigns nothing.
- **A value changed for display**: `user.email = "***"`. Change a copy (`user.copy()`), or what you show.

A `refresh()` drops your changes: the instance is the stored item then. An instance that you made yourself and never wrote or read, such as
`User(user_id="u1", ...)`, has no item to compare with. It is an address for `update()`, whose answer replaces all of it.

## Partial updates from a dict

`patch(target, values, fields=...)` sets the fields that a dict names. It is the update for data whose names and
values are not trusted: the body of a PATCH request, an admin form, a message.

```python
body = {"name": "Ada Lovelace", "nickname": None}     # request JSON, or body.model_dump(exclude_unset=True)
user = await users.patch(
    User.user_id.eq("u1"), body, fields=[User.name, User.nickname, User.address]
)
```

It writes through `update()` (or, for a model with rules of the whole item, [through `save()`](#patches-of-models-with-rules-or-hooks)),
so unique guards, versions, `updated_at`, derived attributes and write ids follow as there, and `condition=`, `upsert=`
and `token=` are `update()`'s. What it adds is what it refuses, all at once, in one `ValidationError` before any request (rules of the whole item once it is read; `.errors` lists each by the name in the dict):

- **`fields=`** is what this call may change, and has no default: a model also has fields that a client must
  not set, such as a role, a balance or an expiry time, and dynamoxy cannot know them. Where the data may
  change everything (an administrator's form, a trusted service), say so with
  `fields=dynamoxy.ALL_FIELDS`: every field that an update can change, `ttl()` fields included.
- **Names** are the fields' Python names, or the aliases of a pydantic model. Refused whatever the call
  allows: names that are no fields, key fields and the fields a key template uses, derived (templated)
  fields, automatic ones (`created_at()`, `updated_at()`, `version()`) and immutable ones (also pydantic's
  `Field(frozen=True)`). The entity type and the write id are no fields.
- **Values** are validated as an assignment to the field is: its type, constraints and validators, and for
  a pydantic model what pydantic makes of the value (`"41"` is an `int` unless the field is strict, a JSON
  list fills a set, `mode="before"` validators run). They are validated again as they read back, which may be
  another value (a fraction inside an `Any` field reads as a `Decimal`, an empty set as `None` in an optional
  field): one that the model would refuse on every read is refused here.
- **Rules of the whole item**: `@dynamoxy.validator` methods, pydantic's model validators and its field
  validators that take a `ValidationInfo` run on the changed item. `{"end": 0}` is refused when the stored
  `start` is 1 and the model wants them in order, so a patch never stores an item that its model refuses.
  An `after_load` hook is no such rule: put the rule in a validator.

A name left out and an explicit `None` (JSON's `null`) are different things:

| Field | Left out | `None` |
| --- | --- | --- |
| `X \| None`, also with another default | stays as stored | becomes `None` (the attribute is removed, not set to the default) |
| required | stays as stored | refused |
| not optional, with a default (sets, lists and maps too) | stays as stored | refused: send the value; an empty set, list or map empties it |

With `model_dump()` instead of `model_dump(exclude_unset=True)`, every field the client left out arrives
as an explicit `None` or default, and is written.

**Nested objects are replaced, not merged.** `{"address": {"city": "Lund"}}` sets the whole address, as
`user.address = Address(city="Lund")` does: its other members get their defaults, and a required one that
is missing is refused. The value stored is then one that was validated as a whole, and does not depend on
what another request stored. To change one member, update its path
(`User.address["city"].set("Lund")`).

**A patch without values** (`{}`) writes nothing: `updated_at`, the version and the write id stay as they
are, and no hooks run. It checks what an update would, that the item exists (also with `upsert=True`, since
it creates nothing), the version of an instance and `condition=`, and returns the item as stored. A patch
that names a field is a write, also when the value is the stored one, except for
[models with rules or hooks](#patches-of-models-with-rules-or-hooks).

`users.patch_actions(values, fields=...)` gives the update actions alone, for a transaction or together
with actions of your own. Leave the fields that your own actions change out of `fields=`, as `visits` here:
DynamoDB takes one action per attribute, and a client could make the call fail (`ValueError`).

```python
async with client.transaction() as tx:
    tx.update(
        User.user_id.eq("u1"),
        *users.patch_actions(body, fields=[User.name, User.nickname]),
        User.visits.add(1),
    )
```

Actions made without the item cannot check rules of the whole item or run `before_save` hooks:
`patch_actions()` raises `TypeError` for a model that has any. Load the item, assign the fields that the
request may change, and `tx.save()` it.

### Patches of models with rules or hooks

A model with rules of the whole item, or with `before_save` hooks (its own or the client's, which may encrypt or
normalize what is stored), cannot be patched without its item. `patch()` then does what you would write by hand, without the race: it reads the item, assigns the values, and calls `save()`, which here writes only the attributes that changed. What a
read only shows in another form (a field that an `after_load` hook masks, a default that the item lacks) is not stored, unless the patch names it.

- **Hooks and overrides** are `save()`'s: `before_save` and `after_save` run, `before_update` and `after_update` do not. A
  repository that overrides `save()` sees these patches, one that overrides `update()` sees those of other models.
  The `condition=` that the override is given says that the item is still the one that was read: pass it on to
  whatever writes the item, or another writer's change can be lost. An `update()` of the item before `super().save()` makes that
  condition fail, so update after it. An audit is
  best kept in client-level `after_save` and `after_update` hooks: they also run when the same patch is made again after a cancellation
  and finds that it was applied, which writes nothing and calls no `save()`.
- **Other writers** keep their changes. The write is made on condition that the item is the one that was read. When it is
  not, the patch starts again from the item as stored then, 8 times in all, and hooks and validators run again. An attribute
  that no field declares stays, also when it was added in between.
- **Nothing to change, nothing written**: when the item has the values already, there is no write and no `after_save` hook, and
  the version and `updated_at` stay. `condition=` is still checked.
- **The whole item has to be valid**, as for every `save()`. A stored value that breaks a rule you added since
  (`max_length=` made shorter) refuses each patch that does not repair it, with a `ValidationError` that names that field (a pydantic model does not decode it):
  [rewrite the stored items](patterns.md#rewriting-stored-items) when you tighten a rule. An item that does not decode is an
  `ItemDecodeError`: your data's problem, not the client's.
- **`upsert=True` and `token=` raise `TypeError`.** To create an item from a request, `create()` it. For a retry that is applied
  once, load the item, assign the fields that the request may change, and `tx.save()` it in `client.transaction(token=...)`.
- **An instance** given as the target is not changed until the patch is stored, and shows the item as stored then; what you
  changed on it and did not save is not written, and stays an unsaved change. If another writer changed the item since it was loaded, a model with a version
  raises `VersionConflictError`; when the item is gone, every model raises `ItemNotFoundError`.

It costs one consistent read more than other patches, and needs the permission `dynamodb:GetItem`. A dynamoxy error of an `after_save` hook is an
`AfterHookError`: the patch is stored ([hooks](modeling.md#lifecycle-hooks)).

## Updating what changed on an instance

`save()` writes the whole item. `dynamoxy.changes(instance)` gives the update actions for the fields that
changed since the instance was read or written:

```python
user = await users.get_or_raise(User.user_id.eq("u1"))
user.name = "Ada"
user.tags.add("vip")                                  # changed in place: counts too
if changed := dynamoxy.changes(user):                 # [] when nothing changed, which update() refuses
    await user.update(*changed)                       # SET name, tags
```

- Fields that did not change are not written, so what another writer stored in them meanwhile stays. For a
  model without a version that is the difference to `save()`, which replaces the item. The update of an
  instance checks its version, so with a version another writer's change is a `VersionConflictError`;
  `users.update(User.user_id.eq("u1"), *changed)` writes the changes on whatever is stored.
- A field is set as a whole: of two writers that change two members of one map or set, the last one wins,
  unless the update has `condition=User.tags == tags_as_read` (read again and repeat it when that fails). A counter
  changed with `user.visits += 1` sets the number; use `increment()` for counters.
- A field changed when its value differs from what a read of the item as loaded gives. The comparison
  decodes that item again and runs the `after_load` hooks on it, so that what they change (a field they
  decrypt) is no change; a codec that stores another text each time (encryption with a nonce) has its values
  compared with `==`. Values that a codec of your own returns must not share lists or dicts with what it was
  given, or changes in place cannot be seen.
- The actions store what `save()` would store in those fields. Changed values are validated, and when
  something changed, the `before_save` hooks and the model's validators run, on a copy of the instance: a field
  that a hook encrypts is written encrypted, and what a validator derives from a changed field (a slug)
  is written with it. A field encrypted by code outside such hooks is your code's to encrypt here too.
  Asynchronous `before_save` hooks cannot run in a function: it raises `TypeError` (`save()`, or `patch()`).
- An unpickled instance is bound to no repository, so the hooks of its client (one may encrypt a field) are not
  known: call `changes()` inside `with dynamoxy.use(client):`, or with a default client. It raises `RuntimeError`
  otherwise.
- It raises `ValueError` for an instance that was not loaded, or holds only the fields a projection read,
  and when the key or the stored value of an immutable field changed. An immutable field that had no value can
  get its first one, on condition that the item still has none.

## Conditions

```python
await users.put(user, condition=User.email.not_exists() | (User.email == user.email))
await users.update(User.user_id.eq("u1"), User.credits.add(-10), condition=User.credits >= 10)
await users.delete("u2", condition=User.visits == 0)
```

When a condition fails, `ConditionalCheckFailedError.item` holds the stored item (DynamoDB returns
it on failure; no extra read).

## Upserts

`update(target, *actions, upsert=True)` updates the item, or creates it when it is missing. The
created item must be a complete model item, so dynamoxy:

- writes the entity type (single-table models) and `created_at`, `updated_at` and `version`;
- gives every field the actions leave alone its value with `if_not_exists`: the field's default
  for key targets, the instance's value for instance targets (existing items keep theirs). A
  default factory that takes the values of other fields gets the key and the values the
  actions set; one that reads anything else is left to the item's reads, which compute it from
  what the item stores, and derived attributes built from its field are left out until a write
  that knows its value (`save()`, or set the values it reads in the actions). One that fails on
  the values the upsert knows raises before any I/O, as the constructor would (its reads would
  fail too);
  `X | None` and set fields of key targets get no default: they store `None` and empty sets as
  no attribute, which `if_not_exists` cannot tell from a new item, so it would replace an
  existing item's. A created item reads `None` or an empty set there unless the actions set it
  (an instance's value fills an existing item's `None` or empty set the same way);
- renders derived (templated) attributes from those values. An existing item keeps its own. One that lacks such an attribute, as it was stored
  before the model had it, gets it made of the item's values, not of the defaults: the upsert reads that item, and writes on condition that nothing changed
  since. For an item that has the attributes, and for a new one, a plain upsert reads nothing. With `token=` and in a transaction, whose request
  cannot be changed once it was sent, it reads the item first when a template uses a field that neither the key nor an action gives. A `unique` attribute needs its guard item:
  an upsert by key, or of an instance that was not loaded, reads the item first and writes the value with its guard.
  One of a loaded instance leaves it to the item, also when an older item lacks it: the next `save()` writes both;
- refuses, before any I/O, an upsert that leaves a required field without a value. Provide it in
  the actions, usually with `set_if_not_exists(...)`, which never overwrites an existing value:

```python
await stats.update(
    PageStats.key(PageStats.page.eq("home")),
    PageStats.views.add(1),
    PageStats.title.set_if_not_exists("Home"),
    upsert=True,
)
```

Models with templated keys need the values the templates use: pass the key as field values
(`orders.update((Order.customer_id.eq("c1"), Order.order_id.eq("o1")), ..., upsert=True)`, or a
dict of them) instead of a stored key.
Unique attributes must be set by the actions of an upsert that may create the item (so the guard
item is written), unless the target is a loaded instance: the item has their guards then, so an upsert
that does not set them requires the item, and raises `ConditionalCheckFailedError` when another writer
deleted it (`create()` the instance instead).

## Batches

<!-- example: setup
items = [Event(stream="s1", seq=seq) for seq in range(60)]
keys = [(Event.stream.eq("s1"), Event.seq.eq(seq)) for seq in range(60)]
-->

```python
await events.batch_put(items)        # BatchWriteItem in chunks of 25, in parallel
await events.batch_delete(keys)
found = await events.batch_get(keys) # BatchGetItem in chunks of 100
```

- Not atomic and unconditional: each item succeeds or is retried on its own.
- Unprocessed items (throttling), and the items of a request that failed with a retryable error,
  are sent again with backoff for `batch_max_rounds` rounds; a request that fails with an error
  that is not retried (validation, access denied, a missing table), or with a clock skew error
  its own retry did not fix, stops the batch, once the
  requests in flight finished. What remains raises `UnprocessedItemsError` with `.unprocessed`
  and the request's error in `.error`. Only the writes that were made update their instances
  and run `after_save`/`after_delete` hooks.
- Two writes of the same key in one request are invalid in DynamoDB: `batch_put()`,
  `batch_delete()` and `client.batch_writer()` write each key once (the last write wins). The
  batch writer flushes every `flush_size` operations; the writes a flush's
  `UnprocessedItemsError` reports are no longer queued. A flush that is cancelled, or whose
  request fails before anything was sent, puts its writes back, except those of keys
  written again since (by another task's `put()` and flush of the same writer): the newer write
  replaced them.
- **A batch writer writes the item as it was at `put()`.** `put()` runs the `before_save` hooks, sets `updated_at` and the
  version, and validates and encodes the item; one that is refused is not queued, and the others stay. So one instance
  can be put for many items (`event.seq = n; await batch.put(event)`), and its `after_save` hooks are given each item as
  written. What you assign after `put()` is not written: after the flush it is an unsaved change of the
  instance, which `save()` or `update(event, *dynamoxy.changes(event))` stores. `before_delete` hooks run in `delete()`.
  An instance that was ever read, or written other than by a batch writer, keeps its key: for another item, put a `copy()`.
- A queued put is left out when the same instance was written since, by a `save()`, `put()`, `update()` or `delete()` that was
  answered: it is older. Writes of the item through another instance or by key do not hold it back: the flush replaces what they did.
- A full queue holds the encoded items besides your instances: `flush_size` times 400 KB at most (40 MB by default),
  and usually far less, as texts and binary values are shared with the instances. Lower `flush_size` for many large items.
- Several tasks can share one writer, and the last write of a key queued still wins: a flush
  waits for an earlier flush that is still sending the same key (resending unprocessed items
  after a backoff, or retrying its request), and leaves out the writes that newer ones replaced
  (their instances stay as they were, without `after_*` hooks).
  When the `async with` block raises, the writer writes
  nothing more, as a transaction: what is queued stays in it (`len(batch)`), also what other
  tasks queue afterwards (it no longer flushes at `flush_size`), and `await batch.flush()`
  writes it. After that `flush()`, or entering the writer again with `async with`, it flushes
  at `flush_size` again.
  An `after_*` hook that fails stops the block too: its `AfterHookError` says that the item of `.key` was
  written, and so were the others of its flush, but not what came after them. Batch writes are unconditional,
  so writing the whole block again is safe while nobody else changed the items.
- Raw items name no key: `Table.batch_write()` refuses two writes of one key (more than 25 writes with a `ValidationError` that
  gives their positions, before anything is sent), and so does the flush of a batch writer that was given a `put_item()` without `key=`
  ([low-level access](low-level-access.md#batches-of-raw-items)).
- Refused for models with unique attributes: use transactions or single writes, and
  [`delete_many()`](constraints-and-concurrency.md#unique-values) to delete many items with their guards.
- `before_save` hooks run for batch puts; conditions and versions do not apply.

## Attributes the model does not declare

A write of a loaded instance (`save()`, `put()`, batch puts) keeps the attributes of the stored
item that no field declares: a newer version of the application (during a rolling deploy) or
another service may have written them. Remove one with an update:
`await users.update(user, F("legacy_name").remove())`. A write of an instance that was not loaded
replaces the item, as before.

Documents do the same with the keys of their map: a document read from an item writes back the
keys no field of its class declares, in `save()`, `put()` and update values, also through copies
(`user.copy(user_id="u2")` keeps the keys of its documents). A document the application builds
(`user.address = Address(city="Lund")`) replaces the map.

## Deleting

`delete()` (`await users.delete(user)` or `await user.delete()`) returns the deleted item (or
`None` when nothing was stored), runs delete hooks and removes unique guards in the same
transaction. Deleting a loaded versioned instance checks its version. A deleted instance is no
longer loaded but stays bound to its repository.

As in DynamoDB, a `condition=` also applies when nothing is stored:
`await users.delete("u1", condition=User.visits == 0)` raises `ConditionalCheckFailedError` when
there is no item `u1` (and cancels a transaction that has it), while `User.visits.not_exists()`
holds for a missing item.

To delete many items, `batch_delete()` is the cheapest, and checks nothing. `delete_many()` deletes each item as `delete()`
does, in packed transactions: with its unique guards, its version and its hooks, and with a report of the items it
could not delete ([Deleting many items](constraints-and-concurrency.md#unique-values)). It takes models without unique
fields too, at twice the write units of `batch_delete()`, when versions have to be checked.

## Time to Live

Set a `ttl()` field to a `datetime` (`None`, in a field declared `X | None`, is no expiry);
DynamoDB deletes expired items within a few days. Until then they are still returned: filter them
out in reads that must not see them (`.filter((Session.expires_at > now) | Session.expires_at.not_exists())`).
