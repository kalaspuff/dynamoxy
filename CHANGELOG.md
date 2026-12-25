# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/) (0.x: minor versions may contain breaking changes).
Entries are generated from conventional commits with [git-cliff](https://git-cliff.org)
(`cliff.toml`) by the release workflow; edit the generated text if it needs polishing.

## [Unreleased]

## [0.11.0] - 2026-12-25

This release changes what an instance holds: it is the stored item with your unsaved changes on top, by one rule for every write, also when calls are cut or tasks share it.
Key templates that can give two items one key are refused, and values that no read could decode are refused before they are stored.
It has breaking changes: read [Upgrading](CHANGELOG.md#upgrading-to-0110) first, and the [known bugs](CHANGELOG.md#known-bugs-in-0110) before you rely on it in production.

### Upgrading to 0.11.0

These notes start from 0.10.0. From an older version, follow [those of 0.10.0](CHANGELOG.md#upgrading-to-0100) first. Python 3.12 or newer and pydantic 2.7 or newer are needed, as before.

- **No migration is needed**, but for key templates that you decide to change. Items, guard items, versions, write ids, tokens and cursors have the same form in 0.10.0 and 0.11.0. Both versions can work on one table while you deploy,
  and you can roll back. Only [pickled instances](CHANGELOG.md#breaking-in-0110) go one way: 0.10.0 does not read those of 0.11.0.
- **Before the deploy**, run the [check of your key templates](CHANGELOG.md#ambiguous-key-templates), and look for the code that the first two points of the next list describe. That code raises no error: it stores something else than before.
- **During the deploy**, 0.10.0 processes still do what is fixed here, so repair items (`rewrite()`, `repair_unique()`) once none of them is left.
- **Do not add a `version()` to a model in this same deploy.** That takes [two deployments of its own](docs/guides/constraints-and-concurrency.md#optimistic-locking), with any version of dynamoxy: processes that run the model without the field
  do not change an item's version, and a `save()` of the others can undo what they wrote.

### Breaking in 0.11.0

- **An `update()` or `patch()` of an instance keeps what you assigned to it and did not save**, in every field that it did not write itself, and the
  next `save()` stores it ([#505](https://github.com/kalaspuff/dynamoxy/issues/505), [ADR 0066](docs/adr/0066-an-instance-is-an-item-and-the-changes-on-top.md)).
  The answer replaced those values before, without an error: `user.name = "Ada"`, `await users.update(user, User.logins.add(1))` and
  `await users.save(user)` stored no name. The same holds for `update(token=)` and for the updates of a transaction.
  **Two kinds of code store wrong data now, without an error.** Look for instances that are given values which must not be stored, then updated, and saved later:
  - **Unchecked input**: `user.status, user.name = form["status"], form["name"]`, then `users.update(user, User.name.set(user.name))` as only the name may be
    changed, and a `users.save(user)` for another reason stores `status="admin"`. Use `patch(user, form, fields=[User.name])`,
    which refuses any other field.
  - **A field masked for display**: `user.email = "***"`, then an `update()` that counts the visit, and a later `save()` stores the mask. Mask a
    `user.copy()`, or the response.

  Other code to look for:
  - Code that relied on `update()` to drop assigned values, or returned the instance as the stored state, has to call `refresh()`, which still drops them.
  - What a `before_update` hook assigns to the instance is stored by its next `save()`.
  - An action that changes a part of a value that you assigned or changed in place and did not save (`add()`, `append()`, a member of a map) raises
    `ConditionalCheckFailedError`, or `VersionConflictError` with a `version()`, before anything is sent. One of the two changes was lost before.
    `save()` first, or `refresh()`. An action that replaces the value (`set()`, `remove()`, every field of a `patch()`) wins over the assignment, as before.
  - A `save()` or `put()` raises `ConditionalCheckFailedError` (`VersionConflictError` with a `version()`) when it would undo what another writer changed in a field that
    you had assigned: `user.name = "Ada"`, another process stores the name `"Grace"`, then `users.update(user, User.logins.add(1))` and `users.save(user)`. The `save()` stored the instance
    without your name before. The error names the fields. Set each with an `update()`, or `refresh()` the instance, change it again and repeat the `save()`.
    One such instance refuses its whole `batch_put()`, before anything is sent.
  - After an answered `delete()`, only what you assigned since you called it is a change. An `update()` replaces the rest with the stored item. A `put()`, or a `save()`
    without a `version()`, directly after the `delete()` stores the whole instance, as before.
- **Two updates with the same actions and different tokens count twice** ([#507](https://github.com/kalaspuff/dynamoxy/issues/507)). When the first `update(token=)` of an instance
  was cut, the second one was answered as the first before, whatever its token was. Look for code that makes a token for each attempt instead of one for each request:

  ```python
  # Wrong: each attempt is an update of its own, and two of them can count.
  for _ in range(3):
      with contextlib.suppress(TimeoutError):
          async with asyncio.timeout(1):
              return await users.update(user, User.credits.add(10), token=str(uuid.uuid4()))

  # Right: one token for the request, made before the first attempt. The caller's idempotency key is better still.
  token = str(uuid.uuid4())
  for _ in range(3):
      with contextlib.suppress(TimeoutError):
          async with asyncio.timeout(1):
              return await users.update(user, User.credits.add(10), token=token)
  ```

  An update by key always counted twice in the first form.
- **0.10.0 and earlier do not read the instances that this version pickled**: they raise `AttributeError: ... '_unpickled_state'`. This version reads theirs. If a
  queue or a cache holds pickled instances, deploy what reads them first, and empty it before a rollback.
- **With a `version()`, every write of an instance whose item has no version yet checks that it still has none** ([#559](https://github.com/kalaspuff/dynamoxy/issues/559)). These are items
  stored before the model had the field. Only `save()` checked it: `update()`, `patch()`, `delete()`, `delete_many()` and those of a transaction went through over what another writer had
  stored. They raise `VersionConflictError` now (`ItemNotFoundError` for an update of an item that is gone; `delete_many()` raises `ItemsNotDeletedError` and a transaction `TransactionCanceledError`),
  as they do for any other item of the model, so handle it where you add a `version()` to a model with stored items: `refresh()` the instance and try again. Writes by key, and of an instance that you made and never loaded, are not concerned.

### Values refused that were stored or converted before

What the guides promised, and the code did not keep. Each raises an error now, before any request unless it says otherwise:

- `update()` of a path into a map, a list or a document (`User.limits["tries"].set(...)`, or untyped, `F("limits", "tries").set(...)`), and arithmetic on `if_not_exists()`, check the value as an `update()` of the whole field does
  (`ValidationError`). `None` for a member that does not take it stored a `NULL` that no read could decode. A path that names a document's field by its Python name, where `attribute_name=`
  stores it under another, is refused. So is, through an untyped path of a whole field, a `None`, an appended element or an added number that the field cannot read back
  (`F("score").set(None)`, `F("names").append([5])`).
- `update()` checks what it writes inside a field against pydantic's constraints and validators of the element, as a set of the whole field does ([#568](https://github.com/kalaspuff/dynamoxy/issues/568)):
  with `scores: list[Annotated[int, Field(ge=0)]]`, `attr(Player.scores)[0].set(-1)` and `append([-1])` stored an item that no read could decode. A value that a validator changes is stored changed.
- An upsert by key refuses a key value that holds a separator of a template that reads it, as `create()` and `save()` do ([ADR 0037](docs/adr/0037-key-template-values-hold-no-separator.md)).
- **Reads of a `JsonValue` field** raise `ItemDecodeError` for a set or binary data that another writer stored. A `PydanticModel` turned them into a list and text, and the next `save()`
  stored that. Declare the field `Any` to read them.
- A model with `entity=FieldValue(...)` leaves the items of models that a `_type` names to them: `get()` returns `None` for one, and an `update()` by key raises `ItemDecodeError`. Scans, counts, `rewrite()` and
  `delete_many()` of a model without an entity leave out the guard items of the other models' unique values, which they returned as items.
- An unsealed cursor whose key values are of another type raises `InvalidCursorError`, and an empty key value in a read `ValidationError`.
- **`streams.changes()` of records without images** (a `KEYS_ONLY` stream, a `REMOVE` in a `NEW_IMAGE` stream) gives a record to the model whose key templates could have rendered its key, and skips it when that model was not given:
  with `ORDER#{order}` and `ORDER#{order}#LINE#{n}` in one table, a handler of orders got the removals of lines as removals of orders ([#563](https://github.com/kalaspuff/dynamoxy/issues/563)).
- `field(min_length=1.5)` raises `TypeError` when its model is first used, and `inject_fault(unprocessed=True)` for an operation that is no batch raises `ValueError` when it is called.

### Ambiguous key templates

**Breaking:** a template that can give two items the same table key, index key or `unique` value raises `TypeError` when its model is
first used ([ADR 0067](docs/adr/0067-a-key-says-its-values.md)). `"T{tenant_id}U{user_id}"` renders `T1U2U3` for tenant `1` with user `2U3` and for tenant `1U2`
with user `3`: a user who can choose an id could read and replace the item of another tenant. Templates with a separator (such as `#`) between any two
values are not concerned, but for those that name two fields in `allow_separators`, nor are UUIDs, dates, ISO times and other values that cannot run
into each other ([the guide](docs/guides/single-table-design.md#separators-in-values) lists them).

**1. Find them before the deploy.** With the new version installed, this needs no table and no credentials. Import every module that declares models first:

```python
import dynamoxy


def check(base: type) -> None:
    for model in base.__subclasses__():
        try:
            dynamoxy.schema_of(model)
        except TypeError as error:
            print(error)
        check(model)


check(dynamoxy.Model)
try:
    check(dynamoxy.PydanticModel)
except ImportError:
    pass  # without pydantic there are no such models
```

A process starts with such a model all the same, and fails when it first uses it: keep the check as a test (`dynamoxy.schema_of(...)` of each of your models).

**2. Keep the keys you have.** Stored items stay as they are, and are read as before, once the template names the choice. Nothing has to be moved:

```python
pk: Attr[str] = partition_key(template=dynamoxy.KeyTemplate("T{tenant_id}U{user_id}", allow_ambiguous=True))
```

0.10.0 does not know `allow_ambiguous` and raises `TypeError` when the model is defined: deploy the change together with the new version, and take both back in a rollback.
What is left to you depends on the key:

- **The table's key or a `unique` value**: make sure that no two items get one.
- **The key of an index**: items may share it, and no item is lost. But a query for one pair of values returns those of the other pair too, so filter on the
  fields: `entries.query(Entry.region.eq(region), Entry.branch.eq(branch), index=Entry.by_branch).filter((Entry.region == region) & (Entry.branch == branch))`.
  Other programs that read the index have to do the same, and had to before.

Often a constraint is enough, and
the option is not needed: `tenant_id: Attr[str] = field(pattern="[0-9]+")` keeps the `U` out of the tenant (pydantic's lengths and bounds count too, but not its `pattern`). Use it only if all stored values fit it, as writes of others are refused.

**3. Or add a separator, where people choose the values.** `"T#{tenant_id}#U#{user_id}"` renders **other keys**: reads by key and queries no longer find the items stored
under the old ones, which only scans return. Stop the writers while you move the items, and deploy the new template with the move:

- Of the table's key: an item cannot change its key, so write each under its new key and delete the old one. Items that ran into each other are one item: the last one written.

  ```python
  async for old in members.scan():
      key = Member.key(Member.tenant_id.eq(old.tenant_id), Member.user_id.eq(old.user_id))
      if old.primary_key() != key:
          new = Member(tenant_id=old.tenant_id, user_id=old.user_id, role=old.role)  # every field
          async with client.transaction() as tx:
              tx.delete(old)
              tx.create(new)
  ```

  Of a model with `unique` fields, delete the old item in a call of its own first, as it holds the values (keep a copy until the new one is written).
- Of an index or a `unique` value only: `await members.rewrite(lambda member: member)` renders both again and moves the guards. Queries of the index miss the items
  that it has not reached yet, and the old and the new form of a unique value do not keep each other out meanwhile.

### Known bugs in 0.11.0

We know of these and ship with them. 0.10.0 has each of them too, unless it says otherwise. Most need **one instance that two tasks use at the same time**. An application that gives each task instances of its own can lose a value only
by [#562](https://github.com/kalaspuff/dynamoxy/issues/562) and [#570](https://github.com/kalaspuff/dynamoxy/issues/570), and only with hooks of the kind that is named there.

**An acknowledged change can be lost without an error:**

- **New in 0.11.0: a value assigned while an async `before_save` hook waits** ([#576](https://github.com/kalaspuff/dynamoxy/issues/576)). A task calls `save()` of an instance whose async hook awaits something, another task assigns to the
  same instance meanwhile, and the `save()` fails (or follows a write that was cut). The value is taken back with the hook's own changes, and the next `save()` stores the old one. Assign before the call or once it is answered.
- **An attribute beside the fields that an `after_load` hook makes and a `before_save` hook writes back into a field** ([#562](https://github.com/kalaspuff/dynamoxy/issues/562)). **This needs no second task.** `refresh()` and an answered `update()` leave the attribute as it was,
  so the next `save()` stores the older value over the newer one. Make it in a property from the field, or assign it again before the `save()`.
- **A cut `update()`, then two `put()` calls of the instance at once** ([#577](https://github.com/kalaspuff/dynamoxy/issues/577)), or two `save()` calls without a `version()`: they can undo the update, which had been applied, though both are answered. Await one before the other, or `refresh()` after the cut call.
- **Two `save()` calls of one instance at once whose `before_save` hooks change it** ([#569](https://github.com/kalaspuff/dynamoxy/issues/569)): when an async hook follows one that encrypts a field, **the open value can be stored**, and a cut `patch()` can be undone. If you encrypt in hooks, give each task a copy of its own,
  and put async hooks before the one that encrypts.
- **A field set back to its stored value while a `delete()` of the instance waits** ([#580](https://github.com/kalaspuff/dynamoxy/issues/580)), if an `update()` of it is answered meanwhile and another writer then creates the item again: the next `update()` gives the instance the other writer's value. A `version()` ends it with a refused delete.
- **An assigned number after three cut calls in a row** (a `patch()`, an `update()` in a transaction, a `save()`) of an instance that was never loaded, in a model with hooks that change a field ([#570](https://github.com/kalaspuff/dynamoxy/issues/570)): an `add()` to it is made rather than refused, and the assigned number can be dropped.
  The stored number is right. 0.10.0 always drops it. `refresh()` after a cut call.

**A write is refused although nothing is wrong:**

- New in 0.11.0: an `update()` is answered while a `put()` of the same instance is under way whose hook changes a field that another writer changed as well ([#561](https://github.com/kalaspuff/dynamoxy/issues/561)). The next `save()` raises `ConditionalCheckFailedError` (`VersionConflictError` with a `version()`). Nothing is lost, and `refresh()` ends it.

**An item is stored that no read decodes, or the in-memory backend differs** ([#579](https://github.com/kalaspuff/dynamoxy/issues/579)):

- **In a `PydanticModel`, an update that changes a part of a value can take it out of the field's own bounds**: `add()` or `increment()` past a number's `ge` or `le` (a stock with `ge=0` that goes below zero), `append()`, `add()` or a new map key past a
  `max_length`, `delete()` or `remove()` of an element below a `min_length`. In any model, `add()` of an `IntEnum` field to a number that is no member. The call raises `ItemDecodeError` after it was applied, **and so does every read of the item** until an update by key
  sets the value right. Give such an update a condition that says the rule (`condition=attr(Stock.available) >= 3` for `add(-3)`). Other models read a number, list, set or map that is out of bounds, and refuse the next `save()` until it is set right.
- pydantic 2.11.0 does not check the members of a strict `Mapping`. Later and earlier versions that we tried do.
- The in-memory backend reads and deletes with keys longer than DynamoDB takes, and counts the bytes of a `token=`: keep tokens to 36 ASCII characters.
- The in-memory backend takes some PartiQL that DynamoDB refuses ([#584](https://github.com/kalaspuff/dynamoxy/issues/584)): a `?` within a list or map in `list_append()`, `if_not_exists()` or a condition (pass the whole list as a parameter), more than 50 keys of one statement
  named by partition and sort key together, an empty bound or prefix of a sort key, and a map with one key twice outside `INSERT`.

### Using 0.11.0 in production

- **Give a model whose items have several writers a `version()`.** Without one, a `save()` replaces what others stored since the instance was read, as before. For counters use `update()` with `add()`.
- **Make one `token=` for each request**, before its first attempt, where a repeat must not count twice.
- **Bound handlers with `dynamoxy.deadline()`** or the client's `total_timeout`, which settle a write that they cut, rather than `asyncio.timeout()`, which leaves open whether it was applied.
- **One instance for each task**, and nothing on an instance that must not be stored.
- **How far our evidence goes**: the tests run against an emulator and the in-memory backend, with random orders of calls, cuts and other writers. The code of this release (commit f5cab5b) also ran on DynamoDB for 25 minutes, with a
  [workload that checks its results](docs/parity/README.md#a-workload-that-checks-its-results) while connections broke, answers were lost and tables were throttled: 48,262 requests, and 11,552 writes, 385 of which ended without telling the caller whether they were made. The checks
  found nothing wrong. That is not long, and the first version is from October 2026, so nobody has run dynamoxy in production for long. Start with data that you can restore: turn on point-in-time recovery, and alert on `WriteOutcomeUnknownError` and `ItemDecodeError`.

### Added

- `restore_backup()` and `restore_to()` take a `timeout=`, and `KeyTemplate` takes `allow_ambiguous=`.

### Fixed

- **A `unique` value that several items hold can be resolved when the guard item's owner is gone** ([#555](https://github.com/kalaspuff/dynamoxy/issues/555)): deleted by another tool or
  Time to Live, or changed by another tool. Every write that would change one of these items raised `UniqueConstraintError`, and no repair helped.
  `repair_unique(skip_duplicates=True)` deletes such a guard now, and `verify_unique()` lists it as `orphaned`, so an alert on `.orphaned` may see more than before.
  [The guide's steps](docs/guides/constraints-and-concurrency.md#unique-values) start with that call. A guard whose `_owner` is no key of the table is repaired too:
  one with a value of another type failed the whole repair, and one with more than the key was always `skipped`.
- **An upsert no longer gives an older item a derived attribute that does not match its values** ([#560](https://github.com/kalaspuff/dynamoxy/issues/560),
  [ADR 0068](docs/adr/0068-an-upsert-goes-by-the-items-values.md)). `update(key, Page.views.add(1), upsert=True)` of an item stored before the model had `title_key: Attr[str] = field(template="TITLE#{title}")` stored the
  key of the default title beside the item's own, so the index found it under the wrong one. Items that have such an attribute already keep it until their next `save()`: `rewrite()` repairs them all.
  You may notice one refused write and one read, once, for each item that lacks an attribute, and one read more for such an upsert with `token=` or in a transaction. An upsert by key now also stores
  a new item's derived attributes that are made of the key's fields and defaults (`"{tenant}#{status}"`), which it left out.
- **An `update()` by key no longer reads the item for a template that needs only the key's fields and those that it sets** ([#546](https://github.com/kalaspuff/dynamoxy/issues/546)): one request instead of two for
  `orders.update({"tenant": "t", "order_id": "1"}, Order.status.set("paid"))` with `template="{tenant}#{status}"`.
- Answered writes that a later call could lose or take back when tasks share an instance and calls are cut
  ([#507](https://github.com/kalaspuff/dynamoxy/issues/507)): a `save()` of a model with a `version()` that was answered and had stored nothing, an
  attempt with a token that was forgotten once another attempt was answered, and a cut `update()` that a `put()` took back. Without a `version()`, a
  `save()` answered after another task's `update()` no longer takes the update out of the instance, so that the next `save()` keeps it. What an instance
  holds after a write is one rule now, in place of one for each case.
- With a `version()`, an `update()` or `patch()` that was answered after a later `put()` of the same instance took the instance back to its older item, and the next `put()` stored that over the
  answered one. So did the older of two `put()` calls, a cut `save()` or `put()` that was made again while another task's `update()` was answered, and an `update()` made on the item of a `put()` whose answer
  was lost. The instance keeps the newer item now, and one that was deleted meanwhile stays deleted. Where nothing tells which is newer, `save()` and `put()` are refused until a `refresh()`.
- With a `version()`, an update with a repeated `token=` could leave its instance with values and a version that no stored item ever had together, when the
  item had been deleted and created again since the first attempt. The item is read back now.
- An `update()` made again after it was cut counts once also when another task calls `refresh()` of the instance while it is made again and, with a `version()`, when another task's `update(token=)` is answered then.
  [What an instance cannot see](docs/guides/errors-and-retries.md#what-an-instance-cannot-see) lists the cases that are left.
- A value that is set back to the stored one after a `save()`, `batch_put()` or the flush of a batch writer was cut is stored by the next `save()` also after an `update()`, and when an earlier `put()` that was cut had stored the item: the item may hold another one.
- A `before_save` hook may `update()` another field of the instance during a `patch()` or `rewrite()`.
- **An event hook is no longer called for its own calls.** An async `operation.failed` hook that writes to DynamoDB, as an audit does, was called
  again when that write failed, and so on without end: one failed call became thousands a second, and `close()` never returned.
- A sync event hook that raises `asyncio.CancelledError` no longer fails the call it is told of, which may have been applied.
- A cancelled call shows in OpenTelemetry's metrics and in `dynamoxy.collect()`, and its span has the `error.type` `CancelledError`: it was left out
  of the first two, and its span read as a success.
- **Restores and changes of a table are waited for up to an hour**: `restore_backup()` and `restore_to()`, which take a `timeout=` now, `add_index()`,
  `delete_index()`, `update_settings()`, `ensure_tables()`, and `delete_table()` while a change is in progress. They gave up after 300 seconds with a
  retryable error, while DynamoDB went on: it took up to 506 seconds to add an index to a table of one item. A restore made again was refused then, as the table exists.
- **An `update()` that copies a text with a separator from another field can no longer give two items one index key or `unique` value**
  ([#537](https://github.com/kalaspuff/dynamoxy/issues/537)). With `slug: Attr[str] = field(template="{a}#{b}", unique=True)`, `Row.a.set("x#y")` was refused, but
  `Row.a.set(Row.note)` stored `x#y` when the note held it, and the slug `x#y#z` is also that of `a="x"`, `b="y#z"`. The same went for a list or map that a template reads and
  that `append()` or a `set()` of a member changed, and for what an upsert stores of a pydantic instance. Such an update raises `ValidationError` before it writes. A value
  that is stored with a separator already, and that the update leaves as it is, refuses nothing.
- An `update()` that copies a field into one that a key template reads (`Row.a.set(Row.note)`) renders the key from the copied field as it is stored now. When another writer had
  changed that field since the item was read or the instance was loaded, the key was made of its old value: the item had the wrong index key, and its unique value was not kept.
  In a transaction, it is canceled then, as for any other field that the key is made of.
- A `save()` or `put()` that finds an earlier write of its instance stored, which was cut, runs the `before_save` hooks on what it stores. They only ran on the instance, before that write was
  found: a field that a hook makes from another was stored as made from the older value (`name="Bob"` with `search="ada"`), and a value that a hook had only tidied or encrypted
  replaced the one that a cut `patch()` had stored. The hooks may so run twice in one call, as they do for a `patch()` that starts over; the second time they get an instance of
  the item with the changes, not the caller's own. An attribute that no field declares goes along; if an `after_load` hook makes another value of it from the item that a cut
  `update()` or `patch()` left, the call is refused before anything is sent.
- A `save()`, `put()`, `create()` or transaction that is refused or fails before anything is stored puts back what its `before_save` hooks changed in the instance. They ran on
  their own results in the next call: a counter counted twice, and a value made from an older one replaced what a cut `patch()` had stored.
- `dynamoxy.changes()` raises `ValueError` when a `before_save` hook changes the key, as `save()` and `patch()` do. It left that change out, and gave the others.
- Waiting for a table goes on after an outage of some seconds, rather than end with the first `DescribeTable` that fails after its retries.
- `streams.changes()` raises `StreamRecordError`, not a bare `TypeError`, for a record whose `eventName` is a list or a mapping. The streams guide says
  how to go on after a record that never decodes, which holds up its shard for a day by default.
- A pydantic field whose alias is the name of another field (`author: str = Field(alias="name")` beside `name`), or a path into one, could be read with
  the stored value of the other, and the next `save()` stored it: in models with `populate_by_name` or `validate_by_name`, in `project(..., as_model=True)`, and where both
  fields are read from one key. Each field reads its own value now. Only a model with an `__init__()` of its own cannot be read so, as pydantic calls it with the aliases in
  force: it raises `TypeError` when it is first used, if a field would be read with another's value.
- `client.collection(...).query(..., index=...)` and `.scan(index=...)` with an index that none of the models declares raise `ValueError` with the indexes there are. The scan was sent to DynamoDB, and the
  query failed with an error about the partition key.
- **`hydrate()` on a `KEYS_ONLY` or `INCLUDE` index, and queries of such a local index, returned items of a `SortKeyPrefix` model as instances of a model with an
  entity name** (or a `FieldValue`) in the same table, if the index did not hold the type attribute. A `save()` of one wrote over the other model's item and made it the
  querying model's. They are left out now, as `get()` leaves them out. So do `project()`, `count()` and `exists()`, except in a query of an index whose sort key is the table's.
- `streams.changes(event, user)` with an instance instead of a model class says so. It raised `TypeError` about an unhashable dict key.
- **The in-memory backend refuses PartiQL that DynamoDB refuses**, where a test passed and the statement failed in production: a reserved word in a path
  without quotes (`m.date`, `m.count`, `m.value`; write `m."date"`), a comma with nothing after it (`[1,]`, `IN ('a',)`), `REMOVE a, b`, which needs a `REMOVE` for each
  path, more than 100 values in an `IN`, `= MISSING`, a word of the statement as an operand (`WHERE pk = ORDER`), and an item's keys in double quotes or empty.
- The in-memory backend takes `if_not_exists()` and `list_append()` as operands of each other and of `+` and `-` in PartiQL, as DynamoDB does: it refused `SET n = if_not_exists(n, 0) + 1`.
- A PartiQL statement may end in a semicolon. The in-memory backend refused it, and on DynamoDB an `UPDATE` with one was not sent again after a lost
  answer: it raised `WriteOutcomeUnknownError`, although it could be repeated.
- `ExecuteTransaction` with an empty `client_request_token` is refused by the in-memory backend, as `TransactWriteItems` is. It took it for a token like any other.
- A provisioned table that is restored as on-demand (`restore_backup()` with `billing=`) has no capacity in the in-memory backend. It kept the backup's.
- `restore_backup(billing=Billing.provisioned(...))` of an on-demand table with a global index gives each global index the table's capacity, as `update_settings()` does
  ([#550](https://github.com/kalaspuff/dynamoxy/issues/550)). DynamoDB refused it. With provisioned billing it makes one more request before the restore, which needs the permission
  `dynamodb:DescribeBackup`. The native `restore_table_from_backup` and `restore_table_to_point_in_time` take `global_secondary_indexes=`, and `describe_backup` returns the backup's.
- **The in-memory backend answers what we asked DynamoDB on 2026-12-25 as DynamoDB did** ([docs/parity](docs/parity/README.md#what-dynamodb-answered-run-6)).
  A test may fail now where the statement or request fails in production:
  - PartiQL: a reserved word as the name of an attribute without quotes (`SELECT size`, `SET count = 1`; write `"size"`), a `?` within the list or map of a
    `SET` (`SET l = [?]`; pass the whole list as a parameter), `INSERT INTO t VALUE ?`, an attribute named twice in an `INSERT`, an empty `IN`, more than 50 partition key values, an
    empty string as a key, and a `NextToken` given to another statement. A `DELETE` with a wrong operand and a wrong `RETURNING` names the operand.
  - Several partition key values without `ORDER BY` are read by value, not in the order of a scan.
  - Capacity: a `SELECT` costs a read for each key or partition it names, and one for each of an on-demand table's four partitions when it names none (2 units rather than 0.5). A
    transaction's condition check costs 2 write units per KB, and an index entry that gets smaller costs its old size.
  - Tags with a key that is empty, too long, reserved (`aws:`) or of other characters, a value that is too long, and a call without tags.
  - A restore of an on-demand table as a provisioned one without a capacity for the table or for one of its global indexes.
  - A transaction refused because an update gives an index key the wrong type leaves its token unused, and the name behind a `#placeholder` counts toward the 4 MB of a transaction.
- `execute_transaction()` with a token that another transaction used raises `IdempotentParameterMismatchError` in the in-memory backend also when the two differ in the
  bytes of a binary value alone. It took the second for a repeat of the first, and wrote nothing.
- `dynamoxy.to_wire()` takes an item given as a mapping that is no `dict` (`MappingProxyType`, `UserDict`) that nests as deep as a `dict` may: it refused the 32nd level.
- Three refusals say what to change. An empty key in a `dict` or `JsonValue` field is refused with the field's name before the request; it was sent, and
  DynamoDB answered `Empty attribute name`. A `where()` on a field inside a templated sort key (`"ENTRY#{at}#{id}"`) shows the range of the key to write; it
  advised a filter, which reads everything. An ambiguous template of an index key says to filter the index's queries, as items may share such a key.

### Performance

- Reading a collection (several models of one table) decides once for each item which model it is, not twice: about 10% less time for a page of 100 items with entity names, about 40% less when sort key prefixes tell the models apart (measured on the in-memory backend, as are the entries below).
- `hydrate()` and other calls that compare many keys with a number in them take less time: about 10% less for `hydrate()` and for `batch_get()` of 100 items.
- Some calls take a little longer than in 0.10.0: decoding an item of a `PydanticModel` about 0.45 µs (2.4 µs rather than 2.0), `create()` and `update()` 2 to 4 µs, and a cold start (import to first read) 5 ms (58 ms rather than 53). `GetItem`, `PutItem` and `Query`
  against an emulator cost the same within 3%.

## [0.10.0] - 2026-12-24

This release is about services that run for a long time and write a lot at once. AWS credentials are renewed ahead of time
and never change who a client is, batch writers write what they were given, and a `save()` after a call that was cut, or beside another
task's call, loses far fewer changes. New are `delete_many()` for models with `unique` fields and models over tables whose items hold values in their keys only.
It has breaking changes: read [Upgrading](CHANGELOG.md#upgrading-to-0100) first.

### Upgrading to 0.10.0

These notes start from 0.9.1. From 0.8, follow [those of 0.9.0](CHANGELOG.md#upgrading-to-090) first, all but its step 5, which is step 1 here.
No migration is needed, but for the keys that the next list names last: items, guard items, versions, cursors and pickled instances of 0.9.1 and 0.10.0 are the same and
were read by each other, and both can work on one table while you deploy, or roll back. Later versions read these pickled instances, and pickle
their own in a form that neither of the two reads.

#### What changes in 0.10.0 without an error

- **A batch writer writes the item as it was at `put()`** (`client.batch_writer()`), not as the instance is when the queue is sent. What you
  assign to the instance after `put()` is not written (step 2).
- **A client no longer takes up credentials that your process puts into `os.environ` later** (step 3).
- **A collection's query may read another partition**, the right one: in `client.collection(Team, Person)` whose partition
  templates differ, `query(Person.id.eq("1"))` read `TEAM#1` when `Team` has an `id` too, and now reads `PERSON#1`. Remove
  what you built around it, such as an order of the models that happened to work.
- **`batch_get()` returns one instance in each place of a key that is given more than once.** They were separate ones: a change made
  through one now shows in the others.
- **`created_at()` and `updated_at()` are stored by the codec that their annotation names**, as in
  `Attr[Annotated[datetime, dynamoxy.UseCodec(DateTimeCodec("iso_z"))]]`. 0.9.1 ignored it and stored the model's `datetime_format` (in a
  `PydanticModel`, only where it stands inside `| None` or a `type` alias). Search for `UseCodec` on such fields and **remove it to go on as
  before**: nothing stored has to change then.
  - **Always remove it where a template of the table's key reads the field** (`sort_key(template="N#{created_at}")`). Stored items cannot change
    their key, so `get()` by the time would find none of them, and `rewrite()` does not help. Remove it, too, where the field is the key of an
    index and a number would become text, or the reverse: DynamoDB refuses such writes.
  - Elsewhere you can take up the codec, once no 0.9.1 process is left, as these read ISO text of the new writes but no numbers. A `DateTimeCodec` reads
    the stored form, and a codec of your own must do so itself, but filters, conditions and index queries match the new form only: rewrite
    the items with `await notes.rewrite(lambda note: note, keep_updated_at=True)`.

- **Two kinds of values give another key**, so `get()` does not find an item that 0.9.1 stored under the old one. Only a key made of such a field,
  itself or by a template, is concerned, the table's or an index's:
  - A `timedelta`, in a process that lowered `decimal.getcontext().prec`. At 6 digits, 400 days and 5 seconds were stored as `34560000`, or as
    `EVERY#3.45600E+7` by `template="EVERY#{every}"`. They are `34560005` and `EVERY#34560005` now, as in any other process always.
  - A `Decimal` of a subclass that writes another number than it is, such as a rounded one: by its `__str__` where the field itself is the
    key, by its `__format__` in a template.

  A process that has neither needs nothing here. Otherwise, once no 0.9.1 process is left: where the table's key changes, write the item
  under its new key and delete the one under the old, which has to go first in a model with `unique` fields, as it holds their values (keep a copy of it until
  the new one is written). Where only the key of an index does, save the item with the exact value, which moves
  it in the index: it is the same item, so **delete nothing**. Take the exact values from your own data: the stored field was rounded as the key was, but for a subclass with a `__format__` alone.

#### Before the deploy of 0.10.0

**1. Give the key of every read as values of fields.** Plain values and keyword arguments, which 0.9 warned about, raise `TypeError`:

| 0.9, with a `DeprecationWarning` | 0.10.0 |
| --- | --- |
| `User.get(client, "u1")`, also `get_or_raise()`, `exists()` | `User.get(client, User.user_id.eq("u1"))` |
| `Order.query(client, customer_id="c1")`, also `count()` and collections | `Order.query(client, Order.customer_id.eq("c1"))` |
| `users.batch_get(["u1", "u2"])` | `users.batch_get([User.user_id.eq(i) for i in ("u1", "u2")])` |
| `User.key("u1")`, `dynamoxy.Get(User, "u1")` | `User.key(User.user_id.eq("u1"))`, `dynamoxy.Get(User, User.user_id.eq("u1"))` |
| pydantic: `accounts.get("a1")` | `accounts.get(dynamoxy.attr(Account.account_id).eq("a1"))` |

To find them all while you are on 0.9.1, run a type checker, which refuses them, and your tests with `-W error::DeprecationWarning`. The new form
works in 0.9.1, so this change can be deployed first. Keys given as a `dict`, and keys of writes, stay as they are.

**2. Look at every `batch.put(instance)` of a `client.batch_writer()`.**

- Assign first, then `put()`. This wrote `"done"` when the queue was sent at the end of the block, and now writes `"new"`:

  ```python
  async with client.batch_writer() as batch:
      await batch.put(job)  # job.status is "new"
      job.status = "done"  # stays an unsaved change: put the job again, or assign before put()
  ```

- `before_save` hooks run in `put()`, and `before_delete` hooks in `delete()`. What they raise comes from there, and the item is not queued; it
  came from the flush. Handlers around the `async with` block still see it.
- An `after_save` hook gets the instance you put, with what you assigned to it after `put()`, although that was not written. Only when its key is another
  one by then (it was put for another item) does the hook get another object, which holds the item as written.

**3. Check who renews your AWS keys.** An application that writes new keys to `os.environ` (`AWS_ACCESS_KEY_ID`, a session token)
while it runs creates a new client then: a connected client keeps the environment that it connected in, where 0.9.1 took new keys up within 15 minutes. Keys that a
tool renews in `~/.aws/credentials`, and roles, container and instance credentials, need no change
([guide](docs/guides/deployment.md#credentials-in-production)).

**4. Check key templates that read lists, maps or sets**, in fields annotated `Attr[Any]`, `JsonValue`, `list[...]`, `tuple[...]`, `dict[...]`,
`set[...]` or `frozenset[...]`. Few applications have one. Their text must not hold the template's separators (`#` in `"ENTRY#{value}"`), as text values must not since 0.9.0: `save()`,
`put()`, `create()` and reads by such a value raise `ValidationError`. `refused_values()` in [0.9.0's notes](CHANGELOG.md#before-the-deploy),
run with 0.10.0, lists the stored ones, which can still be read by queries, updated and deleted. To go on storing them, name the field, which 0.9.1 knows too:
`KeyTemplate("ENTRY#{value}", allow_separators=["value"])`.

**5. Change what you catch.**

- A call whose time ran out while it waited for credentials raises `CredentialsError`, not `TransportError`. Its `.retryable` is now true
  when the source was slow or down: retry on `.retryable` rather than on the class.
- A call whose credentials DynamoDB refuses (expired, revoked, rotated) has them loaded again. When their source fails then, it raises
  `CredentialsError`, where it raised `AccessDeniedError`: catch both. `AccessDeniedError` stays for new credentials that are refused too.
- Refused values raise `ValidationError` where another exception escaped: a `RecursionError` for JSON nested too deep, a `TypeError` for a dict
  with a member that the nested document does not have, `decimal.InvalidOperation` for `Decimal("sNaN")`, `UnicodeEncodeError` for a lone surrogate
  given with a cursor. Stored JSON too deep to read is an `ItemDecodeError`.
- Two tasks that write one instance at the same time get `VersionConflictError`, or `ConditionalCheckFailedError` without a `version()`, in cases
  where the later write silently undid the other one, or was answered without what you had assigned. `refresh()` the instance, as for any conflict.
- Texts of `TransportError` and `CredentialsError` changed. Look at the class and `.retryable`, not at the text.

**6. Use each model once.** Markers and options of a field that had no effect raise `TypeError` when the model is first used, or as its class is
defined, and the message says what to write. Your tests find them, or `dynamoxy.schema.schema_of(Model)` for each model. What they asked for was
never done: check the stored items before you turn it on, as `unique` needs guard items
([guide](docs/guides/constraints-and-concurrency.md#unique-values)). To go on as before, remove what is refused:

- markers of pydantic models in a `dynamoxy.Model` (`Attr[Annotated[str, dynamoxy.Unique()]]`), and `field()`, `created_at()` and the like in a `PydanticModel`;
- in a `PydanticModel`, markers inside `| None`, a list or a `type` alias: `Annotated[str, Unique()] | None` is `Annotated[str | None, Unique()]`;
- a marker's class for the marker (`Unique` for `Unique()`), and two that contradict each other (`CreatedAt()` and `UpdatedAt()`, two codecs,
  `codec=` and `UseCodec`);
- `unique`, `immutable`, `created_at()`, `updated_at()`, `version()`, `ttl()` and keys in a `Document` or a pydantic model that is nested in an item;
- `min_length`, `max_length` and `pattern` of a number or time, and constraints, `validators` and `immutable` of a field with a `template`;
- a codec of a `ttl()` field that does not store epoch seconds, or does not say so with `dynamo_type = "N"`, `created_at()` of a type that is not `datetime`, and `default` with `default_factory`;
- an `Enum` with two members that are stored alike (`0.1` and `Decimal("0.1")`): give them values that differ. A member whose value is `None` is
  refused in a field `Kind | None` as it is written.

**7. Declare each table once, if your application creates its tables** (`client.create_tables()`, `ensure_tables()`, `table.create()`). They raise
`TypeError` where models of one table contradict each other, which can stop a service that calls `ensure_tables()` as it starts. The message names the
index or the attribute:

- two models give one index different `throughput=`, also with on-demand billing, where it has no effect: give the same in both, or leave it out of one;
- two keys use one attribute with different types (`Attr[str]` in one model, `Attr[int]` in another): the table can hold only one of them, so
  change the model whose items it refuses.

A time given to `table.restore_to(at=...)` or `testing.purge_expired(at=...)` needs a time zone: `datetime.now(UTC)`, not `datetime.now()`.

#### During the deploy of 0.10.0

Processes of both versions may read and write the same items, and a rollback needs no steps, with two exceptions:

- A field that you change to `from_key=True` is no longer stored, and 0.9.1 cannot read an item without it: make that change once no
  0.9.1 process is left.
- Items under one of the two kinds of keys that are another now (`timedelta` under a lowered precision, some subclasses of `Decimal`; see above). Processes of one version do not find those of the other, so
  that `create()` can make a second item beside the first. Stop the writes of such models from the start of the deploy until their items have
  moved. To roll back after that, stop the writes
  again, move the items back under their old keys, and start them again when only 0.9.1 processes are left.

#### After the deploy of 0.10.0

Alert on the event `credentials.renewal_failed` when its `expires_in_s` falls below 300: calls start to fail when it reaches zero
([guide](docs/guides/deployment.md#credentials-in-production)).

**Look for damaged items if you ever added a field with a default to a model whose template uses it**, or removed such a field from items with `remove()`. An `update()` by 0.9.1 of an
item without that field deleted the attribute made by the template (`label` in this example), and its guard item when it is `unique`. Do this once no process of an older version is left, as those go on doing so:

1. Find them with a scan: `await users.scan().filter(User.label.not_exists()).all()`. A template with a field that is `None` leaves the attribute out rightly.
   `verify_unique()` does not report damaged items, as no value is left to compare.
2. Write the attribute and its guard again with `await users.rewrite(lambda user: user)`, or a `save()` of each item. An item whose `unique` value another one has taken since
   raises `UniqueConstraintError`: `on_error=` of `rewrite()` collects those, and you decide which item keeps the value.

### Added

- **Many items of a model with `unique` fields can be deleted in one call.** `users.delete_many(instances, keys or a query)`
  deletes them with their guard items, in transactions of up to 100 operations, each item on the conditions of `delete()`: 1,000 items with one
  unique value take 20 requests rather than 1,000, for the same write units. An item that another writer changed does not keep the others:
  the call deletes the rest and raises `ItemsNotDeletedError`, whose `.failed` has each item left and why. Making the
  same call again is safe, also after a lost answer or a cancellation. `batch_delete()` still refuses such models, and its error
  names the new method ([guide](docs/guides/constraints-and-concurrency.md#unique-values),
  [recipe for an item collection](docs/guides/single-table-design.md#deleting-an-item-collection), #282).
- **A model can adopt a table whose items hold values in their keys only.** `field(from_key=True)` (`dynamoxy.FromKey()`
  in pydantic models) reads a field of a key template from the stored key (`EVT#<time>#<id>`), and writes do not
  store it, so the layout stays as it is. `field(from_key="if_missing")` stores it, to move a table to stored fields. Templates
  whose keys could be read in two ways are refused when the class is defined, a key in another form than the model writes
  is an `ItemDecodeError` naming the key's attribute, and conditions, filters and projections of such a field raise
  `ValidationError` instead of matching nothing ([guide](docs/guides/single-table-design.md#values-that-only-the-keys-hold), #281).
- **An event says that the AWS credentials cannot be renewed, before calls fail.** `credentials.renewal_failed` (a warning, with
  the source, what happened and the seconds until the expiry) comes with the first failure and then at most once a minute, and
  `credentials.recovered` when the source is back ([guide](docs/guides/deployment.md#credentials-in-production), #478).

### Changed

- **Breaking:** reads by key take values of fields only (`users.get(User.user_id.eq("u1"))`). Plain values and keyword arguments
  (`users.get("u1")`, `orders.query(customer_id="c1")`), deprecated in 0.9, raise a `TypeError` that names the key's fields
  ([ADR 0047](docs/adr/0047-typed-key-values.md)).
- **Breaking:** a batch writer writes the item as it was at `put()`, which runs the `before_save` hooks and encodes the item once. That takes
  a fifth less CPU per item, and one instance can be put for several items. A queued put is left out when the
  same instance was saved, updated or deleted since ([guide](docs/guides/writing-data.md#batches),
  [ADR 0064](docs/adr/0064-a-batch-writer-writes-what-was-put.md), #485).
- **Breaking:** a list, map or set in a field that a key template reads must not hold the template's separators in its
  text, as a text value must not: such a value could render another item's key ([ADR 0037](docs/adr/0037-key-template-values-hold-no-separator.md)).
- **Breaking:** a client keeps the identity that it connected with. A renewal takes new keys and tokens from the files and services that it
  started with, and never the credentials of another profile, role or account, so two clients of a process cannot
  become each other when `os.environ` or a profile changes ([ADR 0063](docs/adr/0063-credentials-are-renewed-ahead-by-no-call.md)).
- **Breaking:** a marker or an option of a field that would have no effect raises `TypeError` instead of being ignored: a `Unique()` inside `| None`, say, left a
  field without its guard items ([what is refused](CHANGELOG.md#before-the-deploy-of-0100),
  [ADR 0065](docs/adr/0065-an-option-works-or-raises.md)).
- **Breaking:** `create_tables()`, `ensure_tables()` and `table.create()` raise `TypeError`, before they send anything, when two keys (of indexes that
  models of one table declare, say) use one attribute with different types, or when two models give one index different `throughput=`. The last one
  won: the table was created with its type, and refused the items of the other model ([what to change](CHANGELOG.md#before-the-deploy-of-0100)).
- **Breaking:** `table.restore_to(at=...)` raises `ValueError` for a datetime without a time zone. It was taken for the process's local time, so a restore
  could be hours off without an error. `testing.purge_expired(at=...)` refuses one too, as `testing.set_time()` does.
- **Breaking:** an `Enum` whose members DynamoDB stores alike (`0.1` and `Decimal("0.1")`, `(1, 2)` and `[1, 2]`) raises `TypeError` when the model is first
  used, since one member read back as the other. A field `Kind | None` refuses a member whose value is `None`, which read back as no member.
- Credentials without an expiry (keys in the environment or a profile file) are loaded once, and again when DynamoDB
  refuses them, instead of every 15 minutes.
- `create()` and `save()` take about 2 µs more CPU per call than in 0.9.1, for the checks of tasks that share an instance.

### Fixed

- **Calls go on while the source of the AWS credentials is slow or down.** They were renewed in the calls themselves, seconds
  before they expired, so a container endpoint, STS or metadata service that hung or failed stalled and failed every call, although
  the credentials were still valid. They are now renewed 15 minutes ahead (halfway for shorter lifetimes) without holding up
  any call, and a failure reaches calls only once they have expired ([guide](docs/guides/deployment.md#credentials-in-production)).
- Credentials that DynamoDB refuses (a revoked session, rotated keys) are loaded again and the request is sent once more. They
  were used until they expired.
- `CredentialsError` says which source failed and what to do, in a sentence, and is `.retryable` when the source was slow or down. It was a dump of the
  SDK's error, which could hold the output of a `credential_process` or the URL of the container endpoint.
- With a `profile=` or `AWS_PROFILE` that does not exist, on a host with a role, the role's credentials were loaded
  once and never renewed. Requests to the container and instance metadata endpoints no longer go to the proxy of `HTTP_PROXY`.
- **An `update()` of an item that lacks a field with a default no longer deletes the derived attributes made of that field.** When a field with a default is added to a model whose template
  uses it, the items stored before lack it, as do those from which `remove()` took it. An `update()`, `patch()` or update in a transaction of another field of the template then removed the
  derived attribute without an error: an index on it lost the item, and the value of a `unique` one was free for others. The template now gets what the item reads as, as in `save()`
  ([#526](https://github.com/kalaspuff/dynamoxy/issues/526)). Items that 0.9.1 damaged stay so until you [repair them](CHANGELOG.md#after-the-deploy-of-0100).
  - A fixed default is rendered, and is not stored in its own field.
  - A default that each read makes anew (`uuid4`, a function of yours) is stored with the attributes that are made of it, and with its guard item when it is `unique`. So is a missing `created_at()`.
  - When the item lacks a required field of the template, `ItemDecodeError` is raised and nothing is written.
  - An upsert of a loaded instance that fills in such a field renders the derived attributes of it.
- **A `save()` or `put()` after an `update()` that was cut stores what you had assigned before that update.** When the cut update turned out to be applied,
  the assignments made before it were dropped without an error: `user.name = "Ada"`, an `update()` of another field that timed out, and `save()` answered as if
  it had stored the name. The same held for a cut `patch()`, `update(token=)` or transaction. Where the update changed a part of what you had assigned (a
  member of the map, an `add()` to the number), `save()` now raises `ConditionalCheckFailedError` until a `refresh()`, as nothing tells what both make.
  0.9.1 and earlier have this: there, `refresh()` after an update that was cut, then assign.
- **Tasks that share an instance lose fewer writes.** These cases of 0.9.1, in which a write was lost or made twice without an error, are fixed or refused now:
  - Two `update()` calls at once: one that was cancelled after it was applied was applied again when it was made again, and when the answers came in the other order, the next
    `save()` stored the older item (#484).
  - A `save()` or `update()` followed by the late answer of another task's `refresh()` or `update()`: the instance held the older values, under the new version in a model with a `version()`, and
    its next `save()` stored them.
  - Writes answered while another task's call was cut: the next `save()`, an `update()` given again with its `token=`, or a transaction repeated with its `token=`
    could undo them, and an update cut while a transaction read its items back could be applied twice.
  - A field that one task assigned while another task's `update()` was made a second time (another writer had changed a unique value of the item) or settled an earlier cut
    call, and was cut itself: the next `save()` left it out, and answered.
  - A `save()`, `put()` or `create()`, alone or in a transaction, that waited for a `before_save` hook or for earlier steps while another task's
    `update()` or `refresh()` replaced the assigned values: it answered without having stored them.

  Where a write cannot be put right, it is refused now: with `VersionConflictError`, or with `ConditionalCheckFailedError` in a model without a `version()`. `refresh()` the instance, make the change again and save.

  Some cases are left: an answered `update()` still replaces what was assigned to the instance and not saved (#505), `batch_put()` and a batch writer's `put()`
  do not look for replaced values, a `before_save` hook that waits before it reads a field may store the replaced one, and a cut call whose request arrives late can be undone, nearly always only in
  a model without a `version()`. Without one, a `patch()` that writes the whole item (as in a model with a validator) and is made a second time, or a transaction with
  `tx.save()` or `tx.put()` repeated with its `token=` after DynamoDB forgot it, can also undo an update that another task made meanwhile (#507). So give each task an instance of its own, declare a `version()`, and `refresh()` the instance after a call that was cut.
- **An `update()` of a unique or derived value that is cancelled as it reads the item back no longer lets the instance undo what others wrote.** An instance of a model with a `version()`
  that held none, as one that was made rather than read, had the new version then and its other fields of before. Its `save()` and `put()` raise `VersionConflictError` now until a `refresh()`.
- **An instance that `client.batch_writer()` is given for several items is written for each of them.** It was written under its last key
  each time, and items were missing without an error when the writes were in different requests. Lists and maps in an item given to
  `put_item()` are written as they were then, too.
- `client.batch_writer()` takes a new instance whose key is made of its `created_at()`, as `put()` and `batch_put()` do. It was refused.
- A write that was planned again because another writer changed a unique value, and whose `after_*` hook then failed, stayed
  pending although its caller was told that it was made: a later `create()` or `delete()` of the instance succeeded where it should have been refused.
- **A collection's query reads the partition of the model whose field it is given.** With models whose partition templates differ but read fields of
  one name (`TEAM#{id}`, `PERSON#{id}`), `collection(Team, Person).query(Person.id.eq("1"))` read `TEAM#1`, without an error.
- **A key given to `batch_get()` more than once is decoded once**, and the list holds the same instance in each of its places. The item was
  decoded anew for each repetition, so a client whose list of ids reached `batch_get()` could repeat the id of one large item
  to block the event loop and use up the process's memory. 0.9.1 and earlier have this: there, remove repeated ids first.
- **Errors and logs leave out values that DynamoDB quotes in more of its messages**: a refused idempotency token, the elements of a
  set with duplicates, a text that is no number, and the request that a signature was calculated for, which holds the session
  token. A stored number that is no number, and the digits of a `Decimal("NaN123")`, are left out too.
- Values that raised something else than `ValidationError` raise it: a `JsonValue` or JSON value nested thousands of
  levels deep (`RecursionError`), `Decimal("sNaN")` in an update of an `Any` field (`decimal.InvalidOperation`), a dict for a nested document
  with a member that is no field (`TypeError`), and a cursor given with a key that holds a lone surrogate (`UnicodeEncodeError`). JSON text stored
  too deep for Python to read is an `ItemDecodeError`, so `on_decode_error()` can pass over the item; it was a `RecursionError`.
- **The application's `decimal` context no longer changes what is stored or read.** In a process that set `decimal.getcontext().prec = 6`, a `timedelta` was
  rounded to six digits as it was stored, without an error, and so was one read back, and a time stored as an epoch number with a fraction. So was an amount given to `decrement()`.
- A `Decimal` of a subclass that writes itself in its own way (rounded, with a currency) is stored as its number. Its text was stored, `Money("1.005")` as `1.00`, say. A key template that reads
  such a field renders the number too, not what its `__format__` gives ([keys that change](CHANGELOG.md#what-changes-in-0100-without-an-error)).
- **An `Enum` whose values are floats, tuples or maps can be read.** Members such as `RATE = 0.1` or `PAIR = (1, 2)` were stored, and every read of the item raised
  `ItemDecodeError`; items stored so can be read now.
- A `memoryview` that was released raises `ValidationError` as other values that cannot be stored do, instead of `ValueError`.
- `created_at()` and `updated_at()` of a `dynamoxy.Model` ignored a `dynamoxy.UseCodec` in their annotation without an error, and an instance
  held microseconds that such a codec had not stored, in pydantic models too.
- `enable_point_in_time_recovery()` and `create_backup()` of a table that was just created wait until DynamoDB has backups of it, for up to
  five minutes or until the end of a `dynamoxy.deadline()` block. DynamoDB's `ContinuousBackupsUnavailableException` failed them at
  once, as a `BackupError`. `total_timeout` limits each request, not the wait.
- The in-memory backend answers as DynamoDB did on 2026-12-24: it takes an update whose value comes within a few bytes of 400 KB when the
  item stays under it, counts an expression toward a transaction's 4 MB as its text and its values, lets items of exactly 1 MiB reach the
  limit of a partition in `BatchGetItem`, and leaves the token of a transaction unused when a put gives an index key the wrong type.
- **PartiQL of the in-memory backend follows DynamoDB in what it took, refused or returned otherwise**, so that a test on it finds what fails in production.
  `SELECT m.a` returns the value under `a`, not in a nested `m`. `NOT IN`, `NOT BETWEEN`, `IS STRING` and `RETURNING MODIFIED NEW *` work. `ORDER BY` of the
  partition key alone reads the sort key in descending order. Refused are operands and keys of the wrong type, reversed `BETWEEN` bounds,
  reads that name a key twice (`pk IN ['a', 'a']`), overlapping paths, a `SELECT` in a batch or transaction that asks more than the primary key, and statements over 8,192
  characters. `Limit` counts the items read by their keys, and cancelled transactions give DynamoDB's reasons
  ([the rules](docs/parity/README.md#partiql-compared-by-generated-statements)). As dynamoxy now knows these forms, a client of DynamoDB too sends
  an idempotent `UPDATE` with one of them again after a lost answer, where it raised `WriteOutcomeUnknownError`.
- The in-memory backend refuses `BETWEEN` with bounds of two types in every expression, as DynamoDB does, and reports the item collection of a delete
  that finds no item, and each collection once.
- The first use of a model by several threads at once no longer fails with `RuntimeError: dictionary changed size during iteration`, on ordinary
  Python as on free-threaded builds.
- A dict, set or list given to `client.table()` that another thread changes while it is converted is written as it was at one moment. Members
  could be left out, repeated or mixed up without an error, or the call raised a `PanicException`, which `except Exception` does not catch. This
  holds without a GIL too.
- A list, set, dict or untyped field that another thread changes while the item is written is stored as it was at one moment. A list whose elements
  are converted (`list[date]`) could be stored with elements repeated or missing, and a set or dict raised a `RuntimeError`.
- **`sys.exit()` in a signal handler ends the process also when it is raised while dynamoxy answers calls.** What a handler raises in the moment the event
  loop schedules the caller of a finished call was swallowed, and the process went on. asyncio itself lets it end the loop, and so does dynamoxy now. So it is with an event loop
  whose futures have methods in Python, in which a handler may run: the call was lost, and its caller waited for good. An internal
  error while one call's result is built no longer leaves the calls that finished with it without an answer.
- **An `update()` of many members of a map takes time by their number.** Each path was compared with each before it, so a client that chose how many
  members an update writes could block the event loop: 4,000 took 0.8 seconds, and 16,000 took 12, before the update was refused as too long. 0.9.1
  and earlier have this: there, limit the number of members first.
- **A transaction of more than 200 steps is refused before it reads anything.** Its deletes and updates by key of models with `unique` fields read their items one after the
  other before the limit of 100 operations was checked, so a client whose list of ids reached a transaction could make a request of 10,000 ids cost as many
  reads, and fail. 0.9.1 and earlier have this: there, check the length of the list first.
- An index that several models of one table declare keeps the `throughput=` that one of them gives, in whatever order they come. It was lost when a
  model without one came last.
- A page that ends where it started, which a broken endpoint may answer, is an error instead of an endless read.
- **A `TransportError` says what happened to the connection.** One that was closed in the middle of a request was reported as `TLS handshake
  failed`. That is said only of a handshake that failed; a proxy that refuses, closes or cannot be reached is named instead of the endpoint.

## [0.9.1] - 2026-12-23

This release fixes bugs that could store wrong data without an error: in upserts of models with `unique` fields,
and in instances whose writes lost their answer several times in a row. No migration is needed.

**If you upsert a model that has a unique templated field** (`field(template=..., unique=True)`), check its
items once after the upgrade. Earlier versions could store the value without its guard, or leave it out when the
template uses a key field, so two items may hold one value:

1. Run `verify_unique()`, resolve the `.duplicates` it reports, then run `repair_unique()`.
2. If the template uses a key field, also save every item: `verify_unique()` does not see values that were left out. With
   `users.rewrite(lambda user: user, on_error=handler)`, each missing value is stored with its guard, and the handler is given a
   `UniqueConstraintError` and the item for each one whose value another item holds. Without `on_error=`, the first
   such item ends the rewrite.

The [constraints guide](docs/guides/constraints-and-concurrency.md) describes `verify_unique()` and `repair_unique()`.

### Added

- **Tests can start from a store that was seeded once.** `testing.snapshot(client_or_store)` returns an
  independent copy of an in-memory store (tables with their items, indexes and settings, backups and
  the clock), and `testing.restore(client_or_store, snapshot)` puts a store back to it for the clients that
  already use it. 10,000 users with an index and a `unique` field copy in 12 ms, where creating
  them takes 370 ms. The [testing guide](docs/guides/testing.md) starts with the fixture we recommend, for a
  repository and for FastAPI (#182).
- **Tests can fill a store and look into it without awaiting.** `testing.load(client, *instances)` creates model
  instances as `create()` does, guard items included; `testing.load_items(client, User, items)` puts raw items
  (a fixture file, an export); `testing.items(client, User)` returns every item of a table as it is
  stored (#191).
- **A pytest plugin with the recommended fixtures**, `dynamoxy.pytest_plugin`, active only where you enable it: name your
  models and the instances every test starts with, and take `dynamoxy_client`. It works with pytest-asyncio, anyio and
  pytest-xdist, and a test whose injected faults never fired is an error (#191).

### Fixed

- **An upsert of a loaded instance no longer stores an item without its unique values.** When another writer had
  deleted the item, `update(person, Person.visits.add(1), upsert=True)` of a model with `unique` fields and no
  `version()` created an item without those that the actions did not set: one without a required field raised
  `ItemDecodeError` and could not be loaded, one without an optional field lost it silently. **It now
  raises `ConditionalCheckFailedError`** with `.item` `None`, and stores nothing: `create()` the instance instead (#441).
- **An upsert that creates an item writes the guards of its unique derived attributes** (`field(template=...,
  unique=True)`) also when it touches none of the template's fields, and by key when the template uses a
  key field, where the value was left out as well. Two items could hold one value. Such an upsert
  now reads the item first. `repair_unique()` adds the guards of values stored without one, and the next `save()` of an
  item whose value was left out writes both (#441).
- **An instance no longer forgets a cut `update()` without an error.** It kept its last four writes of unknown outcome. After a
  fifth in a row, an `update()` made again could count twice in a model without a `version()`, or a `save()` take
  back what the cut update did. It now keeps 20. **Once those are full and the oldest is an update, the next write raises
  `ConditionalCheckFailedError`** (`VersionConflictError` with a version) before it is sent, unless it is a
  `delete()` or a batch put: `refresh()` the instance (#441).

### Documentation

- The guide says what can still go wrong without a `version()` when a cut write reaches DynamoDB late, what `delete(token=)`
  deletes when it is made again, and what prevents both ([errors and retries](docs/guides/errors-and-retries.md#what-an-instance-cannot-see), #441).

## [0.9.0] - 2026-12-23

This release makes dynamoxy's defaults safe for a production service, after a review of its retries,
timeouts, inputs and stored keys. Calls are bounded (a retry budget, a backoff for throttling,
`total_timeout`, `max_connections`), inputs from requests fail as `ValidationError` before any request,
cursors can be sealed, and unknown outcomes of more writes settle by themselves. New are `rewrite()` for
migrations of stored items, `patch()` for updates from a request's body, and reads by key that type
checkers check. It has breaking changes: read [Upgrading](CHANGELOG.md#upgrading-to-090) first.

### Upgrading to 0.9.0

Items that 0.8.1 stored read, and are written back, byte for byte as before: every codec, key
template, guard item, version and timestamp format was compared, in both directions. No migration is
needed, and 0.8.1 and 0.9.0 can work on one table while you deploy, or roll back, except as said
under [During the deploy](CHANGELOG.md#during-the-deploy). Follow the notes from top to bottom; the first list
is what no error, warning or type checker will tell you.

#### What changes without an error

- **A model of a `SortKeyPrefix` no longer reads items under another model's longer prefix.** With
  `"plan#"` and `"plan#step#"` in one table, `Plan` queries, scans, counts and reads by key returned
  the steps too, and now leave them out. An item that was stored as a `Plan` under such a key reads
  as a step only, and writing one raises `ValidationError`.
- **A transaction made again with its `token=` succeeds when the first one was applied, also when
  the two differ** (another amount, a new `updated_at()`, even another order next to the same
  counter), as long as an item both write still holds the write id of the first. The second is not
  written. It raised `IdempotentParameterMismatchError`, which still comes when no item tells, and
  is no proof that the write was made: DynamoDB keeps the token of a transaction it refused, too.
  Where a client could reuse a key for another request, or ask again for one that was refused,
  create a record of the request in the transaction instead. A record does not know what a
  transaction with a token did: before you replace tokens by records, drain the queue as under
  [During the deploy](CHANGELOG.md#during-the-deploy)
  ([retrying a request](docs/guides/errors-and-retries.md#retrying-a-request),
  [ADR 0056](docs/adr/0056-what-a-used-token-says.md)).
- **A batch writer whose `async with` block raised sends nothing more by itself.** Writes queued on
  it afterwards stay queued, also past `flush_size`, until `flush()` or the next `async with` block.
- **Failing calls take longer**: up to 7 s of backoff after throttling with four attempts (was 0.35
  s) and up to 71 s between a managed batch's rounds. Calls also stop retrying early once the
  client's retry budget is spent. Set `RetryPolicy(total_timeout=...)` where a caller waits, and
  `budget=None` in batch jobs that must retry every call
  ([ADR 0033](docs/adr/0033-a-retry-budget-and-longer-backoff-for-throttling.md)).
- **A client has at most `max_connections=128` requests in flight.** Further calls wait for a slot,
  for at most the attempt's `timeout`; raise it (or pass `None`) for more concurrency per client
  ([ADR 0035](docs/adr/0035-bounded-connections.md),
  [0040](docs/adr/0040-how-long-a-call-takes-with-the-defaults.md)). `scan().segments(n)` reads 16
  segments at once, not all `n` (`concurrency=`).
- **A write repeated on the same instance after a timeout or cancellation finds its first attempt**:
  a second `create()` returns where it raised `ItemAlreadyExistsError`, and a `save()` or `update()`
  where it raised `VersionConflictError`. Transactions settle an unknown outcome the same way
  ([ADR 0046](docs/adr/0046-retried-writes-by-key-transactions-and-other-kinds.md)).
- **`except dynamoxy.TransportError` around a write lets a `WriteOutcomeUnknownError` pass, and
  `except dynamoxy.ValidationError` an `ItemDecodeError`**: handlers that caught them so no longer
  run (step 2).
- **Transactions and batch writes store the write id `_wid` too**, about 20 bytes an item, which
  streams, exports and `client.table(...)` reads show. Single writes already did.
- **`ttl()` fields and epoch datetimes hold whole seconds (or milliseconds) once set or written**,
  as they are stored and read. The instance you wrote kept the fraction until it was read again.
- **After a transaction's `update()` of an instance without a version, dynamoxy reads the item**
  (one more consistent `GetItem`), so the instance shows other writers' changes.
- **`create_tables(..., exist_ok=True)` enables Time to Live on an existing table that has none**, for a
  model with a `ttl()` field: DynamoDB then deletes the items whose time has passed. It left such a
  table alone. `ensure_tables()` enabled it already.
- **Hooks of the core's events (`request.*`, `batch.*`) no longer see the `dynamoxy.use()` client of
  a request.** Model calls in them use the default client, or raise `RuntimeError`, which is
  reported as `hook.failed`: give them a client.

#### Before the deploy

**1. Check the values you have stored.** Text values of fields that a template reads must not
contain the template's separators (`#` in `"ORDER#{order_id}"`), in key templates and in any
`field(template=...)` ([ADR 0037](docs/adr/0037-key-template-values-hold-no-separator.md)). Stored
items with such values still come out of queries and scans, and `update()` and `delete()` of those
instances work, but `save()` and `put()` raise `ValidationError`, and so does every read or write
that names the item by the value (`Order.get(client, Order.order_id.eq("2019#17"))`, or a query of a
partition `"a#b"`). This lists them, with 0.9.0 installed, reading only:

```python
async def refused_values(client: dynamoxy.Client, *models: type[Any]) -> None:
    for model in models:
        async for item in client.model(model).scan():
            try:
                dynamoxy.schema_of(model).validate(item)
            except dynamoxy.ValidationError as error:
                print(model.__name__, item.primary_key(), [problem.path for problem in error.errors])
```

For each field it names, allow the values with
`KeyTemplate("ORDER#{order_id}", allow_separators=["order_id"])` as the `template=`, or write the
items anew under other values. 0.8.1 does not know `allow_separators`: the change ships with 0.9.0.
Allow them only where two sets of values can't render one key: with `"{a}#{b}"`, `a="x#y", b="z"`
and `a="x", b="y#z"` do, so allow them in one of the two fields at most. Email addresses may contain
`#`: check fields that hold them even if no stored value does yet. Also look for

- items of a `SortKeyPrefix` model under another model's longer prefix (above). Only you can tell a
  plan stored as `plan#step#1` from a step, by its attributes; read them as dicts
  (`client.table("plans").scan().filter(F("sk").begins_with("plan#step#"))`), and store them under
  another key with `client.table("plans").put(...)` and `.delete(...)`;
- partition keys that start with `_unique#`, the guard items' key space, which every model write
  refuses ([ADR 0032](docs/adr/0032-writes-refuse-keys-of-guard-items.md)).

**2. Change what you catch.** Type checkers do not see these, and a handler nobody tests answers 500
where it answered 400. `ValidationError` is not a `ValueError`.

- **`ValueError` became `ValidationError`** for invalid input: key values a field refuses, a `None`
  key value, keys outside a `SortKeyPrefix` or claimed by another model, template values stored as
  no attribute, invalid cursors (`InvalidCursorError`), two sort key conditions, and query mistakes
  that DynamoDB would refuse (`consistent=True` on a global index, a query filter or a global index
  projection of an attribute the index does not hold). Catch `dynamoxy.ValidationError` where you
  caught `ValueError`, which stays for mistakes in the call: a missing key argument, an unknown
  index, or a `limit()` or `page_size()` below 1. Check a page size from a request yourself
  ([ADR 0030](docs/adr/0030-refused-key-values-raise-validation-error.md),
  [0034](docs/adr/0034-query-mistakes-raise-dynamodbs-error-before-the-request.md),
  [0041](docs/adr/0041-the-last-refused-keys-raise-validation-error.md)). Values that DynamoDB
  cannot store raise it too in transactions, `batch_get()` keys and transactions or batches of PartiQL
  statements, where they raised `TypeError` (`ValueError` for a NaN in a key).
- **`WriteOutcomeUnknownError` is no longer a `TransportError`**, so that code which tries again
  after connection trouble does not apply a write twice. Handle it by itself: repeat the call with
  the same `token=`, or read the item, and answer a 504 rather than a 503. Where the two shared a
  handler on purpose, write `except (dynamoxy.TransportError, dynamoxy.WriteOutcomeUnknownError)`
  ([ADR 0053](docs/adr/0053-an-unknown-outcome-is-no-transport-error.md)).
- **A dynamoxy error of an `after_*` hook is raised as `AfterHookError`**:
  `except dynamoxy.TransportError`, `except dynamoxy.ConditionalCheckFailedError` or
  `except dynamoxy.ValidationError` around a write does not catch what its `after_save`,
  `after_update` or `after_delete` hooks raise (nor an `after_load` hook on the item the write
  returned), because the write was applied. Where you handled a hook's error there, catch
  `dynamoxy.AfterHookError`, look at its `.error`, and never make the write again for it. Exceptions
  that are not dynamoxy's are raised as before
  ([ADR 0054](docs/adr/0054-an-after-hooks-error-is-not-the-writes.md)).
- **`ItemDecodeError`, and with it `StreamRecordError`, is no longer a `ValidationError`.** A
  handler that answers a `ValidationError` with a 400 or 422 now leaves an undecodable stored item
  to be the server error it is, and an `except ItemDecodeError: raise` before it can go. Where you
  relied on catching both (an export that skips bad items), write
  `except (dynamoxy.ValidationError, dynamoxy.ItemDecodeError)`
  ([ADR 0052](docs/adr/0052-a-stored-item-that-does-not-decode-is-no-validation-error.md)).
- **An instance behind its item refuses `save()`, `put()` and batch puts**, before anything is sent,
  with `ConditionalCheckFailedError` (`VersionConflictError` for a model with a version): an earlier
  write of it was applied, and its item could not be read back or loaded. That call may have
  returned normally (an update of a unique field, a transaction). Handle it as any conflict:
  `refresh()` the instance, change it again and save
  ([an instance behind its item](docs/guides/errors-and-retries.md#an-instance-behind-its-item)).
- **`Table.batch_write()` of more than 25 writes with two writes of one key**, and a batch writer
  flush of that size with a key queued twice by `put_item()` without `key=`, raise `ValidationError`
  before anything is sent; 0.8.1 could let either one win. Smaller ones raise
  `UnprocessedItemsError`, as before.
- **Stored keys must have the form of their template**: with
  `partition_key(template="SHOP#{shop_id}")`, `shops.get("s1")`, `update("s1", ...)`, `delete("s1")`
  and `get({"pk": "s1"})` raise `ValidationError`, where they found no item. Give the stored key
  (`"SHOP#s1"`) or the field's value (`Shop.shop_id.eq("s1")`).
- **Cursors of another query raise `InvalidCursorError` before the request**: of another partition
  or sort key range, and a cursor of `scan().segment(i, n)` given to another segment, another number
  of segments or a whole scan
  ([ADR 0043](docs/adr/0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md)). A
  plain cursor of a whole scan records no segment: don't give it to one.
- **Model calls without a client raise `RuntimeError`**, where the classmethods raised `TypeError`.
- **A conflict cancels a transaction**, as it always did on DynamoDB: `TransactionCanceledError`
  with `.retryable` set is one to try again, not a failed condition (`"full"`,
  `"not enough money"`). `testing.inject_fault()` now raises it so (step 4).
- **New classes**: `ClockSkewError` for a refused signature of a host whose clock is off (was
  `AccessDeniedError`; `.retryable` is `False` once dynamoxy's own retry was refused too), and
  `ReplicatedWriteConflictError` (was `ServiceError`)
  ([ADR 0038](docs/adr/0038-classify-clock-skew-limits-and-replicated-write-conflicts.md)).

**3. Change your models, clients and roles.**

- **Naive datetimes in nested pydantic models** (`default_factory=datetime.now`) are refused, as a
  model's own fields refuse them: use `datetime.now(UTC)`. They were stored as times in the time
  zone of the process; what is stored reads as before.
- **`get_or_raise`, `exists` and `batch_get` are model API names**: a field of that name raises
  `TypeError` at class creation; rename it and keep the stored name with `attribute_name=`
  ([ADR 0039](docs/adr/0039-model-classmethods-for-every-read-by-key.md)).
- **An `endpoint_url=` that no request can be sent to** (`"http://"`), `None` as a `timeout=`, and
  one string where a list of names belongs (`LoggingConfig(disabled="batch.*")`, which turned off
  every event) raise a `ValueError` or `TypeError` when the client or its settings are built, not at
  the first call.
- **A role that updates instances without a version in transactions, or commits them with `token=`,
  now needs `dynamodb:GetItem`** (updates of unique fields did already). Without it, a repeat with a
  token that differs from the first raises `WriteOutcomeUnknownError`, and such an update is applied
  but its instance refuses its next `save()` (step 2). `Table.batch_write()` of more than 25 writes
  uses `dynamodb:DescribeTable` to compare keys, and goes on without it.

**4. Change your tests.**

- `testing.inject_fault(client, error="conflict")` cancels a transaction: the commit raises
  `TransactionCanceledError`, not `TransactionConflictError`.
- `testing.inject_fault()` checks its arguments and returns a `testing.Fault` instead of `None`: a
  misspelt operation or error, `times` below 1, or a table name without the client's `table_prefix`
  raise `ValueError` (#190).
- With a `retry=` of your own, tests that inject throttling set `throttle_base_delay=0` and
  `throttle_max_delay=0`; `testing.memory_client()` already waits only briefly.
- The in-memory backend follows DynamoDB's table rules (one TTL change an hour, no `DeleteTable`
  while an index is being created, no point-in-time restores to a time in the future, no reads or
  writes of a table being created): tests that toggle TTL twice, restore to such a time, or use a
  table created with `wait=False` before `wait_until_active()` (`ResourceNotFoundError`) need to change.
- The in-memory backend keeps the `token=` of a transaction it canceled, as DynamoDB does: a test
  that asks again with the token gets `IdempotentParameterMismatchError` when the request is not the
  same.

**5. Give reads by key values of fields.** This is most of the edits, and the least urgent: the old
forms work until 0.10, with a `DeprecationWarning`, and type checkers refuse them now. If your tests
turn warnings into errors, run them with `-W ignore::DeprecationWarning` until the steps above pass
([ADR 0047](docs/adr/0047-typed-key-values.md)).

| 0.8.1 | 0.9.0 |
| --- | --- |
| `User.get(client, "u1")`, also `get_or_raise()`, `exists()` | `User.get(client, User.user_id.eq("u1"))` |
| `Order.query(client, customer_id="c1")`, also `count()` and collections | `Order.query(client, Order.customer_id.eq("c1"))` |
| `Order.query(client, index=Order.by_status, status=PAID)` | `Order.query(client, Order.status.eq(PAID), index=Order.by_status)` |
| `users.batch_get(["u1", "u2"])` | `users.batch_get([User.user_id.eq(i) for i in ("u1", "u2")])` |
| `User.key("u1")`, `dynamoxy.Get(User, "u1")` | `User.key(User.user_id.eq("u1"))`, `dynamoxy.Get(User, User.user_id.eq("u1"))` |
| pydantic: `accounts.get("a1")` | `accounts.get(dynamoxy.attr(Account.account_id).eq("a1"))` |

Keys given as a `dict` (`users.get({"user_id": "u1"})`) stay as they are, and so do keys given to
writes themselves (`users.update("u1", ...)`, `users.delete("u1")`), though not a `User.key("u1")`
in them. A value given without a field's name, or under the key field's own name
(`{"pk": "SHOP#s1"}`), is the stored key (step 2); a `dict` of the fields that its template reads
(`{"shop_id": "s1"}`) renders it. A key of two fields takes two values:
`Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`, in the list of a `batch_get()` as
a tuple.

**6. Run your type checkers.** Annotations are stricter, and nothing here changes at runtime
([ADR 0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).

- Conditions are typed `Condition`, not `Condition | bool`: compare enum fields with their members
  (`Order.status == OrderStatus.PAID`), and annotate forwarded parameters `Condition | None`.
- Conditions and update actions belong to their model: another model's are refused.
- A `default=` or `default_factory=` must fit the field's type, and a factory of the other fields'
  values gets them as `object`: narrow them with `cast()`.

#### During the deploy

Processes of both versions may read and write the same items, in any order: versioned saves and
updates, unique values, transactions, counters and batch writes lose nothing, and each version reads
what the other wrote. Query cursors, and cursors of whole scans, work in both. These do not:

- **Tokens.** A model transaction repeated by the other version with the same `token=` is never
  applied twice within DynamoDB's 10 minutes, but raises `IdempotentParameterMismatchError`,
  whichever version came first. A queue that then keeps retrying applies it again once the 10
  minutes are over. For consumers that use tokens: stop taking new messages, let the old consumers
  finish and acknowledge every message they took, also those to be delivered again, and start the
  new ones. A message that comes back later than 10 minutes after its first attempt can be applied
  again, by either version. If that is not possible, have both versions set a message with this
  error aside, and read the items before you make the write again. Rolling back needs the same.
- **Cursors of scan segments** (`scan().segment(i, n)`): 0.9.0 continues those of 0.8.1, but 0.8.1
  raises `ValueError` for those of 0.9.0. Upgrade all workers of an export at once; to roll back,
  start it over.
- **Pickled instances** (a cache, a task queue): 0.9.0 loads those of 0.8.1, but 0.8.1 raises
  `TypeError` for those of 0.9.0. Use another cache key, or store `to_item()`.
- **Do not set `cursor_secret` yet**: 0.8.1 cannot read sealed cursors, and clients' plain ones stop
  working.
- **Run `rewrite()` after the deploy, or again then.** It never replaces what 0.8.1 wrote meanwhile, nor
  does `patch()`; only a function that changes more than about 100 attributes of an item at once can,
  on a model with neither a `version()` nor an `updated_at()`. But 0.8.1 can undo a rewrite: its `save()`,
  `put()` or batch put of an item that it read before writes the whole item back (a
  `save()` of a model with a version is refused instead). And what it stores later is in the old form.
  Until its last process is gone, store only forms that 0.8.1 can read.

Two bugs of 0.8.1 stay until its last process is gone, whatever 0.9.0 does. An update by key that
only sets values, sent again after a lost answer, can put an old `version()` back, and a stale
instance then replaces another writer's change. And its `update()` leaves the guards of unique
templates wrong (step 1 below). Don't leave the two versions running side by side for longer than
the deploy takes.

#### After the deploy

Once no 0.8.1 process is left:

1. **Run `repair_unique()` for each model with unique fields.** An `update()` by 0.8.1 of a field
   that a unique *template* reads (`email_key = field(template="{tenant}#{email}", unique=True)`)
   left the old value reserved and the new one free. 0.9.0 writes such items without an error, but
   leaves the old guards: `verify_unique()` shows what is wrong. If another item has taken a freed
   value since, change the items in the report's `.duplicates` first: `repair_unique()` raises
   `ValueError` and fixes nothing while two items hold one value (`skip_duplicates=True` fixes the
   others). Then run it ([constraints](docs/guides/constraints-and-concurrency.md)).
2. List the refused values again (step 1): 0.8.1 may have stored more of them meanwhile.
3. Turn on `cursor_secret`, if you want sealed cursors: clients that hold a plain cursor get
   `InvalidCursorError` and start from the first page
   ([sealed cursors](docs/guides/reading-data.md#sealed-cursors)).
4. Run backfills with `rewrite()`, also those that ran during the deploy.
5. Watch `request.gave_up` and `request.queued` events, and the share of 400s.

### Added

- One clock for tests of the in-memory backend: `testing.set_time(client, at)` and
  `testing.advance_time(client, seconds)` set and move the store's clock, which Time to Live
  purges, transaction token lifetimes, point-in-time recovery and creation times read and, while
  it is set, models' `created_at()`/`updated_at()` timestamps too; `testing.store_time()` reads it.
  `testing.purge_expired()` without `at=` purges by Python's `time.time()` unless the store's clock
  is set, so it follows time-machine and freezegun
  ([ADR 0042](docs/adr/0042-one-clock-for-tests-of-the-memory-backend.md),
  [testing](docs/guides/testing.md#controlling-time), #192).
- `Client(cursor_secret=...)` seals the cursors of pages: encrypted and authenticated with
  AES-256-GCM-SIV and bound to the operation, table, index and partition, so API clients can
  neither read the key values in a cursor nor forge one or take it to another query; a list of
  secrets rotates them ([ADR 0031](docs/adr/0031-sealed-cursors.md),
  [reading data](docs/guides/reading-data.md#sealed-cursors)).
- `RetryPolicy(total_timeout=...)` bounds a call across its attempts, delays and waits for a
  connection slot; the call ends as when its attempts run out (its last error, or
  `WriteOutcomeUnknownError` for a write that may have been applied). Prefer it to
  `asyncio.timeout()`, which neither settles nor records the call
  ([errors and retries](docs/guides/errors-and-retries.md#timeouts)).
- A client-wide retry budget, `RetryPolicy(budget=500)`, as in the AWS SDKs' standard retry mode: a retry
  after throttling takes 5 tokens, one after a conflict on an item none, any other 14, a success gives
  them back, and with too few left calls stop retrying (`request.gave_up` with `reason="retry_budget"`),
  so an outage is not multiplied by `max_attempts`. `RetryPolicy(throttle_base_delay=1.0,
  throttle_max_delay=20.0)` is the backoff after throttling (a transaction canceled by throttling
  included) and between a managed batch's rounds ([ADR
  0033](docs/adr/0033-a-retry-budget-and-longer-backoff-for-throttling.md), [ADR
  0051](docs/adr/0051-conflicts-take-nothing-from-the-retry-budget.md), [a hot
  item](docs/guides/errors-and-retries.md#a-hot-item), #411).
- `Client(max_connections=128)` bounds a client's requests in flight and so its HTTP
  connections (before, a burst of 500 calls opened 500); waits of 100 ms or longer emit
  `request.queued`, and a wait ends after the attempt's `timeout`.
  `Client(connection_idle_timeout=30.0)` closes idle connections
  ([ADR 0035](docs/adr/0035-bounded-connections.md),
  [deployment](docs/guides/deployment.md#connections-and-concurrency)).
- The errors-and-retries guide states how long a call can take with the defaults: about 40 s
  when every attempt hangs, 80 s when the client's slots are saturated too, a settlement read
  after an unknown outcome, and up to 71 s between a managed batch's rounds
  ([ADR 0040](docs/adr/0040-how-long-a-call-takes-with-the-defaults.md)).
- Errors that a retry fixes are retried: a clock skew error once, at once (the AWS SDK corrects
  its clock), `LimitExceededException` for too many control-plane operations at once (with
  throttling's backoff), and `ReplicatedWriteConflictException` of multi-Region strongly
  consistent global tables. `ThrottlingError.reasons` keeps DynamoDB's throttling reasons
  (`dynamoxy.ThrottlingReason`), which tell a hot partition key from a table or index at its
  capacity; they are in `request.throttled` events, spans and
  `testing.inject_fault(throttling_reasons=[...])`
  ([ADR 0038](docs/adr/0038-classify-clock-skew-limits-and-replicated-write-conflicts.md),
  [why DynamoDB throttled](docs/guides/errors-and-retries.md#why-dynamodb-throttled)).
- Model writes that run as a transaction settle an unknown outcome by their write id, as single
  writes do: `create()`, `put()`, `save()` and `update()` of models with `unique` fields, their
  deletes without a version or condition, `client.transaction()` commits that put or update a
  model item (such items now store a `_wid` derived from the transaction's token) and
  `repair_unique()` fixes succeed after a lost response whose retries ran out, instead of raising
  `WriteOutcomeUnknownError` ([ADR 0036](docs/adr/0036-model-transactions-settle-by-write-id.md)).
- `Model.get_or_raise(...)`, `Model.exists(...)` and `Model.batch_get(keys)` are classmethods of
  native and pydantic models, with the optional client of `Model.get`
  ([ADR 0039](docs/adr/0039-model-classmethods-for-every-read-by-key.md)).
- Query mistakes fail before the request with a `ValidationError` that names the field and says
  what to write instead: `where()` on a field that is not the sort key (naming the `index=` whose
  sort key it is), `is_in()`, `!=`, `|`, `~` or `&` in `where()`, `begins_with()` on a number sort
  key, reversed `between()` bounds, a query `filter()` on a key attribute. A missing table's
  `ResourceNotFoundError` names the table (model, `table_prefix`, region or endpoint, `.table`),
  and a failure to connect is one line naming the endpoint and the cause
  ([ADR 0034](docs/adr/0034-query-mistakes-raise-dynamodbs-error-before-the-request.md),
  [mistakes that say what to change](docs/guides/errors-and-retries.md#mistakes-that-say-what-to-change)).
- Type checkers: dynamoxy is tested with ty as well as pyright, mypy and pyrefly, and pydantic's
  mypy plugin reads `PydanticModel` classes (declare their indexes
  `ClassVar[dynamoxy.GlobalIndex]`) ([getting started](docs/guides/getting-started.md#type-checkers),
  [pydantic models](docs/guides/pydantic.md#differences-from-native-models)).
- Documentation: a [security guide](docs/guides/security.md) (threat model, guarantees, what
  applications must do), a [global tables](docs/guides/deployment.md#global-tables) section, and
  every Python example of the README, guides, usage guide and skill runs and type-checks in CI.
- `with dynamoxy.deadline(seconds):` bounds the DynamoDB calls of a block (and of the tasks it
  creates) as `RetryPolicy.total_timeout` bounds every call, whichever ends first: the time a
  web request or a Lambda invocation has left. A call ends with the errors of `total_timeout`
  (`WriteOutcomeUnknownError` for a write that may have been applied, settled by its write id),
  and `request.gave_up`/`batch.incomplete` say `reason="deadline"`; unlike `asyncio.timeout()`,
  nothing is cancelled ([ADR 0044](docs/adr/0044-call-deadlines.md), #358).
- Retried requests apply their writes once: `update()` and `delete()` (by key or of an instance)
  take `token=`, an idempotency key of the application's (the request's `Idempotency-Key`, a
  message id), and run as a one-operation transaction with that `ClientRequestToken`, so that the
  same write sent again within 10 minutes is not applied twice, whatever other writers did
  meanwhile (twice the write units; an update by key reads the item back, a delete returns
  `None`). A `client.transaction(token=...)` made again that is not the same request (an
  `updated_at()` timestamp, a version loaded since), which DynamoDB refuses with
  `IdempotentParameterMismatchError`, or that comes after DynamoDB forgot the token, succeeds
  when an item holds the write id the token derives: its puts and updates now also require that
  the item does not hold it yet
  ([ADR 0046](docs/adr/0046-retried-writes-by-key-transactions-and-other-kinds.md),
  [retrying a request](docs/guides/errors-and-retries.md#retrying-a-request), #337).
- `Client(hook_tasks=1000)` bounds the async event hooks running at once: each event an async
  hook matched started a task without a limit (26,667 tasks and +134 MB with a slow hook under
  20,000 concurrent gets). Past it, events are dropped for async hooks, counted in
  `client.events.dropped_hooks`, with a logged warning (#344).
- Reads that go on past stored items that do not decode: `.on_decode_error(handler)` on queries,
  scans and collection reads, and `batch_get(keys, on_decode_error=handler)`, give the handler the
  `ItemDecodeError` and the item as stored instead of raising at the first one. Each emits the new
  event `item.decode_failed`, takes no place in a `limit()`, and is never lost or read twice by a
  cursor ([ADR 0048](docs/adr/0048-reads-report-items-that-do-not-decode.md),
  [items that do not decode](docs/guides/reading-data.md#items-that-do-not-decode), #194).
- `streams.changes(event, ..., client=client)` reports a table whose records it skips, since none of
  its models is stored there, as a `stream.table_skipped` event (a warning in the logs). A stream
  handler with a wrong `table_prefix` or `table_names` answered that it had handled every record. A
  function that reads other tables' records on purpose keeps it out of the logs with
  `LoggingConfig(disabled=("stream.table_skipped",))`.
- `Repository.rewrite(transform, segments=..., max_read_units=..., on_progress=...)` for backfills and
  migrations: it saves what `transform` returns for each stored item, in parallel segments, and continues
  from its last cursor after a crash without missing an item. Only the attributes that changed are
  written, and nothing for an item that did not change. No change of another writer is lost and no item it
  deletes comes back, with or without a version, dynamoxy's or not: the item is compared with what was
  read, and attributes that no field declares stay. `keep_updated_at=True` leaves `updated_at()` as it is;
  `on_decode_error` may return an item converted, which replaces the one that does not decode. It returns
  a `RewriteResult` and emits `rewrite.progress`, `rewrite.finished` and `item.rewrite_failed` ([ADR
  0049](docs/adr/0049-rewriting-stored-items.md), [ADR 0057](docs/adr/0057-edits-write-what-changed.md),
  [rewriting stored items](docs/guides/patterns.md#rewriting-stored-items), #194, #412).
- `Repository.patch(target, values, fields=...)` updates an item from a dict, as a PATCH request's body or
  an admin form gives it. Unknown names, keys and the fields key templates use, derived, automatic and
  immutable fields, names outside `fields=` and invalid values raise one `ValidationError` that lists them
  all, before any request; values are validated as assignments (pydantic's conversions and aliases
  included), `None` empties optional fields only, nested objects are replaced, and `{}` writes nothing and
  returns the item. `fields=` is required; `dynamoxy.ALL_FIELDS` allows every field an update can change.
  It writes through `update()`; `patch_actions()` gives the actions for a transaction. For a model with
  rules of the whole item (model validators) or `before_save` hooks it reads the item, assigns the values
  and calls `save()`, which writes what changed only while the item is the one that was read: `after_save`
  hooks run, and `upsert=` and `token=` raise `TypeError` ([ADR
  0050](docs/adr/0050-partial-updates-from-data-and-from-an-instance.md), [ADR
  0057](docs/adr/0057-edits-write-what-changed.md), [partial
  updates](docs/guides/writing-data.md#partial-updates-from-a-dict), #193, #422).
- `dynamoxy.changes(instance)` gives the update actions for what changed on a loaded instance, in place
  too: `await user.update(*dynamoxy.changes(user))` stores what `save()` would, validators and
  `before_save` hooks included, and leaves the fields that other writers changed alone
  ([updating what changed](docs/guides/writing-data.md#updating-what-changed-on-an-instance), #193).

### Changed

- [**breaking**] **testing:** `testing.inject_fault()` checks its arguments before it stores anything: a
  misspelt operation (`"PutItems"`) or error shortcut, a `times` below 1, a negative `after`, a
  table name DynamoDB would refuse or one without the client's `table_prefix` raise `ValueError`
  with what to write (a misspelt fault used to wait forever, and `times=-1` raised
  `OverflowError`). It returns a `testing.Fault` handle (`triggered`, `remaining`, `pending`,
  `cancel()`) instead of `None`; `times=None` lasts until the fault is cleared, `after=N` lets N
  matching calls through first, and `table=` takes a model class. `testing.pending_faults()`,
  `testing.clear_faults()`, `testing.clear()` and `testing.reset()` take a client or a store.
  `MemoryStore.inject_fault()` raises `ValueError` rather than `ValidationError` for an invalid
  combination of arguments ([testing](docs/guides/testing.md#simulating-failures), #190).
- `scan().segments(n)` reads `concurrency=` segments at once (16 by default), each to its end,
  where it started all `n` at once (up to 1,000,000 requests in flight)
  ([reading data](docs/guides/reading-data.md#scans), #302).
- `query(email=...)` without `index=` says which index to query, and a model constructor called
  with positional arguments says that fields are keyword arguments.
- The usage guide (`dynamoxy guide`) and the skill for applications state each rule once, with
  this release's features where an agent looks for them.
- [**breaking**] **typing:** `filter()`, `where()`, `condition=`, `tx.check()`,
  `and_()`/`or_()`/`not_()` and `&`/`|` of conditions take a `Condition` and no longer a `bool` in
  their annotations: a comparison with a value of another type than the field's (`User.visits ==
  "3"`, or a plain string for an enum field) falls back to `bool` for type checkers, and passed
  silently until it raised at runtime. Compare enum fields with their members. `field(default=...)`
  and `default_factory=` (also of `partition_key()`, `sort_key()` and `ttl()`) must fit the field's
  type (`count: Attr[int] = field(default="0")` is refused). Nothing changes at runtime ([ADR
  0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).
- **typing:** `client.hook()` and `client.on()` used as decorators return the decorated function
  with its own type (it was `Callable[..., Any]`, or the `EventHook` union), model classes in
  public attributes and parameters are `type[Any]` instead of a bare `type` (mypy turned
  `client.model(error.model)` into `Repository[Never]`), and `testing.memory_client(**options)`
  is typed with `testing.ClientOptions`, so a misspelled or mistyped option is refused.
- [**breaking**] **typing:** paths, conditions and update actions belong to the model they are
  read from (`User.visits` is an `Attr[int, User]`, `User.visits > 3` a `Condition[User]`), and a
  model's writes, filters, `where()` and transaction steps refuse another model's: `await
  user.update(Order.total.set(1))`, `condition=Order.total > 1` and `tx.update(order,
  User.visits.set(1))` type-checked and only failed at runtime. A base class's attributes and
  untyped `F()` paths are taken, and a collection's reads (`CollectionQuery`, `CollectionScan`)
  take any of its models' conditions; annotate conditions passed around `dynamoxy.Condition[User]`
  (a bare `dynamoxy.Condition` stays any model's). Nothing changes at runtime ([ADR
  0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).
- **typing:** `== None` and `!= None` are conditions of every model field, not only of fields that
  can be `None` (they ask whether the item has the attribute, as at runtime), and
  `testing.ClientOptions` is a closed `TypedDict` (PEP 728), so ty refuses a misspelled option of
  `testing.memory_client()` too ([ADR 0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).
- [**breaking**] **typing:** a `default_factory=` of `field()` or `ttl()` that takes the other
  fields' values gets them typed `dict[str, object]` (mypy, pyrefly and ty left the lambda's
  parameter untyped, and its result passed as `Any`): narrow a value with `cast()`
  (`cast(datetime, values["starts_at"]) + timedelta(days=60)`), and the result is checked against
  the field's type. `batch.put()`, `batch.delete()` and the transaction's `create()`, `put()`,
  `save()` and `delete()` take a model instance (a key only with `model=`), so `batch.put(42)` is
  refused. `UnprocessedItemsError.unprocessed` pairs are typed `Literal["put", "delete", "get"]`,
  and `dir(dynamoxy)` lists the public API only, without the imports of the package itself (`Any`,
  `TYPE_CHECKING`, `importlib`). Nothing changes at runtime ([ADR
  0045](docs/adr/0045-a-type-complete-api-for-strict-applications.md)).
- [**breaking**] **typing:** reads by key (`get()`, `get_or_raise()`, `exists()`, `key()`,
  `query()`, `count()`, `batch_get()`, `dynamoxy.Get` and a collection's `query()`) take their key
  as values of the model's fields, `Order.get(client, Order.customer_id.eq("c1"),
  Order.order_id.eq("o1"))`, so that pyright, mypy, pyrefly and ty refuse a misspelled field, a value
  of another type and another model's field; all of them type-checked before. `eq()` returns a
  `dynamoxy.KeyValue`, which writes by key take too. Plain values and keyword arguments are deprecated
  (see [Upgrading](CHANGELOG.md#upgrading-to-090)). Error messages about keys name the new form, values are
  validated as before, and an override of `Repository.update()` that types its target must accept
  `KeyValue` ([ADR 0047](docs/adr/0047-typed-key-values.md), #335).
- Key values name the model of a transaction's `update()` and `delete()` and of the batch writer's
  `delete()`: `tx.delete(Cart.cart_id.eq("c1"))` needs no `model=`. Key values of two models, and an
  update action of another model than the key's, raise `ValueError`.
- A stored key may be any `Mapping` wherever it is typed as one: `batch_get()` and writes by key
  took a `dict` only.
- `batch_put()` and `batch_writer()` store a new write id (`_wid`) in each item, as every other model
  write does. They kept the one of the loaded item, which did not show that the item had been
  written since ([ADR 0016](docs/adr/0016-writes-store-a-write-id.md), #194).
- `testing.inject_fault(client, error="conflict")` cancels a transaction, as DynamoDB does: the
  commit raises `TransactionCanceledError` (`.retryable`, with the reason `TransactionConflict` for
  the first operation on the fault's table) where it raised `TransactionConflictError`, which no
  transaction meets in production. Other calls raise `TransactionConflictError` as before.
- Requests to AWS name dynamoxy in their user agent (`lib/dynamoxy/<version>`), so that CloudTrail and
  support cases tell its calls apart; nothing about the application is added, and a name set with
  `AWS_SDK_UA_APP_ID` stays. The SDK's defaults are pinned to a dated behavior version, which an SDK
  upgrade no longer changes. `DYNAMOXY_WORKER_THREADS`, the number of I/O threads, is documented
  ([deployment](docs/guides/deployment.md#worker-threads)) (#180).
- [**breaking**] `ItemDecodeError`, and with it `StreamRecordError`, derives from `DynamoxyError` instead of
  `ValidationError` (see [Upgrading](CHANGELOG.md#upgrading-to-090)). A codec that refuses a stored value with
  dynamoxy's `ValidationError` makes the item undecodable (`ItemDecodeError`), and an update that sets a
  nested object which would not read back raises `ValidationError` naming the field, where it raised an
  `ItemDecodeError` about a "stored" value.
- [**breaking**] `WriteOutcomeUnknownError` derives from `DynamoxyError` instead of `TransportError` (see
  [Upgrading](CHANGELOG.md#upgrading-to-090)). The guides show a handler that answers it with a 504.

### Deprecated

- Reads by key with plain values or keyword arguments (`User.get(client, "u1")`,
  `query(customer_id="c1")`) warn with a `DeprecationWarning` and will be removed in 0.10: give
  values of fields (`User.user_id.eq("u1")`) ([ADR 0047](docs/adr/0047-typed-key-values.md)).

### Security

- Model writes refuse partition keys in the guard items' key space (`_unique#`), which let a key
  value from a request free or take another user's unique value
  ([ADR 0032](docs/adr/0032-writes-refuse-keys-of-guard-items.md)).
- Key template values with separators no longer reach another entity's item (`order_id="5#LINE#1"`
  replaced a line item) ([ADR 0037](docs/adr/0037-key-template-values-hold-no-separator.md)).
- Numbers outside DynamoDB's range are refused when validated, before their digits are written
  out: a 14-character request value such as `"1e999999999999"` took gigabytes of memory, and
  `int(Decimal("1e1000000"))` half a minute of the event loop.
- DynamoDB's messages that quote values (`between()` bounds, `AttributeValue: {S:...}`) leave the
  values out on both backends, transactions' cancellation reasons included.
- Error messages no longer show the keys of maps, which are often user ids or email addresses
  and reached logs, traces and API error bodies: the codecs and the core's conversions name a
  map's member by its position (`scores: .<key 1>: expected int, got str`,
  `m.<key 0>[0].<key 0>: ...`), and paths into maps (update methods' `Scores.points["ada@..."]`,
  overlapping paths, projections, key conditions) and pydantic's error locations say `.<key>`.
  Attribute names of items, field names of documents and pydantic models (aliases included),
  union members and list and tuple positions are still shown, and `FieldError.value` keeps the
  whole map for code that needs the key (#303, #315).
- `Client(endpoint_url=...)` refuses a URL with credentials in it, which the connect event logged.
- Cursors with characters outside URL-safe base64 raise `InvalidCursorError` (they decoded as the
  cursor without them; Python 3.15 warned on `+` and `/`).
- The generated decoder writes field and attribute names with `str`'s own `repr()` (a `str`
  subclass's `__repr__` ran when the schema was built), and `field(attribute_name=...)` must be
  a `str`.
- CI and the release workflows pin every action to a commit, audit locked Rust and Python
  dependencies (`cargo deny`, `uv audit`), and fuzz the expression language, PartiQL, numbers and
  cursor decoding weekly, with stateful property tests of model operations.
- Converting items to Python no longer takes quadratic time for map keys or numbers chosen to
  collide: users whose JSON an application stores could block its event loop for seconds with the
  names in a few items (131,072 names in 22 items: 3.6 s, now as fast as any others). `batch_get()`
  and `batch_put()` of number keys chosen to collide take no longer than others either. Give sets
  of numbers and `UUID`s that clients fill a `max_length=`: Python's own hash of them can't be keyed
  ([security](docs/guides/security.md#what-the-application-must-do)).

### Fixed

- An update by key of a model with a `version()` that was sent again after a lost answer could
  make a later `save()` or `update()` replace another writer's change without a `VersionConflictError`, or
  apply an update twice: its second attempt put the version of the first back on an item that had been written
  in between. Each attempt stores a version of its own
  ([ADR 0022](docs/adr/0022-versions-are-random-tokens.md)).
- An assignment to a loaded pydantic model with `extra="allow"` (`item.name = "Ada"`) made the instance forget
  that it was loaded: `save()` failed for lack of a repository, or treated the item as new, and `model_dump()`
  included dynamoxy's internal state with the stored item.
  In a nested pydantic model with `extra="allow"` and `validate_assignment=True`, an assignment made the next
  `save()` drop the map members that no field declares.
- A loaded pydantic model with `revalidate_instances="always"`, validated again (`Model.model_validate(loaded)`,
  or as a field of another model), put the stored item in `model_dump()` with `extra="allow"`, and in the text of a
  `ValidationError` with `extra="forbid"`. What dynamoxy knows about a pydantic instance is no longer in its
  `__dict__`; copies and pickles keep it, and pickles of earlier versions are read (#415).
- A parallel scan with a limit (`.segments(n).limit(k)`, and `.segments(n).first()`) dropped the
  cancellation or error a segment met (middleware that cancels its task or raises) when the other
  segments filled the limit before it reached the reader, and returned the items as if nothing
  had happened. It now raises it, as a read without background tasks does. Found by running the
  e2e tests on Windows.
- A cursor of another query of the same partition (a members listing's cursor given to the
  projects listing of one tenant, or to a query of another sort key range) was sent, and
  DynamoDB refused it with a `ValidationError` that APIs answered as a server error. A cursor
  whose key is outside the query's sort key condition (its `where()`, or a model query's entity
  prefix) raises `InvalidCursorError` before any request, sealed or not (#356).
- A model item over DynamoDB's 400 KB limit is refused before any request with
  `ItemTooLargeError`, which names the model and the sizes: in `put()`/`create()`/`save()`,
  transactions, `batch_put()` (nothing of it is written), `Table.batch_write()` and the batch
  writer's `put()` (at the flush for models with a `before_save` hook) and `put_item()`, where
  one such item used to fail its whole chunk of 25 as unprocessed without saying which (#355).
  Updates, whose size depends on the stored item, are still DynamoDB's to refuse.
- Empty text or binary in a key attribute of the table or of an index (a `field(default="")`
  that keys a global index, an update's `set("")`, a template rendering `""`) was sent and
  refused by DynamoDB; model writes refuse it with `ValidationError` before any request, with a
  `FieldError` naming the field and the index (#354). Upserts leave the defaults they write only
  when creating the item to DynamoDB.
- A TTL datetime (or any datetime stored as epoch seconds or milliseconds) kept its fraction on
  the instance while the item stored whole seconds, so a written instance differed from the item
  read back. Native models round the value down when it is set, pydantic models when it is
  written (#357).
- `client.collection()` given two models of one entity type (an older shape kept for a
  migration) decoded the entity's items with whichever came last; it raises `TypeError`, as
  `streams.changes()` did (#359).
- An `ItemDecodeError` for a required field whose stored value does not decode (a value its
  enum lacks) also said the item had no such attribute; it reports the decoding problem alone.
- `Client(table_prefix=None)` was accepted and prefixed every table with `None`; a prefix that
  is not a `str` raises `TypeError`. A value that is not JSON in a JSON field is reported as "a
  value of type X" (it read "a object").
- `update()` (and `tx.update()`) that changed a field a unique templated attribute reads
  (`email_key = field(template="EMAIL#{tenant_id}#{email}", unique=True)`) rendered the attribute
  again but left its guard item behind: the new value was not reserved and the old one stayed
  taken. The update moves the guard now, as `save()` did.
- A value DynamoDB cannot store (a NaN, a number out of range) in a transaction, a `batch_get()` key
  or a transaction or batch of PartiQL statements raised `TypeError` (`ValueError` for a NaN in a key)
  where the same value in a `put()` raised `ValidationError`; all raise `ValidationError` now (#304).
- Writes of models with unique attributes that read the item first (`put()` of an instance that
  was not loaded, `update()` and `delete()` by key) are planned again when another writer created
  the item or changed its unique values in between, as writes of loaded instances were, where
  they raised `ConditionalCheckFailedError`; so is an upsert by key of a model with templates
  whose item was deleted in between. Found by the new stateful property tests (#176).
- A transaction's delete by key of a missing item of a model with unique attributes requires
  that none exists at the commit: another writer's item could stay, with its guards.
- `commit()` refuses a transaction with two operations on one item (guard items included) with a
  `ValidationError` naming the steps, before any request.
- After a commit, an updated instance whose version the commit did not check is read as stored,
  where it was evaluated from its own values and could lose another writer's changes at its next
  `save()`.
- An upsert that creates the item renders derived attributes from the values it stores, not the
  instance's (an increment stored `score` 1 with the rank of 6).
- A failed `tx.check()` or `condition=` of a dict-level transaction operation gives its
  cancellation reason a `ConditionalCheckFailedError` (with `.item` and `.key`); reasons have
  `.step`, the position of the `tx.*()` call that planned them.
- `table.delete_table()` and `client.delete_tables()` wait until a table or index being created
  or updated is active, then delete it, where they raised `ResourceInUseError`.
- A scan cursor of one segment given to another segment read nothing (in-memory backend) or
  whatever DynamoDB does with it; it raises `InvalidCursorError` before the request (#328).
- Number texts with exponents beyond a million (a megabyte of digits) read as their value, where
  they were clamped to another number.
- Hooks of the core's events (`request.retry`, `request.throttled`, `batch.*`, ...) ran in the
  context of whichever call delivered them next: an async hook that wrote without a client wrote
  through another request's `dynamoxy.use()` client, and its calls were recorded in that
  request's `collect()` block. They run in an empty context now.
- `table.wait_until_active()`/`wait_until_deleted()` (and the waits of `create_tables()` and
  index changes) overran their `timeout` by a slow `DescribeTable`'s whole time and retries;
  the wait ends at the timeout.
- The public API is type-complete: `pyright --verifytypes dynamoxy` scores 100%, where checkers could infer
  the types of some attributes and overrides differently; CI keeps it there, and checks the typing suite,
  the examples and the docs' examples with pyright in strict mode and `mypy --strict`.
- `client.close()` (and the end of `async with client`) swallowed a cancellation that reached it
  while it stopped the event pump, so `asyncio.timeout()` around it raised no `TimeoutError` and
  a cancelled task ran on; a `close()` cancelled while it waited for hooks left the client open
  for good, with its event pump running. It raises the cancellation now, after closing the client.
- A batch writer flush that was cancelled or failed before sending put its writes back in the
  queue even when another task had queued and flushed a newer write of the same key meanwhile,
  so the next flush stored the older value.
- A cancelled or failing commit of `client.transaction()` that DynamoDB applied left the
  instances after the one being finalized on their old version (a cancellation in an `after_*`
  hook or in an update's read-back), so that their next `save()` raised `VersionConflictError`:
  every instance is final before the first hook runs now, and a cancelled read-back leaves the
  instances after it without one. A commit cancelled or failing while it plans (in a `before_*`
  hook or a planning read) can be committed again, where it raised "committed already".
- `update()` of a unique attribute read the item back after its transaction was applied and
  raised that read's error (a `ThrottlingError` that says nothing was applied) or its
  cancellation with the instance on its old version: an instance whose version was checked is
  evaluated locally, as in a transaction, and a failed read-back no longer fails the update: the
  instance (or the item returned for a key) takes the update evaluated on the item the plan read,
  and the instance refuses `save()` until you `refresh()` it. A cancelled read-back still raises the
  cancellation, and the instance holds the update.
- `repair_unique()` reported a fix whose task was cancelled as applied.
- Every `Client` made while `opentelemetry-api` was installed without an SDK left a meter and
  five instruments in OpenTelemetry's global placeholder provider for good (about 1 KB a
  client, closed or not): instruments are created once an SDK is set.
- `client.close()` kept the client's pooled HTTP connections open until their idle timeout (or
  until the client was garbage-collected): they close at once now. `metrics()` answers with the
  counters as they were at the close.
- Concurrent `update()` calls of one item that change a unique value, or a field a key template
  reads (an increment of a leaderboard's score with a rank rendered from it), failed with a bare
  `ConditionalCheckFailedError` for all but two writers, although the caller gave no condition:
  such writes read the item and plan again up to ten times, with a short random delay, and say
  that other writers kept changing the item when they give up. So do `put()`, `save()` and `delete()`.
- Event loops of several threads whose first calls on one client ran at once each connected
  their own core client, and the last one replaced the others: their calls went missing from
  `metrics()`, `client.connected` fired once per loop, and `close()` left their connections
  open. The first core client stays now, and the others are closed unused.
- Async event hooks still running when an `asyncio.run()` ended (an AWS Lambda invocation with a
  module-level client) were cancelled without a trace: dynamoxy logs a warning for each, and
  `await client.wait_for_hooks()` (new) waits for them.
- A hook added (or a model declared) in one thread while another thread routed an event or
  matched lifecycle hooks could be left out of the cached route for good, and a model without an
  entity in a table of more than 100 entity models failed every query, scan and count with `ValueError` (DynamoDB's
  `IN` takes at most 100 values), as did a collection of more than 100 entity models; their
  filters now take the names 100 at a time.
- `ensure_tables()`, `create_tables()`, `enable_time_to_live()` and `disable_time_to_live()`
  raised `ValidationError` ("TimeToLive is already enabled") when another process, such as a
  replica starting at the same time, made the same Time to Live change between their read of it
  and their change: a refused change that leaves the table as asked is a success. Likewise
  `ensure_tables()` raised `ValidationError`, `LimitExceededError` or `ResourceInUseError` when
  another process added the same missing global index meanwhile: it checks the table again,
  waits for that index, and goes on.
- A batch writer shared by several tasks could write an older value of a key last: when a
  flush's items came back unprocessed (or its request was retried), another task's later flush
  of the same key could land first. A flush now waits for an earlier one still sending the same
  key, and leaves out writes that newer ones replaced. After its `async with` block raised, the
  writer still flushed at `flush_size` (also the aborted block's writes) when other tasks went on
  queueing; it now writes nothing until `flush()` or the next block, as documented.
- `close()` on the AWS backend refused calls made before it that the runtime had not started yet
  with `ShutdownError` (383 of 500 concurrent puts in a probe), though calls in progress finish and
  the in-memory backend ran them all: a call is admitted when it is made (#336).
- `create_tables(..., exist_ok=True)` never enabled the Time to Live that a `create_tables()`
  cancelled (or ended with its process) after `CreateTable` left off: it enables the models' TTL
  attribute on a skipped table that has none, and only logs a warning when it cannot (a role
  without `UpdateTimeToLive`, a Time to Live changed within the hour) (#343).
- A client entered with `async with` whose block never ended kept its event pump task, and
  through it the client, for as long as the event loop ran (one task and about 13 KB per
  client): the pump holds the client weakly, and a client collected without `close()` warns with
  `ResourceWarning`. A client entered again in a new event loop started no pump there; it does
  now (#338).
- A `prefetch()` read or a parallel scan (`segments(n)`) waited for good when something else than the
  reader cancelled the task that makes its requests (middleware, or a call it awaits that another task
  cancelled): the reader raises the `CancelledError` now, as a read without a background task does, and
  the other segments' tasks stop (#360).
- An async event hook that raised an exception that is not an `Exception` (other than a cancellation) left
  it in its task, for asyncio to report only when the task was collected: it is reported as `hook.failed`,
  like a hook's `Exception`.
- A write of an instance, alone or in a `client.transaction()`, that was cut after it was sent (cancelled, or ended by
  `WriteOutcomeUnknownError`) left the instance on its old state, so the next write of it raised
  `ItemAlreadyExistsError` or `VersionConflictError` for its own earlier write, and without a version a
  relative `update()` could be applied twice. The instance keeps the write's id, and its next write made
  alone (a `client.transaction()` settles nothing) settles it by the stored item: the same `create()` or `update()` returns as
  applied, another write goes on from what the earlier one left (with the fields changed since on top), and
  a `delete()` that finds the item gone returns as deleted
  ([ADR 0044](docs/adr/0044-call-deadlines.md),
  [ADR 0046](docs/adr/0046-retried-writes-by-key-transactions-and-other-kinds.md), #337).
- `TransactionInProgressError.retryable` is `True` on the class as well, as on the errors calls raise.
- A change in place inside an `Any` or JSON value of a loaded instance (`user.settings["theme"]["dark"] = True`
  of an `Attr[dict[str, Any]]`) also changed the stored item that the instance remembers (#193).
- The in-memory backend took kinds of request DynamoDB refuses, so tests on it passed where
  production fails with a `ValidationError`: a condition or filter whose first operand is named
  again by its others (`a = a`, `a IN (b, a)`, `begins_with(a, a)`; `contains` was refused
  already), a path into a key attribute of the table (`pk.x`) anywhere, or of an index (`gk.x`)
  in a condition or update, or in a read of that index, and `REMOVE` or `DELETE` of a path whose parent does not
  exist in an item that does (`REMOVE a.b` without `a`). Found by differential fuzzing against
  MiniStack, and measured against DynamoDB (docs/parity, round 6).
- The in-memory backend answers as DynamoDB did in round 6 of the probes (eu-north-1,
  2026-12-22), where it had followed DynamoDB Local: an update of an item that does not exist
  that only removes attributes (`REMOVE`, `DELETE`) adds no item and returns no `ALL_NEW`
  attributes, also for `REMOVE a.b`; a read of the table may name a path into an index key
  (`gk[0]`), which matches nothing; `TransactGetItems` returns no item where its projection matches nothing of one;
  two identical paths of a projection or an update "overlap"; a path into an index key in a
  transaction's condition cancels it with a `ValidationError` reason (`IndexKey: gk`); a
  transaction's put or update of an index key of the wrong type cancels it with a reason,
  checked before the update's condition, while an update of an index key to `""` refuses the
  whole request, and a put over 400 KB is refused before another action's type mismatch;
  arithmetic past 38 digits reads "Number overflow".
- The in-memory backend counted numbers in item sizes as a byte per two significant digits plus
  one; DynamoDB counts the digits before and after the decimal point apart, and a byte more for
  a negative number (`-1` 3 bytes, `1.5` 3, `0` 1; measured by dynoxide-rs), so items near
  400 KB that DynamoDB refuses were taken, and capacity and page sizes were off by those bytes.
- A write that changed only the type of a unique value (the number `5` to the text `"5"`, which share
  a guard item) was refused by DynamoDB: its transaction deleted and put that item. It keeps it.
- An `after_save` hook that raised a plain `ConditionalCheckFailedError` (of a write of its own) on
  a model with unique attributes was taken for a conflict of the write it followed, which was made
  a second time, with its hooks. The hook's error is raised after the one write.
- A dynamoxy error raised in an `after_save`, `after_update` or `after_delete` hook, or in an `after_load`
  hook on the item a write returned, looked like the write's own: code that tried again after the
  `TransportError` of a hook's own call applied the write twice. The caller gets an `AfterHookError`, which is not
  `.retryable`, says that the write was applied and which hook failed, and holds the hook's error in
  `.error` (see [Upgrading](CHANGELOG.md#upgrading-to-090))
  ([ADR 0054](docs/adr/0054-an-after-hooks-error-is-not-the-writes.md)).
- A write whose answer was lost and whose next attempt was refused (a token that expired in between,
  permissions, a missing table, a limit) was reported as refused although it may have been applied. It settles
  by its write id as after a timeout, or raises `WriteOutcomeUnknownError` with the refusal in its message
  ([ADR 0055](docs/adr/0055-a-refusal-after-a-lost-answer-settles-nothing.md)).
- A transaction that only checks conditions no longer raises `WriteOutcomeUnknownError` after a lost
  answer: it writes nothing.
- A model of a `SortKeyPrefix` that another model's longer one starts with (`"order#"` next to
  `"order#line#"`) read that model's items as its own, in queries, scans, counts, reads by key,
  `from_item()`, collections and `streams.changes()` without the other model, and could overwrite
  them. The longest prefix wins there too, as documented: such items are left out, and the
  model's writes of such keys raise `ValidationError`.
- `repair_unique()` of a model without an entity skipped, on every run, the guard item of a value
  whose owner is an item that another model of the table claims: it deletes the guard.
- An integer above the largest float given to a `float` field, and a `datetime` whose offset puts it
  outside the years 1 to 9999 in UTC (`0001-01-01T00:00:00+02:00`), raise `ValidationError` as other
  invalid input does, in writes, keys, conditions and nested values; they raised `OverflowError`.
  So do values that a `RootModel`, enum, nested document or JSON field refuses only when it encodes
  them, which raised `ValueError` (or `TypeError`, from a JSON field).
- An `Any` field with `default=None` can be `None`, as an `X | None` field: its constructor refused its
  own default (`must not be None`), and `set(None)` and `remove()` were refused with the advice to
  give the field a default.
- `save()`, `put()`, `create()` and `update()`, also in batches and transactions, stored an invalid value that was
  put into a nested document in place (`box.inner.sizes.append("x")`), and the item did not decode any more. They
  raise `ValidationError` naming the field, as for the model's own lists (#416).
- A naive `datetime` in an instance of a nested pydantic model, or given to a path into a list or map
  (`Model.times[0] == value`, `Model.marks["start"].set(value)`), was taken for a time in the time zone of
  the process and stored so; in the key of a pydantic model's instance, `delete()`, `update()` and
  `refresh()` addressed the item of that time. It raises `ValidationError`, as naive datetimes of fields
  do. The error of a value refused as it is encoded names its field, also in a key, a key template or a
  path into the field.
- A `200 OK` that is not DynamoDB's answer is a lost answer, retried like a lost connection, and a
  write it answered has an unknown outcome when no retry settles it. An empty one (a proxy or load
  balancer in between) passed for a success: a write that never reached DynamoDB was reported as
  done, a read found nothing and a query ended early. One cut short or damaged raised a
  `ServiceError` with the code `UnknownError` that was not retried, also for a write that had been
  applied. An error page without DynamoDB's error says its HTTP status (`HTTP 502 without an error
  of DynamoDB's`), where the message was empty.
- Answers are checked against DynamoDB's checksum of them (`x-amz-crc32`), as the AWS SDKs for Java
  and Go do and the one for Rust does not: a body damaged on the way that was still valid JSON was
  returned as read, with another value than the stored one. It is a lost answer now, retried as one.
- The in-memory backend answers as DynamoDB did in rounds 4, 5 and 7 of the probes (eu-north-1,
  2026-12-23, docs/parity). The idempotency token of a cancelled transaction stays used: the
  identical request is evaluated again (which starts its ten minutes anew), and another request with the token gets
  `IdempotentParameterMismatchError`, though nothing was written (#381). A table being created
  takes no reads or writes. A `Scan` refuses the start key of another segment. An index key over
  its size limit is refused with a message that names the index, and in a transaction cancels it
  with a reason. `UpdateItem` checks the index keys it sets before its condition. In a
  transaction, a table key that is missing or of the wrong type, an update of a key attribute and a path
  into the table's key cancel it with a `ValidationError` reason instead of refusing the request.
  `REMOVE a.b` beside a `SET` is refused for an item that does not exist, too.
  The index being created can be deleted while it backfills. Several messages are DynamoDB's own.
- The in-memory backend answers as DynamoDB did in round 8 of the probes (eu-north-1, 2026-12-23,
  docs/parity):
  - `batch_get()` of more than 1 MB of one partition leaves keys unprocessed: what is over 1 MB in each
    16 keys, whole items counted whatever the projection. The keys left cost read units too.
  - A request refused for its table key, or as a whole, uses no token. A
    `TransactionConflictException` that a test injects uses the transaction's token, as a real one does.
  - A table key over its size limit cancels a transaction with a `ValidationError` reason, also in
    `TransactGetItems` and in updates, deletes and condition checks. The other actions' conditions
    are not looked at.
  - `TransactGetItems` returns at most 4,194,067 bytes of items, a little less than 4 MiB.
  - A restore to a time in the future is refused.
  - `UpdateTable` with one on-demand limit keeps the other, and -1 for both removes them.
  - A map member with an empty name in an expression's value has the message it has in an item.
- An error that an application kept (a logger, `sys.last_exc`) kept the client that raised it alive
  in its traceback, and with it the pooled HTTP connections after `client.close()`, until their
  idle timeout.
- An instance could take back a change that it never read, or apply its own twice (#434). One whose
  write was applied, alone or by a transaction, and could not be read back or loaded (an `after_load`
  hook that raises, an item that does not decode) kept its old values, which its next `save()` stored:
  it now refuses `save()`, `put()` and batch puts with `ConditionalCheckFailedError`
  (`VersionConflictError` for a model with a version) until you `refresh()` it. An `update()` of a model
  without a version that was cut in its read back or its `after_update` hook, or cut and then made again
  in a transaction, was applied twice. A `save(condition=...)` or `put(condition=...)` made again after
  it was applied raised `ConditionalCheckFailedError`.
- Whatever failed while a call was told of (an event, a log line, a metric, a span; a log filter or a span
  processor that raises) replaced the call's result or error. It is now logged as an error of the
  `dynamoxy` logger, and the call keeps its own.
- An attempt that timed out while it was still connecting (`timeout` shorter than `connect_timeout`, or
  a slow credentials provider) counted as sent: a write ended as `WriteOutcomeUnknownError`, and an
  `ADD` was not retried. dynamoxy now knows whether a request had a connection to go out on: without
  one it is retried, and ends as a retryable `TransportError` that says `not sent`.
- `UnprocessedItemsError` has the `.attempts`, `.throttles`, `.requests` and `.duration` of its batch,
  whichever way the batch ran; they were `None`.
- `batch.incomplete` is emitted whenever a managed batch leaves items: also after an error that is not
  retried (`reason="not_retried"`, and `"stopped"` for what was not sent because of it) and after a
  timeout with `retry_timeouts=False` (`"retry_timeouts"`).
- A transaction canceled because DynamoDB throttled one of its operations emits `request.throttled` and
  counts in `.throttles`.
- `float("inf")` is a duration that means no limit; it was refused. `None` for `timeout`,
  `connect_timeout` and other durations that need a value, and capacity units in `Throughput` that are
  not `int`s, raise a `TypeError` that names them at once, not an obscure error of the first call.
- One string where a list of names belongs is refused: `LoggingConfig(disabled="batch.*")` turned off
  every event, as its letters include `*`. The same for `Projection(attributes=...)` and
  `projection=`.
- The error of an answer that holds a malformed number names its operation, and an error to connect
  names the endpoint that `AWS_ENDPOINT_URL_DYNAMODB`, `AWS_ENDPOINT_URL` or the profile gave.
- `AWS_RETRY_MODE=legacy`, which boto3 and the AWS CLI take, or a value of `AWS_MAX_ATTEMPTS` that is no
  positive number made every call raise a `DynamoxyError` (`a dynamoxy task panicked`). dynamoxy ignores both
  variables, and the same settings of a profile: `RetryPolicy` decides.
- The message of `IdempotentParameterMismatchError` names what it may mean. DynamoDB keeps the token of a
  transaction it canceled, too, so the error is no proof that the write was made. Check your handlers: a
  write that may be refused and sent again needs a record of the request instead of a `token=`
  ([ADR 0056](docs/adr/0056-what-a-used-token-says.md)).
- A `client.transaction(token=...)` made again with the item loaded anew after a version conflict was
  refused by DynamoDB with `IdempotentParameterMismatchError` for ten minutes, though it had not been
  applied. It goes on with a token derived from yours, and is still applied once.
- `add()` and `delete()` of a set that is an element of a list (`F("l")[0].delete({"x"})`, PartiQL's
  `set_add()` and `set_delete()` too) were sent again after a lost answer and applied twice, and the call
  succeeded: a delete that empties the set removes the element, and the second one changed the next
  element; an add past the end appended two. They are not sent again now and raise
  `WriteOutcomeUnknownError`, as `remove()` and `set()` of an element do.
- `table.update(..., return_values="UPDATED_OLD")` that removes attributes returned `None` after a lost
  answer, as if there had been nothing to remove. It raises `WriteOutcomeUnknownError`.
- `Table.batch_write()` with two writes of one key more than 25 writes apart could store the earlier one,
  without an error. It raises `ValidationError`, which gives their positions, before anything is sent; so
  does the flush of a batch writer whose `put_item()` got no `key=`. A batch of more than 25 writes
  asks for the table's key attributes once (`DescribeTable`); without permission for it the batch is
  written unchecked ([low-level access](docs/guides/low-level-access.md#batches-of-raw-items)).
- `batch_get()` of many large items of one partition could fail with `UnprocessedItemsError` on a table that
  was not throttled: DynamoDB returns what is over 1 MB unprocessed, which was taken for throttling. A
  request that read some of its keys counts against `batch_max_rounds` no more, and the rest is asked for at
  once or after a short delay ([ADR 0058](docs/adr/0058-a-batch-read-that-read-something-was-not-throttled.md)).
- A lost answer to `UpdateTable` with on-demand limits of an index passed for success when the limits had not been
  set, and one to `CreateTable` when a table of that name was being deleted (`create_tables()` then waited until
  its timeout): both raise DynamoDB's refusal.
- An endpoint URL that no request can be sent to (`http://`, a space or a letter outside ASCII in the
  host) made every write raise `WriteOutcomeUnknownError`. `Client(endpoint_url=...)` raises `ValueError`,
  and one from `AWS_ENDPOINT_URL` or a profile `ConfigurationError` when the client connects.
- With `consumed_capacity="INDEXES"`, managed batches left out the capacity of the table and of each index.

### Performance

- **testing:** The in-memory backend no longer walks the whole table for `DescribeTable` (so
  `table.exists()`, `ensure_tables()` and every waiter round), PartiQL `SELECT` pages, item
  collection metrics and parallel scan segments: table and index sizes are kept as items change,
  a `SELECT` reads only the partitions its `WHERE` clause names and stops when its page is full,
  and each scan segment is one range of keys. On a table of 100,000 items, `DescribeTable` takes
  9 µs instead of 145 ms and a `SELECT` page of 10 rows 18 µs instead of 11 ms; answers are
  unchanged, except which parallel scan segment holds an item (#181).
- A call to AWS takes about 2 µs less CPU in Rust, 2% to 3% of a small `GetItem`'s: the SDK's
  stalled-stream protection is off, as the attempt's `timeout` ends a response that stalls in the
  middle. With a `timeout` above 5 seconds, such a response now has all of it to go on; the
  protection ended it after 5 to 6 seconds (#180).

## [0.8.1] - 2026-12-05

### Added

- A default client for model calls ([ADR 0029](docs/adr/0029-a-default-client-for-model-calls.md)).
  `Model.create`, `Model.get`, `Model.query`, `Model.scan` and `instance.create()` take the
  client as an optional first argument: without one, they use the innermost
  `with dynamoxy.use(client):` block of the current context, else the process-wide
  `dynamoxy.set_default_client(client)` (`None` clears it), and raise `TypeError` before any I/O
  when there is neither. A client passed explicitly always wins, and instances stay bound to the
  client that read or wrote them. The methods of instances no repository read or wrote (`save()`,
  `delete()`, `refresh()`, ...) use the current client too, where they raised `RuntimeError`.
  `dynamoxy.current_client()` returns that client, for transactions, batch writers and the table
  API. Type checkers infer the same results in both forms.

### Features

- **models:** A default client for model calls (dynamoxy.use and set_default_client) (#264)

## [0.8.0] - 2026-12-01

### Changed

- [**breaking**] A model without an entity reads the items that no other model of its table
  claims ([ADR 0028](docs/adr/0028-models-without-an-entity-read-the-items-no-other-model-claims.md)).
  Where an item's type attribute holds another model's entity name (`entity="..."`, `FieldValue`)
  or its sort key starts with another model's `SortKeyPrefix`, its reads by key find no item
  (`get()` returns `None`, `exists()` `False`, `batch_get()` and `client.transact_get()` skip it,
  `get_or_raise()` and `refresh()` raise `ItemNotFoundError`), its queries and scans leave the item
  out, and `from_item()` raises `ItemDecodeError`, where they decoded it as the model or raised
  `ItemDecodeError`. Its writes raise `ValueError` before any request for a key that another
  model's sort key prefix claims (an update or delete by key of an item that another model claims
  by its entity name is applied, and then raises `ItemDecodeError`, as for models with an
  entity), and `streams.changes()` skips the records of other models that were not given,
  where it decoded them as the model without an entity. Read such items through their own model,
  or `client.table(...)`. `verify_unique()` and `repair_unique()` audit the model's own items
  only, also for `SortKeyPrefix` models.

### Bug fixes

- **query:** Counts and key-only reads apply the checks made on the client (#261)
- **repository:** [**breaking**] Models without an entity read only the items no other model claims (#262)

## [0.7.0] - 2026-12-01

### Changed

- [**breaking**] `ttl()` fields follow their annotation, as other fields do
  ([ADR 0026](docs/adr/0026-ttl-fields-follow-their-annotation.md)). A field declared
  `Attr[datetime]` (or `Annotated[datetime, TTL()]`) refuses `None`, and a stored item without the
  attribute reads its default (a `default_factory=lambda values: ...` computes it from the stored
  values), so that the next write stores an expiry; such items read `None` before, and were
  written back without one, so they never expired. Without a default, such an item raises
  `ItemDecodeError`, and an upsert by key must set the field. Fields declared `X | None` behave as
  before: declare `Attr[datetime | None]` where items may have no expiry.
- [**breaking**] Reads by key find no item where the item with the key belongs to another model
  of the table, as queries do ([ADR 0027](docs/adr/0027-reads-by-key-find-the-models-own-items.md)):
  `get()` returns `None` and `batch_get()` and `client.transact_get()` skip the key, where they
  raised `ItemDecodeError`; `get_or_raise()` and `refresh()` raise `ItemNotFoundError`, naming the
  other model; and `exists()` returns `False`, where it returned `True`. To tell whether any item
  has a key, read the table: `await client.model(Run).table.get(Run.key(run_id)) is not None`.
  Guard items of unique values read as no item the same way, and a query of a guard item's
  partition reads nothing, without a request: no read tells whether a unique value is taken.

### Bug fixes

- **models:** [**breaking**] `ttl()` fields follow their annotation like other fields (#257)
- **repository:** [**breaking**] Reads skip other models' items and the guard items of unique values (#258)

### Documentation

- `AnyCodec(numbers="float")` in the usage guide's table of types (#259)

## [0.6.0] - 2026-11-30

### Features

- **models:** `copy.replace()` duplicates an instance with validated changes (#244)
- **codecs:** JsonValue fields, and Any values that read fractions as floats (#247)
- **repository:** Updates may remove a field that has a default (#245)
- **repository:** Typed reads take keys as stored, to reach items stored before a validator (#249)
- **errors:** ItemTooLargeError for items over DynamoDB's 400 KB limit (#251)
- **testing:** MemoryStore.clear() keeps the tables, and tables are created without awaiting (#253)
- **models:** Default factories that take the values of the fields before them (#248)
- **models:** Entities of existing layouts by sort key prefix or field value (#254)
- **query:** `project(..., as_model=True)` reads partial instances of the model (#250)

### Bug fixes

- **models:** An index key that is not a field raises a TypeError naming the index (#241)
- **models:** Key templates store no attribute when an input is stored as none (#240)
- **runtime:** A closed event loop that stays alive keeps no socket pair open (#252)
- **models:** Pydantic fields with an alias read back their stored value (#255)

### Performance

- **query:** Filtered reads with a limit ask for what it needs and decode only what they return (#242)
- **models:** Decode sparse items of wide models without filling defaults one by one (#243)

## [0.5.1] - 2026-11-02

### Added

- `Model.scan(client)` scans a model's items like `client.model(Model).scan()`, next to
  `Model.get` and `Model.query`, and `await instance.create(client)` writes an instance built
  already as a new item (`ItemAlreadyExistsError` when the key exists) and returns it, stored
  and bound. [**breaking**] Fields can no longer be named `scan`: rename the field and keep the
  stored name with `attribute_name="scan"`. mypy now reports wrong field values of
  `Model.create(client, ...)` as `call-overload`.
- `dynamoxy.streams.changes(event, *models, client=None)` turns DynamoDB Streams records (a
  Lambda event, `GetRecords` records or one record) into typed `Change` objects: `event_name`,
  decoded `new` and `old` instances, `key`, `expired` (Time to Live), `sequence_number` and more.
  It skips guard items of unique values and entities it was not given, dispatches by the type
  attribute (records without images by key templates), and raises `StreamRecordError` (an
  `ItemDecodeError` with the record's `sequence_number`) for a record that does not decode. With
  `client=` instances are bound to its repositories and records routed by table. The guide
  "Streams and Lambda" and `examples/stream_handler.py` show a Lambda handler with partial batch
  failures.
- `Repository.from_item(item)` (`client.model(User).from_item(...)`) decodes a stored item from
  elsewhere (a stream image, an export) into an instance bound to the repository, as if read
  through it.
- `.prefetch(pages=1)` on queries and scans requests up to `pages` pages ahead of the page being
  read, so the round trips of long reads overlap with decoding, hydration and the caller's work;
  a read that stops early may have read up to `pages` pages for nothing.

### Changed

- `Model.from_item()` (and `PydanticModel.from_item()`) refuse guard items of unique values and
  items whose type attribute names another model of the table with an `ItemDecodeError` that
  says so, instead of failing on missing fields or decoding another entity's item.
- `dynamoxy.from_wire()` and `dynamoxy.to_wire()` return attributes and map members in the order
  they are given, as boto3's `TypeDeserializer` does, instead of sorted by name, and reuse the
  given `str` objects; they convert in about a third less time.

### Fixed

- A call on a new event loop no longer fails now and then with `RuntimeError: dictionary changed
  size during iteration` on Python 3.12-3.14 while another thread makes its first call on a loop
  of its own.

### Features

- **models:** [**breaking**] Model.scan(client), and instances create themselves with instance.create(client) (#225)
- **streams:** Decode DynamoDB Streams records into models (#228)
- **query:** Prefetch() requests the next pages of a query or scan ahead (#232)

### Bug fixes

- **runtime:** Registering a new event loop no longer races other threads (#233)

### Performance

- **models:** Generate a decoder per model and skip repeated work on writes (#229)
- **binding:** Convert wire items in one pass, and Decimals and service errors faster (#230)
- **runtime:** Convert large results in steps, letting other tasks run in between (#231)

## [0.5.0] - 2026-11-01

### Added

- `Repository.verify_unique()` compares a model's items with its unique guard items in one scan
  (values without a guard, orphaned guards, values several items hold), and
  `Repository.repair_unique()` creates missing guards and deletes or reassigns orphaned ones,
  each on condition that the data is still as scanned. The constraints guide describes the
  migration for adding `unique=True` to a field with stored items.

### Changed

- Building dynamoxy from source (the sdist, or a checkout) needs Rust 1.99 or newer, up from 1.94.
- [**breaking**] `client.transact_get(...)` returns a tuple instead of a list, and type checkers
  know the model of each item for up to six reads: `customer, order = await
  client.transact_get(Get(Customer, ...), Get(Order, ...))` gives `Customer | None` and
  `Order | None` instead of `Any`. Code that unpacks or indexes the result works as before; compare
  it with a tuple, or call `list()` on it to change it.

### Removed

- [**breaking**] `client.repository(User)`, deprecated in 0.4, is gone: call `client.model(User)`,
  which returns the same `Repository`.

### Fixed

- An error with an attribute that does not pickle could not cross process boundaries: the
  `ItemNotFoundError` of a model class defined inside a function (its `.model`), or a
  `UniqueConstraintError` whose `.value` does not pickle, reached the caller of a
  `ProcessPoolExecutor` worker, multiprocessing or a task queue as a `PicklingError`. Pickles of
  dynamoxy's errors now leave such values out (`None`), as they already did for
  `FieldError.value`; copies keep them.
- An application's subclass of a dynamoxy error that takes more arguments than the message could
  not be unpickled (`TypeError: missing 1 required positional argument`), so it never reached the
  caller of a worker process or task queue. Unpickling and copying no longer call an error's
  constructor; they restore its attributes. A value that does not pickle, or does not unpickle,
  is now left out at the finest level that works (one value of a `.key` or `.item` dict, one field
  of a dataclass) instead of as a whole attribute.
- With `RetryPolicy(retry_timeouts=False)`, a write whose attempt timed out or lost its
  connection raised a `TransportError` with `.retryable == True`, although it may have been
  applied: a caller that trusted `.retryable` applied an `increment()` twice. Such a write now
  raises `WriteOutcomeUnknownError` (a `TransportError` that is not retryable) and emits
  `request.outcome_unknown`, and model writes settle it by their write id like any other unknown
  outcome. Reads keep raising a retryable `TransportError`.
- A managed `BatchGetItem` (`batch_get()` of repositories and tables) took time quadratic in the
  number of keys to split them into requests of 100, before any I/O: 10,000 keys spent 0.2 s of
  CPU and 20,000 keys 1.3 s, on the event loop with the in-memory backend. Keys are now moved into
  the requests instead of copied, and 10,000 keys take 6 ms on the in-memory backend.
- pyright (and so VS Code's Pylance) and mypy did not type the constructor or `create()` of a
  `PydanticModel`: `Wallet(wallet_id="w1", owner=3)`, a missing required field or a misspelt one
  passed their checks, though they flag the same mistakes on a plain pydantic model (pyrefly
  caught them). The model metaclass now declares pydantic's `dataclass_transform` itself, which
  checkers do not inherit from a base metaclass. mypy also types the items of
  `client.collection(A, B)` as `A | B` now, not as their common base class.
- `ensure_tables()` accepted an existing index whose projection holds less than the models
  declare (`KEYS_ONLY` or `INCLUDE` where they expect `ALL`, or an `INCLUDE` without an attribute
  they include), so every model read through it later failed with an `ItemDecodeError` naming a
  missing attribute. It now raises `TypeError` naming the index and both projections, before it
  changes that table; an index that projects more than the models declare is still accepted.
- A write that removed or changed a unique value deleted the value's guard item even when another
  item owned it, so when two items held one value (items stored before the field became
  `unique=True`, or written by other tools), deleting or changing one of them silently removed
  the other's protection and a third item could take the value. Guard deletes now require that
  the guard is missing or owned by the written item; otherwise the write raises
  `UniqueConstraintError` ("the stored value's guard item belongs to another item", the guard in
  `.item`) and writes nothing.
- On a free-threaded CPython (3.13t, 3.14t), the extension built from source declared that it
  runs safely without the GIL, which PyO3 0.28 and newer assume unless a module opts out, so
  dynamoxy ran without the GIL although it was never tested that way. The extension now declares
  that it needs the GIL: the interpreter turns the GIL on when it imports dynamoxy, with a
  `RuntimeWarning`, until dynamoxy is tested without it.
- A write whose request never left the process (connection refused, DNS or TLS failure, a
  connect timeout shorter than `timeout`, no file descriptors for the socket) counted as "may
  have been applied": it raised `WriteOutcomeUnknownError`, and increments, `add()` and
  `append()` were not retried, although sending them again is safe. Failures to connect now
  count as sent nothing: every write is retried after them, and when all attempts fail to
  connect the call raises a retryable `TransportError`. `testing.inject_fault()` takes `refuse_connection=True` to simulate them.
- A managed batch (`batch_put()`, `batch_delete()`, `batch_get()`, `BatchWriter.flush()`,
  `table.batch_write()`) whose chunk's request failed after its attempts (throttling with nothing
  processed, a 5xx, a lost connection) failed as a whole with that error and aborted the chunks in
  flight, so the caller could not tell which items were written. A chunk that fails with a
  retryable error is now sent again in the next round while the others go on; an error that is
  not retried (validation, access denied, a missing table) stops the batch once the requests in
  flight finished, and no other chunk is sent. Either way, what is left raises
  `UnprocessedItemsError`: `.unprocessed` lists exactly the items not written or read, and the new
  `.error` (also `__cause__`) holds the request's error, whose `.retryable` it takes. A
  `BatchWriter` flush no longer requeues the writes of a request that failed: its
  `UnprocessedItemsError` reports them. Keys that `BatchGetItem` left for its 16 MB response limit
  are requested again at once, without backoff or a new round.
- Table operations were sent again after an attempt that may have been applied (a timeout, a
  lost connection, a 5xx), and failed on, or repeated, their own earlier attempt: `create_tables()`
  raised `ResourceInUseError` for the table it had just created, `create_backup()` made two
  backups, and `enable_time_to_live()`, `delete_table()`, `add_index()` and `delete_index()`
  failed because the earlier attempt had already done what they asked. After such an attempt, a
  refusal of the next one is now checked against the table: `CreateTable` succeeds when the table
  that exists is the one it creates (same key, key types and indexes), `DeleteTable` when the
  table is gone, `UpdateTable` when the description shows every change of the request, and
  `UpdateTimeToLive` when Time to Live is as it sets it; a refusal the table does not explain
  stands, and when the table cannot be described, or is still changing, the call raises
  `WriteOutcomeUnknownError`. When no later attempt answers (the last attempt was the lost one,
  also with `retry_timeouts=False`), the table is described the same way, and the call raises the
  retryable `TransportError` only when the table shows that nothing was applied. These lookups
  also run after `close()`. `CreateBackup` and the restores are not sent again: they raise
  `WriteOutcomeUnknownError`, which names the backup or the table to look for, and so does a
  `DeleteBackup` whose backup is gone after such an attempt. Tags and point-in-time recovery
  settings are sent again as before: they apply once however often they are sent.
- `Projection.include()` resolves fields of the class body that declares the index when the model's
  schema is built, instead of reading their names at once: `Projection.include(name)` in the same
  class as `name` included the empty attribute name `''` without an error. A field that is never
  declared on a model class now raises `TypeError` saying to pass the field name as a string.

### Features

- **unique:** Verify and repair unique guard items (#210)
- [**breaking**] Remove Client.repository(), deprecated in 0.4 (#222)

### Bug fixes

- **errors:** Errors cross process boundaries when an attribute does not pickle (#160)
- **errors:** Errors unpickle without calling their constructor (#161)
- **retry:** Writes that may have been applied are not retryable without retries of timeouts (#203)
- **typing:** [**breaking**] PydanticModel constructors and create() are typed in pyright and mypy (#209)
- **tables:** Ensure_tables() refuses an index that projects less than the models declare (#208)
- **unique:** Guard deletes keep guards that another item owns (#206)
- **py:** The extension declares that it needs the GIL on free-threaded Python (#212)
- **client:** Writes that never left the process are sent again, not "outcome unknown" (#205)
- **batch:** A failed chunk no longer fails a managed batch as a whole (#214)
- **client:** Table operations settle their own lost attempt instead of failing on it or repeating it (#215)
- **schema:** Projection.include() resolves fields of its own class body (#216)

### Performance

- **batch:** Managed batch_get splits keys in linear time (#204)

### Documentation

- **parity:** DynamoDB's answers of 2026-11-01 match the in-memory backend in every fact (#219)

### Tests

- Run the Python tests in parallel with pytest-xdist (#223)

### Build and CI

- Require Rust 1.99 instead of 1.94 (#159)
- Run the asyncio bridge under uvloop (#218)
- The packaging job keeps its cross-built crates cached and builds an optimized wheel (#220)

## [0.4.0] - 2026-10-31

### Changed

- [**breaking**] `create`, `get` and `query` are model methods now:
  `await User.create(client, user_id="u1", ...)` builds and writes a new item, and
  `await User.get(client, "u1")` and `User.query(client, ...)` read like `client.model(User)`
  ([ADR 0017](docs/adr/0017-models-create-items-with-an-explicit-client.md),
  [ADR 0018](docs/adr/0018-models-read-items-with-an-explicit-client.md)). Fields can no longer
  use these names: rename the field and keep the stored name with `attribute_name="query"`.
- [**breaking**] Pydantic models refuse fields named like the model API (`key`, `to_item`,
  `save`, `get`, ...) with a `TypeError`, as native models do. Pydantic only warned, and the
  field hid the method. Rename such a field and keep its stored name with
  `AttributeName(...)` (and its name in pydantic's input and output with an alias).
- `client.model(User)` returns the same repository on every call (built on first use), so the
  model's classmethods and inline `client.model(User).get(...)` calls cost a dictionary lookup.
- [**breaking**] `None` and empty sets read back as written, not as the field's default
  ([ADR 0019](docs/adr/0019-missing-attributes-read-as-none-or-empty-sets.md)). dynamoxy stores
  both as no attribute, and read a missing attribute as the default: a
  `nickname: Attr[str | None] = field(default="anon")` written as `None` came back as `"anon"`,
  and a set field whose default is `{"member"}`, written empty or emptied by deleting its last
  element, came back as `{"member"}`, so a revoked role was granted again and the next `save()`
  stored it (in pydantic models and documents too). A missing attribute now reads as `None` in
  an `X | None` field and as an empty set in a set field, also in items written before the
  field existed: backfill the default (`await item.update(Model.field.set_if_not_exists(...))`)
  where they need it. A `set[X] | None` field reads an empty set back as `None`. `set(set())` of
  a model field removes the attribute like `set(None)` (it stored a `NULL`, on which later
  `add()` failed), `remove()` and `set(set())` of a set field empty it (they raised
  `ValidationError`), and `== set()` and `!= set()` compare like `== None` and `!= None`.
  Upserts by key no longer give `X | None` and set fields their defaults, which
  `if_not_exists` wrote over an existing item's `None` or empty set: an item they create reads
  `None` or an empty set there unless the actions set it.
- [**breaking**] `unique=True` on a set, list, map or document field is a `TypeError` when the
  model is used: the guard key was the value's text, which has no canonical form for
  collections (a set's depends on the hash seed of the process), so processes computed
  different guards for the same value. A collection stored in a unique `Any` field raises
  `ValueError` before any write. Drop `unique=True` from such fields, or make the value a
  string (`",".join(sorted(tags))`) in a field of its own.
- [**breaking**] `version()` fields hold a random token (`Attr[str]`), new on every write, instead
  of a counter ([ADR 0022](docs/adr/0022-versions-are-random-tokens.md)). A counter started
  again at 1 on a `put()` of an instance that was not loaded, and on creating an item again after
  it was deleted, so an instance loaded before at version 1 passed its check again and
  overwrote both writes (#84); a token never repeats, and such an instance raises
  `VersionConflictError`. Declare version fields `Attr[str]` (`Annotated[str | None, Version()]`
  in pydantic models; other types raise `TypeError`), and compare versions for equality only;
  stored numeric versions are not read. Updates set the new token instead of adding 1, and the
  operations of a transaction with an idempotency token derive their tokens from it, so that the
  transaction planned again with the token is the same request.

### Deprecated

- `client.repository(User)` is now `client.model(User)`, which returns the same `Repository`: the
  old name read like the repository pattern of an application. `client.repository()` still
  works, warns with a `DeprecationWarning` (type checkers flag it too) and will be removed in
  0.5. `dynamoxy.Repository` keeps its name, as the base class of domain repositories.

### Fixed

- Writes through a loaded instance could change another item. `update()`, `delete()`,
  transactions and batch deletes of an instance whose key field changed since it was loaded
  (`order.customer_id = "c2"`) wrote the item of the new key, where `save()` and `put()` raise
  `ValueError`; they now raise it too, and `refresh()` reloads the item the instance was loaded
  from. Updates of a field that a key template uses (`Customer.customer_id.set("c2")` with
  `pk="CUSTOMER#{customer_id}"`) were accepted and left the item's key and fields disagreeing,
  so the instance's later writes went to another item: they now raise `ValueError` like
  updates of the key itself.
- Instances shared a mutable default given with `default=` (`field(default=[])`, a document
  instance, or a pydantic model's default model): appending to one instance's list, or changing
  one instance's document, changed it for every instance created or read later. Each instance
  now gets its own copy, as in pydantic.
- Projected reads without `limit()` lost the key attributes that dynamoxy needs on the client.
  `where()` on a templated sort key of a model without an entity type
  (`players.query(index=Player.by_rank, board="global").where(Player.rank >= "SCORE#0050")`)
  returned no rows with `.project(...)`, because the sort key prefix that `where()` replaced is
  checked on each item; and `.project(...).hydrate()` failed with `ValidationException`, because
  the entries lacked the table key. Such reads now ask for the key attributes too, and the
  dicts still hold only what was projected.
- Deeply nested input crashed the whole process with a stack overflow (`SIGSEGV`) instead of
  raising an error: values with thousands of nested lists or maps, or that contain themselves
  (`item["self"] = item`), in items, expression values, `to_wire()` and PartiQL parameters; a
  crafted pagination cursor passed to `after()`; and PartiQL statements or expressions with a
  few thousand nested parentheses, which crashed AWS clients too, since dynamoxy parses
  statements and update expressions to decide whether a retry is safe. Values nested more than
  32 levels deep (DynamoDB's limit) now raise `ValidationError` before any request, and the
  in-memory DynamoDB refuses expressions and statements nested more than 100 levels deep, and
  statements longer than DynamoDB's 8,192 characters, with a `ValidationException`.
- A character outside ASCII in an expression (`größe > :v`, or a non-breaking space pasted into
  `a = :v`) panicked the expression lexer: calls raised an internal error, and
  `dynamoxy._core._apply_update()` a `PanicException`, which `except Exception` does not catch.
  AWS clients failed the same way before sending an `UpdateItem`, whose expression dynamoxy
  parses to decide whether a retry is safe. Such expressions are now syntax errors
  (`ValidationException`), and AWS clients send them to DynamoDB.
- A write whose retries ran out after an attempt that may have been applied raised the last
  attempt's error, a `ThrottlingError` or `InternalServerError` that says it is retryable, so
  the write ids never settled it: `create()` raised `ThrottlingError` for an item it had stored,
  and the application's retry then raised `ItemAlreadyExistsError`; a transaction that was
  applied raised `TransactionInProgressError`, and repeating it applied it twice. A 5xx on the
  last attempt of an increment did the same, where one on an earlier attempt raised
  `WriteOutcomeUnknownError`. Such writes now raise `WriteOutcomeUnknownError` (model writes
  settle it by their write id), also with a single attempt. Reads still raise the last error.
- `close()` refused the retries of calls in progress, so a write whose first attempt may have
  been applied raised `ShutdownError`, as if nothing had happened. Calls in progress now finish,
  retries included, as the core documented; new calls are refused.
- Items stored before their model had a `version()` field could never be saved: `save()` of such
  a loaded instance (version `None`) required that the item did not exist, like a new instance,
  and raised an unexplained `ConditionalCheckFailedError`, also in transactions. It now requires
  that the item still has no version, stores its first version, and raises `VersionConflictError` when
  another writer saved or deleted the item meanwhile.
- A member of a `(str, Enum)` or `(int, Enum)` (the mixins that predate `StrEnum` and `IntEnum`)
  in a `str`, `int` or `Literal` field was stored as its value (`"book"`), but keys, templates
  and unique guards rendered its `str()` (`"Kind.BOOK"`): the item got the key
  `KIND#Kind.BOOK#s1`, so reads by the value missed it and `save()` of the loaded instance
  raised `ValueError` (key changed), and a unique value written as `"book"` was not taken. Such
  fields now hold the plain value.
- `first()`, `exists()`, `limit()` and the iteration of reads with an entity type, unique
  attributes or a `where()` on a templated sort key raised `OverflowError` once about 16 pages
  in a row held only items that dynamoxy's own filters remove (16 MB of other entities, in a
  shared table): each such page made the next request ask for four times as many items, without
  a bound. Requests now ask for at most 1,048,576 items, more than a 1 MB page holds.
- dynamoxy's errors could not cross process boundaries. The native ones (`ValidationError`,
  `ConditionalCheckFailedError`, `ThrottlingError`, ...) named `_core` as their module, so
  pickling one failed with `PicklingError`: an error raised in a `ProcessPoolExecutor` worker,
  multiprocessing or a task queue reached the caller as a `PicklingError` (or broke the pool),
  and `except dynamoxy.ConditionalCheckFailedError` never matched. `UnprocessedItemsError` could
  not be unpickled. They now name `dynamoxy.errors`, where they are documented, and pickle with
  their attributes; tracebacks show `dynamoxy.errors.AccessDeniedError` like those of the
  Python-defined errors (`dynamoxy.errors.ItemAlreadyExistsError`), not `_core.AccessDeniedError`.
- A field with a codec of its own refused `None` although its annotation allowed it:
  `Attr[datetime | None] = field(default=None, codec=DateTimeCodec("iso_z"))` and
  `Attr[dict[str, Any] | None] = field(default=None, codec=JsonCodec())` failed on construction
  with their own default ("must not be None"), and so did `Literal["on", "off", None]`; a
  pydantic `Annotated[datetime | None, UseCodec(...)] = None` validated, but `create()` and
  `save()` raised "is required". Such fields are optional now, as `X | None` fields are: `None`
  is not stored (the codec never sees it), a missing attribute reads as `None`, and `remove()`
  works. A key field annotated `X | None` raises `TypeError` with a codec too ("key attributes
  cannot be optional"), as it did without one.
- The in-memory DynamoDB ran PartiQL transactions (`execute_transaction()`) that named an item
  more than once, and lost writes: each statement saw the item as it was before the transaction,
  so of `UPDATE ... SET a = 1` and `UPDATE ... SET b = 2` on one item only the second took
  effect, and an `INSERT` and a `DELETE` of one item left it stored. Such transactions, of reads
  too, now raise `ValidationError` ("Transaction request cannot include multiple operations on
  one item"), as on DynamoDB and as `TransactWriteItems` and `TransactGetItems` do.
- An update that set several elements past the end of a list, not in the order of their indexes
  (`Player.history[4].set("b"), Player.history[3].set("a")`, or `SET l[4] = :b, l[3] = :a`),
  appended them in the order of the actions: on `["x", "y", "z"]` the in-memory backend stored
  `["x", "y", "z", "a"]` and lost `b`, where DynamoDB sets list elements in order of their index
  and stores `["x", "y", "z", "a", "b"]`. Instances updated in a transaction are refreshed with
  the same evaluator, so on AWS too they could differ from the stored item. List elements are
  now set in order of their index.
- The in-memory DynamoDB answered reads of a local index from its entries alone when a
  projection named attributes the index does not hold, where DynamoDB reads them from the
  table: `client.model(Note).query(index="by_kind", owner="ada").project("body", "kind")`
  returned `[{"kind": "todo"}]`, without the body, and PartiQL `SELECT`s of such attributes
  did the same. Reads that did fetch the items (`Select=ALL_ATTRIBUTES`, which model reads of
  such indexes send) counted only the entries towards the 1 MB of a page and the read units:
  ten items of 300 KB came back in one page for 1 read unit. Such reads now fetch the items,
  count each, rounded up to 4 KB, towards the page, and charge a read of each to the table, as
  DynamoDB does.
- Reads by key and index queries skipped the field's validators and constraints, which writes
  run, so a validator that normalizes made items unreachable: with
  `email = field(unique=True, validators=(str.lower,))` and `GlobalIndex(partition_key=email)`,
  `query(index=User.by_email, email="Ada@Example.com")` returned nothing for the item stored with
  `ada@example.com`, and `get("Ada")` missed the item whose partition key a validator stored as
  `"ada"`. Key values given to `get()`, `exists()`, `batch_get()`, `query()` (table and index
  keys), collection queries, `Model.key()`, `Get()` and writes by key are now validated like
  stored values. A value the field refuses raises `ValueError` before any request, where such
  reads found nothing (an item whose key predates the rule is still read with a stored key:
  `batch_get([{"user_id": ...}])`), and so does `None`, which templated keys sent to DynamoDB.
  Stored keys, which `batch_get()`, `update()`, `delete()` and transactions take, are used as
  they are, and conditions compare with the value as given. Pydantic models run the field's
  pydantic validators on them (see below).
- Fields that a subclass inherits encoded expression values in the `datetime_format` of the
  class that declared them, while the subclass stored them in its own. With an abstract
  `Timestamped` declaring `seen_at` and `Article(Timestamped, datetime_format="iso_z")`,
  `filter(Article.seen_at == at)` compared `...+00:00` with the stored `...Z` and found nothing,
  conditions on writes failed, and `update(Article.seen_at.set(at))` stored `...+00:00` among
  `...Z` values (text among numbers with an epoch format). Transactions took the declaring class
  as the model of updates by key (`TypeError: Timestamped is not stored in a table`), and
  assigning or comparing such a field raised `TypeError` when the base class's key template
  names a field of the subclass. A subclass now has attributes of its own for the fields it
  inherits; those of the base class keep its format. So `add()`, `increment()` and `decrement()`
  of an instance refuse the attribute of a sibling class, as they did for pydantic models: with
  `Page` and `Post` both inheriting `views`, `post.increment(Page.views)` raises `TypeError`,
  which now names the attribute to use (`Post.views`).
- Deletes of models with unique attributes ignored their `condition=` when no item was stored:
  `delete(key, condition=...)` returned `None`, and `tx.delete(...)` was left out of the
  transaction, so a delete used as the guard of a transaction let the rest commit. As for other
  models, the condition now applies to the missing item, as in DynamoDB: one that does not hold
  for it raises `ConditionalCheckFailedError` or cancels the transaction. A delete of a missing
  item, with or without a condition, now also runs its `after_delete` hooks and leaves the
  instance unloaded, as for other models.
- Deletes and updates of loaded instances of unversioned models with unique attributes raised an
  unexplained `ConditionalCheckFailedError` ("the condition of delete failed", without a
  condition) when another writer had changed a unique value since the instance was loaded, and
  `delete()` failed the same way when another writer had deleted the item, where other models
  return `None`. Like `put()`, they now read the stored item and write again: `update()` moves
  the guards of the values stored now, and `delete()` deletes the item with them or returns
  `None`. In transactions, which cannot read again, and for upserts, which planned again after a
  delete elsewhere would create the item without the unique values their actions do not set, the
  error says to `refresh()` the instance and retry. `delete()` of an instance without unique
  values set whose item another writer had deleted returned the item as loaded instead of
  `None`.
- A `PydanticModel` that subclasses another `PydanticModel` (an abstract base with shared
  fields) got the base's attribute paths as the defaults of the fields it inherits: required
  inherited fields became optional, `create()` raised `ValidationError` ("expected int, got
  FieldPath") for a field with a default, `to_item()` returned the paths as values, and items
  without an inherited attribute could not be read. Subclasses now inherit the fields with their
  defaults and required state, as in pydantic, and redeclaring an inherited field no longer
  warns that it "shadows an attribute in parent".
- `contains()` on a model field that holds a list or set of values with a codec
  (`list[datetime]`, `list[date]`, `set[UUID]`, `list[timedelta]`, a list of plain `Enum`
  members or of documents) put the value into the expression unencoded, so every filter or
  condition with it raised `ValidationError` ("cannot store a value of type datetime") before
  any request. The value is now validated and encoded as the field stores its elements, as
  comparisons already were.
- Large sets were slow to write, and stalled the event loop while they converted. Converting a
  number set to DynamoDB's format took time quadratic in its size, with the GIL held on the event
  loop's thread: `set(range(60_000))`, an item of about 210 KB that DynamoDB accepts, took 3 s,
  during which no other task or thread ran. The in-memory DynamoDB's duplicate check, set
  comparisons and `ADD`/`DELETE` of set elements were quadratic too (a put of that set took
  10 s). All of them now take linear time (13 ms for the conversion, 40 ms for the put).
- `batch_write_item` and `transact_write_items` of `client.call(...)` dropped the item
  collection metrics that `return_item_collection_metrics=True` asks for: the core requested and
  parsed them, and the in-memory DynamoDB computed them, but the outputs left them out. They now
  return `item_collection_metrics`, a list of metrics per table (empty when not asked for), as
  `put_item`, `update_item` and `delete_item` return theirs.
- The in-memory DynamoDB applied part of an `UpdateTable` or `TagResource` request that it then
  refused, where DynamoDB applies nothing: `UpdateTable` set the billing mode, and created and
  backfilled a new global index, before it found an error later in the request (a stream that
  is already enabled, an index that does not exist). `billing_mode=PROVISIONED` without
  throughput left the table provisioned without capacity, so that every later `UpdateTable`
  failed, even one that only turns on deletion protection. `TagResource` added the tags before
  it refused the request for going over 50 tags. Both now validate the whole request first.
- PartiQL `SELECT` pages of the in-memory DynamoDB continued at a position in the list of
  results (`NextToken` was an offset), not after the last item the page read: with `Limit=2`,
  deleting the two rows of the first page made the next page skip two rows, and inserting rows
  before the position repeated rows, so a "select a page, delete it, continue" cleanup loop
  missed items. `NextToken` now stands for the key of the last item the page evaluated, which
  pages also return as `last_evaluated_key`, as DynamoDB's do.
- Client options that pass validation failed later. `RetryPolicy(base_delay=timedelta(...))`
  raised `TypeError`, and with both delays as `timedelta` every client using the policy failed
  to connect with `ConfigurationError`, although durations accept `timedelta`: the policy now
  stores them as float seconds. `max_attempts=2.5`, `batch_concurrency=2.5` (and `bool` or `str`
  counts) were accepted and failed at the first call; counts must now be `int`s, and
  `Client(retry=...)` a `RetryPolicy`, or the constructor raises `TypeError`. Huge but finite
  durations (`timeout=1e20`, `RetryPolicy(base_delay=1e300, max_delay=1e300)`,
  `wait_until_active(timeout=1e19)`) panicked in the core (`internal error: a dynamoxy task
  panicked`); durations longer than about 31 years now mean no limit. `wait_until_active()` and
  `wait_until_deleted()` take a `timedelta` too.
- `close()` closed the client before the async hooks it waited for had finished, so a hook could
  not use the client: an `operation.failed` hook that awaited something and then wrote an audit
  item got `ShutdownError` (reported as `hook.failed`), and the item was never written. It now
  waits for the hooks of the current event loop first. An async hook that called
  `await client.close()` waited for itself and never finished, and a hook still pending on
  another (closed) event loop made `close()` raise `ValueError: The future belongs to a
  different loop` after it had closed the core: `close()` and `events.drain()` now leave out the
  calling task and hooks of other event loops.
- `ensure_tables()` compared the names of key attributes only, although it promises a
  `TypeError` when a table's key differs from the models: a table created with a number
  partition key and a string sort key passed for a model with a string partition key and a
  number sort key, and every later write failed with "Type mismatch for key". It now compares the
  types of the table's and its indexes' key attributes too. Concurrent `create_tables(...,
  exist_ok=True)` or `ensure_tables()` calls (replicas or pytest-xdist workers starting
  together) raised `ResourceInUseError` when another one created the table between the
  existence check and `CreateTable`; they now treat it as an existing table.
- `count()` of a projected read always failed: it dropped the projection but sent its attribute
  names, so `Note.query(client, user_id="u1").project(Note.text).count()` raised
  `ValidationException` ("Value provided in ExpressionAttributeNames unused in expressions"), for
  table reads too. `scan().after(cursor).segments(n).count()` applied one segment's cursor to
  every segment and returned a wrong number; it now raises `TypeError`, as iterating it does.
  `query()` and `count()` refused sort keys that repeat a field of the partition key: with
  `pk="ORG#{org_id}"` and `sk="MEMBER#{org_id}#{user_id}"`,
  `Membership.query(client, org_id="o1", user_id="u1")` raised `ValueError: unexpected arguments
  user_id` (index keys such as `"STATUS#{status}"` and `"{status}#{placed_at}"` too), where
  `get()` worked; they now select the sort key.
- Key templates rendered `Decimal` values of union and `Any` fields as given: with
  `amount: Attr[Decimal | str]` and `sk="PRICE#{amount}"`, `Decimal("1.50")` wrote
  `PRICE#1.50`, the instance read back rendered `PRICE#1.5`, and its `save()` raised "key
  changed". They now render numbers of such fields as the field reads them back, like `Decimal`
  fields ([ADR 0013](docs/adr/0013-stored-forms-read-back-as-written.md)), so an `int | float`
  field renders `2.0` as `2`. Items written before under a non-canonical number keep that key:
  move them as ADR 0013 describes. A `Literal` of a plain `Enum`'s members
  (`Literal[Color.RED]`) passed validation and failed to write: it now stores the member's value
  and reads back the member, and a member whose value DynamoDB cannot store is a `TypeError`
  when the model is declared. `int` fields raised `OverflowError` for `Decimal("Infinity")` and
  `decimal.InvalidOperation` for `Decimal("sNaN")`, instead of a `ValidationError`.
- Removing a middleware while a call ran skipped the next one for that call: a one-shot
  middleware that called its `remove()` and then `call_next` kept the next registered
  middleware (a guard, say) from running, and a `remove()` from another task changed calls in
  flight. A call now runs the middleware registered when it starts. Only 1024 events of a call
  reached hooks before it returned, although the guides promise all of them: the rest waited
  for the next call or the event task, and `testing.capture_events()` missed them (a put
  throttled 600 times captured 1024 of its 1200 request events); now all of them do.
  `LoggingConfig.levels` used the first matching pattern in the mapping's order, so
  `{"request.*": "debug", "request.gave_up": "error"}` logged `request.gave_up` at DEBUG: an
  exact kind now wins over globs, and the longest matching glob over shorter ones.
  `from dynamoxy import *` raised `ImportError` without pydantic installed, as `__all__` listed
  `PydanticModel`; it is now listed only when pydantic is installed.
- Pydantic models that pydantic accepts failed in dynamoxy: with
  `model_config = ConfigDict(use_enum_values=True)`, writes raised `AttributeError: 'str'
  object has no attribute 'value'`; a field that names a class declared later in the module
  (`shipping: Address | None`) made `create_tables()` and writes raise `TypeError: cannot store
  ... ForwardRef(...)`, as dynamoxy read the fields before pydantic had rebuilt the model;
  nested `RootModel` fields were written as `{"root": [...]}`, and reading them raised
  `ItemDecodeError`; and a `default_factory` that takes the validated data (pydantic 2.10 and
  later) raised `TypeError` when an item without that attribute was read. Enum fields now take
  the members' values, dynamoxy resolves forward references when it first needs the fields
  (an undefined name raises a `TypeError` that names it), `RootModel` fields are stored as their
  root value, and such factories get the data (upserts by key pass the key's fields and the
  values the update sets).
- Unique guards could get out of step with their items. An upsert that set a unique value and
  found no item did not require that the item was still missing: when another writer created it
  between the read and the write, the upsert overwrote its value and never deleted its guard,
  so the value stayed taken forever. An upsert that read the item to render a derived attribute
  (`Player.score.add(1)` with `rank="SCORE#{score:08d}"`) wrote a rank of the missing item's
  values over the created item's (score 6, rank `SCORE#00000001`). Such upserts now require
  that the item is still missing, and read it again and write once more when another writer
  created it (a transaction cancels and says to retry). A unique `float` field of an instance
  read back could not be written: the plan compared the stored `Decimal("0.1")` with `0.1` and
  deleted and put the same guard item, which DynamoDB refuses, so `save()`, `put()` and
  `update(latitude.set(0.1))` failed with the value unchanged.
- `commit()` could raise after DynamoDB had applied the transaction. Updated instances are
  refreshed by evaluating the update on the item as it was loaded, and for an unversioned item
  that another writer changed since (a `list_append` to a list the instance read as missing)
  that evaluation failed, so `commit()` raised the `ValidationError` that normally means "not
  applied", and a caller who retried applied the change twice. Such instances are now refreshed
  from the item as stored now, and if it cannot be read, forget their stored copy, without an
  error. The guides now say what a `client.batch_writer()` block that raises does: it writes
  nothing more, and keeps what is queued in the writer for `flush()`.
- Operation records and metrics miscounted. `client.metrics()` counted the capacity of PartiQL
  writes as reads (three `INSERT`s showed 3 read units and no write units), and both it and
  `collect()` counted capacity that DynamoDB reports without a read/write split by operation
  only: PartiQL statements now count as reads for `SELECT` and as writes otherwise. Failed calls
  lost their throttles: a `GetItem` throttled on every attempt recorded 0 throttles in
  `collect()`, `dynamoxy.request.throttles` and the span's `dynamoxy.throttles`; errors of a call
  now carry `.throttles` and `.requests` as well as `.attempts`. `collect().summary()["retries"]`
  counted the requests of managed batches as retries (a 60-item `batch_write` without
  throttling reported 2): a single call now sends one request however many attempts it takes
  (`OperationRecord.requests` and `summary()["requests"]` were its attempts), and retries are
  the attempts beyond the first of each request. A managed batch that ended in
  `UnprocessedItemsError` was recorded as a success, with `operation.succeeded` and an unset span
  status; it is now a failure (and counts only the items it wrote). And
  `db.client.response.returned_rows` recorded the items that writes wrote, for an instrument of
  "Items returned": it now records reads only.
- The in-memory DynamoDB's test helpers differed from DynamoDB. `testing.purge_expired()`
  deleted items whose TTL is more than five years in the past (a TTL of `0`, or of ten years
  ago), which DynamoDB never considers for expiry; it now leaves them. `inject_fault(table=...)`
  only looked at the first table of a call, so a fault for `bbb` never fired for a
  `BatchWriteItem` or transaction that writes `aaa` and `bbb`, nor for `SELECT * FROM bbb`
  (it stayed pending and fired on a later call), and `unprocessed=True` for `aaa` returned both
  tables' requests unprocessed: a fault now matches any table of a call, and returns only its
  table's requests unprocessed. A `TransactWriteItems` replayed with the same client request
  token reported no consumed capacity; it now reports what DynamoDB bills a replay, a
  transactional read of the items the first call wrote.
- The in-memory DynamoDB accepted queries and writes that DynamoDB refuses. A key condition with
  an empty string or binary value (`pk = :p` with `""`) returned nothing instead of raising
  `ValidationError` ("The AttributeValue for a key attribute cannot contain an empty string
  value. Key: pk"). A query's `ExclusiveStartKey` was checked only for the table key: an index
  start key with a number for a string key, or with an extra attribute, restarted at the first
  item, and start keys in another partition or outside the sort key condition were accepted;
  they now fail with DynamoDB's messages ("The provided starting key is invalid", "... is
  outside query boundaries based on provided conditions", "... does not match the range key
  predicate", ...), as captured against DynamoDB by dynoxide-rs, and an index scan names the
  index of a start key of the wrong type. Secondary index key values had no size limit (a
  3,000-byte global index partition key was accepted): they now have the 2,048- and 1,024-byte
  limits of table keys. `TransactWriteItems` counted only `Put` items towards its 4 MB limit, so
  eleven updates that store 390 KB items each were accepted; updates now count with the item
  they store.
- Smaller binding and AWS adapter issues. The native module's functions took only `dict`s where
  its type stubs promise any mapping: a `MappingProxyType` or `UserDict` as
  `expression_attribute_names`/`expression_attribute_values`, `request_items`, `tags`, or the
  item of `from_wire()` and `value_from_wire()` raised `TypeError`; they now take any mapping,
  and PartiQL `parameters` given as a `str` raise `TypeError` instead of being split into
  characters. The typed wire format accepted invalid input: `"===="`, `"A==="` and `"AA==AAAA"`
  read as zero bytes, `{"NULL": false}` as `None` and `{"SS": []}` as an empty set, while
  `{"N": 5}`, `{"BOOL": 1}` and non-`str` names raised `TypeError`; they now raise
  `ValidationError`, with DynamoDB's wording where it has one. A lone surrogate in text raised
  `UnicodeEncodeError`, an `int` of more than 4,300 digits Python's `ValueError`, and an `int`
  subclass with its own `__str__` failed above 2**63; they are now a `ValidationError` and the
  number. In-memory calls could not be awaited with `yield from call.__await__()` in
  `types.coroutine` code (their awaitable had no `__iter__`). A wake-up write of the event loop
  bridge that failed with anything but a full buffer left later calls undelivered; it is now
  retried. Table statuses the AWS SDK adds later (and `REPLICATION_NOT_AUTHORIZED`) read as
  `ACTIVE`, and index statuses it adds later as no status, so waiters took such tables for
  ready; they now read as `UNKNOWN` (or their name).
- Expressions that `&`, `|` and `~` built from a hand-written `dynamoxy.condition(...)` wrapped
  it in redundant parentheses (`(#a0 = :v0) AND ((#a1 > :v1))`), which DynamoDB refuses with
  "The expression has redundant parentheses"; the in-memory DynamoDB accepted them. Hand-written
  conditions now compile without parentheses of their own.
- The in-memory DynamoDB handled PartiQL and expressions differently from DynamoDB, as captured
  against DynamoDB by dynoxide-rs. It now refuses a `BatchExecuteStatement` that mixes reads and
  writes or names an item twice; `RETURNING` in `ExecuteTransaction`; an `UPDATE` or `DELETE`
  that gives a key attribute two values; `DELETE ... RETURNING ALL NEW *`; writes to an index
  (`INSERT INTO "t"."i"`); an `UPDATE` without `SET` or `REMOVE`; `exists()`, which DynamoDB's
  PartiQL does not have (it now has `attribute_exists()` and `attribute_not_exists()`); `Limit=0`;
  `ExecuteTransaction` tokens longer than 36 characters; `set_add(b, ...)` assigned to another
  attribute, and `set_add(n, 5)` of a value that is not a set, which added a number; expressions
  with more than 300 operators; redundant parentheses; empty attribute names (in items, maps and
  `ExpressionAttributeNames`); and `contains(a, a)`. It parses negative numbers after keywords
  (`n BETWEEN -5 AND 5`). `ReturnValuesOnConditionCheckFailure=ALL_OLD` returns the stored item in
  batches and transactions. Mixed transactions, unkeyed transaction and batch reads, batch reads
  of missing tables, the hash key size ("of2048 bytes"), updates over 400 KB and empty index key
  values set by updates have DynamoDB's messages. PartiQL reads report capacity in the requested
  detail, a `DELETE` of a missing item costs a write, batch reads and read transactions report
  their reads, and transactions double the table's write units but not the indexes'. The
  expression checks of the test suite (`_core._check_expressions`) validate update paths too.
- PartiQL `SELECT`s of an index in the in-memory DynamoDB returned rows where DynamoDB refuses
  them, as captured against DynamoDB by dynoxide-rs: a projection of a global index that names
  attributes it does not hold ("Global secondary index i does not project [a]"), and a `WHERE`
  clause keyed on the index's partition key that filters on them, of either kind ("Secondary
  index i does not project one or more filter attributes: [a]"). Both are now refused. An
  unkeyed `WHERE` clause still scans the index and matches nothing on such attributes.
- Loaded instances whose key another writer stored in a form that decodes to the same values but
  that dynamoxy does not write (an upper-case UUID, a date as `20260102`, also inside a key
  template) rendered the canonical form, which addresses no item: `save()`, `delete()` and
  `update()` through them raised "the key of this instance changed", and `primary_key()`
  returned a key of no item, and an immutable value stored that way made `save()` raise "is
  immutable". Writes through a loaded instance (batches and transactions included) and its
  `primary_key()` now use the key as stored, as ADR 0015 says, and keep such immutable values.
- A repository stored instances of its model's subclasses as its own model:
  `client.model(Member).create(Admin(...))` wrote `_type: "Member"` and dropped the subclass's
  fields, and a `Member` read by key of an `Admin` item decoded it as a `Member`, whose `save()`
  rewrote its type attribute, so that `Admin` queries no longer found it. Writes through a
  repository now raise `TypeError` for instances of subclasses (write them through
  `client.model(Admin)`), and its reads raise `ItemDecodeError` for items whose type attribute
  names another model of the table (entity names no model declares still decode); upserts set the
  type attribute only on items without one, so they no longer re-type another model's item. A
  field typed as a native document refuses instances of the document's subclasses, whose fields it
  dropped.
- Saves by an older version of an application erased the keys a newer one added to documents
  (`address.zip_code`): writes of loaded instances kept the item's undeclared top-level
  attributes only, although the usage guide said older versions do not erase what a newer one
  wrote. A document read from an item (native, a model used as a document, or pydantic) now
  writes back the map keys no field declares, also in lists and maps of documents and in update
  values; a document the application builds replaces the map (ADR 0020).
- Pydantic models checked the key values of reads and writes by key, and the values `update()`
  sets, against the field's type only: a key that a validator normalizes
  (`AfterValidator(str.lower)`, a `@field_validator`) found no item, and an update wrote values
  that `Field` constraints refuse, then raised `ItemDecodeError` after the write. Such values now
  run the field's pydantic validation before any I/O: its type, constraints, `Annotated`
  validators and `@field_validator`s, under the model's config. Validators that take a
  `ValidationInfo` (they may read other fields) and model validators still run on instances
  only.
- Updates rendered derived (templated) attributes from the wrong item. An instance that was not
  loaded, used as an update target, had its own values taken for the stored ones:
  `players.update(Player(player_id="p1", name="Ada"), Player.score.add(10))` of a stored score of
  5 stored a score of 15 and a rank of `SCORE#00000010`. Updates by key read the item, and updates
  of loaded instances without a version used the item they were loaded with, but neither required
  it unchanged, so another writer's change in between left the attribute behind (score 26, rank
  `SCORE#00000025`), also for versioned models updated by key. Such updates now read the item
  first and require that the fields the attribute is rendered from are unchanged; when another
  writer changed them, `update()` reads the item again and renders it from that.
- `table.update_settings(billing=Billing.provisioned(...))` of an on-demand table sent capacity
  for the table only, although DynamoDB needs it for every global index too; it now gives each
  global index the table's capacity. `ensure_tables(wait=False)` added a second missing index
  while DynamoDB was still creating the first (also when an earlier call's waiter had given up
  during a long backfill), and `create_tables`/`ensure_tables(wait=False)` enabled Time to Live
  on a table DynamoDB was still creating: each step now waits for the one before it, and Time to
  Live is enabled before indexes are added, so that it does not wait for their backfills.
- Type checkers typed `dynamoxy.errors.AccessDeniedError` as `Any` after a plain
  `import dynamoxy` (Pylance and pyright resolved `dynamoxy.errors` and `dynamoxy.events` through
  the package's `__getattr__`), and every misspelled name of the package too. The public
  submodules are now attributes of the package with their types, and type checkers report names
  the package does not define.
- Reads of an index that name attributes it does not hold passed in tests and failed against
  DynamoDB, which refuses a query filter on them, for local indexes too and also when the query
  reads the items from the table, and a projection of a global index naming them
  ([ADR 0021](docs/adr/0021-index-reads-follow-dynamodbs-refusals.md), measured against DynamoDB).
  The in-memory backend now refuses them with DynamoDB's messages, and its scan filters see the
  index entries (where such attributes never match) unless the scan reads the items from the
  table. Model queries raise `ValueError` before any request for a filter of a
  `KEYS_ONLY`/`INCLUDE` local index on an attribute it does not hold (filter the hydrated items in
  Python instead), and model reads for `.project(...)` of such a global index naming one, unless
  the query adds `.hydrate()`, which now reads the index for the keys only.
  Queries of an index that does not hold the type attribute (created by other tools or by
  dynamoxy 0.2) fail in DynamoDB: create the index again with it.
- The in-memory backend accepted table changes DynamoDB refuses (measured against DynamoDB):
  switching a table with global indexes to provisioned billing without capacity for them, adding
  an index without capacity to a provisioned table, giving an index capacity on an on-demand
  table, and changing a table, or adding an index, while DynamoDB is still creating the table or
  another index (and, following DynamoDB's message, deleting an index then). It now refuses them with DynamoDB's errors, drops the indexes'
  capacity on a switch back to on-demand, and a new table or index reads `CREATING` in the first
  `DescribeTable` after it and `ACTIVE` from the next on (the waiter polls it without sleeping),
  so tests catch a missing wait. `table.add_index()` without `billing=`
  gives an index added to a provisioned table the table's capacity (DynamoDB refused it).
  `ensure_tables()` described the Time to Live of a table another process was still creating,
  which DynamoDB refuses ("Cannot describe time to live while table is in CREATING state"): it
  waits for the table first, and the in-memory backend refuses it too.
- The in-memory backend accepted expressions DynamoDB refuses (measured against DynamoDB):
  placeholders (`#name`, `:value`) longer than 255 bytes or with characters other than ASCII
  letters, digits and `_` (`#a-b` was reported as undefined or unused), attribute names of 64 KB
  or more in items and through placeholders, and `attribute_type(a, b)` with a path as the type.
  It now refuses them with DynamoDB's messages, cancels a read-only `ExecuteTransaction` of a
  missing table with reason `ResourceNotFound` (it raised `ResourceNotFoundException`), and puts
  the expression errors of `PutItem`, `UpdateItem` and `DeleteItem` and the attribute names they
  refuse in DynamoDB's `1 validation error detected: ` envelope.
- The in-memory backend accepted an item that fits 400 KB alone but not together with its
  entries in the table's local indexes, which DynamoDB refuses (measured against DynamoDB):
  `PutItem` and `UpdateItem` raise its `ValidationError`, and a transaction cancels with it as
  the reason. It also refuses a `TransactGetItems` that would return more than 4 MB ("Payload in
  response is too large."), and refuses a `TransactWriteItems` over 4 MB with DynamoDB's message
  ("Transaction payload size cannot exceed 4MB. Payload Size: ..."), counting the payload as
  DynamoDB does: a put's item, an update's key and request charge, a delete's and a check's key,
  and their conditions. A standalone `UpdateItem` is
  held to 400 KB by that charge before the item is read, and item collection metrics report
  whole gigabytes (`[0.0, 1.0]` for a small collection) as DynamoDB does, instead of the exact
  fraction.
- A PartiQL `INSERT` of an item that exists raised a plain `ServiceError` against LocalStack,
  whose DynamoDB Local sends the code `DuplicateItem` instead of `DuplicateItemException`: both
  raise `DuplicateItemError` now. dynamoxy's end-to-end tests pass against LocalStack too
  (`docs/parity`).

### Security

- The native extension bundles rustls 0.23.46 and rustls-webpki 0.103.16. rustls 0.23.46 fixes
  GHSA-h2v8-394m-p7vv, GHSA-c8m5-c952-6cm4, GHSA-w44r-93j7-qv28 and GHSA-vp88-798v-h67f. The
  extension no longer contains the AWS SDK's legacy HTTP client, which dynamoxy never used, or
  its rustls 0.21 and rustls-webpki 0.101, which get no fixes for these advisories or for
  GHSA-82j2-j2ch-gfr8, GHSA-xgp8-3hg3-c2mh and GHSA-965h-392x-2mh5.

### Features

- **client:** Client.model(User) replaces the deprecated client.repository(User) (#55)
- **models:** [**breaking**] Model.create(client, ...) builds and writes a new item in one call (#56)
- **models:** [**breaking**] Model.get(client, ...) and Model.query(client, ...) read items (#58)

### Bug fixes

- **deps:** Update rustls and drop the AWS SDK's legacy TLS client (#57)
- **repository:** Writes through a loaded instance never reach another item (#61)
- **models:** Instances no longer share a mutable default (#62)
- **query:** Projections keep what where() and hydrate() need without a limit (#63)
- **core:** Deeply nested input raises an error instead of crashing the process (#64)
- **expressions:** Characters outside ASCII are syntax errors, not panics (#65)
- **client:** Writes whose retries run out after an uncertain attempt are unknown (#67)
- **repository:** Items stored before the model had a version can be saved (#68)
- **models:** Members of mixin enums are the plain values of str and int fields (#69)
- **query:** Requests of growing reads ask for at most a page's worth of items (#70)
- **errors:** Errors pickle, so they cross process boundaries (#72)
- **models:** Optional fields stay optional with a codec of their own (#105)
- **memory:** PartiQL transactions that name an item twice are refused (#104)
- **expressions:** List elements set past the end append in order of their index (#103)
- **memory:** Local index reads fetch what the index does not hold (#108)
- **models:** Key and index lookups run the field's validators, as writes do (#109)
- **models:** [**breaking**] None and empty sets read back as written, not as the default (#113)
- **models:** Expressions on inherited fields use the subclass's datetime_format (#111)
- **repository:** Unique models check delete conditions on missing items, and stale deletes and updates read again (#110)
- **models:** Pydantic subclasses of a PydanticModel inherit its fields with their defaults (#115)
- **expressions:** Contains() encodes members of lists and sets as the field stores them (#116)
- **core:** Sets of many elements convert and compare in linear time (#117)
- **client:** Batch and transaction writes return the item collection metrics they ask for (#118)
- **memory:** Refused UpdateTable and TagResource requests change nothing (#119)
- **memory:** PartiQL pages continue after the last item the page read (#120)
- **client:** Retry policies and client options refuse values that would fail later (#121)
- **client:** Close() waits for async hooks before it closes the client (#122)
- **tables:** Ensure_tables() compares key types, and tables created meanwhile count as existing (#123)
- **query:** Counts of projected reads work, and sort keys may repeat partition key fields (#125)
- **models:** Numbers of union fields render as stored, and literals of plain enum members write (#126)
- **client:** Calls keep their middleware chain and deliver all their events (#127)
- **pydantic:** Use_enum_values, forward references, RootModel fields and data-taking factories work (#128)
- **unique:** [**breaking**] Upserts that race with creates, unique floats written back, and collections refused (#129)
- **transactions:** Commit() no longer raises after the transaction was applied (#130)
- **telemetry:** Records and metrics count PartiQL writes, throttles of failed calls, batch retries and rows (#131)
- **testing:** Purge_expired, inject_fault(table=) and replayed transactions behave like DynamoDB (#132)
- **memory:** Queries refuse empty key values and start keys outside the key condition, and index keys have size limits (#133)
- **binding:** Conversions take any mapping and refuse invalid wire values, and unknown table statuses are not active (#134)
- **memory:** PartiQL and expressions follow DynamoDB's rules, and hand-written conditions get no redundant parentheses (#135)
- **memory:** PartiQL index reads refuse attributes the index does not hold (#137)
- **models:** Writes through loaded instances use keys stored in another form (#138)
- **models:** Repositories refuse instances of subclasses and items of other models (#139)
- **models:** Documents read from an item keep the keys their class does not declare (#140)
- **pydantic:** Key values and update values run the field's pydantic validators (#141)
- **repository:** Updates render derived attributes from the stored item, and require it unchanged (#142)
- **tables:** Provisioned billing gives global indexes capacity, and table steps wait for the one before (#143)
- **errors:** Native errors name dynamoxy.errors as their module (#145)
- **typing:** Dynamoxy.errors and the other public submodules keep their types after import dynamoxy (#146)
- **indexes:** Reads refuse filters and projections of attributes an index does not hold (#148)
- **tables:** The in-memory backend refuses table changes DynamoDB refuses (#149)
- **versions:** [**breaking**] Version() fields hold a random token, so a stale instance never matches again (#150)
- **expressions:** The in-memory backend refuses placeholders, names and operands DynamoDB refuses (#151)
- **limits:** Local index entries count toward the 400 KB of an item, and transactions keep to 4 MB (#152)
- **errors:** LocalStack's DuplicateItem code raises DuplicateItemError, and the e2e tests pass on LocalStack (#153)
- **release:** Generated changelog entries list their pull request once (#156)

### Refactoring

- **models:** Import annotationlib only on Python 3.14 and later (#54)

### Documentation

- Agents that can push open their pull requests themselves (#53)
- **parity:** Keep DynamoDB's measured answers and the probes that ask them (#147)

### Tests

- Probe dynamoxy itself on DynamoDB, MiniStack, LocalStack and the in-memory backend (#154)

### Build and CI

- **release:** 0.x releases are full releases, and the README shows parity with DynamoDB (#157)

## [0.3.0] - 2026-10-17

### Features

- The in-memory DynamoDB runs PartiQL `SELECT ... ORDER BY` with DynamoDB's rules and
  messages: `ORDER BY` takes the partition and sort key of the table or index (`ASC`, `DESC`),
  the `WHERE` clause must name the partition key values, and with several of them the partition
  key must be ordered too. A `SELECT` whose `WHERE` clause names the partition key values
  (`IN`, `OR`) reads only those partitions, so `Limit` and consumed capacity match DynamoDB.

### Fixed

- A parallel scan that stopped early (`scan().segments(n).limit(k)`, `first()`, or a `break`
  out of its iteration) could hang forever, and keep the interpreter from exiting: its segment
  tasks blocked on a full queue while they were cancelled. They now stop at once.
- `limit()` and `first()` read whole pages (up to 1 MB) for models with an entity type or
  unique attributes, since the filter dynamoxy adds for them counted as the caller's filter:
  `orders.query(customer_id="c1").descending().first()` cost 112 read units instead of 0.5.
  Requests now ask for what the limit still needs.
- `page()` ignored `limit()` when the query had a filter, and the page `pages()` cut at the
  limit kept the cursor of the whole page, so an API continuing with it skipped the items after
  the limit. `page()` now evaluates at most `limit` items, and a cut page gets a cursor right
  after its last item.
- Queries of the table (and of local indexes) of a model with unique attributes and no entity
  type failed in DynamoDB with `ValidationException: Filter Expression can only contain
  non-primary key attributes`: the guard-item filter read the partition key. Such queries need
  no filter and no longer send one.
- `where()` on a templated sort key (`orders.query(customer_id="c1").where(Order.sk.begins_with(
  "ORDER#2026"))`) failed in DynamoDB with `Conditions can be of length 1 or 2 only`, because
  dynamoxy had already added `begins_with(sk, "ORDER#")`. A `where()` condition now replaces it.
  `where()` takes one condition, as DynamoDB does: a second one raises `ValueError`.
- Queries of a model with an entity type through a `KEYS_ONLY` or `INCLUDE` global index
  returned nothing in DynamoDB, also with `.hydrate()`: the entity filter read `_type`, which
  the index did not hold. dynamoxy now projects the type attribute into such indexes when it
  creates them, keeps the entries of older indexes without it, and checks the entity of hydrated
  items.
- Model reads of an index that does not hold every field returned instances with defaults
  instead of the stored values (`Counter(count=0)` for a stored 42), and `save()` of one stored
  those defaults. Reads of such a global index now raise `ValueError` before any request unless
  they `.hydrate()` or `.project(...)`; reads of such a local index ask DynamoDB for every
  attribute; `exists()` reads keys only. Filters on attributes a global index does not hold
  raise `ValueError` (they could never match).
- `Model.field.set(None)` stored DynamoDB's `NULL` instead of removing the attribute: on a
  unique field, every later value failed with `ConditionalCheckFailedError`; on an index key,
  DynamoDB refused the update; and `not_exists()` did not match. It now removes the attribute,
  and `Model.field == None` matches a missing attribute or a `NULL` (`!= None`: the others).
  Unique fields that hold a `NULL` (from that bug, or another writer) take new values again.
- `update()` did not render templated attributes that use `updated_at` or `version` again, so
  an index sort key such as `"{status}#{updated_at}"` kept the time of an older write.
- Unique guards of numbers depended on how the number was written (`5.0` and `5` were
  different values), and changing or deleting a `Decimal("5.0")` deleted the wrong guard, so the
  value stayed taken forever. Guards now use DynamoDB's canonical numbers (ADR 0013).
- Key templates rendered `Decimal` values with their exponent and formatted datetimes in their
  own time zone, so an item read back rendered another key and `save()` wrote a duplicate. They
  now render what DynamoDB stores (ADR 0013).
- `datetime_format="epoch_ms"` stored about one timestamp in 160 a millisecond early, and every
  load and save moved it again; `"epoch"` rounded toward zero before 1970. Both are exact now.
- `save()` and `put()` of a loaded instance stored a changed `immutable=True` value, and a
  changed key (or a field a key template uses) wrote a second item next to the first. Both now
  raise `ValueError` before any I/O, also in batch puts.
- `put()` (and `save()` of unversioned models) of a model with unique attributes failed with an
  unexplained `ConditionalCheckFailedError` when another writer had changed the unique values
  since the instance was loaded. It now reads the stored item and writes again.
- Keys given as field values whose names are the key attributes (`devices.update({"device_id":
  uuid}, ...)`) were sent unencoded and failed; batch reads and `hydrate()` dropped items with
  float keys such as `0.1`.
- A `BatchWriter` flush ran `after_save` hooks and marked instances as stored for writes that
  stayed unprocessed, and a flush that failed before its request (a `before_save` hook raised)
  dropped every queued write. Only written instances are finalized now, and what a failed flush
  did not write stays queued. `batch_put()` and `batch_delete()` write a repeated key once (the
  last one wins) instead of failing in DynamoDB, and finalize only what was written.
- A failing `after_*` hook after a committed transaction (or batch) left the other written
  instances unfinalized: a later `save()` of one failed with `VersionConflictError`.
- Smaller ones: `copy()` silently ignored misspelled field names (now `TypeError`);
  `Model.field.increment(0.5)` stored a fraction in an `int` field, and `increment()` of a
  `timedelta` field failed in the core (amounts and arithmetic now use the field's codec);
  subclasses of repository subclasses did not find their model.
- `ensure_tables()` reported nothing to change when an index of the same name had another key,
  or when TTL was enabled on another attribute; it now raises `TypeError`, like for the table's
  key.
- Error messages included keys, unique values and the values that failed validation or
  decoding (`User {'user_id': 'ada@example.com'} does not exist`, pydantic's `input_value=...`),
  which may be personal data and end up in logs. Messages now name models, fields and types
  only, and point to the attributes that hold the values: `User does not exist (see .key)`. The
  `ConditionalCheckFailedError` of a model write has `.key` too, and `repr()` of `FieldError`
  and `CancellationReason` leaves out the value and the item.

### Changed

- [**breaking**] Model reads of global indexes that do not hold every field raise `ValueError`
  unless they `.hydrate()` or `.project(...)` (see above, and
  [ADR 0012](docs/adr/0012-reads-of-partial-indexes.md)). `KEYS_ONLY` and `INCLUDE` indexes that
  dynamoxy creates for models with an entity type now also hold `_type`.
- Stored forms that change for new writes, with migration notes in
  [ADR 0013](docs/adr/0013-stored-forms-read-back-as-written.md): guard keys of non-canonical
  numbers, template keys of non-canonical `Decimal`s and non-UTC formatted datetimes, and epoch
  milliseconds that were a millisecond early.
- [**breaking**] Writes of loaded instances (`save()`, `put()`, batch puts) keep the attributes
  of the stored item that their model does not declare, so an older version of an application
  no longer erases fields a newer one wrote during a rolling deploy
  ([ADR 0014](docs/adr/0014-writes-keep-undeclared-attributes.md)). Remove a retired attribute
  with `update(item, F("name").remove())`.
- [**breaking**] Reading is exact ([ADR 0015](docs/adr/0015-stored-values-decode-exactly.md)): a
  stored value of another type, or one the field's type cannot hold, raises `ItemDecodeError`
  instead of being converted. A `2.5` read as `2` in an `int` field (and the next `save()`
  stored the `2`), an `int` sort key with a fraction pointed at another item (`delete(instance)`
  deleted that one), `"false"` read as `True` in a `bool` field, a string as the set of its
  characters, and unions (`int | str`) returned types they do not name. `update()` and
  `delete()` say when the write was applied but the item it returned does not decode, and
  `timedelta` fields decode exactly. Find such items with a scan of `repository.table` and
  rewrite them, or declare the stored types (`Attr[int | str]`) while both are stored.
- [**breaking**] A write retried after an attempt that may have been applied (a timeout, a lost
  connection, a 5xx) no longer reports a failure it may have caused itself, and is no longer
  applied twice. A failed condition after such an attempt (`create()` of the item the first
  attempt wrote, a version check, a PartiQL `INSERT`) and old values it may have shaped raise
  `WriteOutcomeUnknownError` (a `TransportError`, with `.item`) instead of
  `ItemAlreadyExistsError`, `VersionConflictError` or `ConditionalCheckFailedError`. Updates that
  would apply twice (`add()` and `increment()` of numbers, `append()`, arithmetic in PartiQL)
  are not sent again and raise it too; before, they were applied twice. Transactions, and writes
  that apply once even when sent twice, are still sent again. Each such call emits
  `request.outcome_unknown`, and `testing.inject_fault(..., lose_response=True)` reproduces it.
- Model writes recognise their own earlier attempt: each write that runs alone (not in a
  transaction or batch) stores a random id in the item's `_wid` attribute
  ([ADR 0016](docs/adr/0016-writes-store-a-write-id.md)). When the outcome is unknown and the
  stored item holds the write's id, `create()`, `save()`, `update()` and `increment()` succeed,
  applied once, and emit `request.outcome_settled`. Items gain the `_wid` attribute;
  `write_ids=False` (a class keyword) stores none.

### Features

- **memory:** PartiQL SELECT with ORDER BY, by DynamoDB's rules (#42)
- **repository:** Model writes recognise their own earlier attempt by a write id (#44)

### Bug fixes

- **query:** Parallel scans that stop early no longer hang (#21)
- **query:** Limit() reads only what it needs and cursors of cut pages skip nothing (#22)
- **repository:** Table queries of unique models and where() on templated sort keys (#23)
- **errors:** Error messages leave out keys and stored values (#40)
- **models:** [**breaking**] Stored values decode exactly, or raise ItemDecodeError (#41)
- **client:** [**breaking**] Retried writes never apply twice or fail on their own earlier attempt (#43)

### Documentation

- Highlights, design and performance sections in the README (#37)
- A benchmark script reproduces the README's performance numbers (#38)
- A shorter README that is easier to read (#46)
- Show the dynamoxy logo in the README heading (#47)

## [0.2.0] - 2026-10-15

### Features

- Queries and scans take `consistent=True` for strongly consistent reads, like `get()`:
  `repository.query(...)`, `repository.scan()`, `repository.count()`, `table.query(...)`,
  `table.scan()` and the `query()` and `scan()` of collections (`.consistent()` still works). A
  consistent read of a global secondary index of a model raises `ValueError` before any request,
  also with `.consistent()`, instead of failing in DynamoDB with `ValidationError`.
- Model instances persist themselves through the repository that last read or wrote them
  ([ADR 0011](docs/adr/0011-instances-remember-their-repository.md)): `save()`, `delete()`,
  `update(*actions)`, `add(path, value)`, `increment(path, amount=1)`, `decrement(...)` and
  `refresh()`, on native and pydantic models. They call the repository's public methods, so
  validation, hooks, versions, unique guards and the overrides of repository subclasses apply.
  `add()` adds to numbers, adds set elements and appends to lists (creating missing lists);
  `add()`, `increment()` and `decrement()` work on nested paths, check the value against the
  attribute before any I/O, and are typed for type checkers. Every read and write binds
  instances, transactions and batch writers keep the binding, and pickles drop it.
- Lifecycle hooks for updates: `@dynamoxy.before_update` and `@dynamoxy.after_update` (and
  `client.hook("after_update", Model)`) run around updates of instances, in repositories,
  transactions and the new instance methods.

### Changed

- [**breaking**] `save`, `delete`, `update`, `add`, `increment`, `decrement` and `refresh` are model
  methods now, so `Model` fields can no longer use these names: rename the field and keep the
  stored name with `attribute_name=`. Documents (nested maps) no longer reserve the names of model
  methods (`key`, `primary_key`, `is_loaded`).

### Performance

- Overall, an in-memory `get` takes under 10 µs instead of about 60 µs, and against an emulated
  DynamoDB the client uses about 40% less CPU per single-item call and half as much for batch
  writes.
- A new asyncio bridge (ADR 0010) replaces `pyo3-async-runtimes`: Tokio threads never take the
  GIL; results are queued on a per-event-loop port, the loop is woken through a socket it
  watches, and outputs are converted on the loop's thread. In-memory calls run inline (no thread
  hop) and still yield to the event loop once.
- The call pipeline skips work nobody consumes: no `Request`/`Response` objects without
  middleware, no spans or metric attributes while no OpenTelemetry SDK is configured, operation
  records only for collectors, metrics or events, and cached event routes and hook lookups.
- Models: precomputed per-schema plans for validation, encoding, decoding and keys; cheaper
  constraint checks; decoders skip values that are already of the decoded type and convert
  numbers, strings and booleans with builtins; keys given as positional values (`get`,
  `delete`, `batch_get`, `Model.key`) skip the argument matching; collections of plain values
  are encoded by copying; query pages are decoded in one pass, and `first()` closes its page
  iterator at once.
- The in-memory backend reads only the keys a query or scan can return (bounded, lazy ranges),
  stops cloning the items a write replaces, prunes idempotency tokens incrementally, and its
  managed batches no longer spawn tasks (nor do single-chunk batches on AWS). Its expression
  parser no longer copies tokens or placeholder names, and the reserved-word check no longer
  allocates (parsing takes about 40% less time).
- Numbers in canonical form (as DynamoDB returns them) are parsed without copying, and compared
  and measured without allocating.
- Conversions between Python and DynamoDB values: error paths are only formatted on errors,
  attribute names and decimals are shared between the items of a page, and output dict keys are
  interned.

### Fixed

- `.hydrate()` fetched the full items of a `.consistent()` query or scan with eventually
  consistent reads, so it could return an older version of an item, or leave out an item written
  just before. It now reads them as consistently as the query.
- `Model.copy()` kept the copied `version` (and timestamps), so saving a copy of a versioned
  instance under a new key failed with `VersionConflictError`. Copies now start with empty
  automatic fields, as the documentation promised: saving one writes a new item.
- Shallow copies (`copy.copy()`, pydantic's `model_copy()`) shared their original's persistence
  state, so writing one changed what the other knew about its stored item (updates of unique
  attributes of the original could then fail). Each copy now has its own.
- Updates that change a field a key template uses by arithmetic or a function (`add`,
  `increment`, `set(path + n)`, `set_if_not_exists`, nested paths) wrote the templated attribute
  rendered from the old value, so a leaderboard key such as `SCORE#{score:08d}` kept the old
  score. It is now rendered from the update evaluated on the item as last read.
- The in-memory backend compared binary values by length only when it checked that a reused
  transaction idempotency token belonged to the same request.

### Features

- **models:** Before_update and after_update lifecycle hooks (#11)
- **models:** [**breaking**] Model instances save, update and delete themselves through their repository (#12)
- **query:** Consistent=True for queries and scans (#18)

### Bug fixes

- Compare binary values when the in-memory backend matches transaction idempotency tokens (#3)
- **repository:** Render templated attributes from the new value after arithmetic updates (#9)
- **models:** Copy() makes new instances, and copies keep their own persistence state (#10)
- **query:** Hydrate() reads full items as consistently as its query (#17)

### Performance

- Faster in-memory backend, expression parser and numbers (#4)
- Replace pyo3-async-runtimes with an own asyncio bridge (#5)
- Skip unused work in the call pipeline (#6)
- Precomputed model plans, faster repositories and queries (#7)

### Documentation

- Document how credentials and region are resolved (#14)
- A skill for pull requests, stacks and publish kits (#15)
- Document table_prefix for environments sharing an AWS account (#16)

## [0.1.0] - 2026-10-13

First release.

### Features

- Models with `Attr[T]` descriptor fields (`dataclass_transform`): codecs for every common
  Python type, constraints, validators, nested documents, enums, sets, TTL, automatic
  `created_at`/`updated_at`/`version` fields, lifecycle hooks; pydantic models with `Annotated`
  markers.
- Repositories: `get`, `batch_get`, `create`, `put`, `save` (optimistic locking), `update` with
  typed actions, `delete`, `batch_put`/`batch_delete`, queries and scans with filters, sort key
  conditions, projections, hydration, parallel segments and opaque cursors.
- Unique attributes enforced with guard items in transactions; specific errors
  (`ItemAlreadyExistsError`, `VersionConflictError`, `UniqueConstraintError`).
- Transactions with model and dict-level operations, condition checks, idempotency tokens,
  per-operation cancellation reasons, and transactional reads.
- Single-table design: entities, key templates, derived index keys, collections.
- Table management: create/ensure tables and indexes, settings, streams, TTL, tags, backups,
  point-in-time recovery; the dict-level table API, PartiQL, typed-JSON conversion.
- Rust core on the AWS SDK for Rust with retries (exponential backoff, full jitter), per-attempt
  timeouts, managed batches, events and metrics; an in-memory DynamoDB with fault injection for
  tests (`dynamoxy.testing`).
- Observability: structured events and logging, hooks, middleware, OpenTelemetry spans and
  metrics, `dynamoxy.collect()` cost accounting, `client.metrics()`.
- `dynamoxy` command line: `guide`, `version`, `events`, `operations`, `reserved`.
