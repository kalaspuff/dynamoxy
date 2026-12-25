# 0066: An instance is an item, and the application's changes on top

Status: Accepted (replaces what [0046](0046-retried-writes-by-key-transactions-and-other-kinds.md) said an instance holds once an earlier write of it
is settled, and when tasks share it)

## Context

A write that is answered changes its instance, and so does one whose answer was lost, once a later write finds it stored. What the
instance holds then was decided case by case: ADR 0046 grew a rule for each kind of write, for what was assigned before and after a cut
one, for answers that come in another order, and for calls that are cut while they settle another. Each rule was right for the case that
asked for it, and the cases that were left lost writes:

* An answered `update()` or `patch()` replaced everything that the application had assigned to the instance and not saved, without an
  error ([#505](https://github.com/kalaspuff/dynamoxy/issues/505)): `user.name = "Ada"`, `await users.update(user, User.logins.add(1))`,
  `await users.save(user)` stored no name.
* Tasks that share an instance, cut calls and late requests could still have an answered write taken back, or a `save()` answered that
  stored nothing, once in 50,000 to 150,000 rounds of a workload made for it ([#507](https://github.com/kalaspuff/dynamoxy/issues/507)).

## Decision

One rule says what an instance holds after a write:

> An instance is an item, and the application's changes on top. A write gives the instance the item that it left. The changes that
> this write did not store stay on top.

* **The item** comes from a read, or from the answer of a write. When that answer was lost, the next write of the instance finds the
  item stored, and that is the same answer, only later.
* **A change** is a field whose value is not what the item says, nor what came with the item: an `after_*` hook's value, a default that
  each read makes anew, what a pydantic model's validators made of a stored value or derived from it. Values of a type without `__eq__` are
  compared as they are stored. dynamoxy compares the values with the item when it needs to know. It records no assignments, so that a list or
  document that is changed in place counts too. `dynamoxy.changes()` lists the changes.
* **A write stores** the whole instance if it is a `create()`, `put()` or `save()`, and the attributes that its actions name if it is an
  `update()` or `patch()`. A field that was assigned again after the call is a change still.
* **A write that was cut may be stored.** What was assigned after its call is a change therefore, also a value that is the one of the item that the
  instance was given: the stored item may hold the write's. Of several writes of a field, the last decides (`_Basis.at`). Only a value that is the
  one the instance held as the write was called is none: nothing tells it from one that was never assigned.
  Some writes no later one settles: batch puts, an answered update whose item could not be read, and a put that was cut before it. They count too, until the
  instance gets another item (`ModelState.loose`).
* **An answer ends the changes that its write stored or replaced**, also when the instance cannot take the item that comes with it.

So an answered `update()` keeps what was assigned to other fields, the instance shows the stored item with it, and the next `save()` stores it.
The same holds for `patch()`, `update(token=)` and the updates of a transaction. From the rule follows:

* **Both changed one field.** `update()` was called after the assignment. An action that replaces the value (`set()`, also from other attributes, `remove()`, every
  field of a `patch()` and what its `before_save` hook changes) is the later change, and wins. One that depends on the attribute's stored value (`add()`, `append()`, a member of a map) is refused
  before anything is sent, with `ConditionalCheckFailedError` (`VersionConflictError` with a `version()`): the item would hold one change and the
  instance the other, and a `save()` would undo the update. The error says to `save()` first, or to `refresh()`. It is not refused when the
  instance holds just what the update makes of its item, as code does that changes both alike.
* **An instance that was never read nor written** has no item, so that nothing tells a change from what the constructor was given. To an
  `update()` it is an address: the answer replaces all of it. A put stores all of it. So while a cut put of it may be stored, what was assigned since that put
  is a change, and an action that changes a part of such a value is refused.
* **An answered `delete()` ends what the instance held**, alone, in a transaction or in a batch. The values that the instance held as the delete was called are no changes, and those that are assigned since are
  (`ModelState.emptied`). An update that finds an item later, of another writer or of an earlier put that arrives after the delete, carries only these along, and so does the answer of such a put. A put stores the
  whole instance all the same, as there is no item that the values could be compared with. A delete that was cut changes nothing until a later call finds that it was applied.
  One limit, accepted as it is ([#558](https://github.com/kalaspuff/dynamoxy/issues/558)): what another task assigns while an async `before_delete` hook waits counts as the hook's, as nothing tells who assigned it.
* **A call that finds an earlier write stored** is made on that write's item with the changes on top (`_View`), an object of its own. The instance itself
  takes both items when the call is answered. A call that is cut or refused therefore leaves the instance as it was, without anything to put back.
  The `before_save` hooks of a put run again on that view, as they may encrypt a value that a hook decrypted when the item was read, or make one field from another. The changes are those
  that the instance had before its hooks ran: what a hook made of an older value (`_Basis.called`) undoes nothing that the item holds. The same goes for the answer of an
  `update()` after a put that was cut: the instance holds what the application assigned, not the encrypted text that the hook left there.
  A put that is not made (refused, throttled, or whose hook or validation raises) first puts back what its hooks changed in the instance (`_Hooked.undo()`), its attributes included. So the next call has what
  the application gave it, as if the first had not been called. A put that was cut leaves what its hooks made, with `_Basis.called` beside it.
  A put that waits in a batch writer keeps it too, until the writer gives it up (`UnprocessedItemsError`). Nothing is put back once the instance took another item, as another task's answer or `refresh()` is newer. While a later put of the instance is under way, or runs its hooks, an earlier one that failed waits: the later one
  sends what the earlier hooks made. If it fails as well, both are put back, the later one first (`ModelState.hooked`).
  While an `async` hook waits, what another task assigns to the instance cannot be told from the hook's own changes: such an assignment is put back with them if the put then fails.
  Attributes that no field declares have no stored value to compare with: the view gets those that the item's own load does not give. One that the load gives as well (an `after_load` hook made it)
  counts as the item's if both are alike (`==`, or the same contents, below), and otherwise the put is refused before anything is sent, as nothing tells an object that was assigned from one that was made of the older item.
  If the item found is what a cut put of the instance wrote, on no cut update, all of them are the instance's, and nothing is compared. A pydantic private attribute counts as given only if an `after_load` hook made it (below), or if
  a model validator, a `model_post_init()` or an `__init__()` of the application may have set it: every load gives it its default.
* **What `after_load` hooks make beside the fields follows the item** ([#562](https://github.com/kalaspuff/dynamoxy/issues/562), `Repository._renew_beside()`, `_beside.Renewal`). What they make is what differs on a loaded instance
  before and after they ran, in place too: a default that no hook touched stays the instance's own, such as a lock or a request's context. `refresh()` gives the instance all that they make of the item,
  as it drops what is not saved. For an answered `update()` or `patch()`, what they make of the new item is compared with what they make now of the item before. If both are alike, the instance
  keeps its own. If not, it takes the new one where it still holds what they made of the item before, or, as it was never read, a default. Where it holds something else, nothing tells whether that was assigned: it keeps its own,
  and the names are noted (`ModelState.beside`, also in a pickle), so that its next `save()` or `put()` is refused until it is refreshed. Only a `before_save` hook can store such an attribute, so a model without one notes nothing.
  Two values are alike if `==` says so, or if their contents are (`_beside.Likeness`): what `pickle` would take of them, as a class without an `==` calls no two objects equal, and an array of numpy has no single answer.
  What refers to its instance is like what refers to another load of it, and refers to the instance once that took it over. Where two loads of one item differ, as in the time of the load, a difference says nothing; the item before is loaded twice only to tell that.
  An object whose contents cannot be told either (compiled, without `pickle`) is replaced while it is the one that the load gave: a change inside it cannot be seen. A plain attribute that is as the load of the item left it costs no further load, and the hooks run a second time only if an attribute differs from the new item's.
  A model without an `after_load` hook has nothing of this.
* **The same call again** (the same actions; the values the earlier put was called with) is that earlier write, and answers for it. An update is found
  too when another task's update was made on its item meanwhile (`_first_attempt()`). It is not when a write was called between the two attempts, or a put is on top of the first: after a
  cut `set(5)` and a cut `set(9)`, another `set(5)` changes the value again. Two different tokens name two updates. A token given to one of the two calls only does not: code adds one to
  the retry, or forgets it.

What tells that values belong together, when tasks share an instance:

* With a `version()`, changes go on top of an item only if it follows, by the instance's own writes, from the item that they were made
  on. It does when it holds the version that this very write stored: a token used before checks nothing, and a transaction's item may be read after another writer's.
  Otherwise the instance is behind its item (`ModelState.behind`), or the write is a conflict.
  So it is with what was assigned after a `create()` that was cut, when an update finds an item which is not that one's.
  These fields are noted (`ModelState.astray`). Each stays so through later updates until it is no change any more, or the instance is read again.
  An instance of a projection holds no version. Its changes go on top unless another writer changed a field that the projection read (`ModelState.read`).
* With a `version()`, an answer that comes late does not take the instance back (`_holds_newer()`). A write that checked its version made the item that came right after the one it was made on,
  so any other item that the instance holds by then is a newer one: that of a `put()`, or of a read. The older item in the instance would be refused by a `save()`, but the next `put()`, which checks nothing,
  would store it over an answered write. Of two answered `put()` calls, the one that was called later counts (`ModelState.put`), also without a `version()`. A write made again that finds its cut
  first attempt goes by the item which that one was made on. A `put()` checks nothing: when one is among the writes that the answered one was made on, only a later `put()`, called once that one was found
  stored, is known to be newer (`_Basis.found`). In any other case nothing tells the order, and the instance is behind its item.
* Without one, nothing checks that no other writer came between. A change goes on top of the item unless it would undo what another writer stored in the same field
  (`_contradicted()`): the item's value is then neither the one that the instance was given last, nor one that its own cut writes may have left, nor the change itself. Items are compared by what they read as, so that a default which another writer stored is no change. The change stays in the
  instance, `dynamoxy.changes()` shows it, and the field is noted as astray: a `save()` or `put()` is refused and names it. That ends, field by field, once an update
  sets the field, whose action says what is to be stored whatever the item holds, once the instance is given the stored value, or once it is read again. Other changes do not matter to it.
  Before this ADR such an update dropped the change without an error, and the `save()` kept the other writer's value by that. A `save()` with no write of the
  instance since its read replaces what others stored, as ever: only a `version()` or a condition prevents that.
* The answers of two updates without a version come in any order: the one that holds what the other set is the newer item. If neither
  does, the instance takes over what this update set. If both set one attribute to different values, nothing tells their order, and the instance is behind its item.
  A put whose answer comes after that of another write counts as an update of the attributes that it changed (`_take_changes`): the rest of its item may be
  older than what the instance holds, and the next `save()` would take it back.
* An answer ends the cut writes that its write knew of when it was planned, attempt by attempt: another attempt with the same token that was cut
  meanwhile stays pending. Without a `version()` an update that an answer did not find may still arrive (`_WritePlan.late`), and so it may with
  one after a read, which gives the item no other version. The next put names it in its condition, and is made on its item if it did arrive.
* A put on the item of a cut update is refused if the values were not made from that item and would undo a part of it: the instance was never read, its
  item was deleted since, or another cut update of the same field may have come before or after.
* What was assigned when a `save()` was called and is gone when it is sent refuses that save, as before. This is needed for a `refresh()`, whose purpose is
  to drop changes, and for an update that sets the same field, while the save waits for a hook or for earlier steps of its transaction. An update of
  other fields no longer drops anything.

`tests/integration/test_every_sequence.py` compares all sequences of three calls on one instance, those of five that follow cut calls or surround a `delete()` and longer ones drawn at random with a plain model of this rule,
and tries those of three with another writer's change between them,
`tests/invariants.py` predicts by it, and `run_shared()` in `tests/hostile_workload.py` judges tasks that share instances by their journal.

Pickled instances name the values that came with the item by field, as Python values. Up to 0.10.0 they named their stored forms, by attribute. Those are still read
(`ModelState.made`). The new form is made by a function of its own (`_unpickled_state`), which an earlier version does not have, so that it fails rather than takes one form for the other.

## Alternatives

* **Refuse an update of an instance with unsaved changes.** Nothing would be lost, but assigning a field and counting a login in one request
  would fail in applications that work today, for no reason that their authors could see.
* **Record the fields that are assigned.** It is cheaper than comparing, but does not see a change in place, and hooks assign fields as
  the application does.
* **Merge a change with an update that changes a part of the same value.** It needs a rule for each action, and a wrong one stores a value that nobody asked for.
* **Read the item before each write that follows a cut one.** It would settle every doubt, for a request more on each of these calls, and another writer
  may write between the two.
* **Go on case by case.** Five rounds of review and soak each found another case.

## Consequences

* Code that relied on `update()` to drop changes has to call `refresh()`. Code that assigns a value and counts it in the store as well, with
  a different result, gets an error where one of the two was lost before.
* Two kinds of code store wrong data without an error, and nothing can tell them from code that is right: values put on an instance that were not checked, of which an
  update stores the allowed ones, and a field masked for display. A later `save()` of the instance stores them. The upgrade notes name both.
* An update of an instance compares its fields with the item once it is answered. Most hold the item's own objects and take no encoding; lists, sets,
  maps and documents are compared or encoded. On the in-memory backend, for a model of ten fields with a list and a map, an `update()`
  takes 16 to 19% longer than before (57 instead of 48 µs, with a `version()` and times 72 instead of 62), 20 to 25% beside an unsaved change, 4% with a list and a map of
  1,000 values each, and a `patch()` 13 to 16%. A request to AWS takes milliseconds. `put()`, `save()` and reads take as long as before within 4%, but for items read as pydantic models (0.3 to 1 µs each, about a quarter of making the instance), and a transaction up to 5% less.
* A model without a `version()` keeps up to 20 updates that were cut and may still arrive, beside the last 20 writes whose outcome is unknown. The puts that
  follow name their write ids in the condition. Each keeps the values that it was called with and none of the writes before it, about 3 KiB.
* What no client can tell stays: a cut `put()` that arrives after later writes replaces them, and of two updates at once that were both cut
  and applied, only the later one is recognized.
  An update without `token=` that was cut, and that another task's answer or read brought into the shared instance, counts again when it is made again: nothing tells it from a second one.
  Two `put()` calls that overlap may be applied in the other order than they were called, which no answer tells. The instance may then hold the older one of them.
  With a `version()`, an `update()` that was made on the one and is answered after the other shows that: `put()` and `save()` are refused until a `refresh()`.
* These limits are known, and left ([#507](https://github.com/kalaspuff/dynamoxy/issues/507)): each would take a case of its own in the write path. The guide on retries says
  [what avoids them](../guides/errors-and-retries.md#what-an-instance-cannot-see). All but the last are of models without a `version()`:
  * An update without `token=` that was cut counts twice, when it is made again and another task's update with a token is answered while the repeat waits. The answer does not say that its item held the cut one.
  * A cut `save()` that lands late, and is made again, leaves the instance without another task's answered update, which it had replaced in the table already.
  * A copy or pickle made after a cut `save()` or `batch_put()` knows nothing of that write, so that a field set back on it is none of its changes.
  * A `save()` is refused after three calls overlapped, or two that changed one attribute, also when the instance holds the stored item.
  * The first use of a token ends in `IdempotentParameterMismatchError` after a cut `save()` of a model with guards: the first request was refused, and DynamoDB keeps its token.
  * A value of a type without `__eq__` whose codec writes another text each time counts as changed by another writer whenever that writer stored the field. Comparing
    what such values read as would take an `__eq__`.
