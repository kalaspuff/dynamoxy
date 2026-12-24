# A second judge for ADR 0066

Written for session #1349's branch `fctl/1349-one-rule-for-what-an-instance-holds-afte`, from its user documentation only, before reading its code or its own harness.

## What the documentation promises

1. After an answered write the instance is the stored item, with the changes on top that the write did not store.
2. A `save()` or `put()` stores all of what the instance holds as it is called; what is assigned later stays a change.
3. An `update()` or `patch()` stores what its actions name. What was assigned to other fields stays, for the next `save()`.
4. An action that replaces a value (`set`, `remove`, a field of a `patch()`) wins over an earlier assignment of the field. One that depends on the stored value is refused before anything is sent, unless the instance already holds what it makes.
5. A refused or cut call leaves the instance as it was.
6. The next write settles a cut one: the same call again is not applied twice, and any other is made on the item that the cut one left, with the other changes on top.
7. `refresh()` drops the changes and is the stored item. An instance that was never read is an address for `update()`.
8. With a `version()` no write replaces what another writer stored since.
9. `dynamoxy.changes()` names what a `save()` would store.

## Files

- `sequences.py`: one task, one instance, random calls and faults on 32 kinds of models; each field is judged after each step, in the table and on the instance.
- `matrix.py`: every order of one and two cut writes, then a field set back, then `save()` or `put()`.
- `shared.py`: tasks that share an instance, judged by a journal of what was answered and applied.
- `network.py`, `models.py`: the faults and the models.
- `findings/`: a script of a few lines for each finding, which prints what it wants and what it gets.
- `checks/`: copies, pickles, hooks, two clients, threads, 20 pending writes (`instances.py`, `steps.py`); memory over many updates (`million.py`); cost (`cost.py`); old behaviour that code may rely on (`old_behaviour.py`); changed conditions and the tests that notice (`mutants.py`).
- `prototype.patch`: changes that end findings A to E, G and J, tried on a copy of the branch. Not a finished fix: see its header.

## Running

Unpack a version with `git archive` and copy the native module (`_core.abi3.so`) of a build into its `python/dynamoxy`, then:

```sh
export PYTHONPATH=/tmp/new/python:$PWD:$PWD/findings
python sequences.py 1 8000            # first seed, number of rounds; --old judges by the rule of 0.10.0
python shared.py 1 4000 --versioned no --calm --updates
python matrix.py
python findings/b_update_after_cut_save.py
```

Known false alarms of `sequences.py`: a token used again after its call was answered, `crash KeyError` after a delete of an instance that was never loaded, and a cut `set()` followed by another writer's write (nothing can settle it, and it was never answered).

## Changed conditions that no test noticed (`checks/mutants.py`, 50 of them, tests on the memory backend)

By number: 0, 1, 3, 14, 15, 17, 26, 27, 29, 31, 34 to 39, 41, 42. `checks/survivors.py` runs this harness on them: 14 (a versioned put that was overtaken does not leave the instance behind) takes the findings of tasks with a `version()` from 6 to 44, and 15 (values that another answer gave count as changes) those without one from 52 to 99. The others changed nothing there either.
