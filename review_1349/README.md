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
- `orders.py`: every order of the requests, answers, cuts and repeats of two or three tasks that share an instance, by a depth-first walk; `--trace` prints one. It found in seconds what 150,000 random rounds did not (`findings/n_*`).
- `directed/`: the cases of the second look at 2193256: versions that are missing, equal or restarted (`versions.py`, `gated.py`, `flag.py`), the end of a refusal (`astray.py`), batch puts (`batch.py`), keys that rely on constraints and missing defaults (`keys.py`), copies (`copies.py`), pickles between versions (`pk*.py`), odd codecs, projections and hooks (`odd.py`, `hook.py`). `cmp.sh` runs one on three versions side by side; it and `run.sh` expect them in /tmp/new, /tmp/main and /tmp/rel.
- `network.py`, `models.py`: the faults and the models. `ALIAS=1` gives models whose attribute names differ from their field names, two of them like another field.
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

## Second look, 2193256 (main merged with #527, #536, #538)

The findings A to K of the first look pass. New ones, with what 0.10.0 does:

- **L** (`l_the_remedy_does_not_end_the_refusal.py`): after a conflict in one field, `update()` of that field does not end the refusal of `save()` while any other field has an unsaved change. 0.10.0 answers.
- **M** (`m_pickles_of_0_10_0.py`): pickles of 0.10.0 name defaults that each read makes anew by attribute and encoded, this version reads them by field and decoded, so that a `UUID` counts as assigned. 0.10.0 reads its own and those of this version without a refusal.
- **N** (`n_a_repeated_save_takes_the_instance_back.py`): with a `version()`, a repeated `save()` that finds its first attempt takes the instance back over another task's newer answer, and the next `put()` stores that. A repeated `put()` does it too: `orders.py 0 1 --model versioned --only token+put,put+back --cuts 1 --trace 1.0.3.1.2.0.0.0.0.1.0.0.1.1.0.1.0.0.0`. 0.10.0 does the same.
- Without a `version()` and without any cut, a `save()` that is answered after a later answered `save()` of the same field puts the older value into the instance and leaves it behind, so that the next `save()` is refused: `orders.py 0 1 --model plain --cuts 0 --only save,assign+token+save --trace 1.0.0.1.1.1.1.1.1.1.1.0`. The table is right. 0.10.0 keeps the later value and answers.
- Without a `version()`, a cut `save()` that lands between another task's token and the read of its item, and is then made again, can leave the instance without that update: `--model plain --only back,token+put --cuts 1 --trace 0.3.4.2.2.0.2.0.1.0.0.1.1.0.0.0`, 6 of 12,000 orders, none on 0.10.0. Over all sets 0.10.0 loses far more.

Of `sequences.py`, what is left after its judge learned the refusal rule: a `save()` or `put()` straight after a cut call that is refused because another writer changed the field, or because two cut updates came before it, is reported as refused without a reason; both are the documented rule.

## Changed conditions that no test noticed (`checks/mutants.py`, 50 of them, tests on the memory backend)

By number: 0, 1, 3, 14, 15, 17, 26, 27, 29, 31, 34 to 39, 41, 42. `checks/survivors.py` runs this harness on them: 14 (a versioned put that was overtaken does not leave the instance behind) takes the findings of tasks with a `version()` from 6 to 44, and 15 (values that another answer gave count as changes) those without one from 52 to 99. The others changed nothing there either.
