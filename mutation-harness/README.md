# Mutation testing of the Python layer (session #1384)

Not for main. `gen.py` lists the mutants of a file (AST; one change each), `run2.py` runs them, `run3.py --survivors` runs further covering tests on those that survived, `show.py FILE.py survived,uncovered` prints them by function, `mut1.sh FILE.py ID tests…` runs named tests against one mutant (`SRC=` the checkout whose tests to use).

The scripts expect to live in /tmp/mut and mutate copies: `prep3.sh` makes the copy /tmp/mut/repo3 and its coverage by test (COVERAGE_CORE=ctrace on Python 3.15, or there are no contexts), `dur3.py` the durations. Each mutant is a fork of a process that has pytest, hypothesis and pydantic loaded, with a time and a memory limit: four at once make 3 to 5 a second, so 7,374 took about 35 minutes, the second pass 45.

Traps: mutant ids are those of the source in /tmp/mut/repo (f29b01c for `results/`); in a second pass 'uncovered' also stands for a survivor whose covering tests had all run in the first; run the unmutated control with `--ids=-1`; survivors are an upper bound, as only as many covering tests run as fit the budget.

`stressplugin.py` checks new tests for assumptions about timing: `STRESS=delay|serial STRESS_SEED=n PYTHONPATH=mutation-harness pytest -n0 -p stressplugin FILES`, with the test names in /tmp/mut/newtests, puts random delays around each call of a client, or makes one call at a time, the same task's first (which runs the segments of a scan or rewrite one after another).

## Part B: repository, schema, transactions, models, batch, _deleting, _editing, _patching

- `results-part-b/FILE.py.jsonl` has a record for each mutant: `st` (noticed, survived, uncovered, timeout), `line`, `kind`, `desc`, and `full`, whether all of its covering tests ran. The last record of an `i` counts, and `i` = -1 is the unmutated control. Lines and ids are those of `source-part-b/FILE.py.txt`, the code of 2026-12-25 before the review rounds of #557, with the tests of the branch `test/write-paths-no-test-noticed`.
- `survivors-part-b/FILE.txt` lists what survived or was not covered, by function: `[id]s kind:what`, `u` for uncovered, `p` when only some covering tests ran. `FILE.all-tests-ran.txt` leaves the latter out: start there.
- `prep.sh` makes the copy with its coverage, `run4.py` runs the mutants, `run5.py --tests` runs new tests on the survivors, `show6.py FILE FROM TO [full]` prints survivors by line.
- `soaks/`: `conds.py PART PARTS` removes one condition of the write path at a time and runs 4,106 tests of writes (2 minutes each). `plainsoak.py SEED SECONDS` and `hooksoak.py` play random puts that overlap, without and with hooks; `hooksoak1.py` one at a time. `two.py` shows #577, `refs.py` why hooks do not run on a copy (#569), `f1.py` shows #576.

The scripts name paths under /tmp/mut and /tmp/w: change these first.
