Harness of session 1009 (0.8.1 against main). Expects /tmp/up/{old,new} virtual environments
(old: `dynamoxy[pydantic]==0.8.1` + boto3, new: ../build_new.sh), /tmp/up/v081 (worktree of v0.8.1), the scripts in
/tmp/up/h and MiniStack 1.6.4 on ports 4591 and 4592.
part1.py stored data, part2.py tokens and cursors, part2b.py streams and pickles, roll.py the rolling deploy (`roll.py 4591 14 SEED old:upd_email`), guards.py, sep.py, silent.py, notes_check.py.
NEWENV=newA runs another environment as "new".

Session 1257 ran it with 0.9.1 as "old" (PyPI, in /tmp/up/old): build_new.sh, part2.py (typed keys) and rollw.py (a reused batch-writer
instance, delete_many() where the version has it, two updates of one instance at once) work with 0.9.1 and later. New: sealed.py (sealed and
segment cursors, alternating versions), api.py (public API of both), claims010.py and notes010.py (statements of the 0.10.0 changelog run on both).
CUTC=1 counts cut updates of an unversioned instance twice in both versions, as documented.
release_check.sh repeats all checks of session 1257 on a commit (parts: setup upgrade suites apps long hostile fuzz probe packages stop); its first lines say how to start.
apps/: the six applications that agents built from the guide alone, with their notes, and a fuzzer for each (fuzz_*.py SEED SECONDS: "bad 0").
fuzz_import reports products as WRONG REPORT whose write was answered late, and fuzz_stock "NOT THE LAST" for a file that repeats a delivery id: both are decisions of those applications.

0.11.0 (session 1257): 0.10.0 is "old" now. rollw.py takes its side from the environment it runs in; lackdef.py expects no damage from 0.10.0 (OLD=0.9.1 still does).
rule011.py PORT SEED SECONDS: both versions at once on models with an encrypting hook pair, a version() and templates declared after the items were stored, then rewrite(), then 0.10.0 alone.
claims011.py: statements of the 0.11.0 changelog, for both. slow_restores.py LISTEN TARGET MINUTES: a proxy that restores one table at a time from a backup and keeps it CREATING,
to try scripts/probe_aws.py with (its docstring). Pickles of "new" fail in "old" with `_unpickled_state`, as announced. suites: 173 tests of 0.10.0 fail on d975cf4, all of them
for ADR 0066 and other announced changes, or as test_scripts.py needs the repository.
Known limits, the same in both versions: a cut update() without a version() counts twice when it is made again after another writer wrote the item; processes
whose model lacks a version() that others have declared change items unseen (their updates can be lost to a save()).
shared: shared_soak.py and orders/ (orders.py of session 1358) look for writes that tasks sharing an instance lose or repeat.
On f5cab5b: claims011b.py, claims011c.py and claims011_3 to 6.py (more statements of the changelog; _3 runs the notes' check of templates and their move of items), nested011.py (random valid updates inside pydantic models: both versions must store the
same), bugs011.py (the bugs that 0.11.0 ships with, each on both versions; copy it for the next release and expect fewer), and rule011.py with upserts and RULE_N items that nobody wrote before.
suites: 172 tests of 0.10.0 fail, all announced. fuzz_stock judges the last line of a repeated id with one worker only.
aws-2026-12-25-f5cab5b/: facts.json and report.json of the run of scripts/probe_aws.py on DynamoDB (0 findings, complete). They belong in docs/parity (#584). perf011.py, perf011_keys.py: the performance claims of the changelog, old against new.
