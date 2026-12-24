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
