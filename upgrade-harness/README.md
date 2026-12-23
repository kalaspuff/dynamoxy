Harness of session 1009 (0.8.1 against main). Expects /tmp/up/{old,new} virtual environments
(old: `dynamoxy[pydantic]==0.8.1` + boto3, new: ../build_new.sh), /tmp/up/v081 (worktree of v0.8.1), the scripts in
/tmp/up/h and MiniStack 1.6.4 on ports 4591 and 4592.
part1.py stored data, part2.py tokens and cursors, part2b.py streams and pickles, roll.py the rolling deploy (`roll.py 4591 14 SEED old:upd_email`), guards.py, sep.py, silent.py, notes_check.py.
NEWENV=newA runs another environment as "new".
