Harness of session 1009 (0.8.1 against main). Expects /tmp/up/{old,new} virtual environments
(old: `dynamoxy[pydantic]==0.8.1` + boto3, new: ../build_new.sh), /tmp/up/v081 (worktree of v0.8.1), the scripts in
/tmp/up/h and MiniStack 1.6.4 on ports 4591 and 4592.
`/tmp/up/old/bin/python part1.py 4591` compares stored data (about 8 s).
