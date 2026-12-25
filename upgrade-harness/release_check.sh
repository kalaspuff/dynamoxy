#!/bin/bash
# Repeats session 1257's checks for a release on the commit checked out in $SRC (/home/agent/workspace), 0.10.0 being "old".
#   mkdir -p /tmp/up && cd /home/agent/workspace && git fetch origin fctl/1009-upgrade-harness &&
#   git archive FETCH_HEAD upgrade-harness | tar x -C /tmp/up && rm -rf /tmp/up/h && mv /tmp/up/upgrade-harness /tmp/up/h
#   /tmp/up/h/release_check.sh setup && /tmp/up/h/release_check.sh upgrade ; ... suites ; apps ; long ; hostile ; shared ; fuzz ; probe ; packages ; stop
# One part at a time (4 CPUs). Each prints what must be 0 or passed. OLD=0.10.0 may name another release from PyPI.
export SRC=${SRC:-/home/agent/workspace} OLD=${OLD:-0.10.0}; V=$SRC/.venv/bin; H=/tmp/up/h
export PATH=$V:$PATH; cd /tmp/up
clone(){ rm -rf "$1"; git clone -q "$SRC" "$1"; cp "$SRC"/python/dynamoxy/_core*.so "$1"/python/dynamoxy/; }
ms(){ for p in "$@"; do curl -sf -o /dev/null http://127.0.0.1:$p/_ministack/health || (GATEWAY_PORT=$p setsid nohup ministack > /tmp/up/ms-$p.log 2>&1 &); done; sleep 6; }
case $1 in
setup) # 4 min: the wheel of this commit in "new", PyPI's release in "old"
  (cd $SRC && uv sync -q); for v in old new; do [ -d $v ] || uv venv -q --python 3.14 $v; done
  uv pip install -q --python old/bin/python "dynamoxy[pydantic]==$OLD" boto3; bash $H/build_new.sh ;;
upgrade) # 4 min: stored data, tokens, cursors, streams and pickles both ways; rolling deploys with lost answers, kills and rollback
  ms 4591 4592; python -c "import boto3" 2>/dev/null || true; P=old/bin/python
  ($P $H/part1.py 4591 > p1.log 2>&1; $P $H/sealed.py 4591 > sealed.log 2>&1) & ($P $H/part2.py 4592 > p2.log 2>&1; $P $H/part2b.py 4592 > p2b.log 2>&1) & wait
  echo "part1, lines with a difference: $(grep -cE "differences: [1-9]" p1.log) (0; sealed cursors, and pickles of new in old, fail as announced), without: $(grep -cE "differences: 0" p1.log)"; grep -h "DIFF\|Traceback\|Error" p1.log p2.log p2b.log sealed.log | grep -v "sep" | head; tail -n 4 p2.log p2b.log sealed.log
  for s in 1 2; do $P $H/rule011.py 459$s $RANDOM 7 > rule$s.log 2>&1 & done; wait; tail -qn 2 rule1.log rule2.log | cut -c1-300   # hooks that encrypt, a late version(), late templates, both versions at once, then a rollback: BAD 0
  for s in 1 2; do RULE_N=80 $P $H/rule011.py 459$s $RANDOM 7 > rule8$s.log 2>&1 & done; wait; tail -qn 2 rule81.log rule82.log | cut -c1-300   # the same with 80 items, which both versions meet for the first time: BAD 0
  for s in 1 2 3 4; do $P $H/nested011.py compare $RANDOM 1500 & done; wait   # nested updates of pydantic models: what differs must be announced (#573)
  export RUN=$RANDOM; $P $H/stamps.py store 4591 >/dev/null 2>&1; new/bin/python $H/stamps.py check 4591 | cut -c1-200   # 0.10.0: "kept" all True; "removed" False, as another codec is another key
  $P $H/lackdef.py 4591 $RANDOM | grep "^BAD\|^lost" | cut -c1-300   # items without a default of a template (#526): BAD 0
  for v in old new; do $v/bin/python $H/claims011.py > claims-$v.txt 2>&1; done; echo "claims011: compare claims-old.txt and claims-new.txt by eye"
  run(){ LOSS=$3 timeout 100 $P $H/roll.py $1 9 $2 $4 $5 > roll$2.out 2>&1; tail -1 roll$2.out; }
  (run 4591 11 0.12; run 4591 12 0.03; run 4591 13 0.12 - rollback) & (run 4592 21 0.12; run 4592 22 0.05; run 4592 23 0.05 - rollback) & wait; echo "each: BAD 0" ;;
suites) # 7 min: the released version's tests on this commit's wheel; what fails must be an announced change or need the repository
  rm -rf /tmp/tnew; mkdir /tmp/tnew; git -C $SRC fetch -q --tags; git -C $SRC archive v$OLD tests pyproject.toml examples scripts docs README.md python/dynamoxy/AGENT_GUIDE.md | tar x -C /tmp/tnew; rm -rf /tmp/tnew/python; cd /tmp/tnew
  uv venv -q --python 3.14 v; uv pip install -q --python v/bin/python "$(ls /tmp/up/whl/*.whl)[all]" pytest pytest-asyncio pytest-xdist pytest-timeout hypothesis ministack fastapi httpx opentelemetry-sdk boto3
  PATH=$PWD/v/bin:$PATH v/bin/python -m pytest -q -n 3 --dist worksteal -p no:cacheprovider tests/unit tests/integration --deselect tests/integration/test_examples.py > /tmp/tnew.log 2>&1; grep "^FAILED\|passed" /tmp/tnew.log | cut -c1-220 ;;
apps) # 6 min: the six applications (type checkers, tests), then fuzzed with injected faults
  for a in $H/apps/[1-9]-*; do n=$(basename $a); d=/tmp/apps/$n; mkdir -p $d/given; cp -r $a/. $d/; cp -f /tmp/up/whl/*.whl $d/given/; cd $d; [ -d .venv ] || uv venv -q --python 3.14 .venv
    uv pip install -q --python .venv/bin/python --reinstall-package dynamoxy "$(ls /tmp/up/whl/*.whl)[pydantic]" pytest pytest-asyncio pyright mypy pyrefly ty ministack
    B=$d/.venv/bin; echo "$n: $($B/pyright --pythonpath $B/python app tests 2>&1 | tail -1) | $($B/mypy --strict app tests 2>&1 | tail -1) | $($B/ty check app tests 2>&1 | tail -1) | pyrefly $($B/pyrefly check app tests >/dev/null 2>&1; echo $?) | $($B/python -m pytest -q 2>&1 | tail -1)"; done
  mkdir -p /tmp/fz/cs; cp $H/apps/*.py /tmp/fz/; [ -f $H/apps/cs/credential_sources.py ] && cp $H/apps/cs/credential_sources.py /tmp/fz/cs/; cd /tmp/fz
  printf '%s\n' "2-erase erase" "3-adopt adopt" "4-ecs payments" "5-workers workers" "6-stock stock" | xargs -P2 -L1 bash -c '[ -f fuzz_$1.py ] && echo "$0: $(timeout 100 /tmp/apps/$0/.venv/bin/python fuzz_$1.py $RANDOM 40 2>&1 | tail -3 | cut -c1-600)"'
  /tmp/apps/4-ecs/.venv/bin/python alerts_payments.py | cut -c1-200 ;;
long) # 25 min (the differential test fails about once in 60,000 examples, see the issue "four rare differences"): six state machines with 10,000 examples each, the differential test, 36,000 seeds of shared instances
  clone /tmp/longrun; cd /tmp/longrun; export PYTHONPATH=/tmp/longrun/python; f=tests/integration/test_shared_instances.py
  sed -e 's/for seed in range(500):/for seed in range(10000, 18000):/' -e 's/for seed in range(block \* 250, (block + 1) \* 250):/for seed in range(20000 + block * 5000, 25000 + block * 5000):/' $f > tests/integration/test_shared_long.py
  python -m pytest -q --timeout=0 -n 3 --dist worksteal -p no:logging -p no:cacheprovider tests/integration/test_shared_long.py -k "undoes_none_or_is_refused or versioned_instance_is_undone" 2>&1 | tail -1
  export HYPOTHESIS_PROFILE=long HYPOTHESIS_MAX_EXAMPLES=${EX:-10000}; I=tests/integration
  printf '%s\n' "$I/test_single_table_invariants.py::TestSingleTable" "$I/test_single_table_invariants.py::TestRuledSingleTable" "$I/test_model_invariants.py::TestMembers" "$I/test_model_invariants.py::TestRuledPydanticMembers" "$I/test_model_invariants.py::TestPydanticMembers" "$I/test_model_invariants.py::TestRuledMembers" "$I/test_backend_differential.py" |
    xargs -P3 -I{} bash -c 'echo "{}: $(python -m pytest -q --timeout=0 -p no:logging -p no:cacheprovider {} 2>&1 | tail -1)"' ;;
hostile) # 7 min: a proxy that breaks connections; histories and journals of cut calls; memory must stay level
  clone /tmp/long; cd /tmp/long; PYTHONPATH=/tmp/long/python HYPOTHESIS_PROFILE=long DYNAMOXY_HOSTILE_SECONDS=300 python -m pytest -q --timeout=0 -p no:logging --show-capture=no -p no:cacheprovider tests/integration/test_hostile_network.py -k "leave_nothing_behind or histories" 2>&1 | tail -4 ;;
sequences) # 10 min: long drawn sequences of calls with new seeds (#570: HookedSheet-never loaded may fail), and nested updates of random pydantic models
  clone /tmp/seqrun; cd /tmp/seqrun; export PYTHONPATH=/tmp/seqrun/python HYPOTHESIS_PROFILE=long
  for s in 1 2 3; do (export DYNAMOXY_TEST_SEED=$RANDOM; echo "seed $DYNAMOXY_TEST_SEED: $(timeout 1500 python -m pytest -q --timeout=0 -p no:cacheprovider -p no:logging tests/integration/test_every_sequence.py -k long_sequence tests/integration/test_element_rules.py 2>&1 | grep "^FAILED\|passed\|failed" | cut -c1-300)") & done; wait ;;
shared) # 10 min: tasks that share instances (ADR 0066): random rounds, then every order of requests, answers and cuts of short scripts
  clone /tmp/soak; R=$RANDOM; for p in 1 2 3 4; do python $H/shared_soak.py /tmp/soak $p${R}0000 ${SOAK:-300} & done; wait
  for a in "--cuts 0" "--cuts 1" "--cuts 2" "--cuts 0 --three"; do for p in 0 1 2; do PYTHONPATH=/tmp/soak/python python $H/orders/orders.py $p 3 $a --seconds 60 2>&1 | tail -n 1 | sed "s/^/$a: /" & done; wait; done ;;
fuzz) # 11 min: three targets, 600 s each at once
  clone /tmp/fuzzrun; cd /tmp/fuzzrun/fuzz; for t in expr partiql number; do mkdir -p corpus/$t; cargo +nightly fuzz build --debug-assertions $t > /tmp/fuzz-$t.log 2>&1; done
  for t in expr partiql number; do cargo +nightly fuzz run --debug-assertions $t corpus/$t seeds/$t -- -max_total_time=600 -timeout=2 -rss_limit_mb=1500 -dict=dict/$t.dict -print_final_stats=1 > /tmp/fuzz-$t.log 2>&1 & done; wait
  for t in expr partiql number; do echo "$t: $(grep Done /tmp/fuzz-$t.log)"; done; echo "crashes: $(find artifacts -type f 2>/dev/null | wc -l) (0)" ;;
probe) # 20 min, with nothing else running: the workload of the run on AWS, on MiniStack
  ms 4599; clone /tmp/probe; cd /tmp/probe; PYTHONPATH=/tmp/probe/python python scripts/probe_aws.py run --target ministack --endpoint http://127.0.0.1:4599 --limit 45 --out /tmp/probe-out 2>&1 | tee /tmp/probe.log | tail -25 ;;
packages) # 11 min on GitHub: every wheel and the sdist as release.yml builds them, with the smoke tests, on a branch to delete afterwards
  B=throwaway/build-check-$(git -C $SRC rev-parse --short HEAD); rm -rf /tmp/bc; git clone -q $SRC /tmp/bc; cd /tmp/bc; git remote set-url origin "$(git -C $SRC remote get-url origin)"; git switch -q -c $B
  python $H/mkbuild.py && sed -i "s#throwaway/build-check-0.10.0#$B#" .github/workflows/build-check.yml; git add -A; git -c user.name="$(git -C $SRC config user.name)" -c user.email="$(git -C $SRC config user.email)" commit -qm "ci: build and smoke-test the wheels without releasing (throwaway)"
  git -C $SRC fetch -q /tmp/bc $B && git -C $SRC push -q origin FETCH_HEAD:refs/heads/$B; echo "watch: gh run list --branch $B ; then gh run download ID --dir /tmp/dist ; uvx twine check --strict /tmp/dist/*/* ; git push origin --delete $B" ;;
stop) for p in $(pgrep -x ministack; pgrep -f "bin/ministack$"); do kill $p 2>/dev/null; done ;;
*) sed -n 2,7p "$0" ;;
esac
