#!/bin/bash
# mut1.sh FILE.py id tests... : runs tests of the checkout's tests dir against one mutant in a private copy
f=$1; i=$2; shift 2
d=/tmp/mut/one/$f.$i; rm -rf $d; mkdir -p $d; cp -r ${SRC:-/home/agent/workspace}/{python,tests,pyproject.toml,scripts,examples,docs,README.md} $d/ 2>/dev/null
cd $d; export PATH=/home/agent/workspace/.venv/bin:$PATH PYTHONPATH=$d:$d/python PYTHONDONTWRITEBYTECODE=1
python - $f $i <<'P'
import sys,ast; sys.path.insert(0,"/tmp/mut"); import gen
f,i=sys.argv[1:]; ref=open(f"/tmp/mut/repo/python/dynamoxy/{f}").read(); t=ast.parse(ref); s=gen.sites(t)[int(i)]; print("MUTANT",i,s[2],s[1],s[5][:100]); s[0]()
open(f"python/dynamoxy/{f}","w").write(ast.unparse(ast.fix_missing_locations(t)))
P
ulimit -d 2000000; timeout 60 pytest -q -x -n 0 -p no:cacheprovider -m "not e2e" "$@" 2>&1 | grep -E "^(FAILED|ERROR|[0-9]+ (passed|failed))|passed|failed" | cut -c1-220
rm -rf $d
