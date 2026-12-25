#!/bin/bash
# cmp.sh script [cases]: runs the cases on the three versions side by side and prints where they differ
s=$1; shift
for v in new main rel; do timeout 300 /tmp/run.sh $v /tmp/x/d/$s.py "$@" > /tmp/o/d.$s.$v 2>&1 & done; wait
python3 - $s <<'P'
import re,sys
def load(v):
    d={}; k='?'
    for l in open(f'/tmp/o/d.{sys.argv[1]}.{v}'):
        m=re.match(r'(\w+): (.*)',l)
        if m: k=m[1]; d[k]=m[2]
        else: d[k]=d.get(k,'')+l
        d[k]=re.sub(r"'v': '[^']*'|v='[^']*'",'v',d[k])
    return d
a,b,c=map(load,('new','main','rel'))
for k in a:
    print('##',k); print('  new ',a[k][:900])
    if b.get(k)!=a[k]: print('  main',b.get(k,'')[:900])
    if c.get(k)!=b.get(k): print('  rel ',c.get(k,'')[:900])
P
