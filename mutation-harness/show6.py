import json,sys,collections
f=sys.argv[1]; lo,hi=int(sys.argv[2]),int(sys.argv[3]); full=len(sys.argv)>4
rs={}
for l in open(f"/tmp/mut/res/{f}.jsonl"): r=json.loads(l); rs[r["i"]]=r
src=open(f"/tmp/mut/repo/python/dynamoxy/{f}").read().split("\n"); fn=None; by=collections.defaultdict(list)
for r in sorted(rs.values(),key=lambda r:(r["line"],r["i"])):
    if r["st"]!="noticed" and lo<=r["line"]<=hi and r["i"]>=0 and not (full and r["st"]=="survived" and not r["full"]): by[r["func"],r["line"]].append(r)
for (g,n),v in by.items():
    if g!=fn: fn=g; print("##",g)
    print(f'{n}: {src[n-1].strip()[:110]} || '+" ".join(f'[{r["i"]}]{r["st"][0]}{"" if r.get("full",1) else "p"} {r["kind"]}:{r["desc"][:28]}' for r in v))
