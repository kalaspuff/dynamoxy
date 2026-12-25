import json,sys,collections
f=sys.argv[1]; k=set(sys.argv[2].split(",")) if len(sys.argv)>2 else {"survived"}
rs={}
for l in open(f"/tmp/mut/res/{f}.jsonl"): r=json.loads(l); rs[r["i"]]=r
print(f,dict(collections.Counter(r["st"] for r in rs.values())))
src=open(f"/tmp/mut/repo/python/dynamoxy/{f.removesuffix('.emu')}").read().split("\n")
last=None; fn=None
for r in sorted(rs.values(),key=lambda r:(r["line"],r["i"])):
    if r["st"] in k:
        if r["func"]!=fn: fn=r["func"]; print("##",fn)
        if r["line"]!=last: last=r["line"]; print(f'{last}: {src[last-1].strip()[:130]}')
        print(f'      [{r["i"]}] {r["kind"]} | {r["desc"][:100]}'+("" if r.get("full",True) else f' ({r["sel"]}/{r["cov"]})')+(" UNCOVERED" if r["st"]=="uncovered" else ""))
