import json,sys,collections,os
ROOT=os.environ.get("R","/tmp/mut/repo5")
for f in sys.argv[1:]:
    rs={}
    for d in ("res","res5"):
        p=f"/tmp/mut/{d}/{f}.jsonl"
        if os.path.exists(p):
            for l in open(p): r=json.loads(l); rs[r["i"]]=r
    rs.pop(-1,None); print(f,dict(collections.Counter(r["st"] for r in rs.values())))
    src=open(f"{ROOT}/python/dynamoxy/{f}").read().split("\n"); fn=last=None
    for r in sorted(rs.values(),key=lambda r:(r["line"],r["i"])):
        if r["st"]=="noticed": continue
        if r["func"]!=fn: fn=r["func"]; print("##",fn)
        if r["line"]!=last: last=r["line"]; print(f'{last}: {src[last-1].strip()[:140]}')
        print(f'   [{r["i"]}] {r["st"][0]} {r["kind"]} | {r["desc"][:90]}')
