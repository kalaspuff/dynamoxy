import sys; sys.argv=[sys.argv[0],sys.argv[1] if len(sys.argv)>1 else "4591"]
exec(open("/tmp/up/h/d1.py").read())
import uuid, kinds as K, time
tag=uuid.uuid4().hex[:5]; t0=time.time()
from concurrent.futures import ThreadPoolExecutor
pf={"old":f"o{tag}-","new":f"n{tag}-"}
par=lambda f:dict(zip(("old","new"),ThreadPoolExecutor(2).map(f,("old","new"))))
par(lambda v:run(v,pf[v],"setup"))
w=par(lambda v:run(v,pf[v],"write"))
VF=("ca","ua","ver")
strip=lambda r:{k:({f:x for f,x in v.items() if f not in VF} if isinstance(v,dict) else v) for k,v in r.items()}
dres(strip(w["old"]),strip(w["new"]),"write result old/new")
d0=par(lambda v:dump(pf[v])); diff(d0["old"],d0["new"],"RAW written old/new")
# undeclared attributes on every item but guards
for v in("old","new"):
    for t in TABLES:
        for page in db.get_paginator("scan").paginate(TableName=pf[v]+t):
            for it in page["Items"]:
                if next(iter(it[KEYS[t][0]].values()),"").__str__().startswith("_unique#"): continue
                it.update({"legacy_n":{"N":"1.50"},"legacy_attr":{"M":{"a":{"NS":["1","2"]},"b":{"NULL":True},"c":{"L":[{"B":b"\0\1"}]}}}}); db.put_item(TableName=pf[v]+t,Item=it)
other={"old":"new","new":"old"}
for step in ("read","scan"):
    own=par(lambda v:run(v,pf[v],step)); cross=par(lambda v:run(other[v],pf[v],step))
    for v in own: dres(own[v],cross[v],f"{step} data of {v}, by itself -> by {other[v]}")
for step in ("verify","save","verify","update","updkey"):
    b=par(lambda v:dump(pf[v])); r=par(lambda v:run(other[v],pf[v],step)); aft=par(lambda v:dump(pf[v]))
    for v in b:
        for k,x in r[v].items():
            if isinstance(x,str) and x[0]=="!" or step=="verify": print("  ",step,"of",v,"data by",other[v],k,str(x)[:330])
        diff(b[v],aft[v],f"{step} of {v}'s data by {other[v]}: before/after",skip=("note","n0te") if "upd" in step else ())
own=par(lambda v:run(v,pf[v],"read"));cross=par(lambda v:run(other[v],pf[v],"read"))
for v in own: dres(own[v],cross[v],f"after all: data of {v}")
r=par(lambda v:run("new",pf[v],"rewrite")); print("rewrite by new", r)
r=par(lambda v:run(v,pf[v],"save")); [print("  own save",v,k,x) for v in r for k,x in r[v].items() if isinstance(x,str)]
b=par(lambda v:dump(pf[v])); diff(b["old"],b["new"],"RAW final old/new",skip=())
r=par(lambda v:run(other[v],pf[v],"delete")); [print("  delete",v,"by other",k,x) for v in r for k,x in r[v].items() if isinstance(x,str)]
print("left after delete", {v:list(dump(pf[v])) for v in b}); print("took",round(time.time()-t0,1))

for v in pf:  # leaves nothing behind
    for t in TABLES: db.delete_table(TableName=pf[v]+t)
