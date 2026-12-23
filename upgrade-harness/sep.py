exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Cust,K.U,K.Ord"))
py("old",'''
await c.model(K.Cust).create(K.Cust(cid="a#b",email="e@x"))
await c.model(K.Ord).create(K.Ord(cid="a#b",oid=1,placed=K.T))
await c.model(K.U).create(K.U(uid="1",email="x#y"))
''')
CODE='''
from w1c import attempt

async def A(f):
    async def g():
        r=f()
        return await r if hasattr(r,'__await__') else r
    return (await attempt(g()))
R=c.model(K.Cust); C=K.Cust; O=c.model(K.Ord)
if NEW:
    k=C.cid.eq("a#b"); kw=(k,); q=lambda m,*a,**x:m.query(*a,**x)
    out["get by field"]=await A(lambda: R.get(k)); out["exists"]=await A(lambda: R.exists(k)); out["batch_get"]=await A(lambda: R.batch_get([k]))
    out["key()"]=await A(lambda: R.key(k))
    out["update by field"]=await A(lambda: R.update(k,C.note.set("n"))); 
    out["query partition"]=await A(lambda: O.query(K.Ord.cid.eq("a#b")).count()); out["collection"]=await A(lambda: c.collection(C,K.Ord).query(C.cid.eq("a#b")).all())
out["get kwargs"]=await A(lambda: R.get(cid="a#b")); out["query kwargs"]=await A(lambda: O.query(cid="a#b").all())
out["raw key get"]=await A(lambda: R.batch_get([{"pk":"CUSTOMER#a#b","sk":"PROFILE"}]))
out["update raw key"]=await A(lambda: R.update({"pk":"CUSTOMER#a#b","sk":"PROFILE"},C.note.set("m")))
x=(await c.model(C).scan().all())[0]; out["refresh"]=await A(lambda: x.refresh()); out["update inst"]=await A(lambda: x.update(C.note.set("z"))); out["update email"]=await A(lambda: x.update(C.email.set("q")))
u=(await c.model(K.U).scan().all())[0]; out["U update note"]=await A(lambda: u.update(K.U.note.set("z"))); out["U update num"]=await A(lambda: u.update(K.U.num.set(4)))
out["U tenant"]=await A(lambda: u.update(K.U.tenant.set("t2")))
out["save"]=await A(lambda: x.save()); out["delete by field"]=await A(lambda: R.delete({"cid":"a#b"})) 
'''
import sys as _s
for v in("new",):
    r=py(v,CODE); print("==",v); [print(f"  {k:18}",str(x)[:230]) for k,x in r.items()]
