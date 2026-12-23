"""which old call forms warn, raise or pass silently on main"""
exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Rest,K.Cust,K.Ord,K.U"))
C='''
import warnings
from w1c import attempt
R=c.model(K.Rest); U=c.model(K.U)
async def W(n,f):
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        async def g():
            r=f(); return await r if hasattr(r,"__await__") else r
        r=await attempt(g()); out[n]=[str(r)[:90],sorted({x.category.__name__ for x in w})]
await W("get(a,b)",lambda:R.get("a","b")); await W("get(kw)",lambda:R.get(pid="a",sk="b")); await W("get(dict)",lambda:R.get({"pid":"a","sk":"b"}))
await W("Model.key(a,b)",lambda:K.Rest.key("a","b")); await W("Model.key(kw)",lambda:K.Rest.key(pid="a",sk="b"))
await W("query(kw)",lambda:R.query(pid="a").all()); await W("query index kw",lambda:c.model(K.Ord).query(index=K.Ord.by_status,status=K.Color.RED).all())
await W("batch_get tuples",lambda:R.batch_get([("a","b")])); await W("batch_get dicts",lambda:R.batch_get([{"pid":"a","sk":"b"}])); await W("Get(M,a,b)",lambda:c.transact_get(dx.Get(K.Rest,"a","b")))
await W("exists(a,b)",lambda:R.exists("a","b")); await W("update(tuple)",lambda:R.update(("a","b"),K.Rest.note.set("x"),upsert=True)); await W("update(str)",lambda:U.update("a",K.U.note.set("x")))
await W("delete(dict)",lambda:R.delete({"pid":"a","sk":"b"})); await W("collection kw",lambda:c.collection(K.Cust,K.Ord).query(cid="q").all()); await W("tx.delete(tuple,model)",lambda:c.transaction().delete(("a","b"),model=K.Rest).commit())
await W("count(kw)",lambda:R.count(pid="a")); await W("filter bool-ish enum text",lambda:c.model(K.Ord).scan().filter(K.Ord.status=="red").all())
out["ValidationError is a ValueError"]=issubclass(dx.ValidationError,ValueError)
'''
a,b=py("old",C),py("new",C)
for k in a: print(f"{k:28}",a[k],"|",b[k])
