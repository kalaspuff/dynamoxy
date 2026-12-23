"""each behaviour that changes without an error, a warning or a type error: old | new"""
exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Rest,K.U,K.K,K.Round,K.RoundLine"))
CODE='''
from w1c import attempt
from dynamoxy import testing
t="{T}"
R=c.model(K.Rest)
async def tok(i,note):
    x=c.transaction(token=t+"tok"); x.create(K.Rest(pid=t+"tok",sk="s",note=note)); return await attempt(x.commit())
await tok(1,"a"); out["token repeated with another body"]=await tok(1,"b")
m=testing.memory_client(); await m.create_tables(K.Rest)
testing.inject_fault(m,operation="TransactWriteItems",error="conflict",times=20)
x=m.transaction(); x.put(K.Rest(pid="1",sk="s")); out["injected conflict"]=(await attempt(x.commit()))[:40]
x=K.K(u=K.UU,d=K.date(2026,1,1),exp=K.T); await c.model(K.K).put(x); out["ttl on the written instance"]=str(x.exp)
x=K.Rest(pid=t+"b",sk="s"); await R.batch_put([x]); out["_wid of a batch put"]="_wid" in (await c.table("plans").get({"pid":t+"b","sk":"s"}))
y=c.transaction(); y.put(K.Rest(pid=t+"p",sk="s")); await y.commit(); out["_wid of a transaction's put"]="_wid" in (await c.table("plans").get({"pid":t+"p","sk":"s"}))
w=m.batch_writer(flush_size=2)
try:
    async with w: await w.put(K.Rest(pid="z0",sk="s")); raise RuntimeError
except RuntimeError: pass
for i in range(1,6): await w.put(K.Rest(pid=f"z{i}",sk="s"))
out["items stored by a writer used after its block raised"]=len(await m.table("plans").scan().all())
from datetime import datetime
'''
import time
T=uuid.uuid4().hex[:6]
a=py("old",CODE.replace("{T}",T+"o")); b=py("new",CODE.replace("{T}",T+"n"))
for k in a: print(f"{k:55} {str(a[k])[:120]} | {str(b[k])[:120]}")
