import asyncio, sys, dynamoxy
from dynamoxy import Attr, Model, partition_key, field
from dynamoxy.testing import memory_client
class C(Model, table="cards"):
    id: Attr[str]=partition_key(); note: Attr[str]=field(default="old"); n: Attr[int]=field(default=0)
    version: Attr[str]=dynamoxy.version()
class U(Model, table="users"):
    id: Attr[str]=partition_key(); note: Attr[str]=field(default="old"); n: Attr[int]=field(default=0)
async def run(M, order):
    async with memory_client() as c:
        await c.create_tables(M); r=c.model(M); x=M(id="1"); await r.put(x); x.n=1
        w,g=asyncio.Event(),asyncio.Event(); first=[None]; cut=[False]
        async def hook(o,_):
            if asyncio.current_task() is first[0] and not g.is_set(): w.set(); await g.wait()
        async def mw(q,nxt):
            res=await nxt(q)
            if cut[0] and q.operation=="PutItem": raise asyncio.CancelledError
            return res
        c.hooks.add("before_save",hook,model=M); c.use(mw)
        async def B():
            cut[0]=True
            try: await r.save(x)
            except asyncio.CancelledError: pass
            cut[0]=False
        if order=="B first": await B()
        first[0]=asyncio.create_task(r.save(x)); await w.wait()
        if order=="B during": await B()
        x.note="new"; g.set()
        try: await first[0]; out="returned"
        except Exception as e: out=type(e).__name__
        it=await r.table.get({"id":"1"},consistent=True)
        try: await r.save(x); again="ok"
        except Exception as e: again=type(e).__name__
        it2=await r.table.get({"id":"1"},consistent=True)
        print(M.__name__,order,out,"stored",it["note"],"| instance",x.note,"| save again",again,it2["note"])
print(dynamoxy.__file__)
for M in (C,U):
    for o in ("B during","B first","no cut"): asyncio.run(run(M,o))
