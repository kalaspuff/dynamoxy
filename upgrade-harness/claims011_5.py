import asyncio, dynamoxy
from collections import UserDict
from dynamoxy import *
from dynamoxy.testing import memory_client, inject_fault
class U(Model, table="shop"):
    pk: Attr[str]=partition_key(); x: Attr[int]=field(default=0); m: Attr[dict[str,int]]=field(default_factory=dict)
    ver: Attr[str]=version()
    @before_save
    def cnt(self): self.x+=1
async def tr(n,a):
    try: print(n,str(await a)[:150])
    except BaseException as e: print(n,type(e).__name__,str(e)[:150])
async def main():
    async with memory_client(tables=(U,)) as c:
        r=c.model(U); u=await r.create(U(pk="1")); print("x",u.x)
        with inject_fault(c,"PutItem",error="ThrottlingException") if False else __import__("contextlib").nullcontext(): pass
        await tr("create again",r.create(U(pk="1")))
        v=U(pk="1"); await tr("refused",r.create(v)); print("counter after refusal",v.x)
        t=c.table("shop")
        for st in ('SELECT pk FROM shop WHERE m.date = 1','SELECT pk FROM shop WHERE pk IN (\'a\',)','SELECT size FROM shop',"SELECT pk FROM shop WHERE pk = '1';","UPDATE shop SET x = if_not_exists(x, 0) + 1 WHERE pk = '1'","INSERT INTO shop VALUE ?"):
            f=c.execute
            await tr(st,f(st) if '?' not in st else f(st,{"pk":"9"}))
        seen=[0]
        @c.on("operation.failed")
        async def audit(ev):
            seen[0]+=1
            if seen[0]<50: 
                try: await c.table("nonexistent").put({"pk":"a"})
                except Exception: pass
        await tr("fail",c.table("nope").put({"pk":"1"})); await asyncio.sleep(.3); print("hook calls",seen)
        with dynamoxy.collect() as rec:
            async def slow(q,n): await asyncio.sleep(1); return await n(q)
            c.use(slow)
            try:
                async with asyncio.timeout(.02): await r.get(U.pk.eq("1"))
            except TimeoutError: pass
        print("collected", rec.calls)
asyncio.run(main())
