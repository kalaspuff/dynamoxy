"""patch cut (applied), then two overlapping puts, both answered, no hooks: is the patch kept?"""
import asyncio, dynamoxy
from dynamoxy import Attr, F, partition_key, field
from dynamoxy.testing import memory_client
class S(dynamoxy.Model, table="plain"):
    id: Attr[str]=partition_key(); a: Attr[int]=field(default=0); b: Attr[int]=field(default=0)
async def main():
    async with memory_client(tables=(S,)) as c:
        r=c.model(S); x=await r.create(S(id="1")); cut=True; order=[]
        first=asyncio.Event(); n=0
        async def mw(q,nxt):
            nonlocal n
            if cut and q.operation=="UpdateItem": await nxt(q); raise asyncio.CancelledError
            if q.operation=="PutItem":
                n+=1
                if n==2: await first.wait()      # the second put's request arrives last
            return await nxt(q)
        c.use(mw)
        try: await r.update(x,F("a").set(1))
        except asyncio.CancelledError: pass
        cut=False; x.b=2
        async def one(): await r.put(x); first.set()
        res=await asyncio.gather(one(),r.put(x),return_exceptions=True)
        print(dynamoxy.__file__.split("python/")[0], await r.table.get({"id":"1"},consistent=True), "instance",x.a,x.b,res)
asyncio.run(main())
