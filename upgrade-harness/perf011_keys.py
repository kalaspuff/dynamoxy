import asyncio,time,statistics as st
import dynamoxy as dx
from dynamoxy import *
from dynamoxy.testing import memory_client
class A(Model, table="numkeys"):
    pk: Attr[str]=partition_key(); n: Attr[int]=sort_key(); x: Attr[str]=field(default="x"); g: Attr[str]=field(default="g")
    byg=GlobalIndex(partition_key="g",sort_key="n",projection=Projection.keys_only())
async def main():
    async with memory_client(tables=(A,)) as c:
        r=c.model(A); await r.batch_put([A(pk="p",n=i) for i in range(100)]); T=[];G=[]; ks=[A.key(A.pk.eq("p"),A.n.eq(i)) for i in range(100)]
        for _ in range(1200):
            t=time.perf_counter(); x=await r.query(A.g.eq("g"),index=A.byg).hydrate().all(); T.append(time.perf_counter()-t); assert len(x)==100
            t=time.perf_counter(); y=await r.batch_get(ks); G.append(time.perf_counter()-t); assert len(y)==100
        print(f"hydrate {st.median(T)*1e6:.0f} us  batch_get {st.median(G)*1e6:.0f} us")
asyncio.run(main())
