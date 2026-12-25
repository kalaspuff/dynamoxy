import asyncio, time, statistics as st, sys
import dynamoxy as dx
from dynamoxy import Attr, Model, field, partition_key, sort_key
from dynamoxy.testing import memory_client, create_tables
def mk(ent):
    class A(Model, table="tbl"+str(ent), **({"entity":"A"} if ent else {})):
        pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="A#{n:05d}"); n: Attr[int]; x: Attr[str]=field(default="x"); g: Attr[str]=field(default="g"); by_n=dx.GlobalIndex(partition_key="g",sort_key="n",projection=dx.Projection.keys_only())
    class B(Model, table="tbl"+str(ent), **({"entity":"B"} if ent else {})):
        pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="B#{n:05d}"); n: Attr[int]; y: Attr[str]=field(default="y"); g: Attr[str]=field(default="g"); by_n=dx.GlobalIndex(partition_key="g",sort_key="n",projection=dx.Projection.keys_only())
    return A,B
async def main():
    for ent in (True,False):
        A,B=mk(ent)
        if not ent:
            from dynamoxy import SortKeyPrefix
            class A(Model, table="tpp", entity=SortKeyPrefix("A#")):
                pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="A#{n:05d}"); n: Attr[int]; x: Attr[str]=field(default="x")
            class B(Model, table="tpp", entity=SortKeyPrefix("B#")):
                pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="B#{n:05d}"); n: Attr[int]; y: Attr[str]=field(default="y")
        async with memory_client(tables=(A,B)) as c:
            await c.model(A).batch_put([A(pk="p",n=i) for i in range(50)]); await c.model(B).batch_put([B(pk="p",n=i) for i in range(50)])
            q=c.collection(A,B); T=[]
            for _ in range(400):
                t=time.perf_counter(); r=await q.query(A.pk.eq("p")).all(); T.append(time.perf_counter()-t)
            print("collection", "names" if ent else "prefix", len(r), f"{st.median(T)*1e6:.0f} us")
            if ent:
                T=[]; await c.model(A).batch_put([A(pk="p",n=i) for i in range(100)])
                for _ in range(300):
                    t=time.perf_counter(); r=await c.model(A).query(A.g.eq("g"),index=A.by_n).hydrate().all(); T.append(time.perf_counter()-t)
                print("hydrate", len(r), f"{st.median(T)*1e6:.0f} us")
asyncio.run(main())
