import asyncio, dynamoxy
from dynamoxy import *
from dynamoxy.testing import memory_client
class U(Model, table="shop", entity="U"):
    pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="U#{n}"); n: Attr[str]; g: Attr[str]=field(default="g"); x: Attr[int]=field(default=0)
    byg=GlobalIndex(partition_key="g",projection=Projection.keys_only())
class S(Model, table="shop", entity=SortKeyPrefix("U#")):
    pk: Attr[str]=partition_key(); sk: Attr[str]=sort_key(template="U#{n}"); n: Attr[str]; g: Attr[str]=field(default="g")
    byg=GlobalIndex(partition_key="g",projection=Projection.keys_only())
class D(Model, table="dup"):
    k: Attr[str]=partition_key(); e: Attr[str]=field(unique=True)
async def main():
    async with memory_client(tables=(U,S)) as c:
        await c.model(U).create(U(pk="1",n="a")); await c.model(S).create(S(pk="2",n="b"))
        r=c.model(U); q=lambda: r.query(U.g.eq("g"),index=U.byg)
        for n,f in (("hydrate",lambda:q().hydrate().all()),("count",lambda:q().count()),("exists",lambda:q().exists()),("project",lambda:q().project(U.pk).all())):
            try: print(n,await f())
            except Exception as e: print(n,type(e).__name__,str(e)[:100])
    async with memory_client(tables=(D,)) as c:
        t=c.table("dup"); r=c.model(D)
        await r.create(D(k="1",e="a")); 
        guard=[i async for i in t.scan()]; g=[i for i in guard if "_owner" in i][0]; print(g)
        for owner in ({"k":5},{"k":"zz"},{"k":"1","z":"2"},"str"):
            await t.put({"k":"1","e":"a"}); await t.put({"k":"2","e":"a"}); await t.put({**g,"_owner":owner})
            try:
                v=await r.verify_unique(); p=await r.repair_unique(skip_duplicates=True); print(owner,"orphaned",len(v.orphaned),str(p)[:200])
                await r.update(D.k.eq("2"),D.e.set("b")); await r.repair_unique(); await r.update(D.k.eq("1"),D.e.set("c")); print("resolved")
                await r.update(D.k.eq("1"),D.e.set("a"))
            except Exception as e: print(owner,type(e).__name__,str(e)[:160])
asyncio.run(main())
