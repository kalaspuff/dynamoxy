"""what each version calls for updates of unique fields and transactions (memory backend)"""
import asyncio,warnings,logging; warnings.simplefilter("ignore"); logging.disable(50)
import dynamoxy as dx; from dynamoxy import testing, Attr, Model, partition_key, field, version
class A(Model,table="aaa"): k: Attr[str]=partition_key(); u: Attr[str]=field(default="u",unique=True); n: Attr[int]=field(default=0)
class V(Model,table="vvv"): k: Attr[str]=partition_key(); u: Attr[str]=field(default="u",unique=True); n: Attr[int]=field(default=0); ver: Attr[str]=version()
class P(Model,table="ppp"): k: Attr[str]=partition_key(); n: Attr[int]=field(default=0)
async def main():
    async with testing.memory_client() as c:
        await c.create_tables(A,V,P); calls=[]
        async def mw(req,nxt): calls.append(req.operation); return await nxt(req)
        a=await A(k="1").create(c); v=await V(k="1").create(c); p=await P(k="1").create(c)
        c._middleware.append(mw)
        async def show(n,aw): calls.clear(); await aw; print(f"{n:34}",calls)
        await show("update unique, no version",a.update(A.u.set("x"))); await show("update unique, version",v.update(V.u.set("x"))); await show("update unique by key",c.model(A).update({"k":"1"},A.u.set("y")))
        async def tx(x,M): t=c.transaction(); t.update(x,M.n.add(1)); await t.commit()
        await show("transaction update, no version",tx(p,P)); await show("transaction update, version",tx(v,V))
asyncio.run(main())
