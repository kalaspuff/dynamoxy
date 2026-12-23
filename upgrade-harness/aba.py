"""an update by key sent again after a lost answer, another writer in between, and a stale save (memory backend)"""
import asyncio,warnings; warnings.simplefilter("ignore")
import dynamoxy as dx; from dynamoxy import testing, Attr, Model, partition_key, field, version
class A(Model,table="aba"): k: Attr[str]=partition_key(); note: Attr[str]=field(default=""); n: Attr[int]=field(default=0); ver: Attr[str]=version()
async def main():
    async with testing.memory_client() as c:
        await c.create_tables(A); r=c.model(A); await r.create(A(k="1")); get=lambda:r.get({"k":"1"},consistent=True)
        testing.inject_fault(c,operation="UpdateItem",lose_response=True); testing.inject_fault(c,operation="UpdateItem",latency=.3)
        t=asyncio.create_task(r.update({"k":"1"},A.note.set("x")))
        while (s:=await get()).note!="x": await asyncio.sleep(.005)
        o=await get(); o.n+=1; await o.save(); await t; s.note="y"
        try: await s.save(); print(dx.__version__,"stale save passed; n =",(await get()).n)
        except dx.VersionConflictError: print("refused")
asyncio.run(main())
