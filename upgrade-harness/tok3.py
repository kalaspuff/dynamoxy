"""one token for two different transactions that share a counter; refused transaction asked again; mismatch as proof"""
import asyncio,warnings,logging; warnings.simplefilter("ignore"); logging.disable(50)
from datetime import datetime
import dynamoxy as dx; from dynamoxy import testing, Attr, Model, partition_key, field, version, updated_at
class O(Model,table="ooo"): k: Attr[str]=partition_key(); note: Attr[str]=field(default="")
class C(Model,table="ccc"): k: Attr[str]=partition_key(); n: Attr[int]=field(default=0); at: Attr[datetime]=updated_at()
async def att(aw):
    try: await aw; return "ok"
    except Exception as e: return type(e).__name__
async def main():
    async with testing.memory_client() as c:
        await c.create_tables(O,C); K=lambda k:{"k":k}
        async def tx(o,tok,note="",n=1,cond=None,upsert=True):
            t=c.transaction(token=tok); t.create(O(k=o,note=note)); t.update(K("orders"),C.n.add(n),model=C,upsert=upsert,condition=cond); return await att(t.commit())
        print("first",await tx("o1","t1"),"| other order, same token",await tx("o2","t1"),"| o2 stored:",await c.table("ooo").get(K("o2")) is not None, "| n",(await c.table("ccc").get(K("orders")))["n"])
        cond=C.n>=5
        r=[await tx("o3","t3",cond=cond)]; await c.table("ccc").update(K("orders"),dx.F("n").set(9)); r.append(await tx("o3","t3",cond=cond)); print("refused, then possible, same token:",r, await c.table("ooo").get(K("o3")) is not None)
asyncio.run(main())
