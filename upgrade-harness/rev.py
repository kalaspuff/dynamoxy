"""checks the review's findings on the notes (memory backend); run with each version"""
import asyncio,warnings,logging; warnings.simplefilter("ignore"); logging.disable(50)
import dynamoxy as dx; from dynamoxy import testing, Attr, Model, partition_key, field, updated_at
from datetime import datetime
class S(Model,table="sss"): pk: Attr[str]=partition_key(template="SHOP#{shop_id}"); shop_id: Attr[str]; n: Attr[int]=field(default=0)
class P(Model,table="ppp"): k: Attr[str]=partition_key(); n: Attr[int]=field(default=0); at: Attr[datetime]=updated_at()
class U(Model,table="uuu"): k: Attr[str]=partition_key(); t: Attr[str]=field(default="t"); e: Attr[str]=field(default="e"); te: Attr[str]=field(template="{t}!{e}",unique=True)
async def att(n,f):
    try: r=await f(); print(f"{n:32} ok {str(r)[:110]}")
    except Exception as e: print(f"{n:32} {type(e).__name__}: {str(e)[:130]}")
async def main():
    async with testing.memory_client() as c:
        await c.create_tables(S,P,U); s,p=c.model(S),c.model(P)
        await att("get('s1')",lambda:s.get("s1")); await att("get dict",lambda:s.get({"pk":"s1"})); await att("update('s1')",lambda:s.update("s1",S.n.add(1))); await att("delete('s1')",lambda:s.delete("s1"))
        await att("get field dict",lambda:s.get({"shop_id":"s1"})); await att("delete field dict",lambda:s.delete({"shop_id":"s1"}))
        await att("update('SHOP#s1')",lambda:s.update("SHOP#s1",S.n.add(1)))
        async def tx():
            t=c.transaction(token="tok"); t.update({"k":"1"},P.n.add(1),model=P); await t.commit()
        await P(k="1").create(c); await att("tx",tx)
        calls=[]
        async def mw(r,nxt): calls.append(r.operation); return await nxt(r)
        c._middleware.append(mw); await att("tx repeated",tx); print("   calls",calls)
        testing.inject_fault(c,operation="GetItem",error="AccessDeniedException",times=1); await att("tx repeated, no GetItem",tx)
        t=c.table("ppp")
        await att("batch 3 with a duplicate",lambda:t.batch_write(puts=[{"k":"a"},{"k":"b"},{"k":"a"}]))
        await t.batch_write(puts=[{"k":f"x{i}","n":i,"at":"2026-01-01T00:00:00.000000Z"} for i in range(40)])
        cur=(await p.scan().page_size(3).page()).cursor
        for i in(0,1): await att(f"whole scan's cursor in segment {i}",lambda:p.scan().segment(i,2).after(cur).page())
        cur2=(await p.scan().segment(0,2).page_size(3).page()).cursor
        await att("segment's cursor in whole scan",lambda:p.scan().after(cur2).page())
        await U(k="1",e="a").create(c); await U(k="2",e="b").create(c); await c.table("uuu").update({"k":"2"},dx.F("e").set("a"),dx.F("te").set("t!a"))
        await att("repair with a duplicate",lambda:c.model(U).repair_unique())
        if hasattr(dx,"ALL_FIELDS"): await att("  skip_duplicates",lambda:c.model(U).repair_unique(skip_duplicates=True))
asyncio.run(main())
