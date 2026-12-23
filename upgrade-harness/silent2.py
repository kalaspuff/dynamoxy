"""what the merged fixes changed: error classes, hooks, instances behind their item (memory backend) ; run with each version"""
import asyncio,warnings; warnings.simplefilter("ignore")
import dynamoxy as dx; from dynamoxy import testing, Attr, Model, partition_key, field, version, updated_at
class A(Model,table="aaa"):
    k: Attr[str]=partition_key(); n: Attr[int]=field(default=0); note: Attr[str]=field(default=""); u: Attr[str]=field(default="u",unique=True)
class T(Model,table="ttt"):
    k: Attr[str]=partition_key(); n: Attr[int]=field(default=0); at: Attr[object]=field(default=None) if False else field(default="")
async def att(aw):
    try: return "ok: "+str(await aw)[:70]
    except BaseException as e: return " < ".join(x.__name__ for x in type(e).__mro__[:4])+": "+str(e)[:110]
async def main():
    async with testing.memory_client() as c:
        await c.create_tables(A,T); r=c.model(A); t=c.model(T); K=lambda k:{"k":k}
        await r.create(A(k="1",u="1")); await t.create(T(k="1"))
        async def unknown():
            testing.inject_fault(c,operation="UpdateItem",lose_response=True); return await att(t.update(K("1"),T.n.add(1)))
        print("lost answer of add():",await unknown())
        await c.table("ttt").put({"k":"bad","n":"x"}); print("undecodable:",await att(t.get(K("bad"))))
        class H(Model,table="hhh"):
            k: Attr[str]=partition_key()
            @dx.after_save
            async def after(self):
                testing.inject_fault(c,operation="GetItem",error="throttling",times=4); await t.get(K("1"))
        await c.create_tables(H); print("after_save hook's call throttled:",await att(c.model(H).save(H(k="7"))))
        # a write refused, sent again with its token once it can be made
        async def wd(): return await t.update(K("2"),T.n.add(1),token="tok-1") if dx.__version__ else None
        print("token of a refused update:",await att(wd())); await t.create(T(k="2")); print("   again:",await att(wd()))
        b=c.table("ttt")
        print("one key twice, 30 apart:",await att(b.batch_write(puts=[{"k":"d","n":i} if i in(0,29) else {"k":f"d{i}","n":i} for i in range(30)])) if hasattr(b,"batch_write") else None, (await b.get({"k":"d"})) )
        f=lambda **k: (lambda: dx.Client(**k))
        for name,g in {"endpoint http://":f(endpoint_url="http://"),"disabled=str":lambda: dx.LoggingConfig(disabled="batch.*"),"timeout None":f(timeout=None),"timeout inf":f(timeout=float("inf"))}.items():
            try: g(); print(name,"accepted")
            except Exception as e: print(name,type(e).__name__,str(e)[:100])
asyncio.run(main())
