"""long-lived 0.8.1 writer: oldw.py PORT PREFIX ; one JSON line [model, key, op] in, "ok" or an error out"""
import asyncio,json,sys,warnings; warnings.simplefilter("ignore"); sys.path.insert(0,"/tmp/up/h")
import dynamoxy as dx; from dynamoxy import F
from rw2m import MODELS
port,pre=sys.argv[1:3]
HELD={}
async def main():
    async with dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("t","t"),table_prefix=pre) as c:
        while True:
            l=await asyncio.to_thread(sys.stdin.readline)
            if not l: return
            name,k,op=json.loads(l); M=MODELS[name]; r=c.model(M); key={"k":k}
            try:
                x=(await r.batch_get([key],consistent=True)); x=x[0] if x else None
                acts=(M.note.set("old"),M.other.set("old"),M.tags.add({"old"}),M.extra.set("old"))
                def chg(x): x.note=x.other=x.extra="old"; x.tags=x.tags|{"old"}; return x
                if op=="save": await chg(x).save()
                elif op=="put": await r.put(chg(x))
                elif op=="update": await x.update(*acts)
                elif op=="updkey": await r.update(key,*acts)
                elif op=="batch": await r.batch_put([chg(x)])
                elif op=="writer":
                    async with c.batch_writer() as w: await w.put(chg(x))
                elif op in("txsave","txput","txupdate","txkey"):
                    t=c.transaction()
                    {"txsave":lambda:t.save(chg(x)),"txput":lambda:t.put(chg(x)),"txupdate":lambda:t.update(x,*acts),"txkey":lambda:t.update(key,*acts,model=M)}[op](); await t.commit()
                elif op=="extra": # only what main's model does not declare
                    await r.update(key,M.extra.set("old"))
                elif op=="txextra": t=c.transaction(); t.update(key,M.extra.set("old"),model=M); await t.commit()
                elif op=="load": HELD[name,k]=x
                elif op=="stale": await chg(HELD.pop((name,k))).save()
                elif op=="other": t=c.transaction(); t.update(key,M.other.set("old"),model=M); await t.commit()
                elif op=="rmother": t=c.transaction(); t.update(key,M.other.remove(),model=M); await t.commit()
                elif op=="raw": await c.table(M.__name__.lower()+"tab").update(key,*(F(a).set("old") for a in("note","other","extra")),F("tags").add({"old"}))
                elif op=="delete": await r.delete(key)
                elif op=="recreate": await r.delete(key); await r.create(M(k=k,note="old",other="old",tags={"old"},extra="old",u=x.u))
                print("ok",flush=True)
            except Exception as e: print(f"{type(e).__name__}: {str(e)[:150]}",flush=True)
asyncio.run(main())
