"""Overlapping puts of one instance with hooks (seal if unsealed; a token when empty), failing, cut or answered at random; cut patches between."""
import asyncio, random, sys, time, collections, dynamoxy
from dynamoxy import Attr, F, partition_key, field
from dynamoxy.testing import memory_client
class S(dynamoxy.Model, table="soak-hooks"):
    id: Attr[str]=partition_key(); number: Attr[str]=field(default=""); search: Attr[str]=field(default=""); other: Attr[int]=field(default=0)
class V(S, table="soak-hooks-v"):
    version: Attr[str]=dynamoxy.version()
class Boom(Exception): pass
async def round_(seed, M, trace=False):
    r=random.Random(seed); log=[]; n=0; plan={}
    async def mw(req,nxt):
        how=plan.get(asyncio.current_task(),"ok")
        if req.operation in("PutItem","BatchWriteItem","TransactWriteItems") and how!="ok":
            for _ in range(r.randint(0,6)): await asyncio.sleep(0)
            if how=="throttled": raise dynamoxy.ThrottlingError("x")
            if how=="unsent": raise asyncio.CancelledError
            if how=="cut": await nxt(req); raise asyncio.CancelledError
        if how=="patchcut" and req.operation in("PutItem","UpdateItem"): await nxt(req); raise asyncio.CancelledError
        return await nxt(req)
    async with memory_client(tables=(M,),retry=dynamoxy.RetryPolicy.none()) as c:
        c.use(mw); rows=c.model(M)
        def seal(o,_):
            if not o.number.startswith("#"): o.number="#"+o.number
            o.search="s"+o.number
        async def slow(o,_):
            how=plan.get(asyncio.current_task(),"ok")
            if how!="ok" or r.random()<.3:
                for _ in range(r.randint(0,3)): await asyncio.sleep(0)
            if how=="hook": raise Boom
        def op(o,_): o.number=o.number.removeprefix("#")
        [c.hooks.add("before_save",h,model=M) for h in ((seal,slow) if len(sys.argv)>3 else (slow,seal))]
        for p in("after_save","after_load"): c.hooks.add(p,op,model=M)
        await rows.table.put({"id":"1","number":"#0","search":"s#0"}); x=await rows.get(F("id").eq("1"))
        top=0
        async def call(kind):
            if kind=="batch": await rows.batch_put([x])
            elif kind=="tx":
                async with c.transaction() as tx: tx.put(x)
            else: await getattr(rows,kind)(x)
        async def check(what):
            it=await rows.table.get({"id":"1"},consistent=True)
            assert it["number"].startswith("#"),("plain",what,it)
            assert "##" not in it["number"] and it["search"]=="s"+it["number"],("inconsistent",what,it)
            return int(it["number"][1:])
        for _ in range(r.randint(2,5)):
            step=r.choice(("assign","patch","puts","puts","puts"))
            if step=="assign": n+=1; x.number=str(n); log.append(f"assign {n}")
            elif step=="patch":
                n+=1; t=asyncio.ensure_future(rows.patch(x,{"number":str(n)},fields=["number"])); how=r.choice(("ok","patchcut")); plan[t]=how
                res=(await asyncio.gather(t,return_exceptions=True))[0]; got=await check("patch"); log.append(f"patch {n} {how} {type(res).__name__} stored {got}")
                if got!=n: n+=1; x.number=str(n); log.append(f"assign {n}")
            else:
                ts=[]
                for _ in range(r.randint(1,3)):
                    k=r.choice(("save","put","put","batch","tx")); how=r.choice(("ok","throttled","throttled","unsent","cut","hook"))
                    if k=="batch" and any("patchcut" in l for l in log): k="put"   # it checks nothing (ADR 0066)
                    if k=="batch" and how in("cut","unsent"): how="throttled"   # nothing settles it (ADR 0066)
                    t=asyncio.ensure_future(call(k)); plan[t]=how; ts.append((k,how,t))
                    for _ in range(r.randint(0,4)): await asyncio.sleep(0)
                res=await asyncio.gather(*(t for *_,t in ts),return_exceptions=True)
                for (k,h,_),e in zip(ts,res):
                    log.append(f"{k} {h} {type(e).__name__}")
                    assert e is None or isinstance(e,(dynamoxy.DynamoxyError,asyncio.CancelledError,Boom,ExceptionGroup)) ,("raised",repr(e))
                await check("puts"); log.append(f"holds {x.number}")
        try: await rows.save(x)
        except (dynamoxy.ConditionalCheckFailedError) as e: return "refused",log
        got=await check("final")
        if got!=n: return "LOST",[*log,f"final {got} not {n}"]
        return "ok",log
async def main():
    seed,secs=int(sys.argv[1])*10**7,float(sys.argv[2]); end=time.time()+secs; c=collections.Counter(); shown=0
    while time.time()<end:
        for M in(S,V):
            try: o,log=await round_(seed,M)
            except AssertionError as e: o,log="BAD "+str(e.args[0][0]),[repr(e)]
            c[o]+=1
            if o not in("ok","refused") and shown<4: shown+=1; print(seed,M.__name__,o," | ".join(log)[:600])
        seed+=1
    print(dynamoxy.__file__,dict(c))
asyncio.run(main())
