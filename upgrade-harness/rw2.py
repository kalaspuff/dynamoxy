"""rw2.py PORT : 0.8.1 writes between the read and the write of main's rewrite() and patch(); nothing it wrote may go missing"""
import asyncio,json,sys,uuid,warnings,collections,faulthandler; warnings.simplefilter("ignore"); sys.path.insert(0,"/tmp/up/h"); faulthandler.dump_traceback_later(100,exit=True)
import dynamoxy as dx, rw2m; from rw2m import MODELS,HOOKED,HOOK
port=sys.argv[1]; pre=f"w{uuid.uuid4().hex[:5]}-"
OPS="save put update updkey batch writer txsave txput txupdate txkey extra txextra other rmother raw delete recreate".split()
async def main():
    async with dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("t","t"),table_prefix=pre) as c:
        await c.create_tables(*MODELS.values())
        p=await asyncio.create_subprocess_exec("/tmp/up/old/bin/python","/tmp/up/h/oldw.py",port,pre,stdin=-1,stdout=-1)
        async def old(m,k,op):
            p.stdin.write((json.dumps([m,k,op])+"\n").encode()); await p.stdin.drain(); return (await p.stdout.readline()).decode().strip()
        res=collections.Counter(); bad=[]
        for name,M in MODELS.items():
            t=c.table(name.lower()+"tab"); H=HOOKED[name]
            for op in [o for o in OPS if not("Uni" in name and o in("batch","writer"))]:
                for how in("rewrite","rewrite-new","rewrite-big","rewrite-same","patch-hook","patch-key"):
                    k=f"{op}-{how}"; await c.model(M).create(M(k=k,u=k)); await t.update({"k":k},dx.F("keep").set("k"),dx.F("other").set("before"),*([dx.F("extra").set("before")] if how!="rewrite-new" else [])); done=[]; after=[]
                    async def between(x):
                        if x.k==k and not done: done.append(await old(name,k,op)); after.append(await t.get({"k":k},consistent=True))
                    try:
                        if how in("rewrite","rewrite-new","rewrite-big"):
                            async def f(x):
                                if x.k!=k: return None
                                n=x.note; await between(x); x.note=n+("+R" if how!="rewrite-big" else "+"+"R"*5000); x.mine="R"; return x
                            r=await c.model(M).rewrite(f)
                        elif how=="rewrite-same":  # returns the item changed in what 0.8.1 does not touch only
                            async def f(x):
                                if x.k!=k: return None
                                await between(x); x.mine="R"; return x
                            r=await c.model(M).rewrite(f)
                        elif how=="patch-hook":
                            HOOK[0]=between; r=await c.model(H).patch({"k":k},{"mine":"R"},fields=dx.ALL_FIELDS)
                        else: # by key, no read: directly after 0.8.1's
                            await between(M(k=k,u=k)); r=await c.model(M).patch({"k":k},{"mine":"R"},fields=dx.ALL_FIELDS)
                        r="ok"
                    except dx.DynamoxyError as e: r=type(e).__name__
                    end=await t.get({"k":k},consistent=True); a=after[0] if after else None; res[how,r]+=1; why=[]
                    if done!=["ok"]: why.append(f"0.8.1: {done}")
                    if a is None:
                        if end is not None: why.append(f"resurrected {end}")
                    elif end is None: why.append("gone")
                    else:
                        for f_,v in a.items():
                            if f_ in("_wid","ver","ua","mine"): continue
                            want=v+("+R" if how!="rewrite-big" else "+"+"R"*5000) if f_=="note" and how in("rewrite","rewrite-new","rewrite-big") and r=="ok" else v
                            if end.get(f_)!=want: why.append(f"{f_}: {v!r} by 0.8.1, now {str(end.get(f_))[:30]!r}")
                        for f_ in end:
                            if f_ not in a and f_!="mine": why.append(f"{f_} came back: {end[f_]!r}")
                        if r=="ok" and end.get("mine")!="R": why.append("main's change is missing")
                    if why: bad.append((name,op,how,r,why))
            u=await c.model(M).verify_unique() if "Uni" in name else None
            if u and (u.missing or u.orphaned or u.duplicates): bad.append((name,"guards",len(u.missing),len(u.orphaned),[o.reason for o in u.orphaned][:3]))
        for name,M in MODELS.items():  # the other way: 0.8.1 saves what it read before main's rewrite
            for how in("rewrite","patch"):
                k="stale-"+how; t=c.table(name.lower()+"tab"); await c.model(M).create(M(k=k,u=k)); await old(name,k,"load")
                async def g(x): x.mine="R"; return x if x.k==k else None
                await (c.model(M).rewrite(g) if how=="rewrite" else c.model(M).patch({"k":k},{"mine":"R"},fields=dx.ALL_FIELDS))
                o=await old(name,k,"stale"); e=await t.get({"k":k},consistent=True); print(f"  0.8.1's stale save after main's {how} of {name}: {o[:60]}; main's change",e.get("mine"))
        p.stdin.close(); await p.wait()
        print("cases",sum(res.values()),dict(res)); print("BAD",len(bad)); [print("  ",*b) for b in bad[:40]]
asyncio.run(main())
