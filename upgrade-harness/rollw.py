"""worker: rollw.py PORT PREFIX LOG SECONDS SEED EXCLUDED_OPS(csv)"""
import asyncio, json, os, random, sys, time, warnings, faulthandler
warnings.simplefilter("ignore"); sys.path.insert(0,"/tmp/up/h")
import dynamoxy as dx; from dynamoxy import attr; from roll_models import V,C,B
V2=C2=B2=None
if hasattr(dx.Repository,"rewrite"):  # models with a hook: patch() reads, runs it and saves the difference
    class V2(V,table="v"):
        @dx.before_save
        async def hook(self): await asyncio.sleep(random.random()*.01)
    class C2(C,table="c"):
        @dx.before_save
        async def hook(self): await asyncio.sleep(random.random()*.01)
    class B2(B,table="b"):
        @dx.before_save
        async def hook(self): await asyncio.sleep(random.random()*.01)
K_=lambda m,k:{{"v":"vid","c":"cid","b":"bid"}[dx.schema_of(m.model_class).table_name if hasattr(dx.schema_of(m.model_class),"table_name") else m.model_class.__name__[0].lower()]:k}
port,pre,log,secs,seed,excl=sys.argv[1:7]; faulthandler.dump_traceback_later(float(secs)+20,exit=True)
NEW=hasattr(dx.Repository,"delete_many"); SIDE="old" if os.path.basename(sys.prefix)=="old" else "new"; me=SIDE+seed; rnd=random.Random(seed); fd=os.open(log,os.O_CREAT|os.O_APPEND|os.O_WRONLY)
L=lambda *a: os.write(fd,(json.dumps(a)+"\n").encode()); excl={x.split(":")[-1] for x in excl.split(",") if ":" not in x or x.startswith(SIDE+":")}
FAIL=(dx.VersionConflictError,dx.UniqueConstraintError,dx.TransactionCanceledError,dx.ConditionalCheckFailedError,dx.ItemNotFoundError,dx.ItemAlreadyExistsError,dx.TransportError,dx.TransactionConflictError)+((dx.ItemsNotDeletedError,) if NEW else ())
vk=lambda: f"v{rnd.randrange(8)}"; ck=lambda: f"c{rnd.randrange(6)}"; mail=lambda: f"m{rnd.randrange(14)}"; tokf=log+".tok"
async def main():
    c=dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("test","test"),table_prefix=pre)
    v,co,b=c.model(V),c.model(C),c.model(B); v2,co2,b2=(c.model(V2),c.model(C2),c.model(B2)) ; ctr=acked=0; blk=asyncio.Lock(); end=time.time()+float(secs)
    async def load(m,k): r=await m.batch_get([K_(m,k)],consistent=True); return r[0] if r else None
    kid={V:"vid",C:"cid",B:"bid",V2:"vid",C2:"cid",B2:"bid"}
    async def vsave(i):
        k=vk(); x=await load(v,k); 
        if x is None: return
        x.ops=x.ops|{i}; x.n+=1
        if rnd.random()<.4: x.email=mail()
        L("start",i,"vsave",[k]); await x.save()
    async def vupd(i):
        k=vk(); x=await load(v,k)
        if x is None: return
        a=[V.ops.add({i}),V.n.add(1)]; 
        if rnd.random()<.4 and "upd_email" not in excl: a.append(V.email.set(mail()))
        L("start",i,"vupd",[k]); await x.update(*a)
    async def vupdkey(i): k=vk(); L("start",i,"vupdkey",[k]); await v.update(K_(v,k),V.ops.add({i}),V.n.add(1))
    async def vdel(i):
        k=f"d{rnd.randrange(6)}"; x=await load(v,k)
        if x is None: return
        if rnd.random()<.25: L("start",i,"del",[k]); await (v.delete_many([x]) if NEW and rnd.random()<.6 else x.delete() if rnd.random()<.6 else v.delete(K_(v,k))); return
        x.ops=x.ops|{i}; x.n+=1; L("start",i,"dsave",[k])
        await (x.save() if rnd.random()<.5 else x.update(V.ops.add({i}),V.n.add(1)))
    async def vtx(i):
        a,d=rnd.sample(range(8),2); x,y=await load(v,f"v{a}"),await load(v,f"v{d}"); 
        if x is None or y is None: return
        k=ck(); L("start",i,"vtx",[f"v{a}",f"v{d}",k]); t=c.transaction(token=pre+i if rnd.random()<.5 else None)
        x.ops=x.ops|{i}; x.n+=1; t.save(x); t.update(y,V.ops.add({i}),V.n.add(1)); t.update(K_(co,k),C.ops.add({i}),C.n.add(1),model=C); await t.commit()
    async def vswap(i):  # moves an address from one item to another in one transaction is one write per guard: free it, then claim
        k=vk(); x=await load(v,k)
        if x is None: return
        L("start",i,"vswap",[k]); t=c.transaction(); t.update(x,V.ops.add({i}),V.n.add(1),*([V.email.set(mail())] if "upd_email" not in excl else [])); await t.commit()
    async def cupd(i): k=ck(); L("start",i,"cupd",[k]); await co.update(K_(co,k),C.ops.add({i}),C.n.add(1),C.log.append([i]))
    async def ctwo(i):   # two updates of one instance at once
        k=ck(); x=await load(co,k); a,d=i+"a",i+"b"
        for y in(a,d): L("start",y,"ctwo",[k])
        async def one(y):
            try: await x.update(C.ops.add({y}),C.n.add(1),C.log.append([y])); L("ack",y,"ctwo")
            except dx.WriteOutcomeUnknownError: L("unk",y,"ctwo")
            except FAIL as e: L("fail",y,"ctwo",type(e).__name__)
        await asyncio.gather(one(a),one(d))
    async def ctok(i):   # counters with tokens, repeated by any version
        rep=None
        if rnd.random()<.5 and os.path.exists(tokf):
            ls=open(tokf).read().split("\n"); rep=rnd.choice(ls[-6:-1] or [None]) if len(ls)>1 else None
        if rep: i,k=rep.split()
        else: k=ck(); f=os.open(tokf,os.O_CREAT|os.O_APPEND|os.O_WRONLY); os.write(f,f"{i} {k}\n".encode()); os.close(f)
        L("start",i,"ctok",[k]); t=c.transaction(token=pre+i); t.update(K_(co,k),C.ops.add({i}),C.n.add(1),C.log.append([i]),model=C)
        try: await t.commit()
        except dx.IdempotentParameterMismatchError: L("mismatch",i,me); return
        L("ack",i); return
    async def batch(i):  # this worker alone writes seq of its items, in every way; main's rewrite() and patch() write their other fields
        nonlocal ctr,acked
        async with blk:
            ks=[f"{me}-{j}" for j in range(3)]; have={x.bid:x for x in await b.batch_get([K_(b,k) for k in ks],consistent=True)}
            for k in ks:
                if acked and (k not in have or have[k].seq<acked): L("err",i,"batch",f"OVERWRITTEN {k} {have.get(k)} acked {acked}")
            ctr+=1; how=rnd.choice(["batch","batch","save","put","upd","tx","txupd"]) if len(have)==3 else "batch"; L("bstart",me,ctr)
            for x in have.values(): x.seq=ctr
            if how=="batch" and rnd.random()<.6:
                if NEW:   # one instance put for each item, changed after put()
                    async with c.batch_writer() as w:
                        x=B(bid="x",seq=ctr)
                        for k in ks: x.bid=k; x.seq=ctr; await w.put(x); x.seq=-1
                else:
                    async with c.batch_writer() as w:
                        for k in ks: await w.put(B(bid=k,seq=ctr))
            elif how=="batch": await b.batch_put([B(bid=k,seq=ctr) for k in ks])
            elif how in("tx","txupd"):
                t=c.transaction(); [t.put(have[k]) if how=="tx" else t.update(K_(b,k),B.seq.set(ctr),model=B) for k in ks]; await t.commit()
            else:
                for k in ks: await (have[k].save() if how=="save" else b.put(have[k]) if how=="put" else b.update(K_(b,k),B.seq.set(ctr)))
            acked=ctr; L("back",me,ctr)
    async def rewr(i):
        async def f(x): await asyncio.sleep(random.random()*.005); x.touched+=1; return x
        for m in(co,b): await m.rewrite(f)
        def g(x): x.note=i; return x
        await v.rewrite(g,**({"on_error":lambda e,x:None}))
    async def patch(i):
        z=rnd.choice([f"{a}{n}-{j}" for a in("old","new") for n in range(1,10) for j in range(3)]) if B2 else None
        m,k,M=rnd.choice([(v,vk(),V),(co,ck(),C),(v2,vk(),V),(co2,ck(),C),(b2,z,B2)])
        if M is B2: await m.patch({"bid":k},{"touched":rnd.randrange(99)},fields=dx.ALL_FIELDS); return
        await m.patch(K_(m,k),{"note":i},fields=dx.ALL_FIELDS)
    async def chg(i):
        k=ck(); x=await load(co,k); x.note=i; await x.update(*dx.changes(x))
    async def cut(i):  # cut after it may have been sent, then the same call again on the instance
        if not os.environ.get("CUTC") or rnd.random()<.5: k=vk(); m=v
        else: k=ck(); m=co
        x=await load(m,k)
        if x is None: return
        M=type(x); L("start",i,"cut",[k]); up=M is C or rnd.random()<.5; acts=[M.ops.add({i}),M.n.add(1)]+([C.log.append([i])] if M is C else [])
        if not up: x.ops=x.ops|{i}; x.n+=1
        f=lambda:(x.update(*acts) if up else x.save()); was=False
        for t in(.002+rnd.random()*.015,.002+rnd.random()*.02,None):
            try:
                async with asyncio.timeout(t): await f(); break
            except TimeoutError: was=True
            except FAIL as e:
                if was: raise dx.WriteOutcomeUnknownError(str(e)) from None
                raise
    async def read(i):  # everything the other version wrote so far decodes
        for m in(v,co,b): [x async for x in m.scan()]
    ops=[read,vsave,vsave,vupd,vupdkey,vdel,vtx,vswap,cupd,ctok,ctok,batch,batch]+([ctwo] if NEW else [])+([rewr,patch,patch,chg] +[rewr,patch,patch,cut,cut] if hasattr(dx.Repository,"rewrite") else [])
    ops=[o for o in ops if o.__name__ not in excl]; j=0
    async def loop(w):
        nonlocal j
        while time.time()<end:
            j+=1; i=f"{me}-{j}"; o=rnd.choice(ops)
            try: await o(i)
            except dx.WriteOutcomeUnknownError as e: L('unk',i,o.__name__)
            except FAIL as e: o is read or L("fail",i,o.__name__,type(e).__name__)
            except dx.WriteOutcomeUnknownError as e: L("unk",i,o.__name__)
            except Exception as e: L("err",i,o.__name__,f"{type(e).__name__}: {str(e)[:300]}")
            else: L("ack",i,o.__name__) if o not in(ctok,read) else None
    await asyncio.gather(*(loop(w) for w in range(4))); await c.close()
asyncio.run(main())
