import asyncio,csv,random,sys,tempfile,os,logging,warnings,time; sys.path.insert(0,"/tmp/apps/1-import"); logging.disable(50); warnings.simplefilter("ignore")
import dynamoxy; from dynamoxy import testing; from app.importer import import_catalogue; from app.catalogue import Product
def gen(r,day):
    rows=[];n=r.randrange(5,400); sup=[f"S{i}" for i in range(r.randrange(1,4))]; s=0
    fam=None
    for i in range(n):
        if fam is None or r.random()<.3: fam=(r.choice(sup),f"name{r.randrange(9)}",f"{r.randrange(100)}.5")
        rows.append([f"sku{r.randrange(n)}",fam[0],fam[1],fam[2],str(r.randrange(99)),f"2026-01-{day:02}T00:00:00+00:00"])
        if r.random()<BAD: rows[-1]=r.choice([["x"],[rows[-1][0],fam[0],fam[1],"NaN","1","z"],["a#b\ud800",fam[0],"n","1","1","2026-01-01T00:00:00+00:00"],["s","S#1","n","1","1","2026-01-01T00:00:00+00:00"]])
    return rows
BAD=0
def want(rows):
    w={}
    for i,x in enumerate(rows):
        if len(x)==6 and x[3]!="NaN" and "#" not in x[1] and "\ud800" not in x[0]: w[x[1],x[0]]=(x[2],int(x[4]))
    return w
ERR=["throttling","internal","timeout","access_denied","validation"]
async def one(seed):
    global BAD
    r=random.Random(seed); BAD=0 if r.random()<.6 else .01; c=testing.memory_client(tables=(Product,)); bad=[]
    held={}
    for day in (1,2):
        rows=gen(r,day); fd,p=tempfile.mkstemp(); os.close(fd)
        with open(p,"w",encoding="utf-8",errors="surrogateescape",newline="") as f: w=csv.writer(f); w.writerow(["sku","supplier id","name","price","stock","updated time"]); [w.writerow([v.replace("\ud800","\udc80") for v in x]) for x in rows]
        W=want(rows); clean=len(W)==len({(x[1],x[0]) for x in rows if len(x)==6}) and all(len(x)==6 and x[3]!="NaN" and "\ud800" not in x[0] and "#" not in x[1] for x in rows)
        for attempt in range(6):
            if attempt<5:
                for _ in range(r.randrange(0,5)):
                    kw=dict(operation=r.choice(["BatchWriteItem","BatchWriteItem","BatchWriteItem","Query","GetItem"]),times=r.randrange(1,60),after=r.randrange(0,6)); k=r.choice(["error","error","lose_response","refuse_connection","latency","unprocessed"])
                    if k=="unprocessed": kw["operation"]="BatchWriteItem"
                    kw[k]={"error":r.choice(["throttling","internal","access_denied"]),"latency":.001}.get(k,True)
                    try: testing.inject_fault(c,**kw)
                    except ValueError as e: raise
            t=asyncio.create_task(import_catalogue(c,p,run=f"day{day}")); kill=r.random()<.3 and attempt<5
            if kill:
                await asyncio.sleep(r.random()*.02); t.cancel()
            try: rep=await t
            except asyncio.CancelledError: rep=None
            except dynamoxy.DynamoxyError as e: rep=None
            testing.clear_faults(c)
            have={(i["supplier_id"],i["sku"]):(i["name"],int(i["stock"]),i["run"]) for i in testing.items(c,Product)}
            lost=[k for k in held if k not in have]
            if rep is None:
                if lost and not set(lost)<=set(held)-set(W): bad.append(("REMOVED A LISTED ONE",lost[:3]))
                continue
            ns={(x.supplier_id,x.sku) for x in rep.not_stored}
            for k,v in W.items():
                ok=k in have and have[k][:2]==v and have[k][2]==f"day{day}"
                if (not ok and k not in ns) or (attempt==0 and ok and k in ns): bad.append(("WRONG REPORT",attempt,k,v,have.get(k),k in ns))
            n=sum(h[2]==f"day{day}" for h in have.values())
            if n!=rep.stored: bad.append(("COUNT",rep.stored,n))
            if (rep.rejected or rep.not_stored) and rep.removed: bad.append("REMOVED AFTER A FAILURE")
            if rep.complete and rep.not_removed==0:
                sup={k[0] for k in W}
                if {k for k in have if k[0] in sup}!=set(W): bad.append(("STALE LEFT",))
                break
            if not clean and not rep.not_stored: break
        held={k:1 for k in {(i["supplier_id"],i["sku"]) for i in testing.items(c,Product)}}; os.unlink(p)
    await c.close(); return bad
import inspect
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2]); t=time.time(); n=0; nb=0
    while time.time()-t<b:
        x=await one(a+n); n+=1
        if x: nb+=1; print("seed",a+n-1,x[:3]) if nb<6 else None
    print("seeds",n,"bad",nb)
asyncio.run(main())
