import asyncio,random,sys,time,warnings,logging,hashlib; sys.path.insert(0,"/tmp/apps/2-erase"); logging.disable(50); warnings.simplefilter("ignore")
import dynamoxy; from dynamoxy import testing; from app import services as S, erasure as E; from app.models import *
OPS=["TransactWriteItems"]*4+["GetItem","Query","UpdateItem","PutItem","DeleteItem","BatchWriteItem"]
def faults(r,c,n):
    for _ in range(n):
        k=r.choice(["error","error","lose_response","lose_response","refuse_connection"])
        testing.inject_fault(c,operation=r.choice(OPS),times=r.randrange(1,12),after=r.randrange(0,20),**{k:{"error":r.choice(["throttling","internal","access_denied"]),"lose_response":True,"refuse_connection":True}[k]})
async def one(seed):
    r=random.Random(seed); c=testing.memory_client(tables=MODELS); bad=[]; h=lambda s:hashlib.sha256(s.encode()).hexdigest()
    for a in ("A","B"): await S.sign_up(c,a,"n",f"sub{a}",f"{a}@x")
    ack={"A":{},"B":{}}; keys={"A":set(),"B":set()}
    faults(r,c,r.randrange(0,5))
    async def add(a,i):
        em=f"m{r.randrange(90)}@x"; bd=r.choice([None,f"b{r.randrange(60)}"])
        for _ in range(4):
            try: m=await S.add_member(c,a,f"m{i}","n",em,bd); ack[a][f"m{i}"]=m.email; return
            except dynamoxy.DynamoxyError: await asyncio.sleep(0)
            except Exception as e:
                if type(e).__module__!="app.errors": raise
                return
    async def chg(a,i):
        em=f"m{r.randrange(90)}@x"
        try:
            m=await S.change_member_email(c,a,f"m{i}",em); ack[a][f"m{i}"]=m.email
        except dynamoxy.DynamoxyError: ack[a].pop(f"m{i}",None); touched.add((a,f"m{i}"))
        except Exception as e:
            if type(e).__module__!="app.errors": raise
    async def key(a,i):
        try: await S.create_api_key(c,a,h(f"{r.randrange(40)}"),"k")
        except dynamoxy.DynamoxyError: pass
        except Exception as e:
            if type(e).__module__!="app.errors": raise
    touched=set()
    def ops(n):
        o=[]; used=set()
        for _ in range(n):
            a=r.choice("AAB"); i=r.randrange(70)
            f=r.choice([add,add,add,chg,key])
            if f is not key and (a,i) in used: continue
            used.add((a,i)); o.append(f(a,i))
        return o
    for _ in range(3): await asyncio.gather(*ops(40))
    n=0; rep=None
    async def erase(last):
        try:
            t=asyncio.create_task(E.erase_account(c,"A",time_budget=r.choice([None,None,0,.001])))
            if not last and r.random()<.35: await asyncio.sleep(r.random()*.02); t.cancel()
            return await t
        except (dynamoxy.DynamoxyError,asyncio.CancelledError): return None
        except Exception as e:
            if type(e).__name__!='AccountNotFoundError': raise
    for run in range(12):
        last=run>6
        if last: testing.clear_faults(c)
        elif r.random()<.7: faults(r,c,r.randrange(0,5))
        res=await asyncio.gather(*[erase(last) for _ in range(1 if last else r.choice([1,1,2,3]))],*ops(15))
        rep=next((x for x in res if isinstance(x,E.ErasureReport) and x.completed),None)
        for x in res:
            if isinstance(x,E.ErasureReport) and (x.members_erased<0 or x.members_erased>x.members_total): bad.append(("COUNTS",x))
        if rep: break
    testing.clear_faults(c)
    if not rep: bad.append(("NEVER COMPLETED",res[0]))
    await asyncio.sleep(0)
    items=testing.items(c,"workspace")
    left=[i for i in items if i["pk"]=="ACCOUNT#A" or (i["pk"].startswith("APIKEY#") and i["account_id"]=="A") or (i["pk"].startswith("_unique#") and "ACCOUNT#A" in str(i))]
    if left: bad.append(("LEFT",left[:2]))
    if rep and (rep.members_erased!=rep.members_total or rep.api_keys_erased!=rep.api_keys_total): bad.append(("REPORT",rep))
    B={i["member_id"]:i["email"] for i in items if i["pk"]=="ACCOUNT#B" and i.get("sk","").startswith("MEMBER#")}
    for k,v in ack["B"].items():
        if k not in B or (B[k]!=v and ("B",k) not in touched): bad.append(("LOST",k,v,B.get(k)))
    for M in (Account,Member):
        p=await c.model(M).verify_unique()
        if p.missing or p.orphaned or p.duplicates or p.invalid: bad.append(('GUARDS',p))
    try: await S.sign_up(c,"C","n","subA","A@x")
    except Exception as e: bad.append(("SUBDOMAIN",repr(e)))
    await c.close(); return bad
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2]); t=time.time(); n=nb=0
    while time.time()-t<b:
        x=await one(a+n); n+=1
        if x: nb+=1; print("seed",a+n-1,str(x[:3])[:700]) if nb<5 else None
    print("seeds",n,"bad",nb)
asyncio.run(main())
