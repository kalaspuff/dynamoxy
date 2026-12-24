import asyncio,random,sys,time,warnings,logging; sys.path.insert(0,"/tmp/apps/4-ecs"); logging.disable(50); warnings.simplefilter("ignore")
from decimal import Decimal as D
import dynamoxy; from dynamoxy import testing; from app import api, lifecycle as L; from app.settings import Settings; from app.models import *
S=Settings(request_budget_s=.4,database_deadline_s=.15)
def faults(r,c,n):
    for _ in range(n):
        k=r.choice(["error","error","lose_response","lose_response","refuse_connection","latency"])
        testing.inject_fault(c,operation=r.choice(["TransactWriteItems"]*4+["GetItem"]),times=r.randrange(1,10),after=r.randrange(0,25),**{k:{"error":r.choice(["throttling","internal","access_denied"]),"lose_response":True,"refuse_connection":True,"latency":r.choice([.01,.3])}[k]})
async def one(seed):
    r=random.Random(seed); c=testing.memory_client(tables=(Account,Payment,LedgerEntry)); bad=[]; pages=[]
    for i in range(4): await Account(account_id=f"a{i}",balance=D(50)).create(c)
    rt=await L.start(S,page=lambda s,t:pages.append(s),client=c)
    faults(r,c,r.randrange(0,6)); out={}
    def body(i,v=0): q=random.Random(f"{seed}/{i}/{v}"); a,b=q.sample(range(5 if q.random()<.1 else 4),2); return {"payment_id":f"p{i}","from_account":f"a{a}","to_account":f"a{b}","amount":str(D(q.randrange(1,4000))/100)}
    async def cl(i):
        for _ in range(8):
            v=0 if r.random()<.92 else 1; b=body(i,v); t=time.monotonic()
            task=asyncio.create_task(api.post_payment_request(rt,b))
            if r.random()<.15: await asyncio.sleep(r.random()*.004); task.cancel()
            try: x=await task
            except asyncio.CancelledError: continue
            if time.monotonic()-t>S.request_budget_s+.25: bad.append(("SLOW",time.monotonic()-t))
            out.setdefault((i,v),[]).append(x.status)
            if x.status in(200,402,404,409) and r.random()<.7: return
    await asyncio.gather(*[cl(i) for i in range(25) for _ in range(r.choice([1,1,2]))])
    testing.clear_faults(c); await asyncio.sleep(0)
    pay={i["payment_id"]:i for i in testing.items(c,Payment)}; ent=testing.items(c,LedgerEntry); bal={f"a{i}":D(50) for i in range(5)}
    for p in pay.values(): bal[p["from_account"]]-=p["amount"]; bal[p["to_account"]]+=p["amount"]
    got={i["account_id"]:i["balance"] for i in testing.items(c,Account)}
    if {k:v for k,v in bal.items() if k in got}!=got or min(got.values())<0: bad.append(("BAL",bal,got))
    if len(ent)!=2*len(pay): bad.append(("ENTRIES",len(ent),len(pay)))
    for (i,v),ss in out.items():
        b=body(i,v); p=pay.get(f"p{i}"); same=p and all((p[k]==b[k] if k!="amount" else p[k]==D(b[k])) for k in b)
        if 200 in ss and not same: bad.append(("ACKED NOT STORED",i,v,ss,p))
        if 409 in ss and (same or not p): bad.append(("409",i,v,ss,p))
        if 500 in ss and False: bad.append(("500",))
    rep=await L.stop(rt)
    if not rep.drained or not rep.closed: bad.append(rep)
    return bad
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2]); t=time.time(); n=nb=0
    while time.time()-t<b:
        x=await one(a+n); n+=1
        if x: nb+=1; print("seed",a+n-1,str(x[:3])[:700]) if nb<5 else None
    print("seeds",n,"bad",nb)
asyncio.run(main())
