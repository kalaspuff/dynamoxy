import asyncio,random,sys,time,warnings,logging; sys.path.insert(0,"/tmp/apps/5-workers"); logging.disable(50); warnings.simplefilter("ignore")
from datetime import datetime,timedelta,UTC; from decimal import Decimal as D
import dynamoxy; from dynamoxy import testing
from app.models import *; from app.store import *; from app.intake import *; from app.assessment import *; from app.worker import run_worker; from app.report import write_shift_report
RP=dynamoxy.RetryPolicy(max_attempts=4,base_delay=.001,max_delay=.004)
def faults(r,c,n):
    for _ in range(n):
        k=r.choice(["error","error","lose_response","lose_response","refuse_connection","latency","latency"])
        testing.inject_fault(c,operation=r.choice(["TransactWriteItems"]*4+["GetItem","BatchGetItem"]),times=r.randrange(1,10),after=r.randrange(0,40),**{k:{"error":r.choice(["throttling","internal","conflict"]) if False else r.choice(["throttling","internal","access_denied"]),"lose_response":True,"refuse_connection":True,"latency":r.choice([.001,.005])}[k]})
def check(c,bad):
    for i in testing.items(c,Claim):
        e=i.get("estimate")
        if e is not None and e%1: # an assessment
            if int(e)!=i["decisions"]: bad.append(("OVERWROTE ADJUSTER",i["claim_id"],e,i["decisions"]))
async def one(seed):
    r=random.Random(seed); m=testing.memory_client(tables=MODELS,retry=RP); bad=[]; ids=[f"c{i}" for i in range(3)]
    st=ClaimStore(m)
    for i in ids: await st.open_claim(i)
    t0=datetime(2026,12,24,8,tzinfo=UTC); K=list(Kind)
    msgs=[Message(f"m{n}",r.choice(ids),r.choice(K),t0+timedelta(seconds=r.randrange(3000)),text=f"t{n}",label=f"l{r.randrange(3)}") for n in range(r.randrange(5,60))]
    queue=msgs*1; r.shuffle(queue); acked=set(); infl=[]
    async def receive():
        await asyncio.sleep(r.random()*.002)
        out=[queue.pop() for _ in range(min(len(queue),r.randrange(0,8)))]; 
        out+= [x for x in r.sample(msgs,min(2,len(msgs))) if r.random()<.2]
        infl.extend(out); return out
    async def ack(x):
        if r.random()<.1: raise RuntimeError("ack lost")
        acked.add(x.message_id)
    async def est(claim):
        await asyncio.sleep(r.random()*.004)
        return Estimate(D(claim.decisions)+D("0.5") if r.random()<.6 else D(claim.decisions)+D("0.25"),r.choice([Status.OPEN,Status.IN_REVIEW]))
    clients=[testing.memory_client(store=m.store,retry=RP) for _ in range(2)]
    faults(r,m,r.randrange(0,7)); dec={i:0 for i in ids}; unk=set()
    async def adj():
        w=testing.memory_client(store=m.store,retry=RP)
        for _ in range(r.randrange(0,8)):
            await asyncio.sleep(r.random()*.01); i=r.choice(ids)
            try: await record_decision(w,i,estimate=D(1000*(dec[i]+1)),adjuster="a"); dec[i]+=1
            except (dynamoxy.DynamoxyError,ContentionError): unk.add(i)
        await w.close()
    async def watch():
        while True: check(m,bad); await asyncio.sleep(.002)
    async def proc(c):
        for _ in range(r.randrange(1,4)):
            stop=asyncio.Event(); t=asyncio.create_task(run_worker(c,receive,ack,est,stop,grace=.3,interval=.003))
            await asyncio.sleep(r.random()*.05)
            if r.random()<.3: t.cancel()
            else: stop.set()
            t1=time.monotonic()
            try: await t
            except asyncio.CancelledError: pass
            if time.monotonic()-t1>1.6: bad.append(("SLOW STOP",time.monotonic()-t1))
    w=asyncio.create_task(watch()); await asyncio.gather(*[proc(c) for c in clients],adj()); testing.clear_faults(m)
    early=set(acked)
    items={i["claim_id"]:i for i in testing.items(m,Claim)}
    def has(x):
        i=items[x.claim_id]; k=x.message_id
        return {Kind.DOCUMENT:lambda:k in i.get("document_ids",()),Kind.CALL:lambda:k in i.get("call_ids",()),Kind.NOTE:lambda:k in i["notes_by_id"]}.get(x.kind,lambda:True)()
    for x in msgs:
        if x.message_id in early and not has(x): bad.append(("ACKED LOST",x))
    # deliver all that is left
    queue[:]=[x for x in msgs if x.message_id not in acked]; stop=asyncio.Event(); t=asyncio.create_task(run_worker(clients[0],receive,ack,est,stop,grace=1,interval=.003)); e=time.monotonic()+5
    while len(acked)<len(msgs) and time.monotonic()<e:
        await asyncio.sleep(.003)
        if not queue: queue[:]=[x for x in msgs if x.message_id not in acked]
    stop.set(); await t; w.cancel(); check(m,bad)
    if len(acked)<len(msgs): bad.append(("NEVER ACKED",len(msgs)-len(acked)))
    items={i["claim_id"]:i for i in testing.items(m,Claim)}
    for c in ids:
        i=items[c]; mm=[x for x in msgs if x.claim_id==c]; ex=lambda k:{x.message_id for x in mm if x.kind is k}
        if set(i.get("document_ids",()))!=ex(Kind.DOCUMENT) or set(i.get("call_ids",()))!=ex(Kind.CALL) or set(i["notes_by_id"])!=ex(Kind.NOTE): bad.append(("COUNTS",c))
        for l in ("l0","l1","l2"):
            lm=[x for x in mm if x.label==l and x.kind in (Kind.LABEL_SET,Kind.LABEL_REMOVE)]
            if lm:
                last=max(lm,key=lambda x:(x.at,x.message_id)); g=i["label_marks"].get(l)
                if g is None or g["present"]!=(last.kind is Kind.LABEL_SET): bad.append(("LABEL",c,l))
        if i["decisions"]<dec[c] or (c not in unk and i["decisions"]!=dec[c]): bad.append(("DECISIONS",c,i["decisions"],dec[c]))
    now=datetime.now(UTC); a=None
    for k in range(2):
        await write_shift_report(clients[0],now,now=now+timedelta(hours=2)); b=sorted(map(str,testing.items(m,ClaimHistory)))
        if a not in (None,b): bad.append("REPORT CHANGED")
        a=b
    if len(b)<3 and now.minute>0: bad.append(("REPORT",len(b)))
    for c in clients: await c.close()
    await m.close(); return bad
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2]); t=time.time(); n=nb=0
    while time.time()-t<b:
        x=await one(a+n); n+=1
        if x: nb+=1; print("seed",a+n-1,len(x),str(x[:3])[:700]) if nb<5 else None
    print("seeds",n,"bad",nb)
asyncio.run(main())
