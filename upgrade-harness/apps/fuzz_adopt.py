import asyncio,random,sys,time,warnings,logging; sys.path.insert(0,"/tmp/apps/3-adopt"); logging.disable(50); warnings.simplefilter("ignore")
from datetime import *; from decimal import Decimal as D
import time, dynamoxy; from dynamoxy import testing; from app import vehicles as V, trips as T, reports as R, idle as I; from app.models import *
def faults(r,c,n):
    for _ in range(n):
        k=r.choice(["error","error","lose_response","lose_response","refuse_connection"])
        testing.inject_fault(c,operation=r.choice(["TransactWriteItems"]*3+["GetItem","Query","UpdateItem","PutItem"]),times=r.randrange(1,8),after=r.randrange(0,15),**{k:{"error":r.choice(["throttling","internal","access_denied"]),"lose_response":True,"refuse_connection":True}[k]})
ALLOWED={"VEH#":{"pk","sk","plate","status","odo"},"TRIP":{"pk","sk","km","driver","gsi1pk","gsi1sk"},"DAY#":{"pk","sk","km","trips"}}
async def one(seed):
    r=random.Random(seed); c=testing.memory_client(tables=(Vehicle,Trip,DaySummary)); bad=[]; now=datetime(2026,11,20,tzinfo=UTC)
    raw=c.table("fleet-events"); vs=[f"V{i}" for i in range(5)]
    for v in vs: await V.register_vehicle(c,"o",v,plate="p")
    broken=[("VEH#V0",s) for s in r.sample(["TRIP#yesterday#x","TRIP#2026-11-03T07:15:00Z","TRIP#2026-11-05T07:00:00Z#","TRIP#2026-11-03T07:15:00.5Z#a"],r.randrange(4))]
    for pk,sk in broken: await raw.put({"pk":pk,"sk":sk,"km":D(1),"driver":"d1","gsi1pk":"DRIVER#d1","gsi1sk":"zzz"})
    trips={}
    for i in range(r.randrange(5,40)):
        v=r.choice(vs[:4]); trips[v,f"t{i}"]=(now-timedelta(seconds=r.randrange(86400*r.choice([3,18,150]))),D(r.randrange(1,900))/10,f"d{r.randrange(3)}")
    faults(r,c,r.randrange(0,7)); ack=set(); status={}
    async def dev(k):
        s,km,d=trips[k]
        for _ in range(12):
            try:
                t=asyncio.create_task(T.record_trip(c,"o",k[0],start=s,trip_id=k[1],km=km,driver=d))
                if r.random()<.2: await asyncio.sleep(r.random()*.003); t.cancel()
                await t; ack.add(k)
                if r.random()<.7: return
            except (dynamoxy.DynamoxyError,asyncio.CancelledError): await asyncio.sleep(0)
    async def chg(v):
        for _ in range(3):
            s=r.choice(["active","service","sold"])
            try: await V.change_vehicle(c,"o",v,status=s); status[v]=s
            except dynamoxy.DynamoxyError: status[v]=None; return
            await asyncio.sleep(0)
    async def idle():
        for _ in range(2):
            try: idled.append((await I.mark_idle_vehicles(c,"o",now=now)).idled)
            except* dynamoxy.DynamoxyError: idled.append(None)
    idled=[]
    await asyncio.gather(*[dev(k) for k in trips for _ in range(r.choice([1,1,2]))],*[chg(v) for v in vs[:3]],idle())
    testing.clear_faults(c)
    for k in trips:
        if k not in ack:
            s,km,d=trips[k]; await T.record_trip(c,"o",k[0],start=s,trip_id=k[1],km=km,driver=d)
    its=testing.items(c,"fleet-events"); bk=set(broken)
    for i in its:
        a=ALLOWED[i["sk"][:4]]
        if set(i)!=a: bad.append(("ATTRS",i))
    by={(i["pk"],i["sk"]):i for i in its}
    for v in vs:
        tv={k:x for k,x in trips.items() if k[0]==v}
        o=by["ORG#o","VEH#"+v]
        if o["odo"]!=sum((x[1] for x in tv.values()),D(0)): bad.append(("ODO",v,o,sum(x[1] for x in tv.values())))
        days={}
        for x in tv.values(): d=x[0].date().isoformat(); a=days.get(d,(0,0)); days[d]=(a[0]+x[1],a[1]+1)
        got={i["sk"][4:]:(i["km"],i["trips"]) for i in its if i["pk"]=="VEH#"+v and i["sk"].startswith("DAY")}
        if got!=days: bad.append(("DAYS",v,got,days))
        # paging
        lo=now-timedelta(days=30); seen=[]; tok=None
        while True:
            p=await T.vehicle_trips(c,v,since=lo,until=now,page_size=r.randrange(1,6),token=tok); seen+=p.trips; tok=p.next_token
            if not tok: break
        w=sorted((k[1] for k,x in tv.items() if x[0].replace(microsecond=0)>=lo))
        if sorted(t.trip_id for t in seen)!=w or [t.start for t in seen]!=sorted((t.start for t in seen),reverse=True): bad.append(("PAGES",v,w,[t.trip_id for t in seen]))
    await I.mark_idle_vehicles(c,"o",now=now)
    for v in vs:
        s=(await V.get_vehicle(c,"o",v)).status; rec=any(k[0]==v and x[0]>=now-timedelta(days=90) for k,x in trips.items())
        if rec and v!="V0" and s=="idle" and v not in [y for z in idled if z for y in z] and None not in idled: bad.append(("IDLED",v))
        if not rec and v!="V0" and s=="active": bad.append(("NOTIDLE",v,s))
    rep=await R.month_report(c,"V0",2026,11)
    globals()["REP"]=rep
    await c.close(); return bad
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2]); t=time.time(); n=nb=0
    while time.time()-t<b:
        x=await one(a+n); n+=1
        if x: nb+=1; print("seed",a+n-1,str(x[:3])[:900]) if nb<5 else None
    print("seeds",n,"bad",nb,str(REP)[:300])
asyncio.run(main())
