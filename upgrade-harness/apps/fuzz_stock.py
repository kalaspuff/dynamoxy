import asyncio,random,sys,time,warnings,logging,tempfile,os,io,csv; sys.path.insert(0,"/tmp/apps/6-stock"); logging.disable(50); warnings.simplefilter("ignore")
import dynamoxy; from dynamoxy import testing
from app.models import *; from app import orders as O, stock as S, imports as I, catalogue as C; from app.errors import *
M=(Stock,Order,Delivery,DeliveryApplied,Article); RP=dynamoxy.RetryPolicy(max_attempts=4,base_delay=.001,max_delay=.004)
E=(dynamoxy.DynamoxyError,)
def faults(r,c,n,ops=("TransactWriteItems",)*4+("GetItem","UpdateItem","BatchWriteItem","BatchWriteItem","Query")):
    for _ in range(n):
        k=r.choice(["error","error","lose_response","lose_response","refuse_connection","latency"])
        testing.inject_fault(c,operation=r.choice(ops),times=r.randrange(1,10),after=r.randrange(0,30),**{k:{"error":r.choice(["throttling","internal","access_denied"]),"lose_response":True,"refuse_connection":True,"latency":r.choice([.001,.003])}[k]})
async def stock_part(seed):
    r=random.Random(seed); c=testing.memory_client(tables=M,retry=RP); bad=[]
    keys=[(f"w{i}",f"a{j}") for i in range(2) for j in range(3)]
    for w,a in keys: await Stock(warehouse=w,article=a,on_hand=30,available=30).create(c)
    dl=[Delivery(delivery_id=f"d{i}",warehouse=(k:=r.choice(keys))[0],article=k[1],quantity=r.randrange(1,9)) for i in range(8)]
    for d in dl: await d.create(c)
    faults(r,c,r.randrange(0,7)); applied=set(); told={}; accepted=set(); corr=[]
    def lines(o): q=random.Random(f"{seed}/{o}"); return [O.LineRequest(w,a,q.randrange(1,12)) for w,a in q.sample(keys,q.randrange(1,5))]
    async def rep(f):
        for _ in range(6):
            t=asyncio.create_task(f())
            if r.random()<.15: await asyncio.sleep(r.random()*.003); t.cancel()
            try: return await t
            except E+(asyncio.CancelledError,): await asyncio.sleep(0)
    async def order(o):
        x=await rep(lambda:O.reserve(c,o,lines(o)))
        if x and x.accepted: accepted.add(o)
        if r.random()<.6:
            for f in r.choice([(O.ship,),(O.release,),(O.ship,O.release)]):
                try:
                    y=await rep(lambda:f(c,o))
                    if y: told.setdefault(o,set()).add(y.status)
                except OrderStateError: pass
    async def deliver(d):
        for _ in range(r.randrange(1,3)):
            if (await rep(lambda:S.apply_delivery(c,d.delivery_id))) is not None: applied.add(d.delivery_id)
    def okinv():
        for i in testing.items(c,Stock):
            if i["reserved"]>i["on_hand"] or i["reserved"]<0 or i["available"]!=i["on_hand"]-i["reserved"]: bad.append(("INV",i))
    async def watch():
        while True: okinv(); await asyncio.sleep(.001)
    w=asyncio.create_task(watch())
    await asyncio.gather(*[order(f"o{i}") for i in range(12) for _ in range(r.choice([1,1,2]))],*[deliver(d) for d in dl for _ in range(r.choice([1,2]))]); testing.clear_faults(c); w.cancel(); okinv()
    st={(i["warehouse"],i["article"]):i for i in testing.items(c,Stock)}; od={i["order_id"]:i for i in testing.items(c,Order)}; ap={i["delivery_id"] for i in testing.items(c,DeliveryApplied)}
    for o in accepted:
        if o not in od: bad.append(("ACCEPTED LOST",o))
    for o,s in told.items():
        if len(s)>1 or od[o]["status"] not in s: bad.append(("BOTH",o,s))
    if not applied<=ap: bad.append(("APPLIED LOST",))
    for k in keys:
        h=30+sum(d.quantity for d in dl if d.delivery_id in ap and (d.warehouse,d.article)==k); rs=0
        for o in od.values():
            for l in o["lines"]:
                if (l["warehouse"],l["article"])==k:
                    if o["status"]=="shipped": h-=l["quantity"]
                    if o["status"]=="reserved": rs+=l["quantity"]
        if (st[k]["on_hand"],st[k]["reserved"])!=(h,rs): bad.append(("SUM",k,st[k],h,rs))
    x=await S.correct_count(c,*keys[0],counted=500,shown=int(st[keys[0]]["on_hand"])); y=await S.correct_count(c,*keys[0],counted=600,shown=1)
    if not x.corrected or y.corrected: bad.append(("COUNT",x,y))
    await c.close(); return bad
async def import_part(seed):
    r=random.Random(seed); c=testing.memory_client(tables=M,retry=RP); bad=[]; n=r.randrange(1,400); fd,p=tempfile.mkstemp(); os.close(fd); rows=[]
    for i in range(n): rows.append([f"a{r.randrange(9)}","w1",f"d{i}" if r.random()<.97 else f"d{r.randrange(i+1)}",str(r.randrange(1,99)),r.choice(["x","","ü\nz","y,\"q"])] if r.random()<.98 else r.choice([["a","w1",f"e{i}","-1","t"],["a"],["a","w1","","3","t"]]))
    with open(p,"w",newline="",encoding="utf-8") as f: csv.writer(f).writerows(rows)
    faults(r,c,r.randrange(0,5),("BatchWriteItem",)); rej=io.StringIO()
    try: res=await I.import_deliveries(c,p,rejects=rej,chunk_size=r.choice([25,60,100]),workers=(w:=r.choice([1,4])))
    except BaseExceptionGroup as g: res=None
    testing.clear_faults(c); have={i["delivery_id"]:i for i in testing.items(c,Delivery)}
    if res:
        rl={int(x.split("\t")[0]) for x in rej.getvalue().splitlines()}
        if res.lines!=n or res.stored+res.rejected!=n or len(rl)!=res.rejected: bad.append(("TALLY",res,n,len(rl)))
        ln=0; last={}
        with open(p,newline="",encoding="utf-8") as f:
            rd=csv.reader(f)
            for x in rd: 
                if len(x)==5 and x[2] and x[3].isdecimal(): last.setdefault(x[2],[]).append((rd.line_num,x))
        for d,xs in last.items():
            if len(xs)==1:
                l,x=xs[0]
                ok=d in have and have[d]["quantity"]==int(x[3]) and have[d]["supplier_text"]==x[4]
                if not ok and l not in rl: bad.append(("MISSING NOT REPORTED",d,l,have.get(d)))
            elif w==1 and not any(l in rl for l,_ in xs) and have[d]["quantity"]!=int(xs[-1][1][3]): bad.append(("NOT THE LAST",d))
    os.unlink(p); await c.close(); return bad
async def cat_part(seed):
    r=random.Random(seed); c=testing.memory_client(tables=M,retry=RP,cursor_secret="s"*40); bad=[]; n=r.randrange(1,160)
    for i in range(n): await C.add_article(c,Article(article_id=f"a{i:04}",supplier_id=r.choice("ST"),ean=f"{i:013}",supplier_ref=f"r{i}"))
    tok=None; seen=[]
    while True:
        pg=await C.supplier_page(c,"S",tok); seen+=[a.article_id for a in pg.articles]; tok=pg.cursor
        if not tok: break
    if seen!=sorted(i["article_id"] for i in testing.items(c,Article) if i.get("supplier_id")=="S"): bad.append(("PAGE",))
    faults(r,c,r.randrange(0,4),("TransactWriteItems",)*3+("Query",)); renamed={}
    async def change():
        rp=c.model(Article)
        for _ in range(6):
            i=f"a{r.randrange(n):04}"
            try:
                a=await rp.get(Article.article_id.eq(i),consistent=True)
                if a: await asyncio.sleep(0); await rp.update(a,Article.name.set("n"),Article.ean.set(f"{r.randrange(10**6,10**7):013}"),condition=Article.article_id.exists())
            except E: pass
            await asyncio.sleep(0)
    async def rm():
        for k in range(8):
            t=asyncio.create_task(C.remove_supplier(c,"S"))
            if k<6 and r.random()<.3: await asyncio.sleep(r.random()*.004); t.cancel()
            try: x=await t
            except E+(asyncio.CancelledError,): await asyncio.sleep(0); continue
            if not x.left: return True
    ok,_=await asyncio.gather(rm(),change()); testing.clear_faults(c); x=await C.remove_supplier(c,"S")
    its=testing.items(c,Article) if False else testing.items(c,"articles")
    if x.left or any(i.get("supplier_id")=="S" for i in its): bad.append(("LEFT",x))
    u=await c.model(Article).verify_unique()
    if u.missing or u.orphaned or u.duplicates or u.invalid: bad.append(("GUARDS",u))
    await c.close(); return bad
async def main():
    a,b=int(sys.argv[1]),float(sys.argv[2])
    for f in (stock_part,import_part,cat_part):
        t=time.time(); n=nb=0
        while time.time()-t<b/3:
            x=await f(a+n); n+=1
            if x: nb+=1; print("seed",a+n-1,f.__name__,str(x[:3])[:600]) if nb<4 else None
        print(f.__name__,"seeds",n,"bad",nb)
asyncio.run(main())
