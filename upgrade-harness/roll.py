"""python roll.py PORT SECONDS SEED [excluded ops] : rolling deploy, then the checks"""
import collections, json, os, random, signal, subprocess, sys, time, uuid, boto3
port,secs,seed=sys.argv[1],float(sys.argv[2]),int(sys.argv[3]); excl=sys.argv[4] if len(sys.argv)>4 else "-"
pre=f"r{uuid.uuid4().hex[:5]}-"; log=f"/tmp/up/roll-{seed}.log"; [os.path.exists(f) and os.remove(f) for f in(log,log+".tok")]
rnd=random.Random(seed); pport=str(4700+(int(port)-4591)*60+seed%50)
px=subprocess.Popen(["/tmp/up/old/bin/python","/tmp/up/h/proxy.py",pport,port,os.environ.get("LOSS","0.03")])
def py(v,code):
    p=subprocess.run([f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python","/tmp/up/h/w2.py",port,pre],input=code,capture_output=True,text=True,timeout=30)
    if p.returncode: raise SystemExit(v+p.stderr[-2500:])
    return json.loads(p.stdout)
try:
    py("old",'''
from roll_models import V,C,B
await c.create_tables(V,C,B)
for i in range(8): await c.model(V).create(V(vid=f"v{i}",email=f"i{i}"))
for i in range(6): await c.model(V).create(V(vid=f"d{i}",email=f"d{i}"))
for i in range(6): await c.model(C).create(C(cid=f"c{i}"))
''')
    if "stream" in sys.argv:
        boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{port}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test").update_table(TableName=pre+"v",StreamSpecification=dict(StreamEnabled=True,StreamViewType="NEW_IMAGE"))
    def start(v,s):
        v="new" if "newonly" in sys.argv else v
        return subprocess.Popen([f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python","/tmp/up/h/rollw.py",pport,pre,log,str(secs),str(s),excl],stderr=subprocess.PIPE,text=True)
    ps=[start(v,s) for v,s in(("old",1),("old",2),("new",3),("new",4))]; t=time.time()
    for v,s in(("old",5),("new",6)):  # killed in the middle, and replaced
        time.sleep(secs/3); q=ps.pop(rnd.choice([0,1]) if v=="old" else -1); q.send_signal(signal.SIGKILL); q.wait(); ps.append(start(v,s)) if time.time()-t<secs*.5 else None
    for q in ps:
        _,e=q.communicate(timeout=secs+30)
        if q.returncode: print("WORKER",q.returncode,e[-1500:])
    if "rollback" in sys.argv:  # every new process is gone, 0.8.1 alone goes on with what they left
        ps=[start("old",s) for s in(7,8,9)]
        for q in ps:
            _,e=q.communicate(timeout=secs+30)
            if q.returncode: print("WORKER",q.returncode,e[-1500:])
finally: px.kill()
S=[json.loads(x) for x in open(log)]; start={}; res=collections.defaultdict(set); errs=collections.Counter(); bs=collections.defaultdict(int); ba=collections.defaultdict(int); mm=set(); kinds=collections.Counter()
for x in S:
    if x[0]=="start": start.setdefault(x[1],(x[2],x[3]))
    elif x[0]=="bstart": bs[x[1]]=max(bs[x[1]],x[2])
    elif x[0]=="back": ba[x[1]]=max(ba[x[1]],x[2])
    elif x[0]=="mismatch": mm.add(x[1])
    else:
        res[x[1]].add(x[0])
        if len(x)>2: kinds[(x[1][:3],x[2],x[0]+(":"+x[3][:140] if x[0] in("err","fail") else ""))]+=1
db=boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{port}",region_name="us-east-1",aws_access_key_id="t",aws_secret_access_key="t")
get=lambda t:[i for p in db.get_paginator("scan").paginate(TableName=pre+t,ConsistentRead=True) for i in p["Items"]]
vi={i["vid"]["S"]:i for i in get("v") if not i["vid"]["S"].startswith("_unique")}; ci={i["cid"]["S"]:i for i in get("c")}; bad=[]
have=lambda i:set(i.get("ops",{}).get("SS",[]))
deleted={k for i,(kd,ks) in start.items() if kd=="del" and "ack" in res[i] for k in ks}
for i,(kd,ks) in start.items():
    if kd=="del": continue
    seen=[i in have((vi if k[0] in "vd" else ci).get(k,{})) for k in ks if k[0]!="d" or k in vi]
    if not seen: continue
    r=res[i]
    if "ack" in r and not all(seen): bad.append(("LOST",i,kd,ks,seen))
    if len(set(seen))>1: bad.append(("TORN",i,kd,ks,seen))
    if r and r<={"fail"} and any(seen): bad.append(("FAILED BUT APPLIED",i,kd,ks))
for k in deleted:
    if k in vi: bad.append(("RESURRECTED",k))
for k,i in {**vi,**ci}.items():
    if int(i["n"]["N"])!=len(have(i)): bad.append(("COUNT",k,i["n"]["N"],len(have(i))))
    lg=[x["S"] for x in i.get("log",{}).get("L",[])]
    if len(lg)!=len(set(lg)): bad.append(("TWICE",k,[x for x in lg if lg.count(x)>1][:3]))
for i in get("b"):
    w=i["bid"]["S"].split("-")[0]
    if not ba[w]<=int(i["seq"]["N"]): bad.append(("BATCH LOST",i["bid"]["S"],i["seq"]["N"],ba[w],bs[w]))
A='''
from roll_models import V
r=await c.model(V).verify_unique(); out["r"]=[r.items,r.guards,[(m.attribute if hasattr(m,"attribute") else str(m)) for m in r.missing][:5],[(o.attribute,o.reason) for o in r.orphaned][:5],len(r.duplicates)]
'''
for v in("old","new"):
    r=py(v,A)["r"]
    if r[2] or r[3] or r[4]: bad.append(("GUARDS",v,r))
print(f"seed {seed} excl {excl}: ops {len(start)} acked {sum('ack' in r for r in res.values())} failed {sum(r=={'fail'} for r in res.values())} unknown {sum('unk' in r for r in res.values())} mismatch {len(mm)} deleted {len(deleted)}; BAD {len(bad)}")
for x in bad[:12]: print("   ",x)
if "-v" in sys.argv or any(k[2].startswith("err") for k in kinds):
    for k,n in sorted(kinds.items()): print("   ",n,k) if "-v" in sys.argv or k[2].startswith("err") else None

if "stream" in sys.argv and any(b[0] in("LOST","COUNT","TWICE") for b in bad):
    kw=dict(endpoint_url=f"http://127.0.0.1:{port}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test"); st=boto3.client("dynamodbstreams",**kw)
    arn=boto3.client("dynamodb",**kw).describe_table(TableName=pre+"v")["Table"]["LatestStreamArn"]; H=collections.defaultdict(list)
    for sh in st.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
        it=st.get_shard_iterator(StreamArn=arn,ShardId=sh["ShardId"],ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while it:
            r=st.get_records(ShardIterator=it,Limit=1000); it=r.get("NextShardIterator") if r["Records"] else None
            for x in r["Records"]:
                im=x["dynamodb"].get("NewImage",{}); H[im.get("vid",{}).get("S")].append(im)
    for b in bad:
        if b[0]!="LOST": continue
        for k in b[3]:
            seq=H[k]; idx=[n for n,im in enumerate(seq) if b[1] in have(im)]; print("history of",k,"around",b[1],"records",len(seq),"holding it",idx[:1],idx[-1:])
            for n in range(max(0,(idx or [0])[0]-4),min(len(seq),(idx or [0])[-1]+4)):
                p=have(seq[n-1]) if n else set(); im=seq[n]; print("   ",n,"+",sorted(have(im)-p),"-",sorted(p-have(im)),"n",im["n"]["N"],"ver",im["ver"]["S"][-8:],"wid",im.get("_wid"),"note",im.get("note"),im["email"]["S"],im["ua"]["S"][-16:])
