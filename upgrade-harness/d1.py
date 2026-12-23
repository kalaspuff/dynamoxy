import json, subprocess, sys, re, boto3, base64
sys.path.insert(0,"/tmp/up/h")
PORT=sys.argv[1]
db=boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{PORT}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
import time
def run(v,prefix,cmd):
    t=time.time()
    p=subprocess.run([f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python","/tmp/up/h/w1.py",PORT,prefix,cmd],capture_output=True,text=True,timeout=20)
    print(f"[{v} {cmd} {prefix} {time.time()-t:.1f}s]",flush=True)
    if p.returncode: print(p.stderr[-3000:]); raise SystemExit(f"{v} {cmd} failed")
    return json.loads(p.stdout)
def norm(v):  # sets have no order
    if isinstance(v,dict):
        return {k:(sorted(norm(x),key=str) if k in("SS","NS","BS") else norm(x)) for k,x in v.items()}
    if isinstance(v,list): return [norm(x) for x in v]
    if isinstance(v,bytes): return base64.b64encode(v).decode()
    return v
TABLES="all z e k u u2 app plans p px".split()
KEYS={}
def dump(prefix):
    out={}
    for t in TABLES:
        if t not in KEYS: KEYS[t]=[k["AttributeName"] for k in db.describe_table(TableName=prefix+t)["Table"]["KeySchema"]]
        for page in db.get_paginator("scan").paginate(TableName=prefix+t):
            for it in page["Items"]:
                it=norm(it); out[t+"|"+json.dumps([it[k] for k in KEYS[t]])]=it
    return out
VOL={"_wid","ver","ca","ua"}
def shape(x):
    s=next(iter(x.values())); s=str(s)
    return next(iter(x))+":"+re.sub(r"[0-9a-f]","h",s)
def diff(a,b,title,skip=(),allow=()):
    n=0
    for k in sorted(a.keys()|b.keys()):
        x,y=a.get(k),b.get(k)
        if x is None or y is None: print("  ",title,"ONLY IN",("second","first")[y is None],k); n+=1; continue
        for f in sorted(x.keys()|y.keys()):
            if f in skip: continue
            u,w=x.get(f),y.get(f)
            if f in VOL and u and w: u,w=shape(u),shape(w)
            if u!=w: print("  ",title,k[:70],f,json.dumps(u)[:160],"->",json.dumps(w)[:160]); n+=1
    print(title,"differences:",n,"of",len(a)); return n
def dres(a,b,title):
    n=0
    for k in a.keys()|b.keys():
        x,y=a.get(k),b.get(k)
        if x!=y:
            n+=1
            if isinstance(x,dict) and isinstance(y,dict):
                for f in x.keys()|y.keys():
                    if x.get(f)!=y.get(f): print("  ",title,k,f,x.get(f),"->",y.get(f))
            else: print("  ",title,k,str(x)[:260],"->",str(y)[:260])
    print(title,"result differences:",n)
