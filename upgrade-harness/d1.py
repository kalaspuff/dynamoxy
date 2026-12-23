import json, subprocess, sys, re, boto3, base64
sys.path.insert(0,"/tmp/up/h")
PORT=sys.argv[1]
db=boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{PORT}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
import time
DUMP=12
def run(v,prefix,cmd):
    t=time.time(); py=f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python"
    p=subprocess.Popen([py,"/tmp/up/h/w1.py",PORT,prefix,cmd],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try: out,err=p.communicate(timeout=DUMP)
    except subprocess.TimeoutExpired:  # hanging: the stacks of every thread, Python and native
        d=subprocess.run(["/home/agent/.local/bin/py-spy","dump","--native","--pid",str(p.pid)],capture_output=True,text=True); g=subprocess.run(["cat",*__import__("glob").glob(f"/proc/{p.pid}/task/*/stat"),f"/proc/{p.pid}/net/tcp"],capture_output=True,text=True)
        open(f"/tmp/up/hang-{p.pid}.txt","w").write(f"{v} {cmd} {prefix}\n{d.stdout}{d.stderr}\n{g.stdout}"); print(f"HANG {v} {cmd} {prefix} /tmp/up/hang-{p.pid}.txt",flush=True)
        out,err=p.communicate(timeout=60)
    print(f"[{v} {cmd} {prefix} {time.time()-t:.1f}s]",flush=True)
    if p.returncode: print(err[-3000:]); raise SystemExit(f"{v} {cmd} failed")
    return json.loads(out)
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
