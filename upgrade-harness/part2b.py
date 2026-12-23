import json, subprocess, sys, uuid, boto3, time
from concurrent.futures import ThreadPoolExecutor
PORT=sys.argv[1]; pre=f"t{uuid.uuid4().hex[:5]}-"; other={"old":"new","new":"old"}
db=boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{PORT}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
def py(v,code,**o):
    p=subprocess.run([f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python","/tmp/up/h/w2.py",PORT,o.pop("prefix",pre),json.dumps(o)],input=code,capture_output=True,text=True,timeout=30)
    if p.returncode: raise SystemExit(v+p.stderr[-2500:])
    return json.loads(p.stdout)
py("old","await c.create_tables(*K.MODELS)")
import base64, pathlib
sess=dict(endpoint_url=f"http://127.0.0.1:{PORT}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
st=boto3.client("dynamodbstreams",**sess)
for t in("all","app","p","u","plans"): db.update_table(TableName=pre+t,StreamSpecification={"StreamEnabled":True,"StreamViewType":"NEW_AND_OLD_IMAGES"})
W='''
for n in ("scalars","datetimes","any","sets","doc","ord","cust","typed","round","roundline","rest","plan","p_full","u_full"):
    m,_=K.SAMPLES[n]; x=await c.model(m).create(K.build(n)); await x.update(attr(m.note).set("n")); await x.delete()
'''
def records():
    out=[]
    for s in st.list_streams()["Streams"]:
        if not s["TableName"].startswith(pre): continue
        for sh in st.describe_stream(StreamArn=s["StreamArn"])["StreamDescription"]["Shards"]:
            it=st.get_shard_iterator(StreamArn=s["StreamArn"],ShardId=sh["ShardId"],ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
            while it:
                r=st.get_records(ShardIterator=it); out+=[{**x,"eventSourceARN":s["StreamArn"]} for x in r["Records"]]; it=r.get("NextShardIterator")
                if not r["Records"]: break
    return out
def wire(v):
    if isinstance(v,bytes): return base64.b64encode(v).decode()
    if isinstance(v,dict): return {k:wire(x) for k,x in v.items()}
    if hasattr(v,"timestamp"): return v.timestamp()
    if isinstance(v,(list,tuple)): return [wire(x) for x in v]
    return v if isinstance(v,(str,int,bool,type(None),float)) else str(v)
R='''
from dynamoxy import streams
E=json.load(open(ARG)); r=[]
for ch in streams.changes(E,K.MODELS[0],K.Cust,K.Ord,K.Typed,K.Round,K.RoundLine,K.Plan,K.Rest,K.P,K.U,client=c):
    r.append([ch.event_name,ch.model.__name__,json.dumps(ch.key,default=str),str(ch.new and fields(ch.new)),str(ch.old and fields(ch.old))])
out["r"]=r
'''
n0=0
for w in("old","new"):
    py(w,W); recs=records(); mine=[]
    recs=recs[:]; f=f"/tmp/up/recs-{w}.json"
    new=[x for x in recs if x["eventID"] not in globals().setdefault("SEEN",set())]; SEEN|={x["eventID"] for x in new}
    ev=[{**wire(x),"eventSourceARN":x.get("eventSourceARN") or f"arn:aws:dynamodb:us-east-1:000000000000:table/x"} for x in new]; json.dump({"Records":ev},open(f,"w"))
    a,b=(py(v,f"ARG={f!r}\n"+R)["r"] for v in("old","new"))
    print("stream records of",w,len(new),"changes read by old/new",len(a),len(b),"different:",[ (x,y) for x,y in zip(a,b) if x!=y][:3])
P='''
import pickle,base64
for n in ("scalars","doc","ord","p_full","px","u_full","cust"):
    m,_=K.SAMPLES[n]; f=f"/tmp/up/pk-{ARG[0]}-{n}"
    try:
        if ARG[1]=="w":
            x=await c.model(m).put(K.build(n)); open(f,"wb").write(pickle.dumps(x)); out[n]="pickled"
        else:
            x=pickle.loads(open(f,"rb").read()); r=fields(x); await c.model(m).save(x); out[n]="read, saved"
    except Exception as e: out[n]=f"{type(e).__name__}: {str(e)[:120]}"
'''
for w in("old","new"): print("pickle",w,py(w,f"ARG={(w,'w')!r}\n"+P)); print("   read by itself",py(w,f"ARG={(w,'r')!r}\n"+P)); print("   again pickled by",w,"read by",other[w],[py(w,f"ARG={(w,'w')!r}\n"+P),py(other[w],f"ARG={(w,'r')!r}\n"+P)][1])
