import json, subprocess, sys, uuid, boto3, time
from concurrent.futures import ThreadPoolExecutor
PORT=sys.argv[1]; pre=f"t{uuid.uuid4().hex[:5]}-"; other={"old":"new","new":"old"}
db=boto3.client("dynamodb",endpoint_url=f"http://127.0.0.1:{PORT}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
def py(v,code,**o):
    p=subprocess.run([f"/tmp/up/{__import__('os').environ.get('NEWENV','new') if v=='new' else v}/bin/python","/tmp/up/h/w2.py",PORT,o.pop("prefix",pre),json.dumps(o)],input=code,capture_output=True,text=True,timeout=30)
    if p.returncode: raise SystemExit(v+p.stderr[-2500:])
    return json.loads(p.stdout)
py("old","await c.create_tables(*K.MODELS)")
# ---- tokens
TOK='''
from w1c import attempt
a=attr; R=c.model(K.Rest); U=c.model(K.U); A=c.model(K.All); E=c.model(K.E)
v=ARG["v"]; rep=ARG["rep"]
t=lambda n: f"{ARG['tag']}-{v}-{n}"
if not rep:
    await A.create(K.All(pk="tok",sk=ARG["n"])); await U.create(K.U(uid=t("u"),email=t("u"))); await R.create(K.Rest(pid=t("del"),sk="s")); await R.create(K.Rest(pid=t("upd"),sk="s"))
    await E.create(K.E(at=K.T,sk=ARG["n"]+100))
    pass
async def tx(n,f):
    x=c.transaction(token=t(n)); f(x); r=await attempt(x.commit()); out[n]=r
await tx("raw", lambda x: x.update_item(c.table_prefix+"plans" if False else "plans",{"pid":t("raw"),"sk":"s"},dx.F("n").add(1)))
await tx("upd_unversioned", lambda x: x.update({"pid":t("upd"),"sk":"s"},a(K.Rest.note).set("x"),model=K.Rest))
await tx("upd_updated_at", lambda x: x.update({"pk":"tok","sk":ARG["n"]},K.All.i.add(1),model=K.All))
await tx("upd_no_write_ids", lambda x: x.update({"at":K.dx.schema_of(K.E).fields["at"].codec.encode(K.T),"sk":ARG["n"]+100},K.E.note.set("x"),model=K.E))
await tx("put", lambda x: x.put(K.Rest(pid=t("put"),sk="s")))
await tx("create", lambda x: x.create(K.Rest(pid=t("cre"),sk="s")))
await tx("create_unique", lambda x: x.create(K.U(uid=t("cu"),email=t("cu"))))
await tx("delete", lambda x: x.delete({"pid":t("del"),"sk":"s"},model=K.Rest))
await tx("raw+check", lambda x: x.put_item("plans",{"pid":t("rp"),"sk":"s"}).check_item("plans",{"pid":t("upd"),"sk":"s"},dx.F("sk")=="s"))
x=await A.query(K.All.pk.eq("tok"),K.All.sk.eq(ARG["n"])).all(); out["counter"]=x[0].i
x=await c.table("plans").get({"pid":t("raw"),"sk":"s"}); out["rawcounter"]=int(x["n"])
'''
tag=uuid.uuid4().hex[:6]
def tok(vs):
    v,n=vs; mk=lambda rep:f"ARG={dict(v=v,rep=rep,tag=tag,n=n)!r}\n"+TOK
    a=py(v,mk(False)); b=py(v,mk(True)); d=py(other[v],mk(True)); return v,a,b,d
for v,a,b,d in ThreadPoolExecutor(2).map(tok,[("old",1),("new",2)]):
    print(f"== tokens first by {v}, repeated by {v}, repeated by {other[v]}")
    for k in a: print(f"  {k:18} {a[k]} | {b[k]} | {d[k]}")
# ---- cursors
SEED='''
import datetime as D
for m,items in {
 K.Round:[K.Round(pid="p",sk=f"round#{i:02}") for i in range(12)], K.RoundLine:[K.RoundLine(pid="p",sk=f"round#line#{i:02}") for i in range(12)],
 K.Rest:[K.Rest(pid="p",sk=f"{i:02}") for i in range(12)], K.Plan:[K.Plan(pid=f"p{i}",sk="plan") for i in range(12)],
 K.Z:[K.Z(at=K.T,sk=bytes([i,255])) for i in range(12)], K.E:[K.E(at=K.T,sk=K.Decimal(i)/8) for i in range(12)],
 K.All:[K.All(pk="q",sk=i,i=100-i,req="rr") for i in range(12)], K.Ord:[K.Ord(cid="q",oid=i,placed=K.T,status=K.Color.RED) for i in range(12)], K.Cust:[K.Cust(cid="q")]}.items():
    for x in items: await c.model(m).create(x)
'''
py("old",SEED)
READ='''
Q={"round":lambda:c.model(K.Round).query(K.Round.pid.eq("p")),"rest":lambda:c.model(K.Rest).query(K.Rest.pid.eq("p")),"plan_idx":lambda:c.model(K.Plan).query(K.Plan.rtype.eq("plan"),index=K.Plan.by_type),
"z_bin":lambda:c.model(K.Z).query(K.Z.at.eq(K.T)),"e_num":lambda:c.model(K.E).query(K.E.at.eq(K.T)),"all_desc":lambda:c.model(K.All).query(K.All.pk.eq("q")).descending(),"all_gsi":lambda:c.model(K.All).query(K.All.req.eq("rr"),index=K.All.by_s),
"all_lsi":lambda:c.model(K.All).query(K.All.pk.eq("q"),index=K.All.by_i).where(K.All.i>90).project("pk","sk"),"ord_auto":lambda:c.model(K.Ord).query(K.Ord.cid.eq("q")),"ord_idx":lambda:c.model(K.Ord).query(K.Ord.status.eq(K.Color.RED),index=K.Ord.by_status),
"ord_filter":lambda:c.model(K.Ord).query(K.Ord.cid.eq("q")).filter(K.Ord.oid>2),"coll":lambda:c.collection(K.Cust,K.Ord).query(K.Cust.cid.eq("q")),"raw":lambda:c.table("plans").query(dx.F("pid")=="p"),"scan":lambda:c.model(K.All).scan(),"scan_idx":lambda:c.model(K.All).scan(index=K.All.by_s),"seg0":lambda:c.model(K.All).scan().segment(0,2),"seg1":lambda:c.model(K.All).scan().segment(1,2)}
def ident(x): return json.dumps({k:str(v) for k,v in x.items()} if isinstance(x,dict) else x.primary_key(),default=str,sort_keys=True)
for n,q in Q.items():
    try:
        st=ARG.get(n,{"seen":[],"cur":None})
        if st["cur"] is None and st["seen"]: out[n]=st; continue
        r=q().page_size(3).limit(3) 
        if st["cur"]: r=r.after(st["cur"])
        p=await r.page(); out[n]={"seen":st["seen"]+[ident(x) for x in p.items],"cur":p.cursor}
    except Exception as e: out[n]={"seen":st["seen"],"cur":None,"err":f"{type(e).__name__}: {e}"}
'''
def walk(order,sec={}):
    st={}
    for i in range(20):
        v=order[i%len(order)]; st=py(v,f"ARG={st!r}\n"+READ,**(sec.get(v,{})))
        if all(x["cur"] is None for x in st.values()): break
    return st
with ThreadPoolExecutor(4) as ex:
    base,alt,alt2,nn=ex.map(walk,[["old"],["old","new"],["new","old"],["new"]])
print("== cursors: pages alternate between versions (3 items each)")
for n in base:
    for name,o in(("old,new",alt),("new,old",alt2),("new",nn)):
        if o[n].get("err") or o[n]["seen"]!=base[n]["seen"]: print("  ",n,name,"err",o[n].get("err"),"seen",len(o[n]["seen"]),"of",len(base[n]["seen"]), "set equal" if set(o[n]["seen"])==set(base[n]["seen"]) else "")
print("  counts",{n:len(x["seen"]) for n,x in base.items()})
one=py("old","ARG={}\n"+READ); s={"cursor_secret":"x"*40}
r=py("new",f"ARG={one!r}\n"+READ,**s); print("  plain cursor of old -> new with cursor_secret:",sorted({str(x.get("err"))[:200] for x in r.values()}))
sealed=py("new","ARG={}\n"+READ,**s); r=py("old",f"ARG={sealed!r}\n"+READ); print("  sealed cursor -> old:",sorted({str(x.get("err"))[:200] for x in r.values()}))
r=py("new",f"ARG={sealed!r}\n"+READ); print("  sealed cursor -> new without secret:",sorted({str(x.get("err"))[:200] for x in r.values()}))
sg=py("new","ARG={}\n"+READ); r=py("old",f"ARG={sg!r}\n"+READ); print("  new's segment cursors -> old:",{k:r[k].get("err") for k in("seg0","seg1")})
