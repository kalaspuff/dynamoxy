"""worker: python w1.py PORT PREFIX CMD ; prints JSON"""
import asyncio, json, sys, warnings, faulthandler
faulthandler.dump_traceback_later(15,exit=True)
warnings.simplefilter("ignore")
sys.path.insert(0,"/tmp/up/h")
import dynamoxy as dx, kinds as K
port,prefix,cmd=sys.argv[1:4]
def client(): return dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("test","test"),table_prefix=prefix)
def fields(x): return {k:K.canon(getattr(x,k)) for k in dx.schema_of(type(x)).fields} | ({"__extra__":K.canon(x.__pydantic_extra__)} if getattr(x,"__pydantic_extra__",None) else {})
async def main():
    out={}; keys=json.loads(sys.argv[4]) if len(sys.argv)>4 else None
    async with client() as c:
        if cmd=="setup": await c.create_tables(*K.MODELS); print("{}"); return
        async def one(n):
            model,_=K.SAMPLES[n]; repo=c.model(model)
            key=K.HARD.get(n) or K.build(n).primary_key()
            if cmd=="write":
                x=await repo.create(K.build(n)); return fields(x)
            if cmd=="read":
                got=await repo.batch_get([key]); x=got[0] if got else None
                y=await repo.refresh(got[0]) if got else None
                r=fields(x) if x is not None else None
                assert r is None or fields(y)==r
                return r
            if cmd in("save","update","delete","patch","rewrite1"):
                x=(await repo.batch_get([key]))[0]
                if cmd=="save": await x.save()
                elif cmd=="update": await x.update(dx.attr(model.note).set("upd"))
                elif cmd=="delete": await x.delete()
                elif cmd=="patch": await repo.patch(x,{"note":"upd"},fields=dx.ALL_FIELDS)
                return fields(x)
            if cmd=="updkey": return fields(await repo.update(key, dx.attr(model.note).set("upd")))
            if cmd=="delkey": await repo.delete(key); return True
        if cmd in("scan","rewrite","verify","repair"):
            for m in K.MODELS:
                r=c.model(m)
                try:
                    if cmd=="scan": out[m.__name__]=sorted(json.dumps(fields(x),sort_keys=True) for x in await r.scan().all())
                    elif cmd=="rewrite": res=await r.rewrite(lambda x:x); out[m.__name__]=str(res)
                    else:
                        if not dx.schema_of(m).unique_constraints if hasattr(dx.schema_of(m),"unique_constraints") else m not in(K.U,K.U2,K.Cust,K.P): continue
                        v=await r.verify_unique(); out[m.__name__]=[v.items,v.guards,len(v.missing),len(v.orphaned),len(v.duplicates)]
                except Exception as e: out[m.__name__]=f"!{type(e).__name__}: {e}"
        else:
            async def safe(n):
                try: out[n]=await one(n)
                except Exception as e: out[n]=f"!{type(e).__name__}: {str(e)[:300]}"
            await asyncio.gather(*map(safe,K.SAMPLES))
    print(json.dumps(out))
asyncio.run(main())
