"""wide.py PORT : a rewrite() that changes N attributes at once while a transaction of 0.8.1 writes the last of them, or one main does not declare"""
import asyncio,json,sys,uuid,warnings,subprocess; warnings.simplefilter("ignore")
import dynamoxy as dx; from dynamoxy import Attr,Model,field,partition_key,version
def make(name,n,ver,extra):
    ns={"__module__":__name__,"__annotations__":{"k":Attr[str],**{f"f{i}":Attr[int] for i in range(n)}},"k":partition_key(),**{f"f{i}":field(default=0) for i in range(n)}}
    if ver: ns["__annotations__"]["ver"]=Attr[str]; ns["ver"]=version()
    if extra: ns["__annotations__"]["extra"]=Attr[str|None]; ns["extra"]=field(default=None)
    return type(Model)(name,(Model,),ns,table=name.lower())
CASES=[(50,0),(150,0),(350,0),(150,1),(350,1)]
def cl(port,pre): return dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("t","t"),table_prefix=pre)
async def old():
    port,pre,n,v,what=sys.argv[2:]; n=int(n); M=make(f"Wide{n}x{v}",n,int(v),True)
    async with cl(port,pre) as c:
        t=c.transaction(); t.update({"k":"1"},getattr(M,f"f{n-1}").set(7) if what=="last" else M.extra.set("old"),model=M); await t.commit()
async def main():
    port=sys.argv[1]; pre=f"x{uuid.uuid4().hex[:5]}-"
    async with cl(port,pre) as c:
        for n,v in CASES:
            M=make(f"Wide{n}x{v}",n,v,False); await c.create_tables(M)
            for what in("last","extra"):
                await c.model(M).put(M(k="1")); seen=[]
                async def f(x):
                    if not seen: await asyncio.to_thread(subprocess.run,["/tmp/up/old/bin/python",__file__,"old",port,pre,str(n),str(v),what],check=True)
                    seen.append(1)
                    for i in range(n): setattr(x,f"f{i}",getattr(x,f"f{i}")+1)
                    return x
                await c.model(M).rewrite(f); e=await c.table(f"wide{n}x{v}").get({"k":"1"})
                ok=e[f"f{n-1}"]==8 if what=="last" else e.get("extra")=="old"
                print(f"{n} changes, version {bool(v)}, 0.8.1 writes {'the last one' if what=='last' else 'an undeclared one'}: {'kept' if ok else 'LOST'} (given {len(seen)} times)")
asyncio.run(old() if sys.argv[1]=="old" else main())
