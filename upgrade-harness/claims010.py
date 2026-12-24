"""What each entry of 0.10.0's changelog says, run with the installed version (both environments): in memory."""
import asyncio, sys, threading, warnings, logging
warnings.simplefilter("ignore")
from typing import Any
import dynamoxy as dx
from dynamoxy import Attr, F, Model, field, partition_key, sort_key, testing, version, updated_at
from dynamoxy.codecs import JsonCodec
from decimal import Decimal
class E(Model, table="tab-e"):
    pk: Attr[str]=partition_key(); seq: Attr[int]=sort_key(); n: Attr[int]=field(default=0); a: Attr[int]=field(default=0); tags: Attr[list[str]]=field(default_factory=list); v: Attr[Any]=field(default=None)
class VE(Model, table="tab-ve"):
    pk: Attr[str]=partition_key(); n: Attr[int]=field(default=0); a: Attr[int]=field(default=0); ver: Attr[str]=version()
class U(Model, table="tab-u"):
    uid: Attr[str]=partition_key(); email: Attr[str]=field(unique=True); name: Attr[str]=field(default="")
class T(Model, table="tab-t"):
    pk: Attr[str]=partition_key(template="X#{v}"); v: Attr[Any]
class J(Model, table="tab-j"):
    k: Attr[str]=partition_key(); v: Attr[Any]=field(default=None,codec=JsonCodec())
class JV(Model, table="tab-jv"):
    k: Attr[str]=partition_key(); v: Attr[dx.JsonValue]=field(default=None); any_: Attr[Any]=field(default=None)
class Inner(dx.Document): x: Attr[int]
class D(Model, table="tab-d"):
    k: Attr[str]=partition_key(); d: Attr[Inner]
class Team(Model, table="tab-c", entity="Team"):
    pk: Attr[str]=partition_key(template="TEAM#{id}"); sk: Attr[str]=sort_key(template="A"); id: Attr[str]
class Person(Model, table="tab-c", entity="Person"):
    pk: Attr[str]=partition_key(template="PERSON#{id}"); sk: Attr[str]=sort_key(template="B"); id: Attr[str]
R=[]
def claim(f): R.append(f); return f
def mc(**k): return testing.memory_client(tables=(E,VE,U,T,J,JV,D,Team,Person),**k)
async def err(x):
    try: r=x() if callable(x) else x; r=await r if hasattr(r,"__await__") else r; return f"ok {r!r:.90}"
    except BaseException as e: return f"{type(e).__name__}: {str(e)[:150]}"
@claim
async def writer_one_instance_for_several_items(c):
    x=E(pk="p",seq=0)
    async def f():
        async with c.batch_writer(flush_size=2) as w:
            for i in range(5): x.seq=i; x.n=i; await w.put(x)
    e=await err(f); return e, sorted((i.seq,i.n) for i in await c.model(E).scan().all())
@claim
async def writer_change_after_put(c):
    x=E(pk="p",seq=0,n=1)
    async with c.batch_writer() as w: await w.put(x); x.n=2
    return [i.n for i in await c.model(E).scan().all()]
@claim
async def writer_put_item_list(c):
    l=["a"]
    async with c.batch_writer() as w: await w.put_item("tab-e",{"pk":"p","seq":1,"tags":l}); l.append("b")
    return (await c.table("tab-e").scan().all())
@claim
async def writer_invalid_where(c):
    async def f():
        async with c.batch_writer() as w:
            x=E(pk="p",seq=1); x.v=object()
            try: await w.put(x)
            except Exception as e: return "raised in put()",type(e).__name__
            return "put() ok"
    return await err(f)
@claim
async def separators_in_collections(c): return await err(lambda:c.model(T).create(T(v=["a#b"])))
@claim
async def key_batch_get_repeated(c):
    await E(pk="p",seq=1).create(c); k=E.key(E.pk.eq("p"),E.seq.eq(1)); r=await c.model(E).batch_get([k,k]); return "same instance" if r[0] is r[1] else "two instances"
@claim
async def collection_query(c):
    await Team(id="1").create(c); await Person(id="1").create(c); return [type(x).__name__ for x in await c.collection(Team,Person).query(Person.id.eq("1")).all()]
@claim
async def nan_text(c): return await err(lambda:c.table("tab-e").put({"pk":"p","seq":1,"v":Decimal("NaN123")}))
@claim
async def snan_update(c):
    x=await JV(k="1").create(c); return await err(lambda:x.update(JV.any_.set(Decimal("sNaN"))))
@claim
async def deep_json(c):
    v=[]
    for _ in range(200000): v=[v]
    r=await err(lambda:c.model(JV).create(JV(k="1",v=v))); 
    while v: v=v.pop()
    return r
@claim
async def document_member(c): return await err(lambda:D(k="1",d={"x":1,"y":2}))
@claim
async def surrogate_cursor(c):
    for i in range(3): await E(pk="p",seq=i).create(c)
    cur=(await c.model(E).query(E.pk.eq("p")).limit(1).page()).cursor
    return await err(lambda:c.model(E).query(E.pk.eq("\ud800")).after(cur).page())
@claim
async def deep_stored_json(c):
    await c.table("tab-j").put({"k":"1","v":"["*200000+"]"*200000}); seen=[]
    return await err(lambda:c.model(J).scan().on_decode_error(lambda e,i:seen.append(type(e).__name__)).all()),seen
@claim
async def token_quoted(c): return await err(lambda:c.transaction(token="SECRET\x00").__class__)
@claim
async def two_updates_answered_out_of_order(c):
    x=await E(pk="p",seq=1).create(c); hold=asyncio.Event(); first=True
    @c.middleware
    async def mw(request,call):
        nonlocal first
        mine,first=first and request.operation=="UpdateItem",first and request.operation!="UpdateItem"
        r=await call(request)
        if mine: await hold.wait()
        elif request.operation=="UpdateItem": hold.set(); 
        return r
    async def one(): await x.update(E.n.set(1))
    async def two(): await asyncio.sleep(.01); await x.update(E.a.set(1)); 
    await asyncio.gather(one(),two()); x.tags=["z"]; s=await err(x.save); i=(await c.model(E).scan().all())[0]; return s[:30],"n",i.n,"a",i.a
@claim
async def cut_update_forgotten(c):
    x=await E(pk="p",seq=1).create(c); go=asyncio.Event(); 
    @c.middleware
    async def mw(request,call):
        r=await call(request)
        if request.operation=="UpdateItem" and cut: await asyncio.sleep(10)
        return r
    cut=True
    t=asyncio.create_task(x.update(E.n.add(1))); await asyncio.sleep(.02)
    cut=False; o=asyncio.create_task(x.update(E.a.add(1))); await asyncio.sleep(.02); t.cancel(); await asyncio.gather(t,o,return_exceptions=True)
    e=await err(lambda:x.update(E.n.add(1))); i=(await c.model(E).scan().all())[0]; return e[:60],"n should be 1:",i.n
@claim
async def dict_changed_by_thread(c):
    d={str(i):i for i in range(2000)}; stop=False; out=set()
    def w():
        k=0
        while not stop: d[f"x{k%50}"]=k; d.pop(f"x{(k+25)%50}",None); k+=1
    t=threading.Thread(target=w); t.start()
    try:
        for i in range(300): out.add((await err(lambda:c.table("tab-e").put({"pk":"p","seq":1,"v":d})))[:60])
    finally: stop=True; t.join()
    return out
@claim
async def failed_hook_after_replanned(c): return "see #482's test"
async def main():
    print("version",dx.__version__,"0.10" if hasattr(dx.Repository,"delete_many") else "0.9.1")
    for f in R:
        c=mc()
        try: r=await asyncio.wait_for(f(c),20)
        except BaseException as e: r=f"!! {type(e).__name__}: {str(e)[:200]}"
        print(f"  {f.__name__:42}",str(r)[:230])
asyncio.run(main())
