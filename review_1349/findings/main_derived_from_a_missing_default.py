"""On main, the branch and 0.9.1: update() of an item that lacks an attribute with a default deletes the derived attribute made of it."""
import asyncio, dynamoxy
from dynamoxy import testing, Attr, field, partition_key
class A(dynamoxy.Model, table="aaa"):
    id: Attr[str] = partition_key()
    name: Attr[str]
    m: Attr[int] = field(default=0)
    label: Attr[str] = field(template="L#{name}#{m}")
class B(dynamoxy.Model, table="bbb"):
    id: Attr[str] = partition_key()
    name: Attr[str]
    m: Attr[int] = field(default=0)
    label: Attr[str] = field(template="L#{name}#{m}", unique=True)
async def main():
  for M in (A,B):
    for old in ("removed","older item"):
      for how in ("instance","key","save"):
        c = testing.memory_client(tables=(A,B)); r = c.model(M)
        if old=="removed":
            a = await r.create(M(id="1", name="x", m=3)); await r.update(a, M.m.remove())
        else:
            testing.load_items(c,M,[{"id":"1","name":"x","label":"L#x#0"}]+([{"id":"_unique#B#label#L#x#0","_owner":"1"}] if 0 else []))
        a = await r.get(M.id.eq("1"))
        try:
            if how=="instance": await r.update(a, M.name.set("y"))
            elif how=="key": await r.update(M.id.eq("1"), M.name.set("y"))
            else: a.name="y"; await r.save(a)
            e=""
        except Exception as x: e=repr(x)[:150]
        print(M.__name__,old,how,[ {k:v for k,v in i.items() if k in("id","name","m","label")} for i in testing.items(c,M)], e)
    print(dynamoxy.__file__)
asyncio.run(main())
