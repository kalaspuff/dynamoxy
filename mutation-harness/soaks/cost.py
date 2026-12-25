import asyncio, time, dynamoxy
from dynamoxy import Attr, Model, partition_key, field
from dynamoxy.testing import memory_client
def model(hook,n):
    class C(Model, table="cards"):
        id: Attr[str]=partition_key(); a: Attr[str]=field(default="x"); b: Attr[str]=field(default="y"); n: Attr[int]=field(default=0); tags: Attr[list[str]]=field(default_factory=list)
    return C
async def main():
    for hook in (0,1):
        for n in (3,1000):
            C=model(hook,n)
            async with memory_client(tables=(C,)) as c:
                if hook: c.hooks.add("before_save",lambda o,_: setattr(o,"b",o.a.upper()),model=C)
                r=c.model(C); x=C(id="1",tags=["t"]*n); await r.put(x); best=9
                for _ in range(12):
                    t=time.process_time()
                    for i in range(150): x.n=i; await r.put(x)
                    best=min(best,(time.process_time()-t)/150)
                print("hook" if hook else "none", n, round(best*1e6),"us",end="; ")
    print(dynamoxy.__file__.split("python/")[0])
asyncio.run(main())
