import asyncio,dynamoxy
from dynamoxy import *
from dynamoxy.testing import memory_client,inject_fault
class U(Model, table="shop"):
    pk: Attr[str]=partition_key()
async def main():
    async with memory_client(tables=(U,)) as c:
        inject_fault(c,operation="GetItem",times=1,latency=1)
        with dynamoxy.collect() as rec:
            try:
                async with asyncio.timeout(.05): await c.model(U).get(U.pk.eq("1"))
            except TimeoutError: print("cut")
        print(rec.calls,rec)
asyncio.run(main())
