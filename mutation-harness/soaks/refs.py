import asyncio, functools, dynamoxy
from dynamoxy import Attr, Document, Model, partition_key, field, before_save
from dynamoxy.testing import memory_client
class Line(Document):
    sku: Attr[str]; price: Attr[int]=field(default=0); quantity: Attr[int]=field(default=1); total: Attr[int]=field(default=0)
class Order(Model, table="orders"):
    id: Attr[str]=partition_key(); lines: Attr[list[Line]]=field(default_factory=list)
    @before_save
    def totals(self):
        for l in self.lines: l.total=l.price*l.quantity
    @functools.cached_property
    def by_sku(self): return {l.sku:l for l in self.lines}
async def main():
    async with memory_client(tables=(Order,)) as c:
        r=c.model(Order); print(dynamoxy.__file__.split("python/")[0])
        o=Order(id="1",lines=[Line(sku="a",price=5)]); line=o.lines[0]
        await r.save(o); line.quantity=3; await r.save(o)
        print("  a line kept by the application: stored quantity", (await r.table.get({"id":"1"},consistent=True))["lines"][0]["quantity"],"of 3")
        o=Order(id="2",lines=[Line(sku="a",price=5)]); o.by_sku
        await r.save(o); o.by_sku["a"].quantity=3; await r.save(o)
        print("  a cached_property over the lines: stored quantity", (await r.table.get({"id":"2"},consistent=True))["lines"][0]["quantity"],"of 3")
asyncio.run(main())
