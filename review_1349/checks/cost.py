"""What each call costs: bytecode instructions (exact, sys.monitoring), µs (best of many) and bytes that an instance keeps.

Both versions share the native module, so that the bytecode and the time tell the difference. Run it for each version in turn."""
import asyncio, datetime as dt, gc, os, sys, time, tracemalloc
from typing import Annotated
import dynamoxy
from dynamoxy import Attr, field, partition_key, testing, updated_at, version


def model_of(name, versioned, times, base=dynamoxy.Model):
    body = {"__annotations__": {}, "__module__": __name__}
    def add(n, a, v): body["__annotations__"][n] = a; body[n] = v
    add("id", Attr[str], partition_key())
    for i in range(6): add(f"s{i}", Attr[str], field(default="x"))
    add("n", Attr[int], field(default=0)); add("m", Attr[int], field(default=0))
    add("tags", Attr[list[str]], field(default_factory=list))
    add("doc", Attr[dict[str, int]], field(default_factory=dict))
    if versioned: add("v", Attr[str], version())
    if times: add("changed", Attr[dt.datetime], updated_at())
    return type(base)(name, (base,), body, table=name.lower())


class Cpydantic(dynamoxy.PydanticModel, table="cpydantic"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    s0: str = "x"
    s1: str = "x"
    s2: str = "x"
    s3: str = "x"
    s4: str = "x"
    s5: str = "x"
    n: int = 0
    m: int = 0
    tags: list[str] = []
    doc: dict[str, int] = {}


async def main():
    rows = {}
    some = {"tags": ["a", "b", "c"], "doc": {"a": 1, "b": 2, "c": 3}}
    for tag, V, T, base in (("plain", 0, 0, dynamoxy.Model), ("version+times", 1, 1, dynamoxy.Model), ("pydantic", 0, 0, dynamoxy.PydanticModel)):
        if sys.argv[1:] and tag not in sys.argv[1:]: continue
        M = Cpydantic if base is dynamoxy.PydanticModel else model_of("C" + tag.replace("+", ""), V, T, base)
        client = testing.memory_client(tables=(M,)); r = client.model(M)
        a = await r.create(M(id="a", **some)); b = await r.create(M(id="b", **some)); big = await r.create(M(id="c", tags=[str(i) for i in range(1000)], doc={str(i): i for i in range(1000)}))
        async def put(): await r.put(a)
        async def save(): a.n += 1; await r.save(a)
        async def update(): await r.update(a, dynamoxy.F('n').add(1))
        async def update_changed(): a.s1 = "y"; await r.update(a, dynamoxy.F('n').add(1))
        async def update_big(): await r.update(big, dynamoxy.F('n').add(1))
        async def tx():
            async with client.transaction() as t: t.update(a, dynamoxy.F('n').add(1)); t.save(b)
        async def get(): await r.get({"id": "a"})
        async def patch(): await r.patch(a, {"s2": "z"}, fields=["s2"])
        async def query(): await r.query("a").all()
        for f in (put, save, update, update_changed, update_big, patch, tx, get, query):
            for _ in range(50): await f()
            best = 1e9
            for _ in range(100):
                gc.collect() if _ % 10 == 0 else None
                s = time.perf_counter()
                for _ in range(25): await f()
                best = min(best, (time.perf_counter() - s) / 25)
            count = 0
            mon = sys.monitoring; mon.use_tool_id(3, "count")
            def on(code, offset):
                nonlocal count; count += 1
            mon.register_callback(3, mon.events.INSTRUCTION, on); mon.set_events(3, mon.events.INSTRUCTION)
            for _ in range(10): await f()
            mon.set_events(3, 0); mon.free_tool_id(3)
            print(f"{tag:14}{f.__name__:16}{count // 10:8} instructions {best*1e6:8.1f} µs", flush=True)
        for how in ("loaded", "updated"):
            for i in range(200): await r.put(M(id=f"k{i}", **some))
            tracemalloc.start(); gc.collect(); before = tracemalloc.get_traced_memory()[0]
            keep = [await r.get({"id": f"k{i}"}) for i in range(200)]
            if how == "updated":
                for k in keep: await r.update(k, dynamoxy.F('n').add(1))
            gc.collect(); print(f"{tag:14}{how + ' instance':16}{(tracemalloc.get_traced_memory()[0] - before) // 200:8} bytes"); tracemalloc.stop()
asyncio.run(main())
