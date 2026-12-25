"""The bugs that 0.11.0 ships with (#561 #562 #569 #570 #576 #577 #579 #580), each as an application meets it, on the memory backend. Run with old and new."""
import asyncio, contextlib, enum, sys, warnings
warnings.simplefilter("ignore")
from typing import Annotated
import dynamoxy as dx
from dynamoxy import Attr, F, Model, PydanticModel, PartitionKey, field, partition_key
from dynamoxy.testing import memory_client
from pydantic import Field
K = {"id": "1"}
class T(Model, table="tallies"):
    id: Attr[str] = partition_key(); a: Attr[int] = field(default=0); b: Attr[int] = field(default=0); clicks: Attr[int] = field(default=0); views: Attr[int] = field(default=0); note: Attr[str] = field(default="")
class V(T, table="vtallies"): version: Attr[str] = dx.version()
WRITES = ("PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems")
class Net:
    """script: what happens to the next writes: "" answered, "cut" applied and cut, "drop" cut before it is sent, "lost" the same as cut, an Event: held before it is sent, ("after", Event): its answer is held"""
    def __init__(s, c): s.script = []; s.arrived = asyncio.Event(); c.use(s)
    async def __call__(s, q, nx):
        if q.operation not in WRITES or not s.script: return await nx(q)
        w = s.script.pop(0)
        if w == "drop": raise asyncio.CancelledError
        if w == "throttle": raise dx.ThrottlingError("throttled") if False else dx.TransportError("no connection")
        if isinstance(w, asyncio.Event): s.arrived.set(); await w.wait()
        r = await nx(q)
        if w == "cut": raise asyncio.CancelledError
        if isinstance(w, tuple): s.arrived.set(); await w[1].wait()
        return r
async def cut(aw):
    with contextlib.suppress(asyncio.CancelledError): await aw
def show(e): return f"{type(e).__name__}: {str(e)[:120]}"
C = []
def bug(text):
    def d(f): C.append((text, f)); return f
    return d
for M in (T, V):
    @bug(f"#577 {M.__name__}: a cut update(a=1), then two put() at once: a must be 1")
    async def _(c, M=M):
        r = c.model(M); n = Net(c); x = await r.create(M(id="1")); n.script = ["cut"]; await cut(r.update(x, F("a").set(1))); x.b = 2; gate = asyncio.Event(); n.arrived.clear(); n.script = ["", gate]
        one, two = asyncio.create_task(r.put(x)), asyncio.create_task(r.put(x)); await n.arrived.wait(); await one; gate.set()
        try: await two
        except dx.DynamoxyError as e: print("   ", show(e))
        s = await r.get(K); return dict(stored_a=s.a, stored_b=s.b)
    @bug(f"#577 {M.__name__}: the same with two save()")
    async def _(c, M=M):
        r = c.model(M); n = Net(c); x = await r.create(M(id="1")); n.script = ["cut"]; await cut(r.update(x, F("a").set(1))); x.b = 2; gate = asyncio.Event(); n.arrived.clear(); n.script = ["", gate]
        one, two = asyncio.create_task(r.save(x)), asyncio.create_task(r.save(x)); await n.arrived.wait(); out = []
        try: await one
        except dx.DynamoxyError as e: out.append(show(e))
        gate.set()
        try: await two
        except dx.DynamoxyError as e: out.append(show(e))
        s = await r.get(K); return dict(stored_a=s.a, stored_b=s.b), out
    @bug(f"#580 {M.__name__}: set back during a delete(), another call answered meanwhile, created again by another writer: clicks must be 8")
    async def _(c, M=M):
        r = c.model(M); n = Net(c); x = await r.create(M(id="1", clicks=8)); x.clicks = 2; gate = asyncio.Event(); n.arrived.clear(); n.script = [gate]
        d = asyncio.create_task(r.delete(x)); await n.arrived.wait(); n.script = []; await r.update(x, F("views").add(1)); x.clicks = 8; gate.set()
        try: await d
        except dx.DynamoxyError as e: return show(e)
        await r.create(M(id="1", clicks=5)); await r.update(x, F("views").add(1)); return x.clicks
    @bug(f"#570 {M.__name__}: three cut calls of an instance never loaded, then add() of the assigned field: must be refused")
    async def _(c, M=M):
        def enc(i, _): i.note = "#" + i.note if not i.note.startswith("#") else i.note
        def dec(i, _): i.note = i.note.removeprefix("#")
        c.hooks.add("before_save", enc, model=M); c.hooks.add("after_save", dec, model=M); c.hooks.add("after_load", dec, model=M)
        r = c.model(M); n = Net(c); await c.model(M).create(M(id="1", clicks=1))
        x = M(id="1", clicks=5); x.clicks = 3; n.script = ["drop"]; await cut(r.patch(x, {"clicks": 7}, fields=["clicks"]))
        async def tx():
            async with c.transaction() as t: t.update(x, F("views").add(1), upsert=True)
        n.script = ["cut"]
        try: await cut(tx())
        except Exception as e: return show(e)
        x.clicks = 5; n.script = ["drop"]
        try: await cut(r.save(x))
        except dx.DynamoxyError as e: print("   save", show(e))
        n.script = []
        try: await r.update(x, F("clicks").add(1)); out = "made"
        except dx.DynamoxyError as e: out = show(e)
        held = x.clicks; await r.update(x, F("views").add(1)); return out, "held", held, "after another update", x.clicks, "stored", (await r.table.get(K))["clicks"]
    @bug(f"#576 {M.__name__}: assigned while an async before_save waits, and the save() fails: the next save() must store 'new'")
    async def _(c, M=M):
        waits, go = asyncio.Event(), asyncio.Event()
        async def h(i, _): waits.set(); await go.wait()
        r = c.model(M); n = Net(c); x = await r.create(M(id="1", note="old")); c.hooks.add("before_save", h, model=M); n.script = ["throttle"]
        s = asyncio.create_task(r.save(x)); await waits.wait(); x.note = "new"; go.set()
        try: await s; first = "stored"
        except dx.DynamoxyError as e: first = type(e).__name__
        held = x.note; n.script = []; await r.save(x); return first, "instance holds", held, "stored", (await r.table.get(K))["note"]
    @bug(f"#569 {M.__name__}: two save() at once, an async hook after the one that encrypts: nothing may be stored open")
    async def _(c, M=M):
        first, go = [True], asyncio.Event()
        def enc(i, _): i.note = i.note if i.note.startswith("#") else "#" + i.note
        async def slow(i, _):
            if first: first.clear(); await go.wait()
        def dec(i, _): i.note = i.note.removeprefix("#")
        r = c.model(M); x = await r.create(M(id="1")); x.note = "secret"
        for w, f in (("before_save", enc), ("before_save", slow), ("after_save", dec), ("after_load", dec)): c.hooks.add(w, f, model=M)
        a = asyncio.create_task(r.save(x)); await asyncio.sleep(0.01); out = []
        try: await r.save(x)
        except dx.DynamoxyError as e: out.append(show(e))
        go.set()
        try: await a
        except dx.DynamoxyError as e: out.append(show(e))
        return "stored", (await r.table.get(K))["note"], out
class N(Model, table="notes"):
    id: Attr[str] = partition_key(); raw: Attr[str] = field(default="")
    @dx.after_load
    def parse(self): vars(self)["parsed"] = self.raw.split(",")
    @dx.before_save
    def write(self):
        if "parsed" in vars(self): self.raw = ",".join(vars(self)["parsed"])
@bug("#562: update(raw='x,y'), then save(), one task: raw must stay x,y")
async def _(c): r = c.model(N); await r.table.put({"id": "1", "raw": "a,b"}); n = await r.get(K); await r.update(n, N.raw.set("x,y")); await r.save(n); return (await r.table.get(K))["raw"]
@bug("#562: another writer, refresh(), save(), one task: raw must stay x,y")
async def _(c): r = c.model(N); await r.table.put({"id": "1", "raw": "a,b"}); n = await r.get(K); await r.table.put({"id": "1", "raw": "x,y"}); await r.refresh(n); await r.save(n); return (await r.table.get(K))["raw"]
@bug("#561: put() under way, another writer, update() answered, the put never arrives: save() is refused, nothing lost")
async def _(c):
    n = [0]
    def enc(i, _): n[0] += 1; i.note = f"{n[0]}:{i.note}"
    def dec(i, _): i.note = i.note.partition(":")[2]
    for w, f in (("before_save", enc), ("after_save", dec), ("after_load", dec)): c.hooks.add(w, f, model=T)
    r = c.model(T); net = Net(c); await r.create(T(id="1", note="x")); x = await r.get(K); gate = asyncio.Event(); net.script = [gate]; late = asyncio.create_task(r.put(x)); await net.arrived.wait()
    await r.update(K, T.note.set("9:theirs")); await r.update(x, T.views.add(1)); held = x.note; late.cancel(); await cut(late)
    try: await r.save(x); end = "stored " + (await r.table.get(K))["note"]
    except dx.DynamoxyError as e: end = show(e)
    await r.refresh(x); await r.save(x); return "held", held, end, "after refresh and save", (await r.get(K)).note
class L(enum.IntEnum): LOW = 1; HIGH = 2
class E(Model, table="levels"): id: Attr[str] = partition_key(); level: Attr[L] = field(default=L.LOW)
class P(PydanticModel, table="players"): id: Annotated[str, PartitionKey()]; tags: Annotated[list[str], Field(max_length=2)] = []
@bug("#579: add() of an IntEnum past its members")
async def _(c):
    r = c.model(E); await r.create(E(id="1", level=L.HIGH))
    try: await r.update(K, F("level").add(1)); out = "ok"
    except dx.DynamoxyError as e: out = show(e)
    try: return out, repr(await r.get(K))
    except dx.DynamoxyError as e: return out, "get:", show(e)
@bug("#579: append() past max_length of a pydantic list")
async def _(c):
    r = c.model(P); await r.create(P(id="1", tags=["a", "b"]))
    try: await r.update(K, F("tags").append(["c"])); out = "ok"
    except dx.DynamoxyError as e: out = show(e)
    try: return out, repr(await r.get(K))
    except dx.DynamoxyError as e: return out, "get:", show(e)
@bug("#579: token= with 13 characters of 3 bytes each (39 bytes)")
async def _(c): r = c.model(T); x = await r.create(T(id="1")); await r.update(x, T.a.add(1), token="日" * 13); return "taken"
async def main():
    for text, f in C:
        async with memory_client(tables=(T, V, N, E, P), retry=dx.RetryPolicy.none(), logging=dx.LoggingConfig(enabled=False)) as c:
            try: out = await asyncio.wait_for(f(c), 5)
            except Exception as e: out = "!! " + show(e)
        print(text, "\n      ->", out)
asyncio.run(main())
