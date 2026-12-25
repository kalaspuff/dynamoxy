"""What the directed cases share: each case is a coroutine that returns a short text."""
import asyncio, copy, os, pickle, sys, traceback
H = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [H + "/findings", H]
import dynamoxy
from dynamoxy import Attr, F, field, partition_key, sort_key, testing, updated_at, created_at, version
from network import Network
CASES = []
def case(f): CASES.append(f); return f
def table(client, model, id="u1"):
    r = [dict(i) for i in testing.items(client, model) if i.get("id") == id]
    for i in r:
        for k in list(i):
            if k.startswith("_"): i.pop(k)
    return r[0] if r else None
def client_for(*models, **kw):
    net = Network(); c = testing.memory_client(tables=models, retry=dynamoxy.RetryPolicy.none(), **kw); c.use(net)
    return net, c, *(c.model(m) for m in models)
async def do(net, call, *plans):
    """The outcome of a call whose writes get these plans."""
    net.plans = list(plans)
    try:
        r = await call
        out = "ok"
    except asyncio.CancelledError: out = "CUT"
    except dynamoxy.WriteOutcomeUnknownError: out = "UNKNOWN"
    except Exception as e: out = f"{type(e).__name__}({str(e)[:170]})"
    net.plans = []
    return out
def show(i, *names): return "{" + ", ".join(f"{n}={getattr(i, n)!r}" for n in names) + "}"
class Gate:
    """hold(kind) a write: 'after' = applied, its answer waits; 'before' = the request itself waits. open() lets it go."""
    def __init__(self, client): self.plan=[]; self.held=[]; client.use(self)
    async def __call__(self, request, call_next):
        from network import WRITES
        kind = self.plan.pop(0) if self.plan and request.operation in WRITES else None
        if kind is None: return await call_next(request)
        ev = asyncio.Event(); 
        if kind == "before": self.held.append(ev); await ev.wait(); return await call_next(request)
        r = None; err = None
        try: r = await call_next(request)
        except Exception as e: err = e
        self.held.append(ev); await ev.wait()
        if err: raise err
        return r
    async def start(self, call, kind="after"):
        """Starts a call and returns its task once its write is held"""
        self.plan=[kind]; n=len(self.held); t=asyncio.ensure_future(plain(call))
        for _ in range(500):
            if len(self.held)>n or t.done(): break
            await asyncio.sleep(0)
        self.plan=[]
        return t
    async def open(self, t):
        self.held.pop(0).set(); return await t
async def plain(call):
    try: await call; return "ok"
    except asyncio.CancelledError: return "CUT"
    except dynamoxy.WriteOutcomeUnknownError: return "UNKNOWN"
    except Exception as e: return f"{type(e).__name__}({str(e)[:170]})"
async def main():
    only = sys.argv[1:]
    for f in CASES:
        if only and f.__name__ not in only: continue
        try: r = await f()
        except BaseException as e: r = "RAISED " + "".join(traceback.format_exception_only(e)).strip()[:300] + " @" + traceback.extract_tb(e.__traceback__)[-1].line
        print(f"{f.__name__}: {r}")
def run(): asyncio.run(main())
