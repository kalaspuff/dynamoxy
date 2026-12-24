"""An exception or a cancellation between two steps of a call, read backs that fail, 20 pending writes, many instances in one transaction, threads."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "findings"))
import threading, random
from common import *


class Uniq(dynamoxy.Model, table="uniq"):
    id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)


class UniqV(dynamoxy.Model, table="uniqv"):
    id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)
    v: Attr[str] = version()


ALL = (User, Versioned, Uniq, UniqV)


def client_of():
    net = Network()
    client = testing.memory_client(tables=ALL, retry=dynamoxy.RetryPolicy.none())
    client.use(net)
    return net, client


def make(M, i="u1"):
    return M(id=i, email=f"{i}@x") if "email" in M.__annotations__ else M(id=i)


def look(client, M, *names):
    i = next(x for x in testing.items(client, M) if x["id"] == "u1")
    return {n: i.get(n) for n in names}


async def twenty():
    for M in ALL:
        net, client = client_of(); r = client.model(M)
        a = await r.create(make(M)); a.note = "mine"; done = 0; hows = []
        for i in range(25):
            net.plans = ["cancel-applied"]
            try: await r.update(a, M.n.add(1)); hows.append("answered")
            except asyncio.CancelledError: hows.append("cut")
            except dynamoxy.DynamoxyError as e: hows.append(type(e).__name__[:9])
            net.plans = []
        how = await outcome(r.save(a))
        print("  ", M.__name__, {h: hows.count(h) for h in dict.fromkeys(hows)}, "then save:", how, look(client, M, "n", "note"))


async def reads_fail():
    for M in ALL:
        for plan in ("fail", "cancel"):
            for write in ("tx", "email", "token"):
                if write == "email" and M in (User, Versioned): continue
                net, client = client_of(); r = client.model(M)
                a = await r.create(make(M)); a.note = "mine"
                net.reads = [plan] * 3
                try:
                    if write == "tx":
                        async with client.transaction() as tx: tx.update(a, M.n.add(1))
                    elif write == "email": await r.update(a, M.email.set("new@x"))
                    else: await r.update(a, M.n.add(1), token="tok")
                    how = "answered"
                except (asyncio.CancelledError, dynamoxy.DynamoxyError) as e: how = type(e).__name__
                net.reads = []
                names = ("n", "note", *(("email",) if "email" in M.__annotations__ else ()))
                s1 = await outcome(r.save(a)); s2 = await outcome(r.update(a, M.n.add(10))); held = (a.note, a.n); s3 = await outcome(r.save(a))
                print("  ", M.__name__, write, plan, how, "| save", s1, "| add 10", s2, held, "| save", s3, look(client, M, *names))


async def transactions():
    for M in ALL:
        net, client = client_of(); r = client.model(M)
        a, b = await r.create(make(M)), await r.create(make(M, "u2")); a.note = b.note = "mine"
        for plan in ("cancel-applied", "cancel-unsent", "lost-applied", "ok"):
            net.plans = [plan]
            try:
                async with client.transaction() as tx: tx.update(a, M.n.add(1)); tx.save(b)
                how = "answered"
            except (asyncio.CancelledError, dynamoxy.DynamoxyError) as e: how = type(e).__name__
            net.plans = []
            print("  ", M.__name__, plan, how, "held", a.n, a.note, b.note, look(client, M, "n", "note"))
        print("  ", M.__name__, "save", await outcome(r.save(a)), look(client, M, "n", "note"))


async def threads():
    """Two threads, each with a loop of its own, write one instance."""
    for M in (User, Versioned):
        net, client = client_of(); r = client.model(M)
        a = await r.create(make(M)); counts = {"answered": 0}; errors = {}

        async def work(seed):
            rng = random.Random(seed)
            for i in range(400):
                k = rng.random()
                try:
                    if k < .6: await r.update(a, M.n.add(1)); counts["answered"] += 1
                    elif k < .8: a.note = str(i); await r.save(a)
                    else: await r.refresh(a)
                except dynamoxy.ConditionalCheckFailedError: pass
                except Exception as e: errors[repr(e)[:90]] = errors.get(repr(e)[:90], 0) + 1
        ts = [threading.Thread(target=lambda s=s: asyncio.run(work(s))) for s in range(2)]
        await asyncio.to_thread(lambda: ([t.start() for t in ts], [t.join() for t in ts]))
        print("  ", M.__name__, "answered adds", counts["answered"], "stored", look(client, M, "n"), errors)


async def main():
    for f in (twenty, reads_fail, transactions, threads):
        if sys.argv[1:] and f.__name__ not in sys.argv[1:]: continue
        print(f.__name__); await f()
asyncio.run(main())
