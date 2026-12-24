"""Cases that reading the branch's code made doubtful."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "findings"))
from common import *
from dynamoxy import ttl, created_at
import datetime as dt, uuid, decimal, enum


class Ruled(dynamoxy.Model, table="ruled"):
    id: Attr[str] = partition_key()
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)
    m: Attr[int] = field(default=0)
    v: Attr[str] = version()
    @dynamoxy.validator
    def rule(self) -> None:
        if self.n > self.m + 10: raise ValueError("n too large")


class Kinds(dynamoxy.Model, table="kinds"):
    id: Attr[str] = partition_key()
    price: Attr[decimal.Decimal] = field(default=decimal.Decimal("0"))
    ratio: Attr[float] = field(default=0.0)
    at: Attr[dt.datetime | None] = field(default=None)
    raw: Attr[dict[str, object]] = field(default_factory=dict)
    flag: Attr[bool] = field(default=False)
    n: Attr[int] = field(default=0)
    exp: Attr[dt.datetime | None] = ttl(default=None)


def new(M):
    net = Network(); client = testing.memory_client(tables=(User, Versioned, Ruled, Kinds), retry=dynamoxy.RetryPolicy.none()); client.use(net)
    return net, client, client.model(M)

def names(a): return sorted(str(x.path) for x in dynamoxy.changes(a))


async def main():
    print("patch() of a model with rules, with an unsaved change that would break the rule with it")
    net, c, r = new(Ruled); a = await r.create(Ruled(id="u1"))
    a.n = 9; print("  ", await outcome(r.patch(a, {"note": "x"}, fields=[Ruled.note])), "held", a.n, a.note, names(a), await outcome(r.save(a)), stored(c, Ruled)["n"])
    a.n = 50
    try: print("  ", await outcome(r.patch(a, {"m": 45}, fields=[Ruled.m])), a.n, a.m, await outcome(r.save(a)), stored(c, Ruled))
    except Exception as e: print("  ", repr(e))
    print("a rule-breaking assignment, then update() of another field: the instance holds an invalid combination")
    a.n = 500
    print("  ", await outcome(r.update(a, Ruled.m.set(1))), a.n, a.m, end=" ")
    try: print(await outcome(r.save(a)))
    except Exception as e: print(type(e).__name__)

    print("no change is seen where the application changed nothing, for each kind of value")
    net, c, r = new(Kinds); a = await r.create(Kinds(id="u1", price=decimal.Decimal("1.50"), ratio=0.1, at=dt.datetime(2026, 1, 1, 2, tzinfo=dt.timezone(dt.timedelta(hours=2))), raw={"a": 1, "b": [1.5, None, {"c": True}], "d": decimal.Decimal("2.0")}, exp=dt.datetime(2030, 1, 1, 0, 0, 0, 500000, tzinfo=dt.UTC)))
    print("   after create ", names(a), a.exp.microsecond)
    for i in range(2): await r.update(a, Kinds.n.add(1))
    print("   after updates", names(a), a.at, a.raw, a.price, a.exp.microsecond)
    a = await r.get(Kinds.id.eq("u1")); print("   loaded       ", names(a)); a.raw["a"] = True; print("   1 -> True    ", names(a)); a.price = decimal.Decimal("1.5"); print("   1.50 -> 1.5  ", names(a)); a.flag = 0 if False else a.flag
    a.raw["b"][2]["c"] = 1; print("   nested True -> 1", names(a)); await r.update(a, Kinds.n.add(1)); print("   kept", a.raw, await outcome(r.save(a)), stored(c, Kinds)["raw"])

    print("an update made while the application changes the value it was given")
    net, c, r = new(User); a = await r.create(User(id="u1")); t = {"a"}; a.tags = t
    net.plans = ["slow"]; task = asyncio.create_task(r.save(a)); await asyncio.sleep(0); await asyncio.sleep(0); a.tags.add("late"); await task
    print("   save, tag added meanwhile: held", sorted(a.tags), names(a), "stored", stored(c)["tags"], await outcome(r.save(a)), sorted(stored(c)["tags"]))
    net.plans = ["slow"]; task = asyncio.create_task(r.update(a, User.note.set("sent"))); await asyncio.sleep(0); await asyncio.sleep(0); a.note = "after"; a.n = 7; await task
    print("   update(set note), note and n assigned meanwhile:", a.note, a.n, names(a), await outcome(r.save(a)), stored(c)["note"], stored(c)["n"])
    net.plans = ["slow"]; new_tags = {"x"}; a.tags = new_tags; task = asyncio.create_task(r.update(a, User.tags.set({"x"}))); await asyncio.sleep(0); await asyncio.sleep(0); a.tags.add("later"); await task
    print("   update(set tags), a tag added in place meanwhile:", sorted(a.tags), "stored", sorted(stored(c)["tags"]))

    print("batch writer with an update of the instance between put() and the flush")
    for M in (User, Versioned):
        net, c, r = new(M); a = await r.create(M(id="u1")); a.note = "queued"
        async with c.batch_writer() as b:
            await b.put(a)
            a.n = 5
            how = await outcome(r.update(a, M.status.set("s")))
        print("  ", M.__name__, how, {k: v for k, v in stored(c, M).items() if k in ("note", "n", "status")}, "held", a.note, a.n, a.status, await outcome(r.save(a)), {k: v for k, v in stored(c, M).items() if k in ("note", "n", "status")})
run(main)
