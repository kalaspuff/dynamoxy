"""batch_put() and batch writers, cut or partly unprocessed, then every follow-up."""
from dc import *
import itertools
class U(dynamoxy.Model, table="utable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); tags: Attr[set[str]] = field(default_factory=set)
class V(dynamoxy.Model, table="vtable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); tags: Attr[set[str]] = field(default_factory=set); v: Attr[str] = version()
async def bput(us, u): await us.batch_put([u])
async def bflush(us, u):
    async with us.client.batch_writer() as w: await w.put(u)
async def bflush2(us, u):   # two puts of one instance in one writer
    async with us.client.batch_writer() as w:
        await w.put(u); u.note = "b2"; await w.put(u)
async def tx(us, u):
    async with us.client.transaction() as t: t.save(u)
FOL = {
 "save": lambda us, M, u: us.save(u), "put": lambda us, M, u: us.put(u),
 "update+save": lambda us, M, u: seq(us.update(u, M.n.add(1)), lambda: us.save(u)),
 "patch+save": lambda us, M, u: seq(us.patch(u, {"n": 1}, fields=[M.n]), lambda: us.save(u)),
 "token+save": lambda us, M, u: seq(us.update(u, M.n.add(1), token="t"), lambda: us.save(u)),
 "tx": lambda us, M, u: tx(us, u), "batch": lambda us, M, u: us.batch_put([u]),
 "copy": lambda us, M, u: us.save(copy.copy(u)), "copyupd": lambda us, M, u: cu(us, M, u), "pickle": lambda us, M, u: us.save(pickle.loads(pickle.dumps(u))),
}
async def cu(us, M, u): x = copy.deepcopy(u); await us.update(x, M.n.add(1)); await us.save(x)
async def seq(a, b): await a; await b()
def full(t): return None if t is None else {"n": t["n"], "note": t.get("note"), "status": t["status"], "tags": t.get("tags", set())}
@case
async def everything():
    bad, refused, total = {}, {}, 0
    for M, w, p, val, foreign, fol in itertools.product((U, V), (bput, bflush, bflush2), ("ok", "cancel-applied", "cancel-unsent", "lost-applied"), ("back", "third", "same", "tags"), (False, True), FOL):
        net, c, us = client_for(M); await us.create(M(id="u1", note="a", tags={"x"})); u = await us.get_or_raise(M.id.eq("u1"))
        u.note = "b"; u.tags.add("y")
        a = await do(net, w(us, u), p)
        if val == "back": u.note = "a"
        elif val == "third": u.note = "c"
        elif val == "tags": u.tags.discard("y")
        if foreign: await us.update({"id": "u1"}, M.status.set("theirs"))
        want = {"note": u.note, "tags": set(u.tags)}
        r = await plain(FOL[fol](us, M, u)); t = full(table(c, M)); total += 1
        k = f"{M.__name__}:{w.__name__}:{p}:{val}:{'foreign' if foreign else ''}:{fol}"
        if r == "ok":
            if t["note"] != want["note"] or t["tags"] != want["tags"] or ("update" in fol or "patch" in fol or "token" in fol or "upd" in fol) and t["n"] != 1 or (foreign and M is V and t["status"] != "theirs" and fol not in ("put", "batch")): bad[k] = (a, t, want)
            elif foreign and M is U and t["status"] != "theirs" and "+" in fol: bad[k] = (a, t, want)
        else: refused[k] = r[:200]
    from collections import Counter
    g = lambda d, i: dict(Counter(":".join(x for j, x in enumerate(k.split(":")) if j in i) for k in d))
    return f"{total} cases; wrong {len(bad)}: {g(bad,(0,1,2,3,4,5)) if len(bad)<40 else g(bad,(0,2,3,5))}\n   first {list(bad.items())[:3]}\n   refused {len(refused)}: {g(refused,(0,2,4,5))}\n  {Counter(refused.values())}"
if __name__ == "__main__": run()
