from dc import *
import itertools
class V(dynamoxy.Model, table="vtable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); v: Attr[str] = version()
class U(dynamoxy.Model, table="utable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active")
FIRST = {
 "update": lambda us,u,M: us.update(u, M.n.add(1)),
 "token": lambda us,u,M: us.update(u, M.n.add(1), token="t1"),
 "save": lambda us,u,M: (setattr(u,"n",2), us.save(u))[1],
 "put": lambda us,u,M: (setattr(u,"n",2), us.put(u))[1],
}
async def recreate(us,u,M,c):   # by the same instance: delete by key, then create() of it
    await us.delete({"id":"u1"}); await us.create(u)
async def recreate2(us,u,M,c):
    await us.delete({"id":"u1"}); u.n=70; await us.put(u)
async def delete_self(us,u,M,c): await us.delete({"id":"u1"})
async def foreign_recreate(us,u,M,c):
    await us.delete({"id":"u1"}); await us.create(M(id="u1", n=70, note="theirs")); await us.refresh(u)
async def foreign_recreate_unread(us,u,M,c):
    await us.delete({"id":"u1"}); await us.create(M(id="u1", n=70, note="theirs"))
async def putn(us,u,M,c): u.note="second"; await us.put(u)
async def refresh(us,u,M,c): await us.refresh(u)
async def refresh_del_inst(us,u,M,c): await us.refresh(u); await us.delete(u)
async def refresh_del_create(us,u,M,c): await us.refresh(u); await us.delete(u); u.n=70; await us.create(u)
async def other_then_refresh(us,u,M,c): await us.update({"id":"u1"}, M.note.set("theirs")); await us.refresh(u)
BETWEEN = dict(recreate=recreate, recreate2=recreate2, delete_by_key=delete_self, foreign_recreate=foreign_recreate, foreign_recreate_unread=foreign_recreate_unread, put=putn, refresh=refresh, refresh_delete=refresh_del_inst, refresh_delete_create=refresh_del_create, other_refresh=other_then_refresh)
async def one(M, first, between, assign):
    net, c, us = client_for(M); g = Gate(c)
    await us.create(M(id="u1", n=1)); u = await us.get_or_raise(M.id.eq("u1"))
    t = await g.start(FIRST[first](us,u,M))
    b = await plain(BETWEEN[between](us,u,M,c))
    if assign: u.status = "mine"
    a = await g.open(t)
    before = table(c, M)
    inst = show(u, "n","note","status")
    # what the instance now writes
    u2 = u
    s = await plain(us.save(u2))
    after = table(c, M)
    for d in (before, after):
        if d: d.pop("v", None)
    return f"first={a} between={b} table={before} inst={inst} save={s[:60]} -> {after}"
def mk(M, f, b, a):
    async def x(): return await one(M,f,b,a)
    x.__name__ = f"{M.__name__}_{f}_{b}_{int(a)}"; CASES.append(x)
for M in (V,U):
    for f in FIRST:
        for b in BETWEEN:
            for a in (False,True): mk(M,f,b,a)
if __name__ == "__main__": run()
