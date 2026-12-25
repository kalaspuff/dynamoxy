"""How the mark 'behind'/'astray' ends."""
from dc import *
class U(dynamoxy.Model, table="utable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); tags: Attr[set[str]] = field(default_factory=set)
class V(dynamoxy.Model, table="vtable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); tags: Attr[set[str]] = field(default_factory=set); v: Attr[str] = version()
async def astray(M=U, two=False):
    net, c, us = client_for(M)
    await us.create(M(id="u1")); u = await us.get_or_raise(M.id.eq("u1"))
    u.note = "mine"
    if two: u.status = "mine"
    acts = [M.note.set("theirs")] + ([M.status.set("theirs")] if two else [])
    await us.update({"id": "u1"}, *acts)
    if M is U: await us.update(u, M.n.add(1))
    return net, c, us, u
def ends(name, f, two=False):
    async def x():
        net, c, us, u = await astray(two=two)
        r = await plain(f(net, c, us, u)); m = show(u, "note", "status", "n"); s = await plain(us.save(u))
        return f"{r[:140]} inst={m} changes={[str(a.path) for a in dynamoxy.changes(u)]} | save {s[:110]} | {table(c, U)}"
    x.__name__ = name + ("_two" if two else ""); CASES.append(x)
async def tx(c, *f):
    async with c.transaction() as t:
        for g in f: g(t)
async def bw(us, u):
    async with us.client.batch_writer() as w: await w.put(u)
async def copysave(us, u): await us.save(copy.copy(u))
async def picksave(us, u): await us.save(pickle.loads(pickle.dumps(u)))
async def setter(us, u, **kw):
    for k, v in kw.items(): setattr(u, k, v)
async def delcreate(us, u): await us.delete(u); await us.create(u)
async def dbk(us, u): await us.delete({"id": "u1"}); await us.create(u)
async def create(us, u): await us.create(u)
for two in (False, True):
    ends("nothing", lambda net,c,us,u: setter(us,u), two)
    ends("refresh", lambda net,c,us,u: us.refresh(u), two)
    ends("refresh_eventual", lambda net,c,us,u: us.refresh(u, consistent=False), two)
    ends("update_field", lambda net,c,us,u: us.update(u, U.note.set("x")), two)
    ends("update_other", lambda net,c,us,u: us.update(u, U.n.add(1)), two)
    ends("update_token", lambda net,c,us,u: us.update(u, U.note.set("x"), token="t"), two)
    ends("upsert", lambda net,c,us,u: us.update(u, U.note.set("x"), upsert=True), two)
    ends("patch_changes", lambda net,c,us,u: us.update(u, *dynamoxy.changes(u)), two)
    ends("tx_update", lambda net,c,us,u: tx(c, lambda t: t.update(u, U.note.set("x"))), two)
    ends("tx_save", lambda net,c,us,u: tx(c, lambda t: t.save(u)), two)
    ends("tx_put", lambda net,c,us,u: tx(c, lambda t: t.put(u)), two)
    ends("batch_put", lambda net,c,us,u: us.batch_put([u]), two)
    ends("batch_writer", lambda net,c,us,u: bw(us,u), two)
    ends("copy_save", lambda net,c,us,u: copysave(us,u), two)
    ends("pickle_save", lambda net,c,us,u: picksave(us,u), two)
    ends("set_back", lambda net,c,us,u: setter(us,u,note="theirs"), two)
    ends("set_back_all", lambda net,c,us,u: setter(us,u,note="theirs",status="theirs" if u.status=="mine" else u.status), two)
    ends("create", lambda net,c,us,u: create(us,u), two)
    ends("delete_create", lambda net,c,us,u: delcreate(us,u), two)
    ends("delete_key_create", lambda net,c,us,u: dbk(us,u), two)
    ends("update_removed", lambda net,c,us,u: us.update(u, U.note.remove()), two)
    ends("update_cut", lambda net,c,us,u: do(net, us.update(u, U.note.set("x")), "cancel-applied"), two)
    ends("update_refused", lambda net,c,us,u: us.update(u, U.note.set("x"), condition=U.n.eq(77)), two)
if __name__ == "__main__": run()
