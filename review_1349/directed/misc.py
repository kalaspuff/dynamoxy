from dc import *
import datetime as dt, decimal
class U(dynamoxy.Model, table="utable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); tags: Attr[set[str]] = field(default_factory=set); doc: Attr[dict] = field(default_factory=dict)
class V(dynamoxy.Model, table="vtable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); v: Attr[str] = version()
class Old(dynamoxy.Model, table="utable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0)
async def loaded(M=U, **kw):
    net, c, us = client_for(M); await us.create(M(id="u1", **kw)); return net, c, us, await us.get_or_raise(M.id.eq("u1"))
@case
async def default_filled_by_other():
    "the item lacks the field; another writer's save() stores its default; mine is assigned"
    net, c, us = client_for(U); await c.table("utable").put({"id":"u1","n":1})
    u = await us.get_or_raise(U.id.eq("u1")); u.status = "paused"
    await us.save(await us.get_or_raise(U.id.eq("u1")))
    r = await plain(us.update(u, U.n.add(1))); return r, await plain(us.save(u)), table(c, U)
@case
async def default_filled_by_other_direct_save():
    net, c, us = client_for(U); await c.table("utable").put({"id":"u1","n":1})
    u = await us.get_or_raise(U.id.eq("u1")); u.status = "paused"
    await us.save(await us.get_or_raise(U.id.eq("u1")))
    return await plain(us.save(u)), table(c, U)
@case
async def undone_and_done_again():
    "another writer changed the field and set it back"
    net, c, us, u = await loaded(note="a"); u.note = "mine"
    await us.update({"id":"u1"}, U.note.set("b")); await us.update({"id":"u1"}, U.note.set("a"))
    return await plain(us.update(u, U.n.add(1))), await plain(us.save(u)), table(c, U)
@case
async def same_value_by_both():
    net, c, us, u = await loaded(note="a"); u.note = "mine"; await us.update({"id":"u1"}, U.note.set("mine"))
    return await plain(us.update(u, U.n.add(1))), await plain(us.save(u)), table(c, U)
@case
async def two_step():
    "changes on top through two updates; second foreign change only later"
    net, c, us, u = await loaded(); u.note = "mine"; await us.update(u, U.n.add(1)); u.status = "s"
    await us.update({"id":"u1"}, U.tags.add_values("x")) if hasattr(U.tags, "add_values") else await us.update({"id":"u1"}, U.tags.set({"x"}))
    await us.update(u, U.n.add(1)); return await plain(us.save(u)), table(c, U)
@case
async def inplace_tags_foreign():
    net, c, us, u = await loaded(tags={"a"}); u.tags.add("mine"); await us.update({"id":"u1"}, U.tags.set({"a","theirs"}))
    return await plain(us.update(u, U.n.add(1))), await plain(us.save(u)), table(c, U), u.tags
@case
async def g_state_save():
    "G: cut put, then the older save answered, then update answered, then save() at once"
    net, c, us, u = await loaded(note="first")
    o = []
    u.note = "newer"; o.append(await do(net, us.save(u), "cancel-applied")); u.note = "older"; o.append(await do(net, us.save(u), "cancel-unsent"))
    o.append(await do(net, us.save(u))); o.append(await do(net, us.update(u, U.note.set("newer")))); s = u.note
    o.append(await do(net, us.save(u))); return o, s, table(c, U)
@case
async def putback_between_cut_puts():
    res = {}
    for M in (U, V):
        for plans in ("applied","unsent","later"), ("unsent","applied","later"), ("later","later","unsent"), ("applied","applied","applied"):
            net, c, us, u = await loaded(M, note="a")
            for val, p in zip(("b","a","c"), plans): u.note = val; await do(net, us.put(u), "cancel-"+p)
            u.note = "a"; r = await do(net, us.put(u)); t0 = table(c, M).get("note")
            for w in list(net.waiting): await net.release(w)
            t1 = table(c, M).get("note"); s = await plain(us.save(u)); t2 = table(c, M).get("note")
            res[f"{M.__name__}:{'/'.join(plans)}"] = (r[:40], t0, "late:", t1, "save", s[:30], t2, u.note)
    return res
@case
async def putback_then_update():
    res = {}
    for M in (U, V):
        for p in ("applied","unsent"):
            for how in ("update","save","patch","tx","batch"):
                net, c, us, u = await loaded(M, note="a"); u.note = "b"; await do(net, us.put(u), "cancel-"+p); u.note = "a"
                if how == "update": r = await plain(us.update(u, M.n.add(1))); r += " " + await plain(us.save(u))
                elif how == "save": r = await plain(us.save(u))
                elif how == "patch": r = await plain(us.patch(u, {"n": 5}, fields=[M.n])); r += " " + await plain(us.save(u))
                elif how == "batch": r = await plain(us.batch_put([u]))
                else:
                    async def tx():
                        async with c.transaction() as t: t.save(u)
                    r = await plain(tx())
                res[f"{M.__name__}:{p}:{how}"] = (r[:70], table(c, M).get("note"), u.note)
    return {k: v for k, v in res.items() if v[1] != "a" or v[2] != "a" or "ok" not in v[0]} or f"{len(res)} right"
@case
async def token_beside_cut_tx():
    "update(token=) answered, a transaction without a token cut (applied or not), the token again"
    res = {}
    for M in (U, V):
        for first in ("ok", "cancel-applied", "cancel-unsent"):
            for p in ("cancel-applied", "cancel-unsent", "cancel-later"):
                for other in ("n", "note"):
                    net, c, us, u = await loaded(M); 
                    a = await do(net, us.update(u, M.n.add(1), token="t"), first)
                    async def tx():
                        async with c.transaction() as t: t.update(u, M.n.add(10) if other == "n" else M.note.set("x"))
                    b = await do(net, tx(), p); txs = net.sent[-1]; d = await do(net, us.update(u, M.n.add(1), token="t"))
                    for w in list(net.waiting): await net.release(w)
                    e = await plain(us.update(u, M.n.add(1), token="t")) if d != "ok" else "-"
                    t = table(c, M); applied = txs.applied
                    want = 1 + (10 if other == "n" and applied else 0)
                    u.status = "mine"; s = await plain(us.save(u)); t2 = table(c, M)
                    ok = t["n"] == want and (s != "ok" or (t2["n"] == want and t2["status"] == "mine" and (other == "n" or not applied or t2.get("note") == "x")))
                    res[f"{M.__name__}:{first}:{p}:{other}"] = (ok, a, b, d[:90], e[:60], t["n"], want, "save", s[:60], t2["n"], t2.get("note"))
    bad = {k: v[1:] for k, v in res.items() if not v[0]}
    ref = {k: v[1:] for k, v in res.items() if v[0] and ("ok" != v[3] or v[8] != "ok")}
    return f"{len(res)} cases, wrong {bad}, refused {ref}"
if __name__ == "__main__": run()
