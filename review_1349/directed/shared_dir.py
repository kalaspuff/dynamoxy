"""Directed cases of point 2 and 3: overlapping puts, repeats beside another task's answer, waiting saves."""
from dc import *
from gated import V, U
CASES.clear()
async def loaded(M, **kw):
    net, c, us = client_for(M); g = Gate(c); await us.create(M(id="u1", n=1, **kw)); return net, c, us, g, await us.get_or_raise(M.id.eq("u1"))
async def puts_opposite(M, first_after):
    """two put() overlap; the first called is applied last; both answered"""
    net, c, us, g, u = await loaded(M)
    u.note = "first"; a = await g.start(us.put(u), "before"); u.note = "second"; b = await g.start(us.put(u), "after")
    if first_after:   # answer of the second comes first
        g.held[1].set(); rb = await b; g.held[0].set(); ra = await a
    else:
        g.held[0].set(); ra = await a; g.held[1].set(); rb = await b
    t = table(c, M); s = u.note; u.status = "mine"; r = await plain(us.save(u))
    return f"{ra}/{rb} table {t.get('note')} instance {s} -> save {r[:60]} table {table(c, M).get('note')}"
for M in (V, U):
    for x in (True, False):
        async def f(M=M, x=x): return await puts_opposite(M, x)
        f.__name__ = f"puts_opposite_{M.__name__}_{int(x)}"; CASES.append(f)
async def repeat_after_answer(M, how):
    """add() applied and cut; another task's answer or refresh() brings it into the instance; add() made again"""
    net, c, us, g, u = await loaded(M)
    o = [await do(net, us.update(u, M.n.add(1)), "cancel-applied")]
    if how == "refresh": o.append(await plain(us.refresh(u)))
    elif how == "update": o.append(await plain(us.update(u, M.note.set("x"))))
    elif how == "save": o.append(await plain(us.save(u)))
    o.append(await plain(us.update(u, M.n.add(1)))); return o, "n", table(c, M)["n"]
for M in (V, U):
    for h in ("none", "refresh", "update", "save"):
        async def f(M=M, h=h): return await repeat_after_answer(M, h)
        f.__name__ = f"repeat_{M.__name__}_{h}"; CASES.append(f)
async def token_repeat(M, h):
    net, c, us, g, u = await loaded(M)
    o = [await do(net, us.update(u, M.n.add(1), token="t"), "cancel-applied")]
    if h == "refresh": o.append(await plain(us.refresh(u)))
    elif h == "update": o.append(await plain(us.update(u, M.note.set("x"))))
    elif h == "copy": u = copy.copy(u)
    elif h == "reload": u = await us.get_or_raise(M.id.eq("u1"))
    o.append((await plain(us.update(u, M.n.add(1), token="t")))[:60]); return o, "n", table(c, M)["n"]
for M in (V, U):
    for h in ("none", "refresh", "update", "copy", "reload"):
        async def f(M=M, h=h): return await token_repeat(M, h)
        f.__name__ = f"tokenrepeat_{M.__name__}_{h}"; CASES.append(f)
@case
async def first_token_after_cut_save():
    out = []
    for M in (V, U):
        net, c, us, g, u = await loaded(M); u.note = "a"
        x = await do(net, us.save(u), "cancel-applied"); r = await plain(us.update(u, M.n.add(1), token="fresh")); out.append((M.__name__, x, r[:200], table(c, M)["n"]))
    return out
@case
async def other_token_same_actions():
    out = []
    for M in (V, U):
        net, c, us, g, u = await loaded(M)
        x = await do(net, us.update(u, M.n.add(1), token="one"), "cancel-applied"); r = await plain(us.update(u, M.n.add(1), token="two")); out.append((M.__name__, x, r[:200], table(c, M)["n"], u.n))
    return out
run()
