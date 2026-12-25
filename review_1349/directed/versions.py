from dc import *
class V(dynamoxy.Model, table="vtable"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active"); v: Attr[str] = version()
class Old(dynamoxy.Model, table="vtable"):
    """the same table before it had a version"""
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str|None] = field(default=None)
    status: Attr[str] = field(default="active")
async def two(net, first, second, hold=("late",)):
    """first is called first and answered last"""
    net.plans = list(hold)
    a = asyncio.ensure_future(do_plain(first)); await asyncio.sleep(0); await asyncio.sleep(0)
    b = asyncio.ensure_future(do_plain(second))
    return await a, await b
async def do_plain(call):
    try: await call; return "ok"
    except asyncio.CancelledError: return "CUT"
    except Exception as e: return f"{type(e).__name__}({str(e)[:120]})"
def fresh(): return client_for(V)
async def made(us, **kw):
    await us.create(V(id="u1", **kw)); return await us.get_or_raise(V.id.eq("u1"))
@case
async def no_version_in_item():
    net, c = client_for(V)[:2]; us = c.model(V); old = c.model(Old)
    await old.create(Old(id="u1", n=1)); u = await us.get_or_raise(V.id.eq("u1"))
    out = [repr(u.v)]
    u.note = "mine"
    out.append(await do(net, us.update(u, V.n.add(1)))); out.append(show(u, "n", "note", "v")[:60])
    out.append(await do(net, us.save(u))); return out, table(c, V)
@case
async def no_version_cut_then_other():
    net, c = client_for(V)[:2]; us = c.model(V); old = c.model(Old)
    await old.create(Old(id="u1", n=1)); u = await us.get_or_raise(V.id.eq("u1"))
    out = [await do(net, us.update(u, V.n.add(1)), "cancel-applied")]
    u.note = "mine"; out.append(await do(net, us.save(u))); return out, table(c, V)
@case
async def no_version_other_writer_unversioned():
    """another service that knows of no version changes the item: the version stays equal"""
    net, c = client_for(V)[:2]; us = c.model(V)
    u = await made(us, n=1)
    await c.table("vtable").update({"id": "u1"}, F("note").set("theirs"))
    u.note = "mine"; out = [await do(net, us.update(u, V.n.add(1))), show(u, "n", "note")]
    out.append(await do(net, us.save(u))); return out, table(c, V)
@case
async def late_two_updates_no_version():
    net, c = client_for(V)[:2]; us = c.model(V); old = c.model(Old)
    await old.create(Old(id="u1", n=1)); u = await us.get_or_raise(V.id.eq("u1"))
    r = await two(net, us.update(u, V.n.add(1)), us.update(u, V.note.set("x")))
    return r, show(u, "n", "note"), await do(net, us.save(u)), table(c, V)
@case
async def late_two_updates():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    r = await two(net, us.update(u, V.n.add(1)), us.update(u, V.note.set("x")))
    return r, show(u, "n", "note"), await do(net, us.save(u)), table(c, V)
@case
async def late_update_after_delete_create():
    """late answer of an update, while the same instance was deleted and created again"""
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    async def again():
        await us.delete(u); u.n = 50; await us.create(u)
    r = await two(net, us.update(u, V.n.add(1)), again())
    s = show(u, "n", "note"); same = u.v == table(c, V)["v"]
    u.note = "z"; return r, s, "same version", same, await do(net, us.save(u)), table(c, V)
@case
async def late_update_after_delete():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    r = await two(net, us.update(u, V.n.add(1)), us.delete(u))
    s = show(u, "n", "note"); u.note = "z"
    return r, s, "save", await do(net, us.save(u)), table(c, V)
@case
async def late_put_after_delete():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1); u.n = 2
    r = await two(net, us.put(u), us.delete(u))
    s = show(u, "n", "note"); u.note = "z"
    return r, s, "save", await do(net, us.save(u)), table(c, V)
@case
async def late_save_after_delete_create():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1); u.n = 2
    async def again():
        await us.delete(u); u.n = 50; await us.create(u)
    r = await two(net, us.save(u), again())
    s = show(u, "n", "note"); u.note = "z"
    return r, s, "save", await do(net, us.save(u)), table(c, V)
@case
async def recreated_by_other():
    """another writer deletes and creates it again; the instance updates, then saves its unsaved change"""
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    u.note = "mine"; await us.delete({"id": "u1"}); await us.create(V(id="u1", n=70))
    out = [await do(net, us.update(u, V.n.add(1))), show(u, "n", "note"), await do(net, us.save(u))]
    return out, table(c, V)
@case
async def recreated_by_other_during_cut():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    out = [await do(net, us.update(u, V.n.add(1)), "cancel-applied")]
    await us.delete({"id": "u1"}); await us.create(V(id="u1", n=70))
    out += [await do(net, us.update(u, V.n.add(1))), show(u, "n", "note")]
    u.note = "x"; out.append(await do(net, us.save(u)))
    return out, table(c, V)
@case
async def restored_backup_same_version():
    """the item is put back from an export: same version again, other values"""
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    backup = [i for i in testing.items(c, V)][0]
    await us.update(u, V.n.add(5)); await us.update(u, V.note.set("late"))
    await c.table("vtable").put(dict(backup))
    out = [await do(net, us.save(u)), await do(net, us.refresh(u)), show(u, "n", "note")]
    u.status = "s"; out.append(await do(net, us.save(u))); return out, table(c, V)
@case
async def refresh_restores_older_version_while_update_waits():
    """an update waits for its answer; the item is put back to the state before and the instance refreshed"""
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    backup = [i for i in testing.items(c, V)][0]
    async def restore():
        await asyncio.sleep(0); await c.table("vtable").put(dict(backup)); await us.refresh(u)
    r = await two(net, us.update(u, V.n.add(5)), restore())
    s = show(u, "n", "note"); u.note = "z"
    return r, s, await do(net, us.save(u)), table(c, V)
@case
async def shared_put_cut_then_save():
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    u.n = 2; o = [await do(net, us.put(u), "cancel-applied")]
    u.note = "a"; o.append(await do(net, us.save(u))); return o, table(c, V)
@case
async def two_puts_opposite():
    """two put() of one versioned instance, the first applied last"""
    net, c = client_for(V)[:2]; us = c.model(V); u = await made(us, n=1)
    u.n = 2; o = [await do(net, us.put(u), "cancel-later")]; w = net.waiting[0]
    u.n = 3; o.append(await do(net, us.put(u))); await net.release(w)
    t1 = table(c, V)["n"]; s = show(u, "n")
    u.note = "x"; o.append(await do(net, us.save(u))); return o, "table after late put n =", t1, s, table(c, V)
run()
