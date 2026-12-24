"""What becomes of an instance that is copied, pickled, deleted, shared by two clients or tables, changed by hooks: run on both versions."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "findings"))
import copy, datetime as dt, pickle, uuid
from common import *
from dynamoxy import created_at, ttl


class Rich(dynamoxy.Model, table="rich"):
    id: Attr[str] = partition_key()
    org: Attr[str] = field(default="o")
    name: Attr[str] = field(default="n")
    email: Attr[str | None] = field(default=None, unique=True)
    label: Attr[str] = field(template="L#{name}#{org}")
    seen: Attr[str | None] = field(default=None, if_missing="unseen") if False else field(default=None)
    ref: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex)
    tags: Attr[set[str]] = field(default_factory=set)
    log: Attr[list[int]] = field(default_factory=list)
    doc: Attr[dict[str, int]] = field(default_factory=dict)
    n: Attr[int] = field(default=0)
    at: Attr[dt.datetime | None] = field(default=None)
    exp: Attr[dt.datetime | None] = ttl(default=None)
    made: Attr[dt.datetime] = created_at()
    changed: Attr[dt.datetime] = updated_at()


def new(M=Rich, **options):
    net = Network()
    client = testing.memory_client(tables=(Rich, User, Versioned), retry=dynamoxy.RetryPolicy.none(), **options)
    client.use(net)
    return net, client, client.model(M)


def names(instance):
    return sorted(str(a.path) for a in dynamoxy.changes(instance))


async def item(client, M=Rich):
    return {k: v for k, v in testing.items(client, M)[0].items() if k not in ("_wid", "made", "changed")}


CHECKS = []
def check(f): CHECKS.append(f); return f


@check
async def every_kind_of_copy_of_an_instance_with_changes():
    for how in ("copy.copy", "deepcopy", "pickle", "same"):
        for loaded in (True, False):
            net, client, r = new()
            a = await r.create(Rich(id="1", tags={"a"}, log=[1], doc={"k": 1}))
            if loaded: a = await r.get(Rich.id.eq("1"))
            a.name = "x"; a.log.append(2); a.doc["z"] = 9
            b = {"copy.copy": copy.copy, "deepcopy": copy.deepcopy, "pickle": lambda x: pickle.loads(pickle.dumps(x)), "same": lambda x: x}[how](a)
            with dynamoxy.use(client):
                before = names(b)
            await r.update(b, Rich.n.add(1))
            after = names(b)
            await r.save(b)
            i = await item(client)
            print("  ", how, loaded, before, after, i["name"], i["label"], i["log"], i["doc"], i["n"])


@check
async def a_copy_of_an_instance_with_a_cut_write():
    for how in ("copy.copy", "deepcopy", "pickle"):
        for M in (User, Versioned):
            net, client, r = new(M)
            a = await r.create(M(id="u1"))
            a.note = "mine"
            await cut(net, r.update(a, M.n.add(1)))
            b = {"copy.copy": copy.copy, "deepcopy": copy.deepcopy, "pickle": lambda x: pickle.loads(pickle.dumps(x))}[how](a)
            print("  ", how, M.__name__, await outcome(r.save(b)), {k: v for k, v in stored(client, M).items() if k in ("n", "note")})


@check
async def a_copy_of_an_instance_that_is_behind():
    for how in ("copy.copy", "deepcopy", "pickle"):
        net, client, r = new(User)
        a = await r.create(User(id="u1"))
        a.note = "mine"
        net.reads = ["fail"]
        async with client.transaction() as tx: tx.update(a, User.n.add(1))
        b = {"copy.copy": copy.copy, "deepcopy": copy.deepcopy, "pickle": lambda x: pickle.loads(pickle.dumps(x))}[how](a)
        first = await outcome(r.save(b))
        await r.update(b, User.n.add(1))
        print("  ", how, first, "held", b.note, b.n, await outcome(r.save(b)), stored(client)["note"], stored(client)["n"])


@check
async def from_item_and_an_instance_made_by_hand():
    net, client, r = new()
    a = r.from_item({"id": "1", "name": "s", "org": "o", "ref": "r", "n": 3, "label": "L#s#o", "made": 1, "changed": 1} if False else (await r.create(Rich(id="1")), testing.items(client, Rich)[0])[1])
    a.name = "x"
    await r.update(a, Rich.n.add(1)); print("   from_item", a.name, names(a)); await r.save(a); print("  ", await item(client))
    b = Rich(id="1", name="address")
    await r.update(b, Rich.n.add(1)); print("   address", b.name, b.n, names(b))


@check
async def reuse_after_a_delete():
    for M in (User, Versioned):
        net, client, r = new(M)
        a = await r.create(M(id="u1", note="x"))
        await r.delete(a); a.n = 5
        print("  ", M.__name__, "create", await outcome(r.create(a)), {k: v for k, v in stored(client, M).items() if k in ("n", "note")})
        await r.delete(a)
        print("  ", M.__name__, "update", await outcome(r.update(a, M.n.add(1))), testing.items(client, M))
        print("  ", M.__name__, "upsert", await outcome(r.update(a, M.n.add(1), upsert=True)), [{k: v for k, v in i.items() if k in ("n", "note")} for i in testing.items(client, M)], a.n, a.note)
        await r.delete(a); a.note = "again"
        print("  ", M.__name__, "save", await outcome(r.save(a)), [{k: v for k, v in i.items() if k in ("n", "note")} for i in testing.items(client, M)])
        a.note = "cut"; await cut(net, r.delete(a)); a.note = "after"
        print("  ", M.__name__, "save after a cut delete", await outcome(r.save(a)), [i.get("note") for i in testing.items(client, M)], a.note)


@check
async def an_instance_of_two_clients():
    for M in (User, Versioned):
        net, c1, r1 = new(M); net2, c2, r2 = new(M)
        a = await r1.create(M(id="u1", note="x")); await r2.create(M(id="u1", note="other", n=70))
        a.note = "mine"
        print("  ", M.__name__, "update in the other table", await outcome(r2.update(a, M.n.add(1))), "held", a.note, a.n, "| save", await outcome(r2.save(a)), stored(c2, M).get("note"), stored(c2, M)["n"], "first table", stored(c1, M)["note"])
        a.note = "back"
        print("  ", M.__name__, "save in the first", await outcome(r1.save(a)), stored(c1, M)["note"], stored(c1, M)["n"])
        await cut(net, r1.update(a, M.n.add(100))); 
        print("  ", M.__name__, "cut in the first, save in the second", await outcome(r2.save(a)), stored(c2, M)["n"], "| first", stored(c1, M)["n"], "| save there", await outcome(r1.save(a)), stored(c1, M)["n"])


@check
async def in_place_changes_and_replacing_actions():
    net, client, r = new()
    a = await r.create(Rich(id="1", tags={"a"}, log=[1], doc={"k": 1}))
    a.tags.add("b"); a.doc["k"] = 2
    for action in (Rich.tags.add({"c"}), Rich.log.append([5]), Rich.doc["q"].set(1), Rich.doc.set({"only": 1}), Rich.tags.remove()):
        print("  ", await outcome(r.update(a, action)), sorted(a.tags), a.log, a.doc, names(a))


@check
async def derived_unique_and_times():
    net, client, r = new()
    a = await r.create(Rich(id="1", email="a@x", at=dt.datetime(2026, 1, 1, tzinfo=dt.UTC)))
    a.name = "x"; a.email = "b@x"; a.at = dt.datetime(2027, 1, 1, tzinfo=dt.UTC); a.exp = dt.datetime(2030, 1, 1, tzinfo=dt.UTC)
    await r.update(a, Rich.n.add(1))
    print("   after update:", a.name, a.label, a.email, a.at.year, a.exp and a.exp.year, names(a), (await item(client))["label"])
    await r.update(a, Rich.org.set("p"))
    print("   org set while name is assigned:", a.label, (await item(client))["label"], (await item(client))["name"])
    print("  ", await outcome(r.save(a)), await item(client), a.label)
    print("   guards", sorted(i["id"] for i in client_raw(client)))
    a.made = dt.datetime(2000, 1, 1, tzinfo=dt.UTC); a.changed = a.made
    await r.update(a, Rich.n.add(1)); print("   assigned derived/created/updated:", a.label, a.made.year, a.changed.year, names(a))


def client_raw(client):
    return testing.items(client, "rich") if True else []


@check
async def hooks():
    async def another(u, ctx): u.note = "hooked"
    async def same(u, ctx): u.status = "hooked"
    async def shown(u, ctx): u.note = "shown"
    def upper(u, ctx): u.note = (u.note or "").upper()
    async def raises(u, ctx): u.note = "half"; raise RuntimeError("no")
    async def in_place(u, ctx): u.tags.add("hook")
    for point, hook, assign in (("before_update", another, False), ("before_update", same, False), ("before_update", in_place, False),
                        ("after_update", shown, False), ("after_update", shown, True), ("after_update", in_place, False), ("after_load", upper, False), ("after_load", upper, True),
                        ("before_save", another, True), ("before_save", raises, True), ("after_save", shown, True), ("after_save", in_place, True),
                        ("before_update", raises, False), ("after_update", raises, False), ("after_save", raises, False)):
        net, client, r = new(User)
        a = await r.create(User(id="u1", note="plain"))
        client.hooks.add(point, hook, User)
        a = await r.get(User.id.eq("u1"))
        if assign: a.note = "mine"
        how = []
        for call in (lambda: r.update(a, User.status.set("s")), lambda: r.save(a), lambda: r.update(a, User.n.add(1)), lambda: r.save(a)):
            try: how.append(await outcome(call()))
            except RuntimeError as e: how.append("raises")
            how.append((a.note, a.status, sorted(a.tags), "changes", names(a) if point not in ("after_load", "before_save") else "-"))
        print("  ", point, hook.__name__, "assigned" if assign else "", *how, {k: v for k, v in stored(client).items() if k in ("n", "note", "status", "tags")}, sep="\n        ")


@check
async def projections():
    net, client, r = new(User)
    await r.create(User(id="u1", note="x", tags={"a"}))
    p = await r.query(User.id.eq("u1")).project(User.id, User.note, as_model=True).first()
    p.note = "mine"
    try: print("  ", await outcome(r.update(p, User.n.add(1))), p.note, p.n, end=" ")
    except Exception as e: print("  ", repr(e)[:120], end=" ")
    print(await outcome(r.save(p)), {k: v for k, v in stored(client).items() if k != "_wid"})


async def main():
    only = sys.argv[1:]
    for f in CHECKS:
        if only and f.__name__ not in only: continue
        print(f.__name__)
        try: await f()
        except Exception as e:
            import traceback; print("   !!", type(e).__name__, str(e)[:300], traceback.extract_tb(e.__traceback__)[1].lineno if len(traceback.extract_tb(e.__traceback__))>1 else "")
asyncio.run(main())
