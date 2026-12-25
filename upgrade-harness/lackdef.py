"""#526: items that OLD stored before a field with a default was added to a template (#527 fixes update() in NEW).
old/bin/python lackdef.py PORT [SEED]: OLD stores them under the first model; then processes of both versions, with the changed model,
update them in turns and at once; then the repair that the changelog describes. Prints what must hold, and BAD n (0)."""
import asyncio, json, os, random, subprocess, sys, uuid, warnings
warnings.simplefilter("ignore")
import dynamoxy as dx
from dynamoxy import Attr, F, Model, field, partition_key
def new_id(): return uuid.uuid4().hex[:8]
def models(version2):
    out = []
    for kind in ("plain", "uniq", "uver", "made"):
        ns = {"__annotations__": {}, "__module__": __name__}
        def add(n, t, v=None):
            ns["__annotations__"][n] = t
            if v is not None: ns[n] = v
        add("pk", Attr[str], partition_key()); add("name", Attr[str]); add("visits", Attr[int], field(default=0))
        t = "L#{name}"
        if version2:
            add("plan", Attr[str] if kind == "made" else Attr[int], field(default_factory=new_id) if kind == "made" else field(default=0)); t += "#{plan}"
        add("label", Attr[str], field(template=t, unique=kind in ("uniq", "uver", "made")))
        if kind == "uver": add("version", Attr[str], dx.version())
        ns["by_label"] = dx.GlobalIndex(partition_key="label")
        out.append(type(Model)(kind.title(), (Model,), ns, table=f"lack-{kind}"))
    return out
def client(port, prefix): return dx.Client(endpoint_url=f"http://127.0.0.1:{port}", region="us-east-1", credentials=dx.Credentials("test", "test"), table_prefix=prefix)
N = 24
async def work(c, args):
    """update the items START::STEP, ROUNDS times, each in a random way"""
    seed, start, step, rounds = args; r = random.Random(seed); acked = {}; bad = []; names = {}
    for M in models(True):
        repo = c.model(M)
        for _ in range(rounds):
            for i in range(start, N, step):
                pk = f"i{i}"; name = f"n{seed}-{new_id()}"; acts = (F("name").set(name), F("visits").add(1)); how = r.choice(["key", "inst", "token", "tx", "patch"])
                for attempt in range(30):
                    try:
                        if how == "key" and M.__name__ != "Uver": await repo.update({"pk": pk}, *acts)
                        elif how == "token" and M.__name__ != "Uver": await repo.update({"pk": pk}, *acts, token=new_id())
                        elif how == "tx":
                            u = await repo.get_or_raise({"pk": pk}, consistent=True)
                            async with c.transaction() as tx: tx.update(u, *acts)
                        else:
                            u = await repo.get_or_raise({"pk": pk}, consistent=True)
                            if how == "patch": await repo.patch(u, {"name": name}, fields=["name"]); await repo.update({"pk": pk} if M.__name__ != "Uver" else u, F("visits").add(1))
                            else: await repo.update(u, *acts)
                        break
                    except (dx.ConditionalCheckFailedError, dx.VersionConflictError, dx.TransactionCanceledError): await asyncio.sleep(r.random() * .02)
                else: bad.append(("GAVE UP", M.__name__, pk, how)); continue
                k = f"{M.__name__}/{pk}"; acked[k] = acked.get(k, 0) + 1; names[k] = name
    return {"acked": acked, "bad": bad, "names": names, "v": dx.__version__}
async def look(c):
    """every item against its template, the guards against the items, the index against both"""
    out = {}
    for M in models(True):
        repo = c.model(M); raw = [i async for i in repo.table.scan(consistent=True)]; its = [i for i in raw if not str(i["pk"]).startswith("_unique")]; guards = len(raw) - len(its)
        lost = sorted(i["pk"] for i in its if "label" not in i); wrong = []; noidx = []
        for i in its:
            if "label" not in i: continue
            plan = i.get("plan", 0 if M.__name__ != "Made" else None)
            if i["label"] != f"L#{i['name']}#{plan}" and not (i["label"] == f"L#{i['name']}" and "plan" not in i): wrong.append(i["pk"])
            q = await repo.query(F("label").eq(i["label"]), index="by_label").all()
            if [u.pk for u in q] != [i["pk"]]: noidx.append(i["pk"])
        v = None
        if M.__name__ != "Plain":
            x = await repo.verify_unique(); v = [len(x.missing), len(x.orphaned), len(x.duplicates)]
        out[M.__name__] = dict(items=len(its), lost=lost, wrong=wrong, not_in_index=noidx, guards=guards, verify=v, visits={i["pk"]: int(i["visits"]) for i in its}, plan_stored=sum("plan" in i for i in its))
    return out
async def repair(c):
    """the changelog's steps, word for word; before it, another item takes the value that a damaged one had"""
    out = {}
    for M in models(True):
        repo = c.model(M); found = sorted(u.pk for u in await repo.scan().filter(M.label.not_exists()).all()); clash = None
        if M.__name__ in ("Uniq", "Uver") and found:
            d = await repo.get_or_raise({"pk": found[0]}); await repo.create(M(pk="thief", name=d.name)); clash = found[0]
        failed = []; kw = {}
        res = await repo.rewrite(lambda user: user, on_error=lambda e, u: failed.append([u.pk, type(e).__name__])) if M.__name__ != "Plain" else await repo.rewrite(lambda user: user)
        again = await repo.rewrite(lambda user: user, on_error=lambda e, u: None)
        left = sorted(u.pk for u in await repo.scan().filter(M.label.not_exists()).all())
        if clash: await repo.delete(await repo.get_or_raise({"pk": "thief"})); await repo.save(await repo.get_or_raise({"pk": clash}))
        out[M.__name__] = dict(found=found, clash=clash, failed=failed, left=left, written=res.written, again=again.written, end=[u.pk for u in await repo.scan().filter(M.label.not_exists()).all()])
    return out
async def child(cmd, port, prefix, args):
    async with client(port, prefix) as c:
        if cmd == "store":
            for M in models(False):
                await c.create_tables(M)
                for i in range(N): await c.model(M).create(M(pk=f"i{i}", name=f"first{i}"))
            out = {}
        else: out = await {"work": lambda: work(c, args), "look": lambda: look(c), "repair": lambda: repair(c)}[cmd]()
    print(json.dumps(out))
if len(sys.argv) > 3: asyncio.run(child(sys.argv[2], sys.argv[1], sys.argv[3], json.loads(sys.argv[4]))); sys.exit()
port = sys.argv[1]; seed = int(sys.argv[2]) if len(sys.argv) > 2 else 1; prefix = f"l{uuid.uuid4().hex[:6]}-"; bad = []; acked = {}
def start(v, cmd, *args): return subprocess.Popen([f"/tmp/up/{v}/bin/python", __file__, port, cmd, prefix, json.dumps(args)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
def end(p):
    o, e = p.communicate(timeout=240)
    if p.returncode: print(e[-3000:]); raise SystemExit("child failed")
    o = json.loads(o); bad.extend(o.get("bad", [])) if isinstance(o.get("bad"), list) else None
    for k, n in o.get("acked", {}).items(): acked[k] = acked.get(k, 0) + n
    return o
def run(v, cmd, *a): return end(start(v, cmd, *a))
def check(what, ok, more=""):
    print(("ok  " if ok else "BAD ") + what, more); ok or bad.append(what)
def lost(): return {k: v["lost"] for k, v in run("new", "look").items()}
def every(pks): return {k: sorted(pks) for k in ("Plain", "Uniq", "Uver", "Made")}
OLD_DAMAGES = tuple(map(int, os.environ.get("OLD", "0.10.0").split(".")[:2])) < (0, 10)  # #527 is in 0.10.0
odd = [f"i{i}" for i in range(1, N, 2)]; allp = [f"i{i}" for i in range(N)]
def sound(what, state, damaged_ok=False):
    for k, s in state.items():
        g = None if k == "Plain" else s["items"] - len(s["lost"])
        check(f"{what}, {k}: templates, index and guards agree", not s["wrong"] and not s["not_in_index"] and (g is None or s["guards"] == g and not any(s["verify"])) and (damaged_ok or not s["lost"]), {x: s[x] for x in ("wrong", "not_in_index", "guards", "verify", "plan_stored")} | {"lost": len(s["lost"])})
        check(f"{what}, {k}: every answered update counted once", all(s["visits"][p] == acked.get(f"{k}/{p}", 0) for p in allp))
run("old", "store")
run("new", "work", seed, 0, 1, 1); s = run("new", "look"); sound("NEW updated items that OLD stored", s)
prefix = f"m{uuid.uuid4().hex[:6]}-"; acked.clear(); run("old", "store")
run("new", "work", seed + 1, 0, 2, 1); run("old", "work", seed + 2, 1, 2, 1); s = run("new", "look")
print("lost after OLD updated the odd ones, NEW the even ones:", {k: len(v["lost"]) for k, v in s.items()})
check("OLD's updates damage (before 0.10.0), NEW's do not", all(set(v["lost"]) <= set(odd if OLD_DAMAGES else ()) for v in s.values()) and s["Plain"]["lost"] == (sorted(odd) if OLD_DAMAGES else [])); sound("after turns", s, OLD_DAMAGES)
run("new", "work", seed + 3, 0, 1, 1); s = run("new", "look"); sound("NEW's update of a field of the template mends them", s)
for n in range(2):  # the rolling deploy: both at once on the same items
    for p in [start(v, "work", seed * 10 + n * 4 + i + 4, 0, 1, 2) for i, v in enumerate(("old", "new", "old", "new"))]: end(p)
    s = run("new", "look"); print("lost during the deploy:", {k: len(v["lost"]) for k, v in s.items()}); sound("both at once", s, OLD_DAMAGES)
run("old", "work", seed + 90, 0, 3, 1)
s = run("new", "look"); damaged = {k: v["lost"] for k, v in s.items()}; r = run("new", "repair"); print("repair:", {k: {**v, "found": len(v["found"])} for k, v in r.items()})
for k, v in r.items():
    check(f"{k}: the scan finds exactly the damaged ones", v["found"] == damaged[k])
    check(f"{k}: rewrite() mends all but the one whose value was taken", v["left"] == ([v["clash"]] if v["clash"] else []) and v["failed"] == ([[v["clash"], "UniqueConstraintError"]] if v["clash"] else []) and v["again"] == 0 and not v["end"])
sound("after the repair", run("new", "look"))
prefix = f"d{uuid.uuid4().hex[:6]}-"; acked.clear(); run("old", "store"); run("old", "work", seed + 70, 0, 1, 1); r = run("new", "repair")  # damaged by OLD alone, defaults made anew included
check("damaged by OLD alone: all found and mended", all(len(v["found"]) == (N if OLD_DAMAGES else 0) and not v["end"] for v in r.values())); sound("OLD's damage repaired", run("new", "look"))
run("old", "work", seed + 99, 0, 1, 1); s = run("new", "look"); check("OLD harms none that were repaired (a rollback)", not any(v["lost"] or v["wrong"] or any(v["verify"] or []) for v in s.values()))
print("BAD", len(bad), bad[:5])
