"""Random sequences on models whose index key or unique value relies on constraints, or on defaults that the item lacks."""
from dc import *
import random, uuid, pydantic, datetime as dt
from typing import Annotated
from dynamoxy import GlobalIndex
def make(ver, uniq):
    ns = {}
    class M(dynamoxy.Model, table=f"keys{ver:d}{uniq:d}", entity="M"):
        id: Attr[str] = partition_key()
        a: Attr[int] = field(default=0, ge=0, le=9)
        b: Attr[int] = field(default=0, ge=0, le=9)
        note: Attr[str | None] = field(default=None)
        day: Attr[str] = field(default="mon", min_length=3, max_length=3)
        uid: Attr[uuid.UUID] = field(default_factory=uuid.uuid4)
        if uniq:
            code: Attr[str] = field(template="{a}{b}{day}{uid}", unique=True)
        else:
            code: Attr[str] = field(template="{a}{b}{day}{uid}")
            by_code = GlobalIndex(partition_key=code)
        if ver: v: Attr[str] = version()
    M.__name__ = M.__qualname__ = f"M{'V' if ver else 'x'}{'U' if uniq else 'x'}"
    globals()[M.__name__] = M
    return M
MODELS = [make(v, u) for v in (0, 1) for u in (0, 1)]
def raw(c, M):
    return next((dict(i) for i in testing.items(c, M) if i["id"] == "u1"), None)
def vals(M, t): 
    i = M.__dynamoxy_schema__ if hasattr(M, "__dynamoxy_schema__") else None
    return {"a": t.get("a", 0), "b": t.get("b", 0), "note": t.get("note"), "day": t.get("day", "mon")}
async def round_(seed, trace=False):
    r = random.Random(seed); M = r.choice(MODELS); net, c, us = client_for(M)
    probs = []; log = []; open_ = set()
    if r.random() < .5:
        item = {"id": "u1", "_type": "M"}
        await c.table(M.__dict__.get("__table__", None) or us.table_name).put(item)
    else: await us.create(M(id="u1", a=r.randint(0, 9), b=r.randint(0, 9)))
    u = await us.get_or_raise(M.id.eq("u1")); tok = 0; last = None
    for step in range(r.randint(3, 9)):
        before = raw(c, M)
        op = r.choice(["add", "add", "addtoken", "txadd", "again", "again", "again", "assign", "foreign", "save", "note", "refresh", "copy", "day", "upsert"])
        plan = r.choice(["ok", "ok", "cancel-applied", "cancel-unsent", "lost-applied"])
        if op == "assign":
            f = r.choice(["note", "b", "day"]); setattr(u, f, {"note": f"m{step}", "b": r.randint(0, 9), "day": r.choice(["tue", "wed"])}[f]); log.append((op, f, getattr(u, f))); last = None; continue
        if op == "foreign":
            f = r.choice(["note", "a", "b", "day"]); x = {"note": f"t{step}", "a": r.randint(0, 9), "b": r.randint(0, 9), "day": r.choice(["thu", "fri"])}[f]
            await us.update({"id": "u1"}, getattr(M, f).set(x)); log.append((op, f, x)); last = None; continue
        if op == "copy": u = r.choice([copy.copy, copy.deepcopy, lambda x: pickle.loads(pickle.dumps(x))])(u); log.append(op); last = None; continue
        if op == "again":
            if last is None: continue
            kind, args = last
        else:
            k = r.choice([1, 1, 2, 5, -1, -3]); f = r.choice(["a", "b"]); tok += 1
            kind, args = op, (f, k, f"t{seed}-{tok}")
        f, k, t = args
        rep = op == "again" or (last is not None and op in ("add", "upsert") and last[0] == op and last[1][:2] == args[:2])
        async def call():
            A = getattr(M, f)
            if kind == "add": await us.update(u, A.add(k))
            elif kind == "upsert": await us.update(u, A.add(k), upsert=True)
            elif kind == "addtoken": await us.update(u, A.add(k), token=t)
            elif kind == "txadd":
                async with c.transaction() as tx: tx.update(u, A.add(k))
            elif kind == "note": await us.update(u, M.note.set(f"n{k}"))
            elif kind == "day": await us.update(u, M.day.set("sat"))
            elif kind == "save": await us.save(u)
            elif kind == "refresh": await us.refresh(u)
        net.sent.clear()
        prev = u.__dict__.copy() if False else {n: copy.copy(getattr(u, n)) for n in ("a", "b", "note", "day", "uid")}
        res = await do(net, call(), plan); after = raw(c, M)
        applied = [x for x in net.sent if x.applied and before != after]
        log.append((op, kind, args[:2], plan, res[:110], vals(M, after), {n: getattr(u, n) for n in ("a", "b", "note", "day")}))
        cutlast = last if rep else None
        if res in ("CUT", "UNKNOWN"): open_ |= {"add": {f}, "upsert": {f, "note", "day", "b"}, "addtoken": {f}, "txadd": {f}, "note": {"note"}, "day": {"day"}}.get(kind, set())
        # 1. the key is that of the item as read
        if "code" in after:
            d = us.from_item(after)
            want = f"{d.a}{d.b}{d.day}{d.uid}" if "uid" in after else None
            if after["code"] != want: probs.append(f"step {step}: key {after['code']} is not {want}")
            if not (0 <= d.b <= 9): probs.append(f"step {step}: out of range {vals(M,after)} from {vals(M,before)}")
        # 2. values
        va, vb = vals(M, before), vals(M, after)
        if kind in ("add", "addtoken", "txadd", "upsert"):
            if len(applied) > 1: probs.append(f"step {step}: applied {len(applied)} times")
            if applied and vb[f] != va[f] + k: probs.append(f"step {step}: {va[f]}+{k} -> {vb[f]}")
            if rep and applied and counted[0]: probs.append(f"step {step}: counted twice ({counted})")
            if res == "ok" and not applied and not (rep and counted[0]): probs.append(f"step {step}: answered, never applied")
            if res.startswith("Validation") and "code" in before | after:
                if f == "a" or 0 <= va[f] + k <= 9: probs.append(f"step {step}: refused {va[f]}+{k}: {res[:160]}")
                if rep and counted[0]: probs.append(f"step {step}: refused though its first attempt was applied: {res[:120]}")
            if res == "ok" and getattr(u, f) != vb[f]: probs.append(f"step {step}: instance {f}={getattr(u, f)} item {vb[f]}")
            if res in ("CUT", "UNKNOWN") and not rep: counted = [bool(applied)]; last = (kind, args)
            elif res in ("CUT", "UNKNOWN"): counted[0] = counted[0] or bool(applied)
            else:
                if res == "ok" or not rep: last = None
        else:
            if kind != "refresh" or res == "ok": last = None
            if kind == "save" and res == "ok":
                for n in ("note", "day", "b"):
                    if vb[n] != prev[n] and n not in open_: probs.append(f"step {step}: save stored {n}={vb[n]!r}, not {prev[n]!r}")
        if res == "ok": open_ = set()
        if res == "ok" and "uid" in after and str(u.uid) != after["uid"]: probs.append(f"step {step}: uid shown is not stored")
        if res not in ("ok", "CUT", "UNKNOWN") and not any(res.startswith(x) for x in ("ConditionalCheck", "VersionConfl", "Validation", "TransactionCanc")): probs.append(f"step {step}: {res[:150]}")
    if trace or probs: return M.__name__, seed, probs, log
    return None
async def main():
    a, n = int(sys.argv[1]), int(sys.argv[2]); tr = len(sys.argv) > 3
    print(os.path.dirname(dynamoxy.__file__)); from collections import Counter; cn = Counter(); shown = Counter()
    for s in range(a, a + n):
        try: x = await round_(s, tr)
        except Exception as e: x = ("?", s, ["harness " + "".join(traceback.format_exception_only(e))[:300] + str(traceback.extract_tb(e.__traceback__)[-1])], [])
        if x:
            import re
            key = re.sub(r"[0-9]+|'.*?'", "#", x[2][0].split(": ", 1)[-1])[:70] if x[2] else "-"; cn[key] += 1; shown[key] += 1
            if shown[key] <= 2 or tr: print(x[0], "seed", x[1], x[2]); [print("     ", l) for l in x[3]]
    print("rounds", n, dict(cn))
asyncio.run(main())
