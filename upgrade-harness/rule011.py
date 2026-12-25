"""0.11.0: OLD and NEW at once on the same items, of models that changed after OLD stored them, and what a rollback leaves.
old/bin/python rule011.py PORT [SEED] [SECONDS]. Kinds: Card*: a hook pair encrypts and decrypts `number` and makes `search` of `holder`
(Card with a version and a nonce, CardS a version, CardU no version); Late: a version() declared after the items were stored; Tag, TagV: an index key's
and a unique template added after they were stored. Every write adds its id to `ops` and 1 to `n`, half of them through a proxy that loses answers;
calls with a version are also cut and made again on the instance (OLD's of Cards not: 0.10.0 stores what a hook made of an older value then, which is announced).
Prints what must hold, and BAD n (0)."""
import asyncio, collections, json, os, random, re, subprocess, sys, time, uuid, warnings
warnings.simplefilter("ignore")
import dynamoxy as dx
from dynamoxy import Attr, F, Model, field, partition_key
SIDE = "old" if os.path.basename(sys.prefix) == "old" else "new"
def models(second):
    class CardU(Model, table="cardu"):
        id: Attr[str] = partition_key(); number: Attr[str] = field(default=""); holder: Attr[str] = field(default=""); search: Attr[str] = field(default="")
        last: Attr[str] = field(default=""); n: Attr[int] = field(default=0); ops: Attr[set[str]] = field(default_factory=set); log: Attr[list[str]] = field(default_factory=list)
    class CardS(CardU, table="cards"): version: Attr[str] = dx.version()
    class Card(CardU, table="card"): version: Attr[str] = dx.version()
    class Late(Model, table="late"):
        id: Attr[str] = partition_key(); name: Attr[str]; last: Attr[str] = field(default=""); n: Attr[int] = field(default=0); ops: Attr[set[str]] = field(default_factory=set)
        if second: version: Attr[str] = dx.version()
    class Tag(Model, table="tag"):
        id: Attr[str] = partition_key(); name: Attr[str]; last: Attr[str] = field(default=""); n: Attr[int] = field(default=0); ops: Attr[set[str]] = field(default_factory=set)
        if second:
            label: Attr[str] = field(template="L#{name}"); handle: Attr[str] = field(template="H#{name}", unique=True); by_label = dx.GlobalIndex(partition_key="label")
    class TagV(Tag, table="tagv"): version: Attr[str] = dx.version()
    return {m.__name__: m for m in (Card, CardS, CardU, Late, Tag, TagV)}
def encrypt(c, _):
    if not c.number.startswith("#"): c.number = ("#" + uuid.uuid4().hex[:4] + ":" if type(c).__name__ == "Card" else "#:") + c.number[::-1]
    c.holder = c.holder.strip(); c.search = c.holder.casefold()
def plain(t): return t.split(":", 1)[1][::-1]
def decrypt(c, _):
    if c.number.startswith("#"): c.number = plain(c.number)
def client(port, prefix):
    c = dx.Client(endpoint_url=f"http://127.0.0.1:{port}", region="us-east-1", credentials=dx.Credentials("test", "test"), table_prefix=prefix); return c
def hooked(c, M):
    for n, m in M.items():
        if n.startswith("Card"): c.hooks.add("before_save", encrypt, model=m); c.hooks.add("after_save", decrypt, model=m); c.hooks.add("after_load", decrypt, model=m)
N = int(os.environ.get("RULE_N", 6)); POOL = 14 if N < 20 else 4 * N   # many items: each is met for the first time by both versions
FAIL = (dx.VersionConflictError, dx.UniqueConstraintError, dx.TransactionCanceledError, dx.ConditionalCheckFailedError, dx.ItemNotFoundError, dx.TransactionConflictError)
async def work(c, a):
    """random writes until the time is over; a = seed, seconds, first (the models before the change, writes by key only)"""
    seed, secs, first = a; r = random.Random(seed); M = models(not first); hooked(c, M); end = time.time() + secs; J = {}; errs = []; got = collections.Counter(); me = f"{SIDE}{seed}"
    kinds = [k for k in M if not first or k in ("Late", "Tag")]; j = 0
    async def one(i):
        kind = r.choice(kinds); m = M[kind]; repo = c.model(m); key = {"id": f"k{r.randrange(N)}"}; card = kind.startswith("Card"); ver = kind not in ("CardU", "Tag"); acts = [F("ops").add({i}), F("n").add(1)] + ([F("log").append([i])] if card else [])
        how = "key" if first else r.choice(["key", "inst", "patch", "changes", "tx", "keep"] + (["upsert"] * 2 if SIDE == "new" and not card else []) + (["save", "save", "put"] if ver else [])); new = r.random() < .6; sent = False; J[i] = [kind, key["id"], how, "unk"]; new and J[i].append("new")
        v = {"number": f"4-{i}", "holder": f" Ann {i} ", "last": i} if card else {"name": f"p{r.randrange(POOL)}", "last": i}
        x = None if how in ("key", "upsert") else await repo.get_or_raise(key, consistent=True)
        if x is not None and card and x.number.startswith("#"): errs.append(["READ ENCRYPTED", i, kind])
        if how in ("save", "put") or how == "changes" and ver:
            x.ops = x.ops | {i}; x.n += 1
            if card: x.log = [*x.log, i]
        if x is not None and new and how in ("save", "put", "changes", "keep"):
            for f, w in v.items(): setattr(x, f, w)
        seen = getattr(x, "version", None)
        async def call():
            if how == "key": await repo.update(key, *acts, *([F("name").set(v["name"]), F("last").set(i)] if new and not card and not first else []))
            elif how == "upsert": await repo.update(key, *acts, F("name").set_if_not_exists("none"), upsert=True)   # NEW only: OLD's gives older items a derived attribute of the default (#560, announced)
            elif how == "inst": await repo.update(x, *acts)
            elif how == "patch": await repo.patch(x, {**({"ops": x.ops | {i}, "n": x.n + 1} if ver else {}), **v}, fields=[*v, *(["ops", "n"] if ver else [])]) if ver or not card else await repo.patch(x, v, fields=[*v])
            elif how == "changes":
                await (repo.save(x) if ver else repo.update(x, *acts))
            elif how == "tx":
                async with c.transaction() as t: t.update(x, *acts)
            elif how == "keep":  # an update with an unsaved assignment, then a save: NEW stores it (announced), OLD dropped it
                await repo.update(x, *acts)
                if ver: await repo.save(x)
            elif how == "put": await repo.put(x, condition=F("version") == seen)   # without it a put() replaces what others wrote
            else: await repo.save(x)
        if how == "patch" and not ver: J[i][2] = "patch0"   # writes no id
        # a cut call is made again on the instance; NEW only for cards, and not without a version: the repeat counts twice when another writer wrote since, in both
        cuts = [.001 + r.random() * .02 for _ in range(r.choice([0, 0, 1, 2]))] if (SIDE == "new" or not card) and ver and how in ("save", "put", "inst", "patch") else []
        if how == "patch" and ver: cuts = []   # its values are of the instance as it was
        J[i].append(len(cuts))
        for t in [*cuts, None]:
            try:
                async with asyncio.timeout(t): await call(); J[i][3] = "ack"; return
            except TimeoutError: sent = True
            except FAIL as e:
                J[i][3] = "unk" if sent or how == "keep" or isinstance(e, dx.WriteOutcomeUnknownError) else "fail"; return
    async def loop():
        nonlocal j
        while time.time() < end:
            j += 1; i = f"{me}-{j}"
            try: await one(i)
            except dx.WriteOutcomeUnknownError: got["unknown"] += 1
            except dx.TransportError: got["transport"] += 1
            except Exception as e: errs.append([i, J.get(i), f"{type(e).__name__}: {str(e)[:300]}"])
    await asyncio.gather(*(loop() for _ in range(4)))
    return {"J": J, "bad": errs[:20], "got": got}
async def look(c, a):
    M = models(True); hooked(c, M); out = {}
    for k, m in M.items():
        repo = c.model(m); raw = {i["id"]: i async for i in repo.table.scan(consistent=True)}; its = {i: x for i, x in raw.items() if not i.startswith("_unique")}; p = []; idx = []
        for i, x in its.items():
            if k.startswith("Card"):
                if not re.fullmatch(r"#\w*:[\w-]*-4", x["number"]) and plain(x["number"]) != "1234": p.append(["NOT ENCRYPTED ONCE", i, x["number"]])
                elif x["last"] and plain(x["number"]) != f"4-{x['last']}": p.append(["TORN", i, x["number"], x["last"]])
                if x["search"] != x["holder"].casefold() or x["holder"] != x["holder"].strip(): p.append(["SEARCH", i, x["search"], x["holder"]])
                if x["last"] and not x["holder"].endswith(x["last"]): p.append(["TORN holder", i, x["holder"], x["last"]])
                if len(x["log"]) != len(set(x["log"])): p.append(["TWICE", i, [z for z, w in collections.Counter(x["log"]).items() if w > 1]])
            if k.startswith("Tag"):
                if "label" in x and (x["label"], x.get("handle")) != ("L#" + x["name"], "H#" + x["name"]): p.append(["TEMPLATE", i, x["name"], x["label"], x.get("handle")])
                if "label" in x and [u.id for u in await repo.query(F("label").eq(x["label"]), index="by_label").all()] != [i]: p.append(["INDEX", i])
            if int(x["n"]) != len(x.get("ops") or ()): p.append(["COUNT", i, int(x["n"]), len(x.get("ops") or ())])
        o = {"p": p, "ops": {i: sorted(x.get("ops") or ()) for i, x in its.items()}, "lack": sorted(i for i, x in its.items() if "label" not in x), "nover": sum("version" not in x for x in its.values())}
        if k.startswith("Tag"): u = await repo.verify_unique(); o["verify"] = [sorted(str(q.key) for q in u.missing), len(u.orphaned), len(u.duplicates)]
        o["read"] = {x.id: [x.n, x.last, sorted(x.ops), getattr(x, "number", x.__dict__.get("name")), getattr(x, "version", None)] async for x in repo.scan(consistent=True)}; out[k] = o
    return out
async def rewrite(c, a):
    M = models(True); hooked(c, M); out = {}
    for k in M:
        failed = []; r = await c.model(M[k]).rewrite(lambda x: x, on_error=lambda e, x: failed.append(str(e)[:200])); again = await c.model(M[k]).rewrite(lambda x: x, on_error=lambda e, x: failed.append(str(e)[:200])); out[k] = [r.written, again.written, failed]
    return out
async def store(c, a):
    M = models(False); hooked(c, M)
    for k, m in M.items():
        if k.startswith("Tag"): await c.create_tables(models(True)[k])   # the index was added before
        else: await c.create_tables(m)
        for i in range(N):
            v = {"number": "1234", "holder": "Ann"} if k.startswith("Card") else {"name": f"first{i}"}
            await c.model(m).create(m(id=f"k{i}", **v))
    return {}
async def child(cmd, port, prefix, a):
    async with client(port, prefix) as c: print(json.dumps(await globals()[cmd](c, a), default=str))
if len(sys.argv) > 4: asyncio.run(child(sys.argv[2], sys.argv[1], sys.argv[3], json.loads(sys.argv[4]))); sys.exit()
port = sys.argv[1]; seed = int(sys.argv[2]) if len(sys.argv) > 2 else 1; secs = float(sys.argv[3]) if len(sys.argv) > 3 else 12
prefix = f"y{uuid.uuid4().hex[:6]}-"; bad = []; J = {}; lossy = str(4900 + int(port) % 50)
px = subprocess.Popen(["/tmp/up/old/bin/python", "/tmp/up/h/proxy.py", lossy, port, "0.06"])
def start(v, cmd, *a, p=port): return subprocess.Popen([f"/tmp/up/{v}/bin/python", __file__, p, cmd, prefix, json.dumps(a)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
def end(p):
    o, e = p.communicate(timeout=240)
    if p.returncode: print(e[-3000:]); px.kill(); raise SystemExit("child failed: BAD")
    o = json.loads(o); J.update(o.get("J", {})); [bad.append(b) for b in o.get("bad", [])]; return o
def run(v, cmd, *a): return end(start(v, cmd, *a))
def judge(what, lack_ok=False):
    s, t = run("new", "look"), run("old", "look"); n = len(bad)
    for k in s:
        if s[k]["read"] != t[k]["read"]: bad.append([what, k, "OLD and NEW read otherwise", [(a, t[k]["read"].get(i)) for i, a in s[k]["read"].items() if t[k]["read"].get(i) != a][:2]])
        for b in s[k]["p"]: bad.append([what, k, *b, *([J.get(z) for z in b[2]] if b[0] == "TWICE" else [])])
        if not lack_ok and k.startswith("Tag") and (s[k]["lack"] or any(map(len, s[k]["verify"][:1])) or any(s[k]["verify"][1:])): bad.append([what, k, "lacks", s[k]["lack"], s[k]["verify"]])
    for i, (k, key, how, end_, *_) in J.items():
        if how == "patch0": continue
        there = i in s[k]["ops"].get(key, ())
        if end_ == "ack" and not there: bad.append([what, "LOST", i, k, key, how])
        if end_ == "fail" and there: bad.append([what, "FAILED BUT APPLIED", i, k, key, how])
    c = collections.Counter((i[:3], e[3]) for i, e in J.items()); print(("ok  " if len(bad) == n else "BAD ") + what, dict(sorted((f"{a} {b}", n) for (a, b), n in c.items())), {k: v["nover"] for k, v in s.items() if v["nover"] and k in ("Late", "TagV")}, {k: len(v["lack"]) for k, v in s.items() if k.startswith("Tag")}, [v["verify"] for v in s.values() if "verify" in v] if not lack_ok else "")
try:
    run("old", "store"); judge("as OLD stored them", True)
    if N < 20:
        for p in [start("new", "work", seed * 10, 2, False)]: end(p)
        judge("NEW alone, a moment", True)
    for p in [start(v, "work", seed * 10 + n + 1, secs, False, p=q) for n, (v, q) in enumerate((("old", port), ("new", lossy), ("old", lossy), ("new", port)))]: end(p)
    judge("both at once", True)
    print("rewrite by NEW, twice:", run("new", "rewrite")); judge("after rewrite()")
    for p in [start(v, "work", seed * 10 + n + 5, secs / 2, False, p=lossy) for n, v in enumerate(("old", "new", "old"))]: end(p)
    judge("both again")
    for p in [start("old", "work", seed * 10 + n + 8, secs / 2, False) for n in range(2)]: end(p)
    judge("after a rollback to OLD"); print("rewrite by OLD, twice:", run("old", "rewrite")); judge("after OLD's rewrite()")
finally: px.kill()
print("BAD", len(bad)); [print("   ", str(b)[:400]) for b in bad[:12]]; print("kinds:", dict(collections.Counter(str(b[1:3])[:60] if len(b) > 3 else str(b)[-160:] for b in bad)))
