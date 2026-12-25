"""run.py FILE.py [--stage2 ids-from-jsonl] : forks a child per mutant; results in /tmp/mut/res/FILE.jsonl"""
import ast, json, os, sys, time, signal, resource, sqlite3, collections, random, importlib.abc, importlib.util, traceback
ROOT = "/tmp/mut/repo3"; OUT = "/tmp/mut/res"
os.chdir(ROOT); sys.path[:0] = [ROOT, ROOT + "/python", "/tmp/mut"]
import gen, pytest, _pytest, pytest_asyncio, pytest_timeout, hypothesis, hypothesis.stateful, pydantic, uvloop, opentelemetry.sdk.trace, opentelemetry.sdk.metrics, asyncio, concurrent.futures, unittest.mock, decimal, boto3  # noqa
from hypothesis import settings, Phase, HealthCheck
settings.register_profile("mut", derandomize=True, phases=(Phase.explicit, Phase.generate), database=None, max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
import argparse
p = argparse.ArgumentParser(); p.add_argument("files", nargs="+"); p.add_argument("--budget", type=float, default=8); p.add_argument("--survivors", action="store_true")
p.add_argument("--jobs", type=int, default=4); p.add_argument("--seconds", type=float, default=3000); p.add_argument("--sample", type=int); p.add_argument("--emulator", action="store_true"); p.add_argument("--ids")
a = p.parse_args()
os.makedirs(OUT, exist_ok=True)
olddur = json.load(open("/tmp/mut/dur.json")); dur = json.load(open("/tmp/mut/dur3.json"))
FRESH = lambda t: t not in olddur
db = sqlite3.connect(ROOT + "/.coverage")
ctx = {}
for i, c in db.execute("select id, context from context"): ctx[i] = c.rsplit("|", 1)[0] if c else ""
def linemap(fname):
    fid = [i for i, q in db.execute("select id, path from file") if q.endswith("/dynamoxy/" + fname)]
    m = collections.defaultdict(set)
    for f in fid:
        for cid, x, y in db.execute("select context_id, fromno, tono from arc where file_id=?", (f,)):
            for l in (x, y):
                if l > 0 and ctx[cid]: m[l].add(ctx[cid])
    return m
class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(s, mod, path, code): s.mod, s.path, s.code = mod, path, code
    def find_spec(s, name, path, target=None):
        if name == s.mod: return importlib.util.spec_from_file_location(name, s.path, loader=s)
    def create_module(s, spec): return None
    def exec_module(s, m): exec(s.code, m.__dict__)
class Plugin:
    def __init__(s, ids): s.ids = ids; s.failed = None; s.ran = 0
    def pytest_collection_modifyitems(s, session, config, items):
        by = {i.nodeid: i for i in items}
        if a.emulator: items[:] = [by[n.replace("[memory", "[emulator")] for n in s.ids if n.replace("[memory", "[emulator") in by and "[memory" in n]
        else: items[:] = [by[n] for n in s.ids if n in by]
    def pytest_runtest_logreport(s, report):
        if report.when == "call": s.ran += 1
        if report.failed and s.failed is None: s.failed = report.nodeid
    def pytest_collectreport(s, report):
        if report.failed and s.failed is None: s.failed = "collect " + report.nodeid
def child(w, mod, path, code, ids, limit):
    os.setpgid(0, 0)
    null = os.open("/dev/null", os.O_RDWR); [os.dup2(null, i) for i in (0, 1, 2)]
    resource.setrlimit(resource.RLIMIT_DATA, (2_000_000_000,) * 2)
    os.environ["HYPOTHESIS_PROFILE"] = "mut"
    pl = Plugin(ids)
    try:
        sys.meta_path.insert(0, Finder(mod, path, code))
        files = list(dict.fromkeys(i.split("::")[0] for i in ids))
        rc = pytest.main([*files, "-x", "-q", "-p", "no:cacheprovider", "-p", "no:xdist", "-p", "no:cov", "--timeout=30", "-W", "ignore::pytest.PytestAssertRewriteWarning"], plugins=[pl])
        r = {"rc": int(rc), "failed": pl.failed, "ran": pl.ran, "own": sys.modules["dynamoxy"].__file__ if "dynamoxy" in sys.modules else None}
    except BaseException as e:
        r = {"rc": 99, "failed": "crash " + repr(e)[:200], "ran": pl.ran}
    os.write(w, json.dumps(r).encode()); os._exit(0)
t00 = time.time()
BROKEN = {l.split("FAILED ", 1)[1].split(" - ")[0].strip() for l in open("/tmp/mut/cov3.log") if l.startswith("FAILED ")}
E2E = lambda t: "[emulator" in t or "/e2e/" in t or "real_sockets" in t or "hostile_network" in t or "doc_examples" in t or "test_examples" in t
def order(tests, r):
    tests = [t for t in tests if t not in BROKEN]
    plain = [t for t in tests if not E2E(t)]
    tests = plain or [t for t in tests if "hostile_network" not in t]
    new = sorted((t for t in tests if t not in olddur), key=lambda t: dur.get(t, 1))
    old = sorted((t for t in tests if t in olddur), key=lambda t: olddur.get(t, 1))
    if r.get("full"): old = []
    return new + old[max(0, r.get("sel", 0) - 3):] if r else new + old
jobs = []
for fname in a.files:
    path = f"{ROOT}/python/dynamoxy/{fname}"; src = open(path).read(); tree = ast.parse(src); ss = gen.sites(tree); lm = linemap(fname)
    mod = "dynamoxy." + fname[:-3]; rf = f"{OUT}/{fname}{'.emu' if a.emulator else ''}.jsonl"
    done = {}
    if os.path.exists(rf):
        for l in open(rf): r = json.loads(l); done[r["i"]] = r
    if a.emulator:
        base = {}
        for l in open(f"{OUT}/{fname}.jsonl"): r = json.loads(l); base[r["i"]] = r
        done = {i: r for i, r in base.items() if r["st"] != "survived"} | done
    alltests = set().union(*lm.values()) if lm else set()
    idx = list(range(-1, len(ss)))
    if a.sample: random.Random(1).shuffle(idx); idx = idx[:a.sample]
    for i in idx:
        if a.ids:
            if str(i) not in a.ids.split(","): continue
        elif i in done and not (a.survivors and done[i]["st"] in ("survived", "uncovered") and not done[i].get("stage2")): continue
        if i == -1: jobs.append((fname, i, None, tree, mod, path, order(alltests, {}), rf)); continue
        s = ss[i]; tests = set().union(*(lm.get(l, set()) for l in range(s[3][0], s[3][1] + 1)))
        if not tests:
            if a.ids:
                best = {}
                for t in sorted(dur, key=dur.get): best.setdefault(t.split("::")[0], t)
                tests = set(best.values())
            elif s[4]: tests = set()          # never executed by a memory test
            else: tests = alltests          # module level
        jobs.append((fname, i, s, tree, mod, path, order(tests, done.get(i, {})), rf))
print(len(jobs), "jobs", flush=True)
running = {}; n = 0; stats = collections.Counter()
def write(job, r):
    fname, i, s, *_ , rf = job
    if s: r |= {"i": i, "line": s[2], "kind": s[1], "func": s[4], "desc": s[5]}
    else: r |= {"i": -1, "line": 0, "kind": "UNMUTATED", "func": "", "desc": ""}
    open(rf, "a").write(json.dumps(r) + "\n"); stats[r["st"]] += 1
    if i == -1: print(fname, "unmutated:", r, flush=True)
jobs.reverse()
while jobs or running:
    while jobs and len(running) < a.jobs and time.time() - t00 < a.seconds:
        job = jobs.pop(); fname, i, s, tree, mod, path, tests, rf = job
        if not tests: write(job, {"st": "uncovered", "stage2": True}); continue
        ids, tot = [], 0
        for t in tests:
            d = dur.get(t, 1)
            if tot + d > a.budget and ids: break
            ids.append(t); tot += d
        full = len(ids) == len(tests)
        undo = s[0]() if s else None
        try: code = compile(ast.fix_missing_locations(tree), path, "exec")
        except (SyntaxError, ValueError): code = None
        if undo: undo()
        if code is None: write(job, {"st": "invalid"}); continue
        limit = 14 + 2.5 * tot
        rd, wr = os.pipe(); pid = os.fork()
        if pid == 0: os.close(rd); child(wr, mod, path, code, ids, limit)
        os.close(wr); running[pid] = (job, rd, time.time(), limit, full, len(ids), len(tests))
    if not running: break
    time.sleep(0.01)
    for pid in list(running):
        job, rd, t0, limit, full, nid, nall = running[pid]
        got, _ = os.waitpid(pid, os.WNOHANG)
        if not got:
            if time.time() - t0 > limit:
                os.killpg(pid, signal.SIGKILL); os.waitpid(pid, 0); os.close(rd); del running[pid]; write(job, {"st": "timeout", "t": limit})
            continue
        data = os.read(rd, 65536); os.close(rd); del running[pid]
        try: os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError: pass
        r = json.loads(data) if data else {"rc": -1, "failed": "died"}
        r["st"] = "survived" if r["rc"] == 0 else ("noticed" if r["rc"] != 5 else "norun")
        r |= {"stage2": True, "full": full, "sel": nid, "cov": nall, "t": round(time.time() - t0, 2)}; r.pop("own", None) if (r.get("own") or "").startswith(ROOT) else None
        write(job, r); n += 1
        if n % 200 == 0: print(n, "done", len(jobs), "left", dict(stats), round(time.time() - t00), "s", flush=True)
print("end", dict(stats), round(time.time() - t00), "s", len(jobs), "left")
