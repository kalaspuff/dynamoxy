"""Every order: two or three tasks share one instance, and each request is applied, answered or cut in every possible order.

orders.py PART PARTS [--cuts N] [--three] [--only A,B[,C]] [--trace CHOICES] [--limit N]
Random soaks meet an order of a few steps once in 100,000 rounds. This walks through all orders of short scripts instead.
Each request stops twice: before it reaches the table, and before its answer reaches the call. What happens next is a
choice, and a depth-first walk takes them all. Then one more save() has to be answered with everything in the table.
"""
import argparse, asyncio, collections, itertools, os, sys, time
sys.path[:0] = [os.path.join(os.path.dirname(os.path.abspath(__file__)), "findings")]
import dynamoxy
from dynamoxy import Attr, field, partition_key, testing, version

ap = argparse.ArgumentParser()
ap.add_argument("part", type=int); ap.add_argument("parts", type=int); ap.add_argument("--cuts", type=int, default=1)
ap.add_argument("--three", action="store_true"); ap.add_argument("--only"); ap.add_argument("--trace"); ap.add_argument("--limit", type=int, default=4000)
ap.add_argument("--model", default="both"); ap.add_argument("--seconds", type=float, default=100); ap.add_argument("--shuffle", type=int); ap.add_argument("--refusals", action="store_true", help="show the shortest order of each set after which the last save() is refused"); ap.add_argument("--random", type=int, help="orders drawn at random for each set, from this seed on, once --limit is met")
A = ap.parse_args()


def make(versioned):
    class S(dynamoxy.Model, table=f"shared{versioned:d}"):
        id: Attr[str] = partition_key()
        n: Attr[int] = field(default=0)
        a: Attr[int] = field(default=0)
        b: Attr[int] = field(default=0)
        c: Attr[int] = field(default=0)
        end: Attr[int] = field(default=0)
        if versioned:
            v: Attr[str] = version()
    return S


MODELS = {"plain": make(False), "versioned": make(True)}
WRITES = {"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"}


class Run:
    def __init__(self, M, scripts, choices):
        self.M, self.scripts, self.choices, self.widths, self.labels = M, scripts, choices, [], []
        self.client = testing.memory_client(tables=(M,), retry=dynamoxy.RetryPolicy.none(), logging=dynamoxy.LoggingConfig(enabled=False))
        self.repo = self.client.model(M); self.gated = False
        self.stops = {}; self.call_of = {}; self.calls = []; self.applied = []; self.items = {}; self.clock = 0
        self.cuts = A.cuts; self.problems = []; self.busy = 0; self.assigned = []
        self.client.use(self.watch)

    def tick(self): self.clock += 1; return self.clock
    def item(self): return next((dict(i) for i in testing.items(self.client, self.M) if i["id"] == "u"), None)

    async def stop(self, call, where, options):
        """Waits here until the walk goes on with this one; returns what it chose."""
        future = asyncio.get_running_loop().create_future(); self.busy -= 1
        self.stops[(call["who"], next(self.serial), where)] = (future, options)
        try: return await future
        finally: self.busy += 1

    async def watch(self, request, call_next):
        call = self.call_of.get(asyncio.current_task())
        if not self.gated or call is None: return await self.reach(None, request, call_next)
        write = request.operation in WRITES
        if not write:
            await self.stop(call, "read", ["go"]); response = await call_next(request); await self.stop(call, "read answer", ["go"]); return response
        first = await self.stop(call, "send", ["go"] + (["unsent", "late"] if self.cuts > 0 else []))
        if first != "go":
            self.cuts -= 1; call["cut"] = True
            if first == "late":
                task = asyncio.ensure_future(self.late(call, request, call_next)); self.lates.append(task); self.busy += 1
            raise asyncio.CancelledError
        error = response = None
        try: response = await self.reach(call, request, call_next)
        except dynamoxy.DynamoxyError as e: error = e
        second = await self.stop(call, "answer", ["go"] + (["cut"] if self.cuts > 0 else []))
        if second == "cut": self.cuts -= 1; call["cut"] = True; raise asyncio.CancelledError
        if error: raise error
        return response

    async def late(self, call, request, call_next):
        try:
            await self.stop(call, "late", ["go"])
            await self.reach(call, request, call_next)
        except dynamoxy.DynamoxyError: pass
        finally: self.busy -= 1

    async def reach(self, call, request, call_next):
        before = self.item()
        try: response = await call_next(request)
        finally:
            after = self.item()
            if request.operation in WRITES and after != before:
                self.applied.append((self.tick(), call, before, after)); self.log(f"  applied {call and call['name']}: {self.short(after)}")
                if after and "v" in after: self.items[after["v"]] = after
        return response

    def short(self, item): return None if item is None else {k: item.get(k) for k in ("n", "a", "b", "c", "end")}
    def log(self, text):
        if A.trace is not None: print("   ", text)

    async def call(self, who, name, kind, coroutine, digit=None, field_=None, token=False):
        call = {"who": who, "name": f"{who}:{name}", "kind": kind, "began": self.tick(), "ended": None, "how": "open", "cut": False, "digit": digit, "field": field_, "token": token}
        self.calls.append(call); self.call_of[asyncio.current_task()] = call
        self.log(f"{call['name']} called")
        try: await coroutine; call["how"] = "ok"
        except asyncio.CancelledError: call["how"] = "cut"
        except dynamoxy.DynamoxyError as e: call["how"] = type(e).__name__; call["why"] = str(e)
        call["ended"] = self.tick(); i = self.inst
        self.log(f"{call['name']} -> {call['how']} {call.get('why', '')[:150]} | holds {dict(n=i.n, a=i.a, b=i.b, c=i.c)}")
        return call["how"]

    async def script(self, who, name):
        try:
            u, repo, M = self.inst, self.repo, self.M; f = "abc"[who]; k = 10 ** who; path = getattr(M, f)
            async def tx(add, **kw):
                async with self.client.transaction(**kw) as t: add(t)
            again = lambda how: how not in ("ok",)
            for step in name.split("+"):
                await self.stop({"who": who}, "start", ["go"])
                if step == "add": await self.call(who, step, "update", repo.update(u, M.n.add(k)), digit=who)
                elif step == "token":
                    for _ in range(3):
                        if not again(await self.call(who, step, "update", repo.update(u, M.n.add(k), token=f"t{who}"), digit=who, token=True)): break
                elif step == "txtoken":
                    for _ in range(3):
                        if not again(await self.call(who, step, "update", tx(lambda t: t.update(u, M.n.add(k)), token=f"x{who}"), digit=who, token=True)): break
                elif step == "tx": await self.call(who, step, "update", tx(lambda t: t.update(u, M.n.add(k))), digit=who)
                elif step in ("save", "put", "txsave", "back"):
                    value = 0 if step == "back" else getattr(u, f) + 1 + who * 10; setattr(u, f, value); self.assigned.append((who, self.tick()))
                    make = {"put": lambda: repo.put(u), "txsave": lambda: tx(lambda t: t.save(u))}.get(step, lambda: repo.save(u))
                    how = await self.call(who, step, "put" if step == "put" else "save", make(), field_=(f, value))
                    if how == "cut": await self.call(who, step, "put" if step == "put" else "save", make(), field_=(f, getattr(u, f)))
                elif step == "set": await self.call(who, step, "update", repo.update(u, path.set(5 + who)), field_=(f, 5 + who))
                elif step == "assign": setattr(u, f, 7 + who); self.assigned.append((who, self.tick())); self.log(f"{who} assigns {f}={7 + who}")
                elif step == "patch": await self.call(who, step, "update", repo.patch(u, {f: 6 + who}, fields=[path]), field_=(f, 6 + who))
                elif step == "refresh": await self.call(who, step, "read", repo.refresh(u))
                elif step == "renew":
                    await self.call(who, "delete", "delete", repo.delete({"id": "u"}))
                    await self.call(who, "create", "create", repo.create(M(id="u")))
                elif step == "delete": await self.call(who, "delete", "delete", repo.delete(u))
                elif step == "batch": setattr(u, f, 8 + who); self.assigned.append((who, self.tick())); await self.call(who, step, "put", repo.batch_put([u]), field_=(f, 8 + who))
        finally: self.busy -= 1

    async def idle(self):
        for _ in range(20000):
            if self.busy == 0: return
            await asyncio.sleep(0)
        raise RuntimeError(f"not idle: {self.busy} {list(self.stops)}")

    async def main(self):
        M = self.M; self.serial = itertools.count(); self.lates = []
        await self.repo.create(M(id="u")); self.inst = await self.repo.get_or_raise(M.id.eq("u")); self.gated = True
        self.busy = len(self.scripts); tasks = [asyncio.ensure_future(self.script(i, s)) for i, s in enumerate(self.scripts)]
        depth = 0
        while True:
            await self.idle(); self.check_version()
            if not self.stops: break
            moves = [(key, option) for key in sorted(self.stops) for option in self.stops[key][1]]
            pick = self.choices.randrange(len(moves)) if hasattr(self.choices, "randrange") else self.choices[depth] if depth < len(self.choices) else 0
            self.widths.append(len(moves)); self.labels.append(pick); key, option = moves[pick]; depth += 1
            self.log(f"[{pick}] {key[0]} {key[2]}: {option}")
            self.stops.pop(key)[0].set_result(option)
            for _ in range(3): await asyncio.sleep(0)
        for t in tasks:
            if t.done() and not t.cancelled() and t.exception(): raise t.exception()
        self.gated = False
        u = self.inst; u.end = 1; asyncio.current_task(); held = {f: getattr(u, f) for f in "nabc"}
        how = await self.call(9, "last save", "save", self.repo.save(u)); self.last = how
        if how == "ok":
            now = self.short(self.item())
            if now and any((now[f] or 0) != held[f] for f in "nabc") and not any(c["how"] == "cut" for c in self.calls): self.problems.append(f"last save held {held}, stored {now}")
            if now and any((now[f] or 0) != getattr(u, f) for f in "nabc"): self.problems.append(f"last save stored {now}, instance shows another")
        else:
            gone = self.item() is None
            if not gone:
                await self.repo.refresh(u); u.end = 1
                if await self.call(9, "save after refresh", "save", self.repo.save(u)) != "ok": self.problems.append("a save() after refresh() is refused")
        self.judge(); await self.client.close(); return self.problems

    def check_version(self):
        state = self.repo.schema.state(self.inst)
        if state.stored is not None and "v" in state.stored and self.inst.v == state.stored["v"]:
            known = self.items.get(state.stored["v"])
            if known is not None and known != state.stored: self.problems.append("the instance holds an item that was never stored")

    def judge(self):
        versioned = "v" in self.M.__annotations__ or hasattr(self.M, "v")
        reset = [t for t, c, _, after in self.applied if after is None]
        for who in range(len(self.scripts)):
            mine = [c for c in self.calls if c["digit"] == who]
            if not mine: continue
            answered = [c for c in mine if c["how"] == "ok"]; has = lambda i: ((i or {}).get("n", 0) // 10 ** who) % 10
            jumps = [(t, c, has(b), has(a)) for t, c, b, a in self.applied if has(b) != has(a)]
            if answered and not any(y > x for _, _, x, y in jumps): self.problems.append(f"{answered[0]['name']} answered and never applied")
            if any(y > 1 for *_, y in jumps) and all(c["token"] for c in mine): self.problems.append(f"{mine[0]['name']} with a token counted twice")
            for t, c, x, y in jumps:
                if y < x and answered and c is not None and c["kind"] not in ("delete", "create"):
                    self.lost(c, answered[0], t, versioned, reset)
                if y < x and answered and c is None: pass
            final = has(self.item())
            if answered and final == 0 and not reset and jumps and jumps[-1][1] is self.calls[-1]: pass
        for t, c, before, after in self.applied:
            if after is None or before is None or c is None: continue
            for x in self.calls:
                if x["how"] == "ok" and x["field"] and x["who"] != c["who"]:
                    f, value = x["field"]
                    if before.get(f, 0) == value and after.get(f, 0) != value and value != 0: self.lost(c, x, t, versioned, reset)

    def lost(self, by, x, t, versioned, reset):
        if x["field"] and any(who == x["who"] and x["began"] < at < t for who, at in self.assigned): return  # its own task assigned another value
        if by["kind"] == "read": return
        after_answer = x["ended"] < by["began"]
        if after_answer and by["ended"] is not None and by["ended"] < t: return  # a cut request that arrived late
        if after_answer or (versioned and by["kind"] != "put"):
            self.problems.append(f"{x['name']} ({x['how']}) undone by {by['name']} ({by['how']})")


SCRIPTS = ["add", "token", "txtoken", "tx", "save", "put", "txsave", "back", "set", "patch", "refresh", "renew", "delete", "batch", "assign+add", "add+save", "token+put", "put+back", "set+refresh", "assign+token+save", "save+save"]
THIRD = ["add", "refresh", "token", "save", "put", "renew"]


def walk(loop, M, scripts):
    """All orders, depth first: the choices of the last run tell the next one."""
    choices, runs = [], 0
    while True:
        run = Run(M, scripts, choices)
        run.last = "?"
        try: problems = loop.run_until_complete(run.main())
        except Exception as e: problems = [f"crash {type(e).__name__}: {str(e)[:150]}"]
        runs += 1; yield run, problems
        widths, picks = run.widths, run.labels
        while picks and picks[-1] + 1 >= widths[len(picks) - 1]: picks.pop()
        if not picks: return
        choices = [*picks[:-1], picks[-1] + 1]
        if runs >= A.limit and A.random is None: yield None, None; return
        if runs >= A.limit:
            draw = __import__("random").Random(f"{A.random} {M.__name__} {scripts}")
            for _ in range(A.limit):
                run = Run(M, scripts, draw); run.last = "?"
                try: problems = loop.run_until_complete(run.main())
                except Exception as e: problems = [f"crash {type(e).__name__}: {str(e)[:150]}"]
                yield run, problems
            return


def main():
    print(os.path.dirname(dynamoxy.__file__)); loop = asyncio.new_event_loop()
    if A.trace is not None:
        run = Run(MODELS[A.model], A.only.split(","), [int(x) for x in A.trace.split(".") if x]); print(loop.run_until_complete(run.main())); return
    sets = [A.only.split(",")] if A.only else [list(x) for x in (itertools.product(SCRIPTS, SCRIPTS, THIRD) if A.three else itertools.combinations_with_replacement(SCRIPTS, 2))]
    work = [(m, s) for s in sets for m in MODELS if A.model in ("both", m)]
    if A.shuffle is not None: __import__("random").Random(A.shuffle).shuffle(work)
    work = work[A.part::A.parts]
    total, ends, found, cut, first, done = 0, collections.Counter(), collections.Counter(), 0, {}, 0; refused, short = collections.Counter(), {}; stop = time.monotonic() + A.seconds
    for m, s in work:
        if time.monotonic() > stop: break
        done += 1
        for run, problems in walk(loop, MODELS[m], s):
            if run is None: cut += 1; break
            total += 1; ends[run.last] += 1
            if A.refusals and run.last != "ok":
                key = f"{m} {','.join(s)}"; refused[key] += 1
                if key not in short or len(run.labels) < len(short[key]): short[key] = list(run.labels)
            for p in set(problems):
                key = f"{m} {p.split(' (')[0][:90]}"; found[key] += 1
                if key in first and len(first[key][0]) <= len(run.labels): continue
                first[key] = (list(run.labels), f"--model {m} --only {','.join(s)} --cuts {A.cuts} --trace {'.'.join(map(str, run.labels)) or '0'}   {p}")
    print("orders", total, "sets", done, "of", len(work), "not finished", cut, "last save", dict(ends), "findings", sum(found.values()))
    for key, count in sorted(refused.items()): print(f"R {key} {count} {'.'.join(map(str, short[key]))}")
    for key, count in found.most_common(40): print(f"{count:6} {key}\n         {first[key][1]}")


main()
