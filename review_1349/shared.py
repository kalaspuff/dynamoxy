"""Several tasks that share one instance, with cancelled, late and unknown calls, judged by a journal of what was answered.

Usage: shared.py FIRST_SEED SEEDS [--versioned yes|no] [--tasks N] [--steps N]
Each task owns a field that only it assigns, and adds markers of its own to a list and a set. The journal says when a
call began and ended and how. The judge knows from the network which requests were applied, and in which order.
"""

import argparse
import asyncio
import collections
import copy
import random
from typing import Any

import dynamoxy
from dynamoxy import testing
from models import KINDS

ap = argparse.ArgumentParser()
ap.add_argument("first", type=int)
ap.add_argument("seeds", type=int)
ap.add_argument("--versioned", default="")
ap.add_argument("--tasks", type=int, default=3)
ap.add_argument("--steps", type=int, default=5)
ap.add_argument("--rate", type=float, default=0.25)
ap.add_argument("--calm", action="store_true", help="no refresh() and no delete()")
ap.add_argument("--short", action="store_true")
ap.add_argument("--updates", action="store_true", help="judge the updates only: main loses so many saves that they hide the rest")
ap.add_argument("--trace", action="store_true")
A = ap.parse_args()
OWN = ("name", "note", "m", "n")


class Shared:
    def __init__(self, seed: int) -> None:
        self.r = random.Random(seed)
        versioned = A.versioned == "yes" or (A.versioned == "" and self.r.random() < 0.5)
        self.tag = ("P" if self.r.random() < 0.3 else "-") + ("V" if versioned else "-") + (
            "U" if self.r.random() < 0.2 else "-") + "-" + ("T" if self.r.random() < 0.3 else "-")
        self.versioned = versioned
        self.cls = KINDS[self.tag]
        self.lock = asyncio.Lock()
        self.client = testing.memory_client(tables=(self.cls,), retry=dynamoxy.RetryPolicy.none(), logging=dynamoxy.LoggingConfig(enabled=False))
        self.client.use(self.watch)
        self.repo = self.client.model(self.cls)
        self.clock = 0
        self.calls: list[dict[str, Any]] = []
        self.applied: list[dict[str, Any]] = []  # every request that changed the item: time, item after
        self.current: dict[asyncio.Task[Any], dict[str, Any]] = {}
        self.uid = 0
        self.lines: list[str] = []
        self.under_way: set[asyncio.Task[Any]] = set()

    def tick(self) -> int:
        self.clock += 1
        return self.clock

    def note(self, text: str) -> None:
        self.lines.append(f"{self.clock:4} {text}")

    def item(self) -> dict[str, Any] | None:
        return next((i for i in testing.items(self.client, self.cls) if i["id"] == "i1"), None)

    async def watch(self, request: Any, call_next: Any) -> Any:
        r = self.r
        call = self.current.get(asyncio.current_task())
        write = request.operation in ("PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem")
        faulty = call is not None
        for _ in range(r.randint(0, 3)):
            await asyncio.sleep(0)
        fate = r.random() if faulty else 1.0

        async def go() -> Any:
            async with self.lock:  # one request at a time, so that the journal knows what each one did
                before = self.item()
                try:
                    response = await call_next(request)
                except dynamoxy.DynamoxyError as error:
                    self.note(f"   {request.operation} of {call['who'] if call else '-'}: {type(error).__name__}")
                    raise
                after = self.item()
            if write and after != before:
                self.applied.append({"at": self.tick(), "call": call, "item": after})
                self.note(f"   {request.operation} of {call['who'] if call else '-'} applied: {self.short(after)}")
            return response

        if write and fate < A.rate:
            how = r.choice(["unsent", "applied", "applied", "later"])
            if how == "applied":
                try:
                    await go()
                except dynamoxy.DynamoxyError:
                    pass
            elif how == "later":
                wait = r.randint(3, 40)

                async def later() -> None:
                    for _ in range(wait):
                        await asyncio.sleep(0)
                    try:
                        await go()
                    except dynamoxy.DynamoxyError:
                        pass

                task = asyncio.create_task(later())
                self.under_way.add(task)
            call["cut"].append(how)
            self.note(f"   cut ({how})")
            if r.random() < 0.6:
                raise asyncio.CancelledError
            raise dynamoxy.WriteOutcomeUnknownError("lost")
        if not write and fate < A.rate * 0.3:
            call["cut"].append("read")
            raise r.choice([asyncio.CancelledError(), dynamoxy.InternalServerError("read failed")])
        response = await go()
        for _ in range(r.randint(0, 4)):
            await asyncio.sleep(0)
        return response

    @staticmethod
    def short(item: Any) -> str:
        return "none" if item is None else str({k: item.get(k) for k in ("name", "note", "n", "m", "hist", "tags")})

    async def call(self, who: int, kind: str, fields: dict[str, Any], markers: list[str], coroutine: Any) -> str:
        if kind in ("save", "put", "tx_save"):  # another task's refresh() may have dropped it before the call
            fields = {f: v for f, v in fields.items() if getattr(self.inst, f) == v}
        entry = {"who": f"{who}.{len(self.calls)}", "task": who, "kind": kind, "fields": fields, "markers": markers,
                 "began": self.tick(), "ended": None, "how": "open", "cut": []}
        self.calls.append(entry)
        task = asyncio.current_task()
        self.current[task] = entry
        self.note(f"{entry['who']} {kind} {fields} {markers}")
        try:
            await coroutine
            entry["how"] = "answered"
        except (asyncio.CancelledError, dynamoxy.DynamoxyError) as error:
            entry["how"] = type(error).__name__
        finally:
            self.current.pop(task, None)
        entry["ended"] = self.tick()
        self.note(f"{entry['who']} {kind} -> {entry['how']}   holds {self.held()}")
        return entry["how"]

    def held(self) -> str:
        i = self.inst
        return str({k: getattr(i, k) for k in ("name", "note", "n", "m", "hist", "tags")})

    async def work(self, who: int) -> None:
        r, repo, cls = self.r, self.repo, self.cls
        own = OWN[who]
        for _ in range(A.steps):
            for _ in range(r.randint(0, 5)):
                await asyncio.sleep(0)
            self.uid += 1
            u = self.uid
            value: Any = u * 100 if own in ("n", "m") else f"{own}{u}"
            kind = r.choice(["save", "save", "put", "append", "append", "append", "tag", "set", "tx_save", "tx_append",
                             "token", "patch", *([] if A.calm else ["refresh"])])
            p = dynamoxy.attr(getattr(cls, own))
            hist, tags = dynamoxy.attr(cls.hist), dynamoxy.attr(cls.tags)
            mark = f"h{u}"
            if kind in ("save", "put", "tx_save"):
                setattr(self.inst, own, value)
                self.note(f"{who} assigns {own}={value}")
                if r.random() < 0.3:
                    await asyncio.sleep(0)

            async def tx(add: Any) -> None:
                async with self.client.transaction() as t:
                    add(t)

            def make() -> Any:
                match kind:
                    case "save":
                        return repo.save(self.inst)
                    case "put":
                        return repo.put(self.inst)
                    case "tx_save":
                        return tx(lambda t: t.save(self.inst))
                    case "append":
                        return repo.update(self.inst, hist.append_or_create([mark]))
                    case "tx_append":
                        return tx(lambda t: t.update(self.inst, hist.append_or_create([mark])))
                    case "token":
                        return repo.update(self.inst, hist.append_or_create([mark]), token=f"token-{u}")
                    case "tag":
                        return repo.update(self.inst, tags.add({mark}))
                    case "set":
                        return repo.update(self.inst, p.set(value))
                    case "patch":
                        return repo.patch(self.inst, {own: value}, fields=dynamoxy.ALL_FIELDS)
                    case "refresh":
                        return repo.refresh(self.inst)
                raise AssertionError(kind)

            fields = {own: value} if kind in ("save", "put", "tx_save", "set", "patch") else {}
            markers = [mark] if kind in ("append", "tx_append", "token", "tag") else []
            for attempt in range(3):
                how = await self.call(who, kind, fields, markers, make())
                if how == "answered" or kind == "refresh":
                    break
                if kind == "tx_append" or (kind in ("append",) and not self.versioned):
                    break  # made again it may count twice, as documented
                if how in ("ConditionalCheckFailedError", "VersionConflictError", "TransactionCanceledError") and kind in ("save", "put", "tx_save"):
                    if A.calm:
                        break
                    await self.call(who, "refresh", {}, [], repo.refresh(self.inst))
                    break
                if kind in ("save", "put", "tx_save") and getattr(self.inst, own) != value:
                    break  # another task's refresh() dropped it

    async def main(self) -> str:
        seedling = self.cls(id="i1", name="n0", note="none", n=1, m=1, tags={"a"}, hist=["h0"])
        await self.repo.put(seedling)
        self.inst = await self.repo.get(dynamoxy.attr(self.cls.id).eq("i1"))
        await asyncio.gather(*(self.work(who) for who in range(A.tasks)))
        while self.under_way:
            done = set(self.under_way)
            await asyncio.gather(*done)
            self.under_way -= done
        return self.judge()

    def judge(self) -> str:
        final = self.item()
        assert final is not None
        calls = self.calls

        def effect(entry: dict[str, Any]) -> list[dict[str, Any]]:
            return [a for a in self.applied if a["call"] is entry]

        for entry in calls:
            if entry["how"] != "answered" or (A.updates and entry["kind"] in ("save", "put", "tx_save")):
                continue
            same = [c for c in calls if c["markers"] == entry["markers"] and c["fields"] == entry["fields"] and c["kind"] == entry["kind"]]
            for mark in entry["markers"]:
                attribute = "tags" if entry["kind"] == "tag" else "hist"
                times = [a for a in self.applied if mark in (a["item"].get(attribute) or ())]
                if not times:
                    return f"{entry['kind']}: answered, and its marker was never stored"
                count = list(final.get(attribute) or ()).count(mark)
                if count > 1:
                    return f"{entry['kind']}: applied {'twice' if count == 2 else 'more than twice'}"
                if count == 0:
                    gone = next(a for a in self.applied if a["at"] > times[0]["at"] and mark not in (a["item"].get(attribute) or ()))
                    by = gone["call"]
                    late = by["ended"] is not None and by["ended"] < gone["at"]
                    if self.versioned and by["kind"] not in ("put",):
                        return f"{entry['kind']}: answered, and undone by {by['kind']} (version)"
                    if not late and by["began"] > entry["ended"]:
                        return f"{entry['kind']}: answered, and undone by a later {by['kind']}{'' if self.versioned else ' (no version)'}"
            for name, value in entry["fields"].items():
                stored = [a for a in self.applied if a["item"].get(name) == value]
                if not stored:
                    return f"{entry['kind']}: answered, and its value was never stored"
                later = [c for c in calls if c["task"] == entry["task"] and c["fields"] and c["began"] > entry["began"] and c not in same]
                if later or final.get(name) == value:
                    continue
                gone = next(a for a in self.applied if a["at"] > stored[0]["at"] and a["item"].get(name) != value)
                by = gone["call"]
                late = by["ended"] is not None and by["ended"] < gone["at"]
                if self.versioned and by["kind"] != "put":
                    return f"{entry['kind']}: its value was answered, and undone by {by['kind']} (version)"
                if not late and by["began"] > entry["ended"]:
                    return f"{entry['kind']}: its value was answered, and undone by a later {by['kind']}{'' if self.versioned else ' (no version)'}"
        return ""


async def main() -> None:
    print(dynamoxy.__file__)
    seen: collections.Counter[str] = collections.Counter()
    kinds: collections.Counter[str] = collections.Counter()
    for seed in range(A.first, A.first + A.seeds):
        run = Shared(seed)
        what = await run.main()
        kinds.update(f"{c['how']}" for c in run.calls)
        await run.client.close()
        if what:
            seen[what] += 1
            if A.short and True:
                print(f"{len(run.lines):4} lines  seed {seed} {run.tag}: {what}")
            elif seen[what] == 1:
                print(f"\nseed {seed} {run.tag}: {what}\n  " + "\n  ".join(run.lines))
        elif A.trace:
            print("\n".join(run.lines))
    print("\nrounds", A.seeds, "findings", sum(seen.values()), dict(kinds))
    for what, count in seen.most_common():
        print(f"{count:6} {what}")


asyncio.run(main())
