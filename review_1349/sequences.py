"""One task, one instance: random calls and faults, judged after every step by a small model of what the docs promise.

Usage: seq.py FIRST_SEED SEEDS [--old] [--kind TAG] [--steps N] [--trace] [--late]
The judge holds, for each field, the value of the item that the instance stands on (item), and the value that the
instance would hold there if the application had not changed it (ref): a field is a change when it differs from ref.
"""

import argparse
import asyncio
import collections
import copy
import itertools
import pickle
import random
import sys
import traceback
from datetime import timedelta
from typing import Any

import dynamoxy
from dynamoxy import testing
from models import DATA, KINDS, NOW
from network import Network

ap = argparse.ArgumentParser()
ap.add_argument("first", type=int)
ap.add_argument("seeds", type=int)
ap.add_argument("--old", action="store_true")
ap.add_argument("--kind")
ap.add_argument("--steps", type=int, default=9)
ap.add_argument("--trace", action="store_true")
ap.add_argument("--whole", action="store_true", help="do not shorten what is found")
ap.add_argument("--cuts", type=int, default=99, help="at most so many faults in a round")
ap.add_argument("--late", action="store_true")
ap.add_argument("--aba", action="store_true", help="assign values that a field had before, also after a cut call")
ap.add_argument("--foreign", type=float, default=0.06)
ap.add_argument("--show", type=int, default=2)
A = ap.parse_args()

SKEW = 0
KNOWN: collections.Counter[str] = collections.Counter()


class Finding(Exception):
    def __init__(self, what: str, detail: str = "") -> None:
        super().__init__(what)
        self.what, self.detail = what, detail


REFUSALS = (
    dynamoxy.ConditionalCheckFailedError,
    dynamoxy.TransactionCanceledError,
)


def same(a: Any, b: Any) -> bool:
    return a == b and type(a) is type(b)


class Run:
    def __init__(self, seed: int, tag: str | None = None) -> None:
        self.r = random.Random(seed)
        self.events: list[Any] = []
        self.tag = tag or A.kind or self.r.choice(list(KINDS))
        self.cls = KINDS[self.tag]
        self.versioned, self.unique, self.rules = "V" in self.tag, "U" in self.tag, "R" in self.tag
        self.net = Network()
        self.client = testing.memory_client(tables=(self.cls,), retry=dynamoxy.RetryPolicy.none())
        self.client.use(self.net)
        self.repo = self.client.model(self.cls)
        self.other = testing.memory_client(store=self.client.store).model(self.cls)  # another writer
        self.serial = 0
        self.log: list[str] = []
        self.item: dict[str, Any] | None = None  # what the instance stands on
        self.raw: dict[str, Any] | None = None  # the stored item that is
        self.ref: dict[str, Any] = {}
        self.pend: list[tuple[Any, bool]] = []  # calls cut since the last answer: (call, applied)
        self.last_cut: Any = None
        self.assigned: dict[str, int] = {}
        self.clock = 0
        self.behind = self.late = self.wild = self.vague = False
        self.never_loaded = True
        self.uid = self.cuts = 0
        self.astray_was = False
        self.seen: dict[str, list[Any]] = {}

    # --- the table and the instance as the harness sees them

    def stored_raw(self) -> dict[str, Any] | None:
        for item in testing.items(self.client, self.cls):
            if item["id"] == "i1":
                return item
        return None

    def byf(self, raw: dict[str, Any]) -> dict[str, Any]:
        names = self.repo.schema.attributes if raw else {}
        return {names[a].name if a in names else a: v for a, v in raw.items()}

    def decode(self, raw: dict[str, Any] | None) -> dict[str, Any] | None:
        if raw is None:
            return None
        return self.values(self.repo.from_item(raw))

    @staticmethod
    def values(instance: Any) -> dict[str, Any]:
        return {name: copy.deepcopy(getattr(instance, name)) for name in DATA}

    def view(self) -> dict[str, Any]:
        now = self.values(self.inst)
        if self.item is None or not self.ref:
            return now
        return {f: now[f] if now[f] != self.ref[f] else self.item[f] for f in DATA}

    def changed(self) -> set[str]:
        now = self.values(self.inst)
        return {f for f in DATA if self.item is not None and self.ref and now[f] != self.ref[f]}

    def note(self, text: str) -> None:
        self.log.append(text)
        if A.trace:
            print("   ", text)

    # --- values and actions

    def new(self, f: str) -> Any:
        self.uid += 1
        u = self.uid
        match f:
            case "name":
                return f"name{u}"
            case "note":
                return self.r.choice([None, f"note{u}"])
            case "n" | "m":
                return u * 1000
            case "tags":
                return set(self.r.sample([f"t{u}", "a", "b"], self.r.randint(0, 3)))
            case "hist":
                return [f"h{u}"] * self.r.randint(0, 2)
            case "doc":
                return {f"k{u}": u} if self.r.random() < 0.7 else {}
            case "exp":
                return self.r.choice([None, NOW + timedelta(seconds=u)])
        raise AssertionError(f)

    def actions(self) -> list[tuple[str, str, Any]]:
        fields = self.r.sample(DATA, self.r.choice([1, 1, 1, 2, 3]))
        made = []
        for f in fields:
            self.uid += 1
            u = self.uid
            options = ["set", "set"]
            if f in ("n", "m"):
                options += ["add", "add", "plus", "ifne"]
            if f == "n":
                options += ["other"]
            if f == "tags":
                options += ["add", "add", "del"]
            if f == "hist":
                options += ["append", "append", "prepend"]
            if f == "doc":
                options += ["member", "member"]
            if f in ("note", "exp", "m"):
                options += ["remove"]
            if self.unique and f in ("name", "m"):
                options = ["set"]
            kind = self.r.choice(options)
            value: Any = None
            match kind:
                case "set" | "ifne":
                    value = self.new(f)
                case "add" if f == "tags":
                    value = {f"t{u}"}
                case "add" | "plus":
                    value = u
                case "del":
                    value = {self.r.choice(["a", "b"])}
                case "append" | "prepend":
                    value = [f"h{u}"]
                case "member":
                    value = (self.r.choice(["x", f"k{u}"]), u)
            if self.unique and kind == "other":
                kind, value = "set", self.new(f)
            made.append((f, kind, value))
        if any(k == "other" for _, k, _ in made) and any(f == "m" for f, _, _ in made):
            made = [m for m in made if m[1] != "other"] or [("name", "set", self.new("name"))]
        return made

    def native(self, actions: list[tuple[str, str, Any]]) -> list[Any]:
        out = []
        for f, kind, value in actions:
            p = dynamoxy.attr(getattr(self.cls, f))
            match kind:
                case "set":
                    out.append(p.set(value))
                case "ifne":
                    out.append(p.set_if_not_exists(value))
                case "add":
                    out.append(p.add(value))
                case "plus":
                    out.append(p.set(p + value))
                case "other":
                    out.append(p.set(dynamoxy.attr(self.cls.m) + 1))
                case "del":
                    out.append(p.delete(value))
                case "append":
                    out.append(p.append_or_create(value))
                case "prepend":
                    out.append(p.set(value + ["never"]) if False else p.append_or_create(value))
                case "member":
                    out.append(p[value[0]].set(value[1]))
                case "remove":
                    out.append(p.remove())
        return out

    @staticmethod
    def act(item: dict[str, Any], actions: list[tuple[str, str, Any]]) -> dict[str, Any]:
        out = copy.deepcopy(item)
        for f, kind, value in actions:
            old = item[f]
            match kind:
                case "set":
                    out[f] = copy.deepcopy(value)
                case "ifne":
                    pass  # the model's own writes always store numbers
                case "add" if f == "tags":
                    out[f] = old | value
                case "add" | "plus":
                    out[f] = old + value
                case "other":
                    out[f] = item["m"] + 1
                case "del":
                    out[f] = old - value
                case "append" | "prepend":
                    out[f] = old + value
                case "member":
                    out[f] = old | {value[0]: value[1]}
                case "remove":
                    out[f] = 0 if f == "m" else None
        return out

    DEPENDS = ("add", "plus", "del", "append", "prepend", "member", "ifne")

    # --- calls

    def draw(self) -> tuple[Any, ...]:
        r = self.r
        if self.last_cut is not None and r.random() < 0.35:
            return self.last_cut
        kinds = ["save", "save", "save", "put", "update", "update", "update", "patch", "tx_save", "tx_put", "tx_update",
                 "tx_update", "token", "refresh", "delete", "bput", "writer", "changes", "upsert", "delete_many", "rewrite"]
        kind = r.choice(kinds)
        if kind in ("delete", "delete_many") and r.random() < 0.6:
            kind = "save"
        if kind in ("bput", "writer") and self.unique:
            kind = "save"
        if kind in ("token", "upsert") and self.rules and False:
            kind = "update"
        if kind == "upsert" and self.unique:
            kind = "update"
        match kind:
            case "update" | "tx_update" | "upsert":
                return (kind, self.actions())
            case "token":
                self.uid += 1
                return (kind, self.actions(), f"token-{self.uid}")
            case "patch":
                return (kind, [(f, "set", self.new(f)) for f in r.sample(DATA, r.randint(1, 2))])
            case "writer":
                f = r.choice(DATA) if r.random() < 0.6 else None
                return (kind, f, self.new(f) if f else None)
            case "rewrite":
                f = r.choice(DATA)
                return (kind, [(f, "set", self.new(f))])
        return (kind,)

    async def perform(self, call: tuple[Any, ...]) -> None:
        inst, repo = self.inst, self.repo
        match call:
            case ("create",):
                await repo.create(inst)
            case ("save",):
                await repo.save(inst)
            case ("put",):
                await repo.put(inst)
            case ("delete",):
                await repo.delete(inst)
            case ("delete_many",):
                try:
                    await repo.delete_many([inst])
                except dynamoxy.ItemsNotDeletedError as error:
                    raise (error.error or error.failed[0].error) from None
            case ("refresh",):
                await repo.refresh(inst)
            case ("bput",):
                await repo.batch_put([inst])
            case ("update", actions):
                await repo.update(inst, *self.native(actions))
            case ("upsert", actions):
                await repo.update(inst, *self.native(actions), upsert=True)
            case ("token", actions, token):
                await repo.update(inst, *self.native(actions), token=token)
            case ("changes", *_):
                actions = dynamoxy.changes(inst)
                if actions:
                    await repo.update(inst, *actions)
            case ("patch", actions):
                await repo.patch(inst, {f: v for f, _, v in actions}, fields=dynamoxy.ALL_FIELDS)
            case ("tx_save",) | ("tx_put",) | ("tx_update", _):
                async with self.client.transaction() as tx:
                    if call[0] == "tx_save":
                        tx.save(inst)
                    elif call[0] == "tx_put":
                        tx.put(inst)
                    else:
                        tx.update(inst, *self.native(call[1]))
                    self.serial += 1
                    tx.put(self.cls(id=f"x{self.serial}", name=f"x{self.serial}"))
            case ("writer", f, value):
                async with self.client.batch_writer() as batch:
                    await batch.put(inst)
                    if f is not None:
                        self.assign(f, value)
            case ("rewrite", actions):

                def change(item: Any) -> Any:
                    if item.id != "i1":
                        return None
                    for f, _, v in actions:
                        setattr(item, f, copy.deepcopy(v))
                    return item

                await repo.rewrite(change)
            case _:
                raise AssertionError(call)

    def assign(self, f: str, value: Any) -> None:
        self.clock += 1
        self.assigned[f] = self.clock
        self.seen.setdefault(f, []).append(copy.deepcopy(getattr(self.inst, f)))
        setattr(self.inst, f, copy.deepcopy(value))
        self.note(f"assign {f} = {value!r}")

    def edit(self) -> tuple[Any, ...]:
        r = self.r
        f = r.choice(DATA)
        what = r.random()
        if what < 0.3 and f in ("tags", "hist", "doc"):
            self.uid += 1
            if f == "tags":
                return ("inplace", f, r.choice(["a", f"t{self.uid}"]))
            return ("inplace", f, f"h{self.uid}" if f == "hist" else (r.choice(["x", f"k{self.uid}"]), self.uid))
        if what < 0.38 and self.item is not None and not self.pend:
            return ("assign", f, self.item[f])  # taken back by hand
        if what < 0.6 and A.aba and self.seen.get(f):
            return ("assign", f, r.choice(self.seen[f]))
        return ("assign", f, self.new(f))

    async def play(self, event: tuple[Any, ...]) -> None:
        self.events.append(copy.deepcopy(event))
        match event:
            case ("assign", f, value):
                self.assign(f, value)
            case ("inplace", f, value):
                self.clock += 1
                self.assigned[f] = self.clock
                self.seen.setdefault(f, []).append(copy.deepcopy(getattr(self.inst, f)))
                held = getattr(self.inst, f)
                if f == "tags":
                    held.symmetric_difference_update({value})
                elif f == "hist":
                    held.append(value)
                else:
                    held[value[0]] = value[1]
                self.note(f"in place {f} -> {held!r}")
            case ("foreign", actions):
                if self.stored_raw() is None:
                    return
                await self.other.update(dynamoxy.attr(self.cls.id).eq("i1"), *self.native(actions))
                self.note(f"another writer: {actions}")
            case ("arrive",):
                if self.net.waiting:
                    await self.arrive()
            case ("call", call, plans, reads):
                mark = self.clock
                was = self.last_cut
                await self.step(call, plans, reads)
                if self.last_cut is not None and self.last_cut != was:
                    self.cut_at = mark
            case ("load",):
                await self.other.put(self.seedling())
                self.inst = await self.repo.get(dynamoxy.attr(self.cls.id).eq("i1"))
                raw = self.stored_raw()
                self.reset(self.decode(raw), raw)

    def seedling(self) -> Any:
        return self.cls(id="i1", name="n0", n=1, m=1, tags={"a"}, hist=["h0"], doc={"x": 1})

    # --- the judge

    def fail(self, what: str, detail: str = "") -> None:
        raise Finding(what, detail)

    def faults(self) -> tuple[list[str], list[str]]:
        r = self.r
        if r.random() < 0.45 and self.cuts < A.cuts:
            self.cuts += 1
            plans = ["cancel-applied", "cancel-applied", "cancel-unsent", "lost-applied", "lost-unsent", "throttle", "slow"]
            if A.late and not self.net.waiting:
                plans += ["cancel-later", "cancel-later", "lost-later"]
            writes = [r.choice(["ok", *plans]) for _ in range(2)] if r.random() < 0.3 else [r.choice(plans)]
            if sum("later" in plan for plan in writes) > 1:
                writes = writes[:1]
            return writes, [r.choice(["ok", "fail", "cancel"]) for _ in range(2)] if r.random() < 0.5 else []
        return [], []

    async def step(self, call: tuple[Any, ...], plans: list[str], reads: list[str]) -> None:
        net = self.net
        kind = call[0]
        net.clear()
        net.plans, net.reads = list(plans), list(reads)
        faulty = bool(plans)
        before_raw = self.stored_raw()
        before = self.decode(before_raw)
        self.before_raw = before_raw
        inst_before = self.values(self.inst)
        auto_before = {k: getattr(self.inst, k, None) for k in ("v", "at", "made", "label")}
        view, changed = self.view(), self.changed()
        foreign = before_raw != self.raw
        actions = call[1] if len(call) > 1 and isinstance(call[1], list) else []
        if kind == "changes" and self.pend:  # it makes no request, so it knows nothing of what was cut
            try:
                known = [str(a) for a in dynamoxy.changes(self.inst)]
            except ValueError:
                known = []
            self.note(f"changes: {known}")
            changed = {f for f in DATA if any(f"'{self.repo.schema.fields[f].attribute}'" in text for text in known)}
        if kind == "changes":
            actions = [(f, "set", inst_before[f]) for f in sorted(changed)]
            call = ("changes", actions)
        again = self.last_cut is not None and call == self.last_cut and kind != "refresh"
        self.clock += 1
        called = self.clock
        self.note(f"{call} plans={net.plans} reads={net.reads}")
        error: BaseException | None = None
        try:
            await self.perform(call)
        except (dynamoxy.DynamoxyError, asyncio.CancelledError, TypeError, ValueError) as caught:
            error = caught
        after_raw = self.stored_raw()
        after = self.decode(after_raw)
        now = self.values(self.inst)
        applied = any(c.applied for c in net.sent)
        writes = after_raw != before_raw
        self.note(f"  -> {type(error).__name__ if error else 'ok'} {str(error)[:150] if error else ''} table={after} inst={now}")
        injected = bool(faulty and (any(c.plan not in ("ok", "slow") for c in net.sent)))
        if kind == "writer" and call[1] is not None and isinstance(call[1], str):
            # assigned after put(): the values at put() are what is written, the others are a change afterwards
            late_field = call[1]
        else:
            late_field = None

        if isinstance(error, (TypeError, ValueError)) and not isinstance(error, dynamoxy.DynamoxyError):
            if kind == "changes" and (not self.loaded or self.behind or self.unreadable()):
                return
            if self.rules and kind in ("token",):
                return
            self.fail(f"{kind}: {type(error).__name__}", str(error))
        dynamic = isinstance(error, REFUSALS) or isinstance(error, dynamoxy.ItemNotFoundError)

        # What a call that did not answer may do: nothing to the instance, nothing twice.
        if error is not None:
            finished = isinstance(error, asyncio.CancelledError) and net.sent and net.sent[-1].plan in ("ok", "slow") and applied
            if finished and after is not None and all(now[f] in (after[f], inst_before[f]) for f in DATA):
                pass  # applied and answered, and cut in what follows (a read, a hook)
            elif now != inst_before and late_field is None:
                self.fail(f"{kind}: raised {type(error).__name__} and changed the instance", f"{inst_before} -> {now}")
            auto = {k: getattr(self.inst, k, None) for k in ("v", "at", "made", "label")}
            if auto != auto_before and not finished and kind not in ("bput", "writer"):
                self.fail(f"{kind}: raised {type(error).__name__} and changed automatic fields", f"{auto_before} -> {auto}")

        expected = self.expect(call, actions, view, before, before_raw, inst_before, foreign, again, changed)
        if dynamic:
            if writes:
                self.fail(f"{kind}: refused and written", f"{before} -> {after}")
            why = self.excuse(call, actions, before, foreign, changed, inst_before, injected, again)
            if why is None and "was not made from the stored item" in str(error) and self.astray_ended:
                why = "known: L, a conflict that was settled still refuses"
                KNOWN["L"] += 1
            if why is None:
                self.fail(f"{kind}: refused without a reason: {type(error).__name__}", str(error))
            self.note(f"  excused: {why}")
            return
        if error is not None:
            # Cut, or not sent. When it was applied it counts as a write of the instance all the same.
            if writes:
                if not any(self.near(after, e) for e in expected):
                    self.fail(f"{kind}: cut and stored something else", f"expected one of {expected}, stored {after}")
                self.applied_cut(call, actions, after, after_raw, called)
                if late_field is not None:
                    self.ref[late_field] = inst_before[late_field]
                if "reading the item back failed" in str(error) or self.unreadable() and any(c.plan in ("ok", "slow") for c in net.sent):
                    self.behind, self.loaded = True, False  # answered, and its item was not read
            elif isinstance(error, asyncio.CancelledError | dynamoxy.WriteOutcomeUnknownError) and net.sent:
                if any(c.under_way is not None and not c.done.is_set() for c in net.sent):
                    self.under_way = (call, actions, called, inst_before)
                self.pend.append((call, applied))
                self.last_cut = call
            return

        # Answered.
        must = self.must_refuse(call, actions, before, foreign, changed, inst_before, again)
        if must is not None:
            self.fail(f"{kind}: answered, had to be refused: {must}", f"before {before}, after {after}")
        if not any(self.near(after, e) for e in expected):
            self.fail(f"{kind}: answered and stored something else{' (again)' if again else ''}",
                      f"before {before}\n  view {view}\n  expected one of {expected}\n  stored   {after}")
        self.answered(call, actions, before, after, after_raw, now, inst_before, changed, foreign, late_field, faulty, again)

    @staticmethod
    def near(a: Any, b: Any) -> bool:
        return a == b

    def expect(self, call, actions, view, before, before_raw, inst, foreign, again, changed) -> list[Any]:
        kind = call[0]
        if self.wild or self.late:  # a put that came late replaces what it finds, and nothing tells what a repeat is
            return [self.decode(self.stored_raw())]
        applied_pending = bool(self.pend and self.pend[-1][1])
        if kind in ("save", "put", "create", "tx_save", "tx_put", "bput", "writer"):
            out = [view]
            if foreign or before is None or kind in ("bput", "writer"):
                out.append(inst)
            return out
        if kind in ("delete", "delete_many"):
            return [None]
        if kind == "refresh":
            return [before]
        if kind in ("update", "token", "tx_update", "patch", "changes", "upsert", "rewrite"):
            if not actions:
                return [before]
            if before is None:
                if kind == "upsert":
                    base = view
                    return [self.act(base, [a for a in actions]), self.upserted(base, actions)]
                return [None]
            done = self.act(before, actions) | {f: v for f, k, v in actions if k == "ifne" and f not in self.byf(before_raw)}
            if again:
                applied = [a for c, a in self.pend if c == call]
                if any(applied):
                    # applied before: once if it is the item's last write, else nothing tells (without a token)
                    if [c for c, a in self.pend if a][-1:] == [call] and not foreign:
                        return [before]
                    return [before, done] if kind != "token" else [before]
            if kind == "upsert":  # the instance fills what the item lacks, as documented
                named = {f for f, _, _ in actions}
                lacks: list[str] = []
                for f in DATA:
                    if f not in named and f not in self.byf(before_raw):
                        lacks.append(f)
                if lacks:
                    return [done | dict(zip(lacks, choice, strict=True))
                            for choice in itertools.product(*[(inst[f], view[f], before[f]) for f in lacks])]
            return [done]
        raise AssertionError(kind)

    def upserted(self, base, actions):
        """An upsert that creates: the actions' part of a missing attribute, the instance's values for the rest."""
        empty = {"n": 0, "m": 0, "tags": set(), "hist": [], "doc": {}, "note": None, "exp": None, "name": ""}
        named = {f for f, _, _ in actions}
        return self.act({f: empty[f] if f in named else base[f] for f in DATA}, actions) | {
            f: v for f, k, v in actions if k == "ifne"
        }

    def dependent(self, actions, inst, before, strict=False) -> str | None:
        """A field that was changed and not saved, of which an action changes a part."""
        if self.item is None or before is None or (strict and (not self.loaded or self.vague)):
            return None
        made = self.act(before, actions)
        for f, kind, _ in actions:
            if kind in self.DEPENDS and inst[f] != self.ref[f] and inst[f] != made[f]:
                return f
        return None

    def excuse(self, call, actions, before, foreign, changed, inst, injected, again) -> str | None:
        kind = call[0]
        if before is None and kind not in ("put", "tx_put", "bput", "writer", "create"):
            return "no item"
        if kind == "create":
            return "exists" if before is not None else None
        if self.behind:
            return "behind"
        if self.vague:
            return "a batch write settles nothing"
        if any(k == "other" and (f in changed or "m" not in self.byf(self.before_raw or {})) for f, k, _ in actions):
            return "a value made from the stored one"
        if self.late or self.wild:
            return "a late request"
        if self.lost(inst) and kind in ("save", "put", "tx_save", "tx_put", "bput", "writer"):
            return "another writer changed the field too"
        if not A.old and self.dependent(actions, inst, before):
            return "depends on a changed value"
        if foreign and (self.versioned or self.unique or kind.startswith("tx") or kind == "token"):
            return "another writer"
        if self.pend and kind.startswith("tx"):
            return "a transaction settles nothing"
        if self.pend and self.pend_update_without_item and kind in ("save", "put", "tx_save", "tx_put"):
            return "not made from the item"
        if not self.loaded and self.versioned and before is not None and kind in ("save", "tx_save", "put", "tx_put"):
            return "never read"
        if A.old and self.pend and kind in ("save", "put", "tx_save", "tx_put"):
            if any(k in self.DEPENDS and f in changed for c, a in self.pend if len(c) > 1 and isinstance(c[1], list) for f, k, _ in c[1]):
                return "old: update changed a part of a changed value"
        return None

    def lost(self, inst) -> set[str]:
        return {f for f in self.astray if self.item is not None and inst[f] != self.item[f]}

    def must_refuse(self, call, actions, before, foreign, changed, inst, again) -> str | None:
        kind = call[0]
        if self.wild:
            return None
        if before is None and kind in ("update", "token", "tx_update", "patch") and not (kind == "changes" or not actions):
            return "no item"
        if kind == "create" and before is not None and not again:
            return "exists"
        if self.versioned and foreign and self.loaded and not (kind == "changes" and not actions) and not self.late and kind in ("save", "update", "patch", "tx_save", "tx_update", "changes", "delete") :
            if kind == "delete" and before is None:
                return None
            return "another writer changed the versioned item"
        if not A.old and self.astray_sure and not self.pend and self.lost(inst) and kind in ("save", "put", "tx_save", "tx_put", "bput", "writer"):
            return "it undoes another writer's change"
        if not A.old and not again and self.dependent(actions, inst, before, strict=True) and not self.late:
            return "an action depends on a value that was changed and not saved"
        return None

    pend_update_without_item = False

    def applied_cut(self, call, actions, after, after_raw, called, held=None) -> None:
        kind = call[0]
        now = self.values(self.inst) if held is None else held
        self.pend.append((call, True))
        self.last_cut = call
        self.raw = after_raw
        if kind in ("delete", "delete_many"):
            # Not settled: the next write is as if the delete had been answered, or refused.
            self.raw = after_raw
            self.deleted_cut = True
            return
        if kind == "rewrite":
            self.vague = self.late = True  # another instance wrote it
            self.pend.pop()
            self.last_cut = None
            self.raw = "foreign"
            return
        named = set(DATA) if kind in ("save", "put", "create", "tx_save", "tx_put", "bput", "writer") else {f for f, _, _ in actions}
        if self.item is None:
            self.ref = dict(now)
            if named != set(DATA):
                self.pend_update_without_item = True
            self.never = True
        for f in named:
            self.ref[f] = now[f]
        if kind in ("bput", "writer"):
            self.vague = True  # batch writes settle nothing
        self.item = after

    def answered(self, call, actions, before, after, after_raw, now, inst, changed, foreign, late_field, faulty, again) -> None:
        kind = call[0]
        if kind in ("delete", "delete_many"):
            if now != inst:
                self.fail(f"{kind}: changed the instance's values", f"{inst} -> {now}")
            self.reset(None, None)
            return
        if kind == "rewrite":
            if now != inst:
                self.fail("rewrite: changed an instance that it does not know", f"{inst} -> {now}")
            self.vague = True
            return
        if kind == "changes" and not actions:
            if now != inst:
                self.fail("changes: nothing changed, and the instance did", f"{inst} -> {now}")
            return
        stored_all = kind in ("save", "put", "create", "tx_save", "tx_put", "bput", "writer", "refresh")
        named = {f for f, _, _ in actions}
        # the updates that were cut and applied before belong to the item now
        want = {}
        before_raw_fields = self.byf(self.before_raw or {})
        for f in DATA:
            allowed = [after[f]]
            if not stored_all and f not in named and f in changed and not (A.old and kind != "x"):
                allowed = [inst[f]]
            if A.old and not stored_all and f in changed and f not in named:
                allowed = [after[f], inst[f]] if again else [after[f]]
            if (self.vague or not self.loaded) and f in changed and not stored_all:
                allowed = [after[f], inst[f]]
            if foreign and self.pend and not stored_all:
                allowed = [after[f], inst[f]]
            if self.vague or self.wild or self.late:
                allowed = [after[f], inst[f]]
            if kind == "patch" and self.rules and f in changed and f not in named:
                allowed = [after[f], inst[f]]
            if kind == "changes" and f in self.changed():
                allowed = [after[f], inst[f]]
            if kind == "token" and again and foreign:
                allowed = [now[f]]
            if again and not stored_all and self.assigned.get(f, 0) > self.cut_at:
                allowed = [inst[f], after[f]]
            if kind == "upsert" and f not in before_raw_fields:
                allowed = [after[f], inst[f]]
            if late_field == f:
                allowed = [now[f]]
            want[f] = allowed
        wrong = {f: (now[f], want[f]) for f in DATA if now[f] not in want[f]}
        read_failed = self.unreadable()
        if wrong and not read_failed:
            self.fail(f"{kind}: answered, and the instance is not the item with the changes on top{' (again)' if again else ''}",
                      f"{ {f: f'holds {a!r}, not {b!r}' for f, (a, b) in wrong.items()} }\n  item {after}")
        if read_failed and any(c.applied for c in self.net.sent):
            self.behind, self.loaded = True, False
            self.item, self.raw = after, after_raw
            self.pend, self.last_cut = [], None
            for f in named:
                self.ref[f] = now[f]
            self.note("  behind")
            return
        label = getattr(self.inst, "label", None) or None
        # A change that another writer's value contradicts stays, and save() and put() are refused (ADR 0066).
        theirs = set(self.astray) if not stored_all else set()
        known = not (self.vague or self.wild or self.late)
        if foreign and not stored_all and self.item is not None and before is not None:
            theirs |= {f for f in DATA if before[f] != self.item[f]}
        if stored_all:
            self.astray_was = False
        astray = {f for f in theirs if f not in named and now[f] != after[f]}
        sure = known and not self.pend and self.loaded
        if A.old:
            astray = set()
        self.reset(after, after_raw)
        self.astray_ended = False if stored_all else bool(astray or theirs or self.astray_was)
        self.astray, self.astray_sure = astray, sure
        self.astray_was = self.astray_ended
        if kind == "token" and again and foreign:
            self.raw = "the item of its token"
            return
        after_raw = self.byf(after_raw)
        if self.versioned and self.inst.v != after_raw["v"]:
            self.fail(f"{kind}: answered, and the instance has another version than the item")
        if not self.changed() and label != after_raw.get("label"):
            self.fail(f"{kind}: answered, and the derived field is not the stored one", f"{label} {after_raw['label']}")
        if "label" not in after_raw:  # 0.9.1 and main too: an update removes it when the item lacks a value it is made from
            self.lost_label = True
            return
        if kind == "upsert":
            return  # leaves the derived fields of an item to the item, also of an older one
        if after_raw["label"] != f"L#{after['name']}#{after['m']}":
            self.fail(f"{kind}: the stored derived field does not belong to its values", f"{after_raw}")
        if "T" in self.tag and kind != "refresh" and str(self.inst.at) == "None":
            self.fail(f"{kind}: no updated_at")
        differ = bool(self.changed())
        try:
            says = bool(dynamoxy.changes(self.inst))
        except (dynamoxy.DynamoxyError, ValueError) as problem:
            self.fail(f"changes() raises after {kind}: {type(problem).__name__}", str(problem))
        if says != differ:
            self.fail(f"{kind}: changes() says {says}", f"changed {self.changed()} {dynamoxy.changes(self.inst)}")

    cut_at = 0

    def unreadable(self) -> bool:
        return any(plan in ("fail", "cancel") for plan in self.net.read_plans)

    def reset(self, item: dict[str, Any] | None, raw: dict[str, Any] | None) -> None:
        self.loaded = item is not None
        self.item, self.raw = item, raw
        self.ref = dict(item) if item is not None else {}
        self.pend, self.last_cut = [], None
        self.behind = self.vague = self.wild = False
        self.late = False
        self.astray: set[str] = set()
        self.astray_ended = False
        self.astray_sure = False
        self.pend_update_without_item = False
        self.deleted_cut = False

    async def main(self) -> None:
        r = self.r
        self.inst = self.seedling()
        self.reset(None, None)
        if r.random() < 0.75:
            await self.play(("load",))
        for _ in range(A.steps):
            while r.random() < 0.45:
                await self.play(self.edit())
            if r.random() < A.foreign and self.stored_raw() is not None:
                f = r.choice(["name", "n", "hist"])
                actions = [(f, {"name": "set", "n": "add", "hist": "append"}[f], {"name": "foreign", "n": 7, "hist": ["hf"]}[f])]
                await self.play(("foreign", actions))
            if self.net.waiting and r.random() < 0.4:
                await self.play(("arrive",))
            call = self.draw()
            if self.item is None and self.stored_raw() is None and r.random() < 0.7:
                call = (r.choice(["create", "save", "put"]),)
            await self.play(("call", call, *self.faults()))

    async def replay(self, events: list[Any]) -> None:
        self.inst = self.seedling()
        self.reset(None, None)
        for event in events:
            await self.play(copy.deepcopy(event))

    async def arrive(self) -> None:
        cut = self.net.waiting[0]
        before = self.stored_raw()
        await self.net.release(cut)
        after = self.stored_raw()
        self.note(f"arrives: {cut.method} applied={cut.applied} table={self.decode(after)}")
        if before == after:
            return
        call, actions, called, held = self.under_way
        self.late = True
        if call[0] in ("save", "put", "create", "tx_save", "tx_put", "bput", "writer", "delete", "delete_many", "rewrite"):
            if self.last_cut is not call or before != self.raw:
                self.wild = True
                self.raw = after
                self.item = self.decode(after)
                return
            self.pend = [p for p in self.pend if p[0] is not call]
            self.late = False
            self.applied_cut(call, actions, self.decode(after), after, called, held)
            return
        direct = self.last_cut is call and before == self.raw
        self.pend = [p for p in self.pend if p[0] is not call]
        self.applied_cut(call, actions, self.decode(after), after, called, held)
        if direct:
            self.late = False


async def one(seed: int, events: list[Any] | None = None, tag: str | None = None) -> tuple[str, str, Run]:
    run = Run(seed, tag)
    try:
        await (run.main() if events is None else run.replay(events))
    except Finding as finding:
        return finding.what, finding.detail, run
    except Exception as error:  # noqa: BLE001
        return f"crash {type(error).__name__}: {str(error)[:80]}", traceback.format_exc(), run
    finally:
        for task in list(run.net.tasks):
            task.cancel()
        await run.client.close()
    return "", "", run


async def shrink(what: str, run: Run) -> tuple[str, Run]:
    """Leaves out events, faults and features of the model as long as the finding stays the same."""
    events, tag, detail = run.events, run.tag, ""
    again = True

    async def shows(candidate: list[Any], kind: str) -> bool:
        nonlocal events, tag, detail, run, again
        found, text, made = await one(0, candidate, kind)
        if found != what:
            return False
        events, tag, detail, run, again = candidate, kind, text, made, True
        return True

    while again:
        again = False
        for index in range(len(events) - 1, -1, -1):
            if index < len(events):
                await shows(events[:index] + events[index + 1 :], tag)
        for index, letter in enumerate(tag):
            if letter not in "-A":
                await shows(events, tag[:index] + "-" + tag[index + 1 :])
        for index, event in enumerate(events):
            if event[0] == "call":
                if event[2] or event[3]:
                    for simple in ((event[1], [], []), (event[1], event[2], []), (event[1], event[2][:1], event[3])):
                        if ("call", *simple) != tuple(event):
                            await shows([*events[:index], ("call", *simple), *events[index + 1 :]], tag)
                call = event[1]
                if len(call) > 1 and isinstance(call[1], list) and len(call[1]) > 1:
                    for a in range(len(call[1])):
                        less = (call[0], call[1][:a] + call[1][a + 1 :], *call[2:])
                        if await shows([("call", less, *e[2:]) if e[0] == "call" and e[1] == call else e for e in events], tag):
                            break
    return detail, run


async def main() -> None:
    seen: collections.Counter[str] = collections.Counter()
    print(dynamoxy.__file__, sys.version.split()[0])
    for seed in range(A.first, A.first + A.seeds):
        what, detail, run = await one(seed)
        if what:
            seen[what] += 1
            if seen[what] <= A.show:
                if not A.whole:
                    shorter, small = await shrink(what, run)
                    run, detail = small, shorter or detail
                print(f"\nseed {seed} {run.tag}: {what}\n  " + "\n  ".join(run.log[-24:]) + f"\n  ** {detail}")
    print("\nknown", dict(KNOWN))
    print("\nrounds", A.seeds, "findings", sum(seen.values()))
    for what, count in seen.most_common():
        print(f"{count:6} {what}")


asyncio.run(main())
