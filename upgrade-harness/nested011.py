"""Valid nested updates of pydantic models and documents store the same bytes in both versions (#573, #564). python nested011.py SEED N prints a digest and the
errors; run with old and new: nested011.py compare SEED N"""
import asyncio, hashlib, json, random, subprocess, sys, warnings
warnings.simplefilter("ignore")
if sys.argv[1] == "compare":
    a, b = (subprocess.run([f"/tmp/up/{v}/bin/python", __file__, *sys.argv[2:]], capture_output=True, text=True) for v in ("old", "new"))
    if a.returncode or b.returncode: print("BAD", (a.stderr + b.stderr)[-1500:]); sys.exit()
    x, y = a.stdout.splitlines(), b.stdout.splitlines(); d = [(p, q) for p, q in zip(x, y) if p != q]
    print("compared", len(x), "different", len(d), "BAD" if len(x) != len(y) else ""); [print("  old", p[:500], "\n  new", q[:500]) for p, q in d[:4]]; sys.exit()
import datetime as dt
from decimal import Decimal
from typing import Annotated, Any
from pydantic import BaseModel, Field, RootModel, AfterValidator
import dynamoxy as dx
from dynamoxy import F, PartitionKey, PydanticModel, attr
from dynamoxy.testing import memory_client
class Money(BaseModel): amount: Decimal = Field(ge=0, decimal_places=2, default=Decimal("1.50")); currency: str = Field(default="SEK", pattern="[A-Z]{3}")
class Line(BaseModel): sku: str = Field(min_length=1); qty: int = Field(ge=1, default=1); price: Money = Money(); seen: dt.datetime | None = None; extra: dict[str, int] = {}
class Tags(RootModel[list[Annotated[str, Field(max_length=9)]]]): pass
class Order(PydanticModel, table="orders"):
    id: Annotated[str, PartitionKey()]; lines: list[Line] = []; by: dict[str, Line] = {}; nums: list[Annotated[int, Field(ge=0, le=999)]] = [1]; limits: dict[str, Annotated[float, Field(ge=0)]] = {"a": 1.5}
    tags: Tags = Tags([]); lower: list[Annotated[str, AfterValidator(str.lower)]] = ["a"]; ship: Money = Money(); days: list[dt.date] = []; opt: Line | None = None; anyv: Any = None; total: int = Field(ge=0, default=0)
seed, n = int(sys.argv[1]), int(sys.argv[2]); r = random.Random(seed); T0 = dt.datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=dt.UTC)
line = lambda: Line(sku=r.choice("abcé"), qty=r.randrange(1, 99), price=Money(amount=Decimal(r.randrange(9999)) / 100), seen=r.choice([None, T0 + dt.timedelta(days=r.randrange(99))]), extra={r.choice("xy"): r.randrange(9)})
A = [lambda: attr(Order.lines).append([line()]), lambda: attr(Order.lines)[0].set(line()), lambda: F("lines")[0]["qty"].set(r.randrange(1, 9)), lambda: F("lines")[0]["price"]["amount"].set(Decimal(r.randrange(999)) / 100),
     lambda: F("by", "k").set(line()), lambda: F("by", "k", "seen").set(T0), lambda: attr(Order.nums).append([r.randrange(999)]), lambda: attr(Order.nums)[0].set(r.randrange(999)), lambda: attr(Order.nums)[0].add(1),
     lambda: attr(Order.limits)["b"].set(r.randrange(9) / 4), lambda: F("limits", "a").add(1), lambda: F("limits", "a").remove(), lambda: attr(Order.tags).set(Tags(["q" * r.randrange(9)])), lambda: attr(Order.lower).append(["low"]),
     lambda: attr(Order.ship).set(Money(amount=Decimal(r.randrange(999)))), lambda: F("ship", "currency").set("EUR"), lambda: attr(Order.days).append([dt.date(2026, 1, r.randrange(1, 29))]), lambda: attr(Order.opt).set(line()), lambda: attr(Order.opt).set(None),
     lambda: attr(Order.anyv).set({"a": [1, {"b": None}], "c": Decimal("1.10")}), lambda: F("anyv", "a").append([r.randrange(9)]), lambda: attr(Order.total).add(r.randrange(5)), lambda: attr(Order.lines)[0].remove(), lambda: F("lines")[0]["extra"]["z"].set(4)]
async def main():
    async with memory_client(tables=(Order,)) as c:
        repo = c.model(Order)
        for i in range(n):
            await repo.put(Order(id="1", lines=[line() for _ in range(r.randrange(3))], by={"k": line()}, anyv={"a": []})); acts = []; names = []
            for k in r.sample(range(len(A)), r.randrange(1, 4)): acts.append(A[k]()); names.append(k)
            try: await repo.update({"id": "1"}, *acts); end = "ok"
            except Exception as e: end = f"{type(e).__name__}"
            it = await repo.table.get({"id": "1"}); it.pop("_wid", None)
            try: back = repr(await repo.get({"id": "1"}))
            except Exception as e: back = type(e).__name__
            print(names, end, json.dumps(it, default=repr, sort_keys=True), back)
asyncio.run(main())
