"""Claims that needed a closer look (see claims011b.py)."""
import sys; src = open("/tmp/up/h/claims011b.py").read(); exec(src[:src.index('@claim("a before_update hook')])
@claim("min_length=1.5 raises: at the call, or at first use")
async def _(c):
    out = []
    for kw in ({"min_length": 1.5}, {"max_length": 2.5}, {"min_length": -1}, {"max_length": True}):
        try:
            f = field(**kw); out.append("call taken")
            class X(Model, table="xx1"): id: Attr[str] = partition_key(); s: Attr[str] = f
            dx.schema_of(X); out.append("use taken")
        except Exception as e: out.append(err(e)[:90])
    return out
@claim("upsert by key: a separator in a key value that a derived attribute's template reads")
async def _(c):
    class O(Model, table="ords"):
        tenant: Attr[str] = partition_key(); oid: Attr[str] = sort_key(); status: Attr[str] = field(default="new"); n: Attr[int] = field(default=0); by: Attr[str] = field(template="{tenant}#{status}")
    create_tables(c, O); r = c.model(O); await r.update({"tenant": "x#y", "oid": "1"}, O.n.add(1), upsert=True); return [i.get("by") async for i in r.table.scan()]
@claim("cursor whose key is of another type")
async def _(c):
    import base64
    r = c.model(U); [await r.create(U(id=str(i))) for i in range(4)]; p = await r.scan().limit(2).page(); cur = p.cursor; raw = base64.urlsafe_b64decode(cur + "=" * (-len(cur) % 4)); bad = raw.replace(b'"S"', b'"N"').replace(b'"s"', b'"n"')
    q = r.scan().limit(2); again = getattr(q, "after", None) or getattr(q, "start_from", None) or q.resume
    return bad != raw, len((await again(base64.urlsafe_b64encode(bad).decode().rstrip("=")).page()).items)
@claim("restore as provisioned / on demand")
async def _(c):
    from dynamoxy import Billing
    class I(Model, table="indexed"):
        id: Attr[str] = partition_key(); g: Attr[str] = field(default="g"); by_g = dx.GlobalIndex(partition_key="g")
    create_tables(c, I); t = c.table("indexed"); b = await t.create_backup("bk-one"); n = c.table("indexed2")
    await n.restore_backup(b.arn, billing=Billing.provisioned(2, 1)); d = await c.call("describe_table", "DescribeTable", table_name="indexed2")
    b2 = await n.create_backup("bk-two"); m = c.table("indexed3"); await m.restore_backup(b2.arn, billing=Billing.on_demand()); d3 = await c.call("describe_table", "DescribeTable", table_name="indexed3")
    return d["provisioned_throughput"], [g["provisioned_throughput"] for g in d["global_secondary_indexes"]], d3["provisioned_throughput"], d3["billing_mode"]
@claim("deep: item as UserDict of UserDicts, 31 and 32 levels")
async def _(c):
    out = []
    for lv in (31, 32):
        for T in (dict, UserDict, types.MappingProxyType):
            v = 1
            for _ in range(lv): v = T({"a": v})
            try: await c.table("users").put(T({"id": "1", "v": v})); out.append("stored")
            except Exception as e: out.append(err(e)[:50])
    return out
@claim("FieldValue entity: items of other models are left: get None, update by key ItemDecodeError")
async def _(c):
    class Any_(Model, table="shop", entity=dx.FieldValue("kind", "any")):
        pk: Attr[str] = partition_key(); sk: Attr[str] = sort_key(); kind: Attr[str] = field(template="any"); x: Attr[int] = field(default=0)
    await c.model(Cust).create(Cust(c="1")); r = c.model(Any_); k = {"pk": "C#1", "sk": "P"}; a = await r.get(k)
    try: await r.update(k, Any_.x.add(1)); b = "updated"
    except Exception as e: b = err(e)[:80]
    return a, b
@claim("sync event hook with CancelledError")
async def _(c):
    def h(e): raise asyncio.CancelledError
    off = c.on("*", h); await c.model(U).create(U(id="1")); return "answered"
i = src.index("async def main"); exec(src[i:])
