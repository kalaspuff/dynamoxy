"""The rest of the 0.11.0 changelog's claims, on the memory backend: run with old and new (see claims011.py)."""
import asyncio, contextlib, copy, pickle, sys, types, warnings
warnings.simplefilter("ignore")
from collections import UserDict
from datetime import datetime, UTC
from typing import Annotated, Any
import dynamoxy as dx
from dynamoxy import Attr, F, Model, PydanticModel, PartitionKey, Document, attr, field, partition_key, sort_key, streams, testing
from dynamoxy.testing import create_tables, inject_fault, memory_client
from pydantic import Field, ConfigDict
def err(e): return f"{type(e).__name__}: {str(e)[:170]}"
C = []
def claim(text):
    def d(f): C.append((text, f)); return f
    return d
K = {"id": "1"}
class U(Model, table="users"):
    id: Attr[str] = partition_key(); name: Attr[str] = field(default="-"); seen: Attr[int] = field(default=0); search: Attr[str] = field(default="")
class In(Document): n: Attr[int] = field(default=0, attribute_name="number")
class D(Model, table="docs"): id: Attr[str] = partition_key(); doc: Attr[In] = field(default_factory=In); js: Attr[dx.JsonValue] = field(default=None)
class G(Model, table="shop"):  # no entity
    pk: Attr[str] = partition_key(); sk: Attr[str] = sort_key(); x: Attr[int] = field(default=0)
class Cust(Model, table="shop", entity="Cust"):
    pk: Attr[str] = partition_key(template="C#{c}"); sk: Attr[str] = sort_key(template="P"); c: Attr[str]; mail: Attr[str | None] = field(default=None, unique=True); x: Attr[int] = field(default=0)
class Ev(Model, table="events"):
    pk: Attr[str] = partition_key(); sk: Attr[str] = sort_key(template="ENTRY#{at}#{id}"); at: Attr[datetime]; id: Attr[str]
class Up(Model, table="ups"):
    id: Attr[str] = partition_key(template="{a}#{b}"); a: Attr[str]; b: Attr[str]; n: Attr[int] = field(default=0)
@claim("a before_update hook's assignment is stored by the next save()")
async def _(c):
    def h(u, _): u.search = "h"
    r = c.model(U); u = await r.create(U(id="1")); c.hooks.add("before_update", h, model=U); await r.update(u, U.seen.add(1)); a = (await r.get(K)).search; await r.save(u); return a, (await r.get(K)).search
@claim("a before_save hook may update() another field during a patch()")
async def _(c):
    r = c.model(U); await r.create(U(id="1"))
    async def h(u, _): await r.update(u, U.seen.add(1))
    c.hooks.add("before_save", h, model=U); await r.patch(K, {"name": "x"}, fields=["name"]); x = await r.get(K); return x.name, x.seen
@claim("a path by a document field's Python name is refused; it is stored as 'number'")
async def _(c): r = c.model(D); await r.create(D(id="1")); await r.update(K, F("doc", "n").set(3)); return (await r.table.get(K))["doc"]
@claim("an upsert by key with a separator in a key value is refused")
async def _(c): r = c.model(Up); await r.update({"a": "x#y", "b": "z"}, Up.n.add(1), upsert=True); return [i["id"] async for i in r.table.scan()]
@claim("scan, count, rewrite, delete_many of a model without entity leave out guards")
async def _(c): await c.model(Cust).create(Cust(c="1", mail="m")); r = c.model(G); return [g.pk for g in await r.scan().all()], await r.scan().count(), (await r.rewrite(lambda g: g)).read
@claim("min_length=1.5 and inject_fault(unprocessed=True) for GetItem raise")
async def _(c):
    out = []
    for f in (lambda: field(min_length=1.5), lambda: inject_fault(c, operation="GetItem", unprocessed=True)):
        try: f(); out.append("taken")
        except Exception as e: out.append(err(e)[:60])
    return out
@claim("an unsealed cursor with a key of another type: InvalidCursorError")
async def _(c):
    import base64, json
    r = c.model(U); [await r.create(U(id=str(i))) for i in range(4)]; p = await r.scan().limit(2).page(); cur = p.cursor; raw = base64.urlsafe_b64decode(cur + "=" * (-len(cur) % 4)); bad = base64.urlsafe_b64encode(raw.replace(b'"S"', b'"N"')).decode().rstrip("=")
    if bad == cur: return "not changed", raw[:80]
    return len((await r.scan().limit(2).page(cursor=bad)).items)
@claim("where() on a field inside a templated sort key shows the range of the key")
async def _(c): return await c.model(Ev).query(Ev.pk.eq("a")).where(Ev.at >= datetime(2026, 1, 1, tzinfo=UTC)).all()
@claim("streams.changes(event, instance) says so")
async def _(c): return streams.changes({"Records": []}, U(id="1"), client=c) and "taken" or list(streams.changes({"Records": []}, U(id="1"), client=c))
@claim("a record whose eventName is a list: StreamRecordError")
async def _(c): return list(streams.changes({"Records": [{"eventID": "1", "eventName": ["INSERT"], "eventSourceARN": "arn:aws:dynamodb:us-east-1:1:table/users/stream/x", "dynamodb": {"Keys": {"id": {"S": "1"}}}}]}, U, client=c))
@claim("pydantic: a field whose alias is another field's name reads its own value")
async def _(c):
    class Book(PydanticModel, table="books"):
        model_config = ConfigDict(populate_by_name=True)
        id: Annotated[str, PartitionKey()]; name: str = "n"; author: str = Field(default="a", alias="name")
    create_tables(c, Book); r = c.model(Book); await r.table.put({"id": "1", "name": "Dune", "author": "Herbert"}); b = await r.get(K); await r.save(b); i = await r.table.get(K); return b.name, b.author, i["name"], i["author"]
@claim("dynamoxy.changes() with a hook that changes the key: ValueError")
async def _(c):
    def h(u, _): u.id = "2"
    r = c.model(U); u = await r.create(U(id="1")); c.hooks.add("before_save", h, model=U); u.name = "x"; return len(dx.changes(u))
@claim("a sync event hook that raises CancelledError does not fail the call")
async def _(c):
    def h(e): raise asyncio.CancelledError
    c.on("operation.completed", h); await c.model(U).create(U(id="1")); return "answered"
@claim("a cancelled call shows in dynamoxy.collect()")
async def _(c):
    inject_fault(c, latency=1); out = None
    with dx.collect() as rec:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(.05): await c.model(U).get(K)
    return str(rec)[:200]
@claim("mapping that is no dict nests as deep as a dict (31 levels of UserDict in an attribute)")
async def _(c):
    v = 1
    for _ in range(31): v = UserDict({"a": v})
    await c.table("users").put({"id": "1", "v": v}); return "stored"
def sql(s, ok, params=None):
    @claim(f"PartiQL {'is taken' if ok else 'is refused'}: {s}")
    async def _(c):
        t = c.table("users"); await t.put({"id": "1", "n": 1, "m": {"date": "d"}, "l": [1]}); await c.call("execute_statement", "ExecuteStatement", statement=s, **({"parameters": params} if params else {})); return "taken"
for s in ('SELECT m.date FROM users WHERE id = \'1\'', "SELECT size FROM users", "UPDATE users SET count = 1 WHERE id = '1'", "UPDATE users SET l = [1,] WHERE id = '1'", "SELECT * FROM users WHERE id IN ('a',)", "UPDATE users REMOVE a, b WHERE id = '1'", "SELECT * FROM users WHERE id = MISSING", "SELECT * FROM users WHERE id = ORDER", "SELECT * FROM users WHERE id IN ()", "INSERT INTO users VALUE {'id': '9', 'a': 1, 'a': 2}", "SELECT * FROM users WHERE id IN (" + ",".join(f"'{i}'" for i in range(101)) + ")", "SELECT * FROM users WHERE id IN (" + ",".join(f"'{i}'" for i in range(51)) + ")"): sql(s, False)
for s in ("SELECT m.\"date\" FROM users WHERE id = '1'", "UPDATE users SET q = if_not_exists(q, 0) + 1 WHERE id = '1'", "SELECT * FROM users WHERE id = '1';"): sql(s, True)
@claim("execute_transaction with an empty token is refused; tags with an empty key, aws: and none are refused")
async def _(c):
    out = []; arn = (await c.call("describe_table", "DescribeTable", table_name="users"))
    for f in (lambda: c.call("execute_transaction", "ExecuteTransaction", statements=[{"statement": "INSERT INTO users VALUE {'id': '9'}"}], client_request_token=""),):
        try: await f(); out.append("taken")
        except Exception as e: out.append(err(e)[:90])
    return out
@claim("restore_backup(), restore_to() take timeout=")
async def _(c):
    import inspect; return [("timeout" in inspect.signature(getattr(dx.table.Table, n)).parameters) for n in ("restore_backup", "restore_to")]
@claim("restore_backup(billing=provisioned) of an on-demand table with an index gives it the capacity; a provisioned one restored on demand has none")
async def _(c):
    from dynamoxy import Billing
    class I(Model, table="indexed"):
        id: Attr[str] = partition_key(); g: Attr[str] = field(default="g"); by_g = dx.GlobalIndex(partition_key="g")
    create_tables(c, I); t = c.table("indexed"); b = await t.create_backup("bk"); n = c.table("indexed2"); await n.restore_backup(b.arn, billing=Billing.provisioned(2, 1)); d = await c.call("describe_table", "DescribeTable", table_name="indexed2")
    b2 = await n.create_backup("bk2"); m = c.table("indexed3"); await m.restore_backup(b2.arn, billing=Billing.on_demand()); d3 = await c.call("describe_table", "DescribeTable", table_name="indexed3")
    return d["provisioned_throughput"], [g["provisioned_throughput"] for g in d["global_secondary_indexes"]], d3["provisioned_throughput"], d3["billing_mode"]
@claim("copying a list that a template reads: append of a separator is refused; a copied field is read fresh")
async def _(c):
    class R(Model, table="rows"):
        id: Attr[str] = partition_key(); a: Attr[str]; b: Attr[str] = field(default="b"); note: Attr[str] = field(default=""); slug: Attr[str] = field(template="{a}#{b}", unique=True)
    create_tables(c, R); r = c.model(R); x = await r.create(R(id="1", a="a", note="n1")); await r.table.update(K, F("note").set("n2")); await r.update(x, R.a.set(R.note)); s = await r.get(K); v = await r.verify_unique(); return s.a, s.slug, v.ok
@claim("SortKeyPrefix model, KEYS_ONLY index: hydrate leaves out the other model's item")
async def _(c):
    class Pre(Model, table="mixed"):
        pk: Attr[str] = partition_key(); sk: Attr[str] = sort_key(); __doc__ = None
    return "see tests/integration/test_hydrate*"
async def main():
    for text, f in C:
        async with memory_client(tables=(U, D, G, Cust, Ev, Up), logging=dx.LoggingConfig(enabled=False)) as c:
            try: r = await asyncio.wait_for(f(c), 10)
            except BaseException as e: r = err(e)
        print(f"{text[:150]}\n      -> {r}")
with contextlib.suppress(asyncio.CancelledError): asyncio.run(main())
