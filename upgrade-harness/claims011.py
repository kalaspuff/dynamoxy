"""Statements of the 0.11.0 changelog, each tried on the memory backend: old/bin/python claims011.py ; new/bin/python claims011.py. Compare the two by eye:
each line names what the changelog says NEW does."""
import asyncio, pickle, sys, warnings, uuid, contextlib
warnings.simplefilter("ignore")
from typing import Annotated, Any
import dynamoxy as dx
from dynamoxy import Attr, F, Model, field, partition_key, sort_key
from dynamoxy.testing import memory_client
def err(e): return f"{type(e).__name__}: {str(e)[:110]}"
C = []
def claim(text):
    def d(f): C.append((text, f)); return f
    return d
class User(Model, table="users"):
    id: Attr[str] = partition_key(); name: Attr[str] = field(default="-"); status: Attr[str] = field(default="user"); logins: Attr[int] = field(default=0); credits: Attr[int] = field(default=0)
    limits: Attr[dict[str, int]] = field(default_factory=dict); names: Attr[list[str]] = field(default_factory=list); score: Attr[int] = field(default=0); js: Attr[dx.JsonValue] = field(default=None)
class VUser(User, table="vusers"): version: Attr[str] = dx.version()
class Slug(Model, table="slugs"):
    id: Attr[str] = partition_key(); a: Attr[str]; b: Attr[str]; note: Attr[str] = field(default=""); slug: Attr[str] = field(template="{a}#{b}", unique=True)
class Mail(Model, table="mails"):
    id: Attr[str] = partition_key(); email: Attr[str | None] = field(default=None, unique=True)
class Order(Model, table="shop", entity="Order"):
    pk: Attr[str] = partition_key(template="C#{c}"); sk: Attr[str] = sort_key(template="ORDER#{order}"); c: Attr[str]; order: Attr[str]
class Line(Model, table="shop", entity="Line"):
    pk: Attr[str] = partition_key(template="C#{c}"); sk: Attr[str] = sort_key(template="ORDER#{order}#LINE#{n}"); c: Attr[str]; order: Attr[str]; n: Attr[int]
K = {"id": "1"}
async def loaded(c, M=User, **v): r = c.model(M); await r.create(M(id="1", **v)); return r, await r.get(K)
@claim("assigned, update(), save(): the name is stored ('Ada', 1)")
async def _(c):
    r, u = await loaded(c); u.name = "Ada"; await r.update(u, User.logins.add(1)); await r.save(u); x = await r.get(K); return x.name, x.logins
@claim("the same in a transaction and with token=")
async def _(c):
    r, u = await loaded(c); u.name = "Ada"
    async with c.transaction() as t: t.update(u, User.logins.add(1))
    await r.update(u, User.logins.add(1), token="t1"); await r.save(u); x = await r.get(K); return x.name, x.logins
@claim("patch(fields=[name]) refuses another field")
async def _(c): r, u = await loaded(c); return await r.patch(u, {"name": "a", "status": "admin"}, fields=[User.name])
@claim("refresh() drops assigned values: '-'")
async def _(c): r, u = await loaded(c); u.name = "x"; await r.refresh(u); await r.save(u); return (await r.get(K)).name
@claim("add() to a value assigned and not saved is refused before it is sent")
async def _(c): r, u = await loaded(c); u.logins = 7; return await r.update(u, User.logins.add(1))
@claim("set() wins over the assignment: 9")
async def _(c): r, u = await loaded(c); u.logins = 7; await r.update(u, User.logins.set(9)); await r.save(u); return (await r.get(K)).logins
for M in (User, VUser):
    @claim(f"{M.__name__}: a save() that would undo Grace is refused and names the field; batch_put too")
    async def _(c, M=M):
        r, u = await loaded(c, M); u.name = "Ada"; await r.update(K, F("name").set("Grace"))
        try: await r.update(u, F("logins").add(1))
        except dx.DynamoxyError as e: return "update: " + err(e)
        out = []
        for f in (lambda: r.save(u), lambda: r.batch_put([u, M(id="2")])):
            try: await f(); out.append("stored " + (await r.get(K)).name)
            except dx.DynamoxyError as e: out.append(err(e))
        return out, await r.get({"id": "2"}) is not None
def cutter(c):
    s = {"cut": 0}
    async def mw(q, n):
        a = await n(q)
        if s["cut"] and q.operation in ("UpdateItem", "PutItem", "TransactWriteItems"): s["cut"] -= 1; raise asyncio.CancelledError
        return a
    c.use(mw); return s
async def cut(s, f):
    s["cut"] = 1
    with contextlib.suppress(asyncio.CancelledError): await f()
    s["cut"] = 0
@claim("same actions, two tokens, first cut: counts twice (20); same token: once (10); no token: once (10)")
async def _(c):
    s = cutter(c); out = []
    for i, (a, b) in enumerate((("x", "y"), ("z", "z"), (None, None))):
        r = c.model(User); await r.create(User(id=f"{i}")); u = await r.get({"id": f"{i}"}); kw = lambda t: {"token": t} if t else {}
        await cut(s, lambda: r.update(u, User.credits.add(10), **kw(a))); await r.update(u, User.credits.add(10), **kw(b)); out.append((await r.get({"id": f"{i}"})).credits)
    return out
@claim("after an answered delete(), put() stores the whole instance: '-' or the name")
async def _(c): r, u = await loaded(c, name="Ada"); await r.delete(u); await r.put(u); return (await r.get(K)).name
bad = {"typed path None": lambda: User.limits["tries"].set(None), "untyped path text": lambda: F("limits", "tries").set("x"), "score None": lambda: F("score").set(None), "append 5": lambda: F("names").append([5]), "arithmetic": lambda: User.score.set(User.score.if_not_exists("a") + 1)}
for n, a in bad.items():
    @claim(f"update refused, ValidationError: {n}")
    async def _(c, a=a): r, u = await loaded(c, limits={"a": 1}); await r.update(K, a()); return "sent"
@claim("JsonValue: a set of another writer: ItemDecodeError")
async def _(c): r, u = await loaded(c); await r.table.update(K, F("js").set({"a", "b"})); return (await r.get(K)).js
@claim("an empty map key is refused with the field's name")
async def _(c): r, u = await loaded(c); u.limits = {"": 1}; await r.save(u)
@claim("empty key in a read: ValidationError")
async def _(c): return await c.model(User).get({"id": ""})
@claim("ambiguous template: TypeError at first use, not at definition")
async def _(c):
    class Amb(Model, table="amb1"):
        pk: Attr[str] = partition_key(template="T{t}U{u}"); t: Attr[str]; u: Attr[str]
    return "defined", dx.schema_of(Amb) and "used"
@claim("allow_ambiguous=True keeps the key; TypeError in 0.10.0 at definition")
async def _(c):
    class Amb(Model, table="amb2"):
        pk: Attr[str] = partition_key(template=dx.KeyTemplate("T{t}U{u}", allow_ambiguous=True)); t: Attr[str]; u: Attr[str]
    return Amb(t="1", u="2U3").pk
@claim("a pattern is enough")
async def _(c):
    class Amb(Model, table="amb3"):
        pk: Attr[str] = partition_key(template="T{t}U{u}"); t: Attr[str] = field(pattern="[0-9]+"); u: Attr[str]
    return Amb(t="1", u="2U3").pk
@claim("a set() that copies a separator into a template's field is refused (#537)")
async def _(c): r = c.model(Slug); await r.create(Slug(id="1", a="a", b="z", note="x#y")); await r.update(K, Slug.a.set(Slug.note)); return (await r.get(K)).slug
@claim("a duplicate whose guard's owner is gone can be resolved (#555)")
async def _(c):
    r = c.model(Mail); await r.create(Mail(id="1", email="m")); g = [i async for i in r.table.scan() if i["id"].startswith("_unique")][0]
    await r.table.put({"id": "2", "email": "m"}); await r.table.put({"id": "3", "email": "m"}); await r.table.delete(K); v = await r.verify_unique()
    out = [len(v.orphaned), len(v.duplicates)]; p = await r.repair_unique(skip_duplicates=True)
    try: await r.update({"id": "2"}, Mail.email.set("other")); out.append("changed")
    except dx.DynamoxyError as e: out.append(err(e))
    await r.repair_unique(); out.append((await r.verify_unique()).ok); return out
@claim("KEYS_ONLY stream: the removal of a line is no removal of an order (#563)")
async def _(c):
    from dynamoxy import streams
    ev = {"Records": [{"eventID": "1", "eventName": "REMOVE", "eventSource": "aws:dynamodb", "eventSourceARN": "arn:aws:dynamodb:us-east-1:1:table/shop/stream/x", "dynamodb": {"Keys": {"pk": {"S": "C#1"}, "sk": {"S": "ORDER#9#LINE#1"}}, "StreamViewType": "KEYS_ONLY"}}]}
    return [x.model.__name__ for x in streams.changes(ev, Order, client=c)], [x.model.__name__ for x in streams.changes(ev, Order, Line, client=c)]
@claim("a collection's unknown index: ValueError with the indexes there are")
async def _(c): return await c.collection(Order, Line).scan(index="nope").all()
@claim("a refused save puts back what before_save changed: count 1 after the next one")
async def _(c):
    def h(x, _): x.credits += 1
    c.hooks.add("before_save", h, model=User); r, u = await loaded(c); n = u.credits
    with contextlib.suppress(dx.DynamoxyError): await r.save(u, condition=User.name == "nobody")
    await r.save(u); return (await r.get(K)).credits - n
@claim("an event hook is not called for its own calls")
async def _(c):
    n = [0]
    async def h(e):
        n[0] += 1
        if n[0] < 20:
            with contextlib.suppress(Exception): await c.model(User).update({"id": "none"}, User.logins.add(1))
    c.on("operation.failed", h) if hasattr(c, "on") else c.hooks.on("operation.failed", h)
    with contextlib.suppress(Exception): await c.model(User).update({"id": "none"}, User.logins.add(1))
    await asyncio.sleep(.2); return n[0]
class PlainPage(Model, table="pages"):
    id: Attr[str] = partition_key(); title: Attr[str] = field(default="t"); views: Attr[int] = field(default=0); title_key: Attr[str] = field(template="TITLE#{title}")
@claim("an instance whose item has no version yet: update, patch, delete, delete_many, tx are refused after another writer's save (#559)")
async def _(c):
    r = c.model(VUser); out = []
    for i, f in enumerate((lambda a: r.update(a, F("logins").add(1)), lambda a: r.patch(a, {"name": "x"}, fields=["name"]), lambda a: r.delete(a), lambda a: r.delete_many([a]), "tx")):
        await r.table.put({"id": f"o{i}", "name": "old"}); a, b = await r.get({"id": f"o{i}"}), await r.get({"id": f"o{i}"}); b.logins = 5; await r.save(b)
        try:
            if f == "tx":
                async with c.transaction() as t: t.update(a, F("logins").add(1))
            else: await f(a)
            out.append("went through")
        except dx.DynamoxyError as e: out.append(type(e).__name__)
    return out
@claim("update of an instance without a version whose item is gone: ItemNotFoundError")
async def _(c): r = c.model(VUser); await r.table.put({"id": "o"}); a = await r.get({"id": "o"}); await r.delete({"id": "o"}); return await r.update(a, F("logins").add(1))
@claim("an upsert of an older item: no wrong title_key; TITLE#Old")
async def _(c):
    from dynamoxy.testing import create_tables
    create_tables(c, PlainPage); r = c.model(PlainPage); await r.table.put({"id": "1", "title": "Old"}); await r.update(K, PlainPage.views.add(1), upsert=True); x = (await r.table.get(K)).get("title_key"); await r.rewrite(lambda y: y); return x, (await r.table.get(K)).get("title_key")
@claim("pydantic: a path into a field and append() are checked, and nothing is stored (#568, #573)")
async def _(c):
    from pydantic import Field, BeforeValidator
    from dynamoxy import PydanticModel, PartitionKey, attr
    from dynamoxy.testing import create_tables
    class Player(PydanticModel, table="players"):
        id: Annotated[str, PartitionKey()]; scores: list[Annotated[int, Field(ge=0)]] = [1]; limits: dict[str, Annotated[int, Field(ge=0)]] = {"a": 1}; tags: list[Annotated[str, BeforeValidator(str.strip)]] = ["t"]
    create_tables(c, Player); r = c.model(Player); await r.create(Player(id="1")); out = []
    for a in (lambda: attr(Player.scores)[0].set(-1), lambda: attr(Player.scores).append([-1]), lambda: F("scores").append([-1]), lambda: F("limits", "a").set(-1), lambda: attr(Player.tags).append([" x "])):
        try: await r.update(K, a()); out.append("ok")
        except dx.DynamoxyError as e: out.append(type(e).__name__)
    i = await r.table.get(K); return out, i["scores"], i["limits"], i["tags"]
@claim("an update by key reads nothing for a template of the key's fields and what it sets: 1 request (#546)")
async def _(c):
    class Ord2(Model, table="ords"):
        tenant: Attr[str] = partition_key(); oid: Attr[str] = sort_key(); status: Attr[str] = field(default="new"); by: Attr[str] = field(template="{tenant}#{status}")
    from dynamoxy.testing import create_tables
    create_tables(c, Ord2); r = c.model(Ord2); await r.create(Ord2(tenant="t", oid="1")); n = []
    async def mw(q, nx): n.append(q.operation); return await nx(q)
    c.use(mw); await r.update({"tenant": "t", "oid": "1"}, Ord2.status.set("paid")); m = list(n); return m, (await r.get({"tenant": "t", "oid": "1"})).by
async def main():
    for text, f in C:
        async with memory_client(tables=(User, VUser, Slug, Mail, Order, Line)) as c:
            try: r = await f(c)
            except Exception as e: r = err(e)
        print(f"{text}\n      -> {r}")
asyncio.run(main())
