import asyncio, dynamoxy, warnings
from typing import Any
from dynamoxy import *
class Entry(Model, table="entries"):
    pk: Attr[str]=partition_key(template="ENTRY#{value}"); value: Attr[Any]; n: Attr[int]=field(default=0)
class Entry2(Model, table="entries"):
    pk: Attr[str]=partition_key(template=KeyTemplate("ENTRY#{value}",allow_separators=["value"])); value: Attr[Any]; n: Attr[int]=field(default=0)
async def refused_values(client: dynamoxy.Client, *models: type[Any]) -> None:
    for model in models:
        async for item in client.model(model).scan():
            try:
                dynamoxy.schema_of(model).validate(item)
            except dynamoxy.ValidationError as error:
                print("   refused:", model.__name__, item.primary_key(), [problem.path for problem in error.errors])
async def t(n,f):
    try: r=await f; print(n,"ok",str(r)[:80])
    except Exception as e: print(n,type(e).__name__,str(e)[:200])
async def main():
    c=dynamoxy.testing.memory_client(tables=(Entry,))
    await c.table("entries").put({"pk":"ENTRY#['a#b']","value":["a#b"],"n":1}); await c.table("entries").put({"pk":"ENTRY#['ab']","value":["ab"],"n":1})
    await refused_values(c,Entry)
    x=[i for i in await c.model(Entry).scan().all() if i.value==["a#b"]][0]
    await t("update",x.update(Entry.n.set(2))); await t("save",x.save()); await t("put",c.model(Entry).put(x)); await t("get by value",c.model(Entry).get(Entry.value.eq(["a#b"]))); await t("query",c.model(Entry).query(key={"pk":"ENTRY#['a#b']"}).all()); await t("delete",x.delete())
    e=Entry2(value=["a#b"]); await t("allowed",e.create(c)); await t("get",c.model(Entry2).get(Entry2.value.eq(["a#b"])))
    print("events",[k.value for k in dynamoxy.EventKind if k.value.startswith("cred")])
asyncio.run(main())
