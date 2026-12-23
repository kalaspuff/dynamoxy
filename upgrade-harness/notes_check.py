"""runs what the notes show against main's wheel (memory backend)"""
import asyncio,re,sys,warnings; warnings.simplefilter("error"); sys.path.insert(0,"/tmp/up/h")
from typing import Any; import dynamoxy, enum, pickle; from dynamoxy import testing, Attr, Model, field, partition_key, sort_key, GlobalIndex, PydanticModel
from typing import Annotated
class S(enum.StrEnum): PAID="paid"
class User(Model,table="users"):
    user_id: Attr[str]=partition_key(); tenant: Attr[str]=field(default="t"); email: Attr[str]=field(default="e"); email_key: Attr[str]=field(template="{tenant}#{email}",unique=True)
class Order(Model,table="orders"):
    pk: Attr[str]=partition_key(template="C#{customer_id}"); sk: Attr[str]=sort_key(template="ORDER#{order_id}"); customer_id: Attr[str]; order_id: Attr[str]; status: Attr[S]=field(default=S.PAID)
    by_status=GlobalIndex(partition_key=status)
class Allowed(Model,table="orders2"):
    pk: Attr[str]=partition_key(template=dynamoxy.KeyTemplate("ORDER#{order_id}", allow_separators=["order_id"])); order_id: Attr[str]
class Account(PydanticModel,table="accounts"): account_id: Annotated[str,dynamoxy.PartitionKey()]
src=re.search(r"```python\n(async def refused.*?)```",open("/tmp/up/notes.md").read(),re.S)[1]; exec(src)
async def main():
    client=testing.memory_client(); await client.create_tables(User,Order,Account,Allowed); PAID=S.PAID
    await User.create(client,user_id="u1"); await Order.create(client,customer_id="c1",order_id="o1"); await Allowed.create(client,order_id="2019#17"); await Account(account_id="a1").create(client)
    t=client.table("orders"); i=(await t.scan().all())[0]; await t.put({**i,"sk":"ORDER#2019#17","order_id":"2019#17"})
    users,accounts=client.model(User),client.model(Account)
    assert await User.get(client,User.user_id.eq("u1")); assert len(await Order.query(client,Order.customer_id.eq("c1")).all())==2
    assert len(await Order.query(client,Order.status.eq(PAID),index=Order.by_status).all())==2
    assert len(await users.batch_get([User.user_id.eq(i) for i in ("u1","u2")]))==1
    print(User.key(User.user_id.eq("u1")),await client.transact_get(dynamoxy.Get(User,User.user_id.eq("u1"))) and "Get ok")
    assert await accounts.get(dynamoxy.attr(Account.account_id).eq("a1")); assert await users.get({"user_id":"u1"})
    await refused_values(client,User,Order,Account,Allowed)
    x=[o for o in await Order.query(client,Order.customer_id.eq("c1")).all() if "#" in o.order_id][0]
    await x.update(Order.status.set(PAID)); 
    for n,f in {"save":x.save,"get":lambda:Order.get(client,Order.customer_id.eq("c1"),Order.order_id.eq("2019#17"))}.items():
        try: await f(); print(n,"no error!")
        except dynamoxy.ValidationError as e: print(n,"refused as said")
    await x.delete()
    x=User(user_id="n"); x2=pickle.loads(pickle.dumps(await User.create(client,user_id="n2",email="z")))
    from dynamoxy import F
    pt=client.table("orders"); print(len(await pt.scan().filter(F("order_id").begins_with("o")).all()),"by dict-level filter")
    for f in (lambda:Order.query(client,Order.customer_id.eq("c1")).limit(0),lambda:Order.query(client,Order.customer_id.eq("c1")).page_size(0)):
        try: f(); print("no error")
        except ValueError as e: print("limit/page_size:",type(e).__name__)
    await client.close()
asyncio.run(main())
