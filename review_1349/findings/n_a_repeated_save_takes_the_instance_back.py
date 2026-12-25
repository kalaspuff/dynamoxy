"""With a version(), one cut call, two tasks, no request that arrives late: the answer of a repeated save() takes the instance
back to the item that its first attempt left, over the newer one of another task's answered update(). The next put() stores that.

Found by orders.py: --model versioned --only add+save,token+put --cuts 2 --trace 0.0.0.0.0.1.0.2.2.2.2.2.0.0.0.0"""
from common import *


async def go(name, change, model, after):
    net, client, users = setup(model)
    user = await users.create(model(id="u1"))
    user.status = "paused"
    await cut(net, users.save(user), "cancel-applied")  # applied, and its answer is lost

    refused, go_on = asyncio.Event(), asyncio.Event()

    async def held_back(request, call_next):
        if asyncio.current_task() is not again:
            return await call_next(request)
        try:
            return await call_next(request)
        finally:  # its condition fails, as the first attempt is stored; this answer is on its way for a while
            refused.set()
            await go_on.wait()

    client.use(held_back)
    again = asyncio.create_task(outcome(users.save(user)))
    await refused.wait()
    other = await outcome(change(users, user, model))
    held = user.n
    go_on.set()
    repeated = await again
    back = user.n
    user.note = "x"
    last = await outcome(getattr(users, after)(user))
    print(f"{model.__name__:9} {name:14} {other}, held n={held} | repeated save() {repeated}, holds n={back} | {after}() {last}, stored n={stored(client, model)['n']}, wanted 10")


async def main():
    for model in (Versioned, User):
        for after in ("put", "save"):
            await go("update()", lambda users, user, m: users.update(user, m.n.add(10)), model, after)
            await go("update(token=)", lambda users, user, m: users.update(user, m.n.add(10), token="t"), model, after)


run(main)
