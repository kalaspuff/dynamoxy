"""One task, no version: an instance keeps every cut update for good, each with those before it, although later updates were answered."""
import gc, tracemalloc
from common import *


async def main():
    for model in (User, Versioned):
        for refresh in (False, True):
            net, client, users = setup(model)
            user = await users.create(model(id="u1"))
            tracemalloc.start()
            sizes = []
            for i in range(1, 6001):
                net.clear()
                await cut(net, users.update(user, model.n.add(1)), "cancel-unsent")
                await users.update(user, model.status.set(str(i)))
                if refresh:
                    await users.refresh(user)
                if i % 2000 == 0:
                    gc.collect()
                    sizes.append(tracemalloc.get_traced_memory()[0] // 1024)
            tracemalloc.stop()
            print(f"{model.__name__:9} {'refresh() each time' if refresh else 'never refreshed':20} KiB after 2,000, 4,000 and 6,000 cut updates: {sizes}")


run(main)
