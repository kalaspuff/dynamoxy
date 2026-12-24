"""One task: save() cut, update() cut, update() again and answered: the instance lacks it, and the next save() undoes it."""
from common import *


async def main():
    for model in (User, Versioned):
        net, client, users = setup(model)
        user = await users.create(model(id="u1"))
        user.tags = {"a"}
        await cut(net, users.save(user))
        await cut(net, users.update(user, model.tags.add({"b"})))
        how = await outcome(users.update(user, model.tags.add({"b"})))
        print(f"{model.__name__:9} update() {how}: stored {sorted(stored(client, model)['tags'])}, held {sorted(user.tags)}")
        how = await outcome(users.save(user))
        print(f"{model.__name__:9} save()   {how}: stored {sorted(stored(client, model)['tags'])}, wanted ['a', 'b']")


run(main)
