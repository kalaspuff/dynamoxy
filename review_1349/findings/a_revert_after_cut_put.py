"""One task, two cuts: save() cut, update() cut, the value set back, save() answered: the value set back is not stored."""
from common import *


async def main():
    for model in (User, Versioned):
        net, client, users = setup(model)
        user = await users.create(model(id="u1"))
        user.status = "paused"
        await cut(net, users.save(user))
        await cut(net, users.update(user, model.n.add(1)))
        user.status = "active"
        how = await outcome(users.save(user))
        print(f"{model.__name__:9} save() {how}: stored {stored(client, model)['status']}, held {user.status}, wanted active")


run(main)
