"""One task, one cut: save() cut, the value set back, update() of another field answered: the instance shows the cut value."""
from common import *


async def main():
    for model in (User, Versioned):
        net, client, users = setup(model)
        user = await users.create(model(id="u1"))
        user.status = "paused"
        await cut(net, users.save(user))
        user.status = "active"
        how = await outcome(users.update(user, model.n.add(1)))
        held = user.status
        await users.save(user)
        print(f"{model.__name__:9} update() {how}, held {held}; after save() stored {stored(client, model)['status']}, wanted active")


run(main)
