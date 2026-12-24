"""One task, two cuts, also with a version(): update(set) cut, save() cut, the value set back, save() answered: not stored."""
from common import *


async def main():
    for model in (User, Versioned):
        net, client, users = setup(model)
        user = await users.create(model(id="u1", note="first"))
        await cut(net, users.update(user, model.note.set("second")))
        user.note = "third"
        await cut(net, users.save(user))
        user.note = "first"
        how = await outcome(users.save(user))
        print(f"{model.__name__:9} save() {how}: stored {stored(client, model)['note']}, held {user.note}, wanted first")


run(main)
