"""One task: an instance that was made here; create() cut, update() cut; a field emptied since is not stored."""
from common import *


async def main():
    for model in (User, Versioned):
        net, client, users = setup(model)
        user = model(id="u1", tags={"a"}, note="x")
        await cut(net, users.create(user))
        await cut(net, users.update(user, model.status.set("paused")))
        user.tags, user.note = set(), None
        how = await outcome(users.save(user))
        item = stored(client, model)
        print(f"{model.__name__:9} save() {how}: stored tags {item.get('tags')} note {item.get('note')}, wanted none of them")


run(main)
