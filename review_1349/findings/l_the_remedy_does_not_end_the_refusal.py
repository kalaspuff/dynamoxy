"""One task, no cut call: a conflict that was settled as the guide says still refuses save(), and blames another field."""
from common import *


async def main():
    for remedy in ("update()", "patch()", "by hand", "none"):
        for other in (True, False):
            net, client, users = setup(User)
            await users.create(User(id="u1"))
            user = await users.get_or_raise(User.id.eq("u1"))
            user.note = "mine"
            if other:
                user.status = "paused"  # nobody else writes it
            await users.update({"id": "u1"}, User.note.set("theirs"))  # another writer
            await users.update(user, User.n.add(1))  # the instance learns of it
            if remedy == "update()":
                await users.update(user, User.note.set("mine, again"))
            elif remedy == "patch()":
                await users.patch(user, {"note": "mine, again"}, fields=[User.note])
            elif remedy == "by hand":
                user.note = "theirs"
            changes = [str(a.path) for a in dynamoxy.changes(user)]
            try:
                await users.save(user)
                how = "answered"
            except dynamoxy.DynamoxyError as error:
                how = f"{type(error).__name__}: {str(error)[:112]}"
            item = stored(client)
            print(f"{remedy:8} other unsaved change: {other!s:5} changes() {changes} -> save() {how} | stored {item['note']!r}, {item['status']}")


run(main)
