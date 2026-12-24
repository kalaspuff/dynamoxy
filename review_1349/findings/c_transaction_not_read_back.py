"""One task: a transaction's set() is answered, its read back fails, and after another update() a save() undoes it."""
from common import *


async def main():
    net, client, users = setup(User)
    user = await users.create(User(id="u1"))
    user.note = "mine"
    net.reads = ["fail"]
    async with client.transaction() as tx:
        tx.update(user, User.note.set("later"))
    print("commit answered, stored", stored(client)["note"], "| save():", await outcome(users.save(user)))
    print("update()", await outcome(users.update(user, User.n.add(1))), "| held", user.note)
    print("save()", await outcome(users.save(user)), "| stored", stored(client)["note"], "| wanted later")


run(main)
