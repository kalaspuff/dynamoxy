"""Two tasks, nothing cut, no version: an answered set() leaves the value before it on the instance, and a save() undoes the set()."""
from common import *


async def main():
    client = testing.memory_client(tables=(User, Versioned))
    users = client.model(User)
    user = await users.create(User(id="u1"))
    gates = {}

    async def held_back(request, call_next):  # an answer that is on its way until its gate opens
        response = await call_next(request)
        gate = gates.pop(request.operation, None)
        if gate is not None:
            gate[0].set()
            await gate[1].wait()
        return response

    async def start(operation, call):
        """Starts a call that is applied, and gives what lets its answer through."""
        gates[operation] = gate = (asyncio.Event(), asyncio.Event())
        task = asyncio.create_task(outcome(call))
        await gate[0].wait()

        async def answer():
            gate[1].set()
            return await task

        return answer

    client.use(held_back)
    user.status = "paused"
    first = await start("PutItem", users.save(user))
    user.note = "older"
    print("save() of the other task ", await outcome(users.save(user)))
    second = await start("UpdateItem", users.update(user, User.note.set("newer")))
    print("save(), then set()       ", await first(), await second(), "| held", user.note)
    print("an update() of a third   ", await outcome(users.update(user, User.n.add(1))), "| held", user.note)
    print("save()                   ", await outcome(users.save(user)), "| stored", stored(client)["note"], "| wanted newer")


run(main)
