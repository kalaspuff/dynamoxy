"""Two tasks, nothing cut: the answer of a save() comes after those of newer updates, and the next save() undoes one of them."""
from common import *


async def main():
    for model in (User, Versioned):
        for kind in ("save", "tx.save", "put"):
            client = testing.memory_client(tables=(User, Versioned))
            users = client.model(model)
            user = await users.create(model(id="u1"))
            gates = {}

            async def slow(request, call_next):  # an answer that is on its way until its gate opens
                response = await call_next(request)
                gate = gates.pop(request.operation, None)
                if gate is not None:
                    gate[0].set()
                    await gate[1].wait()
                return response

            def hold(operation):
                gates[operation] = (asyncio.Event(), asyncio.Event())
                return gates[operation]

            async def write():
                if kind == "tx.save":
                    async with client.transaction() as tx:
                        tx.save(user)
                else:
                    await getattr(users, kind)(user)

            client.use(slow)
            user.status = "paused"
            applied, answer = hold("TransactWriteItems" if kind == "tx.save" else "PutItem")
            first = asyncio.create_task(write())
            await applied.wait()  # stored, and not answered yet
            how = [await outcome(users.update(user, model.note.set("kept")))]
            applied2, answer2 = hold("UpdateItem")
            third = asyncio.create_task(outcome(users.update(user, model.n.add(1))))
            await asyncio.wait([third, asyncio.create_task(applied2.wait())], return_when=asyncio.FIRST_COMPLETED)
            answer.set()
            await first
            answer2.set()
            how.append(await third)
            held = user.note
            how.append(await outcome(users.save(user)))
            print(f"{model.__name__:9} {kind:7} update, update, save: {how}: held {held!r}, stored {stored(client, model).get('note')!r}, wanted 'kept'")


run(main)
