"""What one instance keeps over many updates, cut calls and hooks: the size of its state, and of the process."""
import sys, os, gc, tracemalloc, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "findings"))
from common import *

N = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000


def deep(state):
    """How many objects hang on the state, not counting the repository."""
    seen, todo = set(), [state]
    while todo:
        o = todo.pop()
        if id(o) in seen or isinstance(o, (type, dynamoxy.Repository, dynamoxy.Client)) or callable(o) and not hasattr(o, "__closure__"): continue
        seen.add(id(o))
        if hasattr(o, "gi_frame") or type(o).__module__ in ("builtins",) and isinstance(o, (str, int, float, bytes)): continue
        if type(o).__name__ in ("module",): continue
        todo.extend(r for r in gc.get_referents(o) if type(r).__name__ in ("_WritePlan", "_Basis", "_Plan", "dict", "list", "tuple", "ModelState", "User", "Versioned") and len(seen) < 200_000)
    return len(seen)


async def main():
    for model in (User, Versioned):
        for what in ("update", "update with a change on top", "update and a cut one now and then", "save", "tx.update", "two tasks"):
            net, client, users = setup(model)
            user = await users.create(model(id="u1"))
            state = users.schema.state(user)
            net.sent.clear()
            sizes = []
            tracemalloc.start()
            start = time.perf_counter()
            steps = N // 10 if what != "update" else N
            for i in range(steps):
                net.sent.clear()
                if what == "update": await users.update(user, model.n.add(1))
                elif what == "update with a change on top":
                    user.note = f"x{i}"; await users.update(user, model.n.add(1))
                elif what == "update and a cut one now and then":
                    if i % 3 == 0:
                        net.plans = ["cancel-unsent"]
                        try: await users.update(user, model.n.add(1))
                        except asyncio.CancelledError: pass
                        net.plans = []
                    try: await users.update(user, model.status.set(str(i)))
                    except dynamoxy.DynamoxyError: await users.refresh(user)
                elif what == "save": user.n = i; await users.save(user)
                elif what == "tx.update":
                    async with client.transaction() as tx: tx.update(user, model.n.add(1))
                else:
                    await asyncio.gather(users.update(user, model.n.add(1)), users.update(user, model.status.set(str(i))), return_exceptions=True)
                    if state.behind: await users.refresh(user)
                if i in (steps // 4, steps - 1):
                    gc.collect(); sizes.append((tracemalloc.get_traced_memory()[0] // 1024, deep(state), len(state.pending or ())))
            tracemalloc.stop()
            print(f"{model.__name__:9} {what:35} {steps:7} times {1e6*(time.perf_counter()-start)/steps:6.0f} µs  after a quarter and the end (KiB, objects, pending): {sizes}")


run(main)
