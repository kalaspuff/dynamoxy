"""Six kinds of application code that could rely on the old answer of update(), which dropped what was assigned: what each does on both versions."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "findings"))
from common import *
import dynamoxy


async def main():
    def fresh(M=User):
        net, client, r = setup(M); return client, r

    async def show(n, text, fn):
        for M in (User, Versioned):
            client, r = fresh(M); a = await r.create(M(id="u1", note="stored", tags={"a"}))
            try: what = await fn(client, r, M, a)
            except (dynamoxy.DynamoxyError, ValueError) as e: what = f"{type(e).__name__}"
            print(f"{n} {text:62} {M.__name__:9} -> {what} | stored {({k: v for k, v in stored(client, M).items() if k in ('note', 'n', 'status', 'tags')})}")

    async def form(client, r, M, a):  # 1. a form's values are put on the instance for checking or showing, only some are written
        a.note, a.status = "from the form", "admin"           # status is not the user's to set
        await r.update(a, M.note.set(a.note))
        a.n = 1; await r.save(a)                                # a later save, of something else
        return a.status
    async def mask(client, r, M, a):  # 2. masked before it is shown, then counted, later saved
        a.note = "***"
        await r.update(a, M.n.add(1))
        shown = a.note
        await r.save(a)
        return shown
    async def scratch(client, r, M, a):  # 3. an optimistic value, then the atomic one
        a.n += 1
        await r.update(a, M.n.add(1))
        return a.n
    async def rollback(client, r, M, a):  # 4. update() as a cheap refresh
        a.note = "abandoned"
        await r.update(a, M.status.set("active"))
        return a.note
    async def both(client, r, M, a):  # 5. assign locally and send the same change
        a.tags.add("b"); a.note = "new"
        await r.update(a, M.tags.add({"b"}), M.note.set("new"))
        return sorted(a.tags)
    async def response(client, r, M, a):  # 6. the instance is the response: after a failed validation it is updated and returned
        a.note = "invalid"
        await r.update(a, M.n.add(1))
        return a.note
    async def other_member(client, r, M, a):  # 3b. another element than the one assigned
        a.tags.add("x")
        await r.update(a, M.tags.add({"b"}))
        return sorted(a.tags)

    for n, t, f in ((1, "assign unchecked fields, update() the allowed one, save() later", form), (2, "mask a field to show it, count, save() later", mask),
                    ("3a", "count on the instance, then add()", scratch), ("3b", "add a tag on the instance, add() another", other_member), (4, "update() to get the stored values back", rollback),
                    (5, "the same change on the instance and in the table", both), (6, "return the instance as the stored state", response)):
        await show(n, t, f)

run(main)
