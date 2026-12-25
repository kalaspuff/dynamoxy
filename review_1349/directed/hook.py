from dc import *
class H(dynamoxy.Model, table="hooked"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str | None] = field(default=None); tags: Attr[list[str]] = field(default_factory=list)
    @dynamoxy.after_load
    def mask(self): self.note = "***"; self.tags.append("seen")
async def run1(foreign, own, cutp, cp):
    net, c, us = client_for(H)
    await us.create(H(id="u1", note="real")); u = await us.get_or_raise(H.id.eq("u1"))
    if cp: u = pickle.loads(pickle.dumps(copy.deepcopy(u)))
    if cutp: await do(net, us.update(u, H.n.add(10)), "cancel-applied")
    if foreign: await us.update({"id": "u1"}, H.note.set("theirs"))
    if own: u.note = "own"
    r = await plain(us.update(u, H.n.add(1))); ch = [str(a.path) for a in dynamoxy.changes(u)]
    return r, u.note, u.tags, ch, (await plain(us.save(u)))[:100], table(c, H)
import itertools
for t in itertools.product((0, 1), repeat=4):
    async def f(t=t): return await run1(*t)
    f.__name__ = "hook_%d%d%d%d" % t; CASES.append(f)
run()
