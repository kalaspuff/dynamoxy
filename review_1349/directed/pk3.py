"""pickles of a masked instance (after_load) between versions: pk3.py write|read FILE"""
import sys, pickle, base64, json
from dc import *
class H(dynamoxy.Model, table="hooked"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str | None] = field(default=None); m: Attr[int] = field(default=0)
    label: Attr[str] = field(template="{note}#{m}")
    @dynamoxy.after_load
    def mask(self): self.note = "***"
async def main():
    kind, path = sys.argv[1:]
    async def fresh():
        net, c, us = client_for(H); await c.table("hooked").put({"id": "u1", "n": 0, "note": "real", "m": 0, "label": "real#0"}); return net, c, us
    if kind == "write":
        net, c, us = await fresh(); json.dump(base64.b64encode(pickle.dumps(await us.get_or_raise(H.id.eq("u1")))).decode(), open(path, "w")); return
    print("reader", os.path.dirname(dynamoxy.__file__)); b = base64.b64decode(json.load(open(path)))
    for name, act in {"update m": lambda us, u: us.update(u, H.m.add(1)), "update n": lambda us, u: us.update(u, H.n.add(1)), "patch m": lambda us, u: us.patch(u, {"m": 3}, fields=[H.m]), "changes": None}.items():
        net, c, us = await fresh(); u = pickle.loads(b)
        try: ch = [str(a.path) for a in dynamoxy.changes(u)]
        except Exception as e: ch = repr(e)
        r = await plain(act(us, u)) if act else "-"
        print(" ", name, "| changes()", ch, "|", r, "|", table(c, H), u.note)
asyncio.run(main())
