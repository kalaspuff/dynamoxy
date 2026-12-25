"""What a pickle of 0.10.0 does on this version, and the other way round: a default that each read makes anew, which the item lacks.

Run `write FILE` with one version and `read FILE` with the other."""
import sys, pickle, uuid, base64, json
import os; sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "directed"))
from dc import *
class Doc(dynamoxy.Model, table="docs"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0)
    uid: Attr[uuid.UUID] = field(default_factory=uuid.uuid4)
class Aged(dynamoxy.Model, table="aged"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0)
    uid: Attr[str] = field(default_factory=lambda: uuid.uuid4().hex)
async def main():
    kind, path = sys.argv[1:]; out = {}
    if kind == "read": print("reader", os.path.dirname(dynamoxy.__file__)); raw = json.load(open(path))
    for M in (Doc, Aged):
        net, c, docs = client_for(M); await c.table(M.__name__.lower() + ("s" if M is Doc else "")).put({"id": "u1"})
        if kind == "write":
            out[M.__name__] = base64.b64encode(pickle.dumps(await docs.get_or_raise(M.id.eq("u1")))).decode(); continue
        d = pickle.loads(base64.b64decode(raw[M.__name__]))
        await docs.save(await docs.get_or_raise(M.id.eq("u1")))   # another worker stores the item with its own uid
        r = await plain(docs.update(d, M.n.add(1))); s = await plain(docs.save(d))
        print(M.__name__, "update", r, "| save", s, "| uid as stored", str(d.uid) == table(c, M).get("uid"))
    if kind == "write": json.dump(out, open(path, "w"))
asyncio.run(main())
