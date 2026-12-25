"""pickles of one version read by the other: pk.py write FILE | read FILE"""
import sys, pickle, uuid, datetime as dt
from dc import *
import base64, json
class V1(dynamoxy.Model, table="docs", entity="Doc"):
    id: Attr[str] = partition_key(); note: Attr[str|None] = field(default=None)
class Doc(dynamoxy.Model, table="docs", entity="Doc"):
    id: Attr[str] = partition_key(); note: Attr[str|None] = field(default=None)
    uid: Attr[uuid.UUID] = field(default_factory=uuid.uuid4, attribute_name="uu")
    seen: Attr[dt.datetime] = field(default_factory=lambda: dt.datetime.now(dt.UTC))
    n: Attr[int] = field(default=0)
    label: Attr[str] = field(template="L#{uid}#{note}")
ITEM = {"id": "u1", "_type": "Doc", "note": "a"}
async def make():
    net, c, docs = client_for(Doc); await c.table("docs").put(dict(ITEM)); return net, c, docs
async def main():
    kind, path = sys.argv[1:]
    out = {}
    if kind == "write":
        net, c, docs = await make(); d = await docs.get_or_raise(Doc.id.eq("u1"))
        out["plain"] = d
        e = await docs.get_or_raise(Doc.id.eq("u1")); e.note = "mine"; out["changed"] = e
        f = await docs.get_or_raise(Doc.id.eq("u1")); await do(net, docs.update(f, Doc.n.add(1)), "cancel-applied"); out["cut"] = f
        json.dump({k: base64.b64encode(pickle.dumps(v)).decode() for k, v in out.items()}, open(path, "w")); return
    print("reader", os.path.dirname(dynamoxy.__file__))
    raw = json.load(open(path))
    for k, b in raw.items():
        for name, act in {
            "save": lambda us, d: us.save(d), "put": lambda us, d: us.put(d),
            "update_n": lambda us, d: us.update(d, Doc.n.add(1)),
            "update_note": lambda us, d: us.update(d, Doc.note.set("new")),
            "patch_note": lambda us, d: us.patch(d, {"note": "new"}, fields=[Doc.note]),
            "tx": lambda us, d: tx(us, d),
            "upsert": lambda us, d: us.update(d, Doc.note.set("new"), upsert=True),
            "token": lambda us, d: us.update(d, Doc.note.set("new"), token="t"),
            "copy+save": lambda us, d: us.save(copy.deepcopy(d)),
            "delete": lambda us, d: us.delete(d),
        }.items():
            net, c, docs = await make(); d = pickle.loads(base64.b64decode(b))
            u0 = d.uid
            r = await plain(act(docs, d)); r2 = await plain(docs.save(d)) if name != "delete" else "-"
            t = table(c, Doc)
            ok = t is None or (t.get("uu") in (None, str(u0)) and t.get("label", "").startswith("L#") and (t.get("uu") is None or t["uu"] in t["label"]))
            print(f"{k:8}{name:12} {r[:120]} | then save {r2[:120]} | uid kept {d.uid == u0} type {type(d.uid).__name__} | consistent {ok} {t}")
async def tx(us, d):
    async with us.client.transaction() as t: t.update(d, Doc.note.set("new"))
asyncio.run(main())
