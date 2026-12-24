"""Timestamps whose UseCodec 0.9.1 ignored, in the table's key, an index key and a plain field.
old/bin/python stamps.py store PORT; new/bin/python stamps.py check PORT"""
import asyncio, os, sys
from datetime import datetime, timedelta, UTC
from typing import Annotated
import dynamoxy
from dynamoxy import Attr, Model, UseCodec, created_at, field, partition_key, sort_key, updated_at
from dynamoxy.codecs import DateTimeCodec
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test"); os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
Z = Annotated[datetime, UseCodec(DateTimeCodec("iso_z"))]
def models(kind, table, fmt):
    A = Z if kind == "kept" else datetime
    class Note(Model, table=table, datetime_format=fmt):
        user: Attr[str] = partition_key()
        sk: Attr[str] = sort_key(template="N#{made}")
        made: Attr[A] = created_at()
        changed: Attr[A] = updated_at()
        state: Attr[str] = field(default="open")
        by: Attr[str] = field(template="{state}#{made}")
        by_state = dynamoxy.GlobalIndex(partition_key=user, sort_key=by)
    return Note
def client(port): return dynamoxy.Client(region="us-east-1", endpoint_url=f"http://127.0.0.1:{port}")
FORMATS = ("iso", "epoch")
async def store(port):
    async with client(port) as c:
        for fmt in FORMATS:
            for use in ("removed", "kept"):
                Note = models("kept", f"stamps-{fmt}-{use}-{os.environ.get('RUN', '0')}", fmt)
                await c.create_tables(Note)
                for _ in range(3): await c.model(Note).create(Note(user="u")); await asyncio.sleep(1.1)
                print("stored", (await c.model(Note).table.scan().all())[0])
async def view(notes, Note, when):
    out = []
    for w in when:
        got = await notes.get(Note.user.eq("u"), Note.made.eq(w)); out.append(got is not None)
    idx = [n.made for n in await notes.query(Note.user.eq("u"), index=Note.by_state).all()]
    flt = len(await notes.scan().filter(Note.made <= max(when)).all())
    return {"get by key": out, "index in order": idx == sorted(idx) and len(idx), "filter": flt}
async def check(port):
    async with client(port) as c:
        for fmt in FORMATS:
            for use in ("removed", "kept"):
                Note = models(use, f"stamps-{fmt}-{use}-{os.environ.get('RUN', '0')}", fmt); notes = c.model(Note)
                all_ = await notes.scan(consistent=True).all(); when = [n.made for n in all_]
                print(fmt, use, "before", await view(notes, Note, when))
                n = all_[0]; n.state = "done"; await notes.save(n); await notes.update(all_[1], Note.state.set("done"))
                print("   save and update keep the count:", len(await notes.scan(consistent=True).all()))
                if use == "kept":
                    r = await notes.rewrite(lambda x: x, keep_updated_at=True)
                    print("   rewritten", r, await view(notes, Note, when))
                    for old in await notes.scan(consistent=True).all():
                        async with c.transaction() as tx:
                            tx.delete(old)
                            tx.create(old.copy(made=old.made))
                    print("   moved", len(await notes.scan(consistent=True).all()), await view(notes, Note, when), (await notes.table.scan().all())[0])
asyncio.run((store if sys.argv[1] == "store" else check)(int(sys.argv[2])))
