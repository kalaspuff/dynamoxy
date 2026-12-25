"""Codecs with a nonce, values without __eq__, projections, epoch times, hooks: an update beside each, then a save."""
from dc import *
import datetime as dt, base64
from decimal import Decimal
from dynamoxy.codecs import Codec, StrCodec
class Nonce(StrCodec):
    """encrypts: another text each time"""
    def encode(self, value): return base64.b64encode(os.urandom(4) + value.encode()).decode()
    def decode(self, value): return base64.b64decode(value)[4:].decode()
class Point:
    def __init__(self, x): self.x = x
class PointCodec(Codec[Point]):
    def encode(self, value): return str(value.x)
    def decode(self, value): return Point(int(value))
class PointNonce(PointCodec):
    def encode(self, value): return f"{value.x}:{os.urandom(3).hex()}"
    def decode(self, value): return Point(int(value.split(":")[0]))
class Lower(StrCodec):
    def encode(self, value): return value.lower()
class Odd(dynamoxy.Model, table="odds"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0)
    secret: Attr[str] = field(default="s", codec=Nonce())
    p: Attr[Point] = field(default_factory=lambda: Point(1), codec=PointCodec())
    low: Attr[str] = field(default="low", codec=Lower())
    ex: Attr[dt.datetime | None] = dynamoxy.ttl(default=None)
    price: Attr[Decimal] = field(default=Decimal("1.50"))
    ratio: Attr[float] = field(default=0.1)
class OddN(dynamoxy.Model, table="oddn"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); p: Attr[Point] = field(default_factory=lambda: Point(1), codec=PointNonce())
async def go(M, assign=None, foreign=None, plan=None):
    net, c, us = client_for(M); await us.create(M(id="u1")); u = await us.get_or_raise(M.id.eq("u1"))
    if plan: await do(net, us.update(u, M.n.add(100)), plan)
    if assign: assign(u)
    if foreign: await us.update({"id": "u1"}, *foreign)
    r = [await plain(us.update(u, M.n.add(1)))]; r.append([str(a.path) for a in dynamoxy.changes(u)]); r.append(await plain(us.save(u)))
    d = await us.get_or_raise(M.id.eq("u1")); r.append(show(d, "n") + (f" secret={d.secret} low={d.low} ex={d.ex} price={d.price} ratio={d.ratio}" if M is Odd else "") + f" p={d.p.x}"); return r
def add(name, *a, **k):
    async def f(): return await go(*a, **k)
    f.__name__ = name; CASES.append(f)
T = dt.datetime(2026, 1, 1, 0, 0, 0, 123456, tzinfo=dt.UTC)
add("nothing", Odd); add("nothing_nonce_noeq", OddN)
add("foreign_secret", Odd, None, [Odd.secret.set("theirs")])
add("foreign_p", Odd, None, [Odd.p.set(Point(7))])
add("foreign_p_nonce", OddN, None, [OddN.p.set(Point(7))])
add("foreign_p_nonce_cut", OddN, None, [OddN.p.set(Point(7))], "cancel-applied")
add("cut_nonce", OddN, None, None, "cancel-applied")
add("assign_secret", Odd, lambda u: setattr(u, "secret", "mine"))
add("assign_secret_foreign_same", Odd, lambda u: setattr(u, "secret", "mine"), [Odd.secret.set("mine")])
add("assign_low", Odd, lambda u: setattr(u, "low", "LOW"))
add("assign_ex", Odd, lambda u: setattr(u, "ex", T))
add("assign_price", Odd, lambda u: setattr(u, "price", Decimal("1.5")), [Odd.price.set(Decimal("2"))])
add("assign_ratio", Odd, lambda u: setattr(u, "ratio", 0.1 + 0.2))
add("inplace_p", Odd, lambda u: setattr(u.p, "x", 5))
add("inplace_p_cut", Odd, lambda u: setattr(u.p, "x", 5), None, "cancel-applied")
class H(dynamoxy.Model, table="hooked"):
    id: Attr[str] = partition_key(); n: Attr[int] = field(default=0); note: Attr[str | None] = field(default=None); st: Attr[str] = field(default="a")
@case
async def after_load_masks():
    net, c, us = client_for(H)
    @c.on("after_load", H) if hasattr(c, "on") else (lambda f: f)
    def mask(h, *a): h.note = "***"
    await us.create(H(id="u1", note="real")); u = await us.get_or_raise(H.id.eq("u1")); s = u.note
    await us.update({"id": "u1"}, H.note.set("theirs"))
    r = await plain(us.update(u, H.n.add(1))); return s, r, u.note, await plain(us.save(u)), table(c, H)
async def part(assign, foreign, M=H):
    net, c, us = client_for(M); await us.create(M(id="u1", note="a"))
    (u,) = await us.scan().project(M.note, as_model=True).all()
    if assign: u.note = "mine"; u.st = "mine"
    if foreign: await us.update({"id": "u1"}, M.note.set("theirs"), M.st.set("theirs"))
    r = [await plain(us.update(u, M.n.add(1))), u.note, u.st if hasattr(u, "st") else "unset", [str(a.path) for a in dynamoxy.changes(u)]]
    r.append((await plain(us.save(u)))[:90]); return r, table(c, M)
for a in (0, 1):
    for b in (0, 1):
        async def f(a=a, b=b): return await part(a, b)
        f.__name__ = f"projection_{a}{b}"; CASES.append(f)
run()
