"""Models of every kind 0.8.1 supports, source compatible with 0.8.1 and main."""
from __future__ import annotations
import enum, json, uuid
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal, TypedDict
import dynamoxy as dx
from dynamoxy import Attr, Document, GlobalIndex, LocalIndex, Model, Projection, PydanticModel, created_at, field, partition_key, sort_key, ttl, updated_at, version
from dynamoxy.codecs import AnyCodec, Codec, DateTimeCodec, JsonCodec
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, RootModel, computed_field

class Color(enum.StrEnum): RED="red"; BLUE="blue"
class Level(enum.IntEnum): LOW=1; HIGH=10
class Mixed(enum.Enum): A="a"; B="b"
class TD(TypedDict): x: int; y: str

class Csv(Codec[list[str]]):
    dynamo_type="S"
    def validate(self, value):
        if not isinstance(value, list): raise ValueError("expected list")
        return value
    def encode(self, value): return ",".join(value)
    def decode(self, value): return value.split(",") if value else []

class Inner(Document):
    n: Attr[int]
    d: Attr[Decimal | None] = field(default=None)
    when: Attr[datetime | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)
class Outer(Document):
    inner: Attr[Inner]
    many: Attr[list[Inner]] = field(default_factory=list)
    by: Attr[dict[str, Inner]] = field(default_factory=dict)

class All(Model, table="all"):
    pk: Attr[str] = partition_key()
    sk: Attr[int] = sort_key()
    s: Attr[str] = field(default="")
    i: Attr[int] = field(default=0)
    f: Attr[float] = field(default=0.0)
    dec: Attr[Decimal] = field(default=Decimal(0))
    b: Attr[bool] = field(default=False)
    by: Attr[bytes] = field(default=b"")
    dt: Attr[datetime | None] = field(default=None)
    dtz: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("iso_z"))
    dte: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("epoch"))
    dtm: Attr[datetime | None] = field(default=None, codec=DateTimeCodec("epoch_ms"))
    day: Attr[date | None] = field(default=None)
    td: Attr[timedelta | None] = field(default=None)
    uid: Attr[uuid.UUID | None] = field(default=None)
    color: Attr[Color | None] = field(default=None)
    level: Attr[Level | None] = field(default=None)
    mixed: Attr[Mixed | None] = field(default=None)
    lit: Attr[Literal["a", 2, None]] = field(default=None)
    any_: Attr[Any] = field(default="-", attribute_name="anything")
    fany: Attr[Any] = field(default="-", codec=AnyCodec(numbers="float"))
    js: Attr[dx.JsonValue] = field(default=None)
    jc: Attr[dict[str, Any] | None] = field(default=None, codec=JsonCodec())
    csv: Attr[list[str] | None] = field(default=None, codec=Csv())
    ls: Attr[list[str]] = field(default_factory=list)
    lf: Attr[list[float]] = field(default_factory=list)
    lo: Attr[list[int | None]] = field(default_factory=list)
    ldt: Attr[list[datetime]] = field(default_factory=list)
    tup: Attr[tuple[int, ...]] = field(default=())
    ss: Attr[set[str]] = field(default_factory=set)
    si: Attr[set[int]] = field(default_factory=set)
    sd: Attr[set[Decimal]] = field(default_factory=set)
    sb: Attr[frozenset[bytes]] = field(default=frozenset())
    su: Attr[set[uuid.UUID]] = field(default_factory=set)
    sday: Attr[set[date]] = field(default_factory=set)
    m: Attr[dict[str, int]] = field(default_factory=dict)
    ma: Attr[dict[str, Any]] = field(default_factory=dict)
    mm: Attr[dict[str, dict[str, list[Decimal]]]] = field(default_factory=dict)
    un: Attr[str | int | Decimal | None] = field(default=None)
    tdict: Attr[TD | None] = field(default=None)
    doc: Attr[Outer | None] = field(default=None)
    note: Attr[str | None] = field(default=None, attribute_name="n0te")
    req: Attr[str] = field(default="r", max_length=100, immutable=True)
    ca: Attr[datetime] = created_at()
    ua: Attr[datetime] = updated_at()
    ver: Attr[str] = version()
    exp: Attr[datetime | None] = ttl(default=None)
    by_s = GlobalIndex(partition_key="req", sort_key="sk")
    by_i = LocalIndex(sort_key="i", projection=Projection.keys_only())

class Z(Model, table="z", datetime_format="iso_z"):
    at: Attr[datetime] = partition_key()
    sk: Attr[bytes] = sort_key()
    other: Attr[datetime | None] = field(default=None)
    ldt: Attr[list[datetime]] = field(default_factory=list)
    note: Attr[str | None] = field(default=None)
    ua: Attr[datetime] = updated_at()
class E(Model, table="e", datetime_format="epoch_ms", write_ids=False):
    at: Attr[datetime] = partition_key()
    sk: Attr[Decimal] = sort_key()
    note: Attr[str | None] = field(default=None)
    ca: Attr[datetime] = created_at()
    ua: Attr[datetime] = updated_at(format="epoch")
class K(Model, table="k"):
    u: Attr[uuid.UUID] = partition_key(attribute_name="PK")
    d: Attr[date] = sort_key(attribute_name="SK")
    note: Attr[str | None] = field(default=None)
    exp: Attr[datetime] = ttl(default_factory=lambda: datetime(2030,1,1,12,0,0,tzinfo=UTC))

class U(Model, table="u"):
    uid: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    num: Attr[int | None] = field(unique=True, default=None)
    dec: Attr[Decimal | None] = field(unique=True, default=None)
    raw: Attr[bytes | None] = field(unique=True, default=None)
    day: Attr[datetime | None] = field(unique=True, default=None)
    tenant: Attr[str] = field(default="t")
    combo: Attr[str] = field(template="C#{tenant}#{email}", unique=True)
    note: Attr[str | None] = field(default=None)
    ver: Attr[str] = version()
class U2(Model, table="u2"):
    a: Attr[str] = partition_key()
    b: Attr[int] = sort_key()
    email: Attr[str | None] = field(unique=True, default=None, attribute_name="mail")
    note: Attr[str | None] = field(default=None)

class Cust(Model, table="app", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{cid}")
    sk: Attr[str] = sort_key(template="PROFILE")
    cid: Attr[str]
    email: Attr[str | None] = field(default=None, unique=True)
    note: Attr[str | None] = field(default=None)
class Ord(Model, table="app", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{cid}")
    sk: Attr[str] = sort_key(template="ORDER#{placed:%Y-%m}#{oid:06d}")
    cid: Attr[str]
    oid: Attr[int]
    placed: Attr[datetime]
    status: Attr[Color | None] = field(default=None)
    amount: Attr[Decimal] = field(default=Decimal("1.50"))
    g1: Attr[str] = field(template="STATUS#{status}")
    g2: Attr[str] = field(template="{placed}|{amount}")
    note: Attr[str | None] = field(default=None)
    ver: Attr[str] = version()
    by_status = GlobalIndex("gsi1", partition_key=g1, sort_key=g2)
class Typed(Model, table="app", entity="Typed", type_attribute="kind"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    note: Attr[str | None] = field(default=None)
class Round(Model, table="plans", entity=dx.SortKeyPrefix("round#")):
    pid: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    number: Attr[int] = field(default=0)
    note: Attr[str | None] = field(default=None)
class RoundLine(Model, table="plans", entity=dx.SortKeyPrefix("round#line#")):
    pid: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    note: Attr[str | None] = field(default=None)
class Plan(Model, table="plans", entity=dx.FieldValue("rtype", "plan")):
    pid: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    rtype: Attr[str] = field(template="plan")
    note: Attr[str | None] = field(default=None)
    by_type = GlobalIndex("by-type", partition_key=rtype, sort_key=sk)
class Rest(Model, table="plans"):
    pid: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    note: Attr[str | None] = field(default=None)

class Addr(BaseModel):
    street: str
    at: datetime | None = None
    zips: list[int] = []
    tags: set[str] = set()
class Free(BaseModel):
    model_config = ConfigDict(extra="allow")
    a: int = 0
class Tags(RootModel[list[str]]): pass
class P(PydanticModel, table="p"):
    pid: Annotated[str, dx.PartitionKey()]
    sk: Annotated[str, dx.SortKey(template="V#{num:04d}")] = ""
    num: int = 0
    handle: Annotated[str, dx.Unique()]
    ali: str = Field(default="x", alias="ALI")
    stored: Annotated[int, dx.AttributeName("stored-as")] = 3
    addr: Addr | None = None
    addrs: dict[str, Addr] = {}
    free: Free | None = None
    tags: Tags | None = None
    credit: Decimal = Decimal(0)
    fs: frozenset[int] = frozenset()
    color: Color | None = None
    js: Annotated[dict[str, Any] | None, dx.UseCodec(JsonCodec())] = None
    anyv: Any = "-"
    note: str | None = None
    ca: Annotated[datetime | None, dx.CreatedAt("iso_z")] = None
    ua: Annotated[datetime | None, dx.UpdatedAt()] = None
    ver: Annotated[str | None, dx.Version()] = None
    exp: Annotated[datetime | None, dx.TTL()] = None
    der: Annotated[str | None, dx.Template("{handle}!{color}")] = None
    by_handle = GlobalIndex(partition_key="handle")
class PX(PydanticModel, table="px"):
    model_config = ConfigDict(extra="allow", validate_assignment=True, use_enum_values=True)
    pid: Annotated[str, dx.PartitionKey()]
    color: Color = Color.RED
    free: Free | None = None
    note: str | None = None

MODELS=[All,Z,E,K,U,U2,Cust,Ord,Typed,Round,RoundLine,Plan,Rest,P,PX]
T=datetime(2026,1,2,3,4,5,678901,tzinfo=UTC)
UU=uuid.UUID("12345678-1234-5678-1234-567812345678")
N=lambda **k: k
def a(n, **k): return (All, dict(pk="a", sk=n, **k))
SAMPLES={
 "all_min": a(1),
 "scalars": a(2,s="héllo ☃ \x00\U0001F600",i=-5,f=1.5,dec=Decimal("1.50"),b=True,by=b"\x00\xff"),
 "datetimes": a(3,dt=T,dtz=T,dte=T,dtm=T,day=date(2026,2,28),td=timedelta(days=-1,microseconds=1),ldt=[T,T.astimezone(timezone(timedelta(hours=5,minutes=30)))],exp=T.replace(year=2032)),
 "dates_low": a(4,dt=datetime(1,1,1,tzinfo=UTC),dtz=datetime(1,1,1,tzinfo=UTC),dte=datetime(1,1,1,tzinfo=UTC),dtm=datetime(1,1,1,tzinfo=UTC),day=date.min,td=timedelta.min),
 "dates_high": a(5,dt=datetime.max.replace(tzinfo=UTC),dtz=datetime.max.replace(tzinfo=UTC),dte=datetime.max.replace(tzinfo=UTC),dtm=datetime.max.replace(tzinfo=UTC),day=date.max,td=timedelta.max),
 "date_before_1970": a(6,dte=datetime(1969,12,31,23,59,59,500000,tzinfo=UTC),dtm=datetime(1969,12,31,23,59,59,999999,tzinfo=UTC)),
 "numbers_big": a(7,i=10**37+1,dec=Decimal("9.9999999999999999999999999999999999999E+125"),f=1.7976931348623157e+125),
 "numbers_small": a(8,dec=Decimal("1E-130"),f=-1e-130),
 "numbers_38": a(9,i=-(10**38-1),dec=Decimal("-0.12345678901234567890123456789012345678")),
 "numbers_exp": a(10,i=10**100,dec=Decimal("1E+2"),f=0.1),
 "neg_zero": a(11,f=-0.0,dec=Decimal("-0")),
 "enums": a(12,color=Color.BLUE,level=Level.HIGH,mixed=Mixed.B,lit="a"),
 "lit2": a(13,lit=2,uid=UU),
 "any": a(14,any_={"n":None,"l":[1,Decimal("2.50"),"",b"",True,{"e":{}}],"s":{"x","y"},"t":(1,2),"ns":{1,2}},fany={"f":1.5,"l":[1,2.25]},js={"a":[1,2.5,None,True,{"b":""}],"big":10**30},jc={"z":1,"a":[1.5,None,{"é":"☃"}]}),
 "any_scalar": a(15,any_=b"bytes",js=[None],un=Decimal("1.10")),
 "any_str": a(16,any_="",js="",un="u",csv=["a","b"]),
 "lists": a(17,ls=["","a"],lf=[1.0,2.5],lo=[1,None,3],tup=(3,2,1),csv=[]),
 "sets": a(18,ss={"b","a",""} - {""},si={3,1,2},sd={Decimal("1.0"),Decimal("2.50")},sb=frozenset({b"b",b"a"}),su={UU},sday={date(2026,1,1)}),
 "maps": a(19,m={"-":1,"a b":2,"#x.y":3},ma={"deep":{"l":[{"k":None}]},"dt":"x"},mm={"a":{"b":[Decimal("1.10")]}},tdict={"x":1,"y":"z"}),
 "doc": a(20,doc=lambda: Outer(inner=Inner(n=1,d=Decimal("2.0"),when=T,tags={"q"}),many=[Inner(n=2),Inner(n=3)],by={"k#1":Inner(n=4)})),
 "un_int": a(21,un=5),
 "z": (Z,dict(at=T,sk=b"\x00",other=T,ldt=[T])),
 "z2": (Z,dict(at=T,sk=b"\xff\x01")),
 "e": (E,dict(at=T,sk=Decimal("1.50"))),
 "e2": (E,dict(at=T,sk=Decimal("-1E-10"))),
 "k": (K,dict(u=UU,d=date(2026,1,1))),
 "k2": (K,dict(u=UU,d=date(2026,1,2),exp=T.replace(year=2032))),
 "u_min": (U,dict(uid="1",email="a@x")),
 "u_full": (U,dict(uid="2",email="B@x é",num=5,dec=Decimal("5.0"),raw=b"\x00\xff",day=T)),
 "u_sep": (U,dict(uid="9",email="s#@x")),
 "u_long": (U,dict(uid="3",email="x"*900,num=-7)),
 "u2": (U2,dict(a="a",b=1,email="a@x")),
 "u2_none": (U2,dict(a="a",b=2)),
 "cust": (Cust,dict(cid="c1",email="c@x")),
 "cust_none": (Cust,dict(cid="c2")),
 "ord": (Ord,dict(cid="c1",oid=7,placed=T,status=Color.RED)),
 "ord_sparse": (Ord,dict(cid="c1",oid=8,placed=T.astimezone(timezone(timedelta(hours=-9))),amount=Decimal("100"))),
 "sep_value": (Cust,dict(cid="with#hash",email="sep@x")),
 "typed": (Typed,dict(pk="CUSTOMER#c1",sk="T#1")),
 "round": (Round,dict(pid="p1",sk="round#1",number=1)),
 "roundline": (RoundLine,dict(pid="p1",sk="round#line#1")),
 "plan": (Plan,dict(pid="p1",sk="plan")),
 "rest": (Rest,dict(pid="p1",sk="zzz")),
 "p_min": (P,dict(pid="p1",handle="h1")),
 "p_full": (P,lambda: dict(pid="p2",num=12,handle="h2",ALI="alias",stored=9,addr=Addr(street="s",at=T,zips=[1],tags={"t"}),addrs={"home":Addr(street="")},free=Free(a=1,extra1={"x":[1,2.5]},extra2="y"),tags=Tags(["a","b"]),credit=Decimal("10.10"),fs=frozenset({2,1}),color=Color.BLUE,js={"b":1,"a":None},anyv=[1,"a"],exp=T.replace(year=2032))),
 "px": (PX,lambda: dict(pid="1",color=Color.BLUE,free=Free(a=2,more=1),bonus=5,bmap={"a":[1]})),
}
UNDECLARED={"legacy_attr":{"M":{"a":{"NS":["1","2"]},"b":{"NULL":True},"c":{"L":[{"B":"AAE="}]}}},"legacy_n":{"N":"1.50"}}
def build(name):
    model,kw=SAMPLES[name]
    kw=kw() if callable(kw) else {k:(v() if callable(v) else v) for k,v in kw.items()}
    return model(**kw)
HARD={"sep_value":{"pk":"CUSTOMER#with#hash","sk":"PROFILE"},"u_sep":{"uid":"9"}}
def canon(v):
    """type exact, order independent text of a value"""
    from pydantic import BaseModel as BM
    if isinstance(v,(set,frozenset)): return f"{type(v).__name__}{sorted(map(canon,v))}"
    if isinstance(v,(list,tuple)): return f"{type(v).__name__}[{','.join(map(canon,v))}]"
    if isinstance(v,dict): return f"{type(v).__name__}{{{','.join(f'{k!r}:{canon(x)}' for k,x in sorted(v.items()))}}}"
    if isinstance(v,BM):
        d={k:getattr(v,k) for k in type(v).model_fields}|(v.__pydantic_extra__ or {})
        return f"{type(v).__name__}{canon(d)}"
    if hasattr(v,"to_dict"): return f"{type(v).__name__}{canon({k:getattr(v,k) for k in dx.schema_of(type(v)).fields})}"
    return f"{type(v).__name__}:{v!r}"
