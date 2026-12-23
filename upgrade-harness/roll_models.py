from __future__ import annotations
import dynamoxy as dx
from datetime import datetime
from dynamoxy import Attr, Model, field, partition_key, version, updated_at
class V(Model, table="v"):
    vid: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    tenant: Attr[str] = field(default="t")
    combo: Attr[str] = field(template="{tenant}!{email}", unique=True)
    n: Attr[int] = field(default=0)
    ops: Attr[set[str]] = field(default_factory=set)
    note: Attr[str | None] = field(default=None)
    ua: Attr[datetime] = updated_at()
    ver: Attr[str] = version()
class C(Model, table="c"):   # no version
    cid: Attr[str] = partition_key()
    n: Attr[int] = field(default=0)
    ops: Attr[set[str]] = field(default_factory=set)
    log: Attr[list[str]] = field(default_factory=list)
    note: Attr[str | None] = field(default=None)
    touched: Attr[int] = field(default=0)
class B(Model, table="b"):   # one writer a key
    bid: Attr[str] = partition_key()
    seq: Attr[int] = field(default=0)
    touched: Attr[int] = field(default=0)
