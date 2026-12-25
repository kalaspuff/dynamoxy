"""The models of the harness: one shape, in every combination of base class, version(), unique field, rules, times."""

import itertools
import os
import re
from datetime import UTC, datetime
from typing import Annotated, Any

import pydantic

import dynamoxy
from dynamoxy import Attr, created_at, field, partition_key, updated_at, version

DATA = ("name", "note", "n", "m", "tags", "hist", "doc", "exp")

NATIVE = """
class {cls}(dynamoxy.Model, table="{table}"):
    id: Attr[str] = partition_key()
    name: Attr[str]
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)
    m: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    hist: Attr[list[str]] = field(default_factory=list)
    doc: Attr[dict[str, int]] = field(default_factory=dict)
    exp: Attr[datetime | None] = field(default=None)
    label: Attr[str] = field(template="L#{{name}}#{{m}}", unique={unique})
"""
NATIVE_VERSION = "    v: Attr[str] = version()\n"
NATIVE_TIMES = "    made: Attr[datetime] = created_at()\n    at: Attr[datetime] = updated_at()\n"
NATIVE_RULE = """
    @dynamoxy.validator
    def rule(self):
        if self.n > 10**9:
            raise ValueError("too many")
"""
PYDANTIC = """
class {cls}(dynamoxy.PydanticModel, table="{table}"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    name: str
    note: str | None = None
    n: int = 0
    m: int = 0
    tags: set[str] = pydantic.Field(default_factory=set)
    hist: list[str] = pydantic.Field(default_factory=list)
    doc: dict[str, int] = pydantic.Field(default_factory=dict)
    exp: datetime | None = None
    label: Annotated[str | None, dynamoxy.Template("L#{{name}}#{{m}}"){marker}] = None
"""
PYDANTIC_VERSION = "    v: Annotated[str | None, dynamoxy.Version()] = None\n"
PYDANTIC_TIMES = (
    "    made: Annotated[datetime | None, dynamoxy.CreatedAt()] = None\n"
    "    at: Annotated[datetime | None, dynamoxy.UpdatedAt()] = None\n"
)
PYDANTIC_RULE = """
    @pydantic.model_validator(mode="after")
    def rule(self):
        if self.n > 10**9:
            raise ValueError("too many")
        return self
"""


def make(pyd: bool, ver: bool, uni: bool, rul: bool, tim: bool, ali: bool = False) -> tuple[str, type[Any]]:
    tag = "".join(c if on else "-" for c, on in zip("PVURT", (pyd, ver, uni, rul, tim), strict=True)) + ("A" if ali else "")
    cls = "M" + tag.replace("-", "x")
    text = (PYDANTIC if pyd else NATIVE).format(
        cls=cls, table="t" + cls.lower(), unique=uni, marker=", dynamoxy.Unique()" if uni else ""
    )
    text += (PYDANTIC_VERSION if pyd else NATIVE_VERSION) if ver else ""
    text += (PYDANTIC_TIMES if pyd else NATIVE_TIMES) if tim else ""
    text += (PYDANTIC_RULE if pyd else NATIVE_RULE) if rul else ""
    if ali:  # attributes named otherwise, two of them like another field
        for f, a in (("name", "nm"), ("note", "n"), ("n", "note"), ("tags", "tg"), ("doc", "hist"), ("hist", "hs"), ("label", "lb"), ("v", "vv"), ("exp", "ex")):
            text = re.sub(rf"^(    {f}: Attr\[.*\]) = (field|version)\((.*)\)$", lambda m: f'{m[1]} = {m[2]}({m[3]}{", " if m[3] else ""}attribute_name="{a}")', text, flags=re.M)
            text = re.sub(rf"^    {f}: Attr\[(.*)\]$", lambda m: f'    {f}: Attr[{m[1]}] = field(attribute_name="{a}")', text, flags=re.M)
    space = {**globals(), "__name__": __name__}
    exec(text, space)  # noqa: S102
    globals()[cls] = space[cls]
    return tag, space[cls]


KINDS: dict[str, type[Any]] = dict(make(*flags) for flags in itertools.product((False, True), repeat=5))
if os.environ.get("ALIAS"):
    KINDS = dict(make(False, *flags, True) for flags in itertools.product((False, True), repeat=4))
NOW = datetime(2026, 1, 1, tzinfo=UTC)
