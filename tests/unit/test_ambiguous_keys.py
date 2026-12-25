"""Key templates that can give two items one key (ADR 0067): which are refused, and that no other can."""

from __future__ import annotations

import contextlib
import enum
import itertools
import re
import sys
import time
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal
from uuid import UUID

import pydantic
import pytest
from hypothesis import HealthCheck, assume, example, given, settings
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import Attr, GlobalIndex, KeyTemplate, LocalIndex, Model, PydanticModel, field, partition_key, sort_key
from dynamoxy._ambiguity import _Language, _of_pattern, _texts, collision, renders
from dynamoxy._patching import _checked
from dynamoxy.codecs import Codec, DateTimeCodec, UseCodec
from dynamoxy.schema import schema_of


class Kind(enum.Enum):
    A = "a"
    AB = "ab"


class Region(enum.StrEnum):
    NORTH = "no"
    SOUTH = "so"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 11


class Rights(enum.IntFlag):
    READ = 1
    WRITE = 2


class Reversed(Codec[bytes]):
    """An application's codec that says nothing of its text."""

    def encode(self, value: bytes) -> str:
        return value.decode()[::-1]

    def decode(self, value: Any) -> bytes:
        return value[::-1].encode()

    def key_type(self) -> str:
        return "S"


type Declared = tuple[Any, dict[str, Any]]


def define(template: str | KeyTemplate, **fields: Any) -> Any:  # a type[Model] whose fields no checker sees
    """A model whose partition key has ``template``. A field is its type, or its type and the options of field()."""
    annotations: dict[str, Any] = {"pk": Attr[str]}
    body: dict[str, Any] = {
        "__annotations__": annotations,
        "__module__": __name__,
        "pk": partition_key(template=template),
    }
    for name, declared in fields.items():
        of, options = declared if isinstance(declared, tuple) else (declared, {})
        annotations[name] = Attr[of]
        body[name] = field(**options)
    model = type(Model)("Row", (Model,), body, table="ambiguous-keys")
    schema_of(model)  # built, and checked, as the model is first used
    return model


# ---- which templates --------------------------------------------------------------------------

REFUSED: dict[str, tuple[str | KeyTemplate, dict[str, Any]]] = {
    "text that touches": ("{a}{b}", {"a": str, "b": str}),
    "a letter between text": ("T{a}U{b}", {"a": str, "b": str}),
    "a separator elsewhere": ("T#{a}{b}#X", {"a": str, "b": str}),
    "a number, then text": ("{a}{b}", {"a": int, "b": str}),
    "text, then a number": ("{a}{b}", {"a": str, "b": int}),
    "a digit between numbers": ("{a}0{b}", {"a": int, "b": int}),
    "a number longer than its width": ("{a:03d}{b}", {"a": int, "b": str}),
    "a number below zero, longer than its width": ("{a:03d}{b}", {"a": (int, {"le": 999}), "b": str}),
    "members that start alike": ("{a}{b}", {"a": Kind, "b": str}),
    "literals that end alike": ("{a}{b}", {"a": str, "b": Literal["x", "yx"]}),
    "numbers of members": ("{a}{b}", {"a": Level, "b": int}),
    "flags": ("{a}{b}", {"a": Rights, "b": str}),
    "a time in seconds": ("{a}{b}", {"a": Annotated[datetime, UseCodec(DateTimeCodec("epoch"))], "b": str}),
    "a point between fractions": ("{a}.{b}", {"a": Decimal, "b": Decimal}),
    "a format that cuts text": ("{a:.2}{b}", {"a": str, "b": str}),
    "a format that fills text up": ("{a:>2}{b}", {"a": str, "b": str}),
    "the name of a month": ("{a:%B}{b}", {"a": date, "b": str}),
    "lengths that differ": ("{a}{b}", {"a": (str, {"min_length": 2, "max_length": 3}), "b": str}),
    "a pattern that holds the letter": ("{a}U{b}", {"a": (str, {"pattern": "[A-Z]+"}), "b": str}),
    "a pattern before a validator": (
        "{a}U{b}",
        {"a": (str, {"pattern": "[0-9]+", "validators": [str.strip]}), "b": str},
    ),
    "a codec of the application": ("{a}{b}", {"a": Annotated[bytes, UseCodec(Reversed())], "b": str}),
    "Any": ("{a}{b}", {"a": Any, "b": str}),
    "a field twice": ("{a}{b}{a}", {"a": str, "b": str}),
    "a field that may be None": ("{a}{b}", {"a": str | None, "b": str}),
    "a separator that both may hold": (
        KeyTemplate("{a}#{b}", allow_separators=["a", "b"]),
        {"a": str, "b": str},
    ),
    "a hyphen that text may hold before a number": (
        KeyTemplate("{a}-{b}", allow_separators=["a"]),
        {"a": str, "b": int},
    ),
}

ACCEPTED: dict[str, tuple[str | KeyTemplate, dict[str, Any]]] = {
    "one value": ("T{a}", {"a": str}),
    "a separator": ("T{a}#U{b}", {"a": str, "b": str}),
    "a separator that one may hold": (KeyTemplate("{a}#{b}", allow_separators=["a"]), {"a": str, "b": str}),
    "the option": (KeyTemplate("T{a}U{b}", allow_ambiguous=True), {"a": str, "b": str}),
    "a letter after a number": ("T{a}U{b}", {"a": int, "b": str}),
    "a letter before a number": ("T{a}U{b}", {"a": str, "b": int}),
    "ids": ("{a}{b}", {"a": UUID, "b": UUID}),
    "text, then an id": ("{a}{b}", {"a": str, "b": UUID}),
    "a hyphen between ids": ("{a}-{b}", {"a": UUID, "b": UUID}),
    "a hyphen between numbers": ("{a}-{b}", {"a": int, "b": int}),
    "a point between floats": ("{a}.{b}", {"a": float, "b": float}),
    "a time": ("{a}{b}", {"a": datetime, "b": str}),
    "a colon between times": ("{a}:{b}", {"a": datetime, "b": datetime}),
    "a date": ("{a}{b}", {"a": str, "b": date}),
    "parts of a date": ("{a:%Y}{a:%m}{b}", {"a": date, "b": str}),
    "a month": ("{a:%Y-%m}{b}", {"a": datetime, "b": str}),
    "a number of a fixed width": ("{a:03d}{b}", {"a": (int, {"ge": 0, "le": 999}), "b": str}),
    "a large number of a fixed width": ("{a:010d}{b}", {"a": (int, {"ge": 0, "lt": 10**10}), "b": str}),
    "a price": ("{a:.2f}{b}", {"a": Decimal, "b": str}),
    "members": ("{a}{b}", {"a": Region, "b": str}),
    "members that end apart": ("{a}{b}", {"a": str, "b": Kind}),
    "a bool": ("{a}{b}", {"a": bool, "b": str}),
    "a fixed length": ("{a}{b}", {"a": (str, {"min_length": 2, "max_length": 2}), "b": str}),
    "a digest": ("{a}{b}", {"a": str, "b": (str, {"min_length": 128, "max_length": 128})}),
    "hexadecimal digits": ("{a:08x}{b}", {"a": (int, {"ge": 0, "lt": 2**32}), "b": str}),
    "a number filled up with spaces": ("{a}U{b:5d}", {"a": str, "b": int}),
    "thousands": ("{a:,}U{b}", {"a": int, "b": str}),
    "digits": ("T{a}U{b}", {"a": (str, {"pattern": r"[0-9]+"}), "b": str}),
    "digits of any script": ("T{a}U{b}", {"a": (str, {"pattern": r"\d+"}), "b": str}),
    "a pattern of a fixed length": ("{a}{b}", {"a": (str, {"pattern": r"[a-z]{2}(-[a-z]{2}|_\w\w)"}), "b": str}),
    "a field twice": ("{a}#{b}{a}", {"a": str, "b": str}),
    "one field only": ("{a}{a}", {"a": str}),
}


@pytest.mark.parametrize("case", REFUSED)
def test_a_key_that_two_items_can_have_is_refused(case: str) -> None:
    template, fields = REFUSED[case]
    with pytest.raises(TypeError, match=r"^Row\.pk: the template .* can give two items the same key"):
        define(template, **fields)


@pytest.mark.parametrize("case", ACCEPTED)
def test_a_key_that_says_its_values_is_accepted(case: str) -> None:
    template, fields = ACCEPTED[case]
    assert define(template, **fields)


def test_the_error_shows_two_items_and_both_ways_out() -> None:
    with pytest.raises(TypeError) as caught:
        define("T{tenant_id}U{user_id}", tenant_id=str, user_id=str)
    message = str(caught.value)
    shown = re.search(r": '(\w+)' is that of (.*) and of (.*)\. Put a separator", message)
    assert shown is not None
    values = [dict(re.findall(r"(\w+)='(\w+)'", part)) for part in (shown[2], shown[3])]
    assert values[0] != values[1]
    assert [f"T{one['tenant_id']}U{one['user_id']}" for one in values] == [shown[1]] * 2
    assert "between tenant_id and user_id" in message
    assert "template=KeyTemplate('T{tenant_id}U{user_id}', allow_ambiguous=True)" in message


def test_the_option_keeps_the_other_one_and_shows_in_the_repr() -> None:
    template = KeyTemplate("#{a}{b}", allow_separators=["b"])
    with pytest.raises(TypeError, match=r"allow_separators=\['b'\], allow_ambiguous=True\)"):
        define(template, a=str, b=str)
    assert not template.allow_ambiguous
    assert repr(KeyTemplate("{a}{b}", allow_ambiguous=True)) == "KeyTemplate('{a}{b}', allow_ambiguous=True)"
    with pytest.raises(ValueError, match="allow_ambiguous is True or False"):
        KeyTemplate("{a}{b}", allow_ambiguous="yes")  # type: ignore[arg-type]  # pyrefly: ignore[bad-argument-type]  # ty: ignore[invalid-argument-type]


class Values(Model):
    pk: Attr[str] = partition_key()
    a: Attr[str] = field()
    b: Attr[str] = field()


class Sorted(Values, table="ambiguous-keys"):
    sk: Attr[str] = sort_key(template="{a}{b}")


class Indexed(Values, table="ambiguous-keys"):
    both: Attr[str] = field(template="{a}{b}")
    by_both = GlobalIndex(partition_key=both)


class SortedIndex(Values, table="ambiguous-keys"):
    both: Attr[str] = field(template="{a}{b}")
    by_both = GlobalIndex(partition_key="a", sort_key=both)


class Local(Values, table="ambiguous-keys"):
    sk: Attr[str] = sort_key()
    both: Attr[str] = field(template="{a}{b}")
    local = LocalIndex(sort_key=both)


class Guarded(Values, table="ambiguous-keys"):
    both: Attr[str] = field(template="{a}{b}", unique=True)


@pytest.mark.parametrize(
    ("model", "what"),
    [
        (Sorted, r"Sorted\.sk: .* the same key: "),
        (Indexed, r"Indexed\.both: .* the same key in the index 'by_both': "),
        (SortedIndex, r"SortedIndex\.both: .* the same key in the index 'by_both': "),
        (Local, r"Local\.both: .* the same key in the index 'local': "),
        (Guarded, r"Guarded\.both: .* the same unique value: "),
    ],
)
def test_keys_of_every_kind_are_checked(model: type[Any], what: str) -> None:
    with pytest.raises(TypeError, match=what):
        schema_of(model)


class IndexedAndGuarded(Values, table="ambiguous-keys"):
    both: Attr[str] = field(template="{a}{b}", unique=True)
    by_both = GlobalIndex(partition_key=both)


@pytest.mark.parametrize(
    ("model", "shared"), [(Indexed, True), (Local, True), (Sorted, False), (Guarded, False), (IndexedAndGuarded, False)]
)
def test_items_may_share_the_key_of_an_index(model: type[Any], shared: bool) -> None:
    """Keeping them apart is asked of no one there: a query has to filter instead."""
    with pytest.raises(TypeError) as caught:
        schema_of(model)
    message = str(caught.value)
    assert message.endswith("return the items of all values with one key") is shared
    assert message.endswith("make sure in your code that no two items get one key") is not shared


def test_text_that_is_only_stored_is_not_checked() -> None:
    class Person(Values, table="ambiguous-keys"):
        both: Attr[str] = field(template="{a}{b}")

    assert schema_of(Person)


def test_a_base_class_is_checked_once_it_has_a_table() -> None:
    class Base(Model):
        pk: Attr[str] = partition_key(template="{a}{b}")
        a: Attr[str] = field()
        b: Attr[str] = field()

    class Row(Base, table="ambiguous-keys"):
        pass

    class Digits(Base, table="ambiguous-keys"):
        a: Attr[str] = field(min_length=3, max_length=3)

    assert schema_of(Base)
    assert schema_of(Digits)
    with pytest.raises(TypeError, match=r"Row\.pk: "):
        schema_of(Row)


# ---- pydantic ---------------------------------------------------------------------------------


def pydantic_model(template: str, **fields: Any) -> Any:  # a type[PydanticModel] whose fields no checker sees
    config = pydantic.ConfigDict(**fields.pop("config", {}))
    annotations = {"pk": Annotated[str, dynamoxy.PartitionKey(template=template)], **fields}
    namespace = {"__module__": __name__, "__annotations__": annotations, "pk": "", "model_config": config}
    model = type(PydanticModel)("Row", (PydanticModel,), namespace, table="ambiguous-keys")
    schema_of(model)
    return model


def test_lengths_and_bounds_count_where_pydantic_holds_values_to_them() -> None:
    month = Annotated[int, pydantic.Field(ge=1, le=12)]
    code = Annotated[str, pydantic.Field(min_length=2, max_length=2)]
    assert pydantic_model("{year}{month:02d}{code}{name}", year=Literal[2025, 2026], month=month, code=code, name=str)
    for of, config in (
        (str, {}),
        (code, {"validate_assignment": False}),
        (code, {"str_to_upper": True}),  # "ß" becomes "SS"
        (Annotated[code, pydantic.AfterValidator(lambda value: f"{value}{value}")], {}),
    ):
        with pytest.raises(TypeError, match=r"Row\.pk: .* the same key"):
            pydantic_model("{a}{b}", a=of, b=str, config=config)


def test_a_pattern_of_pydantic_does_not_count() -> None:
    """It is of Rust's syntax, and matches in linear time: Python's re never sees it, nor a value for it."""
    digits = Annotated[str, pydantic.Field(pattern="^[0-9]+$")]
    # No example, as the pattern may not match it.
    with pytest.raises(TypeError, match=r"can give two items the same key\. Put"):
        pydantic_model("T{a}U{b}", a=digits, b=str)

    code = Annotated[str, pydantic.Field(pattern="^[0-9]+$", min_length=4, max_length=4)]
    slug = Annotated[str, pydantic.Field(pattern=r"^(?<first>\w+-?)+$")]
    row = pydantic_model("{code}{slug}", code=code, slug=slug)
    for text in ("a", "हिन्दी", "e\u0301"):
        schema_of(row).validate(row(code="1234", slug=text))
        assert row.key(row.code.eq("1234"), row.slug.eq(text)) == {"pk": f"1234{text}"}
    started = time.perf_counter()
    with pytest.raises(dynamoxy.ValidationError, match="slug"):
        row.key(row.code.eq("1234"), row.slug.eq("a" * 5_000 + "!"))
    assert time.perf_counter() - started < 5


def test_writes_hold_pydantic_models_to_the_constraints_that_a_key_relies_on() -> None:
    code = Annotated[str, pydantic.Field(min_length=2, max_length=2)]
    name = Annotated[str, pydantic.Field(max_length=5)]
    row = pydantic_model("{code}{name}", code=code, name=name)
    first = row(code="ab", name="c")
    schema_of(row).validate(first)
    for other in (first.model_copy(update={"code": "a", "name": "bc"}), row.model_construct(code="a", name="bc")):
        with pytest.raises(dynamoxy.ValidationError, match="code: String should have at least 2 characters"):
            schema_of(row).validate(other)
    # What the key does not need is left to pydantic, which was told not to check it.
    schema_of(row).validate(row.model_construct(code="ab", name="longer than 5"))
    separated = pydantic_model("{code}#{name}", code=code, name=name)
    schema_of(separated).validate(separated.model_construct(code="a", name="bc"))


def test_two_keys_may_rely_on_the_constraints_of_one_field() -> None:
    class Day(PydanticModel, table="ambiguous-keys"):
        pk: Annotated[str, dynamoxy.PartitionKey(template="{name}{month:02d}")] = ""
        month: Annotated[int, pydantic.Field(ge=1, le=12)]
        name: str
        by_name: Annotated[str, dynamoxy.Template("M{month:02d}{name}")] = ""
        names = GlobalIndex(partition_key="by_name")

    schema = schema_of(Day)
    schema.validate(Day(month=3, name="a"))
    with pytest.raises(dynamoxy.ValidationError, match="month: Input should be less than or equal to 12"):
        schema.validate(Day.model_construct(month=123, name="a"))
    assert _checked(schema, schema.fields["month"], "4") == 4  # pydantic converts what a patch gives, as before


def test_an_error_knows_the_constraints_of_pydantic() -> None:
    code = Annotated[str, pydantic.Field(min_length=2, max_length=2)]
    with pytest.raises(TypeError, match=r"a='11', b='11', c='1' and of a='11', b='1', c='11'\. .* between b and c"):
        pydantic_model("{a}{b}{c}", a=code, b=str, c=str)


def test_flags_write_no_sign_unless_a_member_has_one() -> None:
    class Signed(enum.IntFlag):
        BELOW = -4
        ONE = 1

    template = KeyTemplate("{a}-{b}", allow_separators=["a"])
    assert define(template, a=str, b=Rights)
    if any(member.value < 0 for member in Signed.__members__.values()):  # Python 3.15 makes it 0
        with pytest.raises(TypeError, match="the same key"):
            define(template, a=str, b=Signed)


@pytest.mark.parametrize(
    "of",
    [
        (float, {"ge": 100}),
        (Decimal, {"le": -100}),
        (str, {"min_length": 65, "max_length": 70}),
        (str, {"pattern": "([a-z]{1,40}[0-9]{1,40}){2,20}"}),
    ],
)
def test_an_error_shows_no_values_that_the_fields_refuse(of: Declared) -> None:
    with pytest.raises(TypeError, match=r"can give two items the same key\. Put"):
        define("{a}{b}", a=of, b=str)
    with pytest.raises(TypeError, match=r"the same key: '111' is that of"):
        define("{a}{b}", a=(str, {"max_length": 100}), b=str)


# ---- the proof --------------------------------------------------------------------------------

ALPHABET = "1U0-.a"
TEXTS = ["".join(chars) for length in range(4) for chars in itertools.product(ALPHABET[: 6 - length], repeat=length)]
NUMBERS = [0, 1, 2, 10, 11, 12, 99, 100, 101, 110, 111, 999, 1000, 1011, 1111, 10111, -1, -10, -11, -99, -100, -111]
TIMES = [
    datetime(year, month, day, hour, tzinfo=UTC)
    for year, month, day, hour in (
        (1111, 11, 11, 11),
        (1111, 1, 11, 1),
        (2011, 11, 1, 0),
        (1970, 1, 1, 0),
        (1970, 1, 1, 3),
    )
]

#: A directive that Windows does not know.
UNPADDED = [] if sys.platform == "win32" else ["%-d"]
#: A field: its type, its options, the formats it may have, and values that are likely to run into others.
KINDS: list[tuple[Any, dict[str, Any], list[str], list[Any]]] = [
    (str, {}, ["", "", ".1", ">2", "-<2", "02", "2.2"], TEXTS),
    (str, {"min_length": 1, "max_length": 2}, ["", ".1", ">2"], TEXTS),
    (str, {"min_length": 2, "max_length": 2}, ["", ".1", ".3", "3"], TEXTS),
    (str, {"pattern": "[0-9]+"}, [""], TEXTS),
    (str, {"pattern": "1?U|a0*"}, [""], TEXTS),
    (str, {"pattern": r"[^\d]{1,2}", "max_length": 1}, [""], TEXTS),
    (int, {}, ["", "d", "02d", "03d", "x", "3d", "+d", ".1f", "04.1f"], NUMBERS),
    (int, {"ge": 0}, ["", "02d", "03d"], NUMBERS),
    (int, {"ge": 0, "le": 99}, ["", "02d", "03d", "x", "02x"], NUMBERS),
    (int, {"gt": -100, "lt": 100_000}, ["", "03d", "06d"], NUMBERS),
    (int, {"le": -10}, ["", "03d", "04d"], NUMBERS),
    (Decimal, {}, ["", ".1f", "05.1f"], [Decimal(number) / 10 for number in NUMBERS]),
    (Decimal, {"ge": 0}, ["", ".0f"], [Decimal(number) / 10 for number in NUMBERS]),
    (float, {}, ["", ".1f"], [*(number / 10 for number in NUMBERS), 1e16, 1.1e-7, 11e22, -0.0]),
    (float, {"ge": 0}, [""], [*(number / 10 for number in NUMBERS), 1e16, 1.1e-7, -0.0]),
    (timedelta, {}, [""], [timedelta(seconds=number / 10) for number in NUMBERS]),
    (bool, {}, ["", "d"], [False, True]),
    (Kind, {}, [""], list(Kind)),
    (Region, {}, ["", ".1", "3"], list(Region)),
    (Level, {}, ["", "02d"], list(Level)),
    (Literal["1", "U1", "11"], {}, [""], ["1", "U1", "11"]),
    (datetime, {}, ["", "%Y", "%m", "%Y-%m", "%d%H", "%j", *UNPADDED, "%b"], TIMES),
    (Annotated[datetime, UseCodec(DateTimeCodec("iso_z"))], {}, [""], TIMES),
    (Annotated[datetime, UseCodec(DateTimeCodec("epoch"))], {}, ["", "%H"], TIMES),
    (date, {}, ["", "%Y%m", "%d", "%y", "%z"], [value.date() for value in TIMES]),
    (UUID, {}, [""], [UUID(int=0), UUID(int=1), UUID(int=0x11 << 120), UUID(int=0x1 << 120)]),
    (Rights, {}, [""], [Rights(value) for value in range(16)]),
    (Decimal, {"ge": 10}, ["", ".1f"], [Decimal(number) / 10 for number in NUMBERS]),
    (Any, {}, [""], [*TEXTS, *NUMBERS, 1.1, Decimal("1.1"), True]),
    (int | str, {}, [""], [*TEXTS, *NUMBERS]),
    (int | float, {}, [""], [*NUMBERS, 0.1, 1.1, 11.0, 1e16, 1.1e-7]),
]


@st.composite
def declarations(draw: st.DrawFn) -> tuple[KeyTemplate, dict[str, Any], dict[str, list[Any]]]:
    """A template, the fields it reads, and values of each."""
    names = "abc"[: draw(st.sampled_from([2, 2, 2, 3]))]
    kinds = {name: draw(st.sampled_from(KINDS)) for name in names}
    order = [*names, *draw(st.lists(st.sampled_from(names), max_size=1))]
    text = draw(st.sampled_from(["", "", "T", "1"]))
    for name in draw(st.permutations(order)):
        spec = draw(st.sampled_from(kinds[name][2]))
        text += f"{{{name}{':' if spec else ''}{spec}}}" + draw(st.sampled_from(["", "", "", "U", "1", "-", ".", "a1"]))
    return (
        KeyTemplate(text, allow_separators=draw(st.sets(st.sampled_from(names))), allow_ambiguous=True),
        {name: (kind[0], kind[1]) for name, kind in kinds.items()},
        {name: kind[3] for name, kind in kinds.items()},
    )


def valid(model: Any, name: str, values: list[Any]) -> list[Any]:
    kept = []
    for value in values:
        try:
            kept.append(schema_of(model).fields[name].validate(value))
        except ValueError:
            continue
    return kept


def value_of(text: str, spec: str, candidates: list[Any], codec: Codec[Any]) -> list[Any]:
    """Values that may have ``text`` in a key."""
    found: list[Any] = [*candidates, text]
    # A format may have cut the value, or padded it: a field with a length refuses the text itself.
    found.extend(text + more for more in ("1", "11", "111"))
    for fill in {text[:1], text[-1:]} - {""}:
        for size in range(1, len(text) + 1):
            if text.startswith(fill * size):
                found.append(text[size:])
            if text.endswith(fill * size):
                found.append(text[:-size])
    for read in (int, float, Decimal, UUID, date.fromisoformat, datetime.fromisoformat):
        try:
            found.append(read(text))
        except (ValueError, ArithmeticError):
            continue
    if re.fullmatch("-?[0-9a-f]+", text):
        found.append(int(text, 16))
    with contextlib.suppress(ValueError, OverflowError, OSError):
        found.append(datetime.fromtimestamp(int(text), UTC))
    if re.fullmatch("-?[0-9]+(\\.[0-9]{1,6})?", text) and len(text) < 12:
        found.append(timedelta(seconds=float(text)))
    if spec.startswith("%"):
        for form, whole in (
            ("%Y%m%d", text + "01"),
            ("%Y-%m-%d", text + "-01"),
            ("%d%H", text),
            (spec.replace("%-", "%"), text),
        ):
            try:
                if "%y" not in form.lower():  # a day without a year is deprecated
                    whole, form = f"{whole} 2000", f"{form} %Y"
                found.append(moment := datetime.strptime(whole, form).replace(tzinfo=UTC))
                found.append(moment.date())
            except ValueError:
                continue
    return found


def declared_as(template: str, **kinds: Declared) -> tuple[KeyTemplate, dict[str, Any], dict[str, list[Any]]]:
    """What :func:`declarations` draws, for one template."""
    return KeyTemplate(template, allow_ambiguous=True), kinds, {name: ["1"] for name in kinds}


#: Two characters: a format that cuts or pads them shows a text that the field itself refuses.
PAIR: Declared = (str, {"min_length": 2, "max_length": 2})


@settings(max_examples=600, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])
@given(declared=declarations())
@example(declared=declared_as("{c}a1{a:.1}{b}", a=PAIR, b=(str, {}), c=(str, {})))
@example(declared=declared_as("{c}a1{a:3}{b}", a=PAIR, b=(str, {}), c=(str, {})))
@example(declared=declared_as("{c}a1{a:->4}{b}", a=PAIR, b=(str, {}), c=(str, {})))
def test_a_template_is_refused_exactly_when_two_sets_of_values_have_one_key(
    declared: tuple[KeyTemplate, dict[str, Any], dict[str, list[Any]]],
) -> None:
    """What is accepted gives no two sets of values one key, and what is refused does: the example is real."""
    template, fields, candidates = declared
    model = define(template, **fields)
    schema = schema_of(model)
    codecs = schema.codecs

    def text_of(name: str, spec: str, value: Any) -> str | None:
        try:
            return template.text(name, value, codecs[name], spec)
        except ValueError:  # Windows formats no year before 1900 with %y: such a value has no key
            return None

    def texts(values: dict[str, Any]) -> tuple[str | None, ...]:
        return tuple(text_of(name, spec, values[name]) for name, spec in template.placeholders)

    found = collision(template, schema.fields)
    if found is None:
        limit = {2: 160, 3: 30}[len(fields)]
        values = {name: valid(model, name, candidates[name])[:limit] for name in fields}
        seen: dict[str, tuple[str | None, ...]] = {}
        rendered_by = renders(template, schema.fields)
        for one in itertools.product(*values.values()):
            chosen = dict(zip(values, one, strict=True))
            if None not in texts(chosen):
                key = template.render(chosen, codecs)
                assert key is not None
                assert rendered_by(key), (template, fields, key)
                assert seen.setdefault(key, texts(chosen)) == texts(chosen), (template, fields, key)
    elif found.text is not None:
        assert found.values[0] != found.values[1]
        for given_texts in found.values:
            assert template.template.format_map(Shown(given_texts)) == found.text
            for name, spec in template.placeholders:
                text = given_texts[name]
                values_of = valid(model, name, value_of(text, spec, candidates[name], codecs[name]))
                rendered = {text_of(name, spec, value) for value in values_of}
                assert text in rendered, (template, fields, found)


class Shown(dict[str, str]):
    """Texts for format_map() that ignore the format of their place."""

    def __getitem__(self, name: str) -> Any:
        return AsIs(super().__getitem__(name))


class AsIs(str):
    __slots__ = ()

    def __format__(self, spec: str) -> str:
        return str(self)


def holds(language: _Language, text: str) -> bool:
    if not text:
        return language.empty
    at = {one for one in language.first if text[0] in language.chars[one]}
    for char in text[1:]:
        at = {two for one in at for two in language.follow[one] if char in language.chars[two]}
    return not at.isdisjoint(language.last)


ZONES = st.builds(lambda minutes: timezone(timedelta(minutes=minutes)), st.integers(-1439, 1439))
#: Values of the whole range of each type, with formats.
WHOLE_RANGE: list[tuple[Any, st.SearchStrategy[Any], st.SearchStrategy[str]]] = [
    (str, st.text(), st.from_regex(r"([^{}#]?[<>^])?0?[1-9]?(\.[0-9])?s?", fullmatch=True)),
    (int, st.integers(), st.from_regex(r"([^{}#]?[<>=^])?[-+ ]?#?0?[1-9]?[,_]?[dxXobeEfFgGcn%]?", fullmatch=True)),
    (int, st.integers(), st.sampled_from(["", "d", "05d", "020d", ".0f", ".2f", "08.2f"])),
    (
        float,
        st.floats(allow_nan=False, allow_infinity=False),
        st.from_regex(r"([<>=^])?[-+ ]?0?[1-9]?(\.[0-9])?[eEfFgG%]?", fullmatch=True),
    ),
    (
        Decimal,
        st.decimals(allow_nan=False, allow_infinity=False, min_value=-(10**20), max_value=10**20),
        st.sampled_from(["", ".0f", ".2f", "012.3f", "e", "+.1f", ",", "10"]),
    ),
    (timedelta, st.timedeltas(), st.just("")),
    (
        datetime,
        st.datetimes(datetime(1000, 1, 3), datetime(9999, 12, 29), timezones=ZONES),
        st.sampled_from(
            ["", "%Y%m%d", "%F %T", "%G-%V-%u", "%A %d. %B %Y", "%H:%M:%S.%f%z %Z", "%%%j", "%-d.%-m", "%s", "%"]
        ),
    ),
    (date, st.dates(date(1000, 1, 3)), st.sampled_from(["", "%Y%m%d", "%D", "%x", "%U%W%w", "%R%z", "of %b"])),
    (UUID, st.uuids(), st.just("")),
    (
        Any,
        st.one_of(
            st.text(),
            st.integers(),
            st.floats(-1e100, 1e100, allow_subnormal=False),
            st.booleans(),
            st.lists(st.integers()),
        ),
        st.just(""),
    ),
    (
        int | float,
        st.one_of(st.integers(-(10**30), 10**30), st.floats(-1e100, 1e100, allow_subnormal=False)),
        st.just(""),
    ),
    (Rights, st.builds(Rights, st.integers(0, 3)), st.just("")),
]


@settings(max_examples=1500, deadline=None)
@given(data=st.data())
def test_the_check_knows_every_text_that_a_value_has(data: st.DataObject) -> None:
    of, values, specs = data.draw(st.sampled_from(WHOLE_RANGE))
    spec = data.draw(specs)
    model = define(KeyTemplate(f"{{a{':' if spec else ''}{spec}}}{{b}}", allow_ambiguous=True), a=of, b=str)
    declared = schema_of(model).fields["a"]
    template = schema_of(model).fields["pk"].template
    assert template is not None
    try:
        text = template.text("a", declared.validate(data.draw(values)), declared.codec, spec)
    except (ValueError, OverflowError, dynamoxy.ValidationError):  # one that cannot be stored, or no such format
        assume(condition=False)
        raise
    assert text is not None
    assert holds(_texts(declared.codec, spec, declared.text_limits(), ""), text), (of, spec, text)


@settings(max_examples=600, deadline=None)
@given(data=st.data())
def test_the_check_knows_every_text_that_a_pattern_matches(data: st.DataObject) -> None:
    pattern = data.draw(
        st.sampled_from(
            [
                r"\d{3}-?\w*",
                r"[^\W_]+(?:\.[^\W_]+)*",
                r"^(a|bc)+?[^x-z\s]{0,3}$",
                r"(?P<x>\S)\s.(?P=x)",
                r"(?i)[a-c]+k",
                r"(?i:s)x",
                r"(?=ab)a.{2}|\D",
                r"(?>a*)b[\da-f]{2,}",
                r"[-\]\x41é]{2}\Z",
                r"[^é]",
                "",
            ]
        )
    )
    text = data.draw(st.from_regex(pattern, fullmatch=True))
    assume(re.fullmatch(pattern, text) is not None)
    assert holds(_of_pattern(pattern), text), (pattern, text)


def test_a_declaration_is_checked_in_no_time() -> None:
    """The check runs as a class is defined, which a Lambda function does in each cold start."""
    long = (str, {"pattern": "([a-z]{1,40}[0-9]{1,40}){1,9}", "max_length": 700})
    started = time.perf_counter()
    for template in ("{a}{b}", "{a}#{b}{c}", "{a}U{b}U{c}"):
        try:
            define(template, a=long, b=long, c=(str, {"max_length": 900}))
        except TypeError:
            continue
    assert time.perf_counter() - started < 10
