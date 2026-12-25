"""Fields read from stored keys (``from_key``, ADR 0061): which templates are refused, and what the parser accepts."""

from __future__ import annotations

import enum
import time
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal, cast
from uuid import UUID

import pydantic
import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import Attr, KeyTemplate, Model, PydanticModel, field, partition_key, sort_key
from dynamoxy.codecs import Codec, StrCodec
from dynamoxy.schema import schema_of


class Size(enum.StrEnum):
    SMALL = "s"
    EXTRA_LARGE = "x-l"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = -2


class Reversed(Codec[bytes]):
    """An application's codec that says nothing of what its text may hold."""

    def encode(self, value: bytes) -> str:
        return value.decode()[::-1]

    def decode(self, value: Any) -> bytes:
        return value[::-1].encode()

    def key_type(self) -> str:
        return "S"

    def describe(self) -> str:
        return "reversed text"


def define(
    template: str | KeyTemplate, annotations: dict[str, Any], **fields: Any
) -> Any:  # a type[Model] whose fields no checker sees
    """A model whose sort key has ``template``, and whose annotated fields are read from it."""
    body: dict[str, Any] = {
        "__annotations__": {"pk": Attr[str], "sk": Attr[str]} | {name: Attr[of] for name, of in annotations.items()},
        "__module__": __name__,
        "pk": partition_key(),
        "sk": sort_key(template=template),
        **{name: field(from_key=True) for name in annotations},
        **fields,
    }
    return type(Model)("Row", (Model,), body, table="key-parsing")


# ---- declarations -----------------------------------------------------------------------------

DOUBTFUL: dict[str, tuple[str | KeyTemplate, dict[str, Any], dict[str, Any], str]] = {
    "values that touch": ("A#{a}{b}", {"a": str, "b": str}, {}, "no separator .* stands between a and b"),
    "letters between": ("A#{a}x{b}", {"a": str, "b": str}, {}, "no separator .* stands between a and b"),
    "two open values": (
        KeyTemplate("A#{a}#{b}", allow_separators=["a", "b"]),
        {"a": str, "b": str},
        {},
        "more than one value may hold a separator: a .*; b ",
    ),
    "a separator in two times": ("{a}:{b}", {"a": datetime, "b": datetime}, {}, "may hold ':'"),
    "a separator in two ids": ("{a}-{b}", {"a": UUID, "b": UUID}, {}, "may hold '-'"),
    "a format that loses a part": ("A#{a:%Y-%m}", {"a": datetime}, {}, "'%Y-%m' may leave a part of the value out"),
    "a format of text": ("A#{a:>5}", {"a": str}, {}, "may leave a part of the value out"),
    "a format of a number that is no width": ("A#{a:x}", {"a": int}, {}, "may leave a part of the value out"),
    "a yes or no as a number": ("A#{a:d}", {"a": bool}, {}, "may leave a part of the value out"),
    "binary": ("A#{a}", {"a": bytes}, {}, "has no text of its own in a key"),
    "a map": ("A#{a}", {"a": dict[str, int]}, {}, "has no text of its own in a key"),
    "optional": ("A#{a}", {"a": str | None}, {}, "always has a value"),
    "no template reads it": ("A#{a}", {"a": str, "b": str}, {}, r"neither partition_key\(template="),
    "unique": ("A#{a}", {"a": str}, {"a": field(from_key=True, unique=True)}, "unique=True needs a stored attribute"),
    "another word": (
        "A#{a}",
        {"a": str},
        {"a": field(from_key=cast("bool", "always"))},
        "must be True, False or 'if_missing'",
    ),
    "a key with a codec": (
        "A#{a}",
        {"a": str},
        {"sk": sort_key(template="A#{a}", codec=Reversed())},
        "without a codec=",
    ),
    "an index key": (
        "A#{a}",
        {"a": str},
        {"by_a": dynamoxy.GlobalIndex(partition_key="a")},
        r"declare the index on an attribute that every item stores, such as field\(template='\{a\}'\)",
    ),
    "a projection": (
        "A#{a}",
        {"a": str},
        {"by": dynamoxy.GlobalIndex(partition_key="sk", projection=dynamoxy.Projection.include("a"))},
        "leave it out",
    ),
}


@pytest.mark.parametrize("case", DOUBTFUL.values(), ids=DOUBTFUL)
def test_a_declaration_that_leaves_doubt_is_refused_with_the_class(
    case: tuple[str | KeyTemplate, dict[str, Any], dict[str, Any], str],
) -> None:
    template, annotations, fields, message = case
    with pytest.raises(TypeError, match=message):
        define(template, annotations, **fields)


def test_a_value_that_dynamoxy_makes_is_not_read_from_the_key() -> None:
    def row() -> None:
        class Row(PydanticModel, table="key-parsing"):
            pk: Annotated[str | None, dynamoxy.PartitionKey(template="A#{at}")] = None
            at: Annotated[datetime, dynamoxy.CreatedAt(), dynamoxy.FromKey()]

        schema_of(Row)

    def key_row() -> None:
        class KeyRow(PydanticModel, table="key-parsing"):
            pk: Annotated[str | None, dynamoxy.PartitionKey(template="A#{a}"), dynamoxy.FromKey()] = None
            a: str

        schema_of(KeyRow)

    with pytest.raises(TypeError, match=r"Row\.at: a field created_at\(\), set by dynamoxy cannot be read from the "):
        row()
    with pytest.raises(TypeError, match=r"KeyRow\.pk: from_key is for the fields that a key template reads"):
        key_row()


def test_a_stored_time_whose_format_holds_the_separator_leaves_doubt_about_its_neighbours() -> None:
    fields = {"day": datetime, "a": str}
    row = define("{day:%d#%m}#{a}", fields, day=field())
    item = {"pk": "p", "sk": "24#12#x", "day": "2026-12-24T00:00:00+00:00"}
    assert row.from_item(item).a == "x"
    with pytest.raises(TypeError, match=r"more than one value may hold a separator: day .*; a "):
        define(KeyTemplate("{day:%d#%m}#{a}", allow_separators=["a"]), fields, day=field())


def test_the_error_says_where_and_what_to_change() -> None:
    with pytest.raises(TypeError) as failure:
        define("A#{a}{b}", {"a": str, "b": str})
    assert str(failure.value) == (
        "Row.sk: a, b cannot be read from keys of 'A#{a}{b}' without doubt: no separator (a character that is no "
        "letter or digit, such as '#') stands between a and b. Declare the key without a template, and build and read "
        "it in your code"
    )


def test_pydantic_models_are_refused_with_the_class_too() -> None:
    with pytest.raises(TypeError, match="stands between a and b"):

        class Row(PydanticModel, table="key-parsing"):
            pk: Annotated[str | None, dynamoxy.PartitionKey(template="{a}{b}")] = None
            a: Annotated[str, dynamoxy.FromKey()]
            b: str


class Inner(dynamoxy.Document):
    a: Attr[str] = field(from_key=True)


class Nested(PydanticModel, table="key-parsing"):
    pk: Annotated[str | None, dynamoxy.PartitionKey(template="A#{a}")] = None
    a: Annotated[str, dynamoxy.FromKey()]


@pytest.mark.parametrize("inner", [Inner, list[Inner], Nested, dict[str, Nested] | None])
def test_a_nested_object_has_no_key(inner: Any) -> None:
    class Outer(Model, table="key-parsing"):
        pk: Attr[str] = partition_key()
        inner: Attr[inner]  # type: ignore[valid-type]

    Outer.__annotations__["inner"] = Attr[inner]
    with pytest.raises(TypeError, match=r"Outer\.inner: (Inner|Nested)\.a is read from the key"):
        schema_of(Outer)


def test_a_field_may_be_stored_though_its_neighbour_is_not() -> None:
    row = define("A#{a}#{b}", {"a": str, "b": int}, b=field())
    item = {"pk": "p", "sk": "A#x#7", "b": 8}
    loaded: Any = row.from_item(item)
    assert (loaded.a, loaded.b) == ("x", 8)
    with pytest.raises(dynamoxy.ItemDecodeError, match="from_key=True"):
        row.from_item({"pk": "p", "sk": "A#x#7"})


def test_templates_that_start_alike_tell_their_items_apart() -> None:
    order, line = define("ORDER#{o}", {"o": str}), define("ORDER#{o}#LINE#{n}", {"o": str, "n": int})
    assert order.from_item({"pk": "p", "sk": "ORDER#5"}).o == "5"
    assert line.from_item({"pk": "p", "sk": "ORDER#5#LINE#1"}).n == 1
    with pytest.raises(dynamoxy.ItemDecodeError, match="does not have the form of its template"):
        order.from_item({"pk": "p", "sk": "ORDER#5#LINE#1"})
    with pytest.raises(dynamoxy.ItemDecodeError, match="does not have the form of its template"):
        line.from_item({"pk": "p", "sk": "ORDER#5"})


def test_a_field_in_both_keys_must_agree() -> None:
    row = define("A#{a}#{a}", {"a": str}, pk=partition_key(template="P#{a}"))
    assert row.from_item({"pk": "P#x", "sk": "A#x#x"}).a == "x"
    for item in ({"pk": "P#x", "sk": "A#x#secret"}, {"pk": "P#secret", "sk": "A#x#x"}):
        with pytest.raises(dynamoxy.ItemDecodeError, match="two values of a") as failure:
            row.from_item(item)
        assert "secret" not in str(failure.value)


def test_a_field_twice_in_one_key_must_agree() -> None:
    row = define("A#{a}#{a}", {"a": str})
    assert row.from_item({"pk": "p", "sk": "A#x#x"}).a == "x"
    with pytest.raises(dynamoxy.ItemDecodeError, match="two values of a"):
        row.from_item({"pk": "p", "sk": "A#x#y"})


def test_a_negative_zero_reads_back_from_its_key() -> None:
    row = define("A#{a}", {"a": float})
    key = schema_of(row).encode(row(pk="p", a=-0.0))
    assert str(row.from_item(key).a) == str(float(key["sk"].removeprefix("A#")))


def test_an_applications_codec_is_checked_as_the_key_is_written() -> None:
    row = define("A#{a}#{b}", {"a": bytes, "b": str}, a=field(from_key=True, codec=Reversed()))
    schema = schema_of(row)
    assert schema.encode(row(pk="p", a=b"abc", b="x"))["sk"] == "A#cba#x"
    assert row.from_item({"pk": "p", "sk": "A#cba#x"}).a == b"abc"
    with pytest.raises(dynamoxy.ValidationError, match=r"Row\.sk: .*could not be read back") as failure:
        schema.encode(row(pk="p", a=b"se#cret", b="x"))
    assert "cret" not in str(failure.value)


class Lowered(PydanticModel, table="key-parsing"):
    pk: Annotated[str | None, dynamoxy.PartitionKey(template="U#{email}")] = None
    email: Annotated[str, dynamoxy.FromKey(), pydantic.AfterValidator(str.lower), pydantic.Field(max_length=20)]


def test_a_text_that_the_validators_change_is_another_form() -> None:
    lowered = define("U#{email}", {"email": str}, email=field(from_key=True, validators=(str.lower,), max_length=20))
    for model, key in ((lowered, "sk"), (Lowered, "pk")):
        rest = {"pk": "p"} if key == "sk" else {}
        assert model.from_item({**rest, key: "U#ada@x.com"}).email == "ada@x.com"
        with pytest.raises(dynamoxy.ItemDecodeError, match=f"{key}: .*another form than the field writes") as failure:
            model.from_item({**rest, key: "U#Ada@x.com"})
        assert "Ada" not in str(failure.value)
    # A constraint is not a form: native models read such values, and pydantic says what is wrong.
    assert lowered.from_item({"pk": "p", "sk": "U#" + "a" * 21}).email == "a" * 21
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"email: .*at most 20"):
        Lowered.from_item({"pk": "U#" + "a" * 21})


# ---- rendering and parsing agree --------------------------------------------------------------

plain = st.text(max_size=12)
moments = st.datetimes(timezones=st.sampled_from([UTC, timezone(timedelta(hours=5, minutes=30))]))
decimals = st.decimals(allow_nan=False, allow_infinity=False, min_value=-(10**20), max_value=10**20, places=6)
VALUES: dict[Any, st.SearchStrategy[Any]] = {
    str: plain,
    int: st.integers(-(10**37), 10**37),
    bool: st.booleans(),
    float: st.floats(allow_nan=False, allow_infinity=False, min_value=-1e100, max_value=1e100),
    Decimal: decimals,
    datetime: moments,
    date: st.dates(),
    timedelta: st.timedeltas(),
    UUID: st.uuids(),
    Size: st.sampled_from(Size),
    Level: st.sampled_from(Level),
    Literal["a", "b-c"]: st.sampled_from(["a", "b-c"]),
    Literal[1, 2]: st.sampled_from([1, 2]),
}
KINDS = list(VALUES)
ROWS: dict[Any, Any] = {}


def row_of(template: str, kinds: tuple[Any, ...], opened: str | None) -> Any:
    """The model of a drawn declaration (``None``: refused), built once."""
    name = (template, tuple(map(repr, kinds)), opened)
    if name not in ROWS:
        declared = KeyTemplate(template, allow_separators=[opened]) if opened else KeyTemplate(template)
        try:
            ROWS[name] = define(declared, dict(zip("abc", kinds, strict=False)))
        except TypeError as error:
            assert "without doubt" in str(error)  # noqa: PT017 - the refusal of a template, and no other
            ROWS[name] = None
    return ROWS[name]


TEMPLATES = [
    "{a}",
    "K#{a}",
    "K#{a}#{b}",
    "{a}|{b}#",
    "K#{a}#L#{b}#{c}",
    "{a}#x{b}x#{c}",
    "{a}-{b}",
    "{a}.{b}:{c}",
    "K{a}",
]


@settings(deadline=None, max_examples=600)
@given(data=st.data())
def test_a_rendered_key_parses_to_its_values(data: st.DataObject) -> None:
    template = data.draw(st.sampled_from(TEMPLATES))
    count = template.count("{")
    kinds = tuple(data.draw(st.tuples(*[st.sampled_from(KINDS)] * count)))
    opened = data.draw(
        st.sampled_from([None, *(name for name, kind in zip("abc", kinds, strict=False) if kind is str)])
    )
    row = row_of(template, kinds, opened)
    assume(row is not None)
    assert row is not None
    values = {name: data.draw(VALUES[kind]) for name, kind in zip("abc", kinds, strict=False)}
    schema = schema_of(row)
    try:
        item = schema.encode(row(pk="p", **values))
    except dynamoxy.ValidationError as error:
        # A separator in text, or an empty key: refused with a message of its own, never by the check of the parser.
        assert "could not be read back" not in str(error)  # noqa: PT017
        return
    if item.get("sk") == "":
        return
    assert set(item) == {"pk", "sk"} | ({"_wid"} & set(item))
    loaded: Any = row.from_item(item)
    for name, value in values.items():
        assert getattr(loaded, name) == schema.codecs[name].decode(schema.codecs[name].encode(value))
        assert type(getattr(loaded, name)) is type(value)
    assert schema.encode(loaded)["sk"] == item["sk"]


SHAPES: list[tuple[str, tuple[Any, ...]]] = [
    ("EVT#{a}#{b}", (datetime, UUID)),
    ("EVT#{a:06d}#{b}", (int, Decimal)),
    ("{a}", (float,)),
    ("{a}#{b}#{c}", (timedelta, date, bool)),
    ("{a}#{b}#{c}", (Size, Level, str)),
]
pieces = st.sampled_from(
    [
        *[
            "EVT",
            "#",
            "-",
            "0",
            "7",
            "000007",
            "2026-05-01",
            "T12:00:00",
            "Z",
            "+00:00",
            ".5",
            "1e5",
            "1e999999999",
            "NaN",
            "Infinity",
            "True",
            "s",
            "x-l",
            "1_0",
        ],
        *(" ", "\n", "\x00", "\u0661", "9" * 5000, str(UUID(int=10))),
    ]
)
stored_keys = st.one_of(
    st.text(max_size=30), st.lists(pieces, max_size=8).map("".join), st.integers(), st.binary(max_size=5), st.none()
)


@settings(deadline=None, max_examples=600)
@given(shape=st.sampled_from(SHAPES), key=stored_keys, start=st.sampled_from(["", "EVT#"]))
def test_no_stored_key_crashes_the_parser(shape: tuple[str, tuple[Any, ...]], key: Any, start: str) -> None:
    row = row_of(*shape, None)
    assert row is not None
    schema = schema_of(row)
    sk = start + key if isinstance(key, str) else key
    try:
        loaded = schema.decode({"pk": "p", "sk": sk})
    except dynamoxy.ItemDecodeError as error:
        assert all(problem.path == "sk" for problem in error.errors)  # noqa: PT017
        return
    # What is accepted is what the model writes for the values it read.
    assert schema.encode(loaded)["sk"] == sk


@pytest.mark.parametrize("part", ["#", "a", "a#", "EVT#", "0", "-"])
def test_a_long_key_takes_linear_time(part: str) -> None:
    template = KeyTemplate("{a}#EVT#{b}#{c}", allow_separators=["a"])
    schema = schema_of(define(template, {"a": str, "b": str, "c": int}))
    item = {"pk": "p", "sk": part * (200_000 // len(part))}
    started = time.perf_counter()
    with pytest.raises(dynamoxy.ItemDecodeError):
        schema.decode(item)
    assert time.perf_counter() - started < 5  # quadratic time would take minutes


# ---- the option is checked where the class is defined -------------------------------------------


def test_annotations_of_classes_declared_later_are_checked_on_first_use() -> None:
    namespace: dict[str, Any] = {}
    exec(
        "from __future__ import annotations\n"
        "from dynamoxy import Attr, Model, field, partition_key\n"
        "class Row(Model, table='key-parsing'):\n"
        "    pk: Attr[str] = partition_key(template='{a}{b}')\n"
        "    a: Attr[str] = field(from_key=True)\n"
        "    b: Attr[Later]\n",
        namespace,
    )
    with pytest.raises((TypeError, NameError)):
        schema_of(namespace["Row"])


def test_an_abstract_base_may_declare_the_fields() -> None:
    class Base(Model, abstract=True):
        pk: Attr[str] = partition_key(template="TENANT#{tenant}")
        tenant: Attr[str] = field(from_key=True)

    class Row(Base, table="key-parsing"):
        sk: Attr[str] = sort_key(template="ROW#{n}")
        n: Attr[int] = field(from_key=True)

    row = Row.from_item({"pk": "TENANT#t", "sk": "ROW#4"})
    assert (row.tenant, row.n) == ("t", 4)


def test_a_subclass_of_text_codecs_is_the_applications() -> None:
    class Upper(StrCodec):
        """Writes other text than it is given."""

        def encode(self, value: str) -> str:
            return value.upper()

        def decode(self, value: Any) -> str:
            return value.lower()

    row = define("A#{a}", {"a": str}, a=field(from_key=True, codec=Upper()))
    assert row.from_item({"pk": "p", "sk": "A#ADA"}).a == "ada"
    with pytest.raises(dynamoxy.ItemDecodeError, match="another form than the field writes"):
        row.from_item({"pk": "p", "sk": "A#Ada"})


def test_the_marker_shows_its_mode() -> None:
    assert repr(dynamoxy.FromKey()) == "FromKey()"
    assert repr(dynamoxy.FromKey("if_missing")) == "FromKey('if_missing')"
