"""Codecs: how Python types are stored, validated and read back."""

from __future__ import annotations

import decimal
import enum
import time
import uuid
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal, TypedDict, override

import pydantic
import pytest
from hypothesis import given
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import Attr, JsonValue, _core, codecs
from dynamoxy._utils import number_text, stored_identity
from dynamoxy.codecs import DateTimeCodec, DecimalCodec, IntCodec, resolve_codec


class Color(enum.StrEnum):
    RED = "red"
    BLUE = "blue"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 2


class OnOff(enum.Enum):
    ON = True
    OFF = False


class Shade(enum.Enum):
    """A plain enum, whose members are not their values."""

    DARK = "dark"
    LIGHT = "light"


MOMENT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def round_trip(annotation: Any, value: Any) -> Any:
    codec = resolve_codec(annotation)
    return codec.decode(codec.encode(codec.validate(value)))


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        (str, "hello"),
        (int, 42),
        (float, 1.5),
        (Decimal, Decimal("12.345")),
        (bool, True),
        (bytes, b"\x00\x01"),
        (date, date(2026, 1, 2)),
        (timedelta, timedelta(hours=1, microseconds=5)),
        (uuid.UUID, uuid.UUID("12345678-1234-5678-1234-567812345678")),
        (Color, Color.BLUE),
        (Level, Level.HIGH),
        (Literal["a", "b"], "b"),
        (Literal["a", None], "a"),  # noqa: PYI061 - the spelling under test
        (Literal["a", None], None),  # noqa: PYI061
        (Literal[Shade.DARK], Shade.DARK),
        (Literal[Shade.DARK, "x"], "x"),
        (list[int], [1, 2, 3]),
        (tuple[str, ...], ("a", "b")),
        (set[str], {"a", "b"}),
        (frozenset[int], frozenset({1, 2})),
        (set[bytes], {b"x"}),
        (dict[str, int], {"a": 1}),
        (dict[str, list[Color]], {"a": [Color.RED]}),
        (int | None, None),
        (int | None, 5),
        (Any, {"nested": [1, "x", None]}),
    ],
)
def test_values_round_trip(annotation: Any, value: Any) -> None:
    assert round_trip(annotation, value) == value


def test_datetimes_are_sortable_utc_text() -> None:
    codec = resolve_codec(datetime)
    oslo = timezone(timedelta(hours=2))
    stored = codec.encode(codec.validate(datetime(2026, 5, 1, 12, 0, tzinfo=oslo)))
    assert stored == "2026-05-01T10:00:00.000000+00:00"
    earlier = codec.encode(datetime(2026, 5, 1, 9, 59, 59, 999999, tzinfo=UTC))
    assert earlier < stored, "fixed-width UTC text sorts like time"
    assert codec.decode(stored) == datetime(2026, 5, 1, 10, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="naive datetimes"):
        codec.validate(datetime(2026, 1, 1))


def test_datetimes_with_a_z_suffix() -> None:
    codec = codecs.DateTimeCodec("iso_z")
    oslo = timezone(timedelta(hours=2))
    stored = codec.encode(codec.validate(datetime(2026, 10, 13, 10, 48, 47, 966937, tzinfo=oslo)))
    assert stored == "2026-10-13T08:48:47.966937Z"
    assert codec.encode(datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)) == "2026-10-13T08:48:47.000000Z"
    assert codec.decode(stored) == datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)
    assert codec.decode(stored).tzinfo is UTC
    assert (codec.dynamo_type, codec.key_type()) == ("S", "S")
    with pytest.raises(ValueError, match="naive datetimes"):
        codec.validate(datetime(2026, 1, 1))


@pytest.mark.parametrize("format", ["iso", "iso_z", "epoch", "epoch_ms"])
@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        ("2026-10-13T08:48:47.966937Z", datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)),
        ("2026-10-13T08:48:47.966937+00:00", datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)),
        ("2026-10-13T08:48:47.000000Z", datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)),
        ("2026-10-13T08:48:47Z", datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)),
        ("2026-10-13T08:48:47.966Z", datetime(2026, 10, 13, 8, 48, 47, 966000, tzinfo=UTC)),
        ("2026-10-13t08:48:47.966937z", datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)),
        ("2026-10-13T10:48:47.966937+02:00", datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)),
    ],
)
def test_iso_text_is_read_in_either_style(format: codecs.DateTimeFormat, stored: str, expected: datetime) -> None:
    decoded = codecs.DateTimeCodec(format).decode(stored)
    assert decoded == expected
    assert decoded.utcoffset() is not None


def test_epoch_datetimes() -> None:
    epoch = codecs.DateTimeCodec("epoch")
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    assert epoch.encode(moment) == 1767225600
    assert epoch.decode(1767225600) == moment
    assert epoch.dynamo_type == "N"
    milliseconds = codecs.DateTimeCodec("epoch_ms")
    assert milliseconds.encode(moment) == 1767225600000
    assert milliseconds.decode(1767225600000) == moment
    with pytest.raises(ValueError, match="format must be one of 'iso', 'iso_z', 'epoch', 'epoch_ms', got 'weekly'"):
        codecs.DateTimeCodec("weekly")  # type: ignore[arg-type]


def test_epoch_datetimes_are_exact() -> None:
    milliseconds = codecs.DateTimeCodec("epoch_ms")
    # As a float, this timestamp is 2183226373.4109998: truncated, it would be stored 1 ms early.
    moment = datetime(2039, 3, 8, 19, 46, 13, 411000, tzinfo=UTC)
    assert milliseconds.encode(moment) == 2183226373411
    assert milliseconds.decode(2183226373411) == moment
    assert milliseconds.encode(milliseconds.decode(1095954883735)) == 1095954883735, "loading and saving keeps it"
    seconds = codecs.DateTimeCodec("epoch")
    assert seconds.encode(datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=UTC)) == -1, "rounded down before 1970 too"
    assert seconds.decode(Decimal("1767225600.25")) == datetime(2026, 1, 1, 0, 0, 0, 250000, tzinfo=UTC)
    assert seconds.decode(1767225600) == datetime(2026, 1, 1, tzinfo=UTC)


@given(st.integers(min_value=-(10**12), max_value=253402300799999))
def test_epoch_milliseconds_round_trip(stored: int) -> None:
    codec = codecs.DateTimeCodec("epoch_ms")
    moment = codec.decode(stored)
    assert codec.encode(moment) == stored
    assert codec.decode(codec.encode(moment)) == moment


def test_datetime_format_of_resolved_codecs() -> None:
    moment = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert resolve_codec(datetime, datetime_format="iso_z").encode(moment) == "2026-01-02T03:04:05.000000Z"
    nested = resolve_codec(list[datetime] | None, datetime_format="iso_z")
    assert nested.encode([moment]) == ["2026-01-02T03:04:05.000000Z"]
    assert resolve_codec(dict[str, datetime], datetime_format="epoch").encode({"at": moment}) == {"at": 1767323045}
    explicit = Annotated[datetime, codecs.UseCodec(codecs.DateTimeCodec("iso"))]
    assert resolve_codec(explicit, datetime_format="iso_z").encode(moment) == "2026-01-02T03:04:05.000000+00:00"


type Moment = datetime


class Moments(pydantic.RootModel[list[datetime]]):
    pass


@pytest.mark.parametrize(
    ("annotation", "value", "stored"),
    [
        (Annotated[datetime, "a comment"], MOMENT, 1767323045),
        (Moment, MOMENT, 1767323045),
        (Annotated[Moment | None, "a comment"], MOMENT, 1767323045),
        (tuple[datetime, ...], (MOMENT,), [1767323045]),
        (set[datetime], {MOMENT}, {1767323045}),
        (frozenset[Moment], frozenset({MOMENT}), {1767323045}),
        (dict[str, list[datetime]], {"at": [MOMENT]}, {"at": [1767323045]}),
        (Moments, Moments([MOMENT]), [1767323045]),
    ],
    ids=str,
)
def test_a_datetime_format_reaches_every_datetime_of_a_field(annotation: Any, value: Any, stored: Any) -> None:
    codec = resolve_codec(annotation, datetime_format="epoch")
    assert codec.encode(codec.validate(value)) == stored
    assert codec.decode(stored) == value


class Options(TypedDict):
    size: int


class Address(str):
    __slots__ = ()


def test_annotations_without_element_types_take_any_values() -> None:
    for annotation, value, stored in (
        (list, [1, "a"], [1, "a"]),
        (tuple, (1, "a"), [1, "a"]),
        (dict, {"a": [1]}, {"a": [1]}),
        (Options, {"size": 1}, {"size": 1}),
        (Address, Address("x"), "x"),
    ):
        codec = resolve_codec(annotation)
        assert codec.encode(codec.validate(value)) == stored
        assert codec.decode(stored) == value


def test_a_json_codec_uses_the_functions_given() -> None:
    codec = codecs.JsonCodec(
        dumps=lambda value: pydantic.TypeAdapter(Any).dump_json(value).decode(),
        loads=lambda text: {"read": text},
    )
    assert codec.validate({"day": date(2026, 1, 2)}) == {"day": date(2026, 1, 2)}
    assert codec.encode({"day": date(2026, 1, 2)}) == '{"day":"2026-01-02"}'
    assert codec.decode("{}") == {"read": "{}"}


@pytest.mark.parametrize(
    ("annotation", "value", "message"),
    [
        (str, 1, "expected str"),
        (int, True, "expected int"),
        (int, "1", "expected int"),
        (float, "x", "expected float"),
        (float, float("nan"), "cannot store nan"),
        (Decimal, Decimal("NaN"), "cannot store"),
        (bool, 1, "expected bool"),
        (bytes, "x", "expected bytes"),
        (date, datetime(2026, 1, 1, tzinfo=UTC), "expected date"),
        (uuid.UUID, "not-a-uuid", "expected UUID"),
        (Color, "green", "one of 'red', 'blue'"),
        (Literal[1, "a"], True, "expected one of"),
        (Literal[Shade.DARK], "dark", "expected one of"),
        (int, Decimal("Infinity"), "expected int"),
        (int, Decimal("-Infinity"), "expected int"),
        (int, Decimal("NaN"), "expected int"),
        (int, Decimal("sNaN"), "expected int"),
        (list[int], [1, "2"], r"\[1\]: expected int"),
        (dict[str, int], {"a": "b"}, r"\.<key 0>: expected int"),
        (dict[str, int], {1: 1}, "map keys must be str"),
        (dict[str, int], {"": 1}, "a map key must not be empty"),
        (set[str], ["a"], "expected set"),
        (list[str], "abc", "expected list"),  # not its letters
        (list[bytes], b"abc", "expected list"),
        (list[str], {"a": 1}, "expected list"),
        (tuple[str, ...], "abc", "expected list"),
        (set[str], "abc", "expected set"),
        (dict[str, str], [("a", "b")], "expected dict"),
        (date, "2026-01-02", "expected date"),
        (datetime, "2026-01-02T00:00:00Z", "expected datetime"),
        (Decimal, (0, (1, 5), 0), "expected Decimal"),  # what Decimal() itself takes
        (JsonValue, float("inf"), "NaN or infinite"),
        (JsonValue, {"a": [float("nan")]}, "NaN or infinite"),
    ],
)
def test_invalid_values_are_rejected(annotation: Any, value: Any, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        resolve_codec(annotation).validate(value)


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        (str, 4155550123),
        (int, "ada@example.com"),
        (Decimal, "ada@example.com"),
        (uuid.UUID, "ada@example.com"),
        (Color, "ada@example.com"),
        (Literal["a", "b"], "ada@example.com"),
        (list[int], ["ada@example.com"]),
        (dict[str, int], {"a": "ada@example.com"}),
        (dict[str, int], {4155550123: 1}),
    ],
)
def test_messages_name_types_not_values(annotation: Any, value: Any) -> None:
    # Values may be personal data, and messages end up in logs.
    with pytest.raises(ValueError, match=r"expected|map keys") as caught:
        resolve_codec(annotation).validate(value)
    assert "ada@example.com" not in str(caught.value)
    assert "4155550123" not in str(caught.value)


def test_values_are_taken_as_the_plain_type_that_a_read_returns() -> None:
    for annotation, taken, held in (
        (bytes, bytearray(b"x"), b"x"),
        (bytes, memoryview(b"x"), b"x"),
        (uuid.UUID, "12345678-1234-5678-1234-567812345678", uuid.UUID("12345678-1234-5678-1234-567812345678")),
        (Any, Level.HIGH, 2),
        (Any, Color.RED, "red"),
        (OnOff, True, OnOff.ON),
        (tuple[int, ...], [1, 2], (1, 2)),
        (list[int], (1, 2), [1, 2]),
        (frozenset[int], {1}, frozenset({1})),
    ):
        codec = resolve_codec(annotation)
        value = codec.validate(taken)
        assert (value, type(value)) == (held, type(held))
        assert codec.decode(codec.encode(value)) == value
    given_bytes = bytearray(b"x")
    held_bytes = resolve_codec(bytes).validate(given_bytes)
    given_bytes[0] = 0
    assert held_bytes == b"x", "a copy"


def test_numbers_are_normalized() -> None:
    assert resolve_codec(int).validate(Decimal(5)) == 5
    assert resolve_codec(Decimal).validate(1.1) == Decimal("1.1")
    assert resolve_codec(Decimal).validate("2.50") == Decimal("2.50")
    assert resolve_codec(float).decode(Decimal("0.5")) == 0.5


# Stored values of another type, or that the declared type cannot hold, are refused: converting
# them would change them silently on the next write (or read another item's key).
@pytest.mark.parametrize(
    ("annotation", "stored"),
    [
        (int, Decimal("2.5")),
        (int, 2.5),
        (int, True),
        (int, "5"),
        (bool, "false"),
        (bool, 0),
        (str, 5),
        (str, True),
        (str, b"x"),
        (float, "1.5"),
        (float, True),
        (Decimal, "1.5"),
        (Decimal, False),
        (bytes, "eA=="),
        (datetime, 1_700_000_000),
        (DateTimeCodec("epoch"), True),
        (date, 20260101),
        (timedelta, "60"),
        (timedelta, True),
        (uuid.UUID, 5),
        (Color, 5),
        (Level, Decimal("2.9")),
        (Level, True),
        (Literal[1, 2], Decimal("1.5")),
        (Literal[1, 2], 3),
        (Literal["a", "b"], "c"),
        (Literal[Shade.DARK], "light"),
        (Literal[Shade.DARK], Shade.DARK),
        (list[int], "abc"),
        (list[int], {1, 2}),
        (list[int], [1, Decimal("2.5")]),
        (set[str], "abc"),
        (set[str], ["a"]),
        (dict[str, int], [("a", 1)]),
        (dict[str, int], {"a": Decimal("1.5")}),
        (int | str, Decimal("2.5")),
        (int | str, True),
        (str | bytes, 5),
        (codecs.JsonCodec(), b"{}"),
    ],
)
def test_decoding_refuses_what_the_type_cannot_hold(annotation: Any, stored: Any) -> None:
    codec = annotation if isinstance(annotation, codecs.Codec) else resolve_codec(annotation)
    with pytest.raises(ValueError, match=r"expected|got"):
        codec.decode(stored)


@pytest.mark.parametrize(
    ("annotation", "stored", "decoded"),
    [
        (int, 5, 5),
        (int, Decimal("5.0"), 5),  # items built in Python (boto3 reads every number as Decimal)
        (int, 5.0, 5),
        (int, Level.HIGH, 2),
        (float, 5, 5.0),
        (Decimal, 5, Decimal(5)),
        (Decimal, 0.1, Decimal("0.1")),
        (str, Color.RED, "red"),
        (bytes, bytearray(b"x"), b"x"),
        (Level, Decimal(2), Level.HIGH),
        (Literal[1, 2], Decimal(2), 2),
        (Literal[Shade.DARK, Shade.LIGHT], "light", Shade.LIGHT),
        (Literal[Color.RED], "red", "red"),
        (timedelta, Decimal("86400000.000001"), timedelta(days=1000, microseconds=1)),
        (DateTimeCodec("epoch"), "2026-01-02T03:04:05Z", datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)),
        (set[str], None, set()),
        (int | str, 5, 5),
        (int | float, Decimal("2.5"), 2.5),
        (Decimal | str, 5, Decimal(5)),
        (int | bool, True, True),
        (int | bool, 1, 1),
        (int | bytes, bytearray(b"x"), b"x"),
        (Decimal | str, 0.1, Decimal("0.1")),
        (Literal[True, False], False, False),
        (Literal[b"x", b"y"], bytearray(b"y"), b"y"),
        (OnOff, True, OnOff.ON),
        (tuple[Any, ...], [1, "a"], (1, "a")),
        (list[Any], [1, "a"], [1, "a"]),
        (frozenset[str], {"a"}, frozenset({"a"})),
        (JsonValue, {"a": [Decimal("1.5"), 2]}, {"a": [1.5, 2]}),
    ],
)
def test_decoding_keeps_what_the_type_holds(annotation: Any, stored: Any, decoded: Any) -> None:
    codec = annotation if isinstance(annotation, codecs.Codec) else resolve_codec(annotation)
    result = codec.decode(stored)
    assert result == decoded
    assert type(result) is type(decoded)


def test_literal_members_of_plain_enums_are_stored_as_their_values() -> None:
    codec = resolve_codec(Literal[Shade.DARK, Shade.LIGHT])
    assert codec.dynamo_type == "S"
    assert codec.encode(codec.validate(Shade.LIGHT)) == "light"
    assert codec.key_type() == "S"


def test_literal_members_need_values_dynamodb_can_store() -> None:
    class Odd(enum.Enum):
        POINT = (1, 2)

    with pytest.raises(TypeError, match=r"cannot store the literal <Odd.POINT: \(1, 2\)>"):
        resolve_codec(Literal[Odd.POINT])


def test_unions_refuse_booleans_unless_they_name_bool() -> None:
    with pytest.raises(ValueError, match=r"expected int \| str, got bool"):
        resolve_codec(int | str).validate(True)
    assert resolve_codec(int | bool).validate(True) is True


def test_empty_sets_are_not_stored() -> None:
    codec = resolve_codec(set[str])
    assert codec.encode(set()) is None
    assert codec.decode(None) == set()
    assert codec.dynamo_type == "SS"
    assert resolve_codec(set[int]).dynamo_type == "NS"
    assert resolve_codec(set[bytes]).dynamo_type == "BS"


def test_key_types() -> None:
    assert resolve_codec(str).key_type() == "S"
    assert resolve_codec(int).key_type() == "N"
    assert resolve_codec(bytes).key_type() == "B"
    assert resolve_codec(datetime).key_type() == "S"
    assert resolve_codec(Color).key_type() == "S"
    assert resolve_codec(Level).key_type() == "N"
    assert resolve_codec(int | None).key_type() == "N"
    assert resolve_codec(bool).key_type() is None
    assert resolve_codec(list[int]).key_type() is None


def test_json_codec_stores_one_string() -> None:
    codec = codecs.JsonCodec()
    stored = codec.encode({"b": [1, 2.5], "a": None})
    assert stored == '{"a":null,"b":[1,2.5]}'
    assert codec.decode(stored) == {"a": None, "b": [1, 2.5]}
    with pytest.raises(ValueError, match="not JSON-serializable"):
        codec.validate({"x": object()})


def test_any_values_can_read_their_fractions_as_floats() -> None:
    stored = {
        "ratio": Decimal("0.5"),
        "n": 3,
        "rows": [{"x": Decimal("1.25")}, "s", None, True],
        "ns": {Decimal("2.5"), 1},
    }
    assert codecs.AnyCodec().decode(stored) == stored, "Decimal by default: every stored number exactly"
    decoded = codecs.AnyCodec(numbers="float").decode(stored)
    assert decoded == {"ratio": 0.5, "n": 3, "rows": [{"x": 1.25}, "s", None, True], "ns": {2.5, 1}}
    assert type(decoded["ratio"]) is float
    assert type(decoded["n"]) is int, "whole numbers stay int, as JSON reads them"
    assert type(codecs.AnyCodec(numbers="float").decode(Decimal("12.0"))) is int
    assert codecs.DictCodec(codecs.AnyCodec(numbers="float")).decode({"a": Decimal("0.1")}) == {"a": 0.1}
    with pytest.raises(ValueError, match="numbers must be 'decimal' or 'float'"):
        codecs.AnyCodec(numbers="int")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="applies to values of any type"):
        codecs.AnyCodec((int, float), numbers="float")


def test_json_values_are_stored_as_dynamodb_types_and_read_as_json() -> None:
    for annotation in (codecs.JsonValue, pydantic.JsonValue):
        codec = resolve_codec(annotation)
        assert isinstance(codec, codecs.OptionalCodec), "None is a JSON value: no attribute at the top"
        assert isinstance(codec.inner, codecs.JsonValueCodec)
    payload = resolve_codec(dict[str, codecs.JsonValue])
    assert payload.describe() == "dict[str, JsonValue | None]"
    value = {"ratio": 0.5, "rows": ({"x": 1}, Color.RED), "none": None, "flag": False}
    assert payload.validate(value) == {"ratio": 0.5, "rows": [{"x": 1}, "red"], "none": None, "flag": False}
    assert payload.decode({"ratio": Decimal("0.5"), "rows": [{"x": 1}]}) == {"ratio": 0.5, "rows": [{"x": 1}]}
    json_value = codecs.JsonValueCodec()
    for invalid, problem in (
        (Decimal("1.5"), r"^a value of type Decimal is not a JSON value"),
        ({"a": {"b": {1, 2}}}, r"^\.<key 0>\.<key 0>: a value of type set is not a JSON value"),
        ([1, b"x"], r"\[1\]: a value of type bytes is not a JSON value"),
        ({"at": datetime(2026, 1, 1, tzinfo=UTC)}, r"^\.<key 0>: a value of type datetime is not a JSON value"),
        ({1: "x"}, r"map keys must be str, got int"),
        ({"": "x"}, r"^a map key must not be empty"),
        ({"rows": [{"a": 1, "": 2}]}, r"^\.<key 0>\[0\]: a map key must not be empty"),
        ([float("nan")], r"\[0\]: DynamoDB numbers cannot be NaN or infinite"),
    ):
        with pytest.raises(ValueError, match=problem):
            json_value.validate(invalid)
    for stored in ({"a"}, b"x", {"a": [{1, 2}]}, [{"b": b"x"}]):
        with pytest.raises(ValueError, match="expected JsonValue, got"):
            json_value.decode(stored)


def test_annotated_use_codec_wins() -> None:
    codec = codecs.JsonCodec()
    assert resolve_codec(Annotated[dict[str, Any], codecs.UseCodec(codec)]) is codec
    assert isinstance(resolve_codec(Annotated[int, "ignored metadata"]), codecs.IntCodec)


type OptionalJson = Annotated[dict[str, Any] | None, codecs.UseCodec(codecs.JsonCodec())]


@pytest.mark.parametrize(
    "annotation",
    [
        Annotated[dict[str, Any] | None, codecs.UseCodec(codecs.JsonCodec())],
        Annotated[dict[str, Any], codecs.UseCodec(codecs.JsonCodec())] | None,
        OptionalJson,
        OptionalJson | None,
    ],
)
def test_a_codec_given_for_an_optional_type_allows_none(annotation: Any) -> None:
    codec = resolve_codec(annotation)
    assert isinstance(codec, codecs.OptionalCodec)
    assert isinstance(codec.inner, codecs.JsonCodec), "an optional codec is not wrapped again"
    assert codec.validate(None) is None
    assert codec.encode(None) is None, "None is not stored"
    assert codec.decode(codec.encode({"a": [1]})) == {"a": [1]}


def test_literals_that_name_none_are_optional() -> None:
    codec = resolve_codec(Literal["on", "off", None])  # noqa: PYI061 - the spelling under test
    assert isinstance(codec, codecs.OptionalCodec)
    assert codec.validate(None) is None
    assert codec.validate("on") == "on"
    with pytest.raises(ValueError, match="expected one of 'on', 'off'"):
        codec.validate("maybe")
    assert codec.describe() == "Literal['on', 'off'] | None"
    assert codec.key_type() == "S", "a sparse index can use it"
    assert resolve_codec(Literal[1, None] | None).describe() == "Literal[1] | None"  # noqa: PYI061


def test_unsupported_types_suggest_a_codec() -> None:
    with pytest.raises(TypeError, match="pass codec="):
        resolve_codec(complex)
    with pytest.raises(TypeError, match="element type of sets"):
        resolve_codec(set)
    with pytest.raises(TypeError, match="sets can hold"):
        resolve_codec(set[float | None])
    with pytest.raises(TypeError, match="map keys must be str"):
        resolve_codec(dict[int, int])
    with pytest.raises(TypeError, match="variable-length tuples"):
        resolve_codec(tuple[int, str])
    assert isinstance(resolve_codec(int | str), codecs.AnyCodec)
    with pytest.raises(TypeError, match="union"):
        resolve_codec(int | list[int])


def test_descriptions_name_types() -> None:
    assert resolve_codec(dict[str, list[int]]).describe() == "dict[str, list[int]]"
    assert resolve_codec(set[str] | None).describe() == "set[str] | None"
    assert resolve_codec(Color).describe() == "Color"


@given(st.decimals(allow_nan=False, allow_infinity=False, places=6, min_value=-(10**20), max_value=10**20))
def test_decimals_round_trip_exactly(value: Decimal) -> None:
    assert round_trip(Decimal, value) == value


@pytest.mark.parametrize("format", ["iso", "iso_z"])
@given(st.datetimes(timezones=st.just(UTC), min_value=datetime(1971, 1, 1), max_value=datetime(2999, 1, 1)))
def test_datetime_text_order_matches_time_order(format: codecs.DateTimeFormat, moment: datetime) -> None:
    codec = codecs.DateTimeCodec(format)
    later = moment + timedelta(microseconds=1)
    assert codec.encode(moment) < codec.encode(later)
    assert len(codec.encode(moment)) == len(codec.encode(later)), "fixed width"
    assert codec.decode(codec.encode(moment)) == moment


@pytest.mark.parametrize("text", ["1e999999999999", "-1e999999999", "1e-999999999", "1E126", "1E-131"])
def test_numbers_outside_dynamodbs_range_are_refused_before_they_are_expanded(text: str) -> None:
    # Request values: "1e999999999999" is 14 characters, and writing its digits out (format(),
    # int()) took gigabytes of memory and seconds of the event loop's time.
    started = time.perf_counter()
    with pytest.raises(ValueError, match="outside DynamoDB's number range"):
        DecimalCodec().validate(text)
    with pytest.raises(ValueError, match="outside DynamoDB's number range"):
        DecimalCodec().validate(Decimal(text))
    if Decimal(text) == Decimal(text).to_integral_value():
        with pytest.raises(ValueError, match="outside DynamoDB's number range"):
            IntCodec().validate(Decimal(text))
        with pytest.raises(ValueError, match="outside DynamoDB's number range"):
            IntCodec().decode(Decimal(text))
    with pytest.raises(ValueError, match="outside DynamoDB's number range"):
        number_text(Decimal(text))
    assert time.perf_counter() - started < 1


def test_numbers_at_the_ends_of_dynamodbs_range_are_kept() -> None:
    for text in ("9.9999999999999999999999999999999999999E+125", "1E-130", "-1E+125", "0", "0E+999999999"):
        assert DecimalCodec().validate(text) == Decimal(text)
    assert IntCodec().validate(Decimal("1E+125")) == 10**125
    assert number_text(Decimal("0E+999999999")) == "0"
    assert number_text(Decimal("-0E-999999999")) == "0"
    assert number_text(Decimal("1E-130")) == "0." + "0" * 129 + "1"


def test_models_refuse_numbers_outside_dynamodbs_range_from_requests() -> None:
    class Price(dynamoxy.Model, table="prices-range"):
        sku: dynamoxy.Attr[str] = dynamoxy.partition_key()
        amount: dynamoxy.Attr[Decimal] = dynamoxy.field(unique=True)
        count: dynamoxy.Attr[int] = dynamoxy.field(default=0)

    started = time.perf_counter()
    values: list[dict[str, Any]] = [
        {"amount": "1e999999999999"},
        {"amount": Decimal(1), "count": Decimal("1e999999999999")},
    ]
    for value in values:
        with pytest.raises(dynamoxy.ValidationError, match="outside DynamoDB's number range"):
            Price(sku="a", **value)
    assert time.perf_counter() - started < 1


def test_values_python_cannot_convert_are_invalid_not_overflows() -> None:
    # float(10**400) and datetime.min.astimezone(UTC) of an offset raise OverflowError, no ValueError.
    for number in (10**400, -(10**400)):
        with pytest.raises(ValueError, match="outside the range of float"):
            resolve_codec(float).validate(number)
    east, west = timezone(timedelta(hours=2)), timezone(timedelta(hours=-2))
    for format in ("iso", "iso_z", "epoch", "epoch_ms"):
        codec = codecs.DateTimeCodec(format)
        for value in (datetime(1, 1, 1, 1, tzinfo=east), datetime(9999, 12, 31, 23, tzinfo=west)):
            with pytest.raises(ValueError, match="outside the years 1 to 9999 in UTC"):
                codec.validate(value)
        for value in (datetime(1, 1, 1, 2, tzinfo=east), datetime(9999, 12, 31, 21, tzinfo=west)):
            assert codec.decode(codec.encode(codec.validate(value))) == value


class Tier(enum.StrEnum):
    GOLD = "gold"


class TieredCustomer(dynamoxy.Model, table="decode-customers"):
    customer_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    tier: dynamoxy.Attr[Tier]
    tier_key: dynamoxy.Attr[str] = dynamoxy.field(template="TIER#{tier}")


def test_a_required_field_that_does_not_decode_is_not_also_reported_missing() -> None:
    with pytest.raises(dynamoxy.ItemDecodeError) as caught:
        TieredCustomer.from_item({"customer_id": "c1", "tier": "copper", "tier_key": "TIER#copper"})
    assert [(error.path, error.message) for error in caught.value.errors] == [
        ("tier", "cannot decode a stored str as Tier")
    ]
    assert "has no" not in str(caught.value)


def test_encoding_a_value_that_is_no_member_raises_validation_error() -> None:
    # The value a pydantic model with use_enum_values=True holds, assigned without validation.
    codec = resolve_codec(Tier)
    assert codec.encode("gold") == "gold"  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match="expected a Tier: one of 'gold'"):
        codec.encode("bronze")  # type: ignore[arg-type]


class Percent(pydantic.RootModel[float]):
    pass


class Place(dynamoxy.Document):
    city: dynamoxy.Attr[str]


class PostalPlace(Place):
    postcode: dynamoxy.Attr[str]


def test_values_that_validation_has_not_seen_are_refused_by_encode_as_invalid_input() -> None:
    # A value given to a path into a list or map (Model.percents[0] == value) is only encoded.
    for codec, value, message in (
        (resolve_codec(Percent), "abc", "valid number"),
        (resolve_codec(Percent), Percent.model_construct(float("nan")), "cannot store nan"),
        (resolve_codec(Place), PostalPlace(city="Lund", postcode="22100"), "expected Place, got PostalPlace"),
        (codecs.JsonCodec(), {1, 2}, "not JSON-serializable"),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=message):
            codec.encode(value)


class PlainText:
    """A codec that has the interface of dynamoxy 0.8, without subclassing ``Codec``."""

    dynamo_type: str = "S"

    def validate(self, value: Any) -> Any:
        return value

    def encode(self, value: Any) -> Any:
        return value

    def decode(self, value: Any) -> Any:
        return value

    def element(self) -> Any:
        return None

    def member(self, key: str) -> Any:
        return None

    def describe(self) -> str:
        return "text"

    def key_type(self) -> str | None:
        return None


class PlainMap(PlainText):
    dynamo_type = "M"

    def member(self, key: str) -> Any:
        return PlainText()


def test_a_duck_typed_codec_of_an_earlier_version_encodes_paths_into_optional_maps() -> None:
    class Labelled(dynamoxy.Model, table="duck-typed-codecs"):
        item_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
        labels: dynamoxy.Attr[Any] = dynamoxy.field(default_factory=dict, codec=PlainMap())  # type: ignore[arg-type]
        notes: dynamoxy.Attr[dict[str, str] | None] = dynamoxy.field(default=None, codec=PlainMap())  # type: ignore[arg-type]

    assert Labelled.labels["x"].shown() == "labels.<key>"
    assert Labelled.notes["x"].shown() == "notes.<key>"  # type: ignore[index]


# ---- every value reads back as it was held ----------------------------------------------------


class Rate(enum.Enum):
    """Members whose values read back in another form: a float as a Decimal, a tuple as a list."""

    TENTH = 0.1
    THIRD = 1 / 3
    HUGE = 1.2345678901234567e30
    PAIR = (1, 0.1)
    WHOLE = 2
    YES = True
    TEXT = "text"
    BYTES = b"bytes"
    MAP = {"a": (1,)}  # noqa: RUF012 - a member


class Money(Decimal):
    """A number that writes itself rounded and with a currency."""

    @override
    def __str__(self) -> str:
        return f"{float(self):.1f} EUR"

    @override
    def __format__(self, specifier: str, context: Any = None, /) -> str:
        return str(self)


class Switch(enum.Enum):
    OFF = None
    ON = "on"


NUMBERS = st.builds(
    lambda sign, digits, exponent: Decimal(f"{sign}{digits}E{exponent}"),
    st.sampled_from(["", "-"]),
    st.integers(min_value=1, max_value=10**38 - 1),
    st.integers(min_value=-130, max_value=87),
)
FLOATS = st.floats(allow_nan=False, allow_infinity=False, min_value=-1e125, max_value=1e125).filter(
    lambda number: number == 0 or abs(number) > 1e-129
)
ZONES = st.integers(min_value=-1439, max_value=1439).map(lambda minutes: timezone(timedelta(minutes=minutes)))
MOMENTS = st.datetimes(min_value=datetime(2, 1, 1), max_value=datetime(9998, 1, 1), timezones=ZONES)
EPOCH = Annotated[datetime, codecs.UseCodec(DateTimeCodec("epoch"))]
EPOCH_MS = Annotated[datetime, codecs.UseCodec(DateTimeCodec("epoch_ms"))]
SCALARS: dict[Any, st.SearchStrategy[Any]] = {
    str: st.text(st.characters(exclude_categories=["Cs"])),
    int: st.integers(min_value=-(10**38) + 1, max_value=10**38 - 1),
    float: FLOATS,
    Decimal: NUMBERS | NUMBERS.map(Money),
    bool: st.booleans(),
    bytes: st.binary(),
    datetime: MOMENTS,
    Annotated[datetime, codecs.UseCodec(DateTimeCodec("iso_z"))]: MOMENTS,
    EPOCH: MOMENTS,
    EPOCH_MS: MOMENTS,
    date: st.dates(),
    timedelta: st.timedeltas(),
    uuid.UUID: st.uuids(),
    Rate: st.sampled_from(Rate),
    Color: st.sampled_from(Color),
    Level: st.sampled_from(Level),
    Literal["a", 1, True, b"x"]: st.sampled_from(["a", 1, True, b"x"]),
}
CONTEXTS = [
    decimal.Context(prec=3),
    decimal.Context(prec=3, rounding=decimal.ROUND_UP, capitals=0),
    decimal.Context(prec=3, Emin=-5, Emax=5, clamp=1, traps=[decimal.Inexact, decimal.Rounded, decimal.Subnormal]),
]


@given(st.data())
def test_every_value_reads_back_as_it_was_held(data: st.DataObject) -> None:
    """Through the native module, and whatever the application's decimal context is."""
    annotation, values = data.draw(st.sampled_from(list(SCALARS.items())))
    shape = data.draw(st.sampled_from(["value", "optional", "list", "tuple", "set", "dict", "nested"]))
    if shape == "optional":
        annotation, values = annotation | None, values
    elif shape == "list":
        annotation, values = list[annotation], st.lists(values, max_size=4)
    elif shape == "tuple":
        annotation, values = tuple[annotation, ...], st.lists(values, max_size=4).map(tuple)
    elif shape == "set" and resolve_codec(annotation).key_type() in ("S", "N", "B"):
        annotation, values = set[annotation], st.sets(values, min_size=1, max_size=4)
    elif shape == "dict":
        annotation, values = dict[str, annotation], st.dictionaries(SCALARS[str].filter(bool), values, max_size=4)
    elif shape == "nested":
        annotation = dict[str, list[annotation | None]]
        values = st.dictionaries(SCALARS[str].filter(bool), st.lists(st.none() | values, max_size=3), max_size=3)
    value = data.draw(values)
    codec = resolve_codec(annotation)
    with decimal.localcontext(data.draw(st.sampled_from(CONTEXTS))):
        held = codec.validate(value)
        stored = _core.value_to_wire(codec.encode(held))
        read = codec.decode(_core.value_from_wire(stored))
        again = _core.value_to_wire(codec.encode(read))
    assert read == held
    assert type(read) is type(held)
    assert stored_identity(_core.value_from_wire(again)) == stored_identity(_core.value_from_wire(stored))


@pytest.mark.parametrize("context", CONTEXTS)
def test_the_applications_decimal_context_changes_no_stored_or_read_duration(context: decimal.Context) -> None:
    held = timedelta(days=400, seconds=5, microseconds=7)
    seconds = codecs.DateTimeCodec("epoch")
    with decimal.localcontext(context):
        assert _core.value_to_wire(resolve_codec(timedelta).encode(held)) == {"N": "34560005.000007"}
        assert resolve_codec(timedelta).decode(Decimal("34560005.000007")) == held
        assert seconds.decode(Decimal("1767225600.5")) == datetime(2026, 1, 1, 0, 0, 0, 500_000, tzinfo=UTC)


async def test_the_applications_decimal_context_changes_no_decrement() -> None:
    class Quota(dynamoxy.Model, table="context-quotas"):
        name: Attr[str] = dynamoxy.partition_key()
        left: Attr[timedelta] = dynamoxy.field(default=timedelta(days=800, seconds=10))
        amount: Attr[Decimal] = dynamoxy.field(default=Decimal("2000000.02"))
        extra: Attr[Any] = dynamoxy.field(default_factory=lambda: {"n": Decimal("2000000.02")})

    used, spent = timedelta(days=400, seconds=5), Decimal("1000000.01")
    async with dynamoxy.testing.memory_client(tables=(Quota,)) as client:
        quotas = client.model(Quota)
        quota = await quotas.create(Quota(name="q"))
        with decimal.localcontext(prec=3):
            await quotas.update(
                quota, Quota.left.decrement(used), Quota.amount.decrement(spent), Quota.extra["n"].decrement(spent)
            )
            assert (quota.left, quota.amount, quota.extra) == (used, spent, {"n": spent})
            await quota.decrement(Quota.left, used)
            await quota.decrement(Quota.amount, spent)
        assert (quota.left, quota.amount) == (timedelta(0), 0)


@pytest.mark.parametrize("annotation", [Decimal, Any, int | Decimal])
def test_a_decimal_subclass_is_stored_as_its_number(annotation: Any) -> None:
    held = resolve_codec(annotation).validate(Money("1.005"))
    assert type(held) is Decimal
    assert held == Decimal("1.005")
    assert _core.value_to_wire(held) == {"N": "1.005"}
    assert _core.value_to_wire([Money("1.005"), {"a": Money("2.55")}]) == {
        "L": [{"N": "1.005"}, {"M": {"a": {"N": "2.55"}}}]
    }
    assert number_text(Money("1.005")) == "1.005"


@pytest.mark.parametrize(
    ("held", "text"),
    [
        (timedelta(seconds=1, milliseconds=500), "1.5"),
        (timedelta(seconds=90), "90"),
        (timedelta(microseconds=1), "0.000001"),
        (timedelta(seconds=-1, milliseconds=750), "-0.25"),
    ],
)
def test_a_key_made_of_a_duration_keeps_its_text(held: timedelta, text: str) -> None:
    """Another text would be another key: items stored before would not be found."""

    class Job(dynamoxy.Model, table="duration-jobs"):
        every: Attr[timedelta]
        pk: Attr[str] = dynamoxy.partition_key(template="EVERY#{every}")

    assert dict(Job.key(Job.every.eq(held))) == {"pk": f"EVERY#{text}"}


def test_an_enum_with_a_member_that_cannot_be_stored_keeps_the_others() -> None:
    limits = enum.Enum("limits", {"HALF": 0.5, "NONE": float("inf"), "UNKNOWN": float("nan"), "HUGE": 1e200})
    codec = resolve_codec(limits)
    assert codec.decode(Decimal("0.5")) is limits["HALF"]
    with pytest.raises(ValueError, match="limits"):
        codec.decode(Decimal("0.25"))


def test_an_enum_whose_members_are_stored_alike_is_refused() -> None:
    twins = enum.Enum("twins", {"FIRST": (1, 2), "SECOND": [1, 2]})
    with pytest.raises(TypeError, match="members FIRST and SECOND alike"):
        resolve_codec(twins)


def test_an_optional_enum_refuses_the_member_that_would_read_back_as_none() -> None:
    codec = resolve_codec(Switch | None)
    assert codec.validate(None) is None
    assert codec.validate(Switch.ON) is Switch.ON
    with pytest.raises(ValueError, match=r"Switch\.OFF has the value None"):
        codec.validate(Switch.OFF)


def test_a_path_into_a_list_or_map_refuses_the_member_that_would_read_back_as_none() -> None:
    class Panel(dynamoxy.Model, table="panels"):
        name: Attr[str] = dynamoxy.partition_key()
        row: Attr[list[Switch | None]] = dynamoxy.field(default_factory=list)
        named: Attr[dict[str, Switch | None]] = dynamoxy.field(default_factory=dict)

    for path in (Panel.row[0], Panel.named["a"]):
        path.set(Switch.ON)
        path.set(None)
        with pytest.raises(dynamoxy.ValidationError, match=r"Switch\.OFF has the value None"):
            path.set(Switch.OFF)


def test_a_released_memoryview_is_a_validation_error() -> None:
    view = memoryview(b"x")
    view.release()
    with pytest.raises(dynamoxy.ValidationError, match="the memoryview cannot be read"):
        _core.value_to_wire(view)
