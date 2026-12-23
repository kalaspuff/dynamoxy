"""The exact stored form of each codec, and the forms of other writers it reads or refuses.

Stored formats are API (docs/adr/0008-stored-formats.md): a change here breaks stored items.
"""

from __future__ import annotations

import enum
import uuid
from datetime import UTC, date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from typing import Any, Literal, override

import pytest

from dynamoxy.codecs import DateTimeCodec, resolve_codec


class Color(enum.Enum):
    RED = "red"


class Size(enum.IntEnum):
    SMALL = 1


class Mixed(enum.Enum):
    YES = True
    ONE = "one"


ID = uuid.UUID("0f8fad5b-d9cb-469f-a165-70867728950e")


@pytest.mark.parametrize(
    ("annotation", "value", "stored"),
    [
        (timedelta, timedelta(days=2, seconds=3, microseconds=4), Decimal("172803.000004")),
        (timedelta, timedelta(microseconds=-1), Decimal("-0.000001")),
        (date, date(2026, 12, 3), "2026-12-03"),
        (uuid.UUID, ID, "0f8fad5b-d9cb-469f-a165-70867728950e"),
        (Color, Color.RED, "red"),
        (Size, Size.SMALL, 1),
        (Mixed, Mixed.YES, True),
        (Mixed, Mixed.ONE, "one"),
        (Literal["a", 1], 1, 1),
        (Literal[b"a"], b"a", b"a"),
        (set[date], {date(2026, 12, 3)}, {"2026-12-03"}),
        (set[str], set(), None),
        (dict[str, timedelta], {"a": timedelta(days=1)}, {"a": Decimal(86400)}),
        (int | str, "1", "1"),
        (bytes | bool, b"\x00", b"\x00"),
    ],
    ids=repr,
)
def test_values_are_stored_in_their_format_and_read_back(annotation: Any, value: object, stored: object) -> None:
    codec = resolve_codec(annotation)
    encoded = codec.encode(codec.validate(value))
    assert encoded == stored
    assert type(encoded) is type(stored)
    decoded = codec.decode(encoded)
    assert decoded == value
    assert type(decoded) is type(value)


@pytest.mark.parametrize(
    ("format", "stored"),
    [
        ("iso", "2026-12-03T10:15:30.123456+00:00"),
        ("iso_z", "2026-12-03T10:15:30.123456Z"),
        ("epoch", 1796292930),
        ("epoch_ms", 1796292930123),
    ],
)
def test_datetimes_are_stored_in_utc(format: Any, stored: object) -> None:
    codec = DateTimeCodec(format)
    value = datetime(2026, 12, 3, 12, 15, 30, 123456, tzinfo=timezone(timedelta(hours=2)))
    assert codec.encode(value) == stored
    # The value kept is what a read returns: no finer than the format stores.
    assert codec.decode(codec.encode(value)) == codec.validate(value)
    before = datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
    assert codec.decode(codec.encode(before)) == codec.validate(before)
    assert codec.decode("2026-12-03T10:15:30") == datetime(2026, 12, 3, 10, 15, 30, tzinfo=UTC), "without an offset"


class NoOffset(tzinfo):
    """A time zone that does not know its offset: such a datetime is naive."""

    @override
    def __repr__(self) -> str:  # part of a test id, which every xdist worker must give alike
        return "NoOffset()"

    @override
    def utcoffset(self, dt: datetime | None) -> None:
        return None

    @override
    def tzname(self, dt: datetime | None) -> None:
        return None

    @override
    def dst(self, dt: datetime | None) -> None:
        return None


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        (datetime, datetime(2026, 1, 1, tzinfo=NoOffset())),
        (datetime, date(2026, 1, 1)),
        (date, datetime(2026, 1, 1, tzinfo=UTC)),
        (timedelta, 5),
        (uuid.UUID, 5),
        (uuid.UUID, "not a uuid"),
        (int, Decimal("1.5")),
        (int, True),
        (float, True),
        (float, float("-inf")),
        (Decimal, True),
        (Decimal, "one"),
        (Color, "blue"),
        (Literal["a", 1], True),
        (int | str, True),
        (int | str, 1.5),
        (bytes, "text"),
    ],
    ids=repr,
)
def test_values_of_another_type_are_refused(annotation: Any, value: object) -> None:
    with pytest.raises(ValueError, match=r"."):
        resolve_codec(annotation).validate(value)


@pytest.mark.parametrize(
    ("annotation", "stored"),
    [
        (int, Decimal("1.5")),
        (int, True),
        (int, "1"),
        (float, True),
        (float, "1"),
        (bool, 1),
        (bool, "true"),
        (str, 1),
        (Decimal, "1"),
        (date, 20260101),
        (datetime, 20260101),
        (uuid.UUID, 1),
        (Size, True),
        (Size, "1"),
        (Color, 1),
        (Mixed, 1),
        (Literal["a", 1], True),
        (int | str, True),
        (int | str, b"1"),
        (set[int], [1]),
        (list[int], {1}),
        (dict[str, int], [1]),
    ],
    ids=repr,
)
def test_stored_values_of_another_type_are_refused_rather_than_converted(annotation: Any, stored: object) -> None:
    # A conversion would be written back by the next save.
    with pytest.raises(ValueError, match=r"."):
        resolve_codec(annotation).decode(stored)
