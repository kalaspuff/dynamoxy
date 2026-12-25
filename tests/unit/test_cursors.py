"""Pagination cursors."""

from __future__ import annotations

import base64
import json
import warnings
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import dynamoxy
from dynamoxy.query import _hkdf_sha256, _open_cursor, _seal_cursor, cursor_keys, decode_cursor, encode_cursor

key_values = st.one_of(
    st.text(max_size=20),
    st.integers(-(10**20), 10**20),
    st.decimals(allow_nan=False, allow_infinity=False, places=3, min_value=-(10**6), max_value=10**6),
    st.binary(max_size=16),
)


@given(st.dictionaries(st.sampled_from(["pk", "sk", "gsi1pk", "gsi1sk"]), key_values, min_size=1))
def test_cursors_round_trip(key: dict[str, Any]) -> None:
    cursor = encode_cursor(key)
    assert cursor is not None
    assert "=" not in cursor
    assert "+" not in cursor
    assert "/" not in cursor
    decoded = decode_cursor(cursor)
    expected = {
        name: int(value) if isinstance(value, Decimal) and value == value.to_integral_value() else value
        for name, value in key.items()
    }
    assert decoded == expected


def test_no_key_means_no_cursor() -> None:
    assert encode_cursor(None) is None


@pytest.mark.parametrize("cursor", ["", "%%%", "bm90IGpzb24", "WzFd", "eyJhIjogeyJYIjogMX19"])
def test_invalid_cursors(cursor: str) -> None:
    with pytest.raises(dynamoxy.ValidationError, match="invalid cursor"):
        decode_cursor(cursor)


@pytest.mark.parametrize("change", ["+", "/", " ", "!", "\n", "é", "=="])
def test_cursors_hold_only_url_safe_base64(change: str) -> None:
    # Found by tests/unit/test_untrusted_input.py: base64.urlsafe_b64decode() skipped characters
    # outside its alphabet, so a cursor with others decoded as the cursor without them, and on
    # Python 3.15 "+" and "/" raised a FutureWarning (an error under -W error) instead.
    cursor = encode_cursor({"pk": "a"})
    assert cursor is not None
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(dynamoxy.InvalidCursorError, match="invalid cursor: not URL-safe base64"):
            decode_cursor(cursor[:4] + change + cursor[4:])


def test_padded_cursors_decode() -> None:
    cursor = encode_cursor({"pk": "ab"})
    assert cursor is not None
    padded = cursor + "=" * (-len(cursor) % 4)
    assert decode_cursor(padded) == {"pk": "ab"}


def test_invalid_cursors_do_not_quote_their_contents() -> None:
    # A cursor holds key values, which may be personal data.
    cursor = base64.urlsafe_b64encode(json.dumps({"pk": {"N": "ada@example.com"}}).encode()).decode()
    with pytest.raises(dynamoxy.ValidationError, match="invalid cursor") as caught:
        decode_cursor(cursor)
    assert "ada@example.com" not in str(caught.value)


@pytest.mark.parametrize("levels", [500, 20_000])
def test_crafted_deep_cursors_are_invalid(levels: int) -> None:
    # Cursors come back from API clients: a deeply nested one used to exhaust the stack, and one
    # nested deeper than the JSON parser goes raised RecursionError.
    text = '{"pk": ' + '{"L": [' * levels + '{"S": "x"}' + "]}" * levels + "}"
    cursor = base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")
    with pytest.raises(dynamoxy.ValidationError, match="invalid cursor"):
        decode_cursor(cursor)


@pytest.mark.parametrize("cursor", [5, b"abc", ["a"]])
def test_a_cursor_that_is_no_text_is_invalid(cursor: Any) -> None:
    # A JSON body may hold anything where an API expects its cursor.
    with pytest.raises(dynamoxy.InvalidCursorError, match="a cursor is a str, got"):
        decode_cursor(cursor)


@pytest.mark.parametrize("key", ["x", None, 5, [], {"pk": "x"}, {"pk": {"S": 5}}, {"pk": {"B": "%"}}])
@pytest.mark.parametrize("segment", [None, [0, 4]])
def test_a_crafted_cursor_that_holds_no_key_is_invalid(key: Any, segment: list[int] | None) -> None:
    wire = key if segment is None else {"key": key, "segment": segment}
    cursor = base64.urlsafe_b64encode(json.dumps(wire).encode()).decode().rstrip("=")
    with pytest.raises(dynamoxy.InvalidCursorError):
        decode_cursor(cursor)


def test_cursors_errors_are_invalid_cursor_errors_with_a_field_error() -> None:
    with pytest.raises(dynamoxy.InvalidCursorError) as caught:
        decode_cursor("not-a-cursor")
    assert isinstance(caught.value, dynamoxy.ValidationError)
    assert [(error.path, error.value) for error in caught.value.errors] == [("cursor", None)]


def test_cursors_longer_than_any_key_are_refused_before_decoding() -> None:
    longest = encode_cursor({"pk": "p" * 2048, "sk": "s" * 1024, "gpk": "g" * 2048, "gsk": "h" * 1024})
    assert longest is not None
    assert decode_cursor(longest)["pk"] == "p" * 2048
    # A 4-byte character is 12 characters of JSON (two escapes): keys at their size limits of them.
    emoji = {"pk": "\U0001f600" * 512, "sk": "\U0001f600" * 256, "gpk": "\U0001f600" * 512, "gsk": "\U0001f600" * 256}
    widest = encode_cursor(emoji)
    assert widest is not None
    assert len(widest) > 20_000
    assert decode_cursor(widest) == emoji
    with pytest.raises(dynamoxy.InvalidCursorError, match="longer than"):
        decode_cursor("A" * 70_000)


def test_cursor_keys_are_hkdf_sha256_of_the_secrets() -> None:
    # RFC 5869, test case 3 (no salt, no info): the first 32 bytes of its output.
    expected = "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d"
    assert _hkdf_sha256(b"\x0b" * 22, b"").hex() == expected
    first, second = cursor_keys(["a" * 32, b"b" * 40])
    assert first == _hkdf_sha256(b"a" * 32, b"dynamoxy cursor key v1")
    assert second == _hkdf_sha256(b"b" * 40, b"dynamoxy cursor key v1")
    assert cursor_keys("a" * 32) == (first,)
    # The length of UTF-8: 16 characters of two bytes each are enough.
    assert len(cursor_keys("é" * 16)[0]) == 32


def test_sealed_cursors_open_only_with_their_key_and_context() -> None:
    keys = cursor_keys("k" * 32)
    cursor = _seal_cursor(keys, {"pk": "ada@example.com", "sk": 5}, b"context")
    assert cursor is not None
    assert _seal_cursor(keys, None, b"context") is None
    assert _open_cursor(keys, cursor, b"context") == {"pk": "ada@example.com", "sk": 5}
    assert _open_cursor((*cursor_keys("x" * 32), *keys), cursor, b"context")["sk"] == 5
    for other_keys, context in [(cursor_keys("x" * 32), b"context"), (keys, b"other")]:
        with pytest.raises(dynamoxy.InvalidCursorError, match="not a cursor this query returned"):
            _open_cursor(other_keys, cursor, context)
    with pytest.raises(dynamoxy.InvalidCursorError, match="longer than"):
        _open_cursor(keys, "A" * 70_000, b"context")


@pytest.mark.parametrize(
    ("condition", "value", "outside"),
    [
        (dynamoxy.F("sk").begins_with("MEMBER#"), "MEMBER#m1", False),
        (dynamoxy.F("sk").begins_with("MEMBER#"), "PROJECT#p1", True),
        (dynamoxy.F("sk").between(2, 5), Decimal(5), False),
        (dynamoxy.F("sk").between(2, 5), 6, True),
        (dynamoxy.F("sk") > 3, Decimal("3.5"), False),
        (dynamoxy.F("sk") <= "b", "c", True),
        (dynamoxy.F("sk") == "é", "é", False),
        (dynamoxy.F("sk") > 3, "4", True),  # another type than the query's sort key
        (dynamoxy.F("sk").begins_with("a"), b"a", True),
        (dynamoxy.F("other") > 3, 1, False),  # not in the key: left to DynamoDB
        (dynamoxy.F("sk").begins_with("\ud800"), "a", False),  # text DynamoDB refuses: the request says so
        (dynamoxy.F("sk") > Decimal("1e200"), 1, False),  # a number out of range likewise
    ],
)
def test_cursors_outside_a_sort_key_condition(condition: dynamoxy.Condition, value: Any, outside: bool) -> None:
    from dynamoxy.query import _outside_sort_condition

    assert _outside_sort_condition(condition, {"pk": "p", "sk": value}) is outside
