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
from dynamoxy.query import decode_cursor, encode_cursor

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
