"""Property tests of the input dynamoxy decodes but does not control.

Cursors come back from web clients (``query.decode_cursor``) and typed JSON from streams, exports
and API payloads (``dynamoxy.from_wire``): whatever they hold, decoding either gives a value or
refuses with the documented exception (``InvalidCursorError``, ``ValidationError``), never another
exception, a ``pyo3_runtime.PanicException`` (a ``BaseException`` that ``except Exception``
misses) or a crash, and in bounded time. The Rust side of the same input is fuzzed by the targets
in ``fuzz/`` (``make fuzz``).
"""

from __future__ import annotations

import base64
import decimal
import json
import os
from decimal import Decimal
from typing import Any

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import dynamoxy
from dynamoxy import _core
from dynamoxy._rewriting import decode_rewrite_cursor
from dynamoxy.query import _open_cursor, cursor_keys, decode_cursor, encode_cursor

#: The type descriptors of DynamoDB's typed JSON, and a few near misses.
TAGS = ["S", "N", "B", "BOOL", "NULL", "M", "L", "SS", "NS", "BS", "s", "n", "", "X"]

#: Number texts: valid ones, and the edges of DynamoDB's range and syntax.
number_texts = st.one_of(
    st.from_regex(r"\A[+-]?[0-9]{0,45}(\.[0-9]{0,45})?([eE][+-]?[0-9]{1,5})?\Z"),
    st.sampled_from(
        [
            "NaN",
            "Infinity",
            "-inf",
            "1e126",
            "1e-131",
            "9.9999999999999999999999999999999999999E+125",
            "1E-130",
            "0e999999999999999999999",
            "1_000",
            " 1",
            "١٢",  # Arabic-Indic digits: Python's int() takes them, DynamoDB does not
            "",
            ".",
            "-",
            "1e",
        ]
    ),
    st.text(max_size=12),
)

json_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(max_size=20),
    number_texts,
)


def _json_values(scalars: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    return st.recursive(
        scalars,
        lambda children: st.one_of(
            st.lists(children, max_size=4),
            st.dictionaries(st.text(max_size=6), children, max_size=4),
            # The typed shape, which reaches deeper into the decoder than arbitrary objects.
            st.dictionaries(st.sampled_from(TAGS), children, min_size=1, max_size=2),
        ),
        max_leaves=20,
    )


json_values = _json_values(json_scalars)
#: Items in the typed shape: attribute names to (mostly) typed values.
wire_items = st.dictionaries(st.text(max_size=8), json_values, max_size=4)


def _cursor_of(value: Any) -> str:
    text = json.dumps(value, separators=(",", ":"))
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


cursors = st.one_of(
    st.text(max_size=60),
    st.text(alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_=+/", max_size=80),
    st.binary(max_size=60).map(lambda raw: base64.urlsafe_b64encode(raw).decode()),
    json_values.map(_cursor_of),
    wire_items.map(_cursor_of),
)

#: ``DYNAMOXY_FUZZ_EXAMPLES=100000 uv run pytest tests/unit/test_untrusted_input.py`` runs them longer.
UNTRUSTED = settings(
    max_examples=int(os.environ.get("DYNAMOXY_FUZZ_EXAMPLES", "400")),
    # Catches a parser that hangs or blows up on a short input (milliseconds normally). A shared Windows
    # runner has stalled one 0.05 ms example for 1.8 s (CI run 49907025584, Hypothesis' FlakyFailure),
    # so the bound sits well above a stall, and far below pytest-timeout.
    deadline=10_000,
    suppress_health_check=[HealthCheck.too_slow],
)


def _refused_as_documented(call: Any, allowed: tuple[type[BaseException], ...]) -> None:
    try:
        call()
    except allowed:
        pass
    except BaseException as error:  # a PanicException or anything undocumented fails the test
        raise AssertionError(f"{type(error).__module__}.{type(error).__qualname__}: {error}") from error


@UNTRUSTED
@given(cursors)
def test_any_cursor_decodes_or_raises_invalid_cursor_error(cursor: str) -> None:
    _refused_as_documented(lambda: decode_cursor(cursor), (dynamoxy.InvalidCursorError,))


@given(
    st.one_of(
        cursors,
        st.fixed_dictionaries(
            {"rewrite": st.just("User"), "table": st.just("users"), "segments": st.lists(json_values, max_size=3)}
        ).map(_cursor_of),
    )
)
def test_any_rewrite_cursor_decodes_or_raises_invalid_cursor_error(cursor: str) -> None:
    _refused_as_documented(lambda: decode_rewrite_cursor(cursor, "users", "User"), (dynamoxy.InvalidCursorError,))


_KEYS = cursor_keys("k" * 32)


@UNTRUSTED
@given(st.one_of(cursors, st.binary(max_size=200).map(lambda data: base64.urlsafe_b64encode(b"\x01" + data).decode())))
def test_any_cursor_opens_sealed_or_raises_invalid_cursor_error(cursor: str) -> None:
    # A client with a cursor_secret opens cursors with the native unseal(): any text, and any
    # bytes (a version byte and a nonce among them), opens or raises InvalidCursorError.
    _refused_as_documented(lambda: _open_cursor(_KEYS, cursor, b"context"), (dynamoxy.InvalidCursorError,))


@UNTRUSTED
@given(wire_items)
def test_a_sealed_cursor_of_any_item_opens_or_raises_invalid_cursor_error(item: dict[str, Any]) -> None:
    # What a sealed cursor holds is authenticated, but a leaked secret makes it client input too.
    text = json.dumps(item, separators=(",", ":")).encode()
    sealed = base64.urlsafe_b64encode(_core.seal(_KEYS[0], b"context", text)).decode().rstrip("=")
    _refused_as_documented(lambda: _open_cursor(_KEYS, sealed, b"context"), (dynamoxy.InvalidCursorError,))


@UNTRUSTED
@given(wire_items)
def test_a_cursor_of_any_item_decodes_or_raises_invalid_cursor_error(item: dict[str, Any]) -> None:
    _refused_as_documented(lambda: decode_cursor(_cursor_of(item)), (dynamoxy.InvalidCursorError,))


@UNTRUSTED
@given(st.one_of(wire_items, json_values))
def test_any_typed_json_converts_or_raises_validation_error(item: Any) -> None:
    _refused_as_documented(lambda: dynamoxy.from_wire(item), (dynamoxy.ValidationError,))
    _refused_as_documented(lambda: _core.value_from_wire(item), (dynamoxy.ValidationError,))


@UNTRUSTED
@given(st.sampled_from(["N", "NS"]), number_texts)
def test_any_number_text_converts_or_raises_validation_error(tag: str, text: str) -> None:
    value = {tag: text if tag == "N" else [text]}
    try:
        converted = _core.value_from_wire(value)
    except dynamoxy.ValidationError:
        return
    # A number DynamoDB takes comes back as the same number, in its canonical form.
    number = converted if tag == "N" else next(iter(converted))
    assert isinstance(number, int | Decimal)
    with decimal.localcontext(prec=decimal.MAX_PREC, Emax=decimal.MAX_EMAX, Emin=decimal.MIN_EMIN) as context:
        context.traps[decimal.InvalidOperation] = False
        expected = Decimal(text)
    # Only zero takes an exponent beyond what Python's decimal holds ("0e999999999999999999999").
    assert Decimal(number) == expected if expected.is_finite() else number == 0


@UNTRUSTED
@given(wire_items)
def test_whatever_converts_round_trips(item: dict[str, Any]) -> None:
    try:
        plain = dynamoxy.from_wire(item)
    except dynamoxy.ValidationError:
        return
    # What a cursor of the converted item decodes to is the item again.
    assert dynamoxy.from_wire(dynamoxy.to_wire(plain)) == plain
    cursor = encode_cursor(plain)
    assert cursor is not None
    assert decode_cursor(cursor) == plain
