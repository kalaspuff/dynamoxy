"""Which key templates can render one key for two sets of values (ADR 0067).

``"T{tenant_id}U{user_id}"`` renders ``T1U1U1`` for tenant ``1`` with user ``1U1`` and for tenant ``1U1`` with user
``1``. :func:`collision` decides it from the declaration, as a class is defined: the texts that each
value can have are a :class:`_Language` (from the field's codec, format spec and constraints), and two readings of
one text, character by character, are followed until they disagree about where a value ends and both reach the end of
the template. Where no two readings do, the text of a key says the text of each of its values.

A language may hold more texts than the values have, never fewer: a template is accepted only when it is safe, but
for what a codec of the application's writes, which nothing here can know (see :func:`_unknown`).
"""

from __future__ import annotations

import enum
import functools
import importlib
import math
import re
import string
from collections import deque
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from dynamoxy.codecs import (
    AnyCodec,
    BoolCodec,
    Codec,
    DateCodec,
    DateTimeCodec,
    DecimalCodec,
    EnumCodec,
    FloatCodec,
    IntCodec,
    JsonValueCodec,
    LiteralCodec,
    OptionalCodec,
    StrCodec,
    TimedeltaCodec,
    UUIDCodec,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence

    from dynamoxy.schema import Constraints, FieldSpec, KeyTemplate

__all__ = ["UNREAD", "Collision", "collision", "punctuation", "renders"]

#: A pattern that counts as any text, and keeps examples out of messages, which might not match the real one.
UNREAD = "(?i)"
#: Characters an example is made of, the first ones first.
_SHOWN = string.digits[1:] + "0" + string.ascii_letters + string.punctuation + " "
#: Texts longer than this count as of any length, unless all have the same length.
_COUNTED = 64
#: The longest length of a fixed one that is counted, and the most positions of a language with a pattern.
_LONGEST = 1024
#: Whole numbers and members up to this many are listed one by one.
_LISTED = 1000


@dataclass(frozen=True, slots=True)
class _Chars:
    """A set of characters: those of ``chars``, or all others."""

    chars: frozenset[str]
    others: bool = False

    def __and__(self, other: _Chars) -> _Chars:
        if self.others and other.others:
            return _Chars(self.chars | other.chars, others=True)
        if self.others:
            return _Chars(other.chars - self.chars)
        return _Chars(self.chars - other.chars if other.others else self.chars & other.chars)

    def __or__(self, other: _Chars) -> _Chars:
        if self.others and other.others:
            return _Chars(self.chars & other.chars, others=True)
        if self.others:
            return _Chars(self.chars - other.chars, others=True)
        return _Chars(other.chars - self.chars, others=True) if other.others else _Chars(self.chars | other.chars)

    def __contains__(self, char: str) -> bool:
        return (char in self.chars) != self.others

    def __bool__(self) -> bool:
        return self.others or bool(self.chars)

    def example(self) -> str | None:
        """One of the characters (``None``: there is none)."""
        for char in _SHOWN:
            if char in self:
                return char
        if not self.others:
            return min(self.chars, default=None)
        return next(char for char in map(chr, range(0xC0, 0x110000)) if char in self)


def _chars(text: str) -> _Chars:
    return _Chars(frozenset(text))


def _all_but(text: str) -> _Chars:
    return _Chars(frozenset(text), others=True)


_DIGIT = _chars(string.digits)
_NOT_ZERO = _chars("123456789")
_HEX = _chars("0123456789abcdef")


class _TooLargeError(Exception):
    """A language of more positions than are worth following."""


@dataclass(frozen=True, slots=True)
class _Language:
    """A set of texts, as an automaton whose states are the positions of its expression (Glushkov).

    A text is read by a path of positions, one for each character: it starts at one of ``first``, goes on to one of
    ``follow`` each time, and ends at one of ``last``.
    """

    chars: tuple[_Chars, ...]
    first: frozenset[int]
    follow: tuple[frozenset[int], ...]
    last: frozenset[int]
    empty: bool
    #: Whether every text is one of a value, which an example may then use.
    exact: bool = True

    def __add__(self, other: _Language) -> _Language:
        """The texts of this language followed by those of ``other``."""
        shift = len(self.chars)
        if shift + len(other.chars) > 8 * _LONGEST:
            raise _TooLargeError
        first = frozenset(position + shift for position in other.first)
        last = frozenset(position + shift for position in other.last)
        return _Language(
            self.chars + other.chars,
            self.first | first if self.empty else self.first,
            tuple(follow | first if position in self.last else follow for position, follow in enumerate(self.follow))
            + tuple(frozenset(position + shift for position in follow) for follow in other.follow),
            self.last | last if other.empty else last,
            self.empty and other.empty,
            self.exact and other.exact,
        )

    def __or__(self, other: _Language) -> _Language:
        """The texts of both."""
        shift = len(self.chars)
        return _Language(
            self.chars + other.chars,
            self.first | {position + shift for position in other.first},
            self.follow + tuple(frozenset(position + shift for position in follow) for follow in other.follow),
            self.last | {position + shift for position in other.last},
            self.empty or other.empty,
            self.exact and other.exact,
        )

    def __and__(self, other: _Language) -> _Language:
        """The texts that both hold."""
        numbers: dict[tuple[int, int], int] = {}
        chars: list[_Chars] = []
        found: deque[tuple[int, int]] = deque()

        def reach(ones: Iterable[int], others: Iterable[int]) -> frozenset[int]:
            reached: set[int] = set()
            others = tuple(others)
            for one in ones:
                for two in others:
                    if (one, two) not in numbers:
                        common = self.chars[one] & other.chars[two]
                        if not common:
                            continue
                        if len(chars) >= _LONGEST:
                            raise _TooLargeError
                        numbers[one, two] = len(chars)
                        chars.append(common)
                        found.append((one, two))
                    reached.add(numbers[one, two])
            return frozenset(reached)

        first = reach(self.first, other.first)
        follow: list[frozenset[int]] = []
        while found:
            one, two = found.popleft()
            follow.append(reach(self.follow[one], other.follow[two]))
        last = frozenset(number for (one, two), number in numbers.items() if one in self.last and two in other.last)
        return _Language(
            tuple(chars), first, tuple(follow), last, self.empty and other.empty, self.exact and other.exact
        )

    def optional(self) -> _Language:
        return _Language(self.chars, self.first, self.follow, self.last, empty=True)

    def repeated(self, least: int, most: int | None) -> _Language:
        """From ``least`` to ``most`` texts of this language in a row (``None``: any number)."""
        if len(self.chars) * (least if most is None else most) > _LONGEST:
            raise _TooLargeError
        rest = _NOTHING
        if most is None:
            rest = _Language(
                self.chars,
                self.first,
                tuple(
                    follow | self.first if position in self.last else follow
                    for position, follow in enumerate(self.follow)
                ),
                self.last,
                empty=True,
            )
        else:
            for _ in range(most - least):
                rest = (self + rest).optional()
        for _ in range(least):
            rest = self + rest
        return rest


_NOTHING = _Language((), frozenset(), (), frozenset(), empty=True)
#: The language without a text.
_NEVER = _Language((), frozenset(), (), frozenset(), empty=False)


def _run(chars: _Chars, least: int = 0, most: int | None = None) -> _Language:
    """From ``least`` to ``most`` of ``chars`` (``None``: any number)."""
    one = _Language((chars,), frozenset((0,)), (frozenset(),), frozenset((0,)), empty=False)
    if most is None or most > (_LONGEST if least == most else _COUNTED):
        return one.repeated(min(least, _COUNTED), None)
    return one.repeated(least, most) if least <= most else _NEVER


def _words(words: Iterable[str]) -> _Language:
    """Exactly these texts: a position for each start of one."""
    numbers: dict[str, int] = {}
    chars: list[_Chars] = []
    follow: list[set[int]] = []
    first: set[int] = set()
    last: set[int] = set()
    empty = False
    for word in words:
        empty = empty or not word
        after = first
        for end in range(1, len(word) + 1):
            start = word[:end]
            if start not in numbers:
                numbers[start] = len(chars)
                chars.append(_chars(word[end - 1]))
                follow.append(set())
            after.add(numbers[start])
            after = follow[numbers[start]]
        if word:
            last.add(numbers[word])
    return _Language(tuple(chars), frozenset(first), tuple(map(frozenset, follow)), frozenset(last), empty)


def _anything() -> _Language:
    """Any text: what a value renders as is not known."""
    return replace(_run(_all_but("")), exact=False)


def _joined(parts: Iterable[_Language]) -> _Language:
    return functools.reduce(_Language.__add__, parts, _NOTHING)


def _form(form: str) -> _Language:
    """A text of a fixed form: ``9`` stands for a digit, ``x`` for a hexadecimal one."""
    return _joined(_run({"9": _DIGIT, "x": _HEX}.get(char, _chars(char)), 1, 1) for char in form)


# ---- what values render as ------------------------------------------------------------------


def _bound(value: Any, step: int, *, strict: bool) -> int | None:
    """The whole number next to a bound (``ge=``, ``gt=``: ``step`` 1; ``le=``, ``lt=``: -1); ``None``: no bound."""
    try:
        whole = math.ceil(value) if step > 0 else math.floor(value)
        return whole + step if strict and whole == value else whole
    except (TypeError, ValueError, ArithmeticError):
        return None  # none, one of another type (which refuses every number), or infinite


def _bounds(limits: Constraints) -> tuple[int | None, int | None]:
    """The least and the largest whole number that the constraints leave."""
    lows = [_bound(limits.ge, 1, strict=False), _bound(limits.gt, 1, strict=True)]
    highs = [_bound(limits.le, -1, strict=False), _bound(limits.lt, -1, strict=True)]
    return (
        max((low for low in lows if low is not None), default=None),
        min((high for high in highs if high is not None), default=None),
    )


#: ``{n:d}``, ``{n:08d}`` and ``{n:016x}``.
_WHOLE = re.compile(r"(?:0([0-9]+))?([bdoxX])")
#: The digits of each, but 0.
_DIGITS = {"b": "1", "d": "123456789", "o": "1234567", "x": "123456789abcdef", "X": "123456789ABCDEF"}
#: ``{x:.2f}`` and ``{x:010.2f}``.
_FIXED_POINT = re.compile(r"(?:0([0-9]+))?\.([0-9]+)f")
_FORMAT = re.compile(
    r"(?:(?P<fill>.)?(?P<align>[<>=^]))?[-+ ]?z?#?(?P<zero>0)?(?P<width>[0-9]+)?[,_]?"
    r"(?:\.(?P<precision>[0-9]+))?(?P<type>[a-zA-Z%])?",
    re.DOTALL,
)
#: What each type of a number's format writes, other than digits, signs, separators of thousands and filling.
_WRITTEN = {
    "": ".eE+",
    "d": "",
    **dict.fromkeys("fF", "."),
    "%": ".%inf",  # a float near the largest one, times 100
    **dict.fromkeys("eg", ".e+"),
    **dict.fromkeys("EG", ".E+"),
    "x": "abcdefx",
    "X": "ABCDEFX",
    "o": "o",
    "b": "b",
}


def _wholes(low: int | None, high: int | None, width: int = 0, base: str = "d") -> _Language:
    """Whole numbers from ``low`` to ``high``, padded with zeros to ``width``."""
    if low is not None and high is not None and high - low < _LISTED:
        return _words(format(number, f"0{width}{base}" if width else base) for number in range(low, high + 1))
    not_zero, any_digit = _chars(_DIGITS[base]), _chars("0" + _DIGITS[base])

    def count(number: int | None) -> int | None:
        return None if number is None else len(format(abs(number), base))

    def digits(least: int, most: int | None, width: int) -> _Language:
        """Numbers of ``least`` to ``most`` digits."""
        longer = max(least, width + 1)
        texts = _NEVER
        if most is None or longer <= most:
            texts = _run(not_zero, 1, 1) + _run(any_digit, longer - 1, None if most is None else most - 1)
        if least <= width:
            texts |= _run(any_digit, width, width)
        return texts

    texts = _NEVER
    if high is None or high >= 0:
        least = (count(low) or 1) if low is not None and low > 0 else 1
        texts |= digits(least, count(high), width)
        if least == 1 and not width:
            texts |= _words("0")
    if low is None or low < 0:
        least = (count(high) or 1) if high is not None and high < 0 else 1
        from_one = _run(_chars("0")) + _run(not_zero, 1, 1) + _run(any_digit)
        texts |= _words("-") + (digits(least, count(low), max(width - 1, 0)) & from_one)
    # Between the bounds, a number of as many digits may be too large.
    return texts if low in (None, 0) and high is None else replace(texts, exact=False)


def _fractions(limits: Constraints, *, exponent: bool = False) -> _Language:
    """Numbers as DynamoDB writes them, or (``exponent``) as ``str()`` of a ``float`` does."""
    # Of the bounds, only the sign counts.
    bounded = (limits.gt, limits.le, limits.lt) != (None, None, None) or limits.ge not in (None, 0)
    from_one = _run(_NOT_ZERO, 1, 1) + _run(_DIGIT)
    point = _words(".") + _run(_DIGIT) + _run(_NOT_ZERO, 1, 1)
    if exponent:  # 1.0, 1.5e-07, 1e+16: never a whole number alone
        power = _words((*(f"e+{size}" for size in range(16, 309)), *(f"e-{size:02d}" for size in range(5, 325))))
        texts = ((_words("0") | from_one) + (point | _words((".0",)))) | (
            _run(_NOT_ZERO, 1, 1) + point.optional() + power
        )
        zero = _NEVER
    else:
        texts = (from_one + point.optional()) | (_words("0") + point)
        zero = _words("0")
    if not _is_positive(limits, zero=True):
        texts = (_words(("-", "")) + texts) | zero
    elif exponent and not _is_positive(limits, zero=False):  # -0.0 is not below 0, and is written with its sign
        texts |= _words(("-0.0",))
    else:
        texts |= zero
    return replace(texts, exact=not bounded)


def _is_positive(limits: Constraints, *, zero: bool) -> bool:
    """Whether the constraints leave numbers above 0 only (or, with ``zero``, 0 too)."""
    try:
        return (limits.ge is not None and (limits.ge > 0 or (zero and limits.ge == 0))) or (
            limits.gt is not None and limits.gt >= 0
        )
    except TypeError:  # a timedelta
        return False


def _formatted_number(spec: str, limits: Constraints, *, whole: bool) -> _Language:
    if whole:
        low, high = _bounds(limits)
        if low is not None and high is not None and high - low < _LISTED:
            return _members(range(low, high + 1), spec)
        match = _WHOLE.fullmatch(spec)
        if match is not None:
            return _wholes(low, high, int(match[1] or 0), match[2])
    match = _FIXED_POINT.fullmatch(spec)
    if match is not None:
        width, places = int(match[1] or 0), int(match[2])
        end = _words(".") + _run(_DIGIT, places, places) if places else _NOTHING
        before = width - (places + 1 if places else 0)
        texts = (_run(_DIGIT, max(before, 1)) | (_words("-") + _run(_DIGIT, max(before - 1, 1)))) + end
        return replace(texts, exact=False)
    match = _FORMAT.fullmatch(spec)
    if match is None or match["type"] not in (None, *_WRITTEN):
        return _anything()
    chars = string.digits + "-" + _WRITTEN[match["type"] or ("d" if whole else "")] + (match["fill"] or "")
    chars += "".join(char for char in "+,_ " if char in spec) + (" " if match["width"] else "")
    return replace(_run(_chars(chars), int(match["width"] or 0)), exact=False)


def _formatted_text(spec: str, limits: Constraints, refused: str) -> _Language:
    match = _FORMAT.fullmatch(spec)
    if match is None or match["type"] not in (None, "s"):
        return _anything()
    width = int(match["width"] or 0)
    least, most = max(limits.min_length or 0, 0), limits.max_length
    if match["precision"] is not None:
        cut = int(match["precision"])
        least, most = min(least, cut), cut if most is None else min(most, cut)
    chars = _all_but(refused)
    if width > least:
        chars |= _chars(match["fill"] or ("0" if match["zero"] else " "))
    texts = _run(chars, max(least, width), None if most is None else max(most, width))
    return replace(texts, exact=not width and limits.pattern is None and least <= _COUNTED)


#: What ``strftime`` writes in every locale, for the years from 1000 on: some platforms write fewer digits before.
_DIRECTIVES = {
    **dict.fromkeys("YG", "9999"),
    **dict.fromkeys("mdHIMSyUWV", "99"),
    **dict.fromkeys("uw", "9"),
    "j": "999",
    "f": "999999",
    "F": "9999-99-99",
    "T": "99:99:99",
    "R": "99:99",
    "D": "99/99/99",
    "%": "%",
}


def _formatted_time(spec: str, *, zone: bool) -> _Language:
    texts = _NOTHING
    end = 0
    for match in re.finditer(r"%(.?)", spec, re.DOTALL):
        texts += _words((spec[end : match.start()],))
        end = match.end()
        directive = match[1]
        if directive in ("z", "Z"):  # datetimes are formatted in UTC, and a date has no zone
            texts += _words(({"z": "+0000", "Z": "UTC"}[directive] if zone else "",))
        elif directive in _DIRECTIVES:
            texts += _form(_DIRECTIVES[directive]) if directive != "%" else _words("%")
        elif directive and directive in "aAbBpcxX":  # in the words of the locale
            texts += _anything()
        else:  # of the platform, with flags perhaps (%-d): where it ends is not known
            return texts + _anything()
    return texts + _words((spec[end:],))


def _members(members: Iterable[Any], spec: str, codec: Codec[Any] | None = None) -> _Language:
    """The texts of values that can be listed, as :meth:`KeyTemplate.text` renders them."""
    texts: list[str] = []
    for member in members:
        stored = codec.encode(member) if codec is not None else member
        if stored is None or isinstance(stored, bytes):
            continue  # no attribute, or refused: no key
        try:
            # With a format, pydantic's use_enum_values=True makes a difference.
            texts.extend((format(member, spec), format(stored, spec)) if spec else (str(stored),))
        except (TypeError, ValueError):
            continue  # no key either
    return _words(texts)


def _unknown(refused: str) -> _Language:
    """Text without the separators of the templates, which the field refuses in text values, lists and maps.

    So counts the text of a codec of the application's too: whether it writes a separator, only its author can say.
    """
    return _run(_all_but(refused))


def _text(limits: Constraints, refused: str) -> _Language:
    least, most = max(limits.min_length or 0, 0), limits.max_length
    lengths = _run(_all_but(refused), least, most)
    if least > (_LONGEST if least == most else _COUNTED):  # counted as shorter ones too
        lengths = replace(lengths, exact=False)
    if limits.pattern is not None:
        try:
            return _of_pattern(limits.pattern) & lengths
        except _TooLargeError:
            return replace(lengths, exact=False)
    return lengths


def _inner(codec: Codec[Any]) -> Codec[Any]:
    return codec.inner if isinstance(codec, OptionalCodec) else codec


def _texts(codec: Codec[Any], spec: str, limits: Constraints, refused: str) -> _Language:
    """The texts that the values of a field have in a key: no fewer, and more only where that says it."""
    texts = _known_texts(codec, spec, limits, refused)
    return _unknown(refused) if texts is None else texts


def _known_texts(codec: Codec[Any], spec: str, limits: Constraints, refused: str) -> _Language | None:
    """:func:`_texts`, or ``None`` for a codec that this module does not know."""
    codec = _inner(codec)
    kind = type(codec)
    if isinstance(codec, EnumCodec) and kind is EnumCodec:
        if issubclass(codec.enum_type, enum.Flag):  # its values may be combined
            signed = any(member.value < 0 for member in codec.enum_type.__members__.values())
            return _wholes(None if signed else 0, None) if not spec else _anything()
        return _members(codec.enum_type, spec, codec)
    if isinstance(codec, LiteralCodec) and kind is LiteralCodec:
        return _members(codec.values, spec, codec)
    if kind is BoolCodec:
        return _members((False, True), spec)
    if kind is StrCodec:
        return _formatted_text(spec, limits, refused) if spec else _text(limits, refused)
    if kind is IntCodec:
        return _formatted_number(spec, limits, whole=True) if spec else _wholes(*_bounds(limits))
    if kind in (FloatCodec, DecimalCodec):
        if spec:
            return _formatted_number(spec, limits, whole=False)
        return _fractions(limits, exponent=kind is FloatCodec)
    if isinstance(codec, DateTimeCodec) and kind is DateTimeCodec:
        if spec:
            return _formatted_time(spec, zone=True)
        if codec.format in ("epoch", "epoch_ms"):
            return _wholes(None, None)
        return _form("9999-99-99T99:99:99.999999" + ("+00:00" if codec.format == "iso" else "Z"))
    if kind is DateCodec:
        return _formatted_time(spec, zone=False) if spec else _form("9999-99-99")
    if spec:
        return _anything()
    if kind is TimedeltaCodec:
        return _fractions(limits)
    if kind is UUIDCodec:
        return _form("xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx")
    if isinstance(codec, AnyCodec) and kind in (AnyCodec, JsonValueCodec):
        return _any_of(codec, refused)
    return None


def _any_of(codec: AnyCodec, refused: str) -> _Language:
    """The texts of a union, or of ``Any``."""
    allowed, unlimited = codec.allowed, _no_limits()
    texts = _members((False, True), "") if not allowed or bool in allowed else _NEVER
    if not allowed or not {float, Decimal}.isdisjoint(allowed):
        texts |= _fractions(unlimited)
    elif int in allowed:
        texts |= _wholes(None, None)
    if float in allowed or codec.numbers == "float":  # which of them read as such depends on the other types
        texts |= replace(_fractions(unlimited, exponent=True), exact=False)
    if not allowed or not {bool, int, float, Decimal, bytes}.issuperset(allowed):
        texts |= _unknown(refused)
    return texts


def _no_limits() -> Constraints:
    from dynamoxy.schema import Constraints  # which imports this module

    return Constraints()


def punctuation(codec: Codec[Any]) -> str | None:
    """The characters, other than letters and digits, that the text of a value may hold (``None``: any)."""
    known = _Chars(frozenset())
    for chars in _texts(codec, "", _no_limits(), "").chars:
        known |= chars
    if known.others:
        return None
    return "".join(sorted(char for char in known.chars if not char.isalnum()))


# ---- patterns -------------------------------------------------------------------------------

#: The characters below 128 that a class such as ``\\w`` does not match: it may match any other.
_CATEGORIES = {
    "CATEGORY_DIGIT": r"\d",
    "CATEGORY_NOT_DIGIT": r"\D",
    "CATEGORY_SPACE": r"\s",
    "CATEGORY_NOT_SPACE": r"\S",
    "CATEGORY_WORD": r"\w",
    "CATEGORY_NOT_WORD": r"\W",
}


def _of_pattern(pattern: str) -> _Language:
    """The texts that ``pattern`` matches as a whole: all of them, and more where it asserts what stands around.

    Read with the parser of :mod:`re`, which is not public: what this does not know counts as any text.

    Raises:
        _TooLargeError: It repeats too much to follow.
    """
    try:
        parsed: Any = importlib.import_module("re._parser").parse(pattern)
        if parsed.state.flags & re.IGNORECASE:
            return _anything()
        nodes = list(parsed)
        if nodes and str(nodes[0][1]) in ("AT_BEGINNING", "AT_BEGINNING_STRING"):  # as fullmatch() does anyway
            del nodes[0]
        if nodes and str(nodes[-1][1]) in ("AT_END", "AT_END_STRING"):
            del nodes[-1]
        return _sequence(nodes)
    except _TooLargeError:
        raise
    except Exception:  # noqa: BLE001 - a parser of another version
        return _anything()


def _sequence(nodes: Iterable[tuple[Any, Any]]) -> _Language:
    return _joined(_node(str(operation), argument) for operation, argument in nodes)


def _node(operation: str, argument: Any) -> _Language:
    match operation:
        case "AT" | "ASSERT" | "ASSERT_NOT":  # they only leave texts out
            return replace(_NOTHING, exact=False)
        case "MAX_REPEAT" | "MIN_REPEAT" | "POSSESSIVE_REPEAT":
            least, most, inner = argument
            unlimited = most == importlib.import_module("re._constants").MAXREPEAT
            return _sequence(inner).repeated(int(least), None if unlimited else int(most))
        case "SUBPATTERN":
            _, added, removed, inner = argument
            if added & re.IGNORECASE or removed:
                raise NotImplementedError
            return _sequence(inner)
        case "ATOMIC_GROUP":
            return _sequence(argument)
        case "BRANCH":
            return functools.reduce(_Language.__or__, map(_sequence, argument[1]))
        case _:
            return _run(_one_of(operation, argument), 1, 1)


def _one_of(operation: str, argument: Any) -> _Chars:
    """The characters of a node that matches one.

    Raises:
        NotImplementedError: It is another node (a reference to a group).
    """
    match operation:
        case "LITERAL":
            return _chars(chr(argument))
        case "NOT_LITERAL":
            return _all_but(chr(argument))
        case "ANY":
            return _all_but("")
        case "RANGE":
            if argument[1] - argument[0] > 1_000:
                return _all_but("")
            return _chars("".join(map(chr, range(argument[0], argument[1] + 1))))
        case "CATEGORY":
            matches = re.compile(_CATEGORIES[str(argument)]).match
            return _all_but("".join(char for char in map(chr, range(128)) if not matches(char)))
        case "IN":
            negated = str(argument[0][0]) == "NEGATE"
            members = [(str(operation), value) for operation, value in argument[negated:]]
            found = functools.reduce(_Chars.__or__, (_one_of(operation, value) for operation, value in members))
            if negated and found.others:  # what a category matches beyond ASCII is not known: it may be anything
                return _all_but("".join(char for char in map(chr, range(128)) if char in found))
            return _Chars(found.chars, not found.others) if negated else found
    raise NotImplementedError(operation)


# ---- two readings of one text ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Collision:
    """Two sets of values that a template renders alike.

    Attributes:
        text: The key of both (``None``: there is one, but none was made up for the message).
        values: The texts of the values in each, by field.
        between: The two neighbouring fields between which the key can be cut in two places.
    """

    text: str | None = None
    values: tuple[dict[str, str], dict[str, str]] = ({}, {})
    between: tuple[str, str] | None = None


#: Pairs of positions followed at most.
_FOLLOWED = 200_000


def _readings(parts: Sequence[_Language], only: int | None = None) -> tuple[list[str], list[str]] | None:
    """The shortest text that can be cut into texts of ``parts`` in two ways, both of them (``None``: there is none).

    With ``only``, the two ways give that part another text.

    Raises:
        _TooLargeError: The parts are too large to tell.
    """
    whole = _joined(parts)
    owner = [number for number, part in enumerate(parts) for _ in part.chars]

    def reached(one: int, two: int, differ: bool) -> tuple[int, int, bool]:
        if not differ:
            mine, other = owner[one], owner[two]
            differ = mine != other and (only is None or only in (mine, other))
        return one, two, differ

    before: dict[tuple[int, int, bool], tuple[int, int, bool] | None] = {}
    found: deque[tuple[int, int, bool]] = deque()

    def follow(ones: Iterable[int], others: Iterable[int], start: tuple[int, int, bool] | None) -> None:
        others = tuple(others)
        for one in ones:
            for two in others:
                # The two readings are alike until they differ: one order of them is enough.
                if (start is None or start[0] == start[1]) and one > two:
                    continue
                state = reached(one, two, start is not None and start[2])
                if state not in before and whole.chars[one] & whole.chars[two]:
                    before[state] = start
                    found.append(state)

    follow(whole.first, whole.first, None)
    while found:
        state = found.popleft()
        one, two, differ = state
        if differ and one in whole.last and two in whole.last:
            break
        if len(before) > _FOLLOWED:
            raise _TooLargeError
        follow(whole.follow[one], whole.follow[two], state)
    else:
        return None
    path: list[tuple[int, int, bool]] = []
    at: tuple[int, int, bool] | None = state
    while at is not None:
        path.append(at)
        at = before[at]
    readings = [""] * len(parts), [""] * len(parts)
    for one, two, _ in reversed(path):
        char = (whole.chars[one] & whole.chars[two]).example() or ""
        readings[0][owner[one]] += char
        readings[1][owner[two]] += char
    return readings


def collision(template: KeyTemplate, fields: Mapping[str, FieldSpec]) -> Collision | None:
    """Two sets of values with one key, or ``None`` when the template has none.

    What is compared is the text of each value in the key: two times of one month have one text in ``{at:%Y-%m}``, as
    its author asked for.
    """
    placeholders = template.placeholders
    if len(set(template.fields)) < 2:
        return None  # no other value to run into
    parts: list[_Language] = []
    values: dict[int, tuple[str, str]] = {}  # the parts that are values, rather than text of the template
    for number, literal in enumerate(template.literals):
        if literal:
            parts.append(_words((literal,)))
        if number < len(placeholders):
            name, spec = placeholders[number]
            field = fields[name]
            refused = "".join(chars for chars, _ in field.separators)  # but those of allow_separators
            values[len(parts)] = name, spec
            parts.append(_texts(field.codec, spec, field.text_limits(), refused))
    try:
        readings = _readings(parts)
        if readings is None:
            return None
        # An example without empty values says more.
        filled = [replace(part, empty=False) if number in values else part for number, part in enumerate(parts)]
        readings = _readings(filled) or readings
        if len(set(template.fields)) == len(placeholders):
            if not all(parts[part].exact for part in values):
                return Collision()  # a month's name, say, which the example would get wrong
            longest = {name: fields[name].text_limits().max_length for name in template.fields}
            for part, (name, spec) in values.items():
                most = longest[name]
                if not spec and most is not None and max(len(reading[part]) for reading in readings) > most:
                    return Collision()  # longer texts than are counted
            texts = [{name: reading[part] for part, (name, _) in values.items()} for reading in readings]
            cut = next(part for part in values if readings[0][part] != readings[1][part])
            names = list(template.fields)
            here = min(names.index(values[cut][0]), len(names) - 2)
            return Collision("".join(readings[0]), (texts[0], texts[1]), (names[here], names[here + 1]))
        # A field that stands in several places has one value: where one place says it, the others are known, and when
        # one field alone is left, the length of the key says its text.
        known = {value for part, value in values.items() if _readings(parts, only=part) is None}
    except _TooLargeError:
        return Collision()
    return Collision() if len({name for name, spec in values.values() if (name, spec) not in known}) > 1 else None


# ---- whether a template rendered a key ------------------------------------------------------


def renders(template: KeyTemplate, fields: Mapping[str, FieldSpec]) -> Callable[[str], bool]:
    """A function that tells whether ``template`` could have rendered a stored key from values that its fields take.

    Unlike :meth:`KeyTemplate.fits`, it knows that a value holds no separator (but where the field allows it), that a
    number is one, and so on. It never says no to a key of today's declaration: what is not known counts as any text.
    """
    parts: list[_Language] = []
    placeholders = template.placeholders
    try:
        for number, literal in enumerate(template.literals):
            parts.append(_words((literal,)))
            if number < len(placeholders):
                name, spec = placeholders[number]
                field = fields[name]
                refused = "".join(chars for chars, _ in field.separators)
                texts = _known_texts(field.codec, spec, field.text_limits(), refused)
                parts.append(_anything() if texts is None else texts)
        whole = _joined(parts)
    except _TooLargeError:
        return template.fits

    def rendered(key: str) -> bool:
        if not key:
            return whole.empty
        reached: Iterable[int] = whole.first
        at: set[int] = set()
        for char in key:
            at = {position for position in reached if char in whole.chars[position]}
            if not at:
                return False
            reached = set().union(*(whole.follow[position] for position in at))
        return not whole.last.isdisjoint(at)

    return rendered
