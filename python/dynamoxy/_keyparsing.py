"""Reading fields back from stored keys: ``field(from_key=True)`` (ADR 0061).

A :class:`~dynamoxy.schema.KeyTemplate` renders a key from fields. A :class:`KeyParser` does the reverse, for models of
tables whose items hold those values in their keys only. It exists only for templates that can be taken
apart in one way (the class definition is refused otherwise), and accepts only a key that rendering the values it
found gives again, character by character: whatever a model reads, it finds again by its values.
"""

from __future__ import annotations

import contextlib
import re
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from dynamoxy.codecs import (
    BoolCodec,
    Codec,
    DateCodec,
    DateTimeCodec,
    DecimalCodec,
    EnumCodec,
    FloatCodec,
    IntCodec,
    LiteralCodec,
    OptionalCodec,
    StrCodec,
    TimedeltaCodec,
    UUIDCodec,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from dynamoxy.schema import FieldSpec, KeyTemplate

__all__ = ["KeyFormError", "KeyParser"]


class KeyFormError(ValueError):
    """A stored key that its template and codecs do not render. The message holds no part of the key."""

    def __init__(self, name: str, problem: str) -> None:
        super().__init__(problem)
        #: The key field.
        self.name = name


#: The characters other than letters and digits in the text of codecs whose values never hold others. Of these
#: exact classes: a subclass may write anything.
_PUNCTUATION: dict[type[Any], str] = {
    IntCodec: "-",
    FloatCodec: "+-.",
    DecimalCodec: "+-.",
    TimedeltaCodec: "+-.",
    BoolCodec: "",
    DateCodec: "-",
    DateTimeCodec: "+-.:",
    UUIDCodec: "-",
}

#: The format specs of whole numbers that lose nothing: ``{n:d}`` and ``{n:08d}``.
_PADDED = re.compile(r"(0[0-9]+)?d")


def _punctuation(codec: Codec[Any]) -> str | None:
    """The characters, other than letters and digits, that the text of a value may hold (``None``: any)."""
    if type(codec) not in (EnumCodec, LiteralCodec):
        return _PUNCTUATION.get(type(codec))
    members: Iterable[Any] = ()
    if isinstance(codec, EnumCodec):
        members = codec.enum_type
    elif isinstance(codec, LiteralCodec):
        members = codec.values
    if codec.key_type() is None:
        return None
    texts = "".join(str(codec.encode(member)) for member in members)
    return "".join(char for char in dict.fromkeys(texts) if not char.isalnum())


def _readable(codec: Codec[Any], spec: str) -> str | None:
    """Why the text of a value does not say what the value was (``None``: it does)."""
    if spec:
        if type(codec) is IntCodec and _PADDED.fullmatch(spec):
            return None
        return (
            f"the format {spec!r} may leave a part of the value out: leave it out of the template, and give the field "
            "a codec= that writes the text the keys hold"
        )
    if type(codec) is BoolCodec or codec.key_type() in ("S", "N"):
        return None
    return f"a {codec.describe()} has no text of its own in a key: declare a type stored as text or as a number"


def _stored(codec: Codec[Any], text: str) -> Any:
    """The stored form whose text is ``text`` (what a read of an attribute would give to ``codec``)."""
    if type(codec) is BoolCodec:
        return {"True": True, "False": False}[text]
    if codec.key_type() != "N":
        return text
    if type(codec) is IntCodec:
        return int(text)
    if type(codec) is FloatCodec:
        return float(text)  # as rendered: ``-0.0`` too
    number = Decimal(text)
    return int(number) if number == number.to_integral_value() and abs(number.adjusted()) < 40 else number


class KeyParser:
    """Reads the values of fields from the stored text of one templated key.

    A key is taken apart by its separators: every value but one may hold none of them, and a separator
    stands between any two values, so that there is one way to do it. Which values those are is known
    from the declaration: text fields refuse the separators (ADR 0037) unless ``allow_separators`` names them, and
    the text of other types holds known characters. What a codec of the application's writes is checked as a key is
    rendered.

    Args:
        where: The key field, for messages (``"Event.sk"``).
        key: The key field.
        fields: The fields of the model, by name.

    Raises:
        TypeError: The key could be taken apart in several ways, or a value's text does not say what the value was.
    """

    def __init__(self, where: str, key: FieldSpec, fields: Mapping[str, FieldSpec]) -> None:
        template = key.template
        assert template is not None
        self.attribute: str = key.attribute
        self._name = key.name
        self._template: KeyTemplate = template
        #: The fields read from this key.
        self.names: tuple[str, ...] = tuple(
            name for name in dict.fromkeys(template.fields) if fields[name].from_key is not False
        )
        self._shown = ", ".join(self.names)
        #: Whether a field is read from this key only; otherwise, the attributes that spare parsing it.
        self._always = any(not fields[name].stored for name in self.names)
        self._stored_names = frozenset(name for name in self.names if fields[name].stored)
        self._instead: tuple[str, ...] = tuple(fields[name].attribute for name in self.names if fields[name].stored)
        codec = key.codec.inner if isinstance(key.codec, OptionalCodec) else key.codec
        if type(codec) is not StrCodec:
            raise TypeError(f"{where}: from_key fields ({self._shown}) need a key declared as str without a codec=")
        self._pattern = self._compile(where, fields)
        #: (group, field, format spec, codec; ``None``: the text is the value) of each value read.
        self._values: list[tuple[int, str, str, Codec[Any] | None]] = []
        #: What a value given to a read by key goes through, for the fields with validators: they may change it.
        self._normalizers: dict[str, Callable[[Any], Any]] = {}
        for group, (name, spec) in enumerate(template.placeholders, start=1):
            if name not in self.names:
                continue
            codec = fields[name].codec
            problem = _readable(codec, spec)
            if problem is not None:
                raise TypeError(f"{where}: {name} cannot be read from a key of {template.template!r}: {problem}")
            normalizes = bool(fields[name].validators) or fields[name].outside_validator is not None
            if normalizes:
                self._normalizers[name] = fields[name].validate
            as_is = type(codec) is StrCodec and not spec and not normalizes
            self._values.append((group, name, spec, None if as_is else codec))

    def _compile(self, where: str, fields: Mapping[str, FieldSpec]) -> re.Pattern[str]:
        """The expression that takes a key apart, a group for each placeholder.

        Each group but one matches no separator, and the literal after it holds one, so that it ends at the first
        separator (or, after the open group, starts after the last ones): matching takes linear time.
        """
        template = self._template
        refused = f"{where}: {self._shown} cannot be read from keys of {template.template!r} without doubt"
        literals, placeholders = template.literals, template.placeholders
        for position, literal in enumerate(literals[1:-1]):
            if all(char.isalnum() for char in literal):
                before, after = placeholders[position][0], placeholders[position + 1][0]
                raise TypeError(
                    f"{refused}: no separator (a character that is no letter or digit, such as '#') stands between "
                    f"{before} and {after}. Declare the key without a template, and build and read it in your code"
                )
        opened: list[str] = []
        closed = f"([^{re.escape(template.separators)}]*)" if template.separators else "(.*)"
        pattern = re.escape(literals[0])
        for (name, spec), literal in zip(placeholders, literals[1:], strict=True):
            holds = self._may_hold(fields[name], spec)
            if holds:
                opened.append(f"{name} ({holds})")
            pattern += ("(.*)" if holds else closed) + re.escape(literal)
        if len(opened) > 1:
            raise TypeError(
                f"{refused}: more than one value may hold a separator: {'; '.join(opened)}. Only one of them may: "
                "remove allow_separators=, or declare the key without a template, and build and read it in your code"
            )
        return re.compile(pattern, re.DOTALL)

    def _may_hold(self, field: FieldSpec, spec: str) -> str:
        """Why the text of a value may hold a separator of the template (``""``: it does not)."""
        template = self._template
        if not template.separators:
            return ""  # one placeholder: nothing to tell apart
        if field.name in template.allow_separators:
            return "named in allow_separators"
        codec = field.codec.inner if isinstance(field.codec, OptionalCodec) else field.codec
        if spec and _readable(codec, spec) is not None:
            return f"formatted with {spec!r}"
        if type(codec) is StrCodec:
            return ""  # the field refuses them
        punctuation = _punctuation(codec)
        if punctuation is None:
            # The application's own text: check() refuses a key whose value holds one.
            return "" if codec.key_type() in ("S", "N") else f"a {codec.describe()}"
        found = [char for char in template.separators if char in punctuation]
        return f"the text of a {codec.describe()} may hold {', '.join(map(repr, found))}" if found else ""

    def needed(self, item: Mapping[str, Any]) -> bool:
        """Whether a field of ``item`` can only be read from this key."""
        return self._always or not all(attribute in item for attribute in self._instead)

    def required(self, item: Mapping[str, Any], read: frozenset[str]) -> bool:
        """Whether a projection that read the attributes ``read`` found that the item lacks one of the fields.

        An ``"if_missing"`` field that it did not read may be an attribute of the item.
        """
        return self._always or any(attribute in read and attribute not in item for attribute in self._instead)

    def values(self, key: Any, *, writes: bool = False) -> dict[str, Any]:
        """The values of :attr:`names` in the stored ``key``.

        With ``writes``, the key is one about to be written with its item, whose stored fields are read from their
        attributes: a validator that would change such a value does not matter.

        Raises:
            KeyFormError: The key is not one that the model writes.
        """
        match = self._pattern.fullmatch(key) if isinstance(key, str) else None
        if match is None:
            raise KeyFormError(
                self._name,
                f"the stored key does not have the form of its template {self._template.template!r}, which "
                f"{self._shown} {'is' if len(self.names) == 1 else 'are'} read from (from_key)",
            )
        values: dict[str, Any] = {}
        for group, name, spec, codec in self._values:
            text = match[group]
            value = text if codec is None else self._value(name, spec, codec, text, writes=writes)
            if name in values and values[name] != value:
                raise self.disagrees(name)
            values[name] = value
        return values

    def _value(self, name: str, spec: str, codec: Codec[Any], text: str, *, writes: bool) -> Any:
        where = f"the stored key holds, in the place of {name} in its template {self._template.template!r},"
        try:
            value = codec.decode(_stored(codec, text))
        except Exception:  # noqa: BLE001 - codecs raise anything, and their messages may quote the value
            value = None
        if value is None:
            raise KeyFormError(self._name, f"{where} text that is no {_described(codec)}")
        given = value
        if name in self._normalizers and not (writes and name in self._stored_names):
            # What a validator refuses is no other form: native models read it, and pydantic reports it.
            with contextlib.suppress(Exception):
                given = self._normalizers[name](value)
        try:
            written = self._template.text(name, given, codec, spec)
        except Exception:  # noqa: BLE001 - likewise
            written = None
        if written != text:
            raise KeyFormError(
                self._name,
                f"{where} a {_described(codec)} in another form than the field writes, so that no read by {name} would "
                f"find the item: give {name} a codec= that writes the form stored, declare it str, or remove a "
                "validator that changes it",
            )
        return value

    def disagrees(self, name: str) -> KeyFormError:
        """The error of a key that holds another value of ``name`` than the item's key does elsewhere."""
        return KeyFormError(self._name, f"the stored key holds two values of {name}")

    def check(self, key: str) -> None:
        """Refuses a key just rendered that could not be read back.

        Raises:
            KeyFormError: The text of a value holds a separator, or its codec does not read what it writes.
        """
        try:
            self.values(key, writes=True)
        except KeyFormError:
            raise KeyFormError(
                self._name,
                f"the key of these values could not be read back into {self._shown}: the text of a value holds a "
                f"separator of the template {self._template.template!r}, its codec does not read what it writes, or a "
                "validator of the field changes it",
            ) from None


def _described(codec: Codec[Any]) -> str:
    return codec.enum_type.__name__ if isinstance(codec, EnumCodec) else codec.describe()


def refusal(where: str, field: FieldSpec, key_fields: list[FieldSpec]) -> str | None:
    """Why a field cannot be declared with ``from_key`` (``None``: it can). ``key_fields``: those of the primary key."""
    if field.role is not None:
        return f"{where}: from_key is for the fields that a key template reads, not for the key itself"
    if field.template is not None or field.auto is not None:
        kind = "derived from a template" if field.template is not None else f"{field.auto}(), set by dynamoxy"
        return f"{where}: a field {kind} cannot be read from the key (from_key): declare it with field()"
    if field.unique:
        return f"{where}: unique=True needs a stored attribute, which a from_key field may not be; remove one of them"
    if field.optional:
        return f"{where}: a field read from the key (from_key) always has a value: declare it without None"
    if not any(spec.template is not None and field.name in spec.template.fields for spec in key_fields):
        return (
            f"{where}: from_key reads the field from the table's key, but neither partition_key(template=...) nor "
            f"sort_key(template=...) has {{{field.name}}}"
        )
    return None


type Reader = Callable[[Mapping[str, Any]], dict[str, Any]]


def reader(parsers: tuple[KeyParser, ...]) -> Reader:
    """A function that reads the ``from_key`` fields from the key attributes of an item.

    A key is left alone when the item has every one of its fields as an attribute.

    It raises :class:`KeyFormError` for a key that is missing, does not parse, or holds two values of a field.
    """

    def read(item: Mapping[str, Any]) -> dict[str, Any]:
        values: dict[str, Any] = {}
        for parser in parsers:
            if not parser.needed(item):
                continue
            found = parser.values(item.get(parser.attribute))
            if values:
                for name in values.keys() & found.keys():
                    if values[name] != found[name]:
                        raise parser.disagrees(name)
            values.update(found)
        return values

    return read
