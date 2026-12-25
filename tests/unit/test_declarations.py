"""Markers and options that would have no effect are refused, with what to write instead."""

from __future__ import annotations

import enum
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Document, Model, PydanticModel, UseCodec, field, partition_key
from dynamoxy.codecs import DateTimeCodec, JsonValue, StrCodec
from dynamoxy.schema import FieldSpec, schema_of

ISO_Z = DateTimeCodec("iso_z")
EPOCH = DateTimeCodec("epoch")
EPOCH_MS = DateTimeCodec("epoch_ms")

type UniqueText = Annotated[str, dynamoxy.Unique()]
type ZuluOf[T] = Annotated[T, UseCodec(ISO_Z)]
type Swapped[A, B] = dict[B, A]
type Zulu = Annotated[datetime, UseCodec(ISO_Z)]


def native(annotation: Any, value: Any = None, **options: Any) -> FieldSpec:
    """The field ``x`` of a native model."""
    namespace: dict[str, Any] = {
        "__module__": __name__,
        "__annotations__": {"pk": Attr[str], "x": Attr[annotation]},
        "pk": partition_key(),
    }
    if value is not None:
        namespace["x"] = value
    return schema_of(type("Native", (Model,), namespace, table="natives", **options)).fields["x"]


def pydantic_model(annotation: Any, *default: Any, **options: Any) -> FieldSpec:
    """The field ``x`` of a pydantic model."""
    namespace: dict[str, Any] = {
        "__module__": __name__,
        "__annotations__": {"pk": Annotated[str, dynamoxy.PartitionKey()], "x": annotation},
    }
    if default:
        namespace["x"] = default[0]
    return schema_of(type("Pydantic", (PydanticModel,), namespace, table="pydantics", **options)).fields["x"]


MARKERS: list[tuple[Any, Any, str]] = [
    (dynamoxy.PartitionKey(), str, r"partition_key\(\)"),
    (dynamoxy.SortKey(), str, r"sort_key\(\)"),
    (dynamoxy.Unique(), str, r"field\(unique=True\)"),
    (dynamoxy.AttributeName("y"), str, r"field\(attribute_name=\.\.\.\)"),
    (dynamoxy.Template("A#{pk}"), str, r"field\(template=\.\.\.\)"),
    (dynamoxy.FromKey(), str, r"field\(from_key=\.\.\.\)"),
    (dynamoxy.CreatedAt(), datetime, r"created_at\(\)"),
    (dynamoxy.UpdatedAt(), datetime, r"updated_at\(\)"),
    (dynamoxy.Version(), str, r"version\(\)"),
    (dynamoxy.TTL(), datetime, r"ttl\(\)"),
]


@pytest.mark.parametrize(("marker", "base", "specifier"), MARKERS, ids=lambda value: type(value).__name__)
def test_markers_of_pydantic_models_are_refused_in_native_ones(marker: Any, base: Any, specifier: str) -> None:
    name = type(marker).__name__
    for annotation in (Annotated[base, marker], Annotated[base, marker] | None, list[Annotated[base, marker]]):
        with pytest.raises(TypeError, match=rf"Native\.x: {name}\(\) is a marker for pydantic models .* {specifier}"):
            native(annotation)


@pytest.mark.parametrize(("marker", "base", "_specifier"), MARKERS, ids=lambda value: type(value).__name__)
def test_markers_inside_the_annotation_of_a_pydantic_field_are_refused(marker: Any, base: Any, _specifier: str) -> None:
    name = type(marker).__name__
    for annotation in (
        Annotated[base, marker] | None,
        list[Annotated[base, marker]],
        dict[str, Annotated[base, marker]],
    ):
        with pytest.raises(TypeError, match=rf"Pydantic\.x: {name}\(\) has no effect inside .* outside"):
            pydantic_model(annotation)


def test_markers_in_a_type_alias_are_refused() -> None:
    with pytest.raises(TypeError, match=r"Pydantic\.x: Unique\(\) has no effect inside"):
        pydantic_model(UniqueText)
    with pytest.raises(TypeError, match=r"Native\.x: Unique\(\) is a marker"):
        native(UniqueText)


def test_the_class_of_a_marker_is_refused() -> None:
    for marker in (dynamoxy.Unique, dynamoxy.CreatedAt, UseCodec):
        message = rf"x: Annotated\[\.\.\., {marker.__name__}\] has no effect"
        with pytest.raises(TypeError, match=message):
            native(Annotated[datetime, marker])
        with pytest.raises(TypeError, match=message):
            pydantic_model(Annotated[datetime, marker])


@pytest.mark.parametrize(
    ("annotation", "names"),
    [
        (Annotated[str, dynamoxy.PartitionKey(), dynamoxy.SortKey()], "PartitionKey and SortKey"),
        (Annotated[datetime | None, dynamoxy.CreatedAt(), dynamoxy.UpdatedAt()], "CreatedAt and UpdatedAt"),
        (Annotated[datetime | None, dynamoxy.CreatedAt(), dynamoxy.TTL()], "CreatedAt and TTL"),
        (Annotated[str, dynamoxy.AttributeName("a"), dynamoxy.AttributeName("b")], "AttributeName"),
        (Annotated[str, dynamoxy.Template("A#{pk}"), dynamoxy.Template("B#{pk}")], "Template"),
        (Annotated[datetime, UseCodec(ISO_Z), UseCodec(EPOCH)], "UseCodec"),
        (Annotated[datetime | None, dynamoxy.CreatedAt("epoch"), UseCodec(ISO_Z)], "CreatedAt and UseCodec"),
        (Annotated[datetime | None, UseCodec(ISO_Z), dynamoxy.CreatedAt("epoch")], "UseCodec and CreatedAt"),
    ],
)
def test_markers_that_contradict_each_other_are_refused(annotation: Any, names: str) -> None:
    with pytest.raises(TypeError, match=rf"Pydantic\.x: {names} markers contradict each other"):
        pydantic_model(annotation)


def test_a_marker_given_twice_is_no_contradiction() -> None:
    assert pydantic_model(Annotated[UniqueName, dynamoxy.Unique(), dynamoxy.AttributeName("n")]).attribute == "n"
    codec = UseCodec(ISO_Z)
    assert pydantic_model(Annotated[Annotated[datetime, codec], codec]).codec is ISO_Z
    assert native(Annotated[Annotated[datetime, codec], codec]).codec is ISO_Z


UniqueName = Annotated[str, dynamoxy.Unique(), dynamoxy.AttributeName("n")]


def test_a_template_and_an_automatic_value_are_refused() -> None:
    with pytest.raises(TypeError, match=r"Pydantic\.x: a field with a template cannot be Version\(\) too"):
        pydantic_model(Annotated[str | None, dynamoxy.Template("A#{pk}"), dynamoxy.Version()], None)


@pytest.mark.parametrize(
    "declare",
    [
        lambda: native(Annotated[datetime, UseCodec(ISO_Z)], field(codec=EPOCH)),
        lambda: native(Annotated[datetime, UseCodec(ISO_Z)] | None, field(codec=EPOCH)),
        lambda: native(Annotated[datetime, UseCodec(ISO_Z)], dynamoxy.created_at(format="epoch")),
        lambda: native(Annotated[datetime, UseCodec(ISO_Z), UseCodec(EPOCH)]),
        lambda: native(Annotated[Zulu | None, UseCodec(EPOCH)]),
        lambda: pydantic_model(Annotated[Zulu | None, UseCodec(EPOCH)]),
    ],
)
def test_two_codecs_are_refused(declare: Callable[[], FieldSpec]) -> None:
    with pytest.raises(TypeError, match=r"x: is given two codecs, and only one can store its values"):
        declare()


def test_codecs_work_wherever_an_annotation_names_them() -> None:
    class Upper(StrCodec):
        """Text of its own."""

    upper = Upper()
    when = datetime(2026, 1, 1, tzinfo=UTC)
    for build in (native, pydantic_model):
        assert build(Annotated[datetime, UseCodec(ISO_Z)] | None).codec.encode(when)[-1] == "Z"
        assert build(list[Zulu]).codec.encode([when])[0][-1] == "Z"
        assert build(Annotated[str, UseCodec(upper)]).codec is upper
        assert build(ZuluOf[datetime]).codec is ISO_Z
        assert build(ZuluOf[datetime] | None).optional
        assert build(Swapped[int, str]).codec.encode({"a": 1}) == {"a": 1}
        assert build(JsonValue).optional  # an alias that names itself


@pytest.mark.parametrize("codec", [ISO_Z, EPOCH_MS, StrCodec()], ids=["iso_z", "epoch_ms", "text"])
def test_a_ttl_must_be_stored_as_epoch_seconds(codec: Any) -> None:
    message = r"x: DynamoDB expires items by epoch seconds only"
    with pytest.raises(TypeError, match=message):
        native(Annotated[datetime, UseCodec(codec)], dynamoxy.ttl())
    with pytest.raises(TypeError, match=message):
        pydantic_model(Annotated[datetime, dynamoxy.TTL(), UseCodec(codec)])


def test_a_ttl_keeps_a_codec_that_stores_epoch_seconds() -> None:
    class Days(dynamoxy.codecs.Codec[timedelta]):
        dynamo_type = "N"

    class Unsaid(dynamoxy.codecs.Codec[datetime]):
        """Does not say what it stores: it may be text."""

    with pytest.raises(TypeError, match=r'dynamo_type = "N"'):
        native(Annotated[datetime, UseCodec(Unsaid())], dynamoxy.ttl())
    days = Days()
    assert native(Annotated[datetime, UseCodec(EPOCH)], dynamoxy.ttl()).codec is EPOCH
    assert native(Annotated[timedelta, UseCodec(days)], dynamoxy.ttl()).codec is days
    assert pydantic_model(Annotated[datetime, dynamoxy.TTL(), UseCodec(EPOCH)]).codec is EPOCH


def test_an_automatic_time_takes_the_codec_of_an_alias_with_arguments() -> None:
    assert native(ZuluOf[datetime], dynamoxy.created_at()).codec.inner is ISO_Z  # type: ignore[attr-defined]
    assert pydantic_model(Annotated[ZuluOf[datetime] | None, dynamoxy.CreatedAt()], None).codec.inner is ISO_Z  # type: ignore[attr-defined]


def test_automatic_times_are_datetimes() -> None:
    for annotation in (str, int, dynamoxy.codecs.date, list[datetime]):
        with pytest.raises(TypeError, match=r"Native\.x: updated_at\(\) holds the time of a write, a datetime"):
            native(annotation, dynamoxy.updated_at())
        with pytest.raises(TypeError, match=r"Pydantic\.x: created_at\(\) holds the time of a write, a datetime"):
            pydantic_model(Annotated[annotation, dynamoxy.CreatedAt("epoch")])
    assert native(Any, dynamoxy.created_at()).auto == "created_at"
    assert pydantic_model(Annotated[pydantic.AwareDatetime | None, dynamoxy.CreatedAt()], None).auto == "created_at"


@pytest.mark.parametrize(("model_format", "codec"), [("epoch", EPOCH_MS), ("epoch_ms", EPOCH)])
def test_numbers_that_an_ignored_codec_left_are_not_read_as_another_time(model_format: Any, codec: Any) -> None:
    with pytest.raises(TypeError, match=rf"dynamoxy 0\.9\.1 ignored it .* created_at\(format='{codec.format}'\)"):
        native(Annotated[datetime, UseCodec(codec)], dynamoxy.created_at(), datetime_format=model_format)
    given = native(datetime, dynamoxy.created_at(format=codec.format), datetime_format=model_format)
    assert given.codec.dynamo_type == "N"


class Size(enum.IntEnum):
    SMALL = 1


class Color(enum.StrEnum):
    RED = "red"


@pytest.mark.parametrize("annotation", [int, float, Decimal, bool, datetime, timedelta, Size, int | None])
@pytest.mark.parametrize("option", [{"min_length": 1}, {"max_length": 3}, {"pattern": "a"}], ids=str)
def test_constraints_that_nothing_checks_are_refused(annotation: Any, option: dict[str, Any]) -> None:
    (name,) = option
    with pytest.raises(TypeError, match=rf"Native\.x: {name}= has no effect on "):
        native(annotation, field(**option))


@pytest.mark.parametrize("name", ["min_length", "max_length"])
def test_lengths_must_be_counts(name: str) -> None:
    for value, error in ((1.5, TypeError), (True, TypeError), ("3", TypeError), (-1, ValueError)):
        with pytest.raises(error, match=rf"Native\.x: {name} must be "):
            native(str, field(**{name: value}))  # type: ignore[arg-type]


def test_constraints_that_are_checked_are_accepted() -> None:
    for annotation in (str, Color, Any, Annotated[str, UseCodec(StrCodec())]):
        native(annotation, field(min_length=1, max_length=3, pattern="red"))
    for annotation in (bytes, list[int], set[str], dict[str, int]):
        native(annotation, field(min_length=1, max_length=3))
        with pytest.raises(TypeError, match=r"Native\.x: pattern= has no effect on "):
            native(annotation, field(pattern="a"))


@pytest.mark.parametrize(
    "option",
    [{"min_length": 1}, {"pattern": "a"}, {"ge": "a"}, {"validators": (str.lower,)}, {"immutable": True}],
    ids=str,
)
def test_options_of_a_field_with_a_template_that_nothing_checks_are_refused(option: dict[str, Any]) -> None:
    (name,) = option
    with pytest.raises(TypeError, match=rf"Native\.x: {name}= has no effect on a field with a template"):
        native(str, field(template="A#{pk}", **option))
    assert native(str, field(template="A#{pk}", unique=True)).unique


def test_a_default_and_a_factory_are_refused() -> None:
    for specifier in (field, partition_key, dynamoxy.ttl):
        with pytest.raises(TypeError, match="cannot have both default= and default_factory="):
            specifier(default="a", default_factory=str)  # type: ignore[call-overload]


def test_native_specifiers_are_refused_in_pydantic_models() -> None:
    for specifier in (field(unique=True), dynamoxy.created_at()):
        with pytest.raises(TypeError, match=r"Pydantic\.x: field\(\), .* have no effect in a pydantic model"):
            pydantic_model(str, specifier)


@pytest.mark.parametrize(
    ("annotation", "specifier", "option"),
    [
        (str, partition_key(), r"partition_key\(\)"),
        (str, field(unique=True), "unique=True"),
        (str, field(immutable=True), "immutable=True"),
        (str, dynamoxy.version(), r"version\(\)"),
        (datetime, dynamoxy.created_at(), r"created_at\(\)"),
        (datetime, dynamoxy.ttl(), r"ttl\(\)"),
    ],
)
def test_options_of_items_are_refused_in_nested_documents(annotation: Any, specifier: Any, option: str) -> None:
    namespace = {"__module__": __name__, "__annotations__": {"y": Attr[annotation]}, "y": specifier}
    document = type("Nested", (Document,), namespace)
    for nested in (document, list[document], dict[str, document]):  # type: ignore[valid-type]
        with pytest.raises(TypeError, match=rf"Native\.x: Nested\.y is declared with {option}, which has no effect"):
            native(nested)


def test_markers_of_items_are_refused_in_nested_pydantic_models() -> None:
    class Nested(pydantic.BaseModel):
        y: Annotated[str, dynamoxy.Unique()]

    with pytest.raises(TypeError, match=r"Pydantic\.x: Nested\.y is declared with unique=True, which has no effect"):
        pydantic_model(Nested)


def test_the_model_of_a_table_may_be_nested_as_a_copy_of_its_item() -> None:
    class Product(Model, table="products"):
        sku: Attr[str] = partition_key()
        name: Attr[str] = field(unique=True)
        made: Attr[datetime] = dynamoxy.created_at()

    class Snapshot(PydanticModel, table="snapshots"):
        sku: Annotated[str, dynamoxy.PartitionKey()]
        name: Annotated[str, dynamoxy.Unique()]

    native(Product)
    pydantic_model(list[Snapshot])


def test_a_document_may_give_a_model_its_fields() -> None:
    class Stamps(Document):
        made: Attr[datetime] = dynamoxy.created_at()

    class Note(Stamps, Model, table="notes"):
        note_id: Attr[str] = partition_key()

    assert schema_of(Note).created_at_field is not None


type Children = list[Node]
type Later = Annotated[Declared, dynamoxy.Unique()]


class Node(PydanticModel, table="nodes"):
    node_id: Annotated[str, dynamoxy.PartitionKey()]
    children: Children = pydantic.Field(default_factory=list)


class Early(PydanticModel, table="earlies"):
    early_id: Annotated[str, dynamoxy.PartitionKey()]
    later: Later


class NativeNode(Model, table="nodes"):
    node_id: Attr[str] = partition_key()
    child: Attr[NativeChild | None] = field(default=None)


type NativeChild = Annotated[Declared, dynamoxy.Unique()]


class Declared(pydantic.BaseModel):
    name: str


def test_an_alias_may_name_a_class_declared_later() -> None:
    assert "children" in schema_of(Node).fields
    with pytest.raises(TypeError, match=r"Early\.later: Unique\(\) has no effect inside"):
        schema_of(Early)  # once the names of its annotations are known
    with pytest.raises(TypeError, match=r"NativeNode\.child: Unique\(\) is a marker"):
        schema_of(NativeNode)
