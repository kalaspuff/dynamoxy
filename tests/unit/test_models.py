"""Native models: declaration, validation, encoding, keys and schema errors (no I/O)."""

from __future__ import annotations

import copy
import sys
import textwrap
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal, cast
from uuid import uuid4

import pytest

import dynamoxy
from dynamoxy import (
    Attr,
    Document,
    Model,
    _core,
    created_at,
    field,
    partition_key,
    schema_of,
    sort_key,
    ttl,
    updated_at,
)
from dynamoxy.constraints import guard_key
from dynamoxy.expressions import ExpressionBuilder
from tests.models import Customer, Event, LineItem, Order, OrderStatus, Status, User


class Price(Model, table="prices"):
    sku: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(template="PRICE#{amount}#{at:%Y-%m-%d}")
    amount: Attr[Decimal]
    at: Attr[datetime]
    seat: Attr[Decimal | None] = field(default=None, unique=True)


def make_user(**changes: Any) -> User:
    values: dict[str, Any] = {"user_id": "u1", "email": "ada@example.com", "name": "Ada"}
    values.update(changes)
    return User(**values)


def test_construction_defaults_and_repr() -> None:
    user = make_user()
    assert (user.visits, user.tags, user.status, user.age) == (0, set(), Status.ACTIVE, None)
    assert (user.created_at, user.version) == (None, None), "automatic fields are set on write"
    assert repr(user).startswith("User(user_id='u1', email='ada@example.com'")
    assert user == make_user()
    assert user != make_user(name="Bob")
    with pytest.raises(TypeError):
        hash(user)


class Shelf(Model, table="shelves"):
    """Mutable defaults (a list, a dict and a document) given with ``default=``."""

    shelf_id: Attr[str] = partition_key()
    labels: Attr[list[str]] = field(default=[])
    sizes: Attr[dict[str, int]] = field(default={"width": 1})
    line: Attr[LineItem] = field(default=LineItem(sku="none", quantity=1, price=Decimal(0)))


def test_mutable_defaults_are_copied_for_each_instance() -> None:
    first, second = Shelf(shelf_id="a"), Shelf(shelf_id="b")
    first.labels.append("x")
    first.sizes["width"] = 2
    first.line.quantity = 5
    assert (second.labels, second.sizes, second.line.quantity) == ([], {"width": 1}, 1)
    # Items without the attributes (written before the fields existed) decode with copies too.
    read = [Shelf.from_item({"shelf_id": shelf_id}) for shelf_id in ("c", "d")]
    read[0].labels.append("y")
    read[0].line.sku = "changed"
    assert (read[1].labels, read[1].line.sku, Shelf(shelf_id="e").labels) == ([], "none", [])
    assert schema_of(Shelf).fields["line"].default.quantity == 1, "the declared default is unchanged"


class Badge(Document):
    label: Attr[str | None] = field(default="new")
    levels: Attr[set[int]] = field(default_factory=lambda: {1})


class Card(Model, table="cards"):
    """Fields that can be ``None`` or an empty set, with defaults that are neither."""

    card_id: Attr[str] = partition_key()
    nickname: Attr[str | None] = field(default="anon")
    roles: Attr[frozenset[str]] = field(default=frozenset({"member"}))
    labels: Attr[set[str] | None] = field(default_factory=lambda: {"x"})
    expires_at: Attr[datetime | None] = ttl(default=datetime(2030, 1, 1, tzinfo=UTC))
    visits: Attr[int] = field(default=3)
    badge: Attr[Badge] = field(default_factory=Badge)


def test_none_and_empty_sets_read_back_as_written() -> None:
    card = Card(
        card_id="c1",
        nickname=None,
        roles=frozenset(),
        labels=None,
        expires_at=None,
        badge=Badge(label=None, levels=set()),
    )
    item = card.to_item()
    assert item == {"card_id": "c1", "visits": 3, "badge": {}}, "None and empty sets are stored as nothing"
    assert Card.from_item(item) == card, "and nothing reads as them, not as the defaults"
    assert (Card(card_id="c2").nickname, Card(card_id="c2").badge.label) == ("anon", "new"), "new instances get them"
    # Items without the attributes (written before the fields existed) read the same; fields that
    # can be neither None nor an empty set read their default.
    old = Card.from_item({"card_id": "c3"})
    assert (old.nickname, old.roles, old.labels, old.expires_at, old.visits) == (None, frozenset(), None, None, 3)
    assert old.badge == Badge()
    # A set field that can be None stores None and an empty set alike: both read back as None.
    assert Card.from_item(Card(card_id="c4", labels=set()).to_item()).labels is None


def test_validation_collects_every_field_error() -> None:
    with pytest.raises(dynamoxy.ValidationError) as caught:
        User(user_id="u1", email="not-an-email", name="", age=-1)  # type: ignore[call-arg]
    errors = {error.path: error.message for error in caught.value.errors}
    assert set(errors) == {"email", "name", "age"}
    assert "pattern" in errors["email"]
    assert "at least 1" in errors["name"]
    assert "greater than or equal to 0" in errors["age"]


def test_constructor_rejects_unknown_and_automatic_fields() -> None:
    with pytest.raises(TypeError, match="unexpected keyword argument 'nickname'"):
        make_user(nickname="x")
    with pytest.raises(TypeError, match="set automatically"):
        make_user(version=3)
    with pytest.raises(dynamoxy.ValidationError, match="name: is required"):
        User(user_id="u1", email="a@b.c")  # type: ignore[call-arg]


def test_assignment_validates() -> None:
    user = make_user()
    user.age = 30
    with pytest.raises(dynamoxy.ValidationError, match="expected int"):
        user.age = "30"  # type: ignore[assignment]
    with pytest.raises(dynamoxy.ValidationError, match="must not be None"):
        user.name = None  # type: ignore[assignment]
    user.status = "suspended"  # type: ignore[assignment]
    assert user.status is Status.SUSPENDED
    with pytest.raises(AttributeError, match="cannot delete"):
        del user.name


def test_encoding_round_trip_and_stored_form() -> None:
    user = make_user(tags={"a"}, age=7)
    item = user.to_item()
    assert item == {
        "user_id": "u1",
        "email": "ada@example.com",
        "name": "Ada",
        "age": 7,
        "visits": 0,
        "tags": {"a"},
        "status": "active",
    }
    assert User.from_item(item) == user


def test_documents_nest_as_maps() -> None:
    order = Order(
        customer_id="c1",
        order_id="o1",
        placed_at=datetime(2026, 1, 1, tzinfo=UTC),
        total=Decimal("9.50"),
        lines=[LineItem(sku="A", quantity=2, price=Decimal("4.75"))],
    )
    item = order.to_item()
    assert item["lines"] == [{"sku": "A", "quantity": 2, "price": Decimal("4.75")}]
    assert item["pk"] == "CUSTOMER#c1"
    assert item["sk"] == "ORDER#o1"
    assert item["gsi1pk"] == "STATUS#new"
    assert item["gsi1sk"] == "2026-01-01T00:00:00.000000+00:00"
    assert item["_type"] == "Order"
    decoded = Order.from_item(item)
    assert decoded.lines == [LineItem(sku="A", quantity=2, price=Decimal("4.75"))]
    assert decoded.to_dict()["lines"] == [{"sku": "A", "quantity": 2, "price": Decimal("4.75")}]
    with pytest.raises(dynamoxy.ValidationError, match="quantity"):
        LineItem(sku="A", quantity=0, price=Decimal(1))


def test_derived_fields_cannot_be_assigned() -> None:
    order = Order(customer_id="c1", order_id="o1", placed_at=datetime(2026, 1, 1, tzinfo=UTC), total=Decimal(1))
    with pytest.raises(AttributeError, match="derived from"):
        order.pk = "x"
    with pytest.raises(TypeError, match="set automatically"):
        Order(pk="x", customer_id="c1", order_id="o1", placed_at=datetime.now(UTC), total=Decimal(1))  # type: ignore[call-arg]


def test_keys_from_values_and_instances() -> None:
    assert User.key(User.user_id.eq("u1")) == {"user_id": "u1"}
    assert User.key(User.user_id.eq("u1")) == {"user_id": "u1"}
    assert Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o1")) == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    assert Order.key(Order.pk.eq("CUSTOMER#c1"), Order.sk.eq("ORDER#o1")) == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    assert Customer.key(Customer.customer_id.eq("c1")) == {"pk": "CUSTOMER#c1", "sk": "PROFILE"}
    assert Event.key(Event.stream.eq("s"), Event.seq.eq(3)) == {"stream": "s", "seq": 3}
    with pytest.raises(ValueError, match=r"the key needs Order\.sk\.eq\(\.\.\.\)"):
        Order.key(Order.customer_id.eq("c1"))
    with pytest.raises(ValueError, match="unexpected key arguments"):
        User.key(User.user_id.eq("u1"), User.name.eq("Ada"))
    with pytest.raises(dynamoxy.ValidationError, match="expected int"):
        Event.key(Event.stream.eq("s"), Event.seq.eq("three"))  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match=r"Order\.customer_id: expected str, got int"):
        Order.key(Order.customer_id.eq(1), Order.order_id.eq("o1"))  # type: ignore[arg-type]
    assert make_user().primary_key() == {"user_id": "u1"}


def test_keys_from_values_refuse_none() -> None:
    # Templated keys accept None as their stored value (`pk` is derived), which a key never is.
    with pytest.raises(dynamoxy.ValidationError, match=r"Order\.pk: must not be None"):
        Order.key(Order.pk.eq(None), Order.sk.eq("ORDER#o1"))  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match=r"Order\.customer_id: must not be None"):
        Order.key(Order.customer_id.eq(None), Order.order_id.eq("o1"))  # type: ignore[arg-type]
    with pytest.raises(dynamoxy.ValidationError, match=r"User\.user_id: must not be None"):
        User.key(User.user_id.eq(None))  # type: ignore[arg-type]


def _one_word(value: str) -> str:
    if " " in value.strip():
        raise ValueError("must be one word")
    return value.strip().lower()


class Handle(Model, table="handles"):
    """Key fields whose validators normalize values, and refuse some."""

    handle: Attr[str] = partition_key(min_length=2, validators=(str.lower,))
    slug: Attr[str] = sort_key(attribute_name="sk", validators=(_one_word,))


def test_keys_from_values_are_validated_like_stored_values() -> None:
    stored = Handle(handle="Ada", slug=" Intro ").primary_key()
    assert stored == {"handle": "ada", "sk": "intro"}
    assert Handle.key(Handle.handle.eq("ADA"), Handle.slug.eq("intro ")) == stored, "positional values"
    assert Handle.key(Handle.handle.eq("Ada"), Handle.slug.eq(" INTRO")) == stored, "field names"
    assert Handle.key(Handle.handle.eq("aDA"), Handle.slug.eq("Intro")) == stored, "attribute names"
    with pytest.raises(dynamoxy.ValidationError, match=r"Handle\.handle: must have at least 2"):
        Handle.key(Handle.handle.eq("a"), Handle.slug.eq("intro"))
    with pytest.raises(dynamoxy.ValidationError, match=r"Handle\.slug: must be one word") as caught:
        Handle.key(Handle.handle.eq("ada"), Handle.slug.eq("two words"))
    assert [(error.path, error.message, error.value) for error in caught.value.errors] == [
        ("slug", "must be one word", "two words")
    ]


def test_schema_describes_the_model() -> None:
    schema = schema_of(User)
    assert schema.table == "users"
    assert schema.partition_key is not None
    assert schema.partition_key.name == "user_id"
    assert [spec.name for spec in schema.unique_fields] == ["email"]
    assert schema.version_field is not None
    assert schema.created_at_field is not None
    assert set(schema.indexes) == {"by_email", "by_status"}
    assert schema.indexes["by_status"].projection.type == "KEYS_ONLY"
    assert schema_of(Event).indexes["by_kind_local"].kind == "local"
    assert schema_of(Event).ttl_field is not None
    assert schema_of(Event).ttl_field.codec.encode(datetime(2026, 1, 1, tzinfo=UTC)) == 1767225600  # type: ignore[union-attr]
    assert schema_of(Order).type_attribute == "_type"
    assert schema_of(Order).entity == "Order"


def test_projection_includes_fields_of_its_own_class_body() -> None:
    class Thing(Model, table="things"):
        pk: Attr[str] = partition_key()
        kind: Attr[str] = field(default="")
        name: Attr[str] = field(default="", attribute_name="nm")

        by_kind = dynamoxy.GlobalIndex(partition_key=kind, projection=dynamoxy.Projection.include(name, "extra"))

    assert schema_of(Thing).indexes["by_kind"].projection == dynamoxy.Projection.include("name", "extra")
    assert dynamoxy.table.definitions_for([Thing])[0].indexes[0].projection.attributes == ("nm", "extra")
    assert dynamoxy.Projection.include(Thing.name) == dynamoxy.Projection("INCLUDE", ("name",))


def test_projection_refuses_a_field_that_is_never_declared() -> None:
    class Thing(Model, table="things"):
        pk: Attr[str] = partition_key()

        by_pk = dynamoxy.GlobalIndex(partition_key=pk, projection=dynamoxy.Projection.include(field()))

    with pytest.raises(TypeError, match=r"Thing: index 'by_pk': .* pass the field name as a string"):
        schema_of(Thing)


def test_index_keys_that_are_builtins_say_to_name_the_field() -> None:
    # `id: Attr[str]` has no class attribute while the class body runs: `id` there is the builtin.
    with pytest.raises(TypeError, match=r"Message\.by_id: index 'by-id': sort_key is Python's builtin id, not a field"):

        class Message(Model, table="messages"):
            thread: Attr[str] = partition_key()
            sent_at: Attr[str] = sort_key()
            id: Attr[str]
            by_id = dynamoxy.LocalIndex("by-id", sort_key=id)  # type: ignore[arg-type]

    with pytest.raises(TypeError, match=r"Pass the field name as a string: partition_key='type'"):

        class Thing(Model, table="things"):
            pk: Attr[str] = partition_key()
            type: Attr[str]
            by_type = dynamoxy.GlobalIndex(partition_key=type)  # type: ignore[arg-type]

    with pytest.raises(TypeError, match=r"index 'by_n': partition_key must be a field .* not int"):

        class Numbered(Model, table="things"):
            pk: Attr[str] = partition_key()
            by_n = dynamoxy.GlobalIndex(partition_key=3)  # type: ignore[arg-type]

    with pytest.raises(TypeError, match=r"Projection\.include\(\): an attribute is Python's builtin hash.*: 'hash'"):
        dynamoxy.Projection.include("a", hash)  # type: ignore[arg-type]

    # Declarations that never went through a class body are checked when the schema is built.
    class Late(Model, table="things"):
        pk: Attr[str] = partition_key()
        id: Attr[str]

    index = dynamoxy.GlobalIndex("by-id", partition_key="pk")
    index.partition_key = id  # type: ignore[assignment]
    type.__setattr__(Late, "by_id", index)
    with pytest.raises(TypeError, match=r"Late: index 'by-id': partition_key is Python's builtin id"):
        schema_of(Late)


def test_schema_errors_are_explained() -> None:
    class NoKey(Model, table="broken"):
        name: Attr[str]

    with pytest.raises(TypeError, match="exactly one partition key"):
        schema_of(NoKey)

    class BadTemplate(Model, table="broken"):
        pk: Attr[str] = partition_key(template="X#{missing}")

    with pytest.raises(TypeError, match="refers to 'missing'"):
        schema_of(BadTemplate)

    class ListKey(Model, table="broken"):
        pk: Attr[list[str]] = partition_key()

    with pytest.raises(TypeError, match="key attributes must be stored as text, numbers or bytes"):
        schema_of(ListKey)

    class OptionalKey(Model, table="broken"):
        pk: Attr[str] = partition_key()
        sk: Attr[datetime | None] = sort_key(codec=dynamoxy.codecs.DateTimeCodec("iso_z"))

    with pytest.raises(TypeError, match=r"OptionalKey\.sk: key attributes cannot be optional"):
        schema_of(OptionalKey)

    class TwoSorts(Model, table="broken"):
        pk: Attr[str] = partition_key()
        a: Attr[str] = sort_key()
        b: Attr[str] = sort_key()

    with pytest.raises(TypeError, match="2 sort key fields"):
        schema_of(TwoSorts)

    class Clash(Model, table="broken"):
        pk: Attr[str] = partition_key()
        a: Attr[str] = field(attribute_name="x")
        b: Attr[str] = field(attribute_name="x")

    with pytest.raises(TypeError, match="both stored as 'x'"):
        schema_of(Clash)

    with pytest.raises(TypeError, match="cannot have a default"):
        field(template="X#{a}", default="y")  # type: ignore[call-overload]


def test_inheritance_and_abstract_models() -> None:
    class Base(Model, abstract=True):
        created: Attr[str] = field(default="now")

    class Thing(Base, table="things"):
        thing_id: Attr[str] = partition_key()

    thing = Thing(thing_id="t1")
    assert thing.to_item() == {"thing_id": "t1", "created": "now"}
    assert not schema_of(Base).is_table


@pytest.mark.skipif(sys.version_info < (3, 14), reason="Python 3.14 evaluates annotations lazily (PEP 649)")
def test_lazy_annotations_may_refer_to_classes_declared_later() -> None:
    # This module's annotations are strings (`from __future__ import annotations`); compile the
    # models without inheriting that flag, so that theirs are evaluated lazily.
    source = textwrap.dedent(
        """
        from dynamoxy import Attr, Document, Model, field, partition_key

        class Shipment(Model, table="shipments"):
            shipment_id: Attr[str] = partition_key()
            address: Attr[Address | None] = field(default=None)

        class Address(Document):
            city: Attr[str]
        """
    )
    namespace: dict[str, Any] = {}
    exec(compile(source, "<lazy annotations>", "exec", dont_inherit=True), namespace)
    shipment = namespace["Shipment"](shipment_id="s1", address=namespace["Address"](city="Lund"))
    assert shipment.to_item() == {"shipment_id": "s1", "address": {"city": "Lund"}}


def test_attribute_names_and_custom_codecs() -> None:
    class Stored(Model, table="stored"):
        name: Attr[str] = partition_key(attribute_name="PK")
        data: Attr[dict[str, Any]] = field(default_factory=dict, codec=dynamoxy.codecs.JsonCodec(), attribute_name="d")

    item = Stored(name="k", data={"x": [1, 2]}).to_item()
    assert item == {"PK": "k", "d": '{"x":[1,2]}'}
    assert Stored.from_item(item).data == {"x": [1, 2]}
    assert str(Stored.name) == "PK"
    assert Stored.key(Stored.name.eq("k")) == {"PK": "k"}


class Setting(Model, table="settings"):
    """Optional fields with a codec of their own (``codec=``, ``UseCodec``) or a ``Literal`` of ``None``."""

    setting_id: Attr[str] = partition_key()
    data: Attr[dict[str, Any] | None] = field(default=None, codec=dynamoxy.codecs.JsonCodec())
    changed_at: Attr[datetime | None] = field(default=None, codec=dynamoxy.codecs.DateTimeCodec("iso_z"))
    checked_at: Attr[Annotated[datetime | None, dynamoxy.UseCodec(dynamoxy.codecs.DateTimeCodec("epoch"))]] = field(
        default=None
    )
    state: Attr[Literal["on", "off", None]] = field(default=None)  # noqa: PYI061 - the spelling under test
    closed_at: Attr[datetime | None] = field(codec=dynamoxy.codecs.DateTimeCodec("epoch_ms"))  # no default


def test_fields_with_a_codec_of_their_own_may_be_optional() -> None:
    setting = Setting(setting_id="s1", closed_at=None)
    assert (setting.data, setting.changed_at, setting.checked_at, setting.state, setting.closed_at) == (None,) * 5
    assert setting.to_item() == {"setting_id": "s1"}, "None is not stored"
    assert Setting.from_item({"setting_id": "s1"}) == setting
    assert all(spec.optional for name, spec in schema_of(Setting).fields.items() if name != "setting_id")
    moment = datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)
    setting.data, setting.changed_at, setting.checked_at, setting.closed_at = {"a": [1]}, moment, moment, moment
    setting.state = "on"
    item = setting.to_item()
    assert item == {
        "setting_id": "s1",
        "data": '{"a":[1]}',
        "changed_at": "2026-10-13T08:48:47.000000Z",
        "checked_at": 1791881327,
        "state": "on",
        "closed_at": 1791881327000,
    }
    assert Setting.from_item(item) == setting
    setting.data = None
    with pytest.raises(dynamoxy.ValidationError, match="expected one of 'on', 'off'"):
        setting.state = "maybe"  # type: ignore[assignment]
    with pytest.raises(dynamoxy.ValidationError, match="closed_at: is required"):
        Setting(setting_id="s1")  # type: ignore[call-arg]


def test_fields_must_not_shadow_the_model_api() -> None:
    with pytest.raises(TypeError, match=r"attribute_name='key'"):

        class Shadow(Model, table="shadow"):
            key: Attr[str] = partition_key()  # pyrefly: ignore[bad-override]


@pytest.mark.parametrize(
    "name",
    [
        "create",
        "get",
        "get_or_raise",
        "exists",
        "batch_get",
        "query",
        "scan",
        "save",
        "delete",
        "update",
        "add",
        "increment",
        "decrement",
        "refresh",
    ],
)
def test_persistence_methods_are_part_of_the_model_api(name: str) -> None:
    namespace = {"__annotations__": {"pk": Attr[str], name: Attr[int]}, "pk": partition_key()}
    with pytest.raises(TypeError, match=rf"Shadow\.{name}: the name is part of the model API"):
        type("Shadow", (Model,), namespace, table="shadow")


def test_documents_may_use_the_names_of_model_methods() -> None:
    class Change(Document):
        add: Attr[list[str]] = field(default_factory=list)
        delete: Attr[list[str]] = field(default_factory=list)
        key: Attr[str | None] = field(default=None)

    change = Change(add=["a"], key="k")
    assert (change.add, change.delete, change.key) == (["a"], [], "k")
    with pytest.raises(TypeError, match=r"Patch\.copy: the name is part of the model API"):

        class Patch(Document):
            copy: Attr[str]  # pyrefly: ignore[bad-override]


def test_item_decode_errors_name_the_attribute() -> None:
    with pytest.raises(dynamoxy.ItemDecodeError, match="no 'name' attribute") as caught:
        User.from_item({"user_id": "u1", "email": "a@b.c"})
    assert caught.value.key == {"user_id": "u1"}
    with pytest.raises(dynamoxy.ItemDecodeError, match="cannot decode"):
        User.from_item({"user_id": "u1", "email": "a@b.c", "name": "x", "status": "deleted"})


def test_messages_leave_values_and_keys_out() -> None:
    # Values and keys may be personal data, and messages end up in logs: the errors hold them.
    with pytest.raises(dynamoxy.ValidationError) as caught:
        User(user_id="u1", email=4155550123, name="Ada", status="on-leave")  # type: ignore[arg-type]
    shown = f"{caught.value} {caught.value.errors!r}"
    assert "4155550123" not in shown
    assert "on-leave" not in shown
    assert "email: expected str, got int" in shown
    assert "status: expected a Status: one of 'active', 'suspended' (got str)" in shown
    assert {error.path: error.value for error in caught.value.errors} == {"email": 4155550123, "status": "on-leave"}

    with pytest.raises(dynamoxy.ItemDecodeError) as decode:
        User.from_item({"user_id": "ada@example.com", "email": "a@b.c", "name": "x", "status": "on-leave"})
    shown = f"{decode.value} {decode.value.errors!r}"
    assert "ada@example.com" not in shown
    assert "on-leave" not in shown
    assert "status: cannot decode a stored str as Status" in shown
    assert decode.value.key == {"user_id": "ada@example.com"}
    assert decode.value.errors[0].value == "on-leave"

    with pytest.raises(ValueError, match=r"unexpected key arguments User\.email\.eq") as extra:
        User.key(User.user_id.eq("u1"), User.email.eq("ada@example.com"))
    assert "ada@example.com" not in str(extra.value)


def test_validators_and_hooks_are_collected() -> None:
    class Checked(Model, table="checked"):
        pk: Attr[str] = partition_key()
        low: Attr[int]
        high: Attr[int]

        @dynamoxy.validator
        def ordered(self) -> None:
            if self.low > self.high:
                raise ValueError("low must not exceed high")

        @dynamoxy.before_save
        def normalize(self) -> None: ...

    with pytest.raises(dynamoxy.ValidationError, match="low must not exceed high"):
        Checked(pk="a", low=2, high=1)
    schema = schema_of(Checked)
    assert len(schema.validators) == 1
    assert [hook.__name__ for hook in schema.hooks["before_save"]] == ["normalize"]


class Paged(Model, table="paged"):
    paged_id: Attr[str] = partition_key()
    pages: Attr[int] = field(default=1)
    need: Attr[str]
    doubled: Attr[int] = field(default_factory=lambda values: cast(int, values["pages"]) * 2)
    shout: Attr[str] = field(default_factory=lambda values: cast(str, values["need"]).upper())
    quad: Attr[int] = field(default_factory=lambda values: cast(int, values["doubled"]) * 2)


def test_partial_instances_compute_defaults_from_the_values_they_read() -> None:
    schema = schema_of(Session)
    item = {"session_id": "s1", "starts_at": "2026-01-01T00:00:00.000000+00:00"}
    read_label = schema.decode_partial(item, frozenset({"starts_at", "label"}))
    assert read_label.label == "session s1", "read and missing: computed from what was read"
    not_read = schema.decode_partial(item, frozenset({"starts_at"}))
    with pytest.raises(AttributeError, match=r"Session\.label was not read"):
        _ = not_read.label  # its factory may read fields that were not read
    # A factory never sees the made-up values of fields left out: pages (default 1, stored 3) and
    # need (required) were not read, so neither doubled nor shout is computed, and the read works.
    paged = schema_of(Paged).decode_partial({"paged_id": "p"}, frozenset({"doubled", "shout"}))
    for name in ("doubled", "shout"):
        with pytest.raises(AttributeError, match=rf"Paged\.{name} was not read"):
            getattr(paged, name)
    whole = schema_of(Paged).decode_partial({"paged_id": "p", "pages": 3}, frozenset({"pages", "doubled", "quad"}))
    assert (whole.doubled, whole.quad) == (6, 12), "from the value read, and a default computed from it"


def test_partial_instances_survive_copies_and_pickles() -> None:
    import pickle

    schema = schema_of(User)
    partial = schema.decode_partial({"user_id": "u1", "visits": 3}, frozenset({"visits"}))
    assert (partial.user_id, partial.visits, partial.tags) == ("u1", 3, set())
    for duplicate in (copy.copy(partial), copy.deepcopy(partial), pickle.loads(pickle.dumps(partial))):
        state = duplicate.__dict__["__dynamoxy_state__"]
        assert state.partial
        assert not state.loaded
        assert state.last == {"user_id": "u1", "visits": 3}  # what the application changes is told by it
    with pytest.raises(
        dynamoxy.ItemDecodeError, match=r"from a projection of a stored item \(see \.key\): visits: cannot"
    ):
        schema.decode_partial({"user_id": "u1", "visits": "many"}, frozenset({"visits"}))
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"name: the stored item has no 'name' attribute"):
        schema.decode_partial({"user_id": "u1"}, frozenset({"name"}))  # read, and required


class Session(Model, table="sessions"):
    """Defaults computed from the fields declared before them."""

    session_id: Attr[str] = partition_key()
    starts_at: Attr[datetime]
    expires_at: Attr[datetime | None] = ttl(
        default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)
    )
    label: Attr[str] = field(default_factory=lambda values: f"session {values['session_id']}", max_length=12)
    seen: Attr[list[str]] = field(default_factory=list)


def test_default_factories_may_take_the_values_of_the_fields_before_them() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    session = Session(session_id="s1", starts_at=start)
    assert (session.expires_at, session.label) == (start + timedelta(days=60), "session s1")
    assert Session(session_id="s1", starts_at=start, expires_at=None, label="mine").label == "mine", "given: not called"
    with pytest.raises(dynamoxy.ValidationError, match=r"Session is invalid: starts_at: is required$"):
        Session(session_id="s1")  # type: ignore[call-arg]  # factories are not called with incomplete values
    with pytest.raises(dynamoxy.ValidationError, match=r"label: must have at most 12"):
        Session(session_id="a-long-id", starts_at=start)  # the value is validated like a given one
    # An item without the attribute computes it from its stored values; a TTL attribute that can be
    # None reads a missing attribute as None, no expiry, as DynamoDB applies none.
    stored = Session.from_item({"session_id": "s2", "starts_at": "2026-01-01T00:00:00.000000+00:00"})
    assert (stored.label, stored.expires_at, stored.seen) == ("session s2", None, [])
    schema = schema_of(Session)
    assert [spec.name for spec in schema.fields.values() if spec.default_factory_takes_data] == ["expires_at", "label"]
    assert schema._values_of({"session_id": "s3", "starts_at": "2026-01-01T00:00:00+00:00"}) is not None


class Booking(Model, table="bookings"):
    """A TTL field declared without ``None``, like the fields before it."""

    booking_id: Attr[str] = partition_key()
    name: Attr[str]
    slug: Attr[str] = field(default_factory=lambda values: cast(str, values["name"]).lower())
    starts_at: Attr[datetime]
    expires_at: Attr[datetime] = ttl(
        default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)
    )


class Lease(Model, table="leases"):
    """A required TTL field in epoch seconds."""

    lease_id: Attr[str] = partition_key()
    expires_at: Attr[int] = ttl()


class Coupon(Model, table="coupons"):
    """A TTL field declared without ``None``, with a default."""

    code: Attr[str] = partition_key()
    expires_at: Attr[datetime] = ttl(default=datetime(2030, 1, 1, tzinfo=UTC))


def test_ttl_fields_follow_their_annotation_like_other_fields() -> None:
    start = datetime(2026, 11, 1, tzinfo=UTC)
    expiry = start + timedelta(days=60)
    # An item without the attribute (written by an older version, or by another writer) reads the
    # default, computed from its stored values, so that the next write stores an expiry.
    old = Booking.from_item({"booking_id": "b1", "name": "Ada", "starts_at": "2026-11-01T00:00:00.000000+00:00"})
    assert (old.slug, old.expires_at) == ("ada", expiry)
    assert old.to_item()["expires_at"] == int(expiry.timestamp())
    assert Coupon.from_item({"code": "c1"}).expires_at == datetime(2030, 1, 1, tzinfo=UTC)
    # None is refused, as in the fields around it: it would store no attribute, and the item would
    # never expire.
    with pytest.raises(dynamoxy.ValidationError, match=r"Booking is invalid: expires_at: must not be None$"):
        Booking(booking_id="b2", name="Ada", starts_at=start, expires_at=None)  # type: ignore[arg-type]
    booking = Booking(booking_id="b2", name="Ada", starts_at=start)
    assert booking.expires_at == expiry
    with pytest.raises(dynamoxy.ValidationError, match=r"Booking.expires_at: must not be None"):
        booking.expires_at = None  # type: ignore[assignment]
    # Without a default it is required, also in stored items.
    with pytest.raises(dynamoxy.ValidationError, match=r"Lease is invalid: expires_at: is required$"):
        Lease(lease_id="l1")  # type: ignore[call-arg]
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"expires_at: the stored item has no 'expires_at' attribute"):
        Lease.from_item({"lease_id": "l1"})
    assert Lease.from_item({"lease_id": "l1", "expires_at": 1798761600}).expires_at == 1798761600
    assert not schema_of(Booking).fields["expires_at"].optional
    assert schema_of(Session).fields["expires_at"].optional, "declared datetime | None"


class Ratio(Model, table="ratios"):
    ratio_id: Attr[str] = partition_key()
    n: Attr[int] = field(default=1)
    inverse: Attr[float] = field(default_factory=lambda values: 1 / cast(float, values["n"]))


def test_errors_of_default_factories_on_reads_are_decode_errors() -> None:
    with pytest.raises(dynamoxy.ItemDecodeError, match="cannot decode Ratio: division by zero") as caught:
        Ratio.from_item({"ratio_id": "r", "n": 0})
    assert caught.value.key == {"ratio_id": "r"}


def test_only_factories_of_one_required_parameter_take_values() -> None:
    from dynamoxy.attributes import _takes_values

    def with_default(values: dict[str, Any] | None = None) -> str:
        return ""

    assert [_takes_values(factory) for factory in (list, dict, set, uuid4, with_default)] == [False] * 5
    assert _takes_values(lambda values: values)
    assert _takes_values(lambda values, /: values)


def test_copy_is_not_loaded() -> None:
    user = make_user()
    clone = user.copy(name="Bob")
    assert clone.name == "Bob"
    assert user.name == "Ada"
    assert not clone.is_loaded


def test_copy_starts_automatic_fields_empty() -> None:
    stored = User.from_item(
        {
            "user_id": "u1",
            "email": "ada@example.com",
            "name": "Ada",
            "created_at": "2026-01-01T00:00:00.000000+00:00",
            "updated_at": "2026-01-02T00:00:00.000000+00:00",
            "version": "3f2a",
        }
    )
    clone = stored.copy(name="Bob")
    assert (clone.created_at, clone.updated_at, clone.version) == (None, None, None)
    assert (clone.user_id, clone.name) == ("u1", "Bob")
    assert (stored.version, stored.name) == ("3f2a", "Ada"), "the original keeps its values"
    assert stored.copy(version="5e1b").version == "5e1b", "unless they are given"


def test_copy_refuses_unknown_fields() -> None:
    with pytest.raises(TypeError, match="unexpected field"):
        make_user().copy(nmae="Bob")


def test_copies_are_deep_and_share_values_that_never_change() -> None:
    order = Order(
        customer_id="c",
        order_id="o",
        placed_at=datetime(2026, 1, 1, tzinfo=UTC),
        total=Decimal(3),
        lines=[LineItem(sku="a", quantity=1, price=Decimal(1))],
    )
    for duplicate in (order.copy(), copy.deepcopy(order)):
        assert duplicate == order
        assert duplicate.lines is not order.lines
        assert duplicate.lines[0] is not order.lines[0]
        assert duplicate.placed_at is order.placed_at, "a datetime never changes: shared"
        duplicate.lines[0].quantity = 5
        assert order.lines[0].quantity == 1


def test_replace_duplicates_an_instance_with_changed_fields() -> None:
    stored = User.from_item(
        {"user_id": "u1", "email": "ada@example.com", "name": "Ada", "tags": {"a"}, "version": "3f2a"}
    )
    changed = stored.__replace__(name="Bob", age=36)
    assert (changed.name, changed.age, changed.version) == ("Bob", 36, "3f2a"), "automatic fields are kept"
    assert (stored.name, stored.age) == ("Ada", None), "the original keeps its values"
    assert changed.is_loaded, "a duplicate of a loaded instance, like copy.copy()"
    assert changed.__dict__["__dynamoxy_state__"] is not stored.__dict__["__dynamoxy_state__"]
    assert changed.tags is stored.tags, "shallow, like copy.copy()"
    with pytest.raises(dynamoxy.ValidationError, match=r"User is invalid: name: .*; age: ") as caught:
        stored.__replace__(name="", age=-1)
    assert [error.path for error in caught.value.errors] == ["name", "age"]
    with pytest.raises(TypeError, match=r"copy\.replace\(\) of a User got unexpected field\(s\) 'nmae'"):
        stored.__replace__(nmae="Bob")  # type: ignore[call-arg]
    with pytest.raises(TypeError, match=r"sk is derived from 'PRICE#\{amount\}#\{at:%Y-%m-%d\}'"):
        Price(sku="a", amount=Decimal(1), at=datetime(2026, 1, 1, tzinfo=UTC)).__replace__(sk="x")  # type: ignore[call-arg]
    line = LineItem(sku="a", quantity=1, price=Decimal(1))
    assert line.__replace__(quantity=2) == LineItem(sku="a", quantity=2, price=Decimal(1)), "documents too"


class Span(Document):
    start: Attr[int]
    end: Attr[int]

    @dynamoxy.validator
    def ordered(self) -> None:
        if self.start > self.end:
            raise ValueError("start after end")


def test_replace_runs_the_model_validators_once() -> None:
    span = Span(start=1, end=5)
    assert span.__replace__(start=10, end=20) == Span(start=10, end=20), "the validators see both changes"
    with pytest.raises(dynamoxy.ValidationError, match="Span is invalid: start after end"):
        span.__replace__(start=10)


@pytest.mark.skipif(sys.version_info < (3, 13), reason="copy.replace() is new in Python 3.13")
def test_copy_replace_works_on_models() -> None:
    replace = copy.replace  # type: ignore[attr-defined, unused-ignore]
    user = make_user()
    assert replace(user, name="Bob").name == "Bob"


def test_key_templates_render_what_is_stored() -> None:
    local = timezone(timedelta(hours=2))
    price = Price(sku="a", amount=Decimal("1.50"), at=datetime(2026, 1, 1, 0, 30, tzinfo=local))
    item = price.to_item()
    assert item["sk"] == "PRICE#1.5#2025-12-31", "the number as DynamoDB stores it, the date in UTC"
    assert Price.from_item({**item, "amount": Decimal("1.5")}).to_item()["sk"] == item["sk"], "read back: the same key"


class BlankAsMissing(dynamoxy.codecs.StrCodec):
    """Stores ``""`` as no attribute (an empty string is not a valid index key value)."""

    def encode(self, value: str) -> str | None:
        return value or None


class Ticket(Model, table="tickets"):
    ticket_id: Attr[str] = partition_key()
    status: Attr[str]
    assignee: Attr[str] = field(default="", codec=BlankAsMissing())
    assignee_status: Attr[str] = field(template="{assignee}#{status}")
    padded: Attr[str] = field(template="{assignee:>8}#{status}")


class Assignment(Model, table="assignments"):
    pk: Attr[str] = partition_key(template="ASSIGNEE#{assignee}#{status}")
    assignee: Attr[str] = field(default="", codec=BlankAsMissing())
    status: Attr[str | None] = field(default=None)


def test_key_templates_render_nothing_from_inputs_stored_as_no_attribute() -> None:
    unassigned = Ticket(ticket_id="t1", status="open")
    assert unassigned.to_item() == {"ticket_id": "t1", "status": "open"}, "no 'None#open': out of sparse indexes"
    assigned = Ticket(ticket_id="t2", status="open", assignee="ada")
    assert assigned.to_item()["assignee_status"] == "ada#open"
    assert assigned.to_item()["padded"] == "     ada#open"
    with pytest.raises(
        ValueError,
        match=r"Assignment\.pk \(a key attribute\) has no value \(assignee stored as no attribute, status not set\)",
    ):
        Assignment().to_item()
    schema = schema_of(Ticket)
    assert schema.fields["assignee_status"].template.missing({"assignee": "", "status": "open"}, schema.codecs) == [  # type: ignore[union-attr]
        "assignee stored as no attribute"
    ]
    # A key of the table that would render nothing: no item can even be written with such values.
    with pytest.raises(
        dynamoxy.ValidationError,
        match=r"Shelving\.sk: no item has this key \(cat stored as no attribute\): a key attribute needs a value, so "
        "no item can be written",
    ):
        Shelving.key(Shelving.pk.eq("a"), Shelving.cat.eq(""))
    assert Shelving.key(Shelving.pk.eq("a"), Shelving.cat.eq("c")) == {"pk": "a", "sk": "c#x"}


class Shelving(Model, table="shelving"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(template="{cat}#x")
    cat: Attr[str] = field(default="", codec=BlankAsMissing())


class Quote(Model, table="quotes"):
    pk: Attr[str] = partition_key(template="QUOTE#{price}#{amount}#{figure}")
    price: Attr[Decimal | str]
    amount: Attr[int | float]
    figure: Attr[Any]


@pytest.mark.parametrize(
    ("price", "amount", "figure", "pk"),
    [
        (Decimal("1.50"), 2.0, Decimal("2.50"), "QUOTE#1.5#2#2.5"),
        ("1.50", 2.5, 1e20, "QUOTE#1.50#2.5#100000000000000000000"),
        (Decimal("1E+2"), 3, "x", "QUOTE#100#3#x"),
    ],
)
def test_key_templates_render_numbers_of_unions_as_they_read_back(
    price: Decimal | str, amount: float, figure: Any, pk: str
) -> None:
    item = Quote(price=price, amount=amount, figure=figure).to_item()
    assert item["pk"] == pk
    stored = _core.from_wire(_core.to_wire(item))
    assert Quote.from_item(stored).to_item()["pk"] == pk, "read back: the same key"


def test_guard_keys_use_the_stored_numbers() -> None:
    schema = schema_of(Price)
    spec = schema.fields["seat"]
    keys = {guard_key(schema, spec, value)["sku"] for value in (Decimal("5.0"), Decimal(5), 5, 5.0, Decimal("5E0"))}
    assert keys == {"_unique#Price#seat#5"}
    assert guard_key(schema, spec, 1e16)["sku"] == "_unique#Price#seat#10000000000000000"


def test_repository_subclasses_inherit_their_model() -> None:
    class UserRepository(dynamoxy.Repository[User]):
        pass

    class AuditedUserRepository(UserRepository):
        pass

    class Explicit(dynamoxy.Repository[User]):
        model = User

    class ExplicitChild(Explicit):
        pass

    class Shared[M](dynamoxy.Repository[M]):
        """Helpers shared by the repositories of several models."""

    class SharedUsers(Shared[User]):
        pass

    client = dynamoxy.testing.memory_client()
    for repository in (UserRepository, AuditedUserRepository, Explicit, ExplicitChild, SharedUsers):
        assert repository(client).model_class is User
    with pytest.raises(TypeError, match="does not know its model"):
        Shared(client)


def test_python_copies_have_their_own_persistence_state() -> None:
    stored = User.from_item({"user_id": "u1", "email": "ada@example.com", "name": "Ada", "version": "3f2a"})
    for duplicate in (copy.copy(stored), copy.deepcopy(stored)):
        assert duplicate == stored
        assert duplicate.is_loaded, "an exact duplicate, loaded like the original"
        assert duplicate.__dict__["__dynamoxy_state__"] is not stored.__dict__["__dynamoxy_state__"]


def test_documents_accept_dicts() -> None:
    class Wrapper(Model, table="wrappers"):
        pk: Attr[str] = partition_key()
        line: Attr[LineItem]

    wrapper = Wrapper(pk="p", line={"sku": "S", "quantity": 1, "price": Decimal(2)})  # type: ignore[arg-type]
    assert isinstance(wrapper.line, LineItem)


def test_enums_and_statuses_in_templates() -> None:
    order = Order(
        customer_id="c",
        order_id="o",
        placed_at=datetime(2026, 1, 1, tzinfo=UTC),
        total=Decimal(0),
        status=OrderStatus.PAID,
    )
    assert order.to_item()["gsi1pk"] == "STATUS#paid"


class Plain(Document):
    note: Attr[str]


def test_document_has_no_table() -> None:
    assert not schema_of(Plain).is_table
    with pytest.raises(TypeError, match="not stored in a table"):
        schema_of(Plain).key_from((), {})


class Stamp(Document, datetime_format="iso_z"):
    at: Attr[datetime]


class Note(Document):
    at: Attr[datetime]


class ZuluBase(Model, abstract=True, datetime_format="iso_z"):
    created_at: Attr[datetime] = created_at()
    updated_at: Attr[datetime] = updated_at()


class Visit(ZuluBase, table="visits"):
    visitor_id: Attr[str] = partition_key()
    at: Attr[datetime] = sort_key()
    left_at: Attr[datetime | None] = field(default=None)
    history: Attr[list[datetime]] = field(default_factory=list)
    legacy_at: Attr[datetime] = field(codec=dynamoxy.codecs.DateTimeCodec("iso"))
    expires_at: Attr[datetime | None] = ttl(default=None)
    day: Attr[str] = field(template="DAY#{at}")
    stamp: Attr[Stamp | None] = field(default=None)
    note: Attr[Note | None] = field(default=None)


def test_datetime_format_of_a_model() -> None:
    moment = datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)
    zulu = "2026-10-13T08:48:47.966937Z"
    visit = Visit(
        visitor_id="v1",
        at=moment,
        left_at=moment,
        history=[moment],
        legacy_at=moment,
        expires_at=moment,
        stamp=Stamp(at=moment),
        note=Note(at=moment),
    )
    assert visit.to_item() == {
        "visitor_id": "v1",
        "at": zulu,
        "left_at": zulu,
        "history": [zulu],
        "legacy_at": "2026-10-13T08:48:47.966937+00:00",  # an explicit codec wins
        "expires_at": 1791881327,  # TTL attributes are always epoch seconds
        "day": f"DAY#{zulu}",
        "stamp": {"at": zulu},
        "note": {"at": "2026-10-13T08:48:47.966937+00:00"},  # documents choose their own format
    }
    schema = schema_of(Visit)
    assert schema.options.datetime_format == "iso_z"
    assert schema.fields["created_at"].codec.encode(moment) == zulu
    assert schema.fields["updated_at"].codec.encode(moment) == zulu
    assert Visit.key(Visit.visitor_id.eq("v1"), Visit.at.eq(moment)) == {"visitor_id": "v1", "at": zulu}
    builder = ExpressionBuilder()
    builder.condition(Visit.at.between(moment, moment))
    assert builder.values == {":v0": zulu, ":v1": zulu}
    assert Visit.from_item(visit.to_item()).to_item() == visit.to_item()


def test_items_in_either_iso_style_decode() -> None:
    moment = datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)
    offset, zulu = "2026-10-13T08:48:47.000000+00:00", "2026-10-13T08:48:47Z"
    visit = Visit.from_item(
        {"visitor_id": "v1", "at": offset, "legacy_at": zulu, "created_at": zulu, "note": {"at": zulu}}
    )
    assert (visit.at, visit.legacy_at, visit.created_at) == (moment, moment, moment)
    assert visit.note == Note(at=moment)


def test_datetime_format_is_inherited_and_overridable() -> None:
    class Legacy(ZuluBase, table="legacy", datetime_format="iso"):
        legacy_id: Attr[str] = partition_key()
        at: Attr[datetime]

    class Explicit(ZuluBase, table="explicit"):
        explicit_id: Attr[str] = partition_key()
        created_at: Attr[datetime] = created_at(format="epoch_ms")

    moment = datetime(2026, 1, 1, tzinfo=UTC)
    legacy = schema_of(Legacy)
    assert legacy.fields["at"].codec.encode(moment) == "2026-01-01T00:00:00.000000+00:00"
    assert legacy.fields["created_at"].codec.encode(moment) == "2026-01-01T00:00:00.000000+00:00"
    explicit = schema_of(Explicit)
    assert explicit.fields["created_at"].codec.encode(moment) == 1767225600000
    assert explicit.fields["updated_at"].codec.encode(moment) == "2026-01-01T00:00:00.000000Z"
    assert schema_of(Order).fields["placed_at"].codec.encode(moment) == "2026-01-01T00:00:00.000000+00:00"


class Sighted(Model, abstract=True):
    seen_at: Attr[datetime | None] = field(default=None)
    history: Attr[list[datetime]] = field(default_factory=list)


class Bird(Sighted, table="birds", datetime_format="iso_z"):
    bird_id: Attr[str] = partition_key()


class Owl(Bird, table="owls"):
    """Inherits the fields and the format of ``Bird``."""


def test_inherited_fields_encode_values_in_the_format_of_the_subclass() -> None:
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    zulu = "2026-01-01T00:00:00.000000Z"
    for model in (Bird, Owl):
        # Each class has paths of its own, resolved with its own schema.
        assert model.seen_at is not Sighted.seen_at
        assert (model.seen_at.model, model.seen_at.spec) == (model, schema_of(model).fields["seen_at"])
        assert repr(model.history) == f"<attribute {model.__name__}.history>"
        builder = ExpressionBuilder()
        builder.condition(
            (model.seen_at == moment) & model.seen_at.between(moment, moment) & (model.history[0] == moment)
        )
        builder.update([model.seen_at.set(moment), model.history.append([moment])])
        assert list(builder.values.values()) == [zulu, zulu, zulu, zulu, zulu, [zulu]]
    builder = ExpressionBuilder()
    builder.condition(Sighted.seen_at == moment)
    assert builder.values == {":v0": "2026-01-01T00:00:00.000000+00:00"}, "the base class keeps its format"
    with pytest.raises(dynamoxy.ValidationError, match=r"^Bird\.seen_at: expected datetime"):
        Bird.seen_at.set("yesterday")  # pyrefly: ignore[no-matching-overload]


def test_inherited_fields_do_not_need_the_schema_of_the_base_class() -> None:
    class Keyed(Model, abstract=True):
        pk: Attr[str] = partition_key(template="ITEM#{item_id}")
        status: Attr[str] = field(default="new")

    class Item(Keyed, table="items"):
        item_id: Attr[str]

    with pytest.raises(TypeError, match="refers to 'item_id', which is not a field"):
        schema_of(Keyed)
    item = Item(item_id="i1")
    item.status = "done"
    assert item.to_item() == {"pk": "ITEM#i1", "status": "done", "item_id": "i1"}
    builder = ExpressionBuilder()
    builder.condition(Item.status == "done")
    assert builder.values == {":v0": "done"}


def test_invalid_datetime_formats_fail_on_declaration() -> None:
    expected = "datetime_format must be one of 'iso', 'iso_z', 'epoch', 'epoch_ms', got 'weekly'"
    with pytest.raises(ValueError, match=expected):

        class Weekly(Model, table="weekly", datetime_format="weekly"):  # type: ignore[arg-type]
            weekly_id: Attr[str] = partition_key()

    with pytest.raises(ValueError, match=expected):

        class WeeklyDocument(Document, datetime_format="weekly"):  # type: ignore[arg-type]
            at: Attr[datetime]

    with pytest.raises(ValueError, match="format must be one of"):
        created_at(format="weekly")  # type: ignore[arg-type]


class Route(Model, table="routes"):
    route_id: Attr[str] = partition_key()
    stops: Attr[tuple[LineItem, ...]] = field(default=())


def test_to_dict_makes_dicts_of_the_documents_in_a_tuple() -> None:
    route = Route(route_id="r1", stops=(LineItem(sku="A", quantity=2, price=Decimal(1)),))
    assert route.to_dict()["stops"] == ({"sku": "A", "quantity": 2, "price": Decimal(1)},)
