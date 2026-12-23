"""Key values (``User.user_id.eq("u1")``, ADR 0047): how they make a key, and what they refuse."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, Get, Model, attr, partition_key
from tests.models import Account, Article, Customer, Event, Order, Timestamped, User


def test_key_values_make_the_stored_key_in_any_order() -> None:
    stream, seq = Event.stream.eq("s"), Event.seq.eq(3)
    assert Event.key(stream, seq) == Event.key(seq, stream) == {"stream": "s", "seq": 3}
    assert Order.key(Order.order_id.eq("o1"), Order.customer_id.eq("c1")) == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    assert Order.key(Order.pk.eq("CUSTOMER#c1"), Order.order_id.eq("o1")) == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    assert Customer.key(Customer.customer_id.eq("c1")) == {"pk": "CUSTOMER#c1", "sk": "PROFILE"}
    assert Account.key(attr(Account.account_id).eq("a1")) == {"account_id": "a1"}
    assert Get(Event, stream, seq).key == {"stream": "s", "seq": 3}


def test_a_base_class_field_is_a_key_value_of_its_subclasses() -> None:
    from datetime import UTC, datetime

    moment = datetime(2026, 1, 2, tzinfo=UTC)
    key = Article.key(Article.article_id.eq("a1"), Timestamped.published_at.eq(moment))
    # Encoded as the subclass stores it (datetime_format="iso_z").
    assert key == Article.key(Article.article_id.eq("a1"), Article.published_at.eq(moment))
    assert str(key["published_at"]).endswith("Z")


def test_untyped_paths_name_a_field_by_its_attribute() -> None:
    class Renamed(Model, table="renamed"):
        renamed_id: Attr[str] = partition_key(attribute_name="id")

    assert Renamed.key(F("id").eq("r1")) == Renamed.key(Renamed.renamed_id.eq("r1")) == {"id": "r1"}
    with pytest.raises(ValueError, match=r"a key value is a whole field's, not that of id\.<key>"):
        Renamed.key(F("id", "part").eq("r1"))
    with pytest.raises(ValueError, match=r"a key value is a whole field's, not that of id\[0\]"):
        Renamed.key(F("id")[0].eq("r1"))


def test_mistakes_the_checkers_do_not_see_raise_value_errors() -> None:
    stream, seq = Event.stream.eq("s"), Event.seq.eq(1)
    with pytest.raises(ValueError, match=r"^Event: the key needs Event\.seq\.eq\(\.\.\.\)$"):
        Event.key(stream)
    with pytest.raises(ValueError, match=r"unexpected key arguments Event\.kind\.eq\(\.\.\.\)"):
        Event.key(stream, seq, Event.kind.eq("k"))
    with pytest.raises(ValueError, match="the key has two values for stream"):
        Event.key(stream, Event.stream.eq("t"))
    with pytest.raises(ValueError, match=r"Event: User\.user_id is a field of another model"):
        Event.key(User.user_id.eq("s"), seq)  # type: ignore[arg-type]


def test_values_are_validated_as_the_fields_are() -> None:
    with pytest.raises(dynamoxy.ValidationError, match=r"Event\.seq: expected int, got str") as caught:
        Event.key(Event.stream.eq("s"), Event.seq.eq("7"))  # type: ignore[arg-type]
    assert [error.path for error in caught.value.errors] == ["seq"]
    with pytest.raises(dynamoxy.ValidationError, match=r"Order\.order_id: must not contain '#'"):
        Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("5#LINE"))


def test_conditions_and_mixed_forms_are_refused() -> None:
    any_event: Any = Event
    for arguments in ((Event.stream == "s", Event.seq == 1), ("s", Event.seq == 1)):
        with pytest.raises(TypeError, match=r"key\(\) takes key values, not conditions: write Event\.<field>\.eq"):
            any_event.key(*arguments)
    with pytest.raises(TypeError, match=r"key\(\) takes key values, not conditions"):
        any_event.key(Event.stream.eq("s"), Event.seq == 1)
    for arguments in ((Event.stream.eq("s"), 1), ("s", Event.seq.eq(1))):
        with pytest.raises(TypeError, match="the key is given as values of its fields"):
            any_event.key(*arguments)
    with pytest.raises(TypeError, match="the key is given as values of its fields"):
        any_event.key(Event.stream.eq("s"), seq=1)


def test_plain_values_and_keyword_arguments_are_deprecated() -> None:
    any_order: Any = Order
    message = (
        r"^Order: key\(\) takes its key as values of fields, .*\(the table's key: Order\.customer_id\.eq\(\.\.\.\), "
        r"Order\.order_id\.eq\(\.\.\.\)\); .* removed in dynamoxy 0\.10$"
    )
    with pytest.warns(DeprecationWarning, match=message) as warned:
        assert any_order.key(customer_id="c1", order_id="o1") == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    assert [warning.filename for warning in warned] == [__file__], "points at the caller"
    with pytest.warns(DeprecationWarning, match=r"Order\.customer_id\.eq"):
        assert any_order.key("CUSTOMER#c1", "ORDER#o1") == {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    any_get: Any = Get
    with pytest.warns(DeprecationWarning, match=r"User: Get\(\) takes its key"):
        assert any_get(User, "u1").key == {"user_id": "u1"}


def test_the_deprecation_warning_blames_a_sibling_package() -> None:
    # A package next to dynamoxy whose name starts with its name is a caller, not this package.
    sibling = f"{Path(dynamoxy.__file__).parent}_fastapi/keys.py"
    namespace: dict[str, Any] = {"User": User}
    exec(compile("def key(): return User.key('u1')", sibling, "exec"), namespace)
    with pytest.warns(DeprecationWarning, match="User: key") as warned:
        assert namespace["key"]() == {"user_id": "u1"}
    assert [warning.filename for warning in warned] == [sibling]


def test_key_values_do_not_show_their_value() -> None:
    assert repr(User.email.eq("ada@example.com")) == "<key value of <attribute User.email>>"
