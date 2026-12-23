"""Reads and writes by key with key values (``User.user_id.eq("u1")``, ADR 0047), on both backends."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from types import MappingProxyType
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, Get, Model, attr, field, partition_key, sort_key
from tests.models import Account, Article, Customer, Event, Order, OrderStatus, Timestamped, User


@pytest.fixture
async def app(client: dynamoxy.Client) -> dynamoxy.Client:
    await client.create_tables(Customer, Order, Event, Account)
    await Customer.create(client, customer_id="c1", name="Ada")
    moment = datetime(2026, 1, 2, tzinfo=UTC)
    await Order.create(client, customer_id="c1", order_id="o1", placed_at=moment, total=Decimal(5))
    for seq in (1, 2, 3):
        await Event.create(client, stream="s", seq=seq, kind="odd" if seq % 2 else "even")
    await Account.create(client, account_id="a1", owner="ada", handle="ada")
    return client


async def test_reads_by_key(app: dynamoxy.Client) -> None:
    stream, two = Event.stream.eq("s"), Event.seq.eq(2)
    events = app.model(Event)
    found = await Event.get(app, two, stream, consistent=True)
    assert found is not None
    assert found.kind == "even"
    assert await events.get(stream, two) == await Event.get_or_raise(app, stream, two) == found
    assert await Event.exists(app, stream, two)
    assert not await events.exists(stream, Event.seq.eq(9))
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await events.get_or_raise(stream, Event.seq.eq(9))
    order = await Order.get_or_raise(app, Order.customer_id.eq("c1"), Order.order_id.eq("o1"))
    assert order.total == Decimal(5)
    account = await Account.get_or_raise(app, attr(Account.account_id).eq("a1"))
    assert account.owner == "ada"
    with dynamoxy.use(app):
        assert await Event.get(stream, two) == found
        assert await Account.exists(attr(Account.account_id).eq("a1"))


async def test_batch_and_transaction_reads(app: dynamoxy.Client) -> None:
    keys = [(Event.stream.eq("s"), Event.seq.eq(seq)) for seq in (3, 9, 1)]
    assert [event.seq for event in await Event.batch_get(app, keys)] == [3, 1]
    mixed = [Event.key(*keys[0]), (Event.seq.eq(2), Event.stream.eq("s"))]
    assert [event.seq for event in await app.model(Event).batch_get(mixed)] == [3, 2]
    accounts = await Account.batch_get(app, [attr(Account.account_id).eq(name) for name in ("a1", "a2")])
    assert [account.account_id for account in accounts] == ["a1"]
    customer, missing = await app.transact_get(
        Get(Customer, Customer.customer_id.eq("c1")), Get(Event, Event.stream.eq("s"), Event.seq.eq(9))
    )
    assert customer is not None
    assert customer.name == "Ada"
    assert missing is None


async def test_queries(app: dynamoxy.Client) -> None:
    events, stream = app.model(Event), Event.stream.eq("s")
    assert [event.seq for event in await Event.query(app, stream).all()] == [1, 2, 3]
    assert [event.seq for event in await events.query(stream, Event.seq.eq(2)).all()] == [2]
    odd = Event.query(app, Event.kind.eq("odd"), index=Event.by_kind)
    assert [event.seq for event in await odd.all()] == [1, 3]
    assert await events.count(stream) == await events.count(key={"stream": "s"}) == 3
    assert await events.count(Event.kind.eq("even"), index="by_kind") == 1
    absent: Any = None
    with pytest.raises(ValueError, match=r"the key needs Event\.stream\.eq"):
        await events.count(key=absent)  # not a count of the whole model
    new = await Order.query(app, Order.status.eq(OrderStatus.NEW), index=Order.by_status).all()
    assert [order.order_id for order in new] == ["o1"]
    with pytest.raises(ValueError, match=r"Event\.kind\.eq\(\.\.\.\) gives the partition key of index 'by_kind'"):
        events.query(Event.kind.eq("odd"))
    with pytest.raises(ValueError, match=r"Event\.stream\.eq\(\.\.\.\) gives the table's partition key"):
        events.query(stream, index=Event.by_kind)


async def test_collection_queries_take_fields_of_any_of_their_models(app: dynamoxy.Client) -> None:
    view = app.collection(Customer, Order)
    for value in (Customer.customer_id.eq("c1"), Order.customer_id.eq("c1"), Order.pk.eq("CUSTOMER#c1")):
        assert [type(item).__name__ for item in await view.query(value).all()] == ["Order", "Customer"]
    assert len(await view.query(F("pk").eq("CUSTOMER#c1")).all()) == 2
    with dynamoxy.collect() as usage:
        with pytest.raises(ValueError, match=r"User\.user_id is a field of none of its models \(Customer, Order\)"):
            view.query(User.user_id.eq("c1"))
        with pytest.raises(ValueError, match="two values for customer_id"):
            view.query(Customer.customer_id.eq("c1"), Order.customer_id.eq("c2"))
        with pytest.raises(TypeError, match="not conditions"):
            view.query(Order.customer_id == "c1")  # type: ignore[arg-type]
    assert usage.calls == 0


async def test_writes_by_key(app: dynamoxy.Client) -> None:
    events = app.model(Event)
    updated = await events.update((Event.stream.eq("s"), Event.seq.eq(1)), Event.kind.set("first"))
    assert updated.kind == "first"
    async with app.transaction() as tx:
        tx.update(attr(Account.account_id).eq("a1"), attr(Account.balance).add(5))
        tx.check(Event, (Event.stream.eq("s"), Event.seq.eq(1)), Event.kind == "first")
        tx.delete((Event.stream.eq("s"), Event.seq.eq(2)))
    async with app.batch_writer() as batch:
        await batch.delete((Event.stream.eq("s"), Event.seq.eq(3)))
    assert [event.seq for event in await events.query(Event.stream.eq("s")).all()] == [1]
    assert (await Account.get_or_raise(app, attr(Account.account_id).eq("a1"))).balance == 5
    assert await events.delete((Event.stream.eq("s"), Event.seq.eq(1))) is not None


async def test_key_values_name_the_model_of_a_write(app: dynamoxy.Client) -> None:
    tx: Any = app.transaction()
    with pytest.raises(ValueError, match="the key has values of two models, Event and User"):
        tx.delete((Event.stream.eq("s"), User.user_id.eq("u1")))
    with pytest.raises(TypeError, match="pass model=User"):
        tx.delete(F("stream").eq("s"))
    async with app.batch_writer() as batch:
        with pytest.raises(ValueError, match="values of two models"):
            await batch.delete((Event.stream.eq("s"), User.user_id.eq("u1")))
    assert len(tx) == 0
    with pytest.raises(ValueError, match=r"the key is of Event, and an action changes User\.name, a field of another"):
        tx.update((Event.stream.eq("s"), Event.seq.eq(1)), Event.kind.set("x"), User.name.set("x"))
    assert len(tx) == 0
    # A base class's field and the subclass's name the subclass, whichever comes first.
    moment = datetime(2026, 1, 2, tzinfo=UTC)
    for key in (
        (Article.article_id.eq("a1"), Timestamped.published_at.eq(moment)),
        (Timestamped.published_at.eq(moment), Article.article_id.eq("a1")),
    ):
        assert repr(app.transaction().delete(key)._steps[0]).startswith("_Step(description='delete Article'")


async def test_any_mapping_is_a_stored_key(app: dynamoxy.Client) -> None:
    await app.create_tables(User)
    events, users = app.model(Event), app.model(User)
    keys = [MappingProxyType({"stream": "s", "seq": seq}) for seq in (1, 2, 3)]
    assert (await events.get_or_raise(keys[0])).seq == 1
    assert await Event.exists(app, keys[0])
    assert [event.seq for event in await events.batch_get(keys)] == [1, 2, 3]
    assert [event.seq for event in await events.query(key=MappingProxyType({"stream": "s"})).all()] == [1, 2, 3]
    assert (await events.update(keys[0], Event.kind.set("changed"))).kind == "changed"
    await events.batch_delete([keys[1]])
    async with app.transaction() as tx:
        tx.check(Event, keys[0], Event.kind == "changed")
        tx.delete(keys[2], model=Event)
    assert await events.delete(keys[0]) is not None
    assert await events.batch_get(keys) == []
    by_field = MappingProxyType({"user_id": "u9"})  # also read by an upsert, for the item it creates
    created = await users.update(by_field, User.email.set("u9@example.com"), User.name.set("Bo"), upsert=True)
    assert created.user_id == "u9"


async def test_the_deprecated_forms_read_the_same_items(app: dynamoxy.Client) -> None:
    model: Any = Event
    events: Any = app.model(Event)
    view: Any = app.collection(Customer, Order)

    async def seqs(query: Any) -> list[int]:
        return [event.seq for event in await query.all()]

    with pytest.warns(DeprecationWarning, match=r"get\(\) takes its key as values of fields") as warned:
        assert (await model.get(app, "s", 1)).seq == 1
    assert [warning.filename for warning in warned] == [__file__]
    with pytest.warns(DeprecationWarning, match=r"get_or_raise\(\)"):
        assert (await events.get_or_raise(stream="s", seq=1)).seq == 1
    with pytest.warns(DeprecationWarning, match=r"exists\(\)"):
        assert await model.exists(app, "s", seq=1)
    with pytest.warns(DeprecationWarning, match=r"batch_get\(\)") as warned:
        assert [event.seq for event in await model.batch_get(app, [("s", 2), ("s", 1)])] == [2, 1]
    assert len(warned) == 1, "one warning for the call"
    with pytest.warns(DeprecationWarning, match=r"query\(\)"):
        assert await seqs(model.query(app, stream="s")) == [1, 2, 3]
    with pytest.warns(DeprecationWarning, match=r"\(the key of index 'by_kind': Event\.kind\.eq\(\.\.\.\)"):
        assert await events.count(index="by_kind", kind="odd") == 2
    with pytest.warns(DeprecationWarning, match=r"collection query\(\) .*\(the table's key: Customer\.customer_id"):
        assert len(await view.query(customer_id="c1").all()) == 2
    with pytest.raises(TypeError, match="as values of fields only"):
        events.query(Event.stream.eq("s"), seq=1)
    with pytest.raises(TypeError, match="not both"):
        view.query(Order.customer_id.eq("c1"), order_id="o1")
    with pytest.raises(TypeError, match="not conditions"):
        await model.batch_get(app, [Event.stream == "s"])
    for arguments in ((app, Event.stream == "s"), (app, Event.stream.eq("s"), Event.seq == 1)):
        with pytest.raises(TypeError, match=r"query\(\) takes key values, not conditions: write Event\.<field>\.eq"):
            model.query(*arguments)
    with dynamoxy.use(app), pytest.raises(TypeError, match=r"query\(\) takes key values, not conditions"):
        model.query(Event.stream == "s")
    with pytest.raises(TypeError, match="not mixed with plain values"):
        await events.delete(("s", Event.seq.eq(1)))
    with pytest.raises(TypeError, match="a key takes key values, not conditions"):
        await events.delete((Event.stream == "s", Event.seq == 1))
    is_key_value = r"a key value \(Event\.kind\.eq\(\.\.\.\)\) is not a condition: use == here \(Event\.kind == value\)"
    query, kind = events.query(Event.stream.eq("s")), Event.kind.eq("odd")
    for refused in (lambda: query.filter(kind), lambda: query.where(kind), lambda: (Event.seq == 1) & kind):  # type: ignore[operator]
        with pytest.raises(TypeError, match=is_key_value):
            refused()
    with pytest.raises(TypeError, match=is_key_value):
        await events.delete((Event.stream.eq("s"), Event.seq.eq(1)), condition=kind)


class Regional(Model, table="regional", entity="Regional"):
    """Its key template reads a field with a default, one without, and a default reads the key."""

    pk: Attr[str] = partition_key(template="REGION#{region}")
    sk: Attr[str] = sort_key(template="SITE#{site}")
    region: Attr[str] = field(default="eu", validators=(str.lower,))
    site: Attr[str]
    label: Attr[str] = field(default_factory=lambda values: f"{values['region']}/{values['site']}")
    visits: Attr[int] = field(default=0)


class Device(dynamoxy.PydanticModel, table="key-value-devices"):
    device_id: Annotated[str, dynamoxy.PartitionKey()]
    slug: str = pydantic.Field(default_factory=lambda data: data["device_id"].lower())
    visits: int = 0


async def test_upserts_store_the_field_values_of_the_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Regional, Device)
    sites, devices = client.model(Regional), client.model(Device)
    key = (Regional.site.eq("s1"), Regional.region.eq("ap"))
    created = await sites.update(key, Regional.visits.add(1), upsert=True)
    assert (created.region, created.site, created.label, created.visits) == ("ap", "s1", "ap/s1", 1)
    async with client.transaction() as tx:
        tx.update((Regional.region.eq("us"), Regional.site.eq("s2")), Regional.visits.add(1), upsert=True)
        tx.update(attr(Device.device_id).eq("D2"), attr(Device.visits).add(1), upsert=True)
    in_transaction = await sites.get_or_raise(Regional.region.eq("us"), Regional.site.eq("s2"))
    assert (in_transaction.region, in_transaction.label) == ("us", "us/s2")
    assert (await devices.get_or_raise(attr(Device.device_id).eq("D2"))).slug == "d2"
    device = await devices.update(attr(Device.device_id).eq("D1"), attr(Device.visits).add(1), upsert=True)
    assert device.slug == "d1"
    # Normalized as a dict of the same field values is.
    upper = await sites.update((Regional.region.eq("SA"), Regional.site.eq("a")), Regional.label.set("x"), upsert=True)
    by_dict = await sites.update({"region": "SA", "site": "b"}, Regional.label.set("x"), upsert=True)
    assert (upper.region, upper.pk) == (by_dict.region, by_dict.pk) == ("sa", "REGION#sa")
    # A stored key does not say what its template's fields hold.
    stored = (Regional.pk.eq("REGION#ap"), Regional.sk.eq("SITE#s9"))
    with pytest.raises(ValueError, match=r"nothing sets the required field\(s\) site: .*Regional\.site\.eq\(\.\.\.\)"):
        await sites.update(stored, Regional.visits.add(1), upsert=True)
