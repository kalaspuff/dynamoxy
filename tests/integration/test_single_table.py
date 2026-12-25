"""Single-table design: key templates, entity types, derived index keys and collections."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

import dynamoxy
import dynamoxy.testing
from dynamoxy import Attr, GlobalIndex, IndexDefinition, Model, Projection, field, partition_key, sort_key
from dynamoxy.schema import schema_of
from tests.helpers import record_consistent_reads
from tests.models import Customer, LineItem, Order, OrderStatus


class Payment(Model, table="ledger", entity="Payment"):
    """Two entities sharing an index that holds only some attributes."""

    pk: Attr[str] = partition_key(template="ACCOUNT#{account_id}")
    sk: Attr[str] = sort_key(template="PAYMENT#{payment_id}")
    account_id: Attr[str]
    payment_id: Attr[str]
    state: Attr[str] = field(default="open")
    amount: Attr[int] = field(default=0)
    gsi1pk: Attr[str] = field(template="STATE#{state}")

    by_state = GlobalIndex("gsi1", partition_key=gsi1pk, projection=Projection.keys_only())


class Price(Model, table="catalog", entity="Price"):
    """Key templates with a Decimal and a formatted datetime."""

    pk: Attr[str] = partition_key(template="SKU#{sku}")
    sk: Attr[str] = sort_key(template="PRICE#{amount}#{valid_from:%Y-%m-%d}")
    sku: Attr[str]
    amount: Attr[Decimal]
    valid_from: Attr[datetime]


class Refund(Model, table="ledger", entity="Refund"):
    pk: Attr[str] = partition_key(template="ACCOUNT#{account_id}")
    sk: Attr[str] = sort_key(template="REFUND#{refund_id}")
    account_id: Attr[str]
    refund_id: Attr[str]
    state: Attr[str] = field(default="open")
    gsi1pk: Attr[str] = field(template="STATE#{state}")

    by_state = GlobalIndex("gsi1", partition_key=gsi1pk, projection=Projection.include("state"))


class Profile(Model, table="people", entity="Profile"):
    """Two entities sharing a partition key whose validator normalizes values."""

    person: Attr[str] = partition_key(validators=(str.lower,))
    sk: Attr[str] = sort_key(template="PROFILE")


class Note(Model, table="people", entity="Note"):
    person: Attr[str] = partition_key(validators=(str.lower,))
    sk: Attr[str] = sort_key(template="NOTE#{note_id}")
    note_id: Attr[str]


@pytest.fixture
async def app(client: dynamoxy.Client) -> dynamoxy.Client:
    created = await client.create_tables(Customer, Order)
    assert len(created) == 1, "models sharing a table create it once"
    return client


def order(order_id: str, day: int, status: OrderStatus = OrderStatus.NEW, customer_id: str = "c1") -> Order:
    return Order(
        customer_id=customer_id,
        order_id=order_id,
        placed_at=datetime(2026, 1, day, tzinfo=UTC),
        total=Decimal(day),
        status=status,
        lines=[LineItem(sku=f"sku-{order_id}", quantity=1, price=Decimal(day))],
    )


async def test_templates_build_keys_and_queries_select_one_entity(app: dynamoxy.Client) -> None:
    await app.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    orders = app.model(Order)
    for index in range(1, 4):
        await orders.create(order(f"o{index}", index))
    await orders.create(order("x", 9, customer_id="c2"))
    stored = await orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o2"))
    assert stored is not None
    assert stored.pk == "CUSTOMER#c1"
    assert stored.sk == "ORDER#o2"
    assert stored.lines[0].sku == "sku-o2"
    in_partition = await orders.query(Order.customer_id.eq("c1")).all()
    assert [item.order_id for item in in_partition] == ["o1", "o2", "o3"], "the profile item is not an order"
    one = await orders.query(Order.customer_id.eq("c1"), Order.order_id.eq("o3")).all()
    assert [item.order_id for item in one] == ["o3"]
    profile = await app.model(Customer).query(Customer.customer_id.eq("c1")).all()
    assert [item.name for item in profile] == ["Ada"]


async def test_derived_index_keys_follow_updates(app: dynamoxy.Client) -> None:
    orders = app.model(Order)
    first = await orders.create(order("o1", 1))
    await orders.create(order("o2", 2, OrderStatus.PAID))
    paid = await orders.query(Order.status.eq(OrderStatus.PAID), index=Order.by_status).all()
    assert [item.order_id for item in paid] == ["o2"]
    await orders.update(first, Order.status.set(OrderStatus.PAID))
    assert first.gsi1pk == "STATUS#paid"
    paid = await orders.query(Order.gsi1pk.eq("STATUS#paid"), index="gsi1").all()
    assert sorted(item.order_id for item in paid) == ["o1", "o2"]
    # An update by key reads the stored item to rebuild derived keys that need other fields.
    await orders.update(
        Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o2")), Order.status.set(OrderStatus.SHIPPED)
    )
    shipped = await orders.query(Order.status.eq(OrderStatus.SHIPPED), index=Order.by_status).all()
    assert [item.order_id for item in shipped] == ["o2"]
    newest_first = await orders.query(Order.status.eq(OrderStatus.PAID), index=Order.by_status).descending().all()
    assert [item.order_id for item in newest_first] == ["o1"]


async def test_collections_decode_mixed_partitions(app: dynamoxy.Client) -> None:
    await app.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    await app.model(Order).create(order("o1", 1))
    await app.model(Order).create(order("o2", 2))
    view = app.collection(Customer, Order)
    items = await view.query(Customer.customer_id.eq("c1")).all()
    assert sorted(type(item).__name__ for item in items) == ["Customer", "Order", "Order"]
    by_raw_key = await view.query(Customer.pk.eq("CUSTOMER#c1")).all()
    assert len(by_raw_key) == 3
    everything = await view.scan().all()
    assert len(everything) == 3
    with pytest.raises(TypeError, match="share one table"):
        app.collection(Customer, dynamoxy.Model)  # type: ignore[arg-type]


async def test_collections_validate_key_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile, Note)
    await client.model(Profile).create(Profile(person="Ada"))
    await client.model(Note).create(Note(person="ADA", note_id="n1"))
    items = await client.collection(Profile, Note).query(Profile.person.eq("Ada")).all()
    assert sorted(type(item).__name__ for item in items) == ["Note", "Profile"]


async def test_collections_raise_validation_errors_for_refused_values_whatever_the_model_order(
    client: dynamoxy.Client,
) -> None:
    table = f"refused-{uuid.uuid4().hex[:8]}"

    class Tenant(Model, table=table, entity="Tenant"):
        pk: Attr[str] = partition_key(template="T#{tenant}")
        sk: Attr[str] = sort_key(template="PROFILE")
        tenant: Attr[str] = field(pattern=r"[a-z]+")

    class Org(Model, table=table, entity="Org"):
        pk: Attr[str] = partition_key(template="O#{org}")
        sk: Attr[str] = sort_key(template="PROFILE")
        org: Attr[str]

    for models in ((Tenant, Org), (Org, Tenant)):
        with pytest.raises(dynamoxy.ValidationError, match=r"Tenant\.tenant: must match") as caught:
            client.collection(*models).query(Tenant.tenant.eq("Not Valid"))
        assert [error.path for error in caught.value.errors] == ["tenant"]
    with pytest.raises(ValueError, match="cannot build the partition key"):
        client.collection(Tenant, Org).query(dynamoxy.F("team").eq("x"))


async def test_a_collection_takes_the_fields_of_two_models_in_any_order_of_the_models(client: dynamoxy.Client) -> None:
    table = f"two-fields-{uuid.uuid4().hex[:8]}"

    class Buyer(Model, table=table, entity="Buyer"):
        pk: Attr[str] = partition_key(template="BUYER#{buyer}")
        sk: Attr[str] = sort_key(template="PROFILE")
        buyer: Attr[str]

    class Invoice(Model, table=table, entity="Invoice"):
        pk: Attr[str] = partition_key(template="INVOICE#{buyer}#{year}")
        sk: Attr[str] = sort_key(template="TOTAL")
        buyer: Attr[str]
        year: Attr[int]

    await client.create_tables(Buyer, Invoice)
    await client.model(Buyer).create(Buyer(buyer="b1"))
    invoice = await client.model(Invoice).create(Invoice(buyer="b1", year=2026))
    for models in ((Buyer, Invoice), (Invoice, Buyer)):
        view = client.collection(*models)
        assert await view.query(Buyer.buyer.eq("b1"), Invoice.year.eq(2026)).all() == [invoice]
        with pytest.raises(ValueError, match="unexpected arguments sk"):
            view.query(Buyer.buyer.eq("b1"), Buyer.sk.eq("PROFILE"))


async def test_a_collection_reads_the_partition_of_the_model_whose_field_is_given(client: dynamoxy.Client) -> None:
    """Models of one collection may have partitions of different forms, and fields of one name."""
    table = f"partitions-{uuid.uuid4().hex[:8]}"

    class Team(Model, table=table, entity="Team"):
        pk: Attr[str] = partition_key(template="TEAM#{id}")
        sk: Attr[str] = sort_key(template="PROFILE")
        id: Attr[str]
        kind: Attr[str] = field(default="k")
        gsi: Attr[str] = field(template="TEAMS#{kind}")
        by_kind = GlobalIndex(partition_key="gsi", name="by_kind")

    class Person(Model, table=table, entity="Person"):
        pk: Attr[str] = partition_key(template="PERSON#{id}")
        sk: Attr[str] = sort_key(template="PROFILE")
        id: Attr[str] = field(max_length=3)
        kind: Attr[str] = field(default="k")
        gsi: Attr[str] = field(template="PEOPLE#{kind}")
        by_kind = GlobalIndex(partition_key="gsi", name="by_kind")

    await client.create_tables(Team, Person)
    await client.model(Team).create(Team(id="1"))
    await client.model(Person).create(Person(id="1"))
    for models in ((Team, Person), (Person, Team)):
        both = client.collection(*models)
        assert [type(item) for item in await both.query(Team.id.eq("1")).all()] == [Team]
        assert [type(item) for item in await both.query(Person.id.eq("1")).all()] == [Person]
        assert [type(item) for item in await both.query(Person.kind.eq("k"), index="by_kind").all()] == [Person]
        with pytest.raises(dynamoxy.ValidationError, match=r"Person\.id"):  # a value that Team takes
            both.query(Person.id.eq("Robert"))


async def test_a_collection_of_a_model_and_its_subclass_reads_the_partition_of_the_one_given(
    client: dynamoxy.Client,
) -> None:
    table = f"heirs-{uuid.uuid4().hex[:8]}"

    class Account(Model, table=table, entity="Account"):
        pk: Attr[str] = partition_key(template="ACCOUNT#{id}")
        id: Attr[str]

    class Admin(Account, table=table, entity="Admin"):
        pk: Attr[str] = partition_key(template="ADMIN#{id}")

    await client.create_tables(Account, Admin)
    await client.model(Account).create(Account(id="1"))
    await client.model(Admin).create(Admin(id="1"))
    for models in ((Account, Admin), (Admin, Account)):
        both = client.collection(*models)
        assert [type(item) for item in await both.query(Account.id.eq("1")).all()] == [Account]
        assert [type(item) for item in await both.query(Admin.id.eq("1")).all()] == [Admin]


async def test_collections_read_consistently(app: dynamoxy.Client) -> None:
    await app.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    await app.model(Order).create(order("o1", 1))
    view = app.collection(Customer, Order)
    sent = record_consistent_reads(app)
    assert len(await view.query(Customer.customer_id.eq("c1"), consistent=True).all()) == 2
    assert len(await view.scan(consistent=True).all()) == 2
    assert sent == [("Query", True), ("Scan", True)]
    refused = "index 'gsi1' is a global secondary index, which does not support consistent reads"
    with dynamoxy.collect() as usage:
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            view.query(Order.status.eq(OrderStatus.NEW), index="gsi1", consistent=True)
        with pytest.raises(dynamoxy.ValidationError, match=refused):
            view.scan(index="gsi1", consistent=True)
    assert usage.calls == 0


async def test_entity_types_keep_models_apart(app: dynamoxy.Client) -> None:
    await app.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    await app.model(Order).create(order("o1", 1))
    assert await app.model(Order).count() == 1
    assert await app.model(Customer).count() == 1
    raw = await app.table("app").scan().all()
    assert sorted(item["_type"] for item in raw) == ["Customer", "Order"]


async def test_where_replaces_the_prefix_of_templated_sort_keys(app: dynamoxy.Client) -> None:
    await app.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    orders = app.model(Order)
    for order_id, day in (("2025-01", 1), ("2025-02", 2), ("2026-01", 3)):
        await orders.create(order(order_id, day))
    query = orders.query(Order.customer_id.eq("c1"))
    in_2025 = await query.where(Order.sk.begins_with("ORDER#2025")).all()
    assert [item.order_id for item in in_2025] == ["2025-01", "2025-02"]
    # "PROFILE" sorts after every "ORDER#...": the entity type keeps the customer out.
    later = await query.where(Order.sk >= "ORDER#2025-02").descending().all()
    assert [item.order_id for item in later] == ["2026-01", "2025-02"]
    window = await query.where(Order.sk.between("ORDER#2025-02", "ORDER#2026-12")).all()
    assert [item.order_id for item in window] == ["2025-02", "2026-01"]
    assert await query.where(Order.sk < "ORDER#2025-02").count() == 1


async def test_first_and_limits_read_what_they_return(app: dynamoxy.Client) -> None:
    orders = app.model(Order)
    await orders.batch_put([order(f"o{index:02}", 1 + index % 27) for index in range(30)])
    limits: list[int | None] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "Query":
            limits.append(request.params.get("limit"))
        return await call_next(request)

    app.use(record)
    newest = await orders.query(Order.customer_id.eq("c1")).descending().first()
    assert newest is not None
    assert newest.order_id == "o29"
    assert [item.order_id for item in await orders.query(Order.customer_id.eq("c1")).limit(3).all()] == [
        "o00",
        "o01",
        "o02",
    ]
    assert limits == [1, 3], "the entity filter dynamoxy adds does not make limits read whole pages"


class Memo(Model, table="memos"):
    """No entity type: where() on the templated sort key leaves its prefix to a client check."""

    pk: Attr[str] = partition_key(template="USER#{user_id}")
    sk: Attr[str] = sort_key(template="MEMO#{memo_id}")
    user_id: Attr[str]
    memo_id: Attr[str]


async def test_limits_grow_but_stay_bounded(client: dynamoxy.Client, monkeypatch: pytest.MonkeyPatch) -> None:
    # Pages whose items dynamoxy's own filters or checks removed make the next request ask for
    # more. Without a bound, about 16 such pages (16 MB of other items) asked for more than a
    # request can say, and the read raised OverflowError; a larger growth gets there at once.
    monkeypatch.setattr("dynamoxy.query._GROWTH", 2**32)
    await client.create_tables(Memo)
    await Memo.create(client, user_id="u1", memo_id="m1")
    await client.table("memos").put({"pk": "USER#u1", "sk": "ZZZ"})  # another item, after the memos
    limits: list[int | None] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        limits.append(request.params.get("limit"))
        return await call_next(request)

    client.use(record)
    memo = await Memo.query(client, Memo.user_id.eq("u1")).where(Memo.sk >= "MEMO#").descending().first()
    assert memo is not None
    assert memo.memo_id == "m1"
    assert limits == [1, 2**20], "the other item came first, then a bounded request"
    # Limits and page sizes larger than a request can say are bounded too.
    limits.clear()
    memos = Memo.query(client, Memo.user_id.eq("u1"))
    assert len((await memos.limit(2**33).page()).items) == 1
    assert len((await memos.page_size(2**33).page()).items) == 1
    assert [memo.memo_id for memo in await memos.limit(2**33).all()] == ["m1"]
    assert all(limit == 2**20 for limit in limits), limits


async def test_indexes_that_hold_some_attributes(client: dynamoxy.Client, backend: str) -> None:
    await client.create_tables(Payment, Refund)
    gsi1 = (await client.table("ledger").describe()).indexes["gsi1"]
    assert gsi1.projection == "INCLUDE"
    assert set(gsi1.projected_attributes) == {"_type", "state"}, "the entity type is projected for its filter"
    payments, refunds = client.model(Payment), client.model(Refund)

    async def write_items() -> None:
        await payments.create(Payment(account_id="a1", payment_id="p1", amount=5))
        await refunds.create(Refund(account_id="a1", refund_id="r1"))

    await write_items()
    open_payments = payments.query(Payment.state.eq("open"), index=Payment.by_state)
    assert [item.payment_id for item in await open_payments.hydrate().all()] == ["p1"]
    assert [row["sk"] for row in await open_payments.project("sk").all()] == ["PAYMENT#p1"]
    assert [
        item.refund_id for item in await refunds.query(Refund.state.eq("open"), index=Refund.by_state).hydrate().all()
    ] == ["r1"]
    with pytest.raises(ValueError, match=r"add \.hydrate\(\)"):
        await open_payments.all()
    with pytest.raises(dynamoxy.ValidationError, match="does not hold 'amount'"):
        open_payments.filter(Payment.amount > 1)
    with pytest.raises(dynamoxy.ValidationError, match=r"does not hold 'amount'.*add \.hydrate\(\)"):
        await open_payments.project("sk", "amount").all()
    assert [row["amount"] for row in await open_payments.project("amount").hydrate().all()] == [5]
    assert [row["amount"] for row in await open_payments.hydrate().project("amount").all()] == [5]
    operations: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        operations.append(request.operation)
        return await call_next(request)

    remove = client.use(record)
    assert await open_payments.hydrate().exists()
    remove()
    assert operations == ["Query"], "exists() reads the keys of the entries only"
    # A table whose index does not hold the entity type (created by other tools, or before
    # dynamoxy projected it): DynamoDB refuses queries that filter on it (ADR 0021), and its
    # scans' filters see entries without one.
    await client.delete_tables(Payment)
    await client.table("ledger").create(
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[IndexDefinition("gsi1", "global", ("gsi1pk", "S"), projection=Projection.keys_only())],
    )
    await write_items()
    if backend == "memory":  # MiniStack filters the table items, which hold the type
        with pytest.raises(
            dynamoxy.ValidationError, match=r"does not project one or more filter attributes: \[_type, _type\]"
        ):
            await open_payments.hydrate().all()
    assert [item.payment_id for item in await payments.scan(index=Payment.by_state).hydrate().all()] == ["p1"]


async def test_keys_of_loaded_instances_cannot_change(app: dynamoxy.Client) -> None:
    orders = app.model(Order)
    placed = await orders.create(order("o1", 1))
    placed.customer_id = "c2"
    with pytest.raises(ValueError, match="key of this instance changed"):
        await placed.save()
    with pytest.raises(ValueError, match="key of this instance changed"):
        await orders.put(placed)
    with pytest.raises(ValueError, match="key of this instance changed"):
        await orders.batch_put([placed])
    assert [(item.customer_id, item.order_id) for item in await orders.scan().all()] == [("c1", "o1")]
    await orders.create(placed.copy())  # a copy is a new item
    await orders.delete(Order.key(Order.customer_id.eq("c1"), Order.order_id.eq("o1")))
    assert [item.customer_id for item in await orders.scan().all()] == ["c2"]


async def test_writes_of_a_loaded_instance_never_reach_another_item(app: dynamoxy.Client) -> None:
    orders = app.model(Order)
    mine = await orders.create(order("o1", 1))
    await orders.create(order("o1", 2, customer_id="c2"))  # another customer's order with the same id
    mine.customer_id = "c2"  # the instance now renders the other order's key
    with pytest.raises(ValueError, match="key of this instance changed"):
        await mine.update(Order.total.set(Decimal(0)))
    with pytest.raises(ValueError, match="key of this instance changed"):
        await mine.delete()
    with pytest.raises(ValueError, match="key of this instance changed"):
        await app.transaction().update(mine, Order.total.set(Decimal(0))).delete(mine).commit()
    async with app.batch_writer() as batch:
        with pytest.raises(ValueError, match="key of this instance changed"):
            await batch.delete(mine)
    stored = {(item.customer_id, item.order_id): item.total for item in await orders.scan(consistent=True).all()}
    assert stored == {("c1", "o1"): Decimal(1), ("c2", "o1"): Decimal(2)}, "both orders unchanged"
    # refresh() reloads the item the instance was loaded from, local changes included.
    await mine.refresh()
    assert (mine.customer_id, mine.total) == ("c1", Decimal(1))

    # A field a key template uses is part of the key: updates cannot change it either.
    customers = app.model(Customer)
    ada = await customers.create(Customer(customer_id="a", name="Ada"))
    for update in (
        ada.update(Customer.customer_id.set("b")),
        customers.update(Customer.key(Customer.customer_id.eq("a")), Customer.customer_id.set("b")),
        customers.update(Customer.key(Customer.customer_id.eq("a")), dynamoxy.F("customer_id").remove()),
    ):
        with pytest.raises(ValueError, match=r"Customer\.customer_id is part of the key"):
            await update
    with pytest.raises(ValueError, match=r"Customer\.customer_id is part of the key"):
        await app.transaction().update(ada, Customer.customer_id.set("b")).commit()
    assert [(item.pk, item.customer_id) for item in await customers.scan(consistent=True).all()] == [
        ("CUSTOMER#a", "a")
    ]


async def test_templates_render_the_stored_form(client: dynamoxy.Client) -> None:
    await client.create_tables(Price)
    prices = client.model(Price)
    local = timezone(timedelta(hours=2))
    price = await prices.create(
        Price(sku="a", amount=Decimal("1.50"), valid_from=datetime(2026, 1, 1, 0, 30, tzinfo=local))
    )
    assert price.sk == "PRICE#1.5#2025-12-31"
    loaded = await prices.get_or_raise(
        Price.sku.eq("a"),
        Price.amount.eq(Decimal("1.5")),
        Price.valid_from.eq(datetime(2025, 12, 31, 22, 30, tzinfo=UTC)),
    )
    await loaded.save()
    assert [item.sk for item in await prices.query(Price.sku.eq("a")).all()] == ["PRICE#1.5#2025-12-31"], (
        "the same item"
    )


class BlankAsMissing(dynamoxy.codecs.StrCodec):
    """Stores ``""`` as no attribute: DynamoDB refuses an empty string as an index key value."""

    def encode(self, value: str) -> str | None:
        return value or None


class Ticket(Model, table="tickets"):
    """A sparse index keyed on a derived attribute whose input may be stored as no attribute."""

    ticket_id: Attr[str] = partition_key()
    status: Attr[str]
    assignee: Attr[str] = field(default="", codec=BlankAsMissing())
    assignee_status: Attr[str] = field(template="{assignee}#{status}")

    by_assignee = GlobalIndex(partition_key=assignee_status)


async def test_templates_store_no_attribute_from_inputs_stored_as_none(client: dynamoxy.Client) -> None:
    await client.create_tables(Ticket)
    tickets = client.model(Ticket)
    unassigned = await tickets.put(Ticket(ticket_id="t1", status="open"))
    assert unassigned.assignee_status is None
    assert await tickets.table.get({"ticket_id": "t1"}) == {
        "ticket_id": "t1",
        "status": "open",
        "_wid": unassigned.__dict__["__dynamoxy_state__"].stored["_wid"],
    }, "neither 'assignee' nor 'None#open'"
    await tickets.put(Ticket(ticket_id="t2", status="open", assignee="ada"))
    assert [ticket.ticket_id for ticket in await tickets.scan(index=Ticket.by_assignee).all()] == ["t2"]
    # Updates of the other input render the derived attribute from the stored item, without it too.
    closed = await tickets.update(Ticket.key(Ticket.ticket_id.eq("t1")), Ticket.status.set("closed"))
    assert (closed.status, closed.assignee, closed.assignee_status) == ("closed", "", None)
    assert [ticket.assignee_status for ticket in await tickets.scan(index=Ticket.by_assignee).all()] == ["ada#open"]
    found = await tickets.query(Ticket.assignee.eq("ada"), Ticket.status.eq("open"), index=Ticket.by_assignee).all()
    assert [ticket.ticket_id for ticket in found] == ["t2"]
    refused = r"Ticket\.assignee_status: no item has this key \(assignee stored as no"
    with pytest.raises(dynamoxy.ValidationError, match=refused):
        tickets.query(Ticket.assignee.eq(""), Ticket.status.eq("open"), index=Ticket.by_assignee)


class Offer(Model, table="catalog", entity="Offer"):
    """A key template with a number of a union field."""

    pk: Attr[str] = partition_key(template="SKU#{sku}")
    sk: Attr[str] = sort_key(template="OFFER#{amount}")
    sku: Attr[str]
    amount: Attr[Decimal | str]


async def test_templates_render_numbers_of_unions_as_stored(client: dynamoxy.Client) -> None:
    await client.create_tables(Offer)
    offers = client.model(Offer)
    assert (await offers.create(Offer(sku="a", amount=Decimal("1.50")))).sk == "OFFER#1.5"
    [loaded] = await offers.query(Offer.sku.eq("a")).all()
    assert loaded.amount == Decimal("1.5")
    await loaded.save()
    assert [item.sk for item in await offers.query(Offer.sku.eq("a")).all()] == ["OFFER#1.5"], "the same item"


class Seat(Model, table="seats", entity="Seat"):
    """Sort keys that repeat a field of the partition key, in the table and in an index."""

    pk: Attr[str] = partition_key(template="ORG#{org_id}")
    sk: Attr[str] = sort_key(template="MEMBER#{org_id}#{user_id}")
    org_id: Attr[str]
    user_id: Attr[str]
    status: Attr[str] = field(default="active")
    placed_at: Attr[str] = field(default="")
    note: Attr[str] = field(default="")
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    gsi1sk: Attr[str] = field(template="{status}#{placed_at}")

    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)


async def test_sort_keys_may_repeat_fields_of_the_partition_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Seat)
    for org, user, placed in [("o1", "u1", "2026-01"), ("o1", "u2", "2026-02"), ("o2", "u1", "2026-01")]:
        await Seat.create(client, org_id=org, user_id=user, placed_at=placed, note="x")
    assert await Seat.get(client, Seat.org_id.eq("o1"), Seat.user_id.eq("u1")) is not None
    found = await Seat.query(client, Seat.org_id.eq("o1"), Seat.user_id.eq("u1")).all()
    assert [(seat.org_id, seat.user_id) for seat in found] == [("o1", "u1")]
    assert await Seat.query(client, Seat.org_id.eq("o1"), Seat.user_id.eq("u1")).count() == 1
    assert await Seat.query(client, Seat.org_id.eq("o1")).count() == 2, "the partition alone"
    by_status = Seat.query(client, Seat.status.eq("active"), Seat.placed_at.eq("2026-01"), index=Seat.by_status)
    assert sorted(seat.org_id for seat in await by_status.all()) == ["o1", "o2"]
    assert await Seat.query(client, Seat.status.eq("active"), index=Seat.by_status).count() == 3
    with pytest.raises(ValueError, match="unexpected arguments team"):
        Seat.query(client, Seat.org_id.eq("o1"), Seat.user_id.eq("u1"), dynamoxy.F("team").eq("t"))


async def test_counts_of_projected_reads(client: dynamoxy.Client) -> None:
    await client.create_tables(Seat)
    for user in ("u1", "u2", "u3"):
        await Seat.create(client, org_id="o1", user_id=user, note="x")
    assert await Seat.query(client, Seat.org_id.eq("o1")).project(Seat.note).count() == 3
    assert await client.model(Seat).scan().project(Seat.note).count() == 3
    table = client.table("seats")
    assert await table.query(dynamoxy.F("pk") == "ORG#o1").project("note").count() == 3
    assert await table.scan().project("note").count() == 3
    page = await client.model(Seat).scan().limit(1).page()
    assert page.cursor is not None
    with pytest.raises(TypeError, match=r"counts every segment from its start"):
        await client.model(Seat).scan().after(page.cursor).segments(2).count()


class Place(dynamoxy.Document):
    city: Attr[str] = field(default="")


class PostalPlace(Place):
    postcode: Attr[str] = field(default="")


class Member(Model, table="members-and-admins", entity="Member"):
    member_id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    place: Attr[Place | None] = field(default=None)


class Admin(Member, entity="Admin"):
    level: Attr[int] = field(default=0)


async def test_repositories_refuse_instances_of_subclasses(client: dynamoxy.Client) -> None:
    # A repository of Member stored an Admin as a Member: without level, and with _type "Member",
    # so that Admin queries no longer found it.
    await client.create_tables(Member)
    members, admins = client.model(Member), client.model(Admin)
    admin = await admins.create(Admin(member_id="a", level=9))
    refused = "expected a Member, got an instance of its subclass Admin"
    for write in (
        lambda: members.create(Admin(member_id="b", level=1)),
        lambda: members.put(admin),
        lambda: members.save(admin),
        lambda: members.update(admin, Member.name.set("x")),
        lambda: members.delete(admin),
        lambda: members.refresh(admin),
    ):
        with pytest.raises(TypeError, match=refused):
            await write()
    with pytest.raises(TypeError, match=refused):
        async with client.transaction() as tx:
            tx.delete(admin, model=Member)
    with pytest.raises(TypeError, match=refused):
        async with client.batch_writer() as batch:
            await batch.delete(admin, model=Member)
    [stored] = await members.table.scan(consistent=True).all()
    assert (stored["_type"], stored["level"]) == ("Admin", 9)
    assert await admins.query(Admin.member_id.eq("a")).all() == [admin]


async def test_reads_by_key_find_no_item_where_another_model_stores_one(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members, admins = client.model(Member), client.model(Admin)
    await admins.create(Admin(member_id="a", level=9))
    await members.create(Member(member_id="m1", name="Ada"))
    # No Member has the key, as queries see it (read as a Member, its save() would have stored the
    # item as one), and the reads by key agree.
    assert await members.query(Member.member_id.eq("a")).all() == []
    assert await members.get(Member.member_id.eq("a")) is None
    assert await Member.get(client, Member.member_id.eq("a")) is None
    assert not await members.exists(Member.member_id.eq("a"))
    assert [
        member.member_id for member in await members.batch_get([Member.member_id.eq("a"), Member.member_id.eq("m1")])
    ] == ["m1"]
    assert await client.transact_get(
        dynamoxy.Get(Member, Member.member_id.eq("a")), dynamoxy.Get(Member, Member.member_id.eq("m1"))
    ) == (
        None,
        await members.get_or_raise(Member.member_id.eq("m1")),
    )
    with pytest.raises(
        dynamoxy.ItemNotFoundError,
        match=r"^Member does not exist \(see \.key\): the item with this key is another model's, Admin "
        r"\(_type is 'Admin'\)$",
    ) as caught:
        await members.get_or_raise(Member.member_id.eq("a"))
    assert caught.value.key == {"member_id": "a"}
    # An item replaced by another model's no longer exists for an instance read before.
    member = await members.get_or_raise(Member.member_id.eq("m1"))
    await admins.put(Admin(member_id="m1", level=1))
    with pytest.raises(dynamoxy.ItemNotFoundError, match=r"^Member no longer exists \(see \.key\): .*, Admin"):
        await members.refresh(member)
    # An item given to decode is refused: it is not this model's.
    item = await members.table.get({"member_id": "a"})
    assert item is not None
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"it stores another model, Admin \(_type is 'Admin'\)"):
        members.from_item(item)
    # Writes by key are not refused before they are made; the item they return is. An upsert
    # does not re-type the item either.
    for upsert in (False, True):
        with pytest.raises(dynamoxy.ItemDecodeError, match="the update was applied"):
            await members.update(Member.key(Member.member_id.eq("a")), Member.name.set("Ada"), upsert=upsert)
    stored = await admins.get_or_raise(Admin.member_id.eq("a"))
    assert (stored.name, stored.level) == ("Ada", 9)
    # An entity name no model declares (one renamed since) still decodes.
    await members.table.put({"member_id": "m", "name": "Old", "_type": "LegacyMember"})
    assert (await members.get_or_raise(Member.member_id.eq("m"))).name == "Old"


async def test_documents_refuse_instances_of_subclasses(client: dynamoxy.Client) -> None:
    # Encoded as a Place, a PostalPlace lost its postcode.
    await client.create_tables(Member)
    members = client.model(Member)
    with pytest.raises(dynamoxy.ValidationError, match="expected Place, got PostalPlace, a subclass"):
        await members.create(Member(member_id="m", place=PostalPlace(city="Lund", postcode="22100")))
    member = await members.create(Member(member_id="m", place=Place(city="Lund")))
    with pytest.raises(dynamoxy.ValidationError, match="expected Place, got PostalPlace"):
        await members.update(member, Member.place.set(PostalPlace(city="Lund", postcode="22100")))
    assert (await members.get_or_raise(Member.member_id.eq("m"))).place == Place(city="Lund")


class Round(Model, table="plans", entity=dynamoxy.SortKeyPrefix("round#")):
    """Rows of an existing layout told apart by their sort key (no type attribute)."""

    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    number: Attr[int] = field(default=0)


class Plan(Model, table="plans", entity=dynamoxy.FieldValue("record_type", "plan")):
    """Rows told apart by an attribute of their own, which an index is keyed on."""

    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    record_type: Attr[str] = field(template="plan")
    title: Attr[str] = field(default="")

    by_type = GlobalIndex("by-type", partition_key=record_type, sort_key=sk)


class Header(Model, table="plans", entity=dynamoxy.FieldValue("record_type", "header")):
    plan_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    record_type: Attr[str] = field(template="header")
    owner: Attr[str] = field(default="")

    by_type = GlobalIndex("by-type", partition_key=record_type, sort_key=sk)


async def test_entities_of_existing_layouts_by_sort_key_prefix_or_field_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Round, Plan, Header)
    raw = client.table("plans")
    for item in (
        {"plan_id": "p1", "sk": "round#0001", "number": 1},
        {"plan_id": "p1", "sk": "round#0002", "number": 2},
        {"plan_id": "p1", "sk": "plan#0001", "record_type": "plan", "title": "First"},
        {"plan_id": "p1", "sk": "header", "record_type": "header", "owner": "ada"},
        {"plan_id": "p2", "sk": "round#0001", "number": 7},
    ):
        await raw.put(item)  # as the application stored them, without dynamoxy's _type
    rounds = await Round.query(client, Round.plan_id.eq("p1")).all()
    assert [round_.number for round_ in rounds] == [1, 2], "a key condition on the prefix"
    assert sorted(round_.number for round_ in await Round.scan(client).all()) == [1, 2, 7]
    assert [plan.title for plan in await Plan.query(client, Plan.plan_id.eq("p1")).all()] == ["First"]
    by_type = await Plan.query(client, Plan.record_type.eq("plan"), index=Plan.by_type).all()
    assert [plan.title for plan in by_type] == ["First"], "no filter on the index key: DynamoDB refuses one"
    assert [header.owner for header in await Header.scan(client).all()] == ["ada"]
    mixed = await client.collection(Round, Plan, Header).query(Plan.plan_id.eq("p1")).all()
    assert sorted(type(item).__name__ for item in mixed) == ["Header", "Plan", "Round", "Round"]
    later = await Round.query(client, Round.plan_id.eq("p1")).where(Round.sk >= "plan#").all()
    assert [round_.number for round_ in later] == [1, 2], "where() replaces the prefix: checked on the client"
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"its sort key does not start with 'round#'"):
        Round.from_item({"plan_id": "p1", "sk": "plan#0001", "record_type": "plan"})
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"it stores another model, Round"):
        Plan.from_item({"plan_id": "p1", "sk": "round#0001", "number": 1})
    # A read by key finds no Plan where a Round is, as queries do (DynamoDB's reads by key take any
    # sort key of a model with a type attribute).
    assert await Plan.get(client, Plan.plan_id.eq("p1"), Plan.sk.eq("round#0001")) is None
    assert not await client.model(Plan).exists(Plan.plan_id.eq("p1"), Plan.sk.eq("round#0001"))
    # Writes and keys keep to the prefix; a field value is stored by every write.
    with pytest.raises(dynamoxy.ValidationError, match=r"Round\.sk: must start with 'round#'"):
        await Round.create(client, plan_id="p1", sk="plan#0002")
    with pytest.raises(dynamoxy.ValidationError, match=r"Round\.sk: must start with 'round#'"):
        await client.model(Round).update(Round.key(Round.plan_id.eq("p1"), Round.sk.eq("header")), Round.number.set(3))
    created = await Plan.create(client, plan_id="p3", sk="plan#0001", title="Third")
    stored = await raw.get({"plan_id": "p3", "sk": "plan#0001"})
    assert stored is not None
    assert (created.record_type, stored["record_type"], "_type" in stored) == ("plan", "plan", False)
    await client.model(Round).update(Round.key(Round.plan_id.eq("p1"), Round.sk.eq("round#0002")), Round.number.set(20))
    assert (await Round.get(client, Round.plan_id.eq("p1"), Round.sk.eq("round#0002"))).number == 20  # type: ignore[union-attr]
    # A sort key value of a query, as values or as stored, keeps to the prefix too.
    with pytest.raises(dynamoxy.ValidationError, match=r"Round\.sk: must start with 'round#'"):
        Round.query(client, Round.plan_id.eq("p1"), Round.sk.eq("plan#0001"))
    with pytest.raises(dynamoxy.ValidationError, match=r"Round\.sk: must start with 'round#'"):
        Round.query(client, key={"plan_id": "p1", "sk": "plan#0001"})
    # Upserts write a field value once, as the field.
    upserted = await client.model(Plan).update(
        Plan.key(Plan.plan_id.eq("p4"), Plan.sk.eq("plan#0001")), Plan.title.set("Fourth"), upsert=True
    )
    assert upserted.record_type == "plan"
    assert (await raw.get({"plan_id": "p4", "sk": "plan#0001"}) or {})["record_type"] == "plan"
    with pytest.raises(ValueError, match=r"is a key or derived attribute and cannot be updated"):
        await client.model(Plan).update(upserted, Plan.record_type.set("header"))


class Task(Model, table="boards", entity=dynamoxy.FieldValue("kind", "task")):
    """Rows of two entities in one partition of an index whose sort key is their type attribute."""

    board: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    kind: Attr[str] = field(template="task")
    lane: Attr[str] = field(default="todo")

    by_lane = GlobalIndex("by-lane", partition_key=lane, sort_key=kind)


class Marker(Model, table="boards", entity=dynamoxy.FieldValue("kind", "marker")):
    board: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    kind: Attr[str] = field(template="marker")
    lane: Attr[str] = field(default="todo")

    by_lane = GlobalIndex("by-lane", partition_key=lane, sort_key=kind)


async def test_counts_and_key_reads_apply_the_checks_made_on_the_client(client: dynamoxy.Client) -> None:
    # No request can express these conditions, so dynamoxy checks the items on the client: the
    # prefix of a model's sort keys once where() replaced it, and the entity of each item of a
    # collection that mixes field values and sort key prefixes. Counts, exists() and projections
    # see what iteration returns.
    await client.create_tables(Round, Plan, Header, Memo)
    raw = client.table("plans")
    for item in (
        {"plan_id": "p1", "sk": "round#0001", "number": 1},
        {"plan_id": "p1", "sk": "plan#0001", "record_type": "plan", "title": "First"},
        {"plan_id": "p1", "sk": "other"},  # an item of no model
        {"plan_id": "p2", "sk": "plan#0001", "record_type": "plan", "title": "Second"},
    ):
        await raw.put(item)
    later = Round.query(client, Round.plan_id.eq("p1")).where(Round.sk >= "other")
    assert [round_.number for round_ in await later.all()] == [1]
    requests: list[dict[str, object]] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        requests.append(request.params)
        return await call_next(request)

    remove = client.use(record)
    assert await later.count() == 1, "neither the Plan nor the item of no model"
    assert await client.model(Round).count(Round.plan_id.eq("p1")) == 1
    remove()
    # The checked count reads the keys (the same read capacity); a key condition selects the rest.
    assert [(params.get("select"), "projection_expression" in params) for params in requests] == [
        (None, True),
        ("COUNT", False),
    ]
    plans = client.collection(Round, Plan, Header)
    assert sorted(type(item).__name__ for item in await plans.query(Plan.plan_id.eq("p1")).all()) == ["Plan", "Round"]
    assert await plans.query(Plan.plan_id.eq("p1")).count() == 2
    # A projection of the keys alone left the checks without the type attribute: the Plan was lost.
    assert await plans.query(Plan.plan_id.eq("p2")).exists()
    assert await plans.query(Plan.plan_id.eq("p2")).project("sk").all() == [{"sk": "plan#0001"}]
    assert await plans.query(Plan.plan_id.eq("p2")).count() == 1
    assert await plans.scan().count() == 3
    # A model without an entity, whose sort key template has a constant prefix.
    await Memo.create(client, user_id="u1", memo_id="m1")
    await client.table("memos").put({"pk": "USER#u1", "sk": "ZZZ"})
    memos = Memo.query(client, Memo.user_id.eq("u1")).where(Memo.sk >= "MEMO#")
    assert [memo.memo_id for memo in await memos.all()] == ["m1"]
    assert await memos.count() == 1
    assert await memos.limit(1).count() == 1
    # Where no check can tell more than DynamoDB's filter, counts stay Select=COUNT: an index that
    # does not declare the type attribute (whose entries may lack it, and pass), and an index
    # keyed on it, whose partition holds one entity (another's holds none of the model's items).
    await client.create_tables(Payment, Refund)
    await Payment.create(client, account_id="a1", payment_id="p1")
    await Refund.create(client, account_id="a1", refund_id="r1")
    await Plan.create(client, plan_id="p3", sk="plan#0001")
    requests.clear()
    client.use(record)
    assert await Payment.query(client, Payment.state.eq("open"), index=Payment.by_state).count() == 1
    assert await Plan.query(client, Plan.record_type.eq("plan"), index=Plan.by_type).count() == 3
    assert await Plan.query(client, Plan.record_type.eq("header"), index=Plan.by_type).count() == 0
    assert await Plan.query(client, index=Plan.by_type, key={"record_type": "header"}).all() == []
    assert [params.get("select") for params in requests] == ["COUNT", "COUNT"], "no request for another entity"
    # An index whose sort key is the type attribute holds several entities in a partition: its
    # constant template selects the model's items, until where() replaces that condition or a
    # sort key value is given; then the entity is checked on the client, also by counts, exists()
    # and projections (it is a key of the index).
    await client.create_tables(Task, Marker)
    await Task.create(client, board="b1", sk="t1")
    await Marker.create(client, board="b1", sk="m1")
    await Marker.create(client, board="b1", sk="m2", lane="done")
    todo = Task.query(client, Task.lane.eq("todo"), index=Task.by_lane)
    later = todo.where(Task.kind >= "a")  # the markers too
    done = Task.query(client, Task.lane.eq("done"), index=Task.by_lane).where(Task.kind >= "a")
    marked = Task.query(client, Task.lane.eq("todo"), Task.kind.eq("marker"), index=Task.by_lane)
    for read in (todo, later):
        assert [task.sk for task in await read.all()] == ["t1"]
        assert await read.project("sk").all() == [{"sk": "t1"}]
        assert await read.exists()
    assert not await done.exists(), "a marker only"
    assert await marked.all() == []
    requests.clear()
    assert [await todo.count(), await later.count(), await done.count(), await marked.count()] == [1, 1, 0, 0]
    assert [params.get("select") for params in requests] == ["COUNT", None, None, None]


class Run(Model, table="reviews", entity=dynamoxy.FieldValue("record_type", "run")):
    """Many rows of one entity, keyed by ids from user input..."""

    review_id: Attr[str] = partition_key()
    record_type: Attr[str] = field(template="run")
    title: Attr[str] = field(default="")


class Settings(Model, table="reviews", entity=dynamoxy.FieldValue("record_type", "settings")):
    """...and one row of another entity under a well-known id, in the same key space."""

    review_id: Attr[str] = partition_key(default="settings")
    record_type: Attr[str] = field(template="settings")


async def test_reads_by_key_of_a_field_value_entity_skip_the_other_entities(client: dynamoxy.Client) -> None:
    await client.create_tables(Run, Settings)
    runs = client.model(Run)
    await Settings.create(client)
    await Run.create(client, review_id="r1", title="First")
    assert await runs.get(Run.review_id.eq("settings")) is None, "a Run of an id from user input: no special case"
    assert not await runs.exists(Run.review_id.eq("settings"))
    assert [run.title for run in await runs.batch_get([Run.review_id.eq("settings"), Run.review_id.eq("r1")])] == [
        "First"
    ]
    with pytest.raises(dynamoxy.ItemNotFoundError, match=r"another model's, Settings \(record_type is 'settings'\)"):
        await runs.get_or_raise(Run.review_id.eq("settings"))
    assert (await client.model(Settings).get_or_raise(Settings.review_id.eq("settings"))).record_type == "settings"
    assert await client.model(Settings).get(Settings.review_id.eq("r1")) is None


class Coach(Model, table="teams", entity=dynamoxy.SortKeyPrefix("coach#")):
    """A prefixed model with a unique value: its guard items share the table."""

    team_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    email: Attr[str] = field(unique=True)


class Athlete(Model, table="teams", entity=dynamoxy.SortKeyPrefix("athlete#")):
    team_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


async def test_collection_queries_of_a_guard_partition_read_nothing(client: dynamoxy.Client) -> None:
    await client.create_tables(Coach, Athlete)
    await Coach.create(client, team_id="t1", sk="coach#1", email="ada@example.com")
    [guard] = [item for item in await client.table("teams").scan().all() if item["team_id"].startswith("_unique#")]
    teams = client.collection(Coach, Athlete)
    # The collection checks prefixes on the client, which a count does not apply: a guard item's
    # partition is read as holding nothing instead.
    assert await teams.query(Coach.team_id.eq(guard["team_id"])).all() == []
    assert await teams.query(Coach.team_id.eq(guard["team_id"])).count() == 0
    assert [type(item).__name__ for item in await teams.query(Coach.team_id.eq("t1")).all()] == ["Coach"]


class ThreadHeader(Model, table="threads", entity=dynamoxy.SortKeyPrefix("header")):
    """A layout of one row under a fixed sort key..."""

    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(default="header")
    title: Attr[str]


class ThreadTag(Model, table="threads", entity=dynamoxy.SortKeyPrefix("tag#")):
    """...rows under a sort key prefix..."""

    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    tag: Attr[str]
    author: Attr[str | None] = field(default=None)


class ThreadLock(Model, table="threads", entity=dynamoxy.FieldValue("kind", "lock")):
    """...a row told apart by an attribute of its own..."""

    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    kind: Attr[str] = field(template="lock")
    author: Attr[str | None] = field(default=None)


class Reply(Model, table="threads"):
    """...and many rows keyed by ids without a common prefix: the model without an entity takes them."""

    thread: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    body: Attr[str]
    author: Attr[str | None] = field(default=None)

    by_author = GlobalIndex("by-author", partition_key=author, sort_key=sk)
    by_author_keys = GlobalIndex("by-author-keys", partition_key=author, projection=Projection.keys_only())


async def thread_items(client: dynamoxy.Client) -> dynamoxy.Repository[Reply]:
    await client.create_tables(ThreadHeader, ThreadTag, ThreadLock, Reply)
    await ThreadHeader.create(client, thread="t", title="Hello")
    await ThreadTag.create(client, thread="t", sk="tag#x", tag="x", author="ada")
    await ThreadLock.create(client, thread="t", sk="lock", author="ada")
    await Reply.create(client, thread="t", sk="0193ab", body="hi", author="ada")
    await Reply.create(client, thread="t", sk="0193ac", body="ho")
    return client.model(Reply)


async def test_reads_by_key_of_a_model_without_an_entity_skip_the_items_other_models_claim(
    client: dynamoxy.Client,
) -> None:
    replies = await thread_items(client)
    # Ids from user input need no special case for the header, a tag or the lock.
    for sk in ("header", "tag#x", "lock"):
        assert await replies.get(Reply.thread.eq("t"), Reply.sk.eq(sk)) is None, sk
        assert await Reply.get(client, Reply.thread.eq("t"), Reply.sk.eq(sk)) is None, sk
        assert not await replies.exists(Reply.thread.eq("t"), Reply.sk.eq(sk)), sk
    keys = [(Reply.thread.eq("t"), Reply.sk.eq(sk)) for sk in ("header", "0193ab", "tag#x", "lock", "0193ac")]
    assert [reply.body for reply in await replies.batch_get(keys)] == ["hi", "ho"]
    assert [
        reply.body if reply else None
        for reply in await client.transact_get(dynamoxy.Get(Reply, Reply.thread.eq("t"), Reply.sk.eq("header")))
    ] == [None]
    with pytest.raises(
        dynamoxy.ItemNotFoundError,
        match=r"^Reply does not exist \(see \.key\): the item with this key is another model's, ThreadHeader \(its "
        r"sort key starts with 'header'\)$",
    ):
        await replies.get_or_raise(Reply.thread.eq("t"), Reply.sk.eq("header"))
    with pytest.raises(dynamoxy.ItemNotFoundError, match=r"another model's, ThreadLock \(kind is 'lock'\)"):
        await replies.get_or_raise(Reply.thread.eq("t"), Reply.sk.eq("lock"))
    # A reply replaced by another model's item no longer exists for an instance read before.
    reply = await replies.get_or_raise(Reply.thread.eq("t"), Reply.sk.eq("0193ac"))
    await client.table("threads").put({"thread": "t", "sk": "0193ac", "kind": "lock"})
    with pytest.raises(dynamoxy.ItemNotFoundError, match=r"^Reply no longer exists \(see \.key\): .*, ThreadLock"):
        await replies.refresh(reply)
    # An item given to decode is refused: it is not a Reply.
    header = await client.table("threads").get({"thread": "t", "sk": "header"})
    assert header is not None
    with pytest.raises(
        dynamoxy.ItemDecodeError,
        match=r"it stores another model, ThreadHeader \(its sort key starts with 'header'\): read it with "
        r"ThreadHeader\.from_item\(\)",
    ):
        Reply.from_item(header)
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"read it with client\.model\(ThreadHeader\)\.from_item\(\)"):
        replies.from_item(header)
    # The other models read their own items.
    stored_header = await ThreadHeader.get(client, ThreadHeader.thread.eq("t"), ThreadHeader.sk.eq("header"))
    assert stored_header is not None
    assert stored_header.title == "Hello"
    assert await client.model(ThreadTag).get(ThreadTag.thread.eq("t"), ThreadTag.sk.eq("tag#x")) is not None


async def test_queries_and_scans_of_a_model_without_an_entity_leave_out_the_items_other_models_claim(
    client: dynamoxy.Client,
) -> None:
    replies = await thread_items(client)
    # The key condition reads the sort key, which no key condition says "does not begin with":
    # the prefixes are checked on the client, and the entity value is a filter.
    partition = replies.query(Reply.thread.eq("t"))
    assert [reply.body for reply in await partition.all()] == ["hi", "ho"]
    assert await partition.count() == 2
    assert await replies.count(Reply.thread.eq("t")) == 2
    assert await partition.exists()
    assert [row["body"] for row in await partition.project(Reply.body).all()] == ["hi", "ho"]
    first = await partition.descending().first()
    assert first is not None
    assert first.body == "ho", "the tags sort last"
    assert [reply.body for reply in await partition.where(Reply.sk >= "0193ac").all()] == ["ho"]
    assert [reply.body for reply in await partition.limit(1).all()] == ["hi"]
    assert await partition.where(Reply.sk.begins_with("tag#")).count() == 0
    assert await replies.query(Reply.thread.eq("t"), Reply.sk.eq("header")).all() == []
    # Scans filter on both.
    assert sorted(reply.body for reply in await replies.scan().all()) == ["hi", "ho"]
    assert await replies.count() == 2
    assert await Reply.scan(client).count() == 2
    # An index that holds the other models' items: keyed on the sort key, checked on the client.
    by_author = replies.query(Reply.author.eq("ada"), index=Reply.by_author)
    assert [reply.body for reply in await by_author.all()] == ["hi"]
    assert await by_author.count() == 1
    assert [reply.body for reply in await replies.scan(index=Reply.by_author).all()] == ["hi"]
    # An index that does not hold the type attribute of another model: its entries pass, and the
    # items hydrate() reads are checked. (The projection does not ask the index for it, which a
    # global index would refuse.)
    keys_only = replies.query(Reply.author.eq("ada"), index=Reply.by_author_keys)
    assert [reply.body for reply in await keys_only.hydrate().all()] == ["hi"]
    assert sorted(row["sk"] for row in await keys_only.project("sk").all()) == ["0193ab", "lock"]
    assert await keys_only.count() == 2
    # The other models read their own items: a collection of them too.
    assert [
        type(item).__name__
        for item in await client.collection(ThreadHeader, ThreadTag).query(ThreadHeader.thread.eq("t")).all()
    ] == [
        "ThreadHeader",
        "ThreadTag",
    ]
    assert [lock.sk for lock in await client.model(ThreadLock).query(ThreadLock.thread.eq("t")).all()] == ["lock"]


async def test_a_model_without_an_entity_writes_no_item_that_another_model_claims(client: dynamoxy.Client) -> None:
    await client.create_tables(ThreadHeader, ThreadTag, ThreadLock, Reply)
    replies = client.model(Reply)
    header = r"^Reply: an item with this key is another model's, ThreadHeader \(its sort key starts with 'header'\)"
    tag = r"another model's, ThreadTag \(its sort key starts with 'tag#'\)"
    with pytest.raises(dynamoxy.ValidationError, match=header):
        await Reply.create(client, thread="t", sk="header", body="x")
    with pytest.raises(dynamoxy.ValidationError, match=tag):
        await replies.put(Reply(thread="t", sk="tag#x", body="x"))
    with pytest.raises(dynamoxy.ValidationError, match=tag):
        await replies.update(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("tag#x")), Reply.body.set("x"), upsert=True)
    with pytest.raises(dynamoxy.ValidationError, match=header):
        await replies.update(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("header")), Reply.body.set("x"))
    with pytest.raises(dynamoxy.ValidationError, match=header):
        await replies.delete(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("header")))
    with pytest.raises(dynamoxy.ValidationError, match=tag):
        await replies.batch_put([Reply(thread="t", sk="tag#y", body="x")])
    with pytest.raises(dynamoxy.ValidationError, match=header):
        await replies.batch_delete([Reply.key(Reply.thread.eq("t"), Reply.sk.eq("header"))])
    with pytest.raises(dynamoxy.ValidationError, match=header):
        await client.transaction().put(Reply(thread="t", sk="header", body="x")).commit()
    async with client.batch_writer() as batch:
        with pytest.raises(dynamoxy.ValidationError, match=tag):
            await batch.put(Reply(thread="t", sk="tag#z", body="x"))
        with pytest.raises(dynamoxy.ValidationError, match=header):
            await batch.delete(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("header")), model=Reply)
    assert await client.table("threads").scan().all() == [], "nothing was written"
    # Keys that no other model claims are written as before, also the lock's id.
    await Reply.create(client, thread="t", sk="lock", body="x")
    assert await replies.get(Reply.thread.eq("t"), Reply.sk.eq("lock")) is not None
    # A key holds no type attribute: a write by key cannot tell the lock's item, and is applied
    # before the item it returns is refused, as for models with an entity (ADR 0027).
    await ThreadLock.create(client, thread="t", sk="lock#2")
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"^Reply: the update was applied, .*another model, ThreadLock"):
        await replies.update(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("lock#2")), Reply.body.set("x"))
    assert (
        await client.model(ThreadLock).get_or_raise(ThreadLock.thread.eq("t"), ThreadLock.sk.eq("lock#2"))
    ).kind == "lock"
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"^Reply: the delete was applied, .*another model, ThreadLock"):
        await replies.delete(Reply.key(Reply.thread.eq("t"), Reply.sk.eq("lock#2")))
    assert await client.model(ThreadLock).get(ThreadLock.thread.eq("t"), ThreadLock.sk.eq("lock#2")) is None


async def test_a_model_registered_later_claims_its_items_from_the_model_without_an_entity(
    client: dynamoxy.Client,
) -> None:
    table = f"journal-{uuid.uuid4().hex[:8]}"  # models of this test only

    class Entry(Model, table=table):
        day: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        email: Attr[str] = field(default="", unique=True)

    await client.create_tables(Entry)
    await Entry.create(client, day="d1", sk="0001", email="ada@example.com")
    await client.table(table).put({"day": "d1", "sk": "summary"})
    entries = client.model(Entry)
    assert [entry.sk for entry in await entries.query(Entry.day.eq("d1")).all()] == ["0001", "summary"]
    assert len(await entries.scan().all()) == 2, "guard items stay out of scans"

    class Summary(Model, table=table, entity=dynamoxy.SortKeyPrefix("summary")):
        day: Attr[str] = partition_key()
        sk: Attr[str] = sort_key(default="summary")

    assert [entry.sk for entry in await entries.query(Entry.day.eq("d1")).all()] == ["0001"]
    assert [entry.sk for entry in await entries.scan().all()] == ["0001"], "neither guard items nor the summary"
    assert await entries.get(Entry.day.eq("d1"), Entry.sk.eq("summary")) is None
    assert await Summary.get(client, Summary.day.eq("d1"), Summary.sk.eq("summary")) is not None


async def test_unique_values_of_a_model_without_an_entity_are_audited_on_its_own_items(client: dynamoxy.Client) -> None:
    table = f"accounts-{uuid.uuid4().hex[:8]}"  # models of this test only

    class Account(Model, table=table):
        org: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        email: Attr[str] = field(unique=True)

    class Invite(Model, table=table, entity=dynamoxy.SortKeyPrefix("invite#")):
        """Invitations repeat the addresses of accounts, in an attribute of the same name."""

        org: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        email: Attr[str]

    await client.create_tables(Account, Invite)
    accounts = client.model(Account)
    await Account.create(client, org="o1", sk="a1", email="ada@example.com")
    await Invite.create(client, org="o1", sk="invite#1", email="ada@example.com")
    await Invite.create(client, org="o1", sk="invite#2", email="bob@example.com")
    report = await accounts.verify_unique()
    assert (report.ok, report.items, report.guards) == (True, 1, 1), "the invitations hold no Account's values"
    repair = await accounts.repair_unique()
    assert (repair.created, repair.deleted) == ((), ()), "no guards for the invitations' addresses"
    assert [account.sk for account in await accounts.scan().all()] == ["a1"]


def test_entities_by_sort_key_prefix_or_field_value_are_declared_correctly() -> None:
    class Flat(Model, table="flat", entity=dynamoxy.SortKeyPrefix("x#")):
        flat_id: Attr[str] = partition_key()

    with pytest.raises(TypeError, match=r"tells items apart by their sort key, which the model needs"):
        schema_of(Flat)

    class Loose(Model, table="loose", entity=dynamoxy.FieldValue("record_type", "plan")):
        loose_id: Attr[str] = partition_key()
        record_type: Attr[str] = field(default="plan")  # an update could set another entity's value

    with pytest.raises(TypeError, match=r"holds the entity's value 'plan'.*field\(template='plan'\)"):
        schema_of(Loose)
    with pytest.raises(TypeError, match=r"leave out type_attribute="):

        class Both(Model, table="both", entity=dynamoxy.SortKeyPrefix("x#"), type_attribute="kind"):
            both_id: Attr[str] = partition_key()
            sk: Attr[str] = sort_key()

    with pytest.raises(ValueError, match="non-empty prefix"):
        dynamoxy.SortKeyPrefix("")


class LegacyCustomer(Model, table="app", entity="Customer"):
    """An older shape of Customer's items, for a migration that reads them."""

    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    name: Attr[str | None] = field(default=None)


async def test_a_collection_refuses_two_models_of_one_entity_type(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer)
    await client.model(Customer).create(Customer(customer_id="c1", name="Ada"))
    with pytest.raises(TypeError, match=r"^Customer and LegacyCustomer store the same entity type, 'Customer'"):
        client.collection(Customer, LegacyCustomer, Order)
    client.collection(Customer, Customer, Order)  # one model given twice is one model
    # On its own, the older model reads the items of its entity type (a migration's legacy reader).
    legacy = await client.model(LegacyCustomer).get(LegacyCustomer.customer_id.eq("c1"))
    assert legacy is not None
    assert legacy.name == "Ada"


class Purchase(Model, table="purchases", entity=dynamoxy.SortKeyPrefix("order#")):
    """A hierarchy of prefixes: the lines' prefix starts with the orders'."""

    customer: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    note: Attr[str] = field(default="")
    region: Attr[str | None] = field(default=None)

    by_region = GlobalIndex("by-region", partition_key=region)
    by_sk = GlobalIndex("by-sk", partition_key=sk, sort_key=region)


class PurchaseLine(Model, table="purchases", entity=dynamoxy.SortKeyPrefix("order#line#")):
    customer: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    quantity: Attr[int]
    region: Attr[str | None] = field(default=None)


async def purchases(client: dynamoxy.Client) -> dynamoxy.Repository[Purchase]:
    await client.create_tables(Purchase, PurchaseLine)
    await Purchase.create(client, customer="c", sk="order#1", note="first", region="eu")
    await PurchaseLine.create(client, customer="c", sk="order#line#1", quantity=2, region="eu")
    await Purchase.create(client, customer="c", sk="order#z", note="last", region="eu")
    return client.model(Purchase)


async def test_items_of_nested_sort_key_prefixes_belong_to_the_longest(client: dynamoxy.Client) -> None:
    orders = await purchases(client)
    line_key = Purchase.key(Purchase.customer.eq("c"), Purchase.sk.eq("order#line#1"))
    # Read as a Purchase, a line would lose its quantity on the next put().
    partition = orders.query(Purchase.customer.eq("c"))
    assert [order.note for order in await partition.all()] == ["first", "last"]
    assert await partition.count() == 2
    assert [order.note for order in await partition.limit(2).all()] == ["first", "last"]
    assert [order.note for order in await partition.where(Purchase.sk > "order#2").all()] == ["last"]
    assert await orders.query(Purchase.customer.eq("c"), Purchase.sk.eq("order#line#1")).all() == []
    assert sorted(order.note for order in await orders.scan().all()) == ["first", "last"]
    assert await orders.count() == 2
    by_region = orders.query(Purchase.region.eq("eu"), index=Purchase.by_region)
    assert sorted(order.note for order in await by_region.all()) == ["first", "last"]
    assert await by_region.count() == 2
    for sk, notes in (("order#1", ["first"]), ("order#line#1", [])):  # keyed on the sort key: checked on the client
        by_sk = orders.query(Purchase.sk.eq(sk), index=Purchase.by_sk)
        assert [order.note for order in await by_sk.all()] == notes
        assert await by_sk.count() == len(notes)
    # By key and decoded, as ADR 0027 has it for another model's item.
    assert await orders.get(line_key) is None
    assert not await orders.exists(line_key)
    assert await orders.batch_get([line_key]) == []
    with pytest.raises(dynamoxy.ItemNotFoundError, match=r"another model's, PurchaseLine \(its sort key starts with"):
        await orders.get_or_raise(line_key)
    stored = await client.table("purchases").get({"customer": "c", "sk": "order#line#1"})
    assert stored is not None
    with pytest.raises(dynamoxy.ItemDecodeError, match="it stores another model, PurchaseLine"):
        Purchase.from_item(stored)
    # The lines are read by their own model.
    lines = client.model(PurchaseLine)
    assert [line.quantity for line in await lines.query(PurchaseLine.customer.eq("c")).all()] == [2]
    assert [line.quantity for line in await lines.scan().all()] == [2]


async def test_collections_leave_nested_sort_key_prefixes_to_their_models(client: dynamoxy.Client) -> None:
    await purchases(client)
    both = client.collection(Purchase, PurchaseLine)
    assert [type(item).__name__ for item in await both.query(Purchase.customer.eq("c")).all()] == [
        "Purchase",
        "PurchaseLine",
        "Purchase",
    ]
    assert await both.scan().count() == 3
    only = client.collection(Purchase)  # the line's model is not of the collection
    assert [item.note for item in await only.query(Purchase.customer.eq("c")).all()] == ["first", "last"]
    assert await only.query(Purchase.customer.eq("c")).count() == 2
    assert sorted(item.note for item in await only.scan().all()) == ["first", "last"]
    assert await only.scan().count() == 2


async def test_a_collection_refuses_an_index_that_none_of_its_models_declares(client: dynamoxy.Client) -> None:
    await purchases(client)
    both = client.collection(PurchaseLine, Purchase)
    with dynamoxy.collect() as records:
        with pytest.raises(ValueError, match=r"\(PurchaseLine, Purchase\) has an index 'by_regoin'"):
            both.query(Purchase.region.eq("eu"), index="by_regoin")
        with pytest.raises(ValueError, match="has an index 'by_regoin'"):
            both.scan(index="by_regoin")
    assert records.records == []
    assert len(await both.scan(index="by-region").all()) == 3
    assert len(await both.query(Purchase.region.eq("eu"), index="by-region").all()) == 3


class Leaf(Model, table="tree", entity="Leaf"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Twig(Model, table="tree", entity="Twig", type_attribute="kind"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Bark(Model, table="tree", entity=dynamoxy.SortKeyPrefix("bark#")):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class OldBark(Model, table="tree", entity=dynamoxy.SortKeyPrefix("bark#")):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


class Moss(Model, table="tree", entity=dynamoxy.SortKeyPrefix("moss#")):
    pk: Attr[str] = partition_key()
    other: Attr[str] = sort_key()


class Untold(Model, table="tree"):
    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()


@pytest.mark.parametrize(
    ("models", "message"),
    [
        ((), "needs at least one model"),
        ((Leaf, Customer), "must share one table"),
        ((LineItem,), "must share one table"),
        ((Leaf, Untold), "every model of a collection needs entity="),
        ((Leaf, Twig), "need the same type_attribute"),
        ((Bark, OldBark), "have the sort key prefix 'bark#'"),
        ((Bark, Moss), "need the same sort key attribute"),
    ],
)
async def test_models_that_cannot_be_told_apart_make_no_collection(
    models: tuple[type[Model], ...], message: str
) -> None:
    async with dynamoxy.testing.memory_client() as client:
        with pytest.raises(TypeError, match=message):
            client.collection(*models)


async def test_a_collection_of_names_and_prefixes_reads_the_items_of_both(client: dynamoxy.Client) -> None:
    await client.create_tables(Leaf)
    table = client.model(Leaf).table
    await client.model(Leaf).put(Leaf(pk="1", sk="a"))
    await client.model(Bark).put(Bark(pk="1", sk="bark#1"))
    # Items of no model of the collection: another name, none at all, and a type attribute that is no name.
    await table.put({"pk": "1", "sk": "b", "_type": "Fruit"})
    await table.put({"pk": "1", "sk": "c"})
    await table.put({"pk": "1", "sk": "d", "_type": 5})
    for models, expected in (((Leaf, Bark), ["a", "bark#1"]), ((Leaf,), ["a"]), ((Bark,), ["bark#1"])):
        collection = client.collection(*models)
        assert [item.sk for item in await collection.query(models[0].pk.eq("1")).all()] == expected
        assert sorted(item.sk for item in await collection.scan().all()) == expected
        assert await collection.query(models[0].pk.eq("1")).count() == len(expected)
        assert await collection.scan().count() == len(expected)


class Grown(Model, table="grown", entity=dynamoxy.FieldValue("record_type", "grown")):
    pk: Attr[str] = partition_key()
    record_type: Attr[str] = field(template="grown")
    kind: Attr[str | None] = field(default=None)
    by_kind = GlobalIndex("by_kind", partition_key=kind, projection=Projection.all())
    by_type = GlobalIndex("by_type", partition_key=record_type, sort_key=pk)


async def test_a_collection_reads_an_index_keyed_on_the_type_attribute(client: dynamoxy.Client) -> None:
    await client.create_tables(Grown)
    grown = client.model(Grown)
    await grown.put(Grown(pk="1", kind="k"))
    await grown.table.put({"pk": "2", "kind": "k", "record_type": "other"})
    collection = client.collection(Grown)
    assert [item.pk for item in await collection.scan(index="by_type").all()] == ["1"]
    assert [item.pk for item in await collection.query(Grown.kind.eq("k"), index="by_kind").all()] == ["1"]


async def test_collections_run_after_load_hooks_and_bind_what_they_read(client: dynamoxy.Client) -> None:
    class Prefixed(dynamoxy.Model, table="hooked", entity=dynamoxy.SortKeyPrefix("P#")):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()

    class PrefixedLine(dynamoxy.Model, table="hooked", entity=dynamoxy.SortKeyPrefix("P#LINE#")):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()

    class Named(dynamoxy.Model, table="hooked-names", entity="named"):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()

    await client.create_tables(Prefixed, PrefixedLine, Named)
    loaded: list[tuple[type, str]] = []
    client.hook("after_load")(lambda item, _: loaded.append((type(item), item.sk)))
    await client.model(Prefixed).put(Prefixed(pk="p", sk="P#1"))
    await client.model(PrefixedLine).put(PrefixedLine(pk="p", sk="P#LINE#1"))
    await client.model(Named).put(Named(pk="p", sk="1"))
    items = [
        *await client.collection(Prefixed, PrefixedLine).query(Prefixed.pk.eq("p")).all(),
        *await client.collection(Named).query(Named.pk.eq("p")).all(),
    ]
    assert loaded == [(Prefixed, "P#1"), (PrefixedLine, "P#LINE#1"), (Named, "1")]
    assert [(type(item), item.sk) for item in items] == loaded
    for item in items:
        await item.save()  # through the client that read it


async def test_a_model_writes_no_item_that_a_longer_sort_key_prefix_claims(client: dynamoxy.Client) -> None:
    orders = await purchases(client)
    line_key = Purchase.key(Purchase.customer.eq("c"), Purchase.sk.eq("order#line#1"))
    claimed = r"^Purchase: an item with this key is another model's, PurchaseLine \(its sort key starts with"
    order = Purchase(customer="c", sk="order#line#1", note="x")
    for write in (
        lambda: orders.put(order),
        lambda: orders.create(order),
        lambda: orders.update(line_key, Purchase.note.set("x")),
        lambda: orders.delete(line_key),
        lambda: orders.batch_put([order]),
        lambda: client.transaction().put(order).commit(),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=claimed):
            await write()
    assert await client.model(PurchaseLine).count() == 1


async def test_an_item_of_a_model_with_another_type_attribute_is_that_models(client: dynamoxy.Client) -> None:
    table = f"two-types-{uuid.uuid4().hex[:8]}"

    class Named(Model, table=table, entity="Named"):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        n: Attr[int] = field(default=0)

    class Valued(Model, table=table, entity=dynamoxy.FieldValue("kind", "V")):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()
        n: Attr[int] = field(default=0)
        kind: Attr[str] = field(template="V")

    await client.create_tables(Named, Valued)
    named, valued = client.model(Named), client.model(Valued)
    await named.create(Named(pk="p", sk="1"))
    await valued.create(Valued(pk="p", sk="2"))
    await valued.table.put({"pk": "p", "sk": "3"})  # stored before the entity was declared: no model claims it
    for repository, own, other in ((named, "1", "2"), (valued, "2", "1")):
        keys = [{"pk": "p", "sk": sk} for sk in ("1", "2", "3")]
        assert [item.sk for item in await repository.batch_get(keys)] == sorted((own, "3"))
        assert await repository.get({"pk": "p", "sk": other}) is None
        assert not await repository.exists({"pk": "p", "sk": other})
        with pytest.raises(dynamoxy.ItemDecodeError, match="it stores another model"):
            await repository.update({"pk": "p", "sk": other}, dynamoxy.F("n").set(1))


async def test_a_model_without_an_entity_leaves_out_the_guard_items_of_the_other_models(
    client: dynamoxy.Client,
) -> None:
    table = f"guards-of-others-{uuid.uuid4().hex[:8]}"

    class Login(Model, table=table, entity="Login"):
        login_id: Attr[str] = partition_key()
        email: Attr[str] = field(unique=True)

    class Leftover(Model, table=table):
        login_id: Attr[str] = partition_key()
        seen: Attr[int] = field(default=0)

    await client.create_tables(Login, Leftover)
    await client.model(Login).create(Login(login_id="l1", email="ada@example.com"))
    leftovers = client.model(Leftover)
    await leftovers.create(Leftover(login_id="x1"))
    assert [item.login_id for item in await leftovers.scan().all()] == ["x1"]
    assert await leftovers.count() == 1

    def seen(item: Leftover) -> Leftover:
        item.seen = 1
        return item

    assert (await leftovers.rewrite(seen)).written == 1
    assert await leftovers.delete_many(leftovers.scan()) == 1
    assert len(await leftovers.table.scan().all()) == 2, "the login and its guard item"


async def test_scans_leave_out_the_guard_items_of_another_model_without_an_entity(client: dynamoxy.Client) -> None:
    class Member(Model, table="shared-members"):
        member_id: Attr[str] = partition_key()
        email: Attr[str] = field(unique=True)

    class MemberName(Model, table="shared-members"):
        """Another view of the same items."""

        member_id: Attr[str] = partition_key()

    await client.create_tables(Member)
    await client.model(Member).create(Member(member_id="m1", email="ada@example.com"))
    names = client.model(MemberName)
    assert [name.member_id for name in await names.scan().all()] == ["m1"]
    assert await names.scan().count() == 1
    result = await names.rewrite(lambda name: None)
    assert (result.read, result.failed) == (1, 0)
