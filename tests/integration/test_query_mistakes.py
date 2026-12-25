"""Common mistakes fail with messages that say what to change, before any request where they can (issue #175).

Each query mistake is refused before its request with a ``ValidationError`` that names the field
and what to write instead; the same request, sent as written (``client.table(...)``), is
refused by DynamoDB too (the memory backend and MiniStack here), so the checks refuse nothing
DynamoDB would run. A missing table names itself, and a refused connection is one short line.
"""

from __future__ import annotations

import contextlib
import functools
import socket
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, LocalIndex, Model, field, partition_key, sort_key
from dynamoxy.codecs import DateTimeCodec, UseCodec, resolve_codec
from dynamoxy.repository import key_schema
from dynamoxy.schema import schema_of
from tests.models import Event, User

if TYPE_CHECKING:
    from collections.abc import Callable


class Entry(Model, table="mistake-entries"):
    """A ledger entry: partition key account_id, number sort key seq."""

    account_id: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    amount: Attr[int] = field(default=0)
    label: Attr[str] = field(default="")

    by_label = LocalIndex(sort_key=label)


@pytest.fixture
async def entries(client: dynamoxy.Client) -> dynamoxy.Repository[Entry]:
    await client.create_tables(Entry)
    repository = client.model(Entry)
    await repository.create(Entry(account_id="a", seq=1, amount=5, label="x"))
    return repository


def refused(build: Callable[[], object]) -> dynamoxy.ValidationError:
    """The ValidationError ``build`` raises (before any request: it only builds the query)."""
    with pytest.raises(dynamoxy.ValidationError) as caught:
        build()
    return caught.value


# ---- the rows of issue #175 -------------------------------------------------------------------


async def test_a_sort_key_condition_on_another_attribute(entries: dynamoxy.Repository[Entry]) -> None:
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).where(Entry.amount > 1))
    assert str(error) == (
        "Entry.query().where(): amount is not the sort key of the table (seq), and DynamoDB's key conditions take "
        "the sort key only: filter on amount with .filter()"
    )
    assert [problem.path for problem in error.errors] == ["amount"]
    # The attribute the sort key of a local index: the message says to query it.
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).where(Entry.label == "x"))
    assert "or query with index=Entry.by_label, whose sort key it is" in str(error)
    assert await entries.query(Entry.account_id.eq("a"), index=Entry.by_label).where(Entry.label == "x").count() == 1
    assert await entries.query(Entry.account_id.eq("a")).filter(Entry.amount > 1).count() == 1


class Visit(Model, table="visits"):
    pk: Attr[str] = partition_key(template="PAGE#{page}")
    sk: Attr[str] = sort_key(template="VISIT#{day}#{visitor}")
    page: Attr[str]
    day: Attr[date]
    visitor: Attr[str]


async def test_a_range_of_a_field_in_a_templated_sort_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Visit)
    visits = client.model(Visit)
    for day in (1, 7, 8):
        await visits.create(Visit(page="home", day=date(2026, 5, day), visitor="ada"))
    query = visits.query(Visit.page.eq("home"))
    error = refused(lambda: query.where(Visit.day.between(date(2026, 5, 1), date(2026, 5, 7))))
    assert "day is a part of the sort key of the table, sk ('VISIT#{day}#{visitor}')" in str(error)
    assert ".where(sk.between('VISIT#...', 'VISIT#...'))" in str(error)
    assert [problem.path for problem in error.errors] == ["day"]
    week = await query.where(Visit.sk.between("VISIT#2026-05-01", "VISIT#2026-05-08")).all()  # as it says
    assert [visit.day.day for visit in week] == [1, 7]
    # A field further on is in no order of its own: a filter is all there is.
    assert "filter on visitor with .filter()" in str(refused(lambda: query.where(Visit.visitor == "ada")))


@pytest.mark.parametrize(
    ("annotation", "template", "in_order"),
    [
        (int, "OFFER#{first}", False),  # 'OFFER#10' sorts before 'OFFER#9'
        (int, "OFFER#{first:08d}", True),
        (int, "OFFER#{first:8d}", False),
        (Decimal, "OFFER#{first}", False),
        (Decimal, "OFFER#{first:08}", False),  # '0001.125' sorts before '000001.5', and that before '00000001'
        (float, "OFFER#{first:08}", False),
        (str, "OFFER#{first}", True),
        (datetime, "OFFER#{first}", True),
        (datetime, "OFFER#{first:%Y-%m}", True),
        (datetime, "OFFER#{first:%Y-%m-%dT%H:%M:%SZ}", True),
        (datetime, "OFFER#{first:%Y%m%d%H%M%S%f}", True),
        (datetime, "OFFER#{first:%d.%m.%Y}", False),
        (Annotated[datetime, UseCodec(DateTimeCodec("epoch"))], "OFFER#{first:%Y-%m-%d}", True),
        (Annotated[datetime, UseCodec(DateTimeCodec("epoch"))], "OFFER#{first}", False),
    ],
)
def test_a_range_of_the_key_is_named_only_where_its_text_is_in_order(
    annotation: Any, template: str, in_order: bool
) -> None:
    class Offer(Model, table="offers"):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key(template=template)
        first: Attr[Any] = field(codec=resolve_codec(annotation))

    keys = key_schema(schema_of(Offer), None)
    assert keys.leading == (("first", template) if in_order else None)


class Shift(Model, table="shifts"):
    pk: Attr[str] = partition_key(template="SITE#{site}")
    sk: Attr[str] = sort_key(template="SHIFT#{day}#{person}")
    site: Attr[str]
    day: Attr[date]
    person: Attr[str]

    by_day = LocalIndex(sort_key="day")


def test_an_index_on_the_field_is_offered_beside_the_range() -> None:
    shifts = dynamoxy.testing.memory_client().model(Shift)
    error = refused(lambda: shifts.query(Shift.site.eq("s")).where(Shift.day == date(2026, 5, 1)))
    assert ".where(sk.begins_with('SHIFT#...')), or query with index=Shift.by_day, whose sort key it is. " in str(error)


def test_a_collection_names_no_range_of_one_models_key() -> None:
    class Sale(Model, table="shop", entity="Sale"):
        pk: Attr[str] = partition_key(template="SHOP#{shop}")
        sk: Attr[str] = sort_key(template="SALE#{day}")
        shop: Attr[str]
        day: Attr[date]

    class Bill(Model, table="shop", entity="Bill"):
        pk: Attr[str] = partition_key(template="SHOP#{shop}")
        sk: Attr[str] = sort_key(template="BILL#{day}")
        shop: Attr[str]
        day: Attr[date]

    query = dynamoxy.testing.memory_client().collection(Sale, Bill).query(Sale.shop.eq("s"))
    message = str(refused(lambda: query.where(Bill.day >= date(2026, 5, 1))))
    assert "filter on day with .filter()" in message
    assert "SALE#" not in message


async def test_is_in_in_a_key_condition(entries: dynamoxy.Repository[Entry]) -> None:
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).where(Entry.seq.is_in([1, 2])))
    assert str(error) == (
        "Entry.query().where(): DynamoDB's key conditions take =, <, <=, >, >=, between() or begins_with() on the "
        "sort key seq, not IN (is_in()): use .filter() for it, or a query for each value"
    )


async def test_a_second_condition_on_the_partition_key(entries: dynamoxy.Repository[Entry]) -> None:
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).where(Entry.account_id == "a"))
    assert str(error) == (
        "Entry.query().where(): account_id is the partition key of the table, which the query() arguments select "
        "already: where() takes one condition on the sort key seq"
    )


async def test_a_filter_on_a_key_attribute(entries: dynamoxy.Repository[Entry]) -> None:
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).filter(Entry.seq > 1))
    assert str(error) == (
        "Entry.query().filter(): seq is the sort key of the table: put its condition in .where() (DynamoDB's "
        "query filters take attributes other than the key)"
    )
    error = refused(lambda: entries.query(Entry.account_id.eq("a")).filter(Entry.account_id == "a"))
    assert "account_id is the partition key of the table" in str(error)
    # Scans filter on any attribute.
    assert await entries.scan().filter(Entry.seq > 0).count() == 1


async def test_a_query_by_an_index_key_without_index(client: dynamoxy.Client) -> None:
    users = client.model(User)
    with pytest.raises(ValueError, match=r"the key needs User\.user_id\.eq") as caught:
        users.query(User.email.eq("a@example.com"))
    assert str(caught.value) == (
        "User: the key needs User.user_id.eq(...); User.email.eq(...) gives the partition key of index 'by_email': "
        "query it with index=User.by_email"
    )
    with pytest.raises(ValueError, match=r"the key needs User\.email\.eq") as caught:
        users.query(User.user_id.eq("u1"), index=User.by_email)
    assert str(caught.value).endswith(
        "; User.user_id.eq(...) gives the table's partition key: query the table, without index="
    )


async def test_a_table_that_does_not_exist(client: dynamoxy.Client) -> None:
    users = client.model(User)  # its table was never created
    with pytest.raises(dynamoxy.ResourceNotFoundError) as caught:
        await users.get(User.user_id.eq("u1"))
    error = caught.value
    physical = users.table_name
    assert error.table == physical
    assert error.code == "ResourceNotFoundException"
    assert error.operation == "GetItem"
    assert error.retryable is False
    message = str(error)
    assert message.startswith(f"GetItem failed: table {physical!r} (User")
    assert "create it (await client.ensure_tables(User))" in message
    if client.table_prefix:  # emulator clients get a prefix of their own
        assert f"table 'users' with table_prefix {client.table_prefix!r}" in message
        assert f"does not exist at {client.endpoint_url}" in message
        assert "check the client's region, endpoint_url and table_prefix" in message
        assert error.request_id is not None
    else:
        assert "does not exist in the client's in-memory store" in message
    # Queries, writes and dict-level calls name it too.
    with pytest.raises(dynamoxy.ResourceNotFoundError, match=f"^Query failed: table {physical!r}"):
        await users.query(User.user_id.eq("u1")).all()
    with pytest.raises(dynamoxy.ResourceNotFoundError) as caught:
        await client.table("users").get({"user_id": "u1"})
    assert str(caught.value).startswith(f"GetItem failed: table {physical!r}")
    assert "create it (await client.table('users').create(...))" in str(caught.value)


async def test_a_transaction_names_its_tables(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    with pytest.raises(dynamoxy.ResourceNotFoundError) as caught:
        await client.call(
            "transact_get_items",
            "TransactGetItems",
            transact_items=[
                {"table_name": client.table_name("events"), "key": {"stream": "s", "seq": 1}},
                {"table_name": client.table_name("missing"), "key": {"pk": "a"}},
            ],
        )
    message = str(caught.value)
    assert "a table of the request does not exist, one of" in message
    assert repr(client.table_name("missing")) in message
    assert caught.value.table is None


async def test_a_refused_connection_is_one_short_line() -> None:
    with socket.socket() as probe:  # a port nothing listens on: bound, then released
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    endpoint = f"http://127.0.0.1:{port}"
    async with dynamoxy.Client(
        endpoint_url=endpoint,
        region="us-east-1",
        credentials=dynamoxy.Credentials("key", "secret"),
        retry=dynamoxy.RetryPolicy.none(),
    ) as client:
        with pytest.raises(dynamoxy.TransportError) as caught:
            await client.table("t").get({"pk": "a"})
    message = str(caught.value)
    assert message.startswith(f"GetItem failed: cannot connect to {endpoint}: "), message
    assert "refused" in message.lower()
    assert "DispatchFailure" not in message
    assert "ConnectorError" not in message
    # One line: the OS wording varies (Windows: "No connection could be made because the target machine
    # actively refused it. (os error 10061)"), the SDK's dump was about 390 characters.
    assert len(message) < 200
    assert caught.value.retryable is True


# ---- more mistakes of the same kind -----------------------------------------------------------


@pytest.mark.parametrize(
    ("build", "expected"),
    [
        (
            lambda query: query.where(Entry.seq.begins_with("1")),
            "begins_with() takes a string or binary sort key, and seq is a number",
        ),
        (
            lambda query: query.where(Entry.seq.between(5, 1)),
            "between() of seq has a lower bound greater than its upper bound",
        ),
        (lambda query: query.where(Entry.seq != 1), "not <> (!=): use .filter() for it"),
        (lambda query: query.where((Entry.seq > 1) & (Entry.seq < 5)), "not several joined with &"),
        (lambda query: query.where((Entry.seq < 1) | (Entry.seq > 5)), "not alternatives joined with |"),
        (lambda query: query.where(~(Entry.seq == 1)), "not a negation (~)"),
        (lambda query: query.where(F("seq").size() > 3), "compare the sort key seq itself"),
        (lambda query: query.where(F("seq")["part"] > 3), "take the sort key seq itself, not a path into it"),
        (lambda query: query.where(Entry.seq.exists()), "not attribute_exists()"),
        (lambda query: query.where(Entry.seq > Entry.amount), "with values, not with attributes"),
        (lambda query: query.where(Entry.seq >= 1).where(Entry.seq <= 5), "one sort key condition"),
        (lambda query: query.filter(Entry.amount.between(5, 1)), "lower bound greater than its upper bound"),
    ],
)
async def test_key_conditions_dynamodb_refuses(
    entries: dynamoxy.Repository[Entry], build: Callable[[Any], object], expected: str
) -> None:
    error = refused(lambda: build(entries.query(Entry.account_id.eq("a"))))
    assert expected in str(error)


async def test_index_queries_check_the_index_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    events = client.model(Event)
    await events.create(Event(stream="s", seq=1, kind="k"))
    by_kind = events.query(Event.kind.eq("k"), index=Event.by_kind)
    error = refused(lambda: by_kind.where(Event.stream == "s"))
    assert str(error).startswith(
        "Event.query(index=Event.by_kind).where(): stream is not the sort key of index 'by_kind' (seq)"
    )
    error = refused(lambda: by_kind.filter(Event.seq > 0))
    assert "seq is the sort key of index 'by_kind': put its condition in .where()" in str(error)
    # The table's keys are no keys of the index: its queries filter on them.
    assert await by_kind.filter(Event.stream == "s").count() == 1
    assert await by_kind.where(Event.seq.between(1, 1)).count() == 1


async def test_dict_level_queries_check_the_shape_of_where(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    table = client.model(Event).table
    query = table.query(F("stream") == "s")
    error = refused(lambda: query.where(F("seq").is_in([1, 2])))
    assert str(error).startswith("query.where(): DynamoDB's key conditions take")
    error = refused(lambda: query.where(F("stream") == "t"))
    assert "the key condition has a condition on stream already" in str(error)
    assert await query.where(F("seq") >= 1).all() == []


async def test_a_table_without_a_sort_key_takes_no_sort_key_condition(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    error = refused(lambda: client.model(User).query(User.user_id.eq("u1")).where(User.name == "Ada"))
    assert "the table has no sort key, so where() takes no condition: filter on name" in str(error)


async def test_a_hand_written_key_condition_is_sent_as_it_is(entries: dynamoxy.Repository[Entry]) -> None:
    later = dynamoxy.condition("seq > :seq", values={":seq": 0})
    assert await entries.query(Entry.account_id.eq("a")).where(later).count() == 1
    assert await entries.query(Entry.account_id.eq("a")).filter(dynamoxy.condition("amount = label")).count() == 0


@pytest.mark.parametrize(
    ("low", "high"),
    [(1, "a"), ("a", 1), (b"a", "a"), (True, False), (True, 1), (1, False), (None, None), (Decimal("NaN"), 1)],
)
async def test_bounds_that_cannot_be_compared_are_refused_as_input(
    entries: dynamoxy.Repository[Entry], low: Any, high: Any
) -> None:
    read = entries.table.scan().filter(F("other").between(low, high))  # left to DynamoDB: no TypeError of Python's
    if entries.client.store is None:  # MiniStack compares some of them, and finds nothing
        with contextlib.suppress(dynamoxy.ValidationError):
            assert await read.all() == []
        return
    with pytest.raises(dynamoxy.ValidationError):
        await read.all()


async def test_bounds_of_between_may_be_attributes(entries: dynamoxy.Repository[Entry]) -> None:
    found = {
        "within": F("amount").between(F("seq"), 9),
        "above": F("amount").between(0, F("seq")),
        "size": F("label").size().between(1, 1),
    }
    counts = {name: await entries.scan().filter(condition).count() for name, condition in found.items()}
    assert counts == {"within": 1, "above": 0, "size": 1}


async def test_filters_given_in_steps_all_apply(entries: dynamoxy.Repository[Entry]) -> None:
    await entries.create(Entry(account_id="a", seq=2, amount=5, label="y"))
    both, one = (F("amount") == 5), (F("label") == "y")
    reads: list[Any] = [entries.query(Entry.account_id.eq("a")), entries.scan(), entries.table.scan()]
    for read in reads:
        for filtered in (read.filter(both).filter(one), read.filter(one).filter(both), read.filter(one, both)):
            assert await filtered.count() == 1
            assert len(await filtered.all()) == 1


# ---- DynamoDB refuses the same requests -------------------------------------------------------


@pytest.mark.parametrize(
    ("conditions", "ministack_runs_it"),
    [
        ((F("account_id") == "a", F("amount") > 1), False),
        ((F("account_id") == "a", F("seq").is_in([1, 2])), False),
        ((F("account_id") == "a", F("account_id") == "a"), False),
        # DynamoDB's key conditions take =, <, <=, >, >=, BETWEEN and begins_with only (Query,
        # KeyConditionExpression); the memory backend refuses <> as DynamoDB does.
        ((F("account_id") == "a", F("seq") != 1), True),
        ((F("account_id") == "a", F("seq").begins_with("1")), False),
        ((F("account_id") == "a", F("seq").between(5, 1)), False),
    ],
    ids=["other attribute", "in", "partition twice", "not equal", "begins_with number", "reversed between"],
)
async def test_dynamodb_refuses_the_key_conditions_too(
    entries: dynamoxy.Repository[Entry],
    conditions: tuple[dynamoxy.Condition, ...],
    ministack_runs_it: bool,
    backend: str,
) -> None:
    if ministack_runs_it and backend != "memory":
        pytest.skip("MiniStack runs this key condition, which DynamoDB refuses")
    with pytest.raises(dynamoxy.ValidationError):
        await entries.table.query(*conditions).all()


async def test_dynamodb_refuses_query_filters_on_the_key_too(entries: dynamoxy.Repository[Entry], backend: str) -> None:
    if backend != "memory":
        # "A filter expression cannot contain partition key or sort key attributes" (Query,
        # FilterExpression); the memory backend refuses them with DynamoDB's message.
        pytest.skip("MiniStack runs query filters on key attributes, which DynamoDB refuses")
    for condition in (F("seq") > 1, F("account_id") == "a"):
        with pytest.raises(dynamoxy.ValidationError, match="non-primary key attributes"):
            await entries.table.query(F("account_id") == "a").filter(condition).all()


def test_positional_arguments_to_a_model() -> None:
    with pytest.raises(TypeError) as caught:
        User("u1", email="ada@example.com", name="Ada")  # type: ignore[misc]  # ty: ignore[too-many-positional-arguments]
    assert str(caught.value) == (
        "User() takes its fields as keyword arguments (user_id=..., email=..., name=...), not 1 positional argument"
    )


async def test_managed_batches_name_a_missing_table(client: dynamoxy.Client) -> None:
    events = client.model(Event)  # its table was never created
    physical = events.table_name
    with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
        await events.batch_put([Event(stream="s", seq=1, kind="k")])
    assert isinstance(caught.value.error, dynamoxy.ResourceNotFoundError)
    assert caught.value.error.table == physical
    assert f"table {physical!r} (Event" in str(caught.value)
    assert "create it (await client.ensure_tables(Event))" in str(caught.value)
    with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
        await events.batch_get([(Event.stream.eq("s"), Event.seq.eq(1))])
    assert isinstance(caught.value.error, dynamoxy.ResourceNotFoundError)
    assert caught.value.error.table == physical


async def test_deleting_a_missing_table_does_not_suggest_creating_it(client: dynamoxy.Client) -> None:
    with pytest.raises(dynamoxy.ResourceNotFoundError) as caught:
        await client.table("never-created").delete_table()
    message = str(caught.value)
    assert message.startswith(f"DeleteTable failed: table {client.table_name('never-created')!r}")
    assert "create it" not in message
    assert "check the table name and the client's" in message


async def test_bounds_of_between_are_compared_as_dynamodb_does(client: dynamoxy.Client) -> None:
    table = client.table("between-bounds")
    await table.create(partition_key=("pk", "S"), sort_key=("sk", "S"))
    await table.put({"pk": "p", "sk": "1", "text": "é", "raw": b"\x00\xff", "n": 2})
    query = table.query(F("pk") == "p")
    # Equal bounds are a range of one value; text and binary compare by their bytes.
    for condition in (
        F("text").between("é", "é"),
        F("text").between("z", "é"),
        F("raw").between(b"\x00\xff", b"\x00\xff"),
        F("raw").between(b"\x00", b"\x01"),
        F("n").between(2, 2),
        F("n").between(Decimal("1.5"), 10),
        F("text").size().between(1, 2),
    ):
        assert await query.filter(condition).count() == 1, condition
    for reversed_bounds in (
        F("text").between("é", "z"),
        F("raw").between(b"\x01", b"\x00\xff"),
        F("n").between(10, Decimal("9.5")),
    ):
        # However deep in the condition.
        for refusing in (reversed_bounds, F("n").exists() & ~(F("sk").exists() | reversed_bounds)):
            error = refused(functools.partial(table.scan().filter, refusing))
            assert "lower bound greater than its upper bound" in str(error)
