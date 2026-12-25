"""A value the core cannot store raises ValidationError in every kind of operation (#304).

Conversions of operations of transactions, batches and PartiQL statements raised ``TypeError``
(``failed to extract field TransactWriteArg.item``) with the ``ValidationError`` as its cause, where
the same value in a ``put()`` raised ``ValidationError``.
"""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, ClassVar

import pytest
from pydantic import BaseModel, ConfigDict, Field, RootModel, field_validator

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key

NAN = math.nan
HUGE = Decimal("1e200")  # beyond DynamoDB's 38 digits of range


class Profile(Model, table="profiles-304"):
    """A model whose create() is a transaction (a unique field)."""

    profile_id: Attr[str] = partition_key()
    handle: Attr[str] = field(unique=True)
    data: Attr[dict[str, Any]] = field(default_factory=dict)


async def _refused(call: Callable[[], Awaitable[object]], match: str) -> None:
    with pytest.raises(dynamoxy.ValidationError, match=match) as caught:
        await call()
    assert not isinstance(caught.value, TypeError)


async def test_values_of_transactions_and_batches_raise_validation_error(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    table = client.model(Profile).table
    name = table.physical_name
    numbers = "cannot be NaN or infinite|Number overflow"

    async def tx_put() -> None:
        async with client.transaction() as tx:
            tx.put_item(name, {"profile_id": "p1", "n": NAN})

    async def tx_update() -> None:
        async with client.transaction() as tx:
            tx.update_item(name, {"profile_id": "p1"}, dynamoxy.F("n").set(HUGE))

    async def tx_check() -> None:
        async with client.transaction() as tx:
            tx.check_item(name, {"profile_id": NAN}, dynamoxy.F("n").exists())

    async def tx_delete() -> None:
        async with client.transaction() as tx:
            tx.delete_item(name, {"profile_id": NAN})

    for call in (
        tx_put,
        tx_update,
        tx_check,
        tx_delete,
        lambda: Profile.create(client, profile_id="p1", handle="ada", data={"score": NAN}),
        lambda: table.batch_get([{"profile_id": NAN}]),
        # The native operations behind them, as dynamoxy's own reads call them.
        lambda: client.call("batch_get_item", "BatchGetItem", request_items={name: {"keys": [{"profile_id": NAN}]}}),
        lambda: client.call("batch_get", "BatchGetItem", request_items={name: {"keys": [{"profile_id": NAN}]}}),
        lambda: client.call(
            "transact_get_items", "TransactGetItems", transact_items=[{"table_name": name, "key": {"profile_id": NAN}}]
        ),
        lambda: client.execute_transaction([(f'SELECT * FROM "{name}" WHERE profile_id = ?', [NAN])]),
        lambda: client.batch_execute([(f'SELECT * FROM "{name}" WHERE profile_id = ?', [NAN])]),
    ):
        await _refused(call, numbers)
    assert await table.scan().all() == [], "nothing was written"


async def test_keys_with_numbers_out_of_range_raise_validation_error(client: dynamoxy.Client) -> None:
    # Keys that nothing validated before dynamoxy compares them (one operation per item in a
    # transaction, a batch writer's pending items, a cursor's partition) raise ValidationError,
    # as the request would, not ValueError.
    await client.create_tables(Profile)
    table = client.model(Profile).table
    name = table.physical_name
    out_of_range = "cannot store this number"

    async def tx_delete() -> None:
        async with client.transaction() as tx:
            tx.delete_item(name, {"profile_id": HUGE})

    async def tx_check() -> None:
        async with client.transaction() as tx:
            tx.check_item(name, {"profile_id": HUGE}, dynamoxy.F("n").exists())

    async def tx_update() -> None:
        async with client.transaction() as tx:
            tx.update_item(name, {"profile_id": HUGE}, dynamoxy.F("n").set(1))

    async def batch_delete() -> None:
        async with client.batch_writer() as batch:
            await batch.delete_item(name, {"profile_id": HUGE})

    async def cursor() -> None:
        await Profile.query(client, Profile.profile_id.eq("p1")).after({"profile_id": HUGE}).all()

    for call in (tx_delete, tx_check, tx_update, batch_delete, cursor):
        await _refused(call, out_of_range)


class Customer(Model, table="customers-354"):
    """A field that keys a global index, and a derived index key."""

    customer_id: Attr[str] = partition_key()
    last_name: Attr[str] = field(default="")
    tier: Attr[str] = field(default="gold")
    tier_key: Attr[str] = field(template="{tier}")

    by_last_name = dynamoxy.GlobalIndex(partition_key="last_name")
    by_tier = dynamoxy.GlobalIndex(partition_key="tier_key")


async def test_empty_key_values_are_refused_before_any_request(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer)
    customers = client.model(Customer)
    await customers.create(Customer(customer_id="c1", last_name="Lovelace"))
    with dynamoxy.collect() as collected:
        index = r"Customer\.last_name: must not be empty: it is a key attribute of index 'by_last_name'"
        await _refused(lambda: customers.create(Customer(customer_id="c2")), index)
        await _refused(lambda: customers.batch_put([Customer(customer_id="c3")]), index)
        await _refused(
            lambda: customers.update(Customer.key(Customer.customer_id.eq("c1")), Customer.last_name.set("")), index
        )

        await _refused(
            lambda: customers.update(Customer.key(Customer.customer_id.eq("c1")), Customer.tier.set("")),
            r"Customer\.tier_key: must not be empty: it is a key attribute of index 'by_tier'",
        )
        await _refused(
            lambda: client.transaction().create(Customer(customer_id="c4")).commit(),
            index,
        )
        await _refused(
            lambda: customers.create(Customer(customer_id="", last_name="x")),
            r"Customer\.customer_id: must not be empty: it is a key attribute of the table",
        )
    assert collected.calls == 0
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await customers.create(Customer(customer_id="c5"))
    assert [error.path for error in caught.value.errors] == ["last_name"]
    # An upsert writes defaults only if it creates the item, which the request decides: an existing
    # item keeps its values, and only a created one meets DynamoDB's refusal.
    await customers.update(Customer.key(Customer.customer_id.eq("c1")), Customer.tier.set("silver"), upsert=True)


class Blob(Model, table="blobs-354"):
    """A binary table key."""

    digest: Attr[bytes] = partition_key()


class PydanticCustomer(dynamoxy.PydanticModel, table="pydantic-customers-354"):
    customer_id: Annotated[str, dynamoxy.PartitionKey()]
    last_name: str = ""

    by_last_name: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="last_name")


async def test_empty_binary_and_pydantic_key_values_are_refused(client: dynamoxy.Client) -> None:
    await client.create_tables(Blob, PydanticCustomer)
    with dynamoxy.collect() as collected:
        await _refused(
            lambda: client.model(Blob).create(Blob(digest=b"")),
            r"Blob\.digest: must not be empty: it is a key attribute of the table, and DynamoDB refuses an empty "
            "binary value",
        )
        await _refused(
            lambda: client.model(PydanticCustomer).create(PydanticCustomer(customer_id="c1")),
            r"PydanticCustomer\.last_name: must not be empty: it is a key attribute of index 'by_last_name'",
        )
    assert collected.calls == 0


class Reading(Model, table="readings-overflow"):
    sensor_id: Attr[str] = partition_key()
    taken_at: Attr[datetime] = dynamoxy.sort_key()
    value: Attr[float] = field(default=0.0)


class PydanticReading(dynamoxy.PydanticModel, table="readings-overflow"):
    sensor_id: Annotated[str, dynamoxy.PartitionKey()]
    taken_at: Annotated[datetime, dynamoxy.SortKey()]


class PydanticVisit(dynamoxy.PydanticModel, table="readings-overflow"):
    sensor_id: Annotated[str, dynamoxy.PartitionKey()]
    taken_at: Annotated[str, dynamoxy.SortKey(template="VISIT#{at}")] = ""
    at: datetime


@pytest.mark.parametrize("with_template", [False, True], ids=["key", "template"])
async def test_a_naive_datetime_in_an_instances_key_names_its_field(
    client: dynamoxy.Client, with_template: bool
) -> None:
    # pydantic models are not validated by dynamoxy when they are built, nor before these calls.
    await client.create_tables(PydanticReading)
    naive = datetime(2026, 1, 1)
    model, name, instance = (
        (PydanticVisit, "at", PydanticVisit(sensor_id="s1", at=naive))
        if with_template
        else (PydanticReading, "taken_at", PydanticReading(sensor_id="s1", taken_at=naive))
    )
    repository: dynamoxy.Repository[Any] = client.model(model)
    for call in (
        lambda: repository.delete(instance),
        lambda: repository.update(instance, dynamoxy.F("note").set("x")),
        lambda: repository.refresh(instance),
        lambda: repository.batch_delete([instance]),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=rf"^{model.__name__}\.{name}: naive datetimes") as caught:
            await call()
        assert [error.path for error in caught.value.errors] == [name]


async def test_values_that_overflow_their_type_raise_validation_error(client: dynamoxy.Client) -> None:
    # A JSON body may hold a 400-digit integer for a float field, or 0001-01-01T00:00:00+02:00 for a
    # datetime (the year 0 in UTC): invalid input as any other, not an OverflowError.
    await client.create_tables(Reading)
    readings = client.model(Reading)
    now, before_year_1 = datetime(2026, 1, 1, tzinfo=UTC), datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=2)))
    stored = await readings.create(Reading(sensor_id="s1", taken_at=now))

    async def assigned() -> None:
        reading = stored.copy()
        reading.value = 10**400
        await readings.put(reading)

    for call in (
        assigned,
        lambda: readings.create(Reading(sensor_id="s1", taken_at=now, value=10**400)),
        lambda: readings.update(stored, Reading.value.set(10**400)),
        lambda: readings.scan().filter(Reading.value > 10**400).all(),
    ):
        await _refused(call, "outside the range of float")
    for call in (
        lambda: readings.create(Reading(sensor_id="s1", taken_at=before_year_1)),
        lambda: readings.get(Reading.sensor_id.eq("s1"), Reading.taken_at.eq(before_year_1)),
        lambda: readings.query(Reading.sensor_id.eq("s1")).where(Reading.taken_at >= before_year_1).all(),
        lambda: client.model(PydanticReading).create(PydanticReading(sensor_id="s1", taken_at=before_year_1)),
    ):
        await _refused(call, "outside the years 1 to 9999 in UTC")
    assert await readings.scan().all() == [stored]


class Span(BaseModel):
    begins: datetime


class Times(RootModel[list[datetime]]):
    pass


class Shift(Model, table="shifts-overflow"):
    shift_id: Attr[str] = partition_key()
    span: Attr[Span | None] = field(default=None)
    breaks: Attr[list[datetime]] = field(default_factory=list)
    marks: Attr[dict[str, datetime]] = field(default_factory=dict)
    times: Attr[Times | None] = field(default=None)
    history: Attr[dict[str, list[datetime]]] = field(default_factory=dict)


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=2))), "outside the years 1 to 9999 in UTC"),
        # Encoded, it would be taken for a time in the time zone of the process.
        (datetime(2026, 1, 1), "naive datetimes are ambiguous"),
    ],
    ids=["overflow", "naive"],
)
async def test_nested_datetimes_that_cannot_be_stored_raise_validation_error(
    client: dynamoxy.Client, value: datetime, message: str
) -> None:
    # Instances of pydantic models and values given to paths into lists and maps are encoded as they are.
    await client.create_tables(Shift)
    shifts = client.model(Shift)
    stored = await shifts.create(Shift(shift_id="s1"))
    span = Span(begins=value)
    for call in (
        lambda: shifts.create(Shift(shift_id="s2", span=span)),
        lambda: shifts.batch_put([Shift(shift_id="s2", span=span)]),
        lambda: shifts.update(stored, Shift.span.set(span)),
        lambda: shifts.scan().filter(Shift.span == span).all(),
        lambda: shifts.scan().filter(Shift.span["begins"] == value).all(),
        lambda: shifts.create(Shift(shift_id="s2", times=Times([value]))),
        lambda: shifts.update(stored, Shift.times.set(Times([value]))),
        lambda: shifts.scan().filter(Shift.times == Times([value])).all(),
        lambda: shifts.scan().filter(Shift.breaks[0].between(value, value)).all(),
        lambda: shifts.scan().filter(Shift.breaks.contains(value)).all(),
        lambda: shifts.update(stored, Shift.marks["start"].set(value)),
        lambda: shifts.update(stored, Shift.marks["start"].set_if_not_exists(value)),
    ):
        await _refused(call, message)
    assert await shifts.scan().all() == [stored]


class Rota(Model, table="shifts-overflow"):
    shift_id: Attr[str] = partition_key()
    span: Attr[Span] = field(default_factory=lambda: Span(begins=datetime(2026, 1, 1)))
    notes: Attr[str] = field(default="")


async def test_paths_into_a_field_name_it_when_they_refuse_a_value() -> None:
    naive: Any = datetime(2026, 1, 1)
    for name, call in (
        ("marks", lambda: Shift.marks["ada@example.com"].set(naive)),
        ("marks", lambda: Shift.marks["ada@example.com"].if_not_exists(naive)),
        ("breaks", lambda: Shift.breaks[0] == naive),
        ("breaks", lambda: Shift.breaks[0].is_in([naive])),
        ("span", lambda: Shift.span["begins"] < naive),
        ("history", lambda: Shift.history["ada@example.com"][0] == naive),
        ("history", lambda: Shift.history["ada@example.com"].contains(naive)),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=rf"^Shift\.{name}: naive datetimes") as caught:
            call()
        assert [error.path for error in caught.value.errors] == [name]
        assert "ada" not in str(caught.value), "keys of maps are data"


async def test_writes_name_the_field_whose_nested_datetime_is_refused(client: dynamoxy.Client) -> None:
    await client.create_tables(Shift)
    shifts, rotas = client.model(Shift), client.model(Rota)
    naive = Span(begins=datetime(2026, 1, 1))
    changed = await shifts.create(Shift(shift_id="s1"))
    changed.span = naive
    for model, call in (
        ("Shift", lambda: shifts.create(Shift(shift_id="s2", span=naive))),
        ("Shift", lambda: shifts.put(Shift(shift_id="s2", span=naive))),
        ("Shift", lambda: shifts.save(changed)),
        ("Shift", lambda: shifts.batch_put([Shift(shift_id="s2", span=naive)])),
        ("Shift", lambda: shifts.update(changed, Shift.span.set(naive))),
        ("Shift", lambda: shifts.scan().filter(Shift.span == naive).all()),
        ("Rota", lambda: rotas.create(Rota(shift_id="s2"))),
        ("Rota", lambda: rotas.update(Rota.key(Rota.shift_id.eq("s2")), Rota.notes.set("x"), upsert=True)),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=rf"^{model}\.span: Span\.begins: naive datetimes") as caught:
            await call()
        assert [error.path for error in caught.value.errors] == ["span"]


class Ratio(RootModel[float]):
    pass


class Gauge(Model, table="gauges-root"):
    gauge_id: Attr[str] = partition_key()
    ratio: Attr[Ratio] = field(default=Ratio(0.0))


async def test_values_refused_when_encoded_name_their_field(client: dynamoxy.Client) -> None:
    await client.create_tables(Gauge)
    gauges = client.model(Gauge)
    gauge = await gauges.create(Gauge(gauge_id="g1"))
    infinite = Ratio.model_construct(math.inf)
    ratio: Any = Gauge.ratio  # type checkers take no RootModel for a number
    for call in (
        lambda: gauge.increment(ratio, math.inf),
        lambda: gauges.update(gauge, Gauge.ratio.set(infinite)),
        lambda: gauges.scan().filter(Gauge.ratio == infinite).all(),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Gauge\.ratio: DynamoDB cannot store inf") as caught:
            await call()
        assert [error.path for error in caught.value.errors] == ["ratio"]


class Inner(dynamoxy.Document):
    sizes: Attr[list[int]] = field(default_factory=list)


class Plain(BaseModel):
    sizes: list[int] = Field(default_factory=list, max_length=2)


class Sizes(RootModel[Annotated[list[int], Field(max_length=2)]]):
    pass


class Box(Model, table="boxes-416"):
    box_id: Attr[str] = partition_key()
    listed: Attr[list[Inner]] = field(default_factory=list)
    root: Attr[Sizes | None] = field(default=None)
    inner: Attr[Inner] = field(default_factory=Inner)
    many: Attr[dict[str, list[Inner]]] = field(default_factory=dict)
    plain: Attr[Plain | None] = field(default=None)


class PydanticBox(dynamoxy.PydanticModel, table="pydantic-boxes-416"):
    box_id: Annotated[str, dynamoxy.PartitionKey()]
    inner: Plain = Field(default_factory=Plain)


async def test_values_put_into_nested_documents_in_place_are_refused(client: dynamoxy.Client) -> None:
    """They were stored, and the item did not decode any more (#416)."""
    await client.create_tables(Box, PydanticBox)
    boxes, pydantic_boxes = client.model(Box), client.model(PydanticBox)
    box: Any = await boxes.create(Box(box_id="b1", many={"a": [Inner()]}, plain=Plain(), root=Sizes([])))
    other: Any = await pydantic_boxes.create(PydanticBox(box_id="b1"))
    broken: list[tuple[Any, Any, list[Any], str, Any]] = [
        (boxes, box, box.inner.sizes, "inner", "secret"),
        (boxes, box, box.many["a"][0].sizes, "many", "secret"),
        (boxes, box, box.plain.sizes, "plain", "secret"),
        (pydantic_boxes, other, other.inner.sizes, "inner", "secret"),
        (pydantic_boxes, other, other.inner.sizes, "inner", [1, 2, 3]),
        (boxes, box, box.root.root, "root", [1, 2, 3]),
    ]
    for repository, instance, sizes, name, value in broken:
        sizes += value if isinstance(value, list) else [value]

        async def commit(repository: Any = repository, instance: Any = instance) -> None:
            async with client.transaction() as tx:
                tx.put(instance)

        for call in (
            lambda repository=repository, instance=instance: repository.save(instance),
            lambda repository=repository, instance=instance: repository.put(instance),
            lambda repository=repository, instance=instance: repository.batch_put([instance]),
            commit,
        ):
            with pytest.raises(dynamoxy.ValidationError, match=rf"{name}: holds an invalid value") as caught:
                await call()
            assert [error.path for error in caught.value.errors] == [name]
            assert "secret" not in str(caught.value)
        sizes[:] = [1]
        await repository.save(instance)
    assert (await boxes.get_or_raise(Box.box_id.eq("b1"), consistent=True)).inner.sizes == [1]


async def test_errors_of_nested_documents_say_what_is_wrong(client: dynamoxy.Client) -> None:
    await client.create_tables(Box)
    box: Any = await client.model(Box).create(
        Box(box_id="b1", listed=[Inner()], plain=Plain(sizes=[1]), root=Sizes([1]))
    )
    box.listed[0].sizes.append("secret")
    box.plain.sizes += [2, 3]
    box.root.root += [2, 3]
    with pytest.raises(dynamoxy.ValidationError) as caught:
        await box.save()
    assert {error.path: error.message for error in caught.value.errors} == {
        "listed": "holds an invalid value: sizes: cannot decode a list as list[int]",
        "plain": "holds an invalid value: Plain: sizes: List should have at most 2 items after validation, not 3",
        "root": "holds an invalid value: Sizes: __model__: List should have at most 2 items after validation, not 3",
    }


async def test_updates_refuse_documents_changed_in_place(client: dynamoxy.Client) -> None:
    await client.create_tables(Box)
    boxes = client.model(Box)
    await boxes.create(Box(box_id="b1", listed=[Inner()], many={"a": [Inner()]}))
    inner: Any = Inner()
    inner.sizes.append("secret")
    plain = Plain(sizes=[1])
    plain.sizes += [2, 3]
    actions = [
        Box.inner.set(inner),
        Box.inner.set_if_not_exists(inner),
        Box.plain.set(plain),
        Box.listed.append([inner]),
        Box.listed.append_or_create([inner]),
        Box.listed.prepend([inner]),
        Box.listed[0].set(inner),
        Box.many["a"].set([inner]),
        Box.many["a"][0].set(inner),
    ]
    before = await boxes.table.get({"box_id": "b1"}, consistent=True)
    for action in actions:

        async def commit(action: Any = action) -> None:
            async with client.transaction() as tx:
                tx.update(Box.box_id.eq("b1"), action)

        for call in (lambda action=action: boxes.update(Box.box_id.eq("b1"), action), commit):
            with pytest.raises(dynamoxy.ValidationError, match=r"^Box\.\w+: holds an invalid value") as caught:
                await call()
            assert "secret" not in str(caught.value)
            assert [error.path for error in caught.value.errors] == [action.path.elements[0]]
    assert await boxes.table.get({"box_id": "b1"}, consistent=True) == before
    updated = await boxes.update(Box.box_id.eq("b1"), Box.listed.append([Inner(sizes=[4])]))
    assert updated.listed[1].sizes == [4]

    box: Any = Box(box_id="b2")
    box.inner.sizes.append("secret")
    with pytest.raises(dynamoxy.ValidationError, match=r"^Box\.inner: holds an invalid value"):
        await boxes.update(box, Box.listed.set([]), upsert=True)
    assert await boxes.table.get({"box_id": "b2"}, consistent=True) is None


class Count(RootModel[Annotated[int, Field(ge=0)]]):
    pass


class Pair(RootModel[Annotated[list[str], Field(min_length=2)]]):
    pass


class Tally(Model, table="tallies-416"):
    tally_id: Attr[str] = partition_key()
    count: Attr[Count] = field(default=Count(0))
    names: Attr[Pair | None] = field(default=None)


async def test_parts_of_a_root_model_are_not_checked_as_whole_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Tally)
    tallies = client.model(Tally)
    tally = await tallies.create(Tally(tally_id="t1", count=Count(5)))
    typed: Any = Tally
    await tally.decrement(typed.count)
    await tally.update(typed.names.append_or_create(["a", "b"]))
    await tally.update(typed.names.append(["c", "d"]))
    assert (tally.count.root, tally.names) == (4, Pair(["a", "b", "c", "d"]))
    await tally.update(dynamoxy.F("count").add(-1))  # an amount is not held to the rules of the sum
    assert tally.count.root == 3
    # Neither is one appended through an untyped path, where the list it is a part of has two (#422).
    await tally.update(dynamoxy.F("names").append(["e"]))
    await tally.update(dynamoxy.F("names").prepend(["z"]))
    assert tally.names == Pair(["z", "a", "b", "c", "d", "e"])
    with pytest.raises(dynamoxy.ValidationError, match=r"^Tally\.names: holds an invalid value"):
        await tally.update(dynamoxy.F("names").append([1]))
    with pytest.raises(dynamoxy.ValidationError, match=r"^Tally\.names: holds an invalid value"):
        await tally.update(dynamoxy.F("names").set(["e"]))


class Marks(RootModel[Annotated[list[str], Field(min_length=2)]]):
    model_config = ConfigDict(str_max_length=3)

    @field_validator("root")
    @classmethod
    def filled(cls, marks: list[str]) -> list[str]:
        if not all(marks):
            raise ValueError("a mark is empty")
        if len({*marks}) < len(marks):
            raise ValueError("a mark is there twice")
        return marks


class Marked(Model, table="marked-422"):
    marked_id: Attr[str] = partition_key()
    marks: Attr[Marks] = field(default_factory=lambda: Marks(["a", "b"]))


async def test_an_untyped_append_keeps_the_rules_of_the_model(client: dynamoxy.Client) -> None:
    """Its validators and configuration, also for a part shorter than a whole list may be."""
    await client.create_tables(Marked)
    marked = await client.model(Marked).create(Marked(marked_id="1"))
    for bad in (["long"], [""], ["c", ""], ["c", "long"], ["c", "c"]):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Marked\.marks: holds an invalid value"):
            await marked.update(dynamoxy.F("marks").append(bad))
    await marked.update(dynamoxy.F("marks").append(["c"]))
    assert marked.marks == Marks(["a", "b", "c"])


class Nums(RootModel[list[Annotated[int, Field(ge=0)]]]):
    pass


class Series(Model, table="series-416"):
    series_id: Attr[str] = partition_key()
    nums: Attr[Nums] = field(default_factory=lambda: Nums([]))


async def test_a_root_model_changed_in_place_is_not_appended(client: dynamoxy.Client) -> None:
    await client.create_tables(Series)
    series = await client.model(Series).create(Series(series_id="s1", nums=Nums([1])))
    more = Nums([2])
    more.root.append(-1)
    for action in (Series.nums.append(more), Series.nums.prepend(more), Series.nums.append_or_create(more)):
        with pytest.raises(dynamoxy.ValidationError, match=r"^Series\.nums: holds an invalid value"):
            await series.update(action)
    await series.update(Series.nums.append(Nums([3])))
    assert series.nums == Nums([1, 3])
