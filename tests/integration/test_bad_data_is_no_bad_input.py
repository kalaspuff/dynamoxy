"""A stored item that does not decode is never a ``ValidationError``, and a caller's value always is (ADR 0052).

Web handlers answer a ``ValidationError`` with a 400 or 422. Bad data in the table must reach monitoring
as a server error whichever call met it, and a bad value of the caller's must not.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Annotated, Any, cast

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Document, GlobalIndex, Model, Projection, PydanticModel, field, partition_key
from dynamoxy.codecs import UseCodec

type Call = Callable[[dynamoxy.Repository[Any]], Awaitable[Any]]


class ColorCodec(dynamoxy.Codec[str]):
    """An application's codec that refuses values with dynamoxy's own error."""

    def validate(self, value: Any) -> str:
        if value not in ("red", "blue"):
            raise dynamoxy.ValidationError("is no color")
        return cast("str", value)

    def encode(self, value: str) -> Any:
        return value

    def decode(self, value: Any) -> str:
        return self.validate(value)


class Card(Model, table="bad-data-cards", entity="Card"):
    card_id: Attr[str] = partition_key()
    board: Attr[str] = field(default="b")
    points: Attr[int] = field(default=0)
    color: Attr[Annotated[str, UseCodec(ColorCodec())]] = field(default="red")

    by_board = GlobalIndex(partition_key=board, projection=Projection.keys_only())


class Range(PydanticModel, table="bad-data-ranges"):
    range_id: Annotated[str, dynamoxy.PartitionKey()]
    start: int = 0
    end: int = 9

    @pydantic.model_validator(mode="after")
    def ordered(self) -> Range:
        if self.end < self.start:
            raise ValueError("ends before it starts")
        return self


async def answer(call: Awaitable[Any]) -> int:
    """A web handler as people write it: the status of a request that makes ``call``."""
    try:
        await call
    except dynamoxy.ValidationError:
        return 400
    except dynamoxy.DynamoxyError:
        return 500
    return 200


async def in_transaction(cards: dynamoxy.Repository[Any]) -> None:
    async with cards.client.transaction() as tx:
        tx.update(Card.card_id.eq("c1"), Card.board.set("b"))


READS: dict[str, Call] = {
    "get": lambda cards: cards.get(Card.card_id.eq("c1")),
    "get_or_raise": lambda cards: cards.get_or_raise(Card.card_id.eq("c1")),
    "batch_get": lambda cards: cards.batch_get([Card.card_id.eq("c1")]),
    "query": lambda cards: cards.query(Card.card_id.eq("c1")).all(),
    "page": lambda cards: cards.query(Card.card_id.eq("c1")).page(),
    "scan": lambda cards: cards.scan().all(),
    "parallel scan": lambda cards: cards.scan().segments(2).all(),
    "hydrate": lambda cards: cards.query(Card.board.eq("b"), index=Card.by_board).hydrate().all(),
    "transact_get": lambda cards: cards.client.transact_get(dynamoxy.Get(Card, Card.card_id.eq("c1"))),
    "collection": lambda cards: cards.client.collection(Card).query(Card.card_id.eq("c1")).all(),
    "rewrite": lambda cards: cards.rewrite(lambda card: card),
}
WRITES: dict[str, Call] = {
    "update": lambda cards: cards.update(Card.card_id.eq("c1"), Card.board.set("b")),
    "patch": lambda cards: cards.patch(Card.card_id.eq("c1"), {"board": "b"}, fields=dynamoxy.ALL_FIELDS),
    "delete": lambda cards: cards.delete(Card.card_id.eq("c1")),
}


@pytest.fixture
async def cards(client: dynamoxy.Client) -> dynamoxy.Repository[Card]:
    await client.create_tables(Card, Range)
    return client.model(Card)


@pytest.mark.parametrize("bad", [{"points": "secret-value"}, {"color": "secret-value"}], ids=["type", "codec"])
async def test_stored_items_that_do_not_decode_are_no_validation_errors(
    cards: dynamoxy.Repository[Card], bad: dict[str, Any]
) -> None:
    await cards.table.put({"card_id": "c1", "_type": "Card", "board": "b", **bad})
    for name, call in (READS | WRITES).items():
        with pytest.raises(dynamoxy.ItemDecodeError) as caught:
            await call(cards)
        error = caught.value
        assert not isinstance(error, dynamoxy.ValidationError), name
        assert error.key == {"card_id": "c1"}, name
        assert [(problem.path, problem.value) for problem in error.errors] == list(bad.items()), name
        assert "secret-value" not in str(error), name
        assert ("was applied" in str(error)) == (name in WRITES), name
        if name == "delete":
            assert await cards.table.get({"card_id": "c1"}) is None  # it was applied (ADR 0015)
            await cards.table.put({"card_id": "c1", "_type": "Card", "board": "b", **bad})
        assert await answer(call(cards)) == 500, name
        await cards.table.put({"card_id": "c1", "_type": "Card", "board": "b", **bad})
    # A transaction's updates by key read nothing back: it is applied, and there is nothing to decode.
    await in_transaction(cards)


async def test_instances_read_back_by_a_transaction_say_what_does_not_decode(client: dynamoxy.Client) -> None:
    await client.create_tables(Card)
    cards = client.model(Card)
    card = await cards.create(Card(card_id="c1"))
    await cards.table.update({"card_id": "c1"}, dynamoxy.F("points").set("many"))
    with pytest.raises(dynamoxy.ItemDecodeError) as caught:
        async with client.transaction() as tx:
            tx.update(card, Card.board.set("moved"))
    assert not isinstance(caught.value, dynamoxy.ValidationError)
    assert (await cards.table.get({"card_id": "c1"}) or {})["board"] == "moved"


class Numbers(Document):
    items: Attr[list[int]] = field(default_factory=list)


class Zip(pydantic.BaseModel):
    code: str = "1"

    @pydantic.field_validator("code")
    @classmethod
    def known(cls, value: str) -> str:
        if value == "0":
            raise ValueError("is no zip code")
        return value


class Parcel(Model, table="bad-data-parcels"):
    parcel_id: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    numbers: Attr[Numbers] = field(default_factory=Numbers)
    zip: Attr[Zip] = field(default_factory=Zip)
    label: Attr[str] = field(template="N#{count}")


async def test_values_of_the_caller_that_do_not_read_back_are_validation_errors(client: dynamoxy.Client) -> None:
    # The write is planned with what the values read back as: that is no stored item.
    await client.create_tables(Parcel)
    parcels = client.model(Parcel)
    await parcels.create(Parcel(parcel_id="p1"))
    before = await parcels.table.get({"parcel_id": "p1"})
    numbers = Numbers(items=[1])
    numbers.items.append(cast("int", "x"))
    zip_code = Zip()
    zip_code.code = "0"
    key = Parcel.parcel_id.eq("p1")

    async def transact() -> None:
        async with client.transaction() as tx:
            tx.update(key, Parcel.numbers.set(numbers))

    calls: dict[str, tuple[Callable[[], Awaitable[Any]], str]] = {
        "set": (lambda: parcels.update(key, Parcel.numbers.set(numbers)), "Parcel.numbers: holds an invalid value"),
        "default": (
            lambda: parcels.update(key, Parcel.numbers.set_if_not_exists(numbers)),
            "Parcel.numbers: holds an invalid value",
        ),
        "pydantic": (lambda: parcels.update(key, Parcel.zip.set(zip_code)), "Parcel.zip: holds an invalid value"),
        "transaction": (transact, "Parcel.numbers: holds an invalid value"),
        # `label` is rendered from what the update makes of the item: all of it is evaluated.
        "evaluated": (
            lambda: parcels.update(key, Parcel.count.add(1), Parcel.zip["code"].set("0")),
            "Parcel.zip: holds an invalid value",
        ),
    }
    for name, (call, message) in calls.items():
        with pytest.raises(dynamoxy.ValidationError) as caught:
            await call()
        assert str(caught.value).startswith(message), name
        assert "stored" not in str(caught.value), name
        assert [problem.path for problem in caught.value.errors] == [message.split(":")[0].split(".")[1]], name
    assert await parcels.table.get({"parcel_id": "p1"}) == before

    # The same update of an item that is wrong as stored.
    await parcels.table.update({"parcel_id": "p1"}, dynamoxy.F("zip").set({"code": "0"}))
    with pytest.raises(dynamoxy.ItemDecodeError):
        await parcels.update(key, Parcel.count.add(1), Parcel.numbers["items"].set([1]))


class Tint(Model, table="bad-data-tints"):
    tint_id: Attr[str] = partition_key()
    count: Attr[int] = field(default=0)
    size: Attr[str] = field(default="s")
    color: Attr[Annotated[str, UseCodec(ColorCodec())]] = field(default="red")
    label: Attr[str] = field(template="N#{count}#{size}")


@pytest.mark.parametrize("bad", [{"size": 5}, {"color": "secret-value"}], ids=["type", "codec"])
async def test_updates_that_render_a_template_from_bad_stored_values_say_the_item_is_wrong(
    client: dynamoxy.Client, bad: dict[str, Any]
) -> None:
    # `label` is rendered from the item as read, before anything is written.
    await client.create_tables(Tint)
    tints = client.model(Tint)
    key = Tint.tint_id.eq("t1")
    item = {"tint_id": "t1", "count": 1, "size": "s", "color": "red", "label": "N#1#s", **bad}
    await tints.table.put(item)

    async def transact() -> None:
        async with client.transaction() as tx:
            tx.update(key, Tint.count.set(2))

    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "set": lambda: tints.update(key, Tint.count.set(2)),
        "add": lambda: tints.update(key, Tint.count.add(1)),
        "transaction": transact,
        "patch": lambda: tints.patch(key, {"count": 2}, fields=dynamoxy.ALL_FIELDS),
    }
    for name, call in calls.items():
        with pytest.raises(dynamoxy.ItemDecodeError) as caught:
            await call()
        assert caught.value.key == {"tint_id": "t1"}, name
        assert [(problem.path, problem.value) for problem in caught.value.errors] == list(bad.items()), name
        assert "secret-value" not in str(caught.value), name
        assert await tints.table.get({"tint_id": "t1"}) == item, name


@pytest.mark.parametrize("stored", ["secret-value", None], ids=["text", "null"])
async def test_computed_updates_of_a_bad_stored_value_say_the_item_is_wrong(
    client: dynamoxy.Client, stored: str | None
) -> None:
    # The actions cannot even be evaluated on what is stored.
    await client.create_tables(Parcel)
    parcels = client.model(Parcel)
    key = Parcel.parcel_id.eq("p1")
    updates: dict[str, list[dynamoxy.UpdateAction[Parcel]]] = {
        "count": [Parcel.count.add(1)],
        "zip": [Parcel.count.add(1), Parcel.zip["code"].set("2")],
    }
    for name, actions in updates.items():
        item = {"parcel_id": "p1", "count": 1, "numbers": {"items": []}, "zip": {"code": "1"}, name: stored}
        await parcels.table.put(item)
        with pytest.raises(dynamoxy.ItemDecodeError) as caught:
            await parcels.update(key, *actions)
        assert caught.value.key == {"parcel_id": "p1"}, name
        assert [(problem.path, problem.value) for problem in caught.value.errors] == [(name, stored)], name
        assert "secret-value" not in str(caught.value), name
        assert await parcels.table.get({"parcel_id": "p1"}) == item, name
    # An action that does not fit an item whose values are fine is the caller's mistake.
    await parcels.table.put({"parcel_id": "p1", "count": 1, "numbers": {"items": []}, "zip": {"code": "1"}})
    with pytest.raises(dynamoxy.ValidationError):
        await parcels.update(key, Parcel.count.add(1), Parcel.zip["missing"]["code"].set("2"))


async def test_a_stale_instance_that_no_longer_decodes_is_read_again_before_a_patch(
    cards: dynamoxy.Repository[Card],
) -> None:
    ranges = cards.client.model(Range)
    key = dynamoxy.attr(Range.range_id).eq("r1")
    # The instance holds an item that its model refuses: it was changed after validation, as by a rule
    # that is stricter now. The stored item was repaired since.
    loaded = await ranges.create(Range(range_id="r1"))
    held = ranges._stored(loaded)
    assert held is not None
    held["end"] = -1
    patched = await ranges.patch(loaded, {"end": 5}, fields=dynamoxy.ALL_FIELDS)
    assert (patched.start, patched.end) == (0, 5)
    # Stored as it is held, there is nothing to read again.
    await ranges.table.update({"range_id": "r1"}, dynamoxy.F("end").set(-1))
    with pytest.raises(dynamoxy.ItemDecodeError):
        await ranges.patch(key, {"start": 1}, fields=dynamoxy.ALL_FIELDS)


async def test_a_transform_that_meets_another_item_that_does_not_decode_fails_its_item_only(
    cards: dynamoxy.Repository[Card],
) -> None:
    await cards.create(Card(card_id="c1", board="missing"))
    await cards.create(Card(card_id="c2", board="fine"))
    ranges = cards.client.model(Range)
    await ranges.table.put({"range_id": "missing", "start": 5, "end": 1})
    await ranges.table.put({"range_id": "fine"})

    async def convert(card: Card) -> Card:
        card.points = (await ranges.get_or_raise(dynamoxy.attr(Range.range_id).eq(card.board))).end
        return card

    failed: list[tuple[type[Exception], str]] = []
    result = await cards.rewrite(convert, on_error=lambda error, card: failed.append((type(error), card.card_id)))
    assert (result.written, result.failed) == (1, 1)
    assert failed == [(dynamoxy.ItemDecodeError, "c1")]
