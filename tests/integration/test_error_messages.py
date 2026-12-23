"""Error messages leave out keys and stored values, which may be personal data, on every backend.

The errors keep them as attributes (``.key``, ``.value``, ``.item``, ``FieldError.value``), and
``repr()`` of their field errors leaves the values out too.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Annotated, Literal

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, field, partition_key
from dynamoxy._pydantic import _without_inputs
from tests.models import Event, User

# A key and a unique value that look like personal data.
PERSON = "ada.lovelace@example.com"
EMAIL = "ada@private.example.com"


class Wallet(Model, table="wallets"):
    """A model whose key is personal data, with a value that decodes only from a number."""

    owner: Attr[str] = partition_key()
    balance: Attr[Decimal] = field(default=Decimal(0))


def assert_private(error: BaseException, *values: str) -> None:
    """``values`` are in neither the message of ``error`` nor the repr of its field errors."""
    shown = f"{error} {getattr(error, 'errors', ())!r}"
    for value in values:
        assert value not in shown, f"{type(error).__name__} shows {value!r}: {shown}"


@pytest.fixture
async def users(client: dynamoxy.Client) -> dynamoxy.Repository[User]:
    await client.create_tables(User, Wallet)
    return client.model(User)


def make_user(user_id: str = PERSON, email: str = EMAIL) -> User:
    return User(user_id=user_id, email=email, name="Ada")


async def test_missing_items(users: dynamoxy.Repository[User]) -> None:
    with pytest.raises(dynamoxy.ItemNotFoundError) as caught:
        await users.get_or_raise(User.user_id.eq(PERSON))
    assert_private(caught.value, PERSON)
    assert caught.value.key == {"user_id": PERSON}
    assert "(see .key)" in str(caught.value)

    with pytest.raises(dynamoxy.ItemNotFoundError) as caught:
        await users.update({"user_id": PERSON}, User.name.set("Ada"))
    assert_private(caught.value, PERSON)
    assert caught.value.key == {"user_id": PERSON}

    user = await users.create(make_user())
    await users.delete(PERSON)
    with pytest.raises(dynamoxy.ItemNotFoundError) as caught:
        await users.refresh(user)
    assert_private(caught.value, PERSON)


async def test_conflicts(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    with pytest.raises(dynamoxy.ItemAlreadyExistsError) as caught:
        await users.create(make_user(email="other@example.com"))
    assert_private(caught.value, PERSON, EMAIL)
    assert caught.value.key == {"user_id": PERSON}
    assert caught.value.item is not None
    assert caught.value.item["email"] == EMAIL

    stale = await users.get_or_raise(User.user_id.eq(PERSON))
    await users.save(user)
    stale.name = "Augusta"
    with pytest.raises(dynamoxy.VersionConflictError) as conflict:
        await users.save(stale)
    assert_private(conflict.value, PERSON, EMAIL)
    assert conflict.value.key == {"user_id": PERSON}
    assert f"stored version {user.version}, expected version {stale.version}" in str(conflict.value)

    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as failed:
        await users.save(user, condition=User.name == "Augusta")
    assert type(failed.value) is dynamoxy.ConditionalCheckFailedError
    assert_private(failed.value, PERSON, EMAIL)
    assert failed.value.key == {"user_id": PERSON}


async def test_unique_values(users: dynamoxy.Repository[User]) -> None:
    await users.create(make_user())
    with pytest.raises(dynamoxy.UniqueConstraintError) as caught:
        await users.create(make_user(user_id="u2"))
    assert_private(caught.value, EMAIL)
    assert (caught.value.field, caught.value.value) == ("email", EMAIL)
    assert "(see .value)" in str(caught.value)


async def test_changed_keys(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user())
    user.user_id = "someone.else@example.com"
    with pytest.raises(ValueError, match="the key of this instance changed") as caught:
        await users.save(user)
    assert_private(caught.value, PERSON, "someone.else@example.com")


async def test_stored_items_that_do_not_decode(client: dynamoxy.Client, users: dynamoxy.Repository[User]) -> None:
    wallets = client.model(Wallet)
    await wallets.table.put({"owner": PERSON, "balance": "secret-balance"})  # another writer
    with pytest.raises(dynamoxy.ItemDecodeError) as caught:
        await wallets.get(Wallet.owner.eq(PERSON))
    assert_private(caught.value, PERSON, "secret-balance")
    assert caught.value.key == {"owner": PERSON}
    assert [(problem.path, problem.value) for problem in caught.value.errors] == [("balance", "secret-balance")]


async def test_refused_ranges_leave_out_their_bounds(client: dynamoxy.Client) -> None:
    # An API's ?from=...&to=... reaches between(); DynamoDB quotes both bounds when the lower one
    # is greater, and the message ends up in logs and span statuses. Model queries and filters
    # refuse such bounds before the request, without them.
    await client.create_tables(Event)
    events = client.model(Event)
    await events.create(Event(stream="s", seq=1, kind="k"))
    query = events.query(Event.stream.eq("s"))
    for build in (
        lambda: query.where(Event.seq.between(99_999_001, 99_999_000)),
        lambda: query.filter(Event.kind.between(EMAIL, PERSON)),
        lambda: events.scan().filter(Event.kind.between(EMAIL, PERSON)),
    ):
        with pytest.raises(dynamoxy.ValidationError, match="lower bound greater than its upper bound") as caught:
            build()
        assert_private(caught.value, PERSON, EMAIL, "99999001", "99999000")
    # A key condition written out for a table reaches DynamoDB, whose message dynamoxy cleans.
    with pytest.raises(dynamoxy.ValidationError, match="BETWEEN") as caught:
        await events.table.query(F("stream") == "s", F("seq").between(99_999_001, 99_999_000)).all()
    assert_private(caught.value, "99999001", "99999000")


class Scores(Model, table="scores-303"):
    """Maps keyed by personal data (#303)."""

    board: Attr[str] = partition_key()
    points: Attr[dict[str, int]] = field(default_factory=dict)
    raw: Attr[dynamoxy.JsonValue] = field(default=None)


class PydanticScores(dynamoxy.PydanticModel, table="pydantic-scores-303"):
    board: Annotated[str, dynamoxy.PartitionKey()]
    points: dict[str, Annotated[int, pydantic.Field(gt=0)]] = pydantic.Field(default_factory=dict)
    nested: list[dict[str, Annotated[int, pydantic.Field(gt=0)]]] = pydantic.Field(default_factory=list)


class PointsRoot(pydantic.RootModel[dict[str, int]]):
    pass


async def test_messages_name_map_members_by_position_not_by_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Scores)
    # Python's codecs: the member's position, and the map in FieldError.value.
    with pytest.raises(dynamoxy.ValidationError, match=r"points: \.<key 1>: expected int, got str") as caught:
        Scores(board="b", points={"bob@example.com": 1, PERSON: "x"})  # type: ignore[dict-item]
    assert_private(caught.value, PERSON, "bob@example.com")
    assert PERSON in caught.value.errors[0].value
    with pytest.raises(dynamoxy.ValidationError, match=r"raw: \.<key 0>\[0\]\.<key 0>: DynamoDB numbers") as caught:
        Scores(board="b", raw={PERSON: [{EMAIL: math.nan}]})
    assert_private(caught.value, PERSON, EMAIL)
    # The core's conversions: attribute names of items are shown, keys of maps inside them are not.
    table = client.model(Scores).table
    for call, match in (
        (lambda: table.put({"board": "b", "points": {PERSON: Decimal("1e999")}}), r"points\.<key 0>: "),
        (lambda: table.put({"board": "b", "m": {"x": [{PERSON: math.nan}]}}), r"m\.<key 0>\[0\]\.<key 0>: "),
        (
            lambda: table.update({"board": "b"}, F("m").set({EMAIL: {PERSON: math.inf}})),
            r"\.<key 0>\.<key 0>: DynamoDB numbers",
        ),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=match) as caught:
            await call()
        assert_private(caught.value, PERSON, EMAIL)
    with pytest.raises(dynamoxy.ValidationError, match=r"^value\.<key 0>: ") as caught:
        dynamoxy._core.value_to_wire({PERSON: Decimal("1e999")})
    assert_private(caught.value, PERSON)
    assert await table.scan().all() == []
    # Paths into a map that update methods take: the member is <key>, not the key.
    stored = await Scores.create(client, board="b", points={PERSON: 1})
    with pytest.raises(dynamoxy.ValidationError, match=r"Scores\.points\.<key>: ") as caught:
        await stored.increment(Scores.points[PERSON], "x")  # type: ignore[arg-type]
    assert_private(caught.value, PERSON)
    assert caught.value.errors[0].path == "points.<key>"
    with pytest.raises(ValueError, match=r"overlapping paths: points and points\.<key>;") as overlapping:
        await stored.update(Scores.points.set({}), Scores.points[PERSON].increment(1))
    assert PERSON not in str(overlapping.value)
    with pytest.raises(ValueError, match=r"not paths into them \(points\.<key>\)") as projected:
        client.model(Scores).scan().project(Scores.points[PERSON], as_model=True)
    assert PERSON not in str(projected.value)


class Address(dynamoxy.Document):
    city: Attr[str]
    tags: Attr[dict[str, str]] = field(default_factory=dict)


class Person(Model, table="people-303"):
    person_id: Attr[str] = partition_key()
    address: Attr[Address | None] = field(default=None)
    notes: Attr[dict[str, Address]] = field(default_factory=dict)
    addresses: Attr[list[Address]] = field(default_factory=list)


def test_paths_show_the_fields_of_documents_and_hide_the_keys_of_maps() -> None:
    assert Person.address["city"].shown() == "address.city"
    assert Person.address["tags"][PERSON].shown() == "address.tags.<key>"
    assert Person.notes[PERSON]["city"].shown() == "notes.<key>.city", "a document's field below a map key"
    assert Person.notes[PERSON]["tags"][EMAIL].shown() == "notes.<key>.tags.<key>"
    assert F("address")["city"].shown() == "address.<key>", "a path without a codec knows no fields"
    assert F("items")[2].shown() == "items[2]"
    assert Person.addresses[0]["city"].shown() == "addresses[0].city", "documents in lists keep their fields"
    assert Person.address[PERSON].shown() == "address.<key>", "a key the document does not declare is data"
    assert Person.address[PERSON]["x"].shown() == "address.<key>.<key>"


async def test_update_errors_leave_out_keys_a_document_does_not_declare() -> None:
    client = dynamoxy.testing.memory_client(tables=(Person,))
    person = await Person.create(client, person_id="p", address=Address(city="Oslo"))
    with pytest.raises(dynamoxy.ValidationError, match=r"^Person\.address\.<key>: ") as caught:
        await person.increment(Person.address[PERSON], "x")  # type: ignore[arg-type]
    assert_private(caught.value, PERSON)
    assert caught.value.errors[0].path == "address.<key>"
    with pytest.raises(ValueError, match=r"overlapping paths: address and address\.city;"):
        dynamoxy.expressions.ExpressionBuilder().update([Person.address.set(None), Person.address["city"].set("Oslo")])


async def test_pydantic_messages_leave_map_keys_out(client: dynamoxy.Client) -> None:
    await client.create_tables(PydanticScores)
    scores = client.model(PydanticScores)
    stored = await scores.put(PydanticScores(board="b"))
    # Values given outside an instance (update actions) and items pydantic refuses to load.
    with pytest.raises(dynamoxy.ValidationError, match=r"points: \.<key>: Input should be greater than 0") as caught:
        await scores.update(stored, F("points").set({PERSON: -1}))
    assert_private(caught.value, PERSON)
    await scores.table.put({"board": "c", "nested": [{PERSON: -1}]})
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"nested\[0\]\.<key>: Input should be greater") as caught:
        await scores.get(dynamoxy.attr(PydanticScores.board).eq("c"))
    assert_private(caught.value, PERSON)
    # A RootModel document locates its problems in the root value.
    codec = dynamoxy.codecs.resolve_codec(PointsRoot)
    with pytest.raises(ValueError, match=r"^PointsRoot: \.<key>: Input should be") as refused:
        codec.validate({PERSON: "x"})
    assert PERSON not in str(refused.value)


class Labelled(dynamoxy.PydanticModel, table="labelled-303"):
    """Fields pydantic reads under a validation alias (``_input_keys``)."""

    labelled_id: Annotated[str, dynamoxy.PartitionKey()]
    name: dict[str, Annotated[int, pydantic.Field(gt=0)]] = pydantic.Field(
        default_factory=dict, validation_alias=pydantic.AliasChoices("label", "name")
    )


async def test_pydantic_messages_name_fields_read_under_a_validation_alias(client: dynamoxy.Client) -> None:
    await client.create_tables(Labelled)
    labelled = client.model(Labelled)
    await labelled.table.put({"labelled_id": "l1", "name": {PERSON: -1}})
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"label\.<key>: Input should be greater") as caught:
        await labelled.get(dynamoxy.attr(Labelled.labelled_id).eq("l1"))
    assert_private(caught.value, PERSON)


class Cat(pydantic.BaseModel):
    kind: Literal["cat"] = "cat"
    lives: Annotated[int, pydantic.Field(gt=0)] = 9


class Dog(pydantic.BaseModel):
    kind: Literal["dog"] = "dog"
    good: bool


class Pets(dynamoxy.PydanticModel, table="pets-303"):
    pet_id: Annotated[str, dynamoxy.PartitionKey()]
    pet: Cat | Dog | None = None
    tagged: Annotated[Cat | Dog, pydantic.Field(discriminator="kind")] | None = None
    pair: tuple[Cat, int] | None = None
    by_owner: dict[str, Cat] = pydantic.Field(default_factory=dict)


def test_pydantic_locations_follow_unions_and_tuples() -> None:
    # Union tags (a class name, a discriminator's value) and tuple positions are schema, not data.
    for data, expected in (
        ({"pet": {"lives": -1}}, "pet.Cat.lives: Input should be greater than 0; pet.Dog.good: Field required"),
        ({"tagged": {"kind": "cat", "lives": -1}}, "tagged.cat.lives: Input should be greater than 0"),
        ({"pair": [{"lives": -1}, 1]}, "pair[0].lives: Input should be greater than 0"),
        ({"by_owner": {PERSON: {"lives": -1}}}, "by_owner.<key>.lives: Input should be greater than 0"),
    ):
        with pytest.raises(pydantic.ValidationError) as caught:
            Pets.model_validate({"pet_id": "p", **data})
        assert str(_without_inputs(caught.value, Pets)) == f"Pets: {expected}"
