"""Pydantic models on every backend: equality, persistence state and existing models."""

from __future__ import annotations

import copy
import enum
import pickle
from datetime import UTC, datetime
from typing import Annotated, Any, ClassVar, Literal, cast

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key
from dynamoxy.codecs import DateTimeCodec, JsonCodec
from dynamoxy.schema import schema_of
from tests.models import Account, Contact, ContactRecord


async def test_loaded_models_compare_by_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    created = await accounts.create(Account(account_id="a1", owner="Ada", handle="ada"))
    loaded = await accounts.get_or_raise(dynamoxy.attr(Account.account_id).eq("a1"))
    assert loaded.is_loaded
    assert loaded == created
    version = created.version
    assert loaded == Account(account_id="a1", owner="Ada", handle="ada", version=version), "being loaded is not a value"
    assert loaded != Account(account_id="a1", owner="Bo", handle="ada", version=version)
    loaded.owner = "Bo"  # pydantic validates the assignment; the persistence state stays
    assert loaded.is_loaded
    assert set(loaded.model_dump()) == {"account_id", "owner", "handle", "balance", "version"}
    await accounts.save(loaded)  # optimistic locking still knows the stored version
    assert loaded.version not in (None, version)


async def test_existing_models_through_a_subclass(client: dynamoxy.Client) -> None:
    await client.create_tables(ContactRecord)
    contacts = client.model(ContactRecord)
    existing = Contact(contact_id="c1", email="ada@example.com", name="Ada")
    await contacts.create(ContactRecord.model_validate(existing.model_dump()))
    loaded = await contacts.get_or_raise(dynamoxy.attr(ContactRecord.contact_id).eq("c1"))
    assert isinstance(loaded, Contact)
    assert loaded == ContactRecord.model_validate(existing.model_dump())
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await contacts.create(ContactRecord(contact_id="c2", email="ada@example.com", name="Bo"))


async def test_model_copies_track_their_own_stored_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Account)
    accounts = client.model(Account)
    ada = await accounts.create(Account(account_id="a1", owner="Ada", handle="ada"))
    bob = ada.model_copy(update={"account_id": "a2", "owner": "Bob", "handle": "bob", "version": None})
    await accounts.create(bob)
    # The guard transition of `ada` uses what `ada` knows about its stored item, not `bob`'s.
    await accounts.update(ada, dynamoxy.attr(Account.handle).set("ada2"))
    assert (await accounts.get_or_raise(dynamoxy.attr(Account.account_id).eq("a1"))).handle == "ada2"
    await accounts.create(Account(account_id="a3", owner="Cy", handle="ada"))  # free again
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await accounts.create(Account(account_id="a4", owner="Di", handle="bob"))  # still taken


class SavedSearch(dynamoxy.PydanticModel, table="saved-searches"):
    """Fields that pydantic reads only under their alias (the model does not populate by name)."""

    search_id: Annotated[str, dynamoxy.PartitionKey()]
    # A name of the model API, kept in pydantic's input and output and in DynamoDB.
    search_query: Annotated[str, dynamoxy.AttributeName("query")] = pydantic.Field(default="", alias="query")
    owner_name: str = pydantic.Field(alias="owner")
    hits: int = 0

    by_owner = dynamoxy.GlobalIndex(partition_key="owner_name")


async def test_aliased_fields_read_back_their_stored_values(client: dynamoxy.Client) -> None:
    await client.create_tables(SavedSearch)
    searches = client.model(SavedSearch)
    await SavedSearch.create(client, search_id="s1", query="dynamodb", owner="ada")
    stored = await searches.table.get({"search_id": "s1"})
    assert stored is not None
    assert (stored["query"], stored["owner_name"]) == ("dynamodb", "ada")
    loaded = await searches.get_or_raise(dynamoxy.attr(SavedSearch.search_id).eq("s1"))
    assert (loaded.search_query, loaded.owner_name) == ("dynamodb", "ada")
    assert [
        found.search_query
        async for found in searches.query(dynamoxy.attr(SavedSearch.owner_name).eq("ada"), index="by_owner")
    ] == ["dynamodb"]
    loaded.hits = 1
    await loaded.save()  # writes back the stored value, not the default
    stored = await searches.table.get({"search_id": "s1"})
    assert stored is not None
    assert (stored["query"], stored["owner_name"], stored["hits"]) == ("dynamodb", "ada", 1)
    await loaded.increment(dynamoxy.attr(SavedSearch.hits))
    assert (loaded.search_query, loaded.hits) == ("dynamodb", 2)
    await loaded.refresh()
    assert loaded == SavedSearch(search_id="s1", query="dynamodb", owner="ada", hits=2)


class Reminder(dynamoxy.PydanticModel, table="reminders"):
    """Optional fields with a codec of their own (``UseCodec``) or a ``Literal`` of ``None``."""

    reminder_id: Annotated[str, dynamoxy.PartitionKey()]
    due: Annotated[datetime | None, dynamoxy.UseCodec(DateTimeCodec("iso_z"))] = None
    data: Annotated[dict[str, Any] | None, dynamoxy.UseCodec(JsonCodec())] = None
    state: Literal["on", "off", None] = None  # noqa: PYI061 - the spelling under test


async def test_fields_with_a_codec_of_their_own_may_be_optional(client: dynamoxy.Client) -> None:
    await client.create_tables(Reminder)
    created = await Reminder.create(client, reminder_id="r1")
    assert (created.due, created.data, created.state) == (None, None, None)
    moment = datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)
    await created.update(
        dynamoxy.attr(Reminder.due).set(moment),
        dynamoxy.attr(Reminder.data).set({"a": [1]}),
        dynamoxy.attr(Reminder.state).set("on"),
    )
    loaded = await Reminder.get(client, dynamoxy.attr(Reminder.reminder_id).eq("r1"), consistent=True)
    assert loaded is not None
    assert (loaded.due, loaded.data, loaded.state) == (moment, {"a": [1]}, "on")
    await loaded.update(dynamoxy.attr(Reminder.due).remove(), dynamoxy.attr(Reminder.data).set(None))
    loaded.state = None
    await loaded.save()
    stored = await client.table("reminders").get({"reminder_id": "r1"}, consistent=True)
    assert stored is not None
    assert not {"due", "data", "state"} & set(stored), "None is not stored"
    assert await Reminder.get(client, dynamoxy.attr(Reminder.reminder_id).eq("r1"), consistent=True) == loaded


class Counted(dynamoxy.PydanticModel, abstract=True):
    """Fields that the models below inherit: one with a default and one required."""

    views: int = 0
    title: str


class Article(Counted, table="pydantic-articles"):
    article_id: Annotated[str, dynamoxy.PartitionKey()]


class Story(Counted, table="pydantic-stories"):
    """Redeclares the inherited fields with defaults of its own (pydantic does not warn)."""

    story_id: Annotated[str, dynamoxy.PartitionKey()]
    views: int = 10
    title: str = "untitled"


async def test_subclasses_inherit_the_defaults_and_required_fields_of_their_base(client: dynamoxy.Client) -> None:
    assert Article.model_fields["views"].default == 0
    assert Article.model_fields["title"].is_required()
    with pytest.raises(pydantic.ValidationError, match="title"):
        Article.model_validate({"article_id": "a0"})
    assert Article(article_id="a0", title="Hi").to_item() == {"article_id": "a0", "views": 0, "title": "Hi"}
    await client.create_tables(Article, Story)
    article = await Article.create(client, article_id="a1", title="Hello")
    assert article.views == 0
    await article.increment(dynamoxy.attr(Article.views))
    await article.increment(dynamoxy.attr(Counted.views))
    assert (
        await client.model(Article).get_or_raise(dynamoxy.attr(Article.article_id).eq("a1"), consistent=True)
    ).views == 2
    # An item stored before the base class had the field reads its default.
    await client.table("pydantic-articles").put({"article_id": "a2", "title": "Old"})
    assert await Article.get(client, dynamoxy.attr(Article.article_id).eq("a2"), consistent=True) == Article(
        article_id="a2", title="Old"
    )
    story = await Story.create(client, story_id="s1")
    assert (story.views, story.title) == (10, "untitled")
    assert Counted.model_fields["views"].default == 0, "the base keeps its own defaults"
    found = (
        await Article.query(client, dynamoxy.attr(Article.article_id).eq("a1"))
        .filter(dynamoxy.attr(Article.views) == 2)
        .all()
    )
    assert [each.article_id for each in found] == ["a1"]


class Finish(enum.Enum):
    MATTE = "matte"
    GLOSS = "gloss"


class Paint(dynamoxy.PydanticModel, table="paints"):
    """Pydantic holds the values of enum members with ``use_enum_values=True``."""

    model_config = pydantic.ConfigDict(use_enum_values=True)

    paint_id: Annotated[str, dynamoxy.PartitionKey()]
    finish: Finish = Finish.MATTE
    finishes: list[Finish] = pydantic.Field(default_factory=list)
    gsi1pk: Annotated[str, dynamoxy.Template("FINISH#{finish}")] = ""

    by_finish = dynamoxy.GlobalIndex("gsi1", partition_key="gsi1pk")


async def test_models_may_use_enum_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Paint)
    paints = client.model(Paint)
    created = await paints.create(Paint(paint_id="p1", finish=Finish.GLOSS, finishes=[Finish.MATTE]))
    assert (created.finish, created.gsi1pk) == ("gloss", "FINISH#gloss")
    [stored] = await client.table("paints").scan().all()
    assert (stored["finish"], stored["finishes"]) == ("gloss", ["matte"])
    loaded = await paints.get_or_raise(dynamoxy.attr(Paint.paint_id).eq("p1"))
    assert (loaded.finish, loaded.finishes) == ("gloss", ["matte"])
    await paints.save(loaded)
    await paints.update(loaded, dynamoxy.attr(Paint.finishes).append([Finish.GLOSS]))
    assert (await paints.get_or_raise(dynamoxy.attr(Paint.paint_id).eq("p1"))).finishes == ["matte", "gloss"]
    assert [
        paint.paint_id
        for paint in await paints.query(dynamoxy.attr(Paint.finish).eq(Finish.GLOSS), index=Paint.by_finish).all()
    ] == ["p1"]
    assert await paints.scan().filter(dynamoxy.attr(Paint.finish) == Finish.GLOSS).count() == 1


class Shipment(dynamoxy.PydanticModel, table="shipments"):
    """Annotations that name classes declared below the model."""

    shipment_id: Annotated[str, dynamoxy.PartitionKey()]
    address: Destination | None = None
    stops: list[Destination] = pydantic.Field(default_factory=list)


class Destination(pydantic.BaseModel):
    city: str
    next: Destination | None = None


async def test_models_may_refer_to_classes_declared_later(client: dynamoxy.Client) -> None:
    await client.create_tables(Shipment)
    shipments = client.model(Shipment)
    nested = Destination(city="Oslo", next=Destination(city="Bergen"))
    await Shipment.create(client, shipment_id="s1", address=nested, stops=[Destination(city="Lund")])
    loaded = await shipments.get_or_raise(dynamoxy.attr(Shipment.shipment_id).eq("s1"))
    assert loaded.address == nested
    assert loaded.stops == [Destination(city="Lund")]


def test_unresolvable_annotations_name_the_missing_class() -> None:
    class Parcel(dynamoxy.PydanticModel, table="parcels"):
        parcel_id: Annotated[str, dynamoxy.PartitionKey()]
        sender: Nowhere | None = None  # noqa: F821  # pyrefly: ignore[unknown-name] - never declared

    with pytest.raises(TypeError, match=r"Parcel: the annotation 'Nowhere' is not defined"):
        dynamoxy.schema_of(Parcel)


class Labels(pydantic.RootModel[list[str]]):
    pass


class Dimensions(pydantic.RootModel[dict[str, int]]):
    pass


class Parcel(dynamoxy.PydanticModel, table="parcels"):
    """``RootModel`` fields, stored as their root values; a default factory that takes the data."""

    parcel_id: Annotated[str, dynamoxy.PartitionKey()]
    labels: Labels = pydantic.Field(default_factory=lambda: Labels([]))
    size: Dimensions | None = None
    slug: str = pydantic.Field(default_factory=lambda data: data["parcel_id"].lower())


async def test_root_model_fields_are_stored_as_their_root(client: dynamoxy.Client) -> None:
    await client.create_tables(Parcel)
    parcels = client.model(Parcel)
    await parcels.create(Parcel(parcel_id="P1", labels=Labels(["fragile"]), size=Dimensions({"width": 2})))
    [stored] = await client.table("parcels").scan().all()
    assert (stored["labels"], stored["size"]) == (["fragile"], {"width": 2})
    loaded = await parcels.get_or_raise(dynamoxy.attr(Parcel.parcel_id).eq("P1"))
    assert (loaded.labels, loaded.size) == (Labels(["fragile"]), Dimensions({"width": 2}))
    await parcels.update(loaded, dynamoxy.attr(Parcel.labels).append(Labels(["heavy"])))
    assert (await parcels.get_or_raise(dynamoxy.attr(Parcel.parcel_id).eq("P1"))).labels == Labels(["fragile", "heavy"])
    assert await parcels.scan().filter(dynamoxy.attr(Parcel.labels).contains("heavy")).count() == 1


async def test_default_factories_may_take_the_data(client: dynamoxy.Client) -> None:
    await client.create_tables(Parcel)
    parcels = client.model(Parcel)
    assert (await parcels.create(Parcel(parcel_id="P1"))).slug == "p1"
    await client.table("parcels").put({"parcel_id": "P2"})  # written without the attribute
    loaded = await parcels.get_or_raise(dynamoxy.attr(Parcel.parcel_id).eq("P2"))
    assert (loaded.slug, loaded.labels) == ("p2", Labels([]))
    await parcels.update(
        Parcel.key(dynamoxy.attr(Parcel.parcel_id).eq("P3")),
        dynamoxy.attr(Parcel.size).set(Dimensions({"width": 1})),
        upsert=True,
    )
    assert (await parcels.get_or_raise(dynamoxy.attr(Parcel.parcel_id).eq("P3"))).slug == "p3"


class Member(dynamoxy.PydanticModel, table="pydantic-members"):
    model_config = pydantic.ConfigDict(str_strip_whitespace=True)

    handle: Annotated[str, dynamoxy.PartitionKey(), pydantic.AfterValidator(str.lower)]
    email: Annotated[str, dynamoxy.Unique()]
    name: str = pydantic.Field(default="anonymous", min_length=3)
    visits: int = 0
    by_email = dynamoxy.GlobalIndex(partition_key="email")

    @pydantic.field_validator("email")
    @classmethod
    def lower_email(cls, value: str) -> str:
        return value.lower()

    @pydantic.field_validator("visits")
    @classmethod
    def at_most_name_length(cls, value: int, info: pydantic.ValidationInfo) -> int:
        # Reads another field: a single value has none (info.data is None), so it does not run there.
        if value > 100 * len(info.data["name"]):
            raise ValueError("too many visits")
        return value


async def test_values_given_outside_instances_run_the_fields_validators(client: dynamoxy.Client) -> None:
    # The key and index key values of lookups, and values update() sets, were checked against the
    # field's type only: normalized keys found nothing, and invalid values were written.
    await client.create_tables(Member)
    members = client.model(Member)
    created = await members.create(Member(handle="Ada", email="Ada@Example.com"))
    assert (created.handle, created.email) == ("ada", "ada@example.com")
    assert await members.get(dynamoxy.attr(Member.handle).eq(" Ada ")) == created
    assert await members.query(dynamoxy.attr(Member.email).eq("ADA@example.com"), index=Member.by_email).all() == [
        created
    ]
    assert Member.key(dynamoxy.attr(Member.handle).eq("ADA")) == {"handle": "ada"}

    with pytest.raises(dynamoxy.ValidationError, match=r"Member\.name: String should have at least 3 characters"):
        await members.update(Member.key(dynamoxy.attr(Member.handle).eq("ada")), dynamoxy.attr(Member.name).set("x"))
    updated = await members.update(
        Member.key(dynamoxy.attr(Member.handle).eq("ada")), dynamoxy.attr(Member.email).set(" B@Example.COM ")
    )
    assert updated.email == "b@example.com"
    assert (await members.table.get({"handle": "ada"}) or {})["email"] == "b@example.com"
    assert await members.query(dynamoxy.attr(Member.email).eq("B@EXAMPLE.com"), index=Member.by_email).all() == [
        updated
    ]
    # Validators that take a ValidationInfo run on instances only.
    assert (
        await members.update(Member.key(dynamoxy.attr(Member.handle).eq("ada")), dynamoxy.attr(Member.visits).set(5))
    ).visits == 5
    with pytest.raises(pydantic.ValidationError, match="too many visits"):
        Member(handle="b", email="b@b", name="abc", visits=301)


class Open(dynamoxy.PydanticModel, table="pydantic-open"):
    """A model that keeps input no field declares."""

    model_config = pydantic.ConfigDict(extra="allow")

    id: Annotated[str, dynamoxy.PartitionKey()]
    count: int = 0
    version: Annotated[str | None, dynamoxy.Version()] = None

    seen: ClassVar[list[tuple[bool, dict[str, Any] | None]]] = []

    @pydantic.model_validator(mode="after")
    def positive(self) -> Open:
        self.seen.append((self.is_loaded, dict(self.model_extra or {})))
        if self.count < 0:
            raise ValueError("must not be negative")
        return self


async def test_assignments_keep_a_loaded_model_with_extra_values_loaded(client: dynamoxy.Client) -> None:
    await client.create_tables(Open)
    opened = client.model(Open)
    await opened.create(Open(id="1"))
    item: Any = await opened.get_or_raise(dynamoxy.attr(Open.id).eq("1"))
    Open.seen.clear()
    item.count = 1
    assert Open.seen == [(True, {})], "validators see a loaded instance, and no extra value of dynamoxy's"
    item.color = "red"  # an extra value, declared by no field
    with pytest.raises(pydantic.ValidationError, match="must not be negative"):
        item.count = -1
    item.count = 1  # pydantic keeps a value that a validator with mode="after" refused
    for copied in (item, copy.copy(item), copy.deepcopy(item), item.model_copy(), item.__replace__(count=1)):
        assert copied.is_loaded
        assert copied.model_extra == {"color": "red"}
        assert copied.model_dump(exclude={"version"}) == {"id": "1", "count": 1, "color": "red"}
    await item.save()  # checks the version it was loaded with, and writes to its repository
    assert (await opened.get_or_raise(dynamoxy.attr(Open.id).eq("1"), consistent=True)).count == 1
    with pytest.raises(AttributeError):
        _ = cast("Any", Open(id="3")).__dynamoxy_state__
    new: Any = Open(id="2")
    new.color = "red"
    assert not new.is_loaded
    assert new.model_extra == {"color": "red"}


class OpenPart(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="allow", validate_assignment=True)

    size: int


class Whole(dynamoxy.PydanticModel, table="pydantic-whole"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    part: OpenPart


async def test_assignments_in_a_nested_model_keep_its_undeclared_members(client: dynamoxy.Client) -> None:
    await client.create_tables(Whole)
    wholes = client.model(Whole)
    await wholes.table.put({"id": "1", "part": {"size": 1, "newer": "kept"}})
    whole = await wholes.get_or_raise(dynamoxy.attr(Whole.id).eq("1"), consistent=True)
    whole.part.size = 2
    await whole.save()
    item = await wholes.table.get({"id": "1"}, consistent=True)
    assert item is not None
    assert item["part"] == {"size": 2, "newer": "kept"}
    for copied in (copy.copy(whole), copy.deepcopy(whole), whole.model_copy(deep=True)):
        assert copied.to_item()["part"] == {"size": 2, "newer": "kept"}


class Room(dynamoxy.Document):
    name: Attr[str]
    note: Attr[str | None] = field(default=None)
    tags: Attr[set[str]] = field(default_factory=set)


class PydanticRoom(pydantic.BaseModel):
    name: str
    note: str | None = None
    tags: set[str] = pydantic.Field(default_factory=set)


class Suite(PydanticRoom):
    floor: int = 1


class LargeRoom(Room):
    floor: Attr[int] = field(default=1)


class House(Model, table="nested-houses"):
    house_id: Attr[str] = partition_key()
    room: Attr[Room]
    other: Attr[PydanticRoom]


async def test_a_cleared_member_stays_cleared_beside_undeclared_ones(client: dynamoxy.Client) -> None:
    await client.create_tables(House)
    houses = client.model(House)
    stored = {"name": "a", "note": "old", "tags": {"x"}, "newer": "kept"}
    await houses.table.put({"house_id": "1", "room": stored, "other": stored})
    house = await houses.get_or_raise(House.house_id.eq("1"), consistent=True)
    for room in (house.room, house.other):
        room.note = None
        room.tags = set()
    await house.save()
    item = await houses.table.get({"house_id": "1"}, consistent=True)
    assert item is not None
    for name in ("room", "other"):
        assert {key: value for key, value in item[name].items() if value is not None} == {"name": "a", "newer": "kept"}
    read = await houses.get_or_raise(House.house_id.eq("1"), consistent=True)
    assert (read.room.note, read.room.tags, read.other.note, read.other.tags) == (None, set(), None, set())


async def test_nested_values_are_of_the_declared_class(client: dynamoxy.Client) -> None:
    await client.create_tables(House)
    room, other = Room(name="a"), PydanticRoom(name="b")
    # A pydantic subclass is stored as the declared class, as pydantic serializes it; a native one is refused.
    house = await client.model(House).create(House(house_id="1", room=room, other=Suite(name="b", floor=3)))
    item = await client.model(House).table.get({"house_id": "1"}, consistent=True)
    assert item is not None
    assert "floor" not in item["other"]
    assert (await client.model(House).get_or_raise(House.house_id.eq("1"), consistent=True)).other == other
    for wrong in (LargeRoom(name="a"), "a", ["name"], other):
        with pytest.raises(dynamoxy.ValidationError, match="room: expected Room"):
            House(house_id="2", room=wrong, other=other)  # type: ignore[arg-type]
        with pytest.raises(dynamoxy.ValidationError, match="room: expected Room"):
            house.room = wrong  # type: ignore[assignment]


@pytest.mark.parametrize("value", [{"note": "evil"}, "text", None])
async def test_input_is_not_taken_for_what_dynamoxy_keeps(client: dynamoxy.Client, value: Any) -> None:
    await client.create_tables(Whole, Open)
    part = {"size": 1, "__dynamoxy_undeclared__": value, "__dynamoxy_state__": value}
    whole = Whole.model_validate({"id": "2", "part": part})
    whole.part.size = 2
    await client.model(Whole).create(whole)
    item = await client.model(Whole).table.get({"id": "2"}, consistent=True)
    assert item is not None
    assert item["part"] == {"size": 2}
    opened = Open.model_validate({"id": "2", "__dynamoxy_state__": value})
    assert not opened.is_loaded
    assert opened.primary_key() == {"id": "2"}
    await client.model(Open).create(opened)
    opened.count = 1
    assert opened.is_loaded
    await opened.save()


class Forbidding(dynamoxy.PydanticModel, table="pydantic-always-forbid"):
    model_config = pydantic.ConfigDict(extra="forbid", revalidate_instances="always")

    id: Annotated[str, dynamoxy.PartitionKey()]
    secret: str = ""
    tags: list[str] = pydantic.Field(default_factory=list)
    version: Annotated[str | None, dynamoxy.Version()] = None
    _seen: int = pydantic.PrivateAttr(default=0)


class Allowing(Forbidding, table="pydantic-always-allow"):
    model_config = pydantic.ConfigDict(extra="allow", revalidate_instances="always")


@pytest.mark.parametrize("model", [Forbidding, Allowing])
async def test_instances_validated_again_show_nothing_of_the_stored_item(
    client: dynamoxy.Client, model: type[Forbidding]
) -> None:
    await client.create_tables(model)
    items = client.model(model)
    loaded = await items.create(model(id="1", secret="stored"))
    loaded.secret = "changed"
    plain = loaded.model_dump()
    assert set(plain) == {"id", "secret", "tags", "version"}
    holder: Any = pydantic.create_model("Holder", item=(model, ...))
    for again in (model.model_validate(loaded), holder(item=loaded).item):
        assert again.model_dump() == plain
        assert not again.is_loaded, "validated as input: a new instance"
    assert "stored" not in repr(vars(loaded)) + repr(loaded) + loaded.model_dump_json()
    loaded.__dict__["id"] = 5
    with pytest.raises(pydantic.ValidationError) as caught:
        model.model_validate(loaded)
    assert "stored" not in str(caught.value)


@pytest.mark.parametrize("model", [Forbidding, Allowing])
async def test_every_kind_of_copy_keeps_a_state_of_its_own(client: dynamoxy.Client, model: type[Forbidding]) -> None:
    await client.create_tables(model)
    items = client.model(model)
    state: Any = schema_of(model).state
    loaded = await items.create(model(id="1", secret="a", tags=["x"]))
    loaded._seen = 3
    bound: list[Any] = [
        copy.copy(loaded),
        copy.deepcopy(loaded),
        copy.deepcopy([loaded, loaded])[1],
        loaded.__deepcopy__(),
        loaded.model_copy(),
        loaded.model_copy(deep=True),
        loaded.model_copy(update={"secret": "a"}),
        loaded.__replace__(secret="a"),
    ]
    pickled = [pickle.loads(pickle.dumps(loaded, protocol)) for protocol in range(2, pickle.HIGHEST_PROTOCOL + 1)]
    for one in bound + pickled:
        assert one == loaded
        assert one._seen == 3
        assert one.is_loaded
        assert state(one) is not state(loaded)
        assert state(one).stored == state(loaded).stored
        assert "__dynamoxy_state__" not in vars(one)
    deep = state(bound[1])
    assert deep.stored is not state(loaded).stored
    assert deep.repository is state(loaded).repository
    assert state(pickled[0]).repository is None
    for one in bound:
        await one.refresh()
        one.secret += "b"
        await one.save()  # checks the version it holds
    assert (await items.get_or_raise(dynamoxy.attr(model.id).eq("1"), consistent=True)).secret == "a" + "b" * 8
    new = model(id="2")
    for one in (copy.copy(new), copy.deepcopy(new), pickle.loads(pickle.dumps(new))):
        assert one == new
        assert not one.is_loaded


@pytest.mark.filterwarnings("ignore:The `copy` method is deprecated")
async def test_pydantics_deprecated_copy_keeps_the_state(client: dynamoxy.Client) -> None:
    await client.create_tables(Forbidding)
    items = client.model(Forbidding)
    state: Any = schema_of(Forbidding).state
    loaded = await items.create(Forbidding(id="1", secret="a", tags=["x"]))
    options: list[dict[str, Any]] = [{}, {"deep": True}, {"update": {"tags": ["y"]}}, {"exclude": {"tags"}}]
    for clone in [loaded.copy(**given) for given in options]:  # ty: ignore[deprecated]
        assert clone.is_loaded
        assert state(clone) is not state(loaded)
        assert state(clone).repository is state(loaded).repository
    assert not loaded.copy(include={"id"}).is_loaded  # ty: ignore[deprecated]
    clone = loaded.copy(update={"secret": "b"})  # ty: ignore[deprecated]
    await clone.save()
    assert (await items.get_or_raise(dynamoxy.attr(Forbidding.id).eq("1"), consistent=True)).secret == "b"
    [partial] = await items.scan().project(dynamoxy.attr(Forbidding.tags), as_model=True).all()
    with pytest.raises(ValueError, match="only the fields a projection read"):
        await items.save(partial.copy())  # ty: ignore[deprecated]


async def test_a_field_may_be_named_copy(client: dynamoxy.Client) -> None:
    class Named(dynamoxy.PydanticModel, table="pydantic-named-copy"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        copy: str  # type: ignore[assignment]  # pyrefly: ignore

    class Inherits(Named, table="pydantic-named-copy-inherits"):
        size: int = 0

    class Defaults(dynamoxy.PydanticModel, table="pydantic-named-copy-default"):
        id: Annotated[str, dynamoxy.PartitionKey()]
        copy: str = "yes"  # type: ignore[assignment]  # pyrefly: ignore

    await client.create_tables(Named, Inherits)
    for model in (Named, Inherits):
        with pytest.raises(pydantic.ValidationError, match=r"copy\n  Field required"):
            model.model_validate({"id": "1"})
        created: Any = await client.model(model).create(model(id="1", copy="text"))
        assert created.copy == "text"
        created.copy = "other"
        assert copy.copy(created).copy == "other"
        assert created.is_loaded
    assert Defaults(id="1").copy == "yes"


async def test_pickles_of_earlier_versions_are_read(client: dynamoxy.Client) -> None:
    await client.create_tables(Forbidding)
    loaded = await client.model(Forbidding).create(Forbidding(id="1"))
    parts = loaded.__getstate__()
    state = parts.pop("__dynamoxy_state__")
    parts["__dict__"] = {**parts["__dict__"], "__dynamoxy_state__": state}  # where 0.8 kept it
    old = Forbidding.__new__(Forbidding)
    old.__setstate__(parts)
    assert old == loaded
    assert old.is_loaded
    assert "__dynamoxy_state__" not in vars(old)


class Needs(dynamoxy.PydanticModel, table="pydantic-partial"):
    id: Annotated[str, dynamoxy.PartitionKey()]
    owner: str
    size: int = 0


async def test_a_field_that_a_projection_left_out_says_so(client: dynamoxy.Client) -> None:
    await client.create_tables(Needs)
    needs = client.model(Needs)
    await needs.create(Needs(id="1", owner="Ada", size=2))
    [partial] = await needs.scan().project(dynamoxy.attr(Needs.size), as_model=True).all()
    for one in (partial, copy.copy(partial), copy.deepcopy(partial), pickle.loads(pickle.dumps(partial))):
        assert one.size == 2
        with pytest.raises(AttributeError, match=r"Needs\.owner was not read: .*refresh\(\) the instance"):
            _ = one.owner
        with pytest.raises(ValueError, match="only the fields a projection read"):
            one.__replace__(size=3)
    await partial.refresh()
    assert partial.owner == "Ada"
