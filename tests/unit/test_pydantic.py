"""Pydantic models: markers, keys, nested models and expressions."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, ClassVar, Literal

import pydantic
import pytest
from pydantic.alias_generators import to_camel

import dynamoxy
import dynamoxy.testing
from dynamoxy import F, schema_of
from dynamoxy._pydantic import PydanticAdapter, _without_inputs, build_plain_schema
from dynamoxy.codecs import DateTimeCodec, JsonCodec
from dynamoxy.expressions import ExpressionBuilder
from tests.models import Account, Contact, ContactRecord


class Address(pydantic.BaseModel):
    street: str
    city: str = "Oslo"


class Profile(dynamoxy.PydanticModel, table="profiles", entity="Profile"):
    pk: Annotated[str, dynamoxy.PartitionKey(template="USER#{user_id}")] = ""
    sk: Annotated[str, dynamoxy.SortKey(template="PROFILE")] = ""
    user_id: str
    email: Annotated[str, dynamoxy.Unique(), dynamoxy.AttributeName("e")] = pydantic.Field(max_length=50)
    address: Address | None = None
    tags: set[str] = pydantic.Field(default_factory=set)
    created: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    updated: Annotated[datetime | None, dynamoxy.UpdatedAt("epoch")] = None
    expires: Annotated[datetime | None, dynamoxy.TTL()] = None
    status_key: Annotated[str, dynamoxy.Template("EMAIL#{email}")] = ""

    by_email = dynamoxy.GlobalIndex(partition_key="status_key")


class Mailbox(dynamoxy.PydanticModel, table="mailboxes"):
    mailbox_id: Annotated[str, dynamoxy.PartitionKey()]
    address: Address = Address(street="Main")
    folders: list[str] = ["inbox"]  # noqa: RUF012 - a field: pydantic copies its default per instance


def test_mutable_defaults_of_decoded_items_are_copies() -> None:
    read = [Mailbox.from_item({"mailbox_id": mailbox_id}) for mailbox_id in ("a", "b")]
    read[0].address.city = "Bergen"
    read[0].folders.append("spam")
    assert (read[1].address.city, read[1].folders) == ("Oslo", ["inbox"])
    assert (Mailbox(mailbox_id="c").address.city, Mailbox(mailbox_id="c").folders) == ("Oslo", ["inbox"])


def test_replace_validates_changes_and_keeps_the_stored_item() -> None:
    stored = Mailbox.from_item({"mailbox_id": "m", "folders": ["inbox", "work"]})
    changed = stored.__replace__(folders=["archive"])
    assert (changed.folders, stored.folders) == (["archive"], ["inbox", "work"])
    assert changed.is_loaded, "a duplicate of a loaded instance, like copy.copy() and model_copy()"
    assert schema_of(Mailbox).state(changed) is not schema_of(Mailbox).state(stored)
    with pytest.raises(pydantic.ValidationError):
        stored.__replace__(folders="not a list")  # pydantic's own __replace__ validates nothing
    with pytest.raises(TypeError, match=r"copy\.replace\(\) of a Mailbox got unexpected field\(s\) 'nope'"):
        stored.__replace__(nope=1)
    profile = Profile(user_id="u1", email="ada@example.com")
    with pytest.raises(TypeError, match=r"status_key is derived from 'EMAIL#\{email\}'"):
        profile.__replace__(status_key="x")


class Thing(dynamoxy.PydanticModel, table="things-partial"):
    thing_id: Annotated[str, dynamoxy.PartitionKey()]
    title: str
    count: int = 0
    slug: str = pydantic.Field(default_factory=lambda data: data["title"].lower())


def test_partial_pydantic_instances_leave_defaults_that_need_unread_fields_unset() -> None:
    thing = schema_of(Thing).decode_partial({"thing_id": "t", "count": 2}, frozenset({"count"}))
    assert (thing.thing_id, thing.count) == ("t", 2), "the read works: model_construct() calls no such factory"
    with pytest.raises(AttributeError):
        _ = thing.slug
    assert "slug" not in thing.model_fields_set


class Stay(dynamoxy.PydanticModel, table="stays"):
    stay_id: Annotated[str, dynamoxy.PartitionKey()]
    starts_at: datetime
    expires_at: Annotated[datetime, dynamoxy.TTL()] = pydantic.Field(
        default_factory=lambda data: data["starts_at"] + timedelta(days=60)
    )


class Hold(dynamoxy.PydanticModel, table="holds"):
    hold_id: Annotated[str, dynamoxy.PartitionKey()]
    expires_at: Annotated[int, dynamoxy.TTL()]


def test_ttl_fields_follow_their_annotation_like_other_fields() -> None:
    # A stored item without the attribute reads the default, which pydantic computes from the
    # stored values; it read as None before, which pydantic refused.
    stay = Stay.from_item({"stay_id": "s1", "starts_at": "2026-11-01T00:00:00.000000+00:00"})
    assert stay.expires_at == datetime(2026, 12, 31, tzinfo=UTC)
    assert stay.to_item()["expires_at"] == 1798675200, "the next write stores it, in epoch seconds"
    with pytest.raises(dynamoxy.ItemDecodeError, match=r"expires_at: the stored item has no 'expires_at' attribute"):
        Hold.from_item({"hold_id": "h1"})
    assert not schema_of(Stay).fields["expires_at"].optional
    assert schema_of(Profile).fields["expires"].optional, "declared datetime | None"


class Booking(dynamoxy.PydanticModel, table="bookings"):
    booking_id: Annotated[str, dynamoxy.PartitionKey()]
    start: int = 0
    end: int = 0
    label: str = pydantic.Field(default="", alias="name")  # taken by its alias only
    _seen: int = pydantic.PrivateAttr(default=0)

    @pydantic.model_validator(mode="after")
    def ordered(self) -> Booking:
        if self.start > self.end:
            raise ValueError("start after end")
        return self


def test_replace_validates_the_changed_instance_once() -> None:
    stored = Booking.from_item({"booking_id": "b", "start": 1, "end": 5})
    stored._seen = 3
    moved = stored.__replace__(start=10, end=20, label="x")
    assert (moved.start, moved.end, moved.label, moved._seen) == (10, 20, "x", 3), "private attributes are kept"
    assert (stored.start, stored.end) == (1, 5)
    assert moved.is_loaded
    with pytest.raises(pydantic.ValidationError, match="start after end"):
        stored.__replace__(start=10)
    with pytest.raises(pydantic.ValidationError) as caught:
        stored.__replace__(start="x", end="y")
    assert [problem["loc"] for problem in caught.value.errors()] == [("start",), ("end",)], "every invalid value"


def test_replace_gives_pydantic_each_field_under_the_key_it_reads() -> None:
    class ByName(dynamoxy.PydanticModel, table="replace-by-name"):
        model_config = pydantic.ConfigDict(populate_by_name=True)  # aliases and names alike

        item_id: Annotated[str, dynamoxy.PartitionKey()]
        search_query: str = pydantic.Field(default="", alias="query")

    class Choices(dynamoxy.PydanticModel, table="replace-choices"):
        item_id: Annotated[str, dynamoxy.PartitionKey()]
        title: str = pydantic.Field(default="", validation_alias=pydantic.AliasChoices("name", "label"))

    by_name = ByName(item_id="a", query="x").__replace__(search_query="y")
    assert (by_name.item_id, by_name.search_query) == ("a", "y")
    choices = Choices.model_validate({"item_id": "a", "label": "x"}).__replace__(title="y")
    assert (choices.item_id, choices.title) == ("a", "y")


class Preferences(pydantic.BaseModel):
    theme: str | None = "light"


class Settings(dynamoxy.PydanticModel, table="settings"):
    settings_id: Annotated[str, dynamoxy.PartitionKey()]
    nickname: str | None = "anon"
    roles: set[str] = pydantic.Field(default_factory=lambda: {"member"})
    preferences: Preferences = Preferences()


def test_none_and_empty_sets_read_back_as_written() -> None:
    settings = Settings(settings_id="s1", nickname=None, roles=set(), preferences=Preferences(theme=None))
    item = settings.to_item()
    assert item == {"settings_id": "s1", "preferences": {}}, "None and empty sets are stored as nothing"
    assert Settings.from_item(item) == settings, "and nothing reads as them, not as the defaults"
    # Items without the attributes read the same; a required field reads its default.
    old = Settings.from_item({"settings_id": "s2"})
    assert (old.nickname, old.roles, old.preferences.theme) == (None, set(), "light")


def test_markers_configure_the_schema() -> None:
    schema = schema_of(Profile)
    assert schema.partition_key is not None
    assert schema.partition_key.template is not None
    assert schema.fields["email"].attribute == "e"
    assert [spec.name for spec in schema.unique_fields] == ["email"]
    assert schema.created_at_field is not None
    assert schema.updated_at_field is not None
    assert schema.ttl_field is not None
    assert schema.fields["updated"].codec.dynamo_type == "N"
    assert schema.indexes["by_email"].partition_key.name == "status_key"
    assert schema.entity == "Profile"


def test_encoding_and_decoding() -> None:
    profile = Profile(user_id="u1", email="a@b.c", address=Address(street="Main"), tags={"x"})
    item = profile.to_item()
    assert item == {
        "pk": "USER#u1",
        "sk": "PROFILE",
        "user_id": "u1",
        "e": "a@b.c",
        "address": {"street": "Main", "city": "Oslo"},
        "tags": {"x"},
        "status_key": "EMAIL#a@b.c",
        "_type": "Profile",
    }
    decoded = Profile.from_item(item)
    assert decoded.address == Address(street="Main")
    assert decoded.email == "a@b.c"
    assert Profile.key(dynamoxy.attr(Profile.user_id).eq("u1")) == {"pk": "USER#u1", "sk": "PROFILE"}
    assert profile.primary_key() == {"pk": "USER#u1", "sk": "PROFILE"}


def test_pydantic_validates_and_class_attributes_are_paths() -> None:
    with pytest.raises(pydantic.ValidationError):
        Profile(user_id="u1", email="x" * 60)
    builder = ExpressionBuilder()
    text = builder.condition(dynamoxy.attr(Profile.email) == "a@b.c")
    assert text == "#a0 = :v0"
    assert builder.names == {"#a0": "e"}
    profile = Profile(user_id="u1", email="a@b.c")
    assert profile.email == "a@b.c", "instances keep plain values"
    with pytest.raises(TypeError, match="model attribute"):
        dynamoxy.attr("email")


def test_decode_errors_are_item_decode_errors() -> None:
    stored = "ada@example.com" + "x" * 50
    with pytest.raises(dynamoxy.ItemDecodeError, match="cannot decode Profile") as caught:
        Profile.from_item({"pk": "USER#u1", "sk": "PROFILE", "user_id": "u1", "e": stored})
    # Pydantic quotes inputs in its messages; dynamoxy's leave them out (they may be personal data).
    assert "ada@example.com" not in str(caught.value)
    assert "email: String should have at most 50 characters" in str(caught.value)


class Shipment(dynamoxy.Model, table="shipments"):
    shipment_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    address: dynamoxy.Attr[Address]


def test_nested_pydantic_errors_leave_inputs_out() -> None:
    with pytest.raises(dynamoxy.ValidationError) as caught:
        Shipment(shipment_id="s1", address={"street": 4155550123})  # type: ignore[arg-type]
    shown = f"{caught.value} {caught.value.errors!r}"
    assert "4155550123" not in shown
    assert "address: Address: street: Input should be a valid string" in shown


def test_account_model_from_the_shared_models() -> None:
    account = Account(account_id="a1", owner="Ada", handle="ada", balance=Decimal("10.5"))
    assert account.to_item() == {"account_id": "a1", "owner": "Ada", "handle": "ada", "balance": Decimal("10.5")}
    assert schema_of(Account).version_field is not None
    assert not account.is_loaded


def test_existing_models_are_stored_through_a_subclass() -> None:
    schema = schema_of(ContactRecord)
    assert schema.partition_key is not None
    assert schema.partition_key.name == "contact_id"
    assert [spec.name for spec in schema.unique_fields] == ["email"]
    record = ContactRecord.model_validate(Contact(contact_id="c1", email="a@b.c", name=" Ada ").model_dump())
    assert isinstance(record, Contact)
    assert record.to_item() == {"contact_id": "c1", "email": "a@b.c", "name": "Ada"}, "validators are inherited"
    assert ContactRecord.from_item(record.to_item()).name == "Ada"
    builder = ExpressionBuilder()
    assert builder.condition(dynamoxy.attr(ContactRecord.name) == "Ada") == "#a0 = :v0"
    assert builder.names == {"#a0": "name"}
    assert not hasattr(Contact, "__dynamoxy_options__"), "the base model stays plain pydantic"
    with pytest.raises(pydantic.ValidationError):
        ContactRecord(contact_id="c2", email="b@c.d", name="")


@pytest.mark.parametrize(
    "name",
    [
        "key",
        "to_item",
        "is_loaded",
        "create",
        "get",
        "get_or_raise",
        "exists",
        "batch_get",
        "query",
        "scan",
        "save",
        "update",
        "delete",
    ],
)
def test_fields_cannot_take_the_names_of_the_model_api(name: str) -> None:
    # As in native models: a field's path would replace the method (pydantic only warns).
    namespace = {"__annotations__": {"pk": Annotated[str, dynamoxy.PartitionKey()], name: str}}
    message = rf"Shadow\.{name}: the name is part of the model API \({name}\); .*dynamoxy\.AttributeName\('{name}'\)"
    with pytest.warns(UserWarning, match="shadows an attribute"), pytest.raises(TypeError, match=message):
        type("Shadow", (dynamoxy.PydanticModel,), namespace, table="shadow")


def test_existing_models_keep_api_names_through_aliases() -> None:
    class SearchRequest(pydantic.BaseModel):  # an API schema, with a field named like a model method
        search_id: str
        query: str

    with pytest.raises(TypeError, match=r"SearchRecord\.query: the name is part of the model API"):

        class SearchRecord(SearchRequest, dynamoxy.PydanticModel, table="searches"):
            search_id: Annotated[str, dynamoxy.PartitionKey()]

    class AliasedRequest(pydantic.BaseModel):  # the same schema: `query` in input and output
        search_id: str
        search_query: str = pydantic.Field(alias="query")

    class AliasedRecord(AliasedRequest, dynamoxy.PydanticModel, table="searches"):
        search_id: Annotated[str, dynamoxy.PartitionKey()]
        search_query: Annotated[str, dynamoxy.AttributeName("query")] = pydantic.Field(alias="query")

    record = AliasedRecord.model_validate({"search_id": "s1", "query": "dynamodb"})
    assert record.model_dump(by_alias=True) == {"search_id": "s1", "query": "dynamodb"}
    assert record.to_item() == {"search_id": "s1", "query": "dynamodb"}
    assert AliasedRecord.from_item(record.to_item()) == record
    assert ExpressionBuilder().condition(dynamoxy.attr(AliasedRecord.search_query) == "x") == "#a0 = :v0"


class Tag(pydantic.BaseModel):  # a nested document whose field pydantic reads by its alias
    tag_name: str = pydantic.Field(alias="tag")


def test_aliased_fields_read_back_their_stored_values() -> None:
    # Without populate_by_name, pydantic reads such fields only under their alias (issue #246).
    class Search(dynamoxy.PydanticModel, table="aliased-searches"):
        model_config = pydantic.ConfigDict(extra="forbid")

        search_id: Annotated[str, dynamoxy.PartitionKey()]
        search_query: str = pydantic.Field(default="", alias="query")
        owner_name: str = pydantic.Field(alias="owner")
        label: Annotated[str, dynamoxy.AttributeName("l")] = pydantic.Field(
            default="", validation_alias=pydantic.AliasChoices(pydantic.AliasPath("labels", 0), "label_text")
        )
        tags: list[Tag] = pydantic.Field(default_factory=list)

    search = Search.model_validate(
        {"search_id": "s1", "query": "dynamodb", "owner": "ada", "label_text": "x", "tags": [{"tag": "t"}]}
    )
    item = search.to_item()
    assert item == {
        "search_id": "s1",
        "search_query": "dynamodb",
        "owner_name": "ada",
        "l": "x",
        "tags": [{"tag_name": "t"}],
    }, "stored by field (or attribute) name, as before"
    loaded = Search.from_item(item)
    assert loaded == search
    assert loaded.model_fields_set == set(Search.model_fields)
    assert Search.from_item({"search_id": "s2", "owner_name": "bo"}).search_query == "", "a missing one: the default"
    with pytest.raises(dynamoxy.ItemDecodeError, match="owner_name"):
        Search.from_item({"search_id": "s3"})


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"populate_by_name": True},
        {"validate_by_name": True, "validate_by_alias": False},
        {"populate_by_name": True, "extra": "allow"},
    ],
)
async def test_a_field_whose_alias_names_another_field_reads_its_own_value(config: dict[str, Any]) -> None:
    # Pydantic looks for the aliases first, also in a model that takes its fields by name: author read the
    # stored value of name, and the next save() stored it.
    class Entry(dynamoxy.PydanticModel, table="crossed-aliases"):
        model_config = pydantic.ConfigDict(**config)

        entry_id: Annotated[str, dynamoxy.PartitionKey()]
        author: str = pydantic.Field(default="", alias="name")
        name: str = pydantic.Field(default="", alias="title")
        title: str | None = pydantic.Field(
            default=None, alias="heading", validation_alias=pydantic.AliasChoices("top", "author")
        )

    stored = {"entry_id": "e1", "author": "Ada", "name": "notes", "title": "Notes"}
    async with dynamoxy.testing.memory_client(tables=(Entry,)) as client:
        entries = client.model(Entry)
        await entries.table.put(stored)
        entry = await entries.get_or_raise(dynamoxy.attr(Entry.entry_id).eq("e1"))
        assert (entry.author, entry.name, entry.title) == ("Ada", "notes", "Notes")
        await entry.save()
        await entry.update(dynamoxy.attr(Entry.author).set("Bo"))
        assert (entry.author, entry.name, entry.title) == ("Bo", "notes", "Notes")
        item = await entries.table.get({"entry_id": "e1"})
        assert item is not None
        assert {name: item[name] for name in stored} == {**stored, "author": "Bo"}
        changed = entry.__replace__(name="diary")
        assert (changed.author, changed.name, changed.title) == ("Bo", "diary", "Notes")
        for names in (["author", "name", "title"], ["name"], ["title", "author"]):
            [part] = await entries.scan().project("entry_id", *names, as_model=True).all()
            assert {name: getattr(part, name) for name in names} == {name: getattr(entry, name) for name in names}


@pytest.mark.parametrize("by_name", [False, True])
async def test_an_absent_field_does_not_read_the_field_its_alias_names(by_name: bool) -> None:
    class Entry(dynamoxy.PydanticModel, table="absent-aliases"):
        model_config = pydantic.ConfigDict(populate_by_name=by_name, extra="allow")

        entry_id: Annotated[str, dynamoxy.PartitionKey()]
        name: str = pydantic.Field(alias="title")
        author: str = pydantic.Field(alias="name")
        slug: str = pydantic.Field(alias="author", default_factory=lambda: "made")
        label: str = pydantic.Field(alias="slug", default_factory=lambda data: f"by {data['author']}")
        _seen: list[str] = pydantic.PrivateAttr(default_factory=list)

    async with dynamoxy.testing.memory_client(tables=(Entry,)) as client:
        entries = client.model(Entry)
        await entries.table.put({"entry_id": "e1", "author": "Ada", "name": "notes"})
        entry = await entries.get_or_raise(dynamoxy.attr(Entry.entry_id).eq("e1"))
        assert (entry.author, entry.name, entry.slug, entry.label) == ("Ada", "notes", "made", "by Ada")
        [part] = await entries.scan().project("entry_id", "author", as_model=True).all()
        assert (part.author, part.slug, part._seen) == ("Ada", "made", [])
        assert not hasattr(part, "name")
        assert "name" not in part.model_fields_set
        assert part.model_extra == {}
        await entries.table.put({"entry_id": "e1", "author": "Ada"})
        with pytest.raises(dynamoxy.ItemDecodeError, match="name: the stored item has no 'name'"):
            await entries.get(dynamoxy.attr(Entry.entry_id).eq("e1"))


@pytest.mark.parametrize("by_name", [False, True])
def test_two_fields_that_pydantic_reads_from_one_key_read_their_own_values(by_name: bool) -> None:
    class Entry(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(populate_by_name=by_name)

        author: str = pydantic.Field(alias="name")
        name: str = "none"
        raw: str = pydantic.Field(default="", alias="body")
        text: str = pydantic.Field(default="", alias="body")

    schema = build_plain_schema(Entry)
    read = schema.decode({"author": "Ada", "name": "notes", "raw": "a", "text": "b"})
    assert (read.author, read.name, read.raw, read.text) == ("Ada", "notes", "a", "b")
    read = schema.decode({"author": "Ada"})
    assert (read.author, read.name) == ("Ada", "none")


async def test_a_field_whose_alias_is_a_path_into_another_field_reads_its_own_value() -> None:
    class Entry(dynamoxy.PydanticModel, table="path-aliases"):
        model_config = pydantic.ConfigDict(populate_by_name=True)

        entry_id: Annotated[str, dynamoxy.PartitionKey()]
        first: str = pydantic.Field(default="none", validation_alias=pydantic.AliasPath("tags", 0))
        tags: list[str]

    async with dynamoxy.testing.memory_client(tables=(Entry,)) as client:
        entries = client.model(Entry)
        await entries.save(Entry.model_validate({"entry_id": "e1", "tags": ["a", "b"]}))
        entry = await entries.update(dynamoxy.attr(Entry.entry_id).eq("e1"), dynamoxy.attr(Entry.first).set("own"))
        assert (entry.first, entry.tags) == ("own", ["a", "b"])
        [part] = await entries.scan().project("entry_id", "first", "tags", as_model=True).all()
        assert (part.first, part.tags) == ("own", ["a", "b"])
        await entries.table.put({"entry_id": "e1", "tags": ["a"]})
        assert (await entries.get_or_raise(dynamoxy.attr(Entry.entry_id).eq("e1"))).first == "none"


class Street(pydantic.BaseModel):
    post_code: str = pydantic.Field(default="none", alias="postCode")


class CrossedAddress(dynamoxy.PydanticModel, table="crossed-nested"):
    """Read by its own field names, while the models it holds keep their aliases, also those of its own class."""

    model_config = pydantic.ConfigDict(populate_by_name=True, hide_input_in_errors=True)

    entry_id: Annotated[str, dynamoxy.PartitionKey()] = "e1"
    name: str = pydantic.Field(default="", alias="title")
    author: str = pydantic.Field(default="", alias="name")
    street: Street = pydantic.Field(default_factory=Street)

    @pydantic.model_validator(mode="after")
    def check(self) -> CrossedAddress:
        assert self.author != "refused"
        return self


async def test_models_within_a_model_that_is_read_by_name_keep_their_aliases() -> None:
    async with dynamoxy.testing.memory_client(tables=(CrossedAddress,)) as client:
        entries = client.model(CrossedAddress)
        await entries.table.put({"entry_id": "e1", "author": "Ada", "name": "notes", "street": {"post_code": "OLD"}})
        entry = await entries.get_or_raise(dynamoxy.attr(CrossedAddress.entry_id).eq("e1"))
        assert (entry.author, entry.name, entry.street.post_code) == ("Ada", "notes", "OLD")
        changed = entry.__replace__(street={"postCode": "NEW"})
        assert (changed.author, changed.name, changed.street.post_code) == ("Ada", "notes", "NEW")
        key = dynamoxy.attr(CrossedAddress.entry_id).eq("e1")
        await entries.patch(key, {"street": {"postCode": "NEW"}}, fields=["street"])
        item = await entries.table.get({"entry_id": "e1"})
        assert item is not None
        assert (item["author"], item["name"], item["street"]) == ("Ada", "notes", {"post_code": "NEW"})
        with pytest.raises(pydantic.ValidationError) as caught:  # the model's own rules and configuration hold
            entry.__replace__(author="refused")
        assert caught.value.title == "CrossedAddress"
        with pytest.raises(pydantic.ValidationError) as caught:
            entry.__replace__(name=["private"])
        assert "private" not in str(caught.value)


def test_a_model_that_holds_its_own_kind_is_read_by_name() -> None:
    class Node(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(populate_by_name=True)

        name: str = pydantic.Field(alias="title")
        author: str = pydantic.Field(alias="name")
        inner: Node | None = None

    adapter = PydanticAdapter(Node)
    node = adapter.load({"name": "a", "author": "b", "inner": {"title": "c", "name": "d"}})
    assert type(node) is Node
    assert (node.name, node.author) == ("a", "b")
    assert node.inner is not None
    assert (node.inner.name, node.inner.author) == ("c", "d")  # input: by its aliases
    assert Node.model_validate({"title": "a", "name": "b"}).author == "b"  # pydantic's own validator is as it was


async def test_a_later_alias_that_names_another_field_is_not_read_in_its_place() -> None:
    class Entry(dynamoxy.PydanticModel, table="later-aliases"):
        entry_id: Annotated[str, dynamoxy.PartitionKey()]
        title: str = ""
        author: str = pydantic.Field(
            validation_alias=pydantic.AliasChoices("author", "title"), default_factory=lambda data: "made"
        )

    read = schema_of(Entry).decode({"entry_id": "e1", "title": "Notes"})
    assert (read.title, read.author) == ("Notes", "made")


@pytest.mark.parametrize("by_name", [False, True])
def test_a_model_with_its_own_init_whose_alias_names_another_field_is_refused(by_name: bool) -> None:
    # Pydantic's validation calls that __init__(), which reads the aliases, so no read could tell the fields apart.
    class Entry(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(populate_by_name=by_name)

        author: str = pydantic.Field(alias="name")
        name: str = ""

        def __init__(self, **data: Any) -> None:
            super().__init__(**data)

    with pytest.raises(TypeError, match=r"Entry\.author: .* stored value of name, .* or Entry no __init__\(\)"):
        build_plain_schema(Entry)

    class Later(pydantic.BaseModel):
        title: str = ""
        author: str = pydantic.Field(default="none", validation_alias=pydantic.AliasChoices("author", "title"))

        def __init__(self, **data: Any) -> None:
            super().__init__(**data)

    assert build_plain_schema(Later).decode({"title": "a", "author": "b"}).author == "b"


class Branch(pydantic.BaseModel):  # models that refer to themselves: pydantic looks their schemas up by name
    size: int = pydantic.Field(lt=10)
    branches: list[Branch] = []


class Trunk(pydantic.BaseModel):
    name: str = pydantic.Field(max_length=3)
    above: Trunk | None = None
    branch: Branch | None = None


class Grove(dynamoxy.PydanticModel, table="groves"):
    tree_id: Annotated[str, dynamoxy.PartitionKey()]
    trunk: Trunk | None = None
    branch: Branch | None = None


async def test_updates_validate_nested_models_that_refer_to_themselves() -> None:
    async with dynamoxy.testing.memory_client(tables=(Grove,)) as client:
        trees = client.model(Grove)
        trunk = {"name": "a", "above": {"name": "b", "branch": {"size": 1, "branches": [{"size": 2}]}}}
        actions = (
            dynamoxy.attr(Grove.trunk).set(Trunk.model_validate(trunk)),
            dynamoxy.attr(Grove.branch).set(Branch(size=3)),
        )
        tree = await trees.update(dynamoxy.attr(Grove.tree_id).eq("t"), *actions, upsert=True)
        assert (tree.trunk, tree.branch) == (Trunk.model_validate(trunk), Branch(size=3))
        validate = {name: schema_of(Grove).fields[name].outside_validator for name in ("trunk", "branch")}
        for name, wrong, problem in (
            ("trunk", {"name": "a", "above": {"name": "long name"}}, "above.name: "),
            ("trunk", {"name": "a", "branch": {"size": 1, "branches": [{"size": 99}]}}, r"branch.branches\[0\].size: "),
            ("branch", {"size": 1, "branches": [{"size": 99}]}, r"branches\[0\].size: "),
            ("branch", {"name": "a"}, "size: Field required"),
        ):
            validator = validate[name]
            assert validator is not None
            with pytest.raises(ValueError, match=f"^{problem}"):
                validator(wrong)


@pytest.mark.parametrize(
    ("rules", "tells"),
    [
        ((pydantic.Field(min_length=1, max_length=1),), True),
        ((pydantic.StringConstraints(min_length=1, max_length=1),), True),
        # What changes the value after its length was checked: "ß" in upper case is "SS".
        ((pydantic.StringConstraints(min_length=1, max_length=1, to_upper=True),), False),
        ((pydantic.Field(min_length=1, max_length=1), pydantic.AfterValidator(lambda value: value * 2)), False),
    ],
)
def test_a_key_relies_on_a_length_only_where_nothing_changes_the_value_after_it(
    rules: tuple[Any, ...], tells: bool
) -> None:
    parcel: Any = pydantic.create_model(
        "Parcel",
        __base__=dynamoxy.PydanticModel,
        __cls_kwargs__={"table": "parcels"},
        pk=(Annotated[str, dynamoxy.PartitionKey(template="{zone}{name}")], ""),
        zone=(Annotated[(str, *rules)], ...),
        name=(str, ...),
    )
    if tells:
        assert parcel(zone="a", name="b").to_item()["pk"] == "ab"
    else:
        with pytest.raises(TypeError, match="can give two items the same"):
            schema_of(parcel)


class Lodger(dynamoxy.PydanticModel, table="lodgings", entity="Lodger"):
    pk: Annotated[str, dynamoxy.PartitionKey()]
    note: str = ""


class Lodging(dynamoxy.PydanticModel, table="lodgings"):
    """The model of the table that takes the items no other model claims."""

    pk: Annotated[str, dynamoxy.PartitionKey()]
    note: str = ""


async def test_pydantic_models_of_one_table_leave_each_other_their_items() -> None:
    async with dynamoxy.testing.memory_client(tables=(Lodger, Lodging)) as client:
        lodgers, lodgings = client.model(Lodger), client.model(Lodging)
        await lodgers.create(Lodger(pk="1"))
        await lodgings.create(Lodging(pk="2"))
        assert [item.pk for item in await lodgers.scan().all()] == ["1"]
        assert [item.pk for item in await lodgings.scan().all()] == ["2"]
        assert await lodgings.get(dynamoxy.attr(Lodging.pk).eq("1")) is None
    with pytest.raises(dynamoxy.ItemDecodeError, match="another model, Lodger"):
        Lodging.from_item({"pk": "1", "_type": "Lodger"})
    assert Lodger.from_item({"pk": "1", "_type": "Guest"}).pk == "1", "a name no model has: an entity renamed since"
    with pytest.raises(dynamoxy.ItemDecodeError, match="guard"):
        Lodging.from_item({"pk": "_unique#Lodging#note#x"})


def test_values_that_dynamoxy_sets_count_as_set() -> None:
    class Noted(dynamoxy.PydanticModel, table="noted"):
        noted_id: Annotated[str, dynamoxy.PartitionKey()]
        text: str = ""
        version: Annotated[str | None, dynamoxy.Version()] = None

    noted = Noted(noted_id="n")
    schema_of(Noted).adapter.set(noted, "version", "v1")
    assert noted.model_dump(exclude_unset=True) == {"noted_id": "n", "version": "v1"}
    replaced = Noted(noted_id="n").__replace__(text="")
    assert replaced.model_dump(exclude_unset=True) == {"noted_id": "n", "text": ""}


@pytest.mark.parametrize(
    ("annotation", "value", "where"),
    [
        (dict[str, int], {"ada@example.com": "x"}, "v.<key>"),
        (list[dict[str, int]], [{}, {"ada@example.com": "x"}], "v[1].<key>"),
        (tuple[dict[str, int], ...], [{}, {"ada@example.com": "x"}], "v[1].<key>"),
        (dict[str, dict[str, list[int]]], {"ada@example.com": {"bo@example.com": [1, "x"]}}, "v.<key>.<key>[1]"),
        (dict[str, Preferences], {"ada@example.com": {"theme": 5}}, "v.<key>.theme"),
        (dict[str, Preferences | None] | None, {"ada@example.com": {"theme": 5}}, "v.<key>.theme"),
        (list[Preferences], [{"theme": 5}], "v[0].theme"),
    ],
)
def test_problems_are_located_without_the_keys_of_maps(annotation: Any, value: Any, where: str) -> None:
    located = pydantic.create_model("Located", v=(annotation, ...))
    with pytest.raises(pydantic.ValidationError) as caught:
        located.model_validate({"v": value})
    message = str(_without_inputs(caught.value, located))
    assert message.startswith(f"Located: {where}: ")
    assert "example.com" not in message


def test_fields_named_by_an_alias_generator_read_back_their_stored_values() -> None:
    class Camel(dynamoxy.PydanticModel, table="camel-searches"):
        model_config = pydantic.ConfigDict(alias_generator=to_camel)

        search_id: Annotated[str, dynamoxy.PartitionKey()]
        search_query: str = ""

    camel = Camel.model_validate({"searchId": "s1", "searchQuery": "dynamodb"})
    assert camel.to_item() == {"search_id": "s1", "search_query": "dynamodb"}
    assert Camel.from_item(camel.to_item()) == camel


def test_models_that_take_fields_by_name_read_them_by_name() -> None:
    class Checked(dynamoxy.PydanticModel, table="checked-searches"):
        model_config = pydantic.ConfigDict(populate_by_name=True)

        search_id: Annotated[str, dynamoxy.PartitionKey()]
        search_query: str = pydantic.Field(default="", alias="query")
        title: str = pydantic.Field(default="", validation_alias=pydantic.AliasPath("names", 0))

        @pydantic.model_validator(mode="before")
        @classmethod
        def by_name(cls, data: Any) -> Any:
            assert "query" not in data, "decoded values come by field name"
            return data

    item = {"search_id": "s1", "search_query": "dynamodb", "title": "t"}
    assert Checked.from_item(item).to_item() == item


def test_fields_under_a_path_alias_need_a_model_that_takes_fields_by_name() -> None:
    class Nested(dynamoxy.PydanticModel, table="path-searches"):
        search_id: Annotated[str, dynamoxy.PartitionKey()]
        title: str = pydantic.Field(default="", validation_alias=pydantic.AliasPath("names", 0))

    with pytest.raises(TypeError, match=r"Nested\.title: its validation alias is a path .* populate_by_name=True"):
        schema_of(Nested)
    with pytest.raises(TypeError, match=r"Nested\.title: its validation alias is a path"):
        Nested.model_validate({"search_id": "s1", "names": ["x"]}).__replace__(title="y")


def test_plain_pydantic_models_nest_in_native_models() -> None:
    class Holder(dynamoxy.Model, table="holders"):
        pk: dynamoxy.Attr[str] = dynamoxy.partition_key()
        address: dynamoxy.Attr[Address]

    holder = Holder(pk="h", address=Address(street="Elm"))
    assert holder.to_item() == {"pk": "h", "address": {"street": "Elm", "city": "Oslo"}}
    assert Holder.from_item(holder.to_item()).address == Address(street="Elm")
    builder = ExpressionBuilder()
    assert builder.condition(Holder.address["city"] == "Oslo") == "#a0.#a1 = :v0"
    assert builder.condition(F("x") == 1) == "#a2 = :v1"


def test_timestamps_formats() -> None:
    schema = schema_of(Profile)
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    assert schema.fields["created"].codec.encode(moment) == "2026-01-01T00:00:00.000000+00:00"
    assert schema.fields["updated"].codec.encode(moment) == 1767225600


class Visit(dynamoxy.PydanticModel, table="pydantic-visits", datetime_format="iso_z"):
    visitor_id: Annotated[str, dynamoxy.PartitionKey()]
    at: datetime
    history: list[datetime] = pydantic.Field(default_factory=list)
    created: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    updated: Annotated[datetime | None, dynamoxy.UpdatedAt("iso")] = None


def test_datetime_format_of_a_pydantic_model() -> None:
    moment = datetime(2026, 10, 13, 8, 48, 47, 966937, tzinfo=UTC)
    zulu = "2026-10-13T08:48:47.966937Z"
    visit = Visit(visitor_id="v1", at=moment, history=[moment])
    assert visit.to_item() == {"visitor_id": "v1", "at": zulu, "history": [zulu]}
    schema = schema_of(Visit)
    assert schema.fields["created"].codec.encode(moment) == zulu
    assert schema.fields["updated"].codec.encode(moment) == "2026-10-13T08:48:47.966937+00:00", "explicit format"
    decoded = Visit.from_item({"visitor_id": "v1", "at": "2026-10-13T08:48:47.966937+00:00", "history": [zulu]})
    assert (decoded.at, decoded.history) == (moment, [moment])

    class Stamped(dynamoxy.PydanticModel, table="pydantic-stamped"):
        stamped_id: Annotated[str, dynamoxy.PartitionKey()]
        created: Annotated[datetime | None, dynamoxy.CreatedAt("iso_z")] = None

    assert schema_of(Stamped).fields["created"].codec.encode(moment) == zulu


class Reminder(dynamoxy.PydanticModel, table="reminders"):
    """Optional fields with a codec of their own (``UseCodec``) or a ``Literal`` of ``None``."""

    reminder_id: Annotated[str, dynamoxy.PartitionKey()]
    due: Annotated[datetime | None, dynamoxy.UseCodec(DateTimeCodec("iso_z"))] = None
    data: Annotated[dict[str, Any] | None, dynamoxy.UseCodec(JsonCodec())] = None
    state: Literal["on", "off", None] = None  # noqa: PYI061 - the spelling under test


def test_fields_with_a_codec_of_their_own_may_be_optional() -> None:
    reminder = Reminder(reminder_id="r1")
    schema = schema_of(Reminder)
    schema.validate(reminder)  # what every write checks
    assert all(spec.optional for name, spec in schema.fields.items() if name != "reminder_id")
    assert reminder.to_item() == {"reminder_id": "r1"}, "None is not stored"
    assert Reminder.from_item({"reminder_id": "r1"}) == reminder
    moment = datetime(2026, 10, 13, 8, 48, 47, tzinfo=UTC)
    filled = Reminder(reminder_id="r1", due=moment, data={"a": [1]}, state="on")
    item = filled.to_item()
    assert item == {"reminder_id": "r1", "due": "2026-10-13T08:48:47.000000Z", "data": '{"a":[1]}', "state": "on"}
    assert Reminder.from_item(item) == filled


class Sighted(dynamoxy.PydanticModel, abstract=True):
    seen_at: datetime | None = None


class Bird(Sighted, table="pydantic-birds", datetime_format="iso_z"):
    bird_id: Annotated[str, dynamoxy.PartitionKey()]


def test_inherited_fields_encode_values_in_the_format_of_the_subclass() -> None:
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    builder = ExpressionBuilder()
    builder.condition(dynamoxy.attr(Bird.seen_at) == moment)
    builder.update([dynamoxy.attr(Bird.seen_at).set(moment)])
    builder.condition(dynamoxy.attr(Sighted.seen_at) == moment)
    assert builder.values == {
        ":v0": "2026-01-01T00:00:00.000000Z",
        ":v1": "2026-01-01T00:00:00.000000Z",
        ":v2": "2026-01-01T00:00:00.000000+00:00",  # the base class keeps its format
    }


class Tracked(dynamoxy.PydanticModel, abstract=True):
    hits: int = 0


def test_paths_answer_class_access_outside_class_creation() -> None:
    seen: list[object] = []

    class Hooked(Tracked, abstract=True):
        @classmethod
        def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
            super().__pydantic_init_subclass__(**kwargs)
            seen.append(cls.hits)  # the path, once pydantic has collected the fields

    class Counter(Hooked, table="pydantic-counters"):
        counter_id: Annotated[str, dynamoxy.PartitionKey()]

    assert seen == [Counter.hits]
    assert repr(Counter.hits) == "<attribute Counter.hits>"
    namespace = {"__annotations__": {"broken_id": Annotated[str, dynamoxy.PartitionKey()], "save": int}}
    with pytest.warns(UserWarning, match="shadows an attribute"), pytest.raises(TypeError, match="model API"):
        type("Broken", (Tracked,), namespace, table="pydantic-broken")
    assert repr(Tracked.hits) == "<attribute Tracked.hits>", "a failed class creation leaves paths as they were"
    assert Counter.model_fields["hits"].default == 0


class Flock(dynamoxy.PydanticModel, table="pydantic-flocks"):
    flock_id: Annotated[str, dynamoxy.PartitionKey()]
    seen: list[datetime] = pydantic.Field(default_factory=list)


def test_contains_encodes_list_elements_as_stored() -> None:
    builder = ExpressionBuilder()
    builder.condition(dynamoxy.attr(Flock.seen).contains(datetime(2026, 1, 1, tzinfo=UTC)))
    assert builder.values == {":v0": "2026-01-01T00:00:00.000000+00:00"}


@pytest.mark.parametrize("installed", [True, False])
def test_star_imports_work_with_and_without_pydantic(installed: bool) -> None:
    script = textwrap.dedent(
        f"""
        import sys
        if not {installed}:
            sys.modules["pydantic"] = None  # as if it were not installed
        from dynamoxy import *
        import dynamoxy
        assert ("PydanticModel" in dir()) is {installed}
        assert ("PydanticModel" in dynamoxy.__all__) is {installed}
        assert ("PydanticModel" in dir(dynamoxy)) is {installed}
        assert set(dynamoxy.__all__) <= set(dir(dynamoxy))
        assert {{"errors", "streams", "testing", "__version__"}} <= set(dir(dynamoxy))
        assert not {{"Any", "TYPE_CHECKING", "importlib", "annotations", "_core"}} & set(dir(dynamoxy))
        assert Model is dynamoxy.Model
        if not {installed}:
            try:
                dynamoxy.PydanticModel
            except ImportError as error:
                assert "pip install 'dynamoxy[pydantic]'" in str(error)
            else:
                raise AssertionError("PydanticModel without pydantic")
        """
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


class Tree(dynamoxy.PydanticModel, table="trees"):
    """Recursive and nested models (core schema definitions), and a plain validator that takes info."""

    tree_id: Annotated[str, dynamoxy.PartitionKey(), pydantic.AfterValidator(str.upper)]
    parent: Tree | None = None
    address: Address | None = None
    label: Annotated[str, pydantic.PlainValidator(lambda value, info: f"{value}:{info.field_name}")] = ""

    @pydantic.model_validator(mode="after")
    def needs_label(self) -> Tree:
        if not self.label:
            raise ValueError("needs a label")
        return self

    @pydantic.model_validator(mode="before")
    @classmethod
    def needs_data(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            raise ValueError("needs a dict")
        return data


def test_values_outside_instances_run_the_fields_schema() -> None:
    schema = schema_of(Tree)
    # Through the core schema's definitions, without the model validators (which need the data or
    # the instance): one of mode="after" wraps the model, one of mode="before" its fields.
    assert schema.key_from(("t1",), {}) == {"tree_id": "T1"}
    assert schema.fields["address"].validate({"street": "Main"}) == Address(street="Main")
    with pytest.raises(ValueError, match=r"street: Field required"):  # where, for nested values
        schema.fields["address"].validate({"city": "Oslo"})
    parent = Tree(tree_id="p", label="x")
    assert schema.fields["parent"].validate(parent) is parent
    # A plain validator that takes a ValidationInfo cannot be left out: the codec checks the value.
    assert schema.fields["label"].validate("x") == "x"
    with pytest.raises(ValueError, match="expected str"):
        schema.fields["label"].validate(5)


def test_core_schemas_of_another_layout_leave_the_type_check(monkeypatch: pytest.MonkeyPatch) -> None:
    class Note(dynamoxy.PydanticModel, table="notes"):
        note_id: Annotated[str, dynamoxy.PartitionKey(), pydantic.AfterValidator(str.upper)]

    monkeypatch.setattr(Note, "__pydantic_core_schema__", {"type": "model"})  # no "schema"
    assert schema_of(Note).key_from(("n1",), {}) == {"note_id": "n1"}


def test_pydantic_errors_of_values_outside_instances_say_where() -> None:
    class Shelf(dynamoxy.PydanticModel, table="shelves"):
        shelf_id: Annotated[str, dynamoxy.PartitionKey()]
        sizes: list[Annotated[int, pydantic.Field(ge=0)]] = []  # noqa: RUF012 - a field: pydantic copies its default

    with pytest.raises(ValueError, match=r"^\[1\]: Input should be greater than or equal to 0$"):
        schema_of(Shelf).fields["sizes"].validate([1, -1])


def test_indexes_annotated_as_class_variables() -> None:
    # The form pydantic's mypy plugin accepts: pydantic keeps ClassVar values as class attributes.
    class Api(pydantic.BaseModel):
        title: str
        author: str

    class Post(Api, dynamoxy.PydanticModel, table="posts-classvar"):
        post_id: Annotated[str, dynamoxy.PartitionKey()]

        by_author: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="author")
        by_title = dynamoxy.GlobalIndex(partition_key="title")

    class Draft(Post, table="posts-classvar"):
        reviewer: str | None = None

    for model in (Post, Draft):
        assert sorted(schema_of(model).indexes) == ["by_author", "by_title"]
        assert "by_author" not in model.model_fields
    assert Post.by_author.name == "by_author"
    assert Draft(post_id="p1", title="T", author="ada").title == "T"


class Flags(pydantic.BaseModel):
    flags: dict[str, int] = pydantic.Field(default_factory=dict)


class FlagsHolder(dynamoxy.PydanticModel, table="flags"):
    holder_id: Annotated[str, dynamoxy.PartitionKey()]
    preferences: Flags = Flags()
    counts: dict[str, int] = pydantic.Field(default_factory=dict)


async def test_an_empty_map_key_that_pydantic_let_through_names_its_field() -> None:
    holders = dynamoxy.testing.memory_client(tables=(FlagsHolder,)).model(FlagsHolder)
    with pytest.raises(dynamoxy.ValidationError, match=r"preferences.*flags: a map key must not be empty"):
        await holders.create(FlagsHolder(holder_id="h1", preferences=Flags(flags={"": 1})))
    holder = FlagsHolder(holder_id="h1")
    holder.counts[""] = 1  # in place: nothing validates it
    with pytest.raises(dynamoxy.ValidationError, match=r"counts: a map key must not be empty"):
        await holders.create(holder)
