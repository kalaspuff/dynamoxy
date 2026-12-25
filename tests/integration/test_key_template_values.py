"""Values that key templates read (ADR 0037): separators in values, and stored keys given directly."""

from __future__ import annotations

import enum
import inspect
import uuid
from collections.abc import Callable
from typing import Annotated

import pytest
from pydantic import Field

import dynamoxy
from dynamoxy import Attr, F, KeyTemplate, Model, PartitionKey, PydanticModel, SortKey, field, partition_key, sort_key
from dynamoxy.schema import schema_of


class Basket(Model, table="baskets-301", entity="Basket"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="BASKET#{basket_id}")
    customer_id: Attr[str]
    basket_id: Attr[str]
    note: Attr[str] = field(default="")


class Slot(Model, table="baskets-301", entity="Slot"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="BASKET#{basket_id}#SLOT#{n}")
    customer_id: Attr[str]
    basket_id: Attr[str]
    n: Attr[int]
    product: Attr[str] = field(default="")


class Member(Model, table="members-301", entity="Member"):
    """A partition template with two fields, and a derived index key."""

    pk: Attr[str] = partition_key(template="ORG#{org}#USER#{user}")
    sk: Attr[str] = sort_key(template="PROFILE")
    org: Attr[str]
    user: Attr[str]
    team: Attr[str] = field(default="none")
    gsi1pk: Attr[str] = field(template="TEAM#{team}")


class Color(enum.StrEnum):
    RED = "red"


class File(Model, table="files-301", entity="File"):
    """A layout whose values hold the separator, allowed for one field."""

    pk: Attr[str] = partition_key(template=KeyTemplate("DRIVE#{drive}", allow_separators=["drive"]))
    sk: Attr[str] = sort_key(template=KeyTemplate("FILE#{path}#{color}", allow_separators=["path"]))
    drive: Attr[str]
    path: Attr[str]
    color: Attr[Color] = field(default=Color.RED)


class Seat(Model, table="seats-520"):
    """A layout whose keys tell two sets of values apart by nothing, kept by name (ADR 0067)."""

    pk: Attr[str] = partition_key(template=KeyTemplate("T{tenant}U{user}", allow_ambiguous=True))
    tenant: Attr[str]
    user: Attr[str]


class Shop(Model, table="baskets-301", entity="Shop"):
    pk: Attr[str] = partition_key(template="SHOP#{shop_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    shop_id: Attr[str]
    name: Attr[str] = field(default="")


class Store(PydanticModel, table="baskets-301", entity="Store"):
    pk: Annotated[str, PartitionKey(template="STORE#{store_id}")] = Field(default="", init=False)
    sk: Annotated[str, SortKey(template="ITEM#{item_id}")] = Field(default="", init=False)
    store_id: str
    item_id: str


async def _run(call: Callable[[], object]) -> None:
    result = call()
    if inspect.isawaitable(result):
        await result


SEPARATOR = r"must not contain '#', which separates the values of the key template"


async def test_a_value_holding_the_separator_cannot_address_another_entitys_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Basket, Member)
    slot = await Slot.create(client, customer_id="c1", basket_id="5", n=1, product="tea")
    assert slot.sk == "BASKET#5#SLOT#1"
    # Basket(basket_id="5#SLOT#1") would render the slot's key, and a put would replace the slot.
    with pytest.raises(dynamoxy.ValidationError, match=rf"basket_id: {SEPARATOR} 'BASKET#{{basket_id}}'") as caught:
        Basket(customer_id="c1", basket_id="5#SLOT#1")
    assert caught.value.errors[0].path == "basket_id"
    assert "5#SLOT#1" not in str(caught.value), "the message names the separator, not the value"
    basket = Basket(customer_id="c1", basket_id="5")
    with pytest.raises(dynamoxy.ValidationError, match=SEPARATOR):
        basket.basket_id = "5#SLOT#1"
    # Keys built from field values, of reads and writes alike.
    for call in (
        lambda: Basket.key(Basket.customer_id.eq("c1"), Basket.basket_id.eq("5#SLOT#1")),
        lambda: client.model(Basket).get(Basket.customer_id.eq("c1"), Basket.basket_id.eq("5#SLOT#1")),
        lambda: client.model(Basket).delete(Basket.key(Basket.customer_id.eq("c1#x"), Basket.basket_id.eq("5"))),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=SEPARATOR):
            await _run(call)
    stored = await Slot.get(client, Slot.customer_id.eq("c1"), Slot.basket_id.eq("5"), Slot.n.eq(1))
    assert stored is not None
    assert stored.product == "tea"
    # Two fields of one partition template: (a, b#USER#c) and (a#USER#b, c) would be one key.
    with pytest.raises(dynamoxy.ValidationError, match=r"user: must not contain '#'"):
        await Member.create(client, org="a", user="b#USER#c")
    with pytest.raises(dynamoxy.ValidationError, match=r"org: must not contain '#'"):
        await Member.create(client, org="a#USER#b", user="c")
    # A derived index key reads the field too: updates of it are checked as writes are.
    member = await Member.create(client, org="a", user="b")
    with pytest.raises(dynamoxy.ValidationError, match=r"team: must not contain '#'.*'TEAM#\{team\}'"):
        await client.model(Member).update(member, Member.team.set("x#y"))
    assert (await client.model(Member).get_or_raise(Member.org.eq("a"), Member.user.eq("b"))).team == "none"


async def test_allowed_separators_enums_and_other_characters(client: dynamoxy.Client) -> None:
    await client.create_tables(File, Basket)
    file = await File.create(client, drive="d#1", path="docs#2026#plan.md")
    assert (file.pk, file.sk) == ("DRIVE#d#1", "FILE#docs#2026#plan.md#red")
    assert (
        await File.get(client, File.drive.eq("d#1"), File.path.eq("docs#2026#plan.md"), File.color.eq(Color.RED))
        == file
    )
    # Characters the template does not use are values like any other.
    basket = await Basket.create(client, customer_id="ada@example.com", basket_id="2026-12-16/a b")
    assert basket.sk == "BASKET#2026-12-16/a b"
    assert repr(schema_of(File).fields["sk"].template) == (
        "KeyTemplate('FILE#{path}#{color}', allow_separators=['path'])"
    )


def test_allow_separators_names_fields_of_the_template() -> None:
    with pytest.raises(ValueError, match=r"allow_separators names nope, which it does not read"):
        KeyTemplate("FILE#{path}", allow_separators=["nope"])
    with pytest.raises(ValueError, match=r"allow_separators is a list of field names, not a str"):
        KeyTemplate("FILE#{path}", allow_separators="path")
    assert KeyTemplate("ORG#{org}-{user}::{x}").separators == "#-:"
    assert KeyTemplate("PROFILE").fits("PROFILE")
    assert not KeyTemplate("PROFILE").fits("PROFILE2")
    template = KeyTemplate("A#{a}#B#{b}")
    assert template.fits("A#1#B#")
    assert template.fits("A#x\ny#B#2")
    assert not template.fits("A#1")
    assert not template.fits("1#B#2")


async def test_pydantic_models_refuse_separators_on_writes_and_keys(client: dynamoxy.Client) -> None:
    await client.create_tables(Store)
    store = Store(store_id="s1", item_id="i#2")
    with pytest.raises(dynamoxy.ValidationError, match=r"item_id: must not contain '#'"):
        await client.model(Store).put(store)
    with pytest.raises(dynamoxy.ValidationError, match=r"item_id: must not contain '#'"):
        Store.key(dynamoxy.attr(Store.store_id).eq("s1"), dynamoxy.attr(Store.item_id).eq("i#2"))
    assert (
        await client.model(Store).get(dynamoxy.attr(Store.store_id).eq("s1"), dynamoxy.attr(Store.item_id).eq("i2"))
        is None
    )


async def test_items_stored_with_a_separator_in_a_value_still_read(client: dynamoxy.Client) -> None:
    # Items written before ADR 0037 (or by another writer) read as before.
    await client.create_tables(Basket)
    raw = client.model(Basket).table
    item = {"pk": "CUSTOMER#c1", "sk": "BASKET#a#b", "_type": "Basket", "customer_id": "c1", "basket_id": "a#b"}
    await raw.put(item)
    found = await Basket.query(client, Basket.customer_id.eq("c1")).all()
    assert [basket.basket_id for basket in found] == ["a#b"]
    assert await Basket.get(client, Basket.pk.eq("CUSTOMER#c1"), Basket.sk.eq("BASKET#a#b")) == found[0]
    with pytest.raises(dynamoxy.ValidationError, match=SEPARATOR):
        await client.model(Basket).save(found[0])  # writing the value again is refused


async def test_stored_keys_given_directly_must_fit_their_templates(client: dynamoxy.Client) -> None:
    await client.create_tables(Shop)
    shops = client.model(Shop)
    shop = await shops.create(Shop(shop_id="s1", name="Tea"))
    # The stored key, or the fields of its template.
    assert (
        Shop.key(Shop.pk.eq("SHOP#s1"), Shop.sk.eq("PROFILE"))
        == Shop.key(Shop.shop_id.eq("s1"))
        == {"pk": "SHOP#s1", "sk": "PROFILE"}
    )
    assert await shops.get(Shop.pk.eq("SHOP#s1"), Shop.sk.eq("PROFILE")) == shop
    assert await shops.get(Shop.shop_id.eq("s1")) == shop
    # A field value where the stored key belongs addresses no item the model writes: refused.
    template = r"Shop\.pk: does not have the form of its template 'SHOP#\{shop_id\}'.*pass Shop\.shop_id\.eq\(\.\.\.\)"
    for call in (
        lambda: Shop.key(Shop.pk.eq("s1")),
        lambda: Shop.key(Shop.sk.eq("PROFILE"), Shop.pk.eq("s1")),
        lambda: shops.get(Shop.pk.eq("s1"), Shop.sk.eq("PROFILE")),
        lambda: shops.exists(Shop.pk.eq("s1")),
        lambda: shops.delete({"pk": "s1", "sk": "PROFILE"}),
        lambda: shops.update({"pk": "s1", "sk": "PROFILE"}, Shop.name.set("x")),
        lambda: Shop.query(client, Shop.pk.eq("s1")),
        lambda: Shop.query(client, key={"pk": "s1"}),
    ):
        with pytest.raises(dynamoxy.ValidationError, match=template) as caught:
            await _run(call)
        assert caught.value.errors[0].path == "pk"
    with pytest.raises(dynamoxy.ValidationError, match=r"Shop\.sk: must be 'PROFILE', the template's value"):
        Shop.key(Shop.pk.eq("SHOP#s1"), Shop.sk.eq("X"))
    with pytest.raises(dynamoxy.ValidationError, match=r"Shop\.sk: must be 'PROFILE'"):
        Shop.key(Shop.shop_id.eq("s1"), Shop.sk.eq("X"))
    assert (await shops.get_or_raise(Shop.shop_id.eq("s1"))).name == "Tea"


class Account(Model, table="accounts-301", entity="Account"):
    """A plain partition key that an index key template reads."""

    account_id: Attr[str] = partition_key()
    gsi1pk: Attr[str] = field(template="ACCOUNT#{account_id}")


async def test_set_if_not_exists_is_checked_as_set_is(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    member = await Member.create(client, org="a", user="b")
    await client.model(Member).update(member, Member.team.remove())
    with pytest.raises(dynamoxy.ValidationError, match=r"team: must not contain '#'"):
        await client.model(Member).update(member, Member.team.set_if_not_exists("x#y"))
    assert (await client.model(Member).get_or_raise(Member.org.eq("a"), Member.user.eq("b"))).team == "none"


async def test_a_plain_key_that_a_template_reads_still_addresses_stored_items(client: dynamoxy.Client) -> None:
    # An item stored with a separator in its plain key: reads, updates and deletes by the value
    # address it; new writes of the value are refused, since its index key would be ambiguous.
    await client.create_tables(Account)
    accounts = client.model(Account)
    await accounts.table.put({"account_id": "a#b", "gsi1pk": "ACCOUNT#a#b", "_type": "Account"})
    assert (await accounts.get(Account.account_id.eq("a#b"))) is not None
    assert (await accounts.get(Account.account_id.eq("a#b"))) is not None
    assert Account.key(Account.account_id.eq("a#b")) == {"account_id": "a#b"}
    await accounts.delete("a#b")
    assert await accounts.get(Account.account_id.eq("a#b")) is None
    with pytest.raises(dynamoxy.ValidationError, match=r"account_id: must not contain '#'"):
        await Account.create(client, account_id="c#d")


def test_fits_takes_linear_time_on_values_that_do_not_fit() -> None:
    template = KeyTemplate("CODE#{a}#{b}#{c}#{d}#END")
    assert template.fits("CODE#1#2#3#4#END")
    assert template.fits("CODE#####END")
    assert not template.fits("CODE####END")
    assert not template.fits("CODE#" + "#" * 200_000)  # the regular expression took minutes for 800
    assert KeyTemplate("A{a}A").fits("AA")
    assert not KeyTemplate("AB{a}BA").fits("ABA")


async def test_a_template_kept_by_name_reads_and_writes_the_keys_it_has(client: dynamoxy.Client) -> None:
    await client.create_tables(Seat)
    seats = client.model(Seat)
    await seats.put(Seat(tenant="1", user="2U3"))
    assert await seats.exists(Seat.pk.eq("T1U2U3"))
    # What the application takes on with allow_ambiguous=True, and what other templates are refused for.
    other = await seats.get_or_raise(Seat.tenant.eq("1U2"), Seat.user.eq("3"))
    assert (other.tenant, other.user) == ("1", "2U3")


class Ranked(Model, table="ranked-520"):
    player_id: Attr[str] = partition_key()
    points: Attr[int] = field(ge=0, le=999)
    bonus: Attr[int] = field(default=0, le=10)
    player: Attr[str] = field()
    rank: Attr[str] = field(template="P{points:03d}{player}", unique=True)


class PydanticRanked(PydanticModel, table="pydantic-ranked-520"):
    player_id: Annotated[str, PartitionKey()]
    points: Annotated[int, Field(ge=0, le=999)]
    bonus: Annotated[int, Field(le=10)] = 0
    player: str
    rank: Annotated[str, dynamoxy.Unique(), dynamoxy.Template("P{points:03d}{player}")] = ""


@pytest.mark.parametrize("model", [Ranked, PydanticRanked])
async def test_arithmetic_cannot_break_the_bounds_that_a_key_relies_on(
    client: dynamoxy.Client, model: type[Ranked]
) -> None:
    """``P1010ann`` would be of 1010 and ``ann``, and of 101 and ``0ann`` (ADR 0067)."""
    ranked = dynamoxy.Repository(client, model)
    await ranked.create_table()
    assert schema_of(model).fields["rank"].relies_on == ("points",)
    first = model(player_id="1", points=100, player="ann")
    await ranked.put(first)
    key = model.player_id.eq("1")
    add = F("points").add(910)
    with pytest.raises(dynamoxy.ValidationError, match=r"points: .*less than or equal to 999 \(the rank of two items"):
        await ranked.update(key, add)
    with pytest.raises(dynamoxy.ValidationError, match="points"):
        await ranked.update(first, add)
    with pytest.raises(dynamoxy.ValidationError, match="points"):
        await ranked.update(key, add, F("player").set("ann"), upsert=True)
    with pytest.raises(dynamoxy.ValidationError, match="points"):
        async with client.transaction() as tx:
            tx.update(key, add)
    stored = await ranked.get(key)
    assert stored is not None
    assert (stored.points, stored.rank) == (100, "P100ann")
    updated = await ranked.update(key, F("points").add(899))
    assert updated.rank == "P999ann"


@pytest.mark.parametrize("model", [Ranked, PydanticRanked])
async def test_an_instance_behind_its_item_is_not_refused_for_what_it_holds(
    client: dynamoxy.Client, model: type[Ranked]
) -> None:
    ranked = dynamoxy.Repository(client, model)
    await ranked.create_table()
    await ranked.put(model(player_id="1", points=0, player="ann"))
    for write in ("update", "transaction"):
        await ranked.update(model.player_id.eq("1"), F("points").set(0))
        loaded = await ranked.get(model.player_id.eq("1"))
        assert loaded is not None
        await ranked.update(model.player_id.eq("1"), F("points").set(100))  # by another writer
        if write == "update":
            await ranked.update(loaded, F("points").add(-1))
        else:
            async with client.transaction() as tx:
                tx.update(loaded, F("points").add(-1))
        stored = await ranked.get(model.player_id.eq("1"))
        assert stored is not None
        assert (stored.points, stored.rank, loaded.points) == (99, "P099ann", 99)
    # The other way round, the item refuses what the instance would allow.
    await ranked.update(model.player_id.eq("1"), F("points").set(999))
    with pytest.raises(dynamoxy.ValidationError, match="points"):
        await ranked.update(loaded, F("points").add(1))


class PerTenant(Model, table="per-tenant-values"):
    """A unique value per tenant, whose template reads a key field that has no template itself."""

    tenant: Attr[str] = partition_key()
    user: Attr[str] = sort_key()
    email: Attr[str] = field(default="")
    tenant_email: Attr[str] = field(template="EMAIL#{tenant}#{email}", unique=True)


async def test_an_upsert_by_key_creates_no_item_whose_key_holds_a_separator(client: dynamoxy.Client) -> None:
    await client.create_tables(PerTenant)
    users = client.model(PerTenant)
    key = (PerTenant.tenant.eq("t#a"), PerTenant.user.eq("1"))

    async def in_transaction() -> None:
        async with client.transaction() as tx:
            tx.update(key, PerTenant.email.set("c"), upsert=True)

    for upsert in (
        lambda: users.update(key, PerTenant.email.set("c"), upsert=True),
        lambda: users.update(key, PerTenant.email.set("c"), upsert=True, token=uuid.uuid4().hex),
        lambda: users.patch(key, {"email": "c"}, fields=["email"], upsert=True),
        in_transaction,
    ):
        with pytest.raises(dynamoxy.ValidationError, match=r"^PerTenant\.tenant: must not contain '#'"):
            await upsert()
    assert await users.table.scan().all() == [], "neither the item nor a guard"
    # An item stored with such a key, before the template had its separator, can be updated.
    await users.table.put({"tenant": "t#a", "user": "1", "n": 1})
    updated = await users.update(key, PerTenant.email.set("c"), upsert=True)
    assert updated.tenant_email == "EMAIL#t#a#c"


class Place(dynamoxy.Document):
    city: Attr[str]


class Visit(Model, table="visits-301"):
    pk: Attr[str] = partition_key(template="PLACE#{place}#{n}")
    place: Attr[Place]
    n: Attr[int]


def test_the_text_of_a_document_in_a_key_holds_no_separator() -> None:
    assert Visit(place=Place(city="Oslo"), n=1).primary_key() == {"pk": "PLACE#{'city': 'Oslo'}#1"}
    with pytest.raises(dynamoxy.ValidationError, match="must not contain '#'"):
        Visit(place=Place(city="a#b"), n=1)
