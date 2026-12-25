"""What an update by key knows of an item, and what it reads for the attributes that a template makes (#546, #560).

The fields of the key and the values that the actions set are known. Any other field is the item's: an upsert reads the
item before it stores what it makes of such a field's default, as the item may be older than the template.
"""

from __future__ import annotations

import asyncio
import itertools
import uuid
from collections import Counter
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, GlobalIndex, Model, PydanticModel, field, partition_key, sort_key, testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


def slug_of(data: dict[str, Any]) -> str:
    return data["title"].lower().replace(" ", "-")


class Page(Model, table="known-pages"):
    site: Attr[str] = partition_key()
    page: Attr[str] = sort_key()
    title: Attr[str] = field(default="t")
    slug: Attr[str] = field(default="s")  # (only pydantic's factories take data)
    status: Attr[str] = field(default="new")
    note: Attr[str | None] = field(default=None)
    views: Attr[int] = field(default=0)
    title_key: Attr[str] = field(template="TITLE#{title}")
    slug_key: Attr[str] = field(template="SLUG#{slug}")
    scope: Attr[str] = field(template="{site}#{status}")
    home: Attr[str] = field(template="HOME#{site}")
    note_key: Attr[str | None] = field(template="NOTE#{note}")

    by_title = GlobalIndex(partition_key=title_key)


class PydanticPage(PydanticModel, table="known-pages-pydantic"):
    site: Annotated[str, dynamoxy.PartitionKey()]
    page: Annotated[str, dynamoxy.SortKey()]
    title: str = "t"
    slug: str = pydantic.Field(default_factory=slug_of)
    status: str = "new"
    note: str | None = None
    views: int = 0
    title_key: Annotated[str | None, dynamoxy.Template("TITLE#{title}")] = None
    slug_key: Annotated[str | None, dynamoxy.Template("SLUG#{slug}")] = None
    scope: Annotated[str | None, dynamoxy.Template("{site}#{status}")] = None
    home: Annotated[str | None, dynamoxy.Template("HOME#{site}")] = None
    note_key: Annotated[str | None, dynamoxy.Template("NOTE#{note}")] = None

    by_title = GlobalIndex(partition_key="title_key")


MODELS = [Page, PydanticPage]
KEY = {"site": "s1", "page": "p1"}
DERIVED = ("title_key", "slug_key", "scope", "home", "note_key")


@pytest.fixture
async def tables(client: dynamoxy.Client) -> dynamoxy.Client:
    await client.create_tables(*MODELS)
    return client


def requests(client: dynamoxy.Client) -> Counter[str]:
    """Counts the calls of ``client`` from now on, by operation."""
    counted: Counter[str] = Counter()

    async def count(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        counted[request.operation] += 1
        return await call_next(request)

    client.use(count)
    return counted


def before_first(client: dynamoxy.Client, operations: set[str], act: Callable[[], Awaitable[Any]]) -> None:
    """Runs ``act`` once, right before the first call of one of ``operations`` is sent."""
    acted = False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal acted
        if request.operation in operations and not acted:
            acted = True
            await act()
        return await call_next(request)

    client.use(middleware)


async def stored(repository: dynamoxy.Repository[Any], key: dict[str, Any] | None = None) -> dict[str, Any]:
    item = await repository.table.get(key or KEY, consistent=True)
    assert item is not None
    return item


async def fits(repository: dynamoxy.Repository[Any], key: dict[str, Any] | None = None) -> dict[str, Any]:
    """Checks that the derived attributes are what a ``save()`` of the item as it reads would store."""
    item = await stored(repository, key)
    page = await repository.get_or_raise(key or KEY, consistent=True)
    schema = repository.schema
    values = schema.values(page)
    made = {name: schema.render_template(schema.fields[name], values) for name in DERIVED}
    if repository.model_class is PydanticPage and "slug_key" not in item:
        del made["slug_key"]  # its default is made of the title by who reads the item: an upsert by key stores none
    assert {name: item.get(name) for name in made} == made
    return item


async def by_key(repository: dynamoxy.Repository[Any], *actions: Any, **options: Any) -> None:
    await repository.update(KEY, *actions, **options)


async def of_one_made_here(repository: dynamoxy.Repository[Any], *actions: Any, **options: Any) -> None:
    await repository.update(repository.model_class(**KEY, title="Mine", slug="mine"), *actions, **options)


async def with_a_token(repository: dynamoxy.Repository[Any], *actions: Any, **options: Any) -> None:
    await repository.update(KEY, *actions, token=str(uuid.uuid4()), **options)


async def in_a_transaction(repository: dynamoxy.Repository[Any], *actions: Any, **options: Any) -> None:
    async with repository.client.transaction() as tx:
        tx.update(KEY, *actions, model=repository.model_class, **options)


CALLS = (by_key, of_one_made_here, with_a_token, in_a_transaction)


@pytest.mark.parametrize("call", CALLS)
@pytest.mark.parametrize("model", MODELS)
async def test_an_upsert_makes_the_attributes_of_an_older_item_from_its_own_values(
    tables: dynamoxy.Client, model: type[Any], call: Any
) -> None:
    repository = tables.model(model)
    await repository.table.put({**KEY, "title": "Old", "slug": "older", "status": "paid"})
    await call(repository, F("views").set(1), upsert=True)
    item = await fits(repository)
    assert (item["title"], item["title_key"]) == ("Old", "TITLE#Old")
    if model is Page:
        assert item["slug_key"] == "SLUG#older"
    assert (item["scope"], item["home"], item["views"]) == ("s1#paid", "HOME#s1", 1)


@pytest.mark.parametrize("model", MODELS)
async def test_an_upsert_that_sets_what_a_default_is_made_of_keeps_the_items_own(
    tables: dynamoxy.Client, model: type[Any]
) -> None:
    """The issue's second case: ``slug`` is made of ``title``, and the item has one."""
    repository = tables.model(model)
    await repository.table.put({**KEY, "title": "Old", "slug": "old"})
    await repository.update(KEY, F("title").set("New One"), upsert=True)
    item = await fits(repository)
    assert (item["title_key"], item["slug"], item["slug_key"]) == ("TITLE#New One", "old", "SLUG#old")
    await repository.delete(KEY)
    await repository.update(KEY, F("title").set("New One"), upsert=True)
    assert (await fits(repository))["slug_key"] == ("SLUG#new-one" if model is PydanticPage else "SLUG#s")


@pytest.mark.parametrize("call", CALLS)
@pytest.mark.parametrize("model", MODELS)
async def test_an_upsert_that_creates_the_item_makes_them_of_the_defaults(
    tables: dynamoxy.Client, model: type[Any], call: Any
) -> None:
    repository = tables.model(model)
    await call(repository, F("views").add(1), upsert=True)
    item = await fits(repository)
    assert item["title_key"] == ("TITLE#Mine" if call is of_one_made_here else "TITLE#t")
    assert (item["scope"], item["home"]) == ("s1#new", "HOME#s1"), "the key's own values are in them"


@pytest.mark.parametrize("stored_fields", range(16))
@pytest.mark.parametrize("model", MODELS)
async def test_whatever_an_item_holds_its_attributes_fit_it(model: type[Any], stored_fields: int) -> None:
    """Items with and without each field and each attribute, and upserts that set each of the fields or not."""
    async with testing.memory_client(tables=(model,)) as client:
        repository = client.model(model)
        own = {"title": "Old", "slug": "older", "status": "paid", "note": "n"}
        made = {"title_key": "TITLE#Old", "slug_key": "SLUG#older", "scope": "s1#paid", "note_key": "NOTE#n"}
        # (Pydantic's factory of a slug reads the title: an upsert by key leaves it to who reads the item.)
        made_of_nothing = {"note_key", "slug_key"} if model is PydanticPage else {"note_key"}
        fields = [name for place, name in enumerate(own) if stored_fields >> place & 1]
        attributes = [name for name, field in zip(made, own, strict=True) if field in fields]
        for count in range(len(attributes) + 1):
            for held in itertools.combinations(attributes, count):
                for sets in itertools.chain.from_iterable(itertools.combinations(own, size) for size in range(3)):
                    for call in (by_key, of_one_made_here, in_a_transaction):
                        item = {**KEY, **{name: own[name] for name in fields}, **{name: made[name] for name in held}}
                        await repository.table.put(item)
                        await call(repository, F("views").add(1), *(F(name).set("Set") for name in sets), upsert=True)
                        now = await stored(repository)
                        assert {name: now[name] for name in fields if name not in sets} == {
                            name: own[name] for name in fields if name not in sets
                        }
                        page = await repository.get_or_raise(KEY, consistent=True)
                        for name, text in made.items():
                            field = list(own)[list(made).index(name)]
                            wanted = text.replace(own[field], str(getattr(page, field)))
                            # Never wrong, and missing only where a created item has none either.
                            missing = now.get(name) is None and name in made_of_nothing and field not in sets
                            assert now.get(name) == wanted or missing, (item, sets, now)


@pytest.mark.parametrize("model", MODELS)
async def test_only_an_upsert_that_needs_the_item_reads_it(tables: dynamoxy.Client, model: type[Any]) -> None:
    repository = tables.model(model)
    known = [F("title").set("a"), F("slug").set("b"), F("status").set("c")]
    counted = requests(tables)
    for _ in range(2):  # it creates the item, and changes it
        await repository.update(KEY, *known, upsert=True)
    assert counted == {"UpdateItem": 2}, "the key and the actions say all that the attributes are made of"
    await fits(repository)
    counted.clear()
    await repository.update(KEY, F("views").add(1), upsert=True)
    assert counted == {"UpdateItem": 1}, "nor if the item has the attributes, which is the condition"
    counted.clear()
    await repository.table.put({**KEY, "title": "Old"})
    counted.clear()
    for _ in range(2):
        await repository.update(KEY, F("views").add(1), upsert=True)
    assert counted == {"GetItem": 1, "UpdateItem": 3}, "refused, read, and made for that item: once"
    assert (await fits(repository))["views"] == 2
    loaded = await repository.get_or_raise(KEY, consistent=True)
    counted.clear()
    await repository.update(loaded, F("views").add(1), upsert=True)
    assert counted == {"UpdateItem": 1}, "a loaded instance has read it"


@pytest.mark.parametrize("model", MODELS)
async def test_a_repeat_with_its_token_counts_once(tables: dynamoxy.Client, model: type[Any]) -> None:
    """Whether the first call created the item or not, and whatever was written since: it is one request."""
    repository = tables.model(model)
    for _ in range(2):
        token = str(uuid.uuid4())
        views = (await repository.table.get(KEY, consistent=True) or {}).get("views", 0)
        await repository.update(KEY, F("views").add(1), upsert=True, token=token)
        await repository.update(KEY, F("status").set("theirs"))
        await repository.update(KEY, F("views").add(1), upsert=True, token=token)
        assert (await fits(repository))["views"] == views + 1


@pytest.mark.parametrize("model", MODELS)
async def test_upserts_at_once_create_one_item(tables: dynamoxy.Client, model: type[Any]) -> None:
    repository = tables.model(model)
    await asyncio.gather(*(repository.update(KEY, F("views").add(1), upsert=True) for _ in range(20)))
    assert (await fits(repository))["views"] == 20


async def test_a_condition_that_fails_says_so(tables: dynamoxy.Client) -> None:
    repository = tables.model(Page)
    await repository.table.put({**KEY, "title": "Old"})
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await repository.update(KEY, F("views").add(1), upsert=True, condition=Page.status == "paid")
    assert "retry" not in str(caught.value)
    assert (await stored(repository)).keys() == {*KEY, "title"}


@pytest.mark.parametrize("call", [by_key, in_a_transaction, of_one_made_here])
@pytest.mark.parametrize("model", MODELS)
async def test_what_the_key_gives_is_not_read(tables: dynamoxy.Client, model: type[Any], call: Any) -> None:
    repository = tables.model(model)
    await repository.create(model(**KEY, title="One"))
    counted = requests(tables)
    await call(repository, F("status").set("paid"))
    if call is not in_a_transaction:
        assert counted == {"UpdateItem": 1}
    assert counted["GetItem"] == 0
    assert (await fits(repository))["scope"] == "s1#paid"
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await repository.update({**KEY, "page": "none"}, F("status").set("paid"))


async def test_the_values_given_for_a_templated_key_are_not_read(tables: dynamoxy.Client) -> None:
    class Bill(Model, table="known-bills"):
        pk: Attr[str] = partition_key(template="T#{tenant}")
        sk: Attr[str] = sort_key(template="B#{at:%Y-%m}#{number:06d}")
        tenant: Attr[str]
        number: Attr[int]
        at: Attr[datetime]
        status: Attr[str] = field(default="new")
        scope: Attr[str] = field(template="{tenant}#{number}#{status}")
        month: Attr[str] = field(template="{at:%d}#{status}")

    bills = tables.model(Bill)
    await tables.create_tables(Bill)
    at = datetime(2026, 12, 25, tzinfo=UTC)
    bill = await bills.create(Bill(tenant="t", number=7, at=at))
    counted = requests(tables)
    await bills.update({"tenant": "t", "number": 7, "at": at.replace(day=1)}, Bill.status.set("paid"))
    assert counted == {"GetItem": 1, "UpdateItem": 1}, "the key says a part of the time only"
    item = await stored(bills, {"pk": bill.pk, "sk": bill.sk})
    assert (item["scope"], item["month"]) == ("t#7#paid", "25#paid")


@pytest.mark.parametrize("from_key", [True, "if_missing"])
async def test_the_values_read_from_a_key_are_not_read_again(tables: dynamoxy.Client, from_key: Any) -> None:
    class Event(Model, table=f"known-events-{str(from_key).lower()}"):
        pk: Attr[str] = partition_key(template="T#{tenant}")
        sk: Attr[str] = sort_key(template="E#{number:06d}")
        tenant: Attr[str] = field(from_key=from_key)
        number: Attr[int] = field(from_key=from_key)
        status: Attr[str] = field(default="new")
        scope: Attr[str] = field(template="{tenant}#{number}#{status}")

    await tables.create_tables(Event)
    events = tables.model(Event)
    await events.create(Event(tenant="t", number=7))
    key = {"pk": "T#t", "sk": "E#000007"}
    counted = requests(tables)
    for count, target in enumerate([key, {"tenant": "t", "number": 7}], 1):
        await events.update(target, Event.status.set(f"s{count}"))
        await events.update(target, Event.status.set(f"s{count}"), upsert=True)
        assert counted == {"UpdateItem": 2 * count}
        assert (await events.table.get(key, consistent=True) or {})["scope"] == f"t#7#s{count}"
        del counted["GetItem"]


@pytest.mark.parametrize("call", [by_key, of_one_made_here, with_a_token, in_a_transaction])
@pytest.mark.parametrize("theirs", ["title", "delete", "an older put", "create"])
@pytest.mark.parametrize("model", MODELS)
async def test_another_writer_between_the_read_and_the_write(
    tables: dynamoxy.Client, model: type[Any], theirs: str, call: Any
) -> None:
    """The upsert is made for the item as the other writer left it."""
    repository = tables.model(model)
    if theirs in {"title", "delete"}:
        await repository.table.put({**KEY, "title": "Old", "slug": "older", "status": "paid"})
    elif theirs == "an older put":
        await repository.create(model(**KEY, title="Old", slug="older"))

    async def act() -> None:
        if theirs == "title":
            await repository.table.put({**KEY, "title": "Theirs", "slug": "theirs"})
        elif theirs == "delete":
            await repository.delete(KEY)
        elif theirs == "an older put":  # by a version of the application whose model lacks the attributes
            await repository.table.put({**KEY, "title": "Theirs", "slug": "theirs"})
        else:
            await repository.create(model(**KEY, title="Theirs", slug="theirs"))

    before_first(tables, {"UpdateItem", "TransactWriteItems"}, act)
    if call in (in_a_transaction, with_a_token) and theirs != "create":  # these are not made anew: the caller does it
        with pytest.raises((dynamoxy.TransactionCanceledError, dynamoxy.ConditionalCheckFailedError)):
            await call(repository, F("views").add(1), upsert=True)
    await call(repository, F("views").add(1), upsert=True)
    item = await fits(repository)
    assert item["views"] == 1
    if theirs != "delete":
        assert item["title_key"] == "TITLE#Theirs"
