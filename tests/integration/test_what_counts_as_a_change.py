"""What ADR 0066 takes for a change of the application's: not what a validator, a hook or a copy made of a value."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Annotated, Any, cast

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, Model, PydanticModel, field, partition_key, testing
from dynamoxy.codecs import Codec


class Contact(PydanticModel, table="changes-contacts"):
    model_config = pydantic.ConfigDict(str_strip_whitespace=True)

    contact_id: Annotated[str, dynamoxy.PartitionKey()]
    first: str = ""
    display: str = ""
    city: str = ""
    scores: list[int] = []  # noqa: RUF012 - pydantic copies defaults
    visits: int = 0

    @pydantic.field_validator("scores")
    @classmethod
    def in_order(cls, scores: list[int]) -> list[int]:
        return sorted(scores)

    @pydantic.model_validator(mode="after")
    def make_display(self) -> Contact:
        self.__dict__["display"] = f"<{self.first}>"
        return self


class VersionedContact(Contact, table="changes-versioned-contacts"):
    version: Annotated[str | None, dynamoxy.Version()] = None


STORED: dict[str, Any] = {
    "contact_id": "c1",
    "first": "Ada",
    "display": "<old>",
    "city": " Paris ",
    "scores": [3, 1, 2],
    "visits": 0,
}


@pytest.fixture(params=[Contact, VersionedContact])
async def contacts(request: pytest.FixtureRequest, client: dynamoxy.Client) -> Any:
    await client.create_tables(request.param)
    name = "changes-contacts" if request.param is Contact else "changes-versioned-contacts"
    extra = {} if request.param is Contact else {"version": uuid.uuid4().hex[:16]}
    await client.table(name).put(STORED | extra)
    return client.model(request.param)


async def test_what_a_pydantic_model_makes_of_a_value_as_it_is_read_is_no_change(contacts: Any) -> None:
    model = contacts.model_class
    key = model.contact_id.eq("c1")
    contact = await contacts.get_or_raise(key)
    assert (contact.display, contact.city, contact.scores) == ("<Ada>", "Paris", [1, 2, 3])
    await contacts.update(contact, model.first.set("Grace"))
    assert contact.display == "<Grace>"
    await contacts.update(contact, model.scores.append([0]))
    assert contact.scores == [0, 1, 2, 3]
    contact.visits = 5
    await contacts.save(contact)
    now = await contacts.get_or_raise(key, consistent=True)
    assert (now.first, now.display, now.city, now.visits) == ("Grace", "<Grace>", "Paris", 5)


async def test_another_writers_value_is_not_refused_for_one_that_a_pydantic_model_stripped(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Contact)
    await client.table("changes-contacts").put(STORED)
    contacts = client.model(Contact)
    fields: Any = Contact
    [contact] = await contacts.scan().all()
    await contacts.update(fields.contact_id.eq("c1"), fields.city.set("London"))
    await contacts.update(contact, fields.visits.add(1))
    assert contact.city == "London"
    contact.first = "Grace"
    await contacts.save(contact)


async def test_a_change_of_a_value_that_a_pydantic_model_changed_as_it_was_read_is_kept(contacts: Any) -> None:
    contact = await contacts.get_or_raise(contacts.model_class.contact_id.eq("c1"))
    contact.city = "Rome"
    contact.scores.append(9)
    await contacts.update(contact, contacts.model_class.visits.add(1))
    assert (contact.city, contact.scores) == ("Rome", [1, 2, 3, 9])


class Editor(PydanticModel, table="changes-editors"):
    """Its validators change what they are given."""

    editor_id: Annotated[str, dynamoxy.PartitionKey()]
    city: str = ""
    tags: list[str] = []  # noqa: RUF012 - pydantic copies defaults
    notes: Any = None
    visits: int = 0

    @pydantic.model_validator(mode="before")
    @classmethod
    def strip(cls, data: Any) -> Any:
        if isinstance(data, dict) and "city" in data:
            data["city"] = data["city"].strip()
        return data

    @pydantic.field_validator("tags", mode="before")
    @classmethod
    def sort_input(cls, tags: list[str]) -> list[str]:
        tags.sort()
        return tags

    @pydantic.field_validator("notes")
    @classmethod
    def sort_notes(cls, notes: Any) -> Any:
        if isinstance(notes, list):
            notes.sort()
        return notes


async def test_what_a_validator_changes_in_its_input_is_no_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Editor)
    table, fields, editors = client.table("changes-editors"), cast("Any", Editor), client.model(Editor)
    await table.put({"editor_id": "1", "city": " Rome ", "tags": ["b", "a"], "notes": ["d", "c"], "visits": 0})
    key = fields.editor_id.eq("1")
    editor = await editors.get_or_raise(key)
    assert (editor.city, editor.tags, editor.notes) == ("Rome", ["a", "b"], ["c", "d"])
    await editors.update(key, fields.city.set("London"), fields.notes.set(["f", "e"]))
    await editors.update(editor, fields.tags.append(["0"]))
    assert (editor.city, editor.tags, editor.notes) == ("London", ["0", "a", "b"], ["e", "f"])
    editor.tags.append("mine")
    await editors.update(editor, fields.visits.add(1))
    assert (editor.city, editor.tags, editor.visits) == ("London", ["0", "a", "b", "mine"], 1)
    await editors.save(editor)


class Money:
    """A type of the application's without ``__eq__``: two of the same amount are not equal to Python."""

    def __init__(self, cents: int) -> None:
        self.cents = cents


class MoneyCodec(Codec[Money]):
    def encode(self, value: Money) -> Any:
        return value.cents

    def decode(self, value: Any) -> Money:
        return Money(int(value))


class Account(Model, table="changes-accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[Money] = field(codec=MoneyCodec())
    note: Attr[str] = field(default="")
    changed_by: Attr[str] = field(default="")
    tags: Attr[list[str]] = field(default_factory=list)


@pytest.fixture
async def accounts(client: dynamoxy.Client) -> dynamoxy.Repository[Account]:
    await client.create_tables(Account)
    return client.model(Account)


@pytest.mark.parametrize("how", ["update", "token", "transaction", "patch", "patch with a hook"])
async def test_an_update_replaces_a_value_that_python_cannot_compare(
    client: dynamoxy.Client, accounts: dynamoxy.Repository[Account], how: str
) -> None:
    if how == "patch with a hook":
        client.hooks.add("before_save", lambda account, _: None, model=Account)
    account = await accounts.create(Account(account_id="a1", balance=Money(10)))
    action = Account.balance.set(Money(50))
    if how == "update":
        await accounts.update(account, action)
    elif how == "token":
        await accounts.update(account, action, token=uuid.uuid4().hex)
    elif how == "transaction":
        async with client.transaction() as tx:
            tx.update(account, action)
    else:
        await accounts.patch(account, {"balance": Money(50)}, fields=[Account.balance])
    assert account.balance.cents == 50
    assert dynamoxy.changes(account) == []
    await accounts.save(account)
    now = await accounts.get_or_raise(Account.account_id.eq("a1"), consistent=True)
    assert now.balance.cents == 50


async def test_a_value_that_a_hook_made_and_python_cannot_compare_is_no_change(
    client: dynamoxy.Client, accounts: dynamoxy.Repository[Account]
) -> None:
    def show(account: Account, _: Any) -> None:
        account.balance = Money(account.balance.cents * 100)

    await accounts.create(Account(account_id="a1", balance=Money(1)))
    client.hooks.add("after_load", show, model=Account)
    account = await accounts.get_or_raise(Account.account_id.eq("a1"))
    await accounts.update(Account.account_id.eq("a1"), Account.balance.set(Money(2)))
    await accounts.update(account, Account.note.set("seen"))
    assert account.balance.cents == 200


async def test_a_patch_replaces_what_its_hook_sets_too(
    client: dynamoxy.Client, accounts: dynamoxy.Repository[Account]
) -> None:
    """It was stored, and an AssertionError raised: the instance held an older value of the hook's."""
    account = await accounts.create(Account(account_id="a1", balance=Money(10)))
    await accounts.update(Account.account_id.eq("a1"), Account.note.set("theirs"))

    def sign(changed: Account, _: Any) -> None:
        changed.changed_by = f"hook of {changed.note}"

    client.hooks.add("before_save", sign, model=Account)
    account.note = "draft"
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await accounts.save(account, condition=Account.note == "nothing")
    assert account.changed_by == ""
    account.changed_by = "hook of draft"
    await accounts.patch(account, {"note": "mine"}, fields=[Account.note])
    assert (account.note, account.changed_by) == ("mine", "hook of mine")
    assert dynamoxy.changes(account) == []
    await accounts.save(account)


async def test_a_cut_patch_made_again_replaces_what_its_hook_sets_and_is_found_by_its_values(
    client: dynamoxy.Client, accounts: dynamoxy.Repository[Account]
) -> None:
    """Its value has no ``__eq__``: the same call was taken for another one."""
    account = await accounts.create(Account(account_id="a1", balance=Money(10)))
    client.hooks.add("before_save", lambda one, _: setattr(one, "changed_by", "hook"), model=Account)
    account.changed_by, account.tags = "me", ["mine"]
    writes = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal writes
        response = await call_next(request)
        written = request.operation in ("PutItem", "UpdateItem")
        writes += written
        if written and writes == 1:
            raise asyncio.CancelledError
        return response

    client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await accounts.patch(account, {"balance": Money(50)}, fields=[Account.balance])
    await accounts.patch(account, {"balance": Money(50)}, fields=[Account.balance])
    assert writes == 1
    assert (account.balance.cents, account.changed_by, account.tags) == (50, "hook", ["mine"])
    assert [str(change.path) for change in dynamoxy.changes(account)] == ["tags"]
    await accounts.save(account)
    now = await accounts.get_or_raise(Account.account_id.eq("a1"), consistent=True)
    assert (now.balance.cents, now.changed_by, now.tags) == (50, "hook", ["mine"])


@pytest.mark.parametrize("how", ["batch_put", "batch_writer"])
async def test_what_an_after_save_hook_of_a_batch_put_makes_is_no_change(
    client: dynamoxy.Client, accounts: dynamoxy.Repository[Account], how: str
) -> None:
    client.hooks.add("before_save", lambda one, _: setattr(one, "note", f"sealed {one.note}"), model=Account)
    client.hooks.add("after_save", lambda one, _: setattr(one, "note", one.note.removeprefix("sealed ")), model=Account)
    account = Account(account_id="a1", balance=Money(1), note="secret")
    if how == "batch_put":
        await accounts.batch_put([account])
    else:
        async with client.batch_writer() as writer:
            await writer.put(account)
    assert account.note == "secret"
    await accounts.update(Account.account_id.eq("a1"), Account.note.set("theirs"))
    await accounts.update(account, Account.tags.set(["seen"]))
    assert account.note == "theirs"
    await accounts.save(account)


class Draft(Model, table="changes-drafts"):
    draft_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="")
    tags: Attr[list[str]] = field(default_factory=list)
    version: Attr[str] = dynamoxy.version()


async def test_a_list_changed_in_place_while_a_cut_save_is_made_again_is_a_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Draft)
    drafts = client.model(Draft)
    draft = await drafts.create(Draft(draft_id="1", tags=["a"]))
    puts = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal puts
        response = None
        try:
            response = await call_next(request)
        finally:
            puts += request.operation == "PutItem"
            if request.operation == "PutItem" and puts == 1:
                raise asyncio.CancelledError
        if request.operation == "PutItem":
            draft.tags.append("meanwhile")
        return response

    client.use(middleware)
    draft.note = "first"
    with pytest.raises(asyncio.CancelledError):
        await drafts.save(draft)
    draft.note = "second"
    await drafts.save(draft)  # refused by its version, as the first was applied, and made again on that one's item
    assert puts == 3
    assert draft.tags == ["a", "meanwhile"]
    assert [str(change.path) for change in dynamoxy.changes(draft)] == ["tags"]
    await drafts.save(draft)
    now = await drafts.get_or_raise(Draft.draft_id.eq("1"), consistent=True)
    assert (now.note, now.tags[:2]) == ("second", ["a", "meanwhile"])


class Article(Model, table="changes-articles"):
    article_id: Attr[str] = partition_key()
    draft: Attr[str] = field(default="")
    published: Attr[str] = field(default="")
    parts: Attr[list[str]] = field(default_factory=list)
    count: Attr[int] = field(default=0)
    total: Attr[int] = field(default=0)


REPLACING: list[Any] = [
    lambda: Article.published.set(Article.draft),
    lambda: Article.count.set(Article.total + 1),
    lambda: Article.count.set(dynamoxy.F("total") - 1),
]
CHANGING_A_PART: list[Any] = [
    lambda: Article.count.set(Article.count + 1),
    lambda: Article.count.set(Article.total + Article.count),
    lambda: Article.count.set_if_not_exists(7),
    lambda: Article.count.add(1),
]


@pytest.mark.parametrize("action", REPLACING)
async def test_an_action_made_of_other_attributes_replaces_an_assigned_value(
    client: dynamoxy.Client, action: Callable[[], Any]
) -> None:
    await client.create_tables(Article)
    articles = client.model(Article)
    article = await articles.create(Article(article_id="1", draft="new", total=5))
    article.published, article.count = "mine", 99
    update = action()
    name = str(update.path)
    await articles.update(article, update)
    now = await articles.get_or_raise(Article.article_id.eq("1"), consistent=True)
    assert getattr(article, name) == getattr(now, name) != getattr(Article(article_id="1"), name)
    assert [str(change.path) for change in dynamoxy.changes(article)] == ["published" if name == "count" else "count"]
    await articles.save(article)


@pytest.mark.parametrize("action", CHANGING_A_PART)
async def test_an_action_made_of_the_attribute_itself_is_refused_beside_an_assigned_value(
    client: dynamoxy.Client, action: Callable[[], Any]
) -> None:
    await client.create_tables(Article)
    articles = client.model(Article)
    article = await articles.create(Article(article_id="1", total=5))
    article.count = 99
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="changes a part of count"):
        await articles.update(article, action())


class Counter(Model, table="changes-counters"):
    counter_id: Attr[str] = partition_key()
    a: Attr[int] = field(default=0)
    b: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


async def test_an_update_between_two_puts_applied_the_other_way_round_is_not_undone(client: dynamoxy.Client) -> None:
    """The later put() may have been applied before the update or after it: nothing tells, and the next is refused."""
    await client.create_tables(Counter)
    counters = client.model(Counter)
    counter = await counters.create(Counter(counter_id="1"))
    events = {
        name: asyncio.Event()
        for name in ("first sent", "first goes", "second done", "second told", "updated", "update told")
    }

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        task = asyncio.current_task()
        name = task.get_name() if task is not None else ""
        if request.operation not in ("PutItem", "UpdateItem") or name not in ("first", "second", "update"):
            return await call_next(request)
        if name == "first":
            events["first sent"].set()
            await events["first goes"].wait()
        response = await call_next(request)
        if name == "second":
            events["second done"].set()
            await events["second told"].wait()
        if name == "update":
            events["updated"].set()
            await events["update told"].wait()
        return response

    def call(name: str, awaitable: Awaitable[Any]) -> asyncio.Task[Any]:
        async def run() -> Any:
            return await awaitable

        return asyncio.create_task(run(), name=name)

    client.use(middleware)
    async with asyncio.timeout(20):
        counter.b = 1
        first = call("first", counters.put(counter))
        await events["first sent"].wait()
        counter.b = 2
        second = call("second", counters.put(counter))
        await events["second done"].wait()
        events["first goes"].set()
        await first
        update = call("update", counters.update(counter, Counter.a.add(1)))
        await events["updated"].wait()
        events["second told"].set()
        await second
        events["update told"].set()
        await update
    with pytest.raises(dynamoxy.VersionConflictError, match="refresh"):
        await counters.put(counter)
    await counters.refresh(counter)
    assert (counter.a, counter.b) == (1, 1)
    await counters.put(counter)


async def test_an_update_that_was_sent_again_is_no_other_writers() -> None:
    """Each attempt stores a version of its own: the instance took it for another writer's, and refused its save()."""
    fates = iter(["cut", "cut, applied", "cut", "", "refused", ""])
    again = dynamoxy.RetryPolicy(base_delay=0.0001, max_delay=0.0001)
    async with testing.memory_client(tables=(Draft,), retry=again) as client:
        drafts = client.model(Draft)
        draft = await drafts.create(Draft(draft_id="1"))

        async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            if request.operation not in ("PutItem", "UpdateItem"):
                return await call_next(request)
            fate = next(fates)
            if fate == "refused":  # the connection: the client sends it again
                testing.inject_fault(client, operation=request.operation, refuse_connection=True)
            if fate != "cut":
                response = await call_next(request)
                if "cut" not in fate:
                    return response
            raise asyncio.CancelledError

        client.use(middleware)
        for name, value in (("tags", ["first"]), ("note", "stored"), ("tags", ["mine"])):
            setattr(draft, name, value)
            with pytest.raises(asyncio.CancelledError):
                await drafts.save(draft)
        await drafts.update(draft, Draft.note.set("updated"))  # on what the second save() left
        assert (draft.note, draft.tags) == ("updated", ["mine"])
        await drafts.save(draft)
        now = await drafts.get_or_raise(Draft.draft_id.eq("1"), consistent=True)
        assert (now.note, now.tags) == ("updated", ["mine"])
        assert next(fates, None) is None


class Reading(Model, table="changes-readings"):
    """Its patches save the whole item, as it has a validator."""

    reading_id: Attr[str] = partition_key()
    value: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()

    @dynamoxy.validator
    def check(self) -> None:
        assert self.value >= 0


async def test_a_patch_answered_after_a_later_put_does_not_take_the_instance_back(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    reading = await readings.put(Reading(reading_id="r1"))
    in_hook, go_on = asyncio.Event(), asyncio.Event()

    async def after_save(_reading: Reading, _context: object) -> None:
        if not in_hook.is_set():
            in_hook.set()
            await go_on.wait()

    client.hook("after_save", Reading)(after_save)
    patch = asyncio.create_task(readings.patch(reading, {"note": "patch"}, fields=[Reading.note]))
    await in_hook.wait()
    reading.value, reading.note = 7, "put"
    await readings.put(reading)
    go_on.set()
    await patch
    assert (reading.value, reading.note) == (7, "put")
    await readings.put(reading)
    stored = await readings.get_or_raise(Reading.reading_id.eq("r1"), consistent=True)
    assert (stored.value, stored.note) == (7, "put")


class Plain(Model, table="changes-plain-readings"):
    reading_id: Attr[str] = partition_key()
    value: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


@pytest.mark.parametrize("model", [Reading, Plain])
@pytest.mark.parametrize("values", [{"note": "as it is"}, {}])
@pytest.mark.parametrize("operation", ["put", "save"])
async def test_a_patch_that_writes_nothing_takes_back_no_write_answered_meanwhile(
    client: dynamoxy.Client, model: Any, values: dict[str, Any], operation: str
) -> None:
    await client.create_tables(model)
    readings = client.model(model)
    reading = await readings.put(model(reading_id="r1", note="as it is"))
    paused, go_on = asyncio.Event(), asyncio.Event()

    async def wait(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation != "PutItem" and not paused.is_set():
            paused.set()
            await go_on.wait()
        return response

    client.use(wait)
    patch = asyncio.create_task(readings.patch(reading, values, fields=[model.note]))
    await paused.wait()
    reading.value, reading.note = 7, "later"
    if model is Plain and values and operation == "save":  # that patch is an update, and stored another version
        with pytest.raises(dynamoxy.VersionConflictError):
            await readings.save(reading)
        go_on.set()
        await patch
        return
    await getattr(readings, operation)(reading)
    go_on.set()
    await patch
    assert (reading.value, reading.note) == (7, "later")
    await readings.put(reading)
    stored = await readings.get_or_raise(model.reading_id.eq("r1"), consistent=True)
    assert (stored.value, stored.note) == (7, "later")


class Line(dynamoxy.Document):
    """Equal to any line with its number."""

    number: Attr[int]
    quantity: Attr[int] = field(default=0)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Line) and other.number == self.number

    __hash__ = None  # type: ignore[assignment]


class Basket(Model, table="changes-baskets"):
    basket_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="")
    lines: Attr[list[Line]] = field(default_factory=list)


@pytest.mark.parametrize("in_place", [True, False])
async def test_a_change_that_the_eq_of_a_document_leaves_out_is_kept(client: dynamoxy.Client, in_place: bool) -> None:
    await client.create_tables(Basket)
    baskets, key = client.model(Basket), Basket.basket_id.eq("b1")
    await baskets.put(Basket(basket_id="b1", lines=[Line(number=1, quantity=1)]))
    basket = await baskets.get_or_raise(key, consistent=True)
    if in_place:
        basket.lines[0].quantity = 7
    else:
        basket.lines = [Line(number=1, quantity=7)]
    await baskets.update(basket, Basket.note.set("x"))
    assert basket.lines[0].quantity == 7
    await baskets.save(basket)
    stored = await baskets.get_or_raise(key, consistent=True)
    assert (stored.note, stored.lines[0].quantity) == ("x", 7)


class Grown(Model, table="changes-grown"):
    """Its items may be older than its ``status``."""

    grown_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="")
    status: Attr[str] = field(default="active")


@pytest.mark.parametrize("updated", [True, False])
async def test_a_default_that_another_writer_stored_is_no_change_of_the_field(
    client: dynamoxy.Client, updated: bool
) -> None:
    """The item lacked the attribute, which reads as the default that is stored now: an assignment stands (#507)."""
    await client.create_tables(Grown)
    grown, key = client.model(Grown), Grown.grown_id.eq("g1")
    await client.table("changes-grown").put({"grown_id": "g1"})
    mine = await grown.get_or_raise(key, consistent=True)
    mine.status = "paused"
    await grown.save(await grown.get_or_raise(key, consistent=True))
    if updated:
        await grown.update(mine, Grown.note.set("x"))
    await grown.save(mine)
    stored = await grown.get_or_raise(key, consistent=True)
    assert (stored.status, stored.note) == ("paused", "x" if updated else "")


async def test_one_instance_that_would_undo_another_writers_change_refuses_its_whole_batch(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Grown)
    grown = client.model(Grown)
    mine = await grown.create(Grown(grown_id="g2"))
    mine.status = "paused"
    await grown.update(Grown.grown_id.eq("g2"), Grown.status.set("theirs"))
    await grown.update(mine, Grown.note.set("x"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="status"):
        await grown.batch_put([Grown(grown_id="g3"), mine])
    assert await grown.get(Grown.grown_id.eq("g3"), consistent=True) is None
