"""Static typing of the public API, checked by pyright, mypy, pyrefly and ty (``scripts/check_typing.py``).

Nothing here runs: the module is only type-checked. ``assert_type`` pins what each checker infers,
and every line that must be refused carries ``# type: ignore[<mypy's code>]``: mypy
(``warn_unused_ignores``) and pyright (``reportUnnecessaryTypeIgnoreComment``) fail when such a
line type-checks, and the script fails when pyrefly's or ty's errors fall on any other line (ty
ignores ``# type: ignore[code]`` comments with other checkers' codes). A line where ty differs
says so with a link to ty's issue (see the script's docstring).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Literal, assert_type, cast

import pydantic

import dynamoxy
from dynamoxy import Attr, Get, Model, PydanticModel, Repository, field, partition_key, sort_key, testing, version


class User(Model, table="typing-users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
    visits: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    version: Attr[str] = version()


class Wallet(PydanticModel, table="typing-wallets"):
    wallet_id: Annotated[str, dynamoxy.PartitionKey()]
    owner: str
    balance: int = 0
    note: str | None = pydantic.Field(default=None, max_length=100)
    opened_at: Annotated[datetime | None, dynamoxy.CreatedAt()] = None


class Customer(Model, table="typing-shop", entity="customer"):
    pk: Attr[str] = partition_key(template="customer#{customer_id}")
    sk: Attr[str] = sort_key(template="profile")
    customer_id: Attr[str]


class Order(Model, table="typing-shop", entity="order"):
    pk: Attr[str] = partition_key(template="customer#{customer_id}")
    sk: Attr[str] = sort_key(template="order#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]


class Reported(Model, table="typing-shop", entity=dynamoxy.SortKeyPrefix("report#"), write_ids=False):
    pk: Attr[str] = partition_key(template="customer#{customer_id}")
    sk: Attr[str] = sort_key(template="report#{at}#{number:04d}")
    customer_id: Attr[str] = field(from_key=True)
    at: Attr[datetime] = field(from_key="if_missing")
    number: Attr[int] = field(from_key=True, ge=1, default=1)


class UserRepository(Repository[User]):
    async def by_email(self, email: str) -> User | None:
        return await self.query(User.email.eq(email), index="by_email").first()


async def fields_from_keys(client: dynamoxy.Client) -> None:
    report = Reported(customer_id="c1", at=datetime.now(), number=2)
    assert_type(report.at, datetime)
    Reported(customer_id="c1")  # type: ignore[call-arg]
    found = await Reported.query(client, Reported.customer_id.eq("c1")).all()
    assert_type(found[0].number, int)
    field(default=1, from_key="always")  # type: ignore[call-overload]
    field(template="{customer_id}", from_key=True)  # type: ignore[call-overload]
    dynamoxy.FromKey("always")  # type: ignore[arg-type]


def constructors() -> None:
    assert_type(User(user_id="u1", email="ada@example.com", name="Ada"), User)
    User(user_id="u1", email="ada@example.com", name="Ada", visits="3")  # type: ignore[arg-type]
    User(email="ada@example.com", name="Ada")  # type: ignore[call-arg]
    User(user_id="u1", email="ada@example.com", nmae="Ada")  # type: ignore[call-arg]
    User(user_id="u1", email="ada@example.com", name="Ada", version="v")  # type: ignore[call-arg]

    assert_type(Wallet(wallet_id="w1", owner="ada"), Wallet)
    Wallet(wallet_id="w1", owner=3)  # type: ignore[arg-type]
    Wallet(owner="ada")  # type: ignore[call-arg]
    Wallet(wallet_id="w1", ownr="ada")  # type: ignore[call-arg]
    Wallet("w1", "ada")  # type: ignore[call-arg]


def instances(user: User, wallet: Wallet) -> None:
    assert_type(user.visits, int)
    assert_type(user.tags, set[str])
    assert_type(wallet.balance, int)
    assert_type(wallet.opened_at, datetime | None)
    user.visits = "3"  # type: ignore[assignment]
    wallet.balance = "3"  # type: ignore[assignment]


def conditions() -> None:
    assert_type(User.visits > 3, dynamoxy.Condition[User])
    _ = User.visits > "3"  # type: ignore[operator]
    assert_type(dynamoxy.attr(Wallet.balance) >= 10, dynamoxy.Condition[object])
    _ = dynamoxy.attr(Wallet.balance) >= "10"  # type: ignore[operator]
    assert_type(User.visits.set(4), dynamoxy.UpdateAction[User])
    User.visits.set("4")  # type: ignore[arg-type]


async def model_methods(client: dynamoxy.Client) -> None:
    ada = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
    assert_type(ada, User)
    await User.create(client, user_id="u1", email="ada@example.com", name="Ada", visits="3")  # type: ignore[call-overload]
    await User.create(client, user_id="u1", email="ada@example.com")  # type: ignore[call-overload]
    assert_type(await User(user_id="u2", email="bo@example.com", name="Bo").create(client), User)
    await ada.create(client, name="Ada")  # type: ignore[call-overload]

    wallet = await Wallet.create(client, wallet_id="w1", owner="ada")
    assert_type(wallet, Wallet)
    await Wallet.create(client, wallet_id="w1", owner=3)  # type: ignore[call-overload]
    await Wallet.create(client, wallet_idd="w1", owner="ada")  # type: ignore[call-overload]
    assert_type(await Wallet(wallet_id="w2", owner="bo").create(client), Wallet)

    assert_type(await User.get(client, User.user_id.eq("u1")), User | None)
    assert_type(await Wallet.get(client, dynamoxy.attr(Wallet.wallet_id).eq("w1")), Wallet | None)
    assert_type(await User.query(client, User.user_id.eq("u1")).all(), list[User])
    assert_type(await Wallet.query(client, dynamoxy.attr(Wallet.wallet_id).eq("w1")).first(), Wallet | None)
    assert_type(User.scan(client), dynamoxy.Scan[User])
    assert_type(await User.scan(client, index="by_email").filter(User.visits > 3).all(), list[User])
    assert_type(await Wallet.scan(client).first(), Wallet | None)
    User.scan(client, "by_email")  # type: ignore[call-overload]

    assert_type(await User.get_or_raise(client, User.user_id.eq("u1")), User)
    assert_type(await Wallet.get_or_raise(client, dynamoxy.attr(Wallet.wallet_id).eq("w1"), consistent=True), Wallet)
    assert_type(await User.exists(client, User.user_id.eq("u1")), bool)
    assert_type(await Wallet.exists(client, dynamoxy.attr(Wallet.wallet_id).eq("w1")), bool)
    assert_type(await User.batch_get(client, [User.user_id.eq("u1"), User.user_id.eq("u2")]), list[User])
    assert_type(
        await Wallet.batch_get(client, [dynamoxy.attr(Wallet.wallet_id).eq("w1")], consistent=True), list[Wallet]
    )
    await User.batch_get(client)  # type: ignore[call-overload]
    await User.batch_get(client, [User.user_id.eq("u1")], True)  # type: ignore[call-overload]
    await User.get_or_raise(client, User.user_id.eq("u1"), consistent="yes")  # type: ignore[call-overload]

    assert_type(await ada.increment(User.visits), User)
    await ada.increment(User.name)  # type: ignore[arg-type]
    assert_type(await ada.add(User.tags, "admin"), User)
    await ada.add(User.tags, 3)  # type: ignore[misc]
    assert_type(await wallet.increment(dynamoxy.attr(Wallet.balance), 5), Wallet)


async def model_methods_without_client(client: dynamoxy.Client) -> None:
    # The client is optional: the same calls without it, with the same result types and refusals.
    ada = await User.create(user_id="u1", email="ada@example.com", name="Ada")
    assert_type(ada, User)
    await User.create(user_id="u1", email="ada@example.com", name="Ada", visits="3")  # type: ignore[call-overload]
    await User.create(user_id="u1", email="ada@example.com")  # type: ignore[call-overload]
    await User.create(user_id="u1", email="ada@example.com", nmae="Ada")  # type: ignore[call-overload]
    await User.create("u1", email="ada@example.com", name="Ada")  # type: ignore[call-overload]
    assert_type(await User(user_id="u2", email="bo@example.com", name="Bo").create(), User)
    await ada.create(name="Ada")  # type: ignore[call-overload]
    await ada.create("client")  # type: ignore[call-overload]

    wallet = await Wallet.create(wallet_id="w1", owner="ada")
    assert_type(wallet, Wallet)
    await Wallet.create(wallet_id="w1", owner=3)  # type: ignore[call-overload]
    await Wallet.create(wallet_idd="w1", owner="ada")  # type: ignore[call-overload]
    assert_type(await Wallet(wallet_id="w2", owner="bo").create(), Wallet)

    assert_type(await User.get(User.user_id.eq("u1")), User | None)
    assert_type(await Wallet.get(dynamoxy.attr(Wallet.wallet_id).eq("w1"), consistent=True), Wallet | None)
    await User.get(User.user_id.eq("u1"), consistent="yes")  # type: ignore[call-overload]
    assert_type(User.query(User.user_id.eq("u1")), dynamoxy.Query[User])
    assert_type(User.query(client, User.user_id.eq("u1")), dynamoxy.Query[User])
    assert_type(await Wallet.query(dynamoxy.attr(Wallet.wallet_id).eq("w1")).first(), Wallet | None)
    User.query("u1")  # type: ignore[call-overload]
    User.query(client, client, User.user_id.eq("u1"))  # type: ignore[call-overload]
    assert_type(User.scan(), dynamoxy.Scan[User])
    assert_type(await User.scan(index="by_email").filter(User.visits > 3).all(), list[User])
    User.scan("by_email")  # type: ignore[call-overload]
    assert_type(await User.get_or_raise(User.user_id.eq("u1")), User)
    assert_type(await Wallet.get_or_raise(dynamoxy.attr(Wallet.wallet_id).eq("w1")), Wallet)
    assert_type(await User.exists(User.user_id.eq("u1"), consistent=True), bool)
    assert_type(await Wallet.exists(dynamoxy.attr(Wallet.wallet_id).eq("w1")), bool)
    assert_type(await User.batch_get([User.user_id.eq("u1"), User.user_id.eq("u2")]), list[User])
    assert_type(
        await Wallet.batch_get([Wallet.key(dynamoxy.attr(Wallet.wallet_id).eq("w1"))], consistent=True), list[Wallet]
    )
    await User.batch_get()  # type: ignore[call-overload]
    await User.batch_get(3)  # type: ignore[call-overload]
    await User.exists(User.user_id.eq("u1"), consistent="yes")  # type: ignore[call-overload]

    with dynamoxy.use(client) as scoped:
        assert_type(scoped, dynamoxy.Client)
    dynamoxy.use("client")  # type: ignore[arg-type]
    dynamoxy.set_default_client(client)
    dynamoxy.set_default_client(None)
    dynamoxy.set_default_client("client")  # type: ignore[arg-type]
    assert_type(dynamoxy.current_client(), dynamoxy.Client)


async def repositories(client: dynamoxy.Client, ada: User) -> None:
    users = client.model(User)
    assert_type(users, Repository[User])
    assert_type(await users.get(User.user_id.eq("u1")), User | None)
    assert_type(await users.get_or_raise(User.user_id.eq("u1")), User)
    assert_type(await users.create(ada), User)
    await users.create(Wallet(wallet_id="w1", owner="ada"))  # type: ignore[arg-type]
    assert_type(await users.scan().filter(User.visits > 3).all(), list[User])
    assert_type(await users.batch_get([User.user_id.eq("u1"), User.user_id.eq("u2")]), list[User])
    assert_type(await users.scan().project(User.visits).all(), list[dict[str, Any]])
    assert_type(await users.scan().project(User.visits, as_model=True).all(), list[User])
    assert_type(await users.query(User.user_id.eq("u1")).project(User.visits, as_model=True).first(), User | None)

    by_email = UserRepository(client)
    assert_type(await by_email.by_email("ada@example.com"), User | None)
    assert_type(await by_email.get(User.user_id.eq("u1")), User | None)


async def transactions(client: dynamoxy.Client, ada: User, wallet: Wallet) -> None:
    async with client.transaction() as tx:
        assert_type(tx, dynamoxy.Transaction)
        tx.create(ada).update(wallet, dynamoxy.attr(Wallet.balance).add(5))
        tx.check(User, "u1", User.visits > 3)

    async with client.batch_writer() as batch:
        assert_type(batch, dynamoxy.BatchWriter)
        await batch.put(ada)
        await batch.delete(wallet)
        await batch.delete("u1", model=User)
        await batch.delete(User.key(User.user_id.eq("u1")), model=User)
        await batch.put(42)  # type: ignore[arg-type]
        await batch.put({"user_id": "u1"})  # type: ignore[arg-type]
        await batch.delete("u1")  # type: ignore[call-overload]
        await batch.delete("u1", model=dict)  # type: ignore[arg-type]

    async with client.transaction() as tx:
        tx.put(ada).save(wallet).delete(ada).delete("u1", model=User)
        tx.create("u1")  # type: ignore[type-var]
        tx.delete("u1")  # type: ignore[call-overload]

    try:
        await client.model(User).batch_put([ada])
    except dynamoxy.UnprocessedItemsError as error:
        for kind, item in error.unprocessed:
            assert_type(kind, Literal["put", "delete", "get"])
            assert_type(item, dict[str, Any])

    users = client.model(User)
    try:
        assert_type(await users.delete_many(users.query(User.user_id.eq("u1"))), int)
        await users.delete_many([ada, User.user_id.eq("u1")], concurrency=2)
    except dynamoxy.ItemsNotDeletedError as error:
        assert_type(error.failed, tuple[dynamoxy.FailedDelete, ...])
        assert_type(error.failed[0].error, Exception | None)

    user, other = await client.transact_get(
        Get(User, User.user_id.eq("u1")), Get(Wallet, dynamoxy.attr(Wallet.wallet_id).eq("w1"))
    )
    assert_type(user, User | None)
    assert_type(other, Wallet | None)


async def collections(client: dynamoxy.Client) -> None:
    items = await client.collection(Customer, Order).query(Order.customer_id.eq("c1")).all()
    assert_type(items, list[Customer | Order])
    # A collection reads several models: its filters take conditions of any, and of several combined.
    shop = client.collection(Customer, Order)
    query = shop.query(Order.customer_id.eq("c1")).where(Order.sk.begins_with("order#")).filter(Order.order_id == "o1")
    assert_type(query, dynamoxy.query.CollectionQuery[Customer | Order])
    assert_type(await shop.scan().filter((Order.order_id == "o1") | Customer.sk.exists()).all(), list[Customer | Order])
    shop.scan().filter(dynamoxy.or_(Order.order_id == "o1", Customer.customer_id == "c1"))
    # A model's own reads take no such combination.
    Order.scan(client).filter((Order.order_id == "o1") | (Customer.customer_id == "c1"))  # type: ignore[arg-type]  # pyrefly accepts: solves the type of both as Condition[Customer | Order]


async def errors(client: dynamoxy.Client) -> None:
    try:
        await User.create(client, user_id="u2", email="ada@example.com", name="Imposter")
    except dynamoxy.UniqueConstraintError as error:
        assert_type(error.field, str)
    except dynamoxy.WriteOutcomeUnknownError as error:
        assert_type(error.item, dict[str, Any] | None)
        try_again(error)  # type: ignore[arg-type]
    except dynamoxy.AfterHookError as error:
        assert_type(error.error, dynamoxy.DynamoxyError | None)
        assert_type(error.key, dict[str, Any] | None)
        try_again(error)  # type: ignore[arg-type]
    except dynamoxy.DynamoxyError as error:
        assert_type(error, dynamoxy.DynamoxyError)


def try_again(error: dynamoxy.TransportError) -> None:
    """A write that may have been applied is no connection trouble: its error does not fit."""


def bad_request(error: dynamoxy.ValidationError) -> None:
    """Bad data in the table is no invalid input: a decode error does not fit."""


def stream_changes(event: dict[str, Any], client: dynamoxy.Client) -> None:
    for change in dynamoxy.streams.changes(event, Customer, Order):
        assert_type(change, dynamoxy.streams.Change[Customer | Order])
        assert_type(change.new, Customer | Order | None)
        assert_type(change.model, type[Customer | Order])
        assert_type(change.event_name, Literal["INSERT", "MODIFY", "REMOVE"])
    for user_change in dynamoxy.streams.changes(event["Records"], User, client=client):
        assert_type(user_change.old, User | None)
    dynamoxy.streams.changes(event, User, client="users")  # type: ignore[call-overload]
    assert_type(client.model(User).from_item({"user_id": "u1"}), User)
    assert_type(Wallet.from_item({"wallet_id": "w1"}), Wallet)
    try:
        next(dynamoxy.streams.changes(event, User))
    except dynamoxy.StreamRecordError as error:
        assert_type(error.sequence_number, str | None)
        assert_type(error.errors, tuple[dynamoxy.FieldError, ...])
        bad_request(error)  # type: ignore[arg-type]


class Session(Model, table="typing-sessions"):
    session_id: Attr[str] = partition_key()
    starts_at: Attr[datetime]
    label: Attr[str] = field(default_factory=lambda values: f"session {values['session_id']}")
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default_factory=lambda values: cast(datetime, values["starts_at"]))
    # A factory of the other fields' values gets them as `object`: its result is checked, not `Any`.
    ends_at: Attr[datetime | None] = dynamoxy.ttl(default_factory=lambda values: values["starts_at"])  # type: ignore[misc, arg-type]
    rank: Attr[int] = field(default_factory=lambda values: values["session_id"])  # type: ignore[misc, arg-type]


def value_defaults() -> None:
    session = Session(session_id="s1", starts_at=datetime.now())  # label and expires_at have defaults
    assert_type(session.label, str)
    assert_type(session.expires_at, datetime | None)


class Hook(Model, table="typing-hooks"):
    hook_id: Attr[str] = partition_key()
    payload: Attr[dict[str, dynamoxy.JsonValue]] = field(default_factory=dict)


def json_values() -> None:
    hook = Hook(hook_id="h1", payload={"ratio": 0.5, "rows": [{"x": 1}, None, "s"], "on": True})
    assert_type(hook.payload, dict[str, dynamoxy.JsonValue])
    Hook(hook_id="h2", payload={"at": datetime.now()})  # type: ignore[dict-item]


class Address(dynamoxy.Document):
    street: Attr[str]
    zip_code: Attr[str | None] = field(default=None)


class Account(Model, table="typing-accounts"):
    account_id: Attr[str] = partition_key()
    opened: Attr[datetime] = sort_key()
    balance: Attr[Decimal] = field(default=Decimal(0))
    address: Attr[Address | None] = field(default=None)
    labels: Attr[list[str]] = field(default_factory=list)
    gsi1pk: Attr[str] = field(template="ACCOUNT#{account_id}")
    created_at: Attr[datetime | None] = dynamoxy.created_at()


async def documents_and_instances(client: dynamoxy.Client, account: Account) -> None:
    assert_type(Account.balance, Attr[Decimal, Account])
    assert_type(account.balance, Decimal)
    assert_type(account.address, Address | None)
    assert_type(account.gsi1pk, str)
    assert_type(account.created_at, datetime | None)
    assert_type(Address(street="Main St").street, str)
    Address(street=1)  # type: ignore[arg-type]
    Account(account_id="a1", opened=datetime.now(), gsi1pk="ACCOUNT#a1")  # type: ignore[call-arg]
    assert_type(await account.save(), Account)
    assert_type(await account.refresh(), Account)
    assert_type(await account.delete(), Account | None)
    assert_type(await account.update(Account.balance.set(3)), Account)
    assert_type(await account.increment(Account.balance, 2), Account)
    assert_type(Account.key(Account.account_id.eq("a1"), Account.opened.eq(datetime.now())), dict[str, Any])


async def query_builders(client: dynamoxy.Client) -> None:
    query = Account.query(client, Account.account_id.eq("a1")).where(Account.opened > datetime.now()).limit(3).reverse()
    assert_type(query, dynamoxy.Query[Account])
    assert_type(await query.page(), dynamoxy.Page[Account])
    assert_type(await query.count(), int)
    assert_type(await query.exists(), bool)
    async for account in query:
        assert_type(account, Account)
    async for page in query.pages():
        assert_type(page.items, list[Account])
    assert_type(Account.labels.append(["x"]), dynamoxy.UpdateAction[Account])
    assert_type(Account.opened.between(datetime.now(), datetime.now()), dynamoxy.Condition[Account])
    assert_type((Account.balance > 3) & Account.account_id.begins_with("a"), dynamoxy.Condition[Account])
    assert_type(dynamoxy.attr(Wallet.balance).is_in([1, 2]), dynamoxy.Condition[object])
    _ = Account.opened > "yesterday"  # type: ignore[operator]
    Account.query(client, Account.account_id.eq("a1")).where(Account.opened > datetime.now()).limit("3")  # type: ignore[arg-type]


async def decode_errors(client: dynamoxy.Client) -> None:
    def report(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None: ...

    async def report_later(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None: ...

    def no_item(error: dynamoxy.ItemDecodeError) -> None: ...

    def another_error(error: dynamoxy.ItemNotFoundError, item: dict[str, Any]) -> None: ...

    handler: dynamoxy.DecodeErrorHandler = report_later
    keys = [User.user_id.eq("u1")]
    assert_type(User.scan(client).on_decode_error(report), dynamoxy.Scan[User])
    assert_type(await User.query(client, keys[0]).on_decode_error(report_later).first(), User | None)
    assert_type(await client.collection(Customer, Order).scan().on_decode_error(handler).all(), list[Customer | Order])
    assert_type(await User.batch_get(client, keys, on_decode_error=report), list[User])
    assert_type(await User.batch_get(keys, on_decode_error=report_later), list[User])
    assert_type(await client.model(User).batch_get(keys, on_decode_error=report_later), list[User])
    User.scan(client).on_decode_error(lambda error, item: print(error.key, item["user_id"]))
    User.scan(client).on_decode_error(no_item)  # type: ignore[arg-type]
    User.scan(client).on_decode_error(another_error)  # type: ignore[arg-type]
    User.scan(client).on_decode_error("collect")  # type: ignore[arg-type]
    await client.model(User).batch_get(keys, on_decode_error=no_item)  # type: ignore[arg-type]


async def rewrites(client: dynamoxy.Client) -> None:
    def upgrade(user: User) -> User | None: ...

    async def upgrade_later(user: User) -> User:
        return user

    def another_model(order: Order) -> Order | None: ...

    def another_result(user: User) -> Order:
        return Order(customer_id=user.user_id, order_id="o1")

    async def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> User | None: ...

    def report(error: Exception, user: User) -> None: ...

    async def progress(result: dynamoxy.RewriteResult) -> None: ...

    users = client.model(User)
    result = await users.rewrite(upgrade, segments=4, max_read_units=12.5, after=None, on_error=report)
    assert_type(result, dynamoxy.RewriteResult)
    assert_type((result.read, result.cursor), tuple[int, str | None])
    await users.rewrite(upgrade_later, on_decode_error=convert, on_progress=progress)
    await users.rewrite(lambda user: None, on_decode_error=lambda error, item: users.from_item(item))
    await client.model(Wallet).rewrite(lambda wallet: wallet if wallet.balance else None)
    await users.rewrite(another_model)  # type: ignore[arg-type]
    await users.rewrite(another_result)  # type: ignore[arg-type]
    await users.rewrite(upgrade, on_decode_error=upgrade)  # type: ignore[arg-type]
    await users.rewrite(upgrade, after=3)  # type: ignore[arg-type]


class Status(StrEnum):
    OPEN = "open"
    CLOSED = "closed"


class Ticket(Model, table="typing-tickets"):
    ticket_id: Attr[str] = partition_key()
    status: Attr[Status] = field(default=Status.OPEN)
    priority: Attr[int] = field(default=0)
    ratio: Attr[float] = field(default=0)  # an int default fits a float field
    closed_by: Attr[str | None] = field(default=None)
    labels: Attr[list[str]] = field(default_factory=list)
    title: Attr[str] = field(default_factory=lambda values: f"ticket {values['ticket_id']}")
    owner: Attr[str] = field(unique=True)


class WrongDefaults(Model, table="typing-wrong-defaults"):
    wrong_id: Attr[str] = partition_key()
    count: Attr[int] = field(default="0")  # type: ignore[arg-type]
    names: Attr[list[str]] = field(default_factory=dict)  # type: ignore[arg-type]
    status: Attr[Status] = field(default="open")  # type: ignore[arg-type]


class KeyDefaults(Model, table="typing-key-defaults"):
    key_id: Attr[str] = partition_key(default_factory=lambda: "k")
    at: Attr[datetime] = sort_key(default_factory=datetime.now)
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default=None)


class WrongKeyDefaults(Model, table="typing-wrong-key-defaults"):
    key_id: Attr[str] = partition_key(default=3)  # type: ignore[arg-type]
    at: Attr[datetime] = sort_key(default_factory=list)  # type: ignore[arg-type]
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default="never")  # type: ignore[arg-type]


def key_defaults() -> None:
    assert_type(KeyDefaults().key_id, str)
    assert_type(KeyDefaults(key_id="k", at=datetime.now()).expires_at, datetime | None)


async def condition_types(client: dynamoxy.Client) -> None:
    # A comparison with a value of another type is no condition (Python falls back to bool):
    # filter(), where(), condition= and & | refuse it.
    assert_type(Ticket.priority == 3, dynamoxy.Condition[Ticket])
    Ticket.scan(client).filter(Ticket.priority == "3")  # type: ignore[arg-type]
    Ticket.scan(client).filter(Ticket.priority != "3")  # type: ignore[arg-type]
    _ = (Ticket.priority > 1) & (Ticket.priority == "3")  # type: ignore[operator]
    ticket = Ticket(ticket_id="t1", owner="ada")
    await ticket.save(condition=Ticket.closed_by == 3)  # type: ignore[arg-type]
    # A StrEnum attribute takes its members (their values work at runtime, untyped).
    assert_type(Ticket.status == Status.OPEN, dynamoxy.Condition[Ticket])
    assert_type(await Ticket.scan(client).filter(Ticket.status != Status.CLOSED).all(), list[Ticket])
    Ticket.scan(client).filter(Ticket.status == "open")  # type: ignore[arg-type]
    # `== None` asks whether the item has the attribute, also of a field that cannot be None.
    assert_type(Ticket.priority == None, dynamoxy.Condition[Ticket])  # noqa: E711
    assert_type(Ticket.closed_by != None, dynamoxy.Condition[Ticket])  # noqa: E711
    await Ticket.scan(client).filter(Ticket.status == None).all()  # noqa: E711


async def decorators(client: dynamoxy.Client, user: User, event: dynamoxy.Event) -> None:
    @client.hook("after_save", User)
    async def audit(saved: User, context: dynamoxy.HookContext) -> None: ...

    @client.hook("before_save")
    def normalize(saved: User, context: dynamoxy.HookContext) -> None: ...

    @client.on("operation.failed")
    async def report(failed: dynamoxy.Event) -> None: ...

    @client.on("request.*")
    def count(seen: dynamoxy.Event) -> None: ...

    assert_type(await audit(user, client.hook_context("put", User)), None)
    assert_type(normalize(user, client.hook_context("put", User)), None)
    assert_type(await report(event), None)
    assert_type(count(event), None)
    client.hook("after_save")(lambda: None)  # type: ignore[type-var]
    unsubscribe = client.on("request.retry", count)
    assert_type(unsubscribe(), None)


async def error_models(client: dynamoxy.Client) -> None:
    try:
        await User.get_or_raise(client, User.user_id.eq("u1"))
    except dynamoxy.ItemNotFoundError as error:
        assert_type(error.model, type[Any] | None)
        if error.model is not None:
            assert_type(client.model(error.model), Repository[Any])


def memory_clients() -> None:
    assert_type(testing.memory_client(tables=(User,), table_prefix="test-"), dynamoxy.Client)
    testing.memory_client(retyr=dynamoxy.RetryPolicy.none())  # type: ignore[call-arg]
    testing.memory_client(timeout="ten")  # type: ignore[arg-type]


class Admin(User, table="typing-users"):
    level: Attr[int] = field(default=0)


async def model_owners(client: dynamoxy.Client, ada: User, admin: Admin, order: Order, wallet: Wallet) -> None:
    # Paths, conditions and update actions belong to the model they are read from: a model's
    # writes and reads take its own (and its base classes'), and refuse another model's.
    assert_type(User.visits, Attr[int, User])
    assert_type(Admin.visits, Attr[int, Admin])
    assert_type(User.visits["x"], dynamoxy.Path[Any, User])
    await ada.update(User.visits.set(1), User.tags.add({"a"}), condition=User.visits > 0)
    await admin.update(User.visits.set(1), Admin.level.set(2), condition=(User.visits > 0) & (Admin.level > 1))
    await ada.update(Order.order_id.set("o1"))  # type: ignore[arg-type]
    await ada.update(Admin.level.set(1))  # type: ignore[arg-type]
    await ada.update(User.visits.set(1), condition=Order.order_id == "o1")  # type: ignore[arg-type]
    await ada.save(condition=Order.order_id.exists())  # type: ignore[arg-type]
    await ada.delete(condition=Order.order_id.exists())  # type: ignore[arg-type]
    await ada.increment(User.visits, condition=User.visits < 10)
    await ada.increment(Ticket.priority)  # type: ignore[arg-type]
    # (A subclass's field on an instance of its base, ada.increment(Admin.level), is refused by
    # pyright, pyrefly and ty; mypy reads Admin.level as User's there, since type[Admin] fits
    # Attr.__get__'s owner: type[M] for M = User. Its update actions are refused by all four.)
    await order.update(dynamoxy.F("note").set("x"), condition=dynamoxy.F("note").not_exists())
    # Conditions of two models combine to a Condition[Never] (ty: Condition[User & Order]), which
    # only reads of several models (collections) take.
    User.scan(client).filter((User.visits > 1) & (Order.order_id == "o1"))  # type: ignore[arg-type]  # pyrefly accepts: solves the type of both as Condition[Order | User]
    User.scan(client).filter(dynamoxy.and_(User.visits > 1, Order.order_id == "o1"))  # type: ignore[arg-type]  # pyrefly accepts: solves the type of both as Condition[Order | User]
    assert_type(User.tags.contains("a"), dynamoxy.Condition[User])
    assert_type(User.tags.size() > 1, dynamoxy.Condition[User])
    await ada.save(condition=Order.order_id.contains("o"))  # type: ignore[arg-type]
    User.scan(client).filter(Order.order_id.size() > 1)  # type: ignore[arg-type]
    assert_type(dynamoxy.or_(User.visits > 1, User.name == "Ada"), dynamoxy.Condition[User])

    users = client.model(User)
    await users.update(ada, User.visits.increment(), condition=User.visits < 10)
    await users.update(User.key(User.user_id.eq("u1")), Order.order_id.set("o1"))  # type: ignore[arg-type]
    # Partial updates from data: the values are data, the fields it may name are the model's.
    assert_type(await users.patch(User.user_id.eq("u1"), {"name": "Bo"}, fields=[User.name, "tags"]), User)
    await users.patch(ada, {}, condition=User.visits < 10, token="t", fields=dynamoxy.ALL_FIELDS)
    # (fields=[Order.order_id] is refused by pyright, pyrefly and ty; mypy solves the list for both models.)
    await users.patch(Order.order_id.eq("o1"), {"name": "Bo"}, fields=dynamoxy.ALL_FIELDS)  # type: ignore[arg-type]
    await users.patch(ada, {"name": "Bo"}, condition=Order.order_id.exists(), fields=dynamoxy.ALL_FIELDS)  # type: ignore[arg-type]
    await users.patch(ada, ["name"], fields=dynamoxy.ALL_FIELDS)  # type: ignore[arg-type]
    assert_type(users.patch_actions({"name": "Bo"}, fields=dynamoxy.ALL_FIELDS), list[dynamoxy.UpdateAction[User]])
    await users.patch(ada, {"name": "Bo"})  # type: ignore[call-arg]
    users.patch_actions({"name": "Bo"})  # type: ignore[call-arg]
    await users.patch(ada, {"name": "Bo"}, fields=None)  # type: ignore[arg-type]
    assert_type(dynamoxy.changes(ada), list[dynamoxy.UpdateAction[User]])
    await ada.update(*dynamoxy.changes(ada), User.visits.increment())
    dynamoxy.changes("u1")  # type: ignore[type-var]
    await users.create(ada, condition=Order.order_id.not_exists())  # type: ignore[arg-type]
    await users.delete("u1", condition=Order.order_id.exists())  # type: ignore[arg-type]
    await users.scan().filter(User.visits > 1).all()
    users.scan().filter(Order.order_id == "o1")  # type: ignore[arg-type]
    User.query(client, User.user_id.eq("u1")).filter(Order.order_id == "o1")  # type: ignore[arg-type]
    Order.query(client, Order.customer_id.eq("c1")).where(Customer.sk == "profile")  # type: ignore[arg-type]
    Order.query(client, Order.customer_id.eq("c1")).where(Order.sk.begins_with("order#"))

    async with client.transaction() as tx:
        tx.update(ada, User.visits.increment(), condition=User.visits < 10)
        tx.update(User.key(User.user_id.eq("u1")), User.visits.increment())
        tx.update("u1", User.visits.increment(), model=User)
        tx.update(ada, Order.order_id.set("o1"))  # type: ignore[misc]
        tx.update("u1", Order.order_id.set("o1"), model=User)  # type: ignore[misc]
        tx.create(ada, condition=Order.order_id.not_exists())  # type: ignore[misc]
        tx.delete(ada, condition=Order.order_id.exists())  # type: ignore[misc]
        tx.check(User, "u1", User.visits > 1)
        tx.check(User, "u1", Order.order_id == "o1")  # type: ignore[misc]
        # pydantic models' paths (dynamoxy.attr()) have no owner: any model's writes take them.
        tx.update(wallet, dynamoxy.attr(Wallet.balance).add(5))


class Reading(Model, table="typing-readings"):
    device: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    taken_at: Attr[datetime]
    amount: Attr[Decimal] = field(default=Decimal(0))
    status: Attr[Status] = field(default=Status.OPEN)
    site: Attr[str | None] = field(default=None)

    by_site = dynamoxy.GlobalIndex(partition_key="site", sort_key=seq)


async def key_values(client: dynamoxy.Client, ada: User) -> None:
    # Reads by key take values of fields (ADR 0047): each checker checks the field and its value.
    device, seq = Reading.device.eq("d1"), Reading.seq.eq(1)
    assert_type(device, dynamoxy.KeyValue[Reading])
    assert_type(await Reading.get(client, device, seq, consistent=True), Reading | None)
    assert_type(await Reading.get_or_raise(seq, device), Reading)  # in any order
    assert_type(await Reading.exists(client, {"device": "d1", "seq": 1}), bool)  # a stored key
    assert_type(await Reading.batch_get(client, [(device, seq), Reading.key(device, seq)]), list[Reading])
    assert_type(Reading.query(client, Reading.site.eq("s1"), index=Reading.by_site), dynamoxy.Query[Reading])
    assert_type(Reading.query(client, key={"site": "S1"}, index="by_site"), dynamoxy.Query[Reading])
    assert_type(Reading.amount.eq(3), dynamoxy.KeyValue[Reading])  # an int is a Decimal field's value too
    assert_type(await Admin.get(client, User.user_id.eq("u1")), Admin | None)  # the base class's field
    assert_type(dynamoxy.F("device").eq("d1"), dynamoxy.KeyValue[Any])

    # A misspelled field.
    await Reading.get(client, Reading.devise.eq("d1"), seq)  # type: ignore[attr-defined]
    # A value of another type than the field's.
    await Reading.get(client, device, Reading.seq.eq("1"))  # type: ignore[arg-type]
    Reading.taken_at.eq("2026-01-01")  # type: ignore[arg-type]
    Reading.amount.eq("3")  # type: ignore[call-overload]
    Reading.status.eq("open")  # type: ignore[arg-type]
    Reading.device.eq(None)  # type: ignore[arg-type]
    # Another model's field.
    await Reading.get(client, User.user_id.eq("d1"), seq)  # type: ignore[arg-type]
    await Reading.get_or_raise(client, User.user_id.eq("d1"))  # type: ignore[arg-type]
    await Reading.exists(User.user_id.eq("d1"))  # type: ignore[arg-type]
    await Reading.batch_get(client, [User.user_id.eq("d1")])  # type: ignore[list-item]
    Reading.query(client, User.user_id.eq("d1"))  # type: ignore[arg-type]
    Reading.key(User.user_id.eq("d1"), seq)  # type: ignore[arg-type]
    Get(Reading, User.user_id.eq("d1"))  # type: ignore[misc]
    # A condition is no key value.
    await Reading.get(client, Reading.device == "d1", seq)  # type: ignore[call-overload]
    # Plain values and keyword arguments.
    await Reading.get(client, "d1", 1)  # type: ignore[call-overload]
    await Reading.get(client, device, bogus=True)  # type: ignore[call-overload]
    await Reading.get_or_raise(device="d1", seq=1)  # type: ignore[call-overload]
    await Reading.exists(client, "d1", seq=1)  # type: ignore[call-overload]
    await Reading.batch_get(client, [("d1", 1)])  # type: ignore[list-item]
    Reading.query(client, device="d1")  # type: ignore[call-overload]
    Reading.key("d1", 1)  # type: ignore[arg-type]
    Reading.key(device="d1", seq=1)  # type: ignore[arg-type]
    Get(Reading, "d1", 1)  # type: ignore[arg-type]
    Get(Reading, device="d1")  # type: ignore[arg-type]

    readings = client.model(Reading)
    assert_type(await readings.get(device, seq), Reading | None)
    assert_type(await readings.count(Reading.site.eq("s1"), index=Reading.by_site), int)
    assert_type(await readings.count(key={"device": "d1"}), int)  # a stored key
    await readings.count(key=None)  # type: ignore[arg-type]
    # One stored key, or key values: not both, nor two stored keys.
    stored = {"device": "d1", "seq": 1}
    assert_type(await readings.get(stored), Reading | None)
    assert_type(await Reading.get_or_raise(stored), Reading)
    await Reading.get(client, device, stored)  # type: ignore[call-overload]
    await Reading.get(stored, device)  # type: ignore[call-overload]
    await Reading.get_or_raise(client, stored, stored)  # type: ignore[call-overload]
    await Reading.exists(device, stored)  # type: ignore[call-overload]
    await readings.get(device, stored)  # type: ignore[call-overload]
    await readings.get_or_raise(stored, stored)  # type: ignore[call-overload]
    await readings.exists(stored, device)  # type: ignore[call-overload]
    await readings.get("d1", 1)  # type: ignore[call-overload]
    await readings.get_or_raise(device, bogus=True)  # type: ignore[call-overload]
    await readings.exists(User.user_id.eq("d1"))  # type: ignore[arg-type]
    await readings.batch_get(["d1"])  # type: ignore[list-item]
    readings.query(User.user_id.eq("d1"))  # type: ignore[arg-type]
    readings.query(device="d1")  # type: ignore[arg-type]
    readings.key("d1", 1)  # type: ignore[arg-type]
    await readings.count(device="d1")  # type: ignore[arg-type]

    shop = client.collection(Customer, Order)
    assert_type(shop.query(Customer.customer_id.eq("c1")), dynamoxy.query.CollectionQuery[Customer | Order])
    shop.query(customer_id="c1")  # type: ignore[arg-type]

    # Writes by key take key values too (their targets are not checked as strictly).
    await client.model(User).update(User.user_id.eq("u1"), User.visits.increment())
    async with client.transaction() as tx:
        tx.update(User.user_id.eq("u1"), User.visits.increment())
        tx.check(User, User.user_id.eq("u1"), User.visits > 1)
        # Key values name the model of a delete, without model=.
        tx.delete(User.user_id.eq("u1"), condition=User.visits > 1).delete((device, seq))
        tx.delete({"user_id": "u1"})  # type: ignore[call-overload]
        # Only pyright refuses another model's action or condition here: mypy, pyrefly and ty solve the
        # two contravariant owners to Never, also with a bound or overloads (an action raises ValueError).
        tx.update(User.user_id.eq("u1"), Order.order_id.set("o1"))  # pyright: ignore[reportCallIssue, reportArgumentType]
        tx.delete(User.user_id.eq("u1"), condition=Order.order_id.exists())  # pyright: ignore[reportCallIssue, reportArgumentType]
    async with client.batch_writer() as batch:
        await batch.delete((device, seq))

    # The options of a template are keywords.
    dynamoxy.KeyTemplate("T{tenant_id}U{user_id}", allow_ambiguous=True)
    dynamoxy.KeyTemplate("T{tenant_id}U{user_id}", allow_ambiguous="tenant_id")  # type: ignore[arg-type]

    # Not refused, in any checker: a field that is no key, a missing sort key, and an index read
    # with the table's key. They raise ValueError before any request (ADR 0047).
    await Reading.get(client, device, Reading.amount.eq(1))
    await Reading.get(client, device)
    Reading.query(client, device, index=Reading.by_site)
