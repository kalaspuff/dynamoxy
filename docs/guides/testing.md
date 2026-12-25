# Testing

Tests run against an in-memory DynamoDB inside the process: no network, credentials, Docker or
emulator, and DynamoDB's own semantics, limits and errors ([below](#the-in-memory-dynamodb)).

## The recommended fixture

Write the data that every test starts from once per session, take a snapshot of it, and give each
test a client of its own copy. Tests cannot see each other's writes, faults or clock, in any order
and also when they run in parallel (pytest-xdist seeds each of its processes once):

<!-- example: setup
import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()


class UserRepository(dynamoxy.Repository[User]):
    async def rename(self, user_id: str, name: str) -> User:
        return await self.update(User.user_id.eq(user_id), User.name.set(name))
-->

```python
import pytest

import dynamoxy
from dynamoxy import testing


@pytest.fixture(scope="session")
def seeded() -> dynamoxy.MemoryStore:
    client = testing.memory_client(tables=(User, Order))
    testing.load(
        client,
        User(user_id="u1", email="ada@example.com", name="Ada"),
        Order(customer_id="u1", order_id="o1"),
    )
    return testing.snapshot(client)


@pytest.fixture
def client(seeded: dynamoxy.MemoryStore) -> dynamoxy.Client:
    return testing.memory_client(store=testing.snapshot(seeded))


@pytest.fixture
def users(client: dynamoxy.Client) -> UserRepository:
    return UserRepository(client)


async def test_rename(users: UserRepository) -> None:
    user = await users.rename("u1", "Ada Lovelace")
    assert user.email == "ada@example.com"


async def test_email_is_taken(users: UserRepository) -> None:
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(User(user_id="u2", email="ada@example.com", name="Bob"))
```

<!-- example: setup
memory = testing.memory_client(tables=(User, Order))  # what pytest does with the fixtures
testing.load(memory, User(user_id="u1", email="ada@example.com", name="Ada"))
seeded_store = testing.snapshot(memory)
for test in (test_rename, test_email_is_taken):
    await test(UserRepository(testing.memory_client(store=testing.snapshot(seeded_store))))
-->

`memory_client()` takes the options of `dynamoxy.Client` too: give it the `cursor_secret`, `table_prefix`,
`timeout` and `retry` of your application, so that tests see its cursors and its time limits.

`testing.load()` creates the instances as `create()` does, guard items included, without awaiting
([more ways to fill a store](#loading-and-reading-a-store)). The [pytest plugin](#the-pytest-plugin) has these
fixtures ready-made.

The fixtures are plain functions, so they serve async tests of pytest-asyncio (set
`asyncio_mode = "auto"`) and of anyio, and synchronous tests too: a client works in any event
loop. An in-memory client has no connections to close; where hooks or events matter, let the
fixture `yield` the client inside `async with`, which waits for them.

A copy is cheap: about 0.03 ms with its client for 20 users, and 12 ms for 10,000 users with an
index and a `unique` field (20,000 stored items), which take 370 ms to `create()` again.

### FastAPI

Give the application's dependency the fixture's client. This application takes its repository from
`get_users` (see [Web applications](patterns.md)):

<!-- example: setup
from collections.abc import Iterator

from fastapi import Depends, FastAPI, HTTPException, Request

app = FastAPI()


def get_users(request: Request) -> UserRepository:
    repository: UserRepository = request.app.state.users  # set by the lifespan
    return repository


@app.get("/users/{user_id}")
async def get_user(user_id: str, users: UserRepository = Depends(get_users)) -> dict[str, object]:
    user = await users.get(User.user_id.eq(user_id))
    if user is None:
        raise HTTPException(404)
    return user.to_dict()
-->

```python
from fastapi.testclient import TestClient


@pytest.fixture
def api(users: UserRepository) -> Iterator[TestClient]:
    app.dependency_overrides[get_users] = lambda: users
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_get_user(api: TestClient) -> None:
    assert api.get("/users/u1").json()["name"] == "Ada"
    assert api.get("/users/u2").status_code == 404
```

<!-- example: setup
app.dependency_overrides[get_users] = lambda: UserRepository(testing.memory_client(store=seeded_store))
test_get_user(TestClient(app))
app.dependency_overrides.clear()
-->

`TestClient(app)` outside a `with` block does not run the lifespan, so the application opens no
client of its own. A test can take `users` or `client` next to `api`, to look at what a request
stored: both use one store.

### A client that outlives the test

Where the application keeps its client (one made at import, a server started once for the whole
session), put its store back before each test instead of replacing the client:

<!-- example: setup
app_client = testing.memory_client(tables=(User, Order))
-->

```python
@pytest.fixture(scope="session")
def initial() -> dynamoxy.MemoryStore:
    return testing.snapshot(app_client)


@pytest.fixture(autouse=True)
def restored(initial: dynamoxy.MemoryStore) -> None:
    testing.restore(app_client, initial)
```

### The pytest plugin

`dynamoxy.pytest_plugin` has the recommended fixtures, so that a suite says only which models have
tables and what every test starts with. Enable it in the `conftest.py` at the top of the project
(or with `addopts = ["-p", "dynamoxy.pytest_plugin"]`); it does nothing unless you do:

<!-- example: new-namespace: a conftest.py that takes the client and seed from the plugin -->

<!-- example: setup
import dynamoxy
from dynamoxy import Attr, field, partition_key, testing


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


class UserRepository(dynamoxy.Repository[User]):
    pass
-->

```python
import pytest

pytest_plugins = ["dynamoxy.pytest_plugin"]


@pytest.fixture(scope="session")
def dynamoxy_models() -> tuple[type[dynamoxy.Model], ...]:
    return (User,)


@pytest.fixture(scope="session")
def dynamoxy_seed() -> list[dynamoxy.Model]:
    return [User(user_id="u1", email="ada@example.com", name="Ada")]


@pytest.fixture
def users(dynamoxy_client: dynamoxy.Client) -> UserRepository:
    return UserRepository(dynamoxy_client)


async def test_ada_is_there(users: UserRepository) -> None:
    assert await users.get(User.user_id.eq("u1")) is not None
```

<!-- example: setup
memory = testing.memory_client(tables=(User,))  # what pytest does with the plugin's fixtures
testing.load(memory, User(user_id="u1", email="ada@example.com", name="Ada"))
await test_ada_is_there(UserRepository(memory))
-->

| Fixture | Scope | What it is |
| --- | --- | --- |
| `dynamoxy_client` | test | A client of the test's own store |
| `dynamoxy_store` | test | That store: a copy of the seeded one. Override it to add what is not made of instances (`testing.load_items(dynamoxy_store, ...)`) |
| `dynamoxy_models` | override | The model classes whose tables the store has |
| `dynamoxy_seed` | override | The instances every test starts with; none by default |
| `dynamoxy_client_options` | override | `testing.ClientOptions` of the client, such as `table_prefix`; none by default |

Override the last three in `conftest.py` or in a test module, for that module's tests. Give them the scope
`"session"`: the store is seeded once for as long as they return the same values. The plugin works with
pytest-asyncio (auto and strict mode), anyio and pytest-xdist.

After a test that passed, a fault that `testing.inject_fault()` set up on its store and that did not fire as
often as it should have is an error, since the failure the test is about never happened. Faults with
`times=None` may stay once they fired; `fault.cancel()` removes one on purpose.

Code that calls models without a client gets the test's one from a fixture that wraps
`dynamoxy.use()` around each test ([below](#a-default-client-per-test)).

### Loading and reading a store

Three functions fill a store and look into it at once, without awaiting. Those for raw items take the table
as a model class or by its physical name:

<!-- example: new-namespace: a client, not the fixture above -->

<!-- example: setup
import json

import dynamoxy
from dynamoxy import Attr, field, partition_key, testing


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


client = testing.memory_client(tables=(User,))
exported = json.dumps([{"user_id": {"S": "u7"}, "email": {"S": "grace@example.com"}, "name": {"S": "Grace"}}])
-->

```python
# Model instances, created as client.model(User).create() creates them:
testing.load(client, User(user_id="u1", email="ada@example.com", name="Ada"))

# Raw items: a fixture file, or an export in DynamoDB's JSON.
testing.load_items(client, User, [{"user_id": "u0", "email": "old@example.com", "name": "From 2019"}])
testing.load_items(client, User, [dynamoxy.from_wire(item) for item in json.loads(exported)])

# What the table holds, as it is stored:
stored = {item["user_id"]: item for item in testing.items(client, User)}
assert stored["u1"]["name"] == "Ada"
assert "_unique#User#email#ada@example.com" in stored  # the guard item of the unique email
```

- `testing.load()` validates, runs hooks, writes guard items and raises what `create()` raises
  (`UniqueConstraintError`, `ItemAlreadyExistsError`), with a note that says which of several instances it was. The instances can
  be saved afterwards. Its writes are requests: pending faults, middleware and events see them.
- `testing.load_items()` makes no request. Items are checked as `PutItem` checks them and replace those with the same key;
  all are written, or none when one is refused. No model is involved, so items of a model with `unique`
  fields bring their guard items, as an export of the whole table does, or have none: in the example,
  `old@example.com` is not guarded.
- `testing.items()` returns copies of every item of the table, other models' and guard items included, in the
  order of a scan. Use it for what a model's read does not show: attribute names, stored formats, what
  a delete left behind.

`store.items(table_name)` and `store.load(table_name, items)` do the same for raw items on a `MemoryStore`.

### What a snapshot holds

`testing.snapshot(client_or_store)` (or `store.snapshot()`) returns a `MemoryStore` that is
independent of its source in both directions. `testing.restore(client_or_store, snapshot)` (or
`store.restore(snapshot)`) makes a store hold what the snapshot holds, for every client that uses
it, and leaves the snapshot as it is.

| Of the store | In a snapshot | After `restore()` |
| --- | --- | --- |
| Tables: items, index entries, guard items | copied | the snapshot's; tables created since are gone |
| Time to Live, stream settings, tags, capacity, protection, point-in-time recovery and its history | copied | the snapshot's |
| Table status (`CREATING` until it was polled) | copied | the snapshot's |
| Backups | copied | the snapshot's |
| The clock ([`set_time()`](#controlling-time)) | copied: a stopped clock stays stopped at its time | the snapshot's |
| Region and account in ARNs | copied | the snapshot's |
| Pending faults | not copied | dropped, as by `clear_faults()` |
| Idempotency tokens of transactions | not copied | dropped: a token used before is new, though a model write finds its write id in the restored item, while that still holds it, and [is not applied again](transactions.md#idempotency-tokens) |

A restore happens at once: a request in flight is applied to the state before or to the restored
one, never to some of each. A call that makes several requests (pages, large batches, retries) can
meet both, so let a test's calls and background tasks end before the next restore, or give each
test a store of its own, as the recommended fixture does. Instances read before a restore keep the
version they read, so saving one can raise `VersionConflictError`: read it again.

### A default client per test

Code that calls models without a client (`await User.get(User.user_id.eq("u1"))`) gets one from
`dynamoxy.use(client)`. A fixture that wraps every test in a block keeps the tests apart, also
when they run concurrently in one event loop, since each test's task sees only its own block:

<!-- example: new-namespace: another version of the client fixture -->

<!-- example: setup
from collections.abc import AsyncIterator

import pytest

from dynamoxy import testing

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()


async def sign_up(user_id: str, email: str, name: str) -> User:
    return await User.create(user_id=user_id, email=email, name=name)
-->

```python
@pytest.fixture(autouse=True)
async def client() -> AsyncIterator[dynamoxy.Client]:
    async with testing.memory_client() as client:
        await client.create_tables(User, Order)
        with dynamoxy.use(client):
            yield client


async def test_signup(client: dynamoxy.Client) -> None:
    await sign_up("u1", "ada@example.com", "Ada")  # calls User.create(...) without a client
    assert await User.get(User.user_id.eq("u1")) is not None
```

<!-- example: setup
async with testing.memory_client(tables=(User, Order)) as memory:  # what pytest does with the fixture
    with dynamoxy.use(memory):
        await test_signup(memory)
-->

pytest-asyncio runs a test in the context its fixtures set up, sync and async fixtures alike.
Prefer `use()` over `dynamoxy.set_default_client()` in tests: the process-wide default outlives
the test unless a fixture clears it, and is shared by every test of the process.

### Setting up tables without awaiting

`testing.create_tables(client_or_store, *models)` creates the tables of models at once, as
`await client.create_tables(...)` does (models sharing a table are merged, Time to Live is
enabled), but synchronously and `ACTIVE` with their indexes right away. With a client the tables
get its physical names (`table_prefix`), with a store their logical names; `exist_ok=True` skips
tables that exist. `testing.memory_client(tables=(User, Order))` creates its client's tables the
same way. So a plain fixture, a cached factory or a FastAPI dependency can build an in-memory
datastore without an event loop of its own.

`store.clear()` (or `testing.clear(client_or_store)`) deletes every item of every table, and
every backup, idempotency token and pending fault, returns the store's clock to the system clock,
and keeps the tables with their indexes and settings; `store.reset()` (`testing.reset(...)`)
deletes the tables too. A test suite can create the tables once and empty them for each test:

<!-- example: new-namespace: another version of the client fixture -->

<!-- example: setup
import pytest

from dynamoxy import testing

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()
-->

```python
@pytest.fixture(scope="session")
def store() -> dynamoxy.MemoryStore:
    store = dynamoxy.MemoryStore()
    testing.create_tables(store, User, Order)
    return store


@pytest.fixture
def client(store: dynamoxy.MemoryStore) -> dynamoxy.Client:
    store.clear()  # empty tables, the same definitions
    return testing.memory_client(store=store)
```

A new store with its tables for each test costs about 2 ms for 16 tables, so clearing one is
about convenience, not speed. When tests need data to start from, take a
[snapshot](#the-recommended-fixture).

## The in-memory DynamoDB

`dynamoxy.testing.memory_client()` returns a `Client` backed by an in-memory DynamoDB written in
Rust. It implements the DynamoDB API with its semantics: key and item validation, the full
expression language, conditional writes and `ReturnValues`, global and local indexes with
projections, 1 MB pages and `Limit`, batches (a read that asks for more than 1 MB of a partition
leaves some keys unprocessed, as DynamoDB does), transactions with cancellation reasons and
idempotency tokens, TTL, PartiQL (with `ORDER BY`), streams settings, backups,
consumed capacity and DynamoDB's error codes and messages. Tests need no network, credentials,
Docker or emulator. A table it creates reads `CREATING` in the first `DescribeTable` after it and
`ACTIVE` from the next on, and a global index added to a table is `ACTIVE` from the third, as when
polling DynamoDB until they are active (`wait_until_active()`, the default `wait=True`; on the
in-memory backend without sleeping). Before that, changes DynamoDB refuses meanwhile fail as they
do there, and so do reads and writes of a table being created (`ResourceNotFoundError`; each counts as a poll). The
tables of `memory_client(tables=...)` are active at once. Like DynamoDB, it allows one change of a
table's Time to Live an hour, and a point-in-time restore without a time reads the table as it was five minutes ago (see [Tables](tables.md)).

Every memory client has its own store unless you share one (`store=dynamoxy.MemoryStore()`),
for example between an application under test and the test's assertions.

## Simulating failures

<!-- example: new-namespace: a client, not the fixture above -->

<!-- example: setup
from uuid import uuid4

from dynamoxy import testing

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]


class Order(dynamoxy.Model, table="orders"):
    customer_id: Attr[str] = partition_key()
    order_id: Attr[str] = sort_key()


client = testing.memory_client(tables=(User,))
-->

```python
testing.inject_fault(client, operation="PutItem", error="throttling", times=3)
testing.inject_fault(client, table=client.table_name("users"), error="internal")
testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=2)
testing.inject_fault(client, operation="GetItem", latency=0.5)        # with Client(timeout=0.1)
testing.inject_fault(client, error="ConditionalCheckFailedException")  # any DynamoDB error code
testing.inject_fault(client, operation="UpdateItem", lose_response=True)  # applied, then lost
testing.inject_fault(client, operation="UpdateItem", refuse_connection=True)  # never sent
```

Faults apply to the next `times` matching calls (attempts count, so throttling twice with four
attempts still succeeds). A fault for a `table=` matches every call that uses the table, also
among others: a batch or transaction of several tables, or a PartiQL statement on it. With
`unprocessed=True` only that table's requests of a batch come back unprocessed. `lose_response=True` applies the write and then loses its response,
as a dropped connection does: use it to test how your code handles
[writes with unknown outcome](errors-and-retries.md#writes-with-unknown-outcome).
`refuse_connection=True` fails the call before anything is sent, as a refused connection does:
nothing is applied, and every write, increments too, is sent again.

`inject_fault()` returns the fault: `triggered` counts the calls it affected, `remaining` the
calls it will still affect, `pending` tells whether it still waits for calls, and `fault.cancel()`
removes it. `testing.pending_faults(client)` lists the faults no call has used up yet, so a test
can check that the failure it set up happened, and that nothing is left over to fire in a later
test that shares the store; `testing.clear_faults(client)` drops them. `table=` takes a model
class too (its table's physical name in the client):

```python
testing.clear_faults(client)  # the faults above, which no call met
fault = testing.inject_fault(client, table=User, error="throttling", times=2)
await client.model(User).put(User(user_id="u1", email="u1@example.com", name="Ada"))  # retried twice
assert fault.triggered == 2 and not fault.pending
assert testing.pending_faults(client) == []
```

`times=None` affects every matching call until the fault is cancelled or cleared (an outage), and
`after=2` lets two matching calls through before the fault starts (a failure in the middle of a
sequence of writes). The arguments are checked before anything is stored: a misspelt operation
(`"PutItems"`) or error shortcut, `times=0` or a table name that lacks the client's
`table_prefix` raises `ValueError` with what to write instead, rather than a fault that never
fires. The table need not exist yet; `dynamoxy operations` lists the operation names.

Faults belong to the store: every client that shares it (`memory_client(store=client.store)`)
meets them, so a second client to check the results with does too, until the faults are used up
or `testing.clear_faults(client)` drops them. Faults are used in the order they were injected: a
lost response followed by throttling of every retry leaves the outcome of a delete (of a model
without `unique` fields), a transaction of deletes or a dict-level write unknown
(`WriteOutcomeUnknownError`), as when DynamoDB stays unreachable after a dropped connection:

```python
testing.inject_fault(client, operation="DeleteItem", lose_response=True)  # applied, response lost
testing.inject_fault(client, operation="DeleteItem", error="throttling", times=3)  # the retries
```

Model `create()`, `put()`, `save()` and `update()` store a write id (`increment()` too, but it is
not sent again, so the throttling stays pending), so the
same faults make them find their earlier attempt applied and succeed, which tests that path
instead: on `PutItem` or `UpdateItem`, or on `TransactWriteItems` for a write that writes guard
items (one that sets, changes or removes a `unique` field's value) and for a delete of a model
with `unique` fields. A `client.transaction()` that puts or updates a model item settles too.
Models declared with `write_ids=False`, deletes of other models, deletes with a condition or a `version()` and
transactions of deletes raise `WriteOutcomeUnknownError`. So does any model write whose
item cannot be read to settle it: throttle the `GetItem` too, on every attempt (`operation="GetItem",
error="throttling", times=None` in an `inject_fault()` of its own). Without that, the write succeeds:

<!-- example: setup
no_backoff = dynamoxy.RetryPolicy(throttle_base_delay=0, throttle_max_delay=0)
client = testing.memory_client(tables=(User,), retry=no_backoff)  # without the faults above
users = client.model(User)
-->

```python
testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=3)
user = await users.create(User(user_id="u9", email="u9@example.com", name="Una"))  # settled: it succeeds
```

<!-- example: setup
assert user.is_loaded
assert await users.get(User.user_id.eq("u9"), consistent=True) is not None
-->

Concurrent calls (`asyncio.gather(...)`) interleave on the memory backend as they do on
DynamoDB, so races between requests can be tested; `latency=` widens their window.

What fault tests should know:

- `memory_client()` retries with the default policy's attempts but short delays
  (`RetryPolicy(base_delay=0.001, max_delay=0.01, throttle_base_delay=0.001,
  throttle_max_delay=0.01)`). A `retry=` you pass replaces that policy whole: give it short
  delays too (as `no_backoff` above does), or a throttled retry waits seconds.
- `latency=` delays a request before the backend applies it: a call cancelled (or cut by a
  timeout) during the latency applied nothing. To test a caller that gives up after the write
  was applied, cancel it in middleware once the call it wraps returns (see Middleware in the observability
  guide).
- The memory backend sends the chunks of a managed batch one after another, so a fault with
  `times=` meets the first chunks first; on DynamoDB they go in parallel
  (`batch_concurrency`). Don't assert which items of a large batch a fault hit.
- `testing.store_time(client)` returns the store's clock (below): code that takes its own
  timestamps (a `ttl()` derived from a received-at time) follows `set_time()` when it reads that.

## Time to Live

`testing.purge_expired(client, at=datetime)` (synchronous, returns how many it deleted) deletes
items whose TTL is at or before `at`, as DynamoDB's background process would. Like DynamoDB, it
leaves items whose TTL is more than five years in the past, such as `0` or a date decades ago:
they are never considered for expiry. Without `at` it purges by the store's clock when the test
set it (below), else by Python's `time.time()`, so it follows time-machine and freezegun.

## Controlling time

The in-memory store has a clock of its own: `testing.set_time(client, at)` stops it at `at`, and
`testing.advance_time(client, timedelta(...))` moves it. Every time the backend keeps reads it
(Time to Live purges, the ten minutes a transaction's idempotency token lasts, point-in-time
recovery, the hourly limit of Time to Live changes, creation times), and while it is set, the
models of the store's clients take their `created_at()` and `updated_at()` timestamps from it,
so one clock rules the test without waiting and without a third-party library:

<!-- example: setup
from datetime import UTC, datetime, timedelta

from dynamoxy import created_at, ttl


class Session(dynamoxy.Model, table="sessions"):
    session_id: Attr[str] = partition_key()
    created: Attr[datetime] = created_at()
    expires_at: Attr[datetime | None] = ttl(default=None)


client = testing.memory_client(tables=(Session,))
sessions = client.model(Session)
-->

```python
testing.set_time(client, datetime(2030, 1, 1, tzinfo=UTC))
session = await sessions.create(Session(session_id="s1", expires_at=datetime(2030, 1, 2, tzinfo=UTC)))
assert session.created == datetime(2030, 1, 1, tzinfo=UTC)
testing.advance_time(client, timedelta(days=1))
assert testing.purge_expired(client) == 1  # expired by the store's clock
testing.set_time(client, None)  # back to the system clock
```

time-machine and freezegun patch Python's clock only: with them, model timestamps and
`purge_expired()` follow the patched time, but token lifetimes and point-in-time recovery follow
the store's clock, which `testing.set_time()` controls
([ADR 0042](../adr/0042-one-clock-for-tests-of-the-memory-backend.md)).

## Events

<!-- example: setup
client = testing.memory_client(tables=(User,))  # without the faults above
testing.inject_fault(client, error="throttling")
users = client.model(User)
user = User(user_id="u1", email="ada@example.com", name="Ada")
-->

```python
with testing.capture_events(client, "request.*") as events:
    await users.put(user)  # throttled once (testing.inject_fault), then retried
assert [event.kind for event in events] == [dynamoxy.EventKind.REQUEST_THROTTLED, dynamoxy.EventKind.REQUEST_RETRY]
```

## Cost assertions

`dynamoxy.collect()` makes performance regressions testable:

<!-- example: setup
class DashboardService:
    def __init__(self, client: dynamoxy.Client) -> None:
        self.users = client.model(User)

    async def dashboard(self, user_id: str) -> User | None:
        return await self.users.get(User.user_id.eq(user_id))


service = DashboardService(client)
-->

```python
with dynamoxy.collect() as usage:
    await service.dashboard("u1")
assert usage.calls <= 3
assert usage.by_operation().get("Scan", 0) == 0
```

## Emulators

For end-to-end tests against a real protocol implementation, point the client at an emulator:

```python
dynamoxy.Client(endpoint_url="http://127.0.0.1:4566", region="us-east-1",
                credentials=dynamoxy.Credentials("test", "test"), table_prefix=f"test-{uuid4().hex[:8]}-")
```

A fixture that runs the same tests on the memory backend by default and on an emulator (or a
test account) when an environment variable names an endpoint, creating the tables under a
unique prefix and deleting them afterwards:

<!-- example: no-run: a pytest fixture, and an emulator endpoint -->
```python
import os
from collections.abc import AsyncIterator

import pytest

ENDPOINT = os.environ.get("TEST_DYNAMODB_ENDPOINT")
memory_only = pytest.mark.skipif(ENDPOINT is not None, reason="faults need the memory backend")


@pytest.fixture
async def db_client() -> AsyncIterator[dynamoxy.Client]:
    if ENDPOINT is None:
        async with testing.memory_client(tables=(User,)) as memory:
            yield memory
        return
    real = dynamoxy.Client(
        endpoint_url=ENDPOINT,
        region="us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        table_prefix=f"test-{uuid4().hex[:8]}-",
    )
    async with real:
        await real.create_tables(User)
        try:
            yield real
        finally:
            await real.delete_tables(User)
```

Tests that inject faults or move the store's clock take `memory_only`.

[MiniStack](https://pypi.org/project/ministack/) is a pip-installable AWS emulator (no Docker)
that dynamoxy's own test suite uses (`GATEWAY_PORT=4566 ministack` starts it on that port); DynamoDB Local and LocalStack work too. Emulators accept much
of what DynamoDB refuses (filters on attributes an index does not hold, size limits, changes to a
table being created) and the in-memory backend does not: see
[Parity with DynamoDB](../parity/README.md). It does accept a few PartiQL statements that DynamoDB refuses
([#584](https://github.com/kalaspuff/dynamoxy/issues/584)): a `?` within a list or map in `list_append()`, `if_not_exists()` or a condition, more
than 50 keys named by partition and sort key together, an empty bound or prefix of a sort key, and a map with
one key twice outside `INSERT`. Try such a statement on a real table. Use a unique `table_prefix` per test run and delete
the tables afterwards.

## Testing hooks and validators

Model validation and hooks run without I/O when you construct instances or call
`instance.validate()`; test validators with plain unit tests. Client hooks can be tested with
the memory client and `capture_events` or by asserting their side effects.
