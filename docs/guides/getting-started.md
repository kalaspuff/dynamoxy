# Getting started

## Install

```bash
uv add dynamoxy                 # or: pip install dynamoxy
uv add 'dynamoxy[pydantic]'     # pydantic models as tables
uv add 'dynamoxy[otel]'         # OpenTelemetry spans and metrics
```

dynamoxy supports CPython 3.12 and newer on Linux (x86_64 and aarch64, glibc and musl), macOS
(Apple silicon and Intel) and Windows. Wheels contain the compiled Rust core; nothing else is
installed.

On a free-threaded CPython (3.13t, 3.14t) pip builds dynamoxy from source, which needs Rust, and
the interpreter turns the GIL back on when it imports dynamoxy, with a `RuntimeWarning`: dynamoxy
is not yet tested without the GIL. `PYTHON_GIL=0` keeps the GIL off at your own risk.

## A first model

```python
from datetime import datetime

import dynamoxy
from dynamoxy import Attr, field, partition_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
    visits: Attr[int] = field(default=0)
    created_at: Attr[datetime] = dynamoxy.created_at()

    by_email = dynamoxy.GlobalIndex(partition_key=email)
```

A model is a class with a table name. Each field is annotated `Attr[T]`; the annotation decides
how values are stored and validated, and type checkers understand the constructor (required
fields, defaults, automatic fields). On the class, attributes are typed expression paths
(`User.visits > 3`, `User.visits.add(1)`); on instances they are values.

### Type checkers

dynamoxy supports and is tested with four type checkers: pyright (and VS Code's Pylance, which is
pyright), mypy, pyrefly and ty (from 1.4). Each of them infers the same types for the public API and
refuses the same mistakes: wrong or missing constructor arguments, `User.visits > "3"`,
`filter(User.visits == "3")`, a key value of another type or field (`User.get(client,
User.user_id.eq(3))`), `field(default="0")` for an `Attr[int]`, `increment(User.name)`, a `Wallet`
given to a `Repository[User]`. The public API is type-complete (`pyright --verifytypes` scores
100%), so applications can check in strict mode (pyright's `strict`, `mypy --strict`) without an
`Any` of dynamoxy's reaching their code. CI checks all of this on every change with a typing suite
(`tests/typecheck` in the repository), the examples and these guides' examples, in strict mode.
Compare enum fields with members (`Order.status == OrderStatus.PAID`): a plain string works at
runtime, but checkers refuse it. One difference to know when you suppress an error: ty ignores `#
type: ignore[code]` comments that carry other checkers' codes (such as mypy's `arg-type`), and only
honours a bare `# type: ignore`, `# type: ignore[ty:<rule>]` or its own `# ty: ignore[<rule>]`
([ty's suppression comments](https://docs.astral.sh/ty/suppression/)).

mypy with pydantic's plugin (`plugins = ["pydantic.mypy"]`) is checked too, with the plugin's
`init_typed` and `init_forbid_extra` set: declare indexes of pydantic models `ClassVar` there
([pydantic models](pydantic.md#differences-from-native-models)).

## Connect

```python
async with dynamoxy.Client(region="eu-west-1") as client:
    ...
```

Credentials and region come from the standard AWS configuration (environment variables such as
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_REGION`, `~/.aws/config` profiles, SSO,
container and instance roles); the [deployment guide](deployment.md#credentials) lists the order
in which they are tried. Other targets:

```python
dynamoxy.Client(profile="dev")                                    # a named profile
dynamoxy.Client(endpoint_url="http://localhost:4566", region="us-east-1",
                credentials=dynamoxy.Credentials("test", "test"))  # MiniStack, DynamoDB Local
dynamoxy.testing.memory_client()                                  # in-memory DynamoDB, no network
```

The client connects on first use. Create one per process and share it.

## Create tables

<!-- example: setup
client = dynamoxy.testing.memory_client()  # the client of the blocks above is closed
-->
```python
await client.ensure_tables(User)
```

`ensure_tables()` creates missing tables, global secondary indexes and Time to Live settings
from the models, and never deletes anything. It is ideal for development and tests; in
production, manage tables with your infrastructure tooling (the [tables guide](tables.md) shows
how to get the definitions).

## Read and write

```python
ada = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
await ada.increment(User.visits)                     # atomic, refreshes `ada` in place
ada.name = "Ada Lovelace"
await ada.save()                                     # writes the changed instance
same = await User.get(client, User.user_id.eq("u1"))
by_email = await User.query(client, User.email.eq("ada@example.com"), index=User.by_email).first()
await ada.delete()
```

`User.create(client, ...)` builds a `User` and writes it as a new item; type checkers check its
arguments like the constructor's. `User.get(client, ...)` reads one item by key, and
`User.query(client, ...)` the items of a partition, `User.scan(client)` every item of the
model; `User.get_or_raise(client, ...)`, `User.exists(client, ...)` and
`User.batch_get(client, keys)` read by key too. An instance built already writes itself as a new item with `await user.create(client)`.
They all go through `client.model(User)`, the typed operations of a model on this client (a
`dynamoxy.Repository[User]`), which also has `count`, batch writes and more. An instance remembers the repository that
read or wrote it, so with `users = client.model(User)`, `ada.save()` is `users.save(ada)` and
`ada.increment(User.visits)` is `users.update(ada, User.visits.add(1))`. The repository does the
same by key, without an instance: `await users.update(User.user_id.eq("u1"), User.visits.add(1))`.

## Without passing the client

Every model call above takes the client first. It is optional: a call without one uses the
client of the innermost `dynamoxy.use(client)` block of the current context, else the
process-wide default that `dynamoxy.set_default_client(client)` sets:

```python
with dynamoxy.use(client):                           # this block, and the tasks created in it
    ada = await User.create(user_id="u1", email="ada@example.com", name="Ada")
    same = await User.get(User.user_id.eq("u1"))
    by_email = await User.query(User.email.eq("ada@example.com"), index=User.by_email).first()
    await User(user_id="u2", email="bo@example.com", name="Bo").create()

dynamoxy.set_default_client(client)                  # everywhere else in the process
dynamoxy.set_default_client(None)                    # clears it
```

- A client passed explicitly always wins over a `use()` block, and a block over the
  process-wide default. Without any of them, the call raises `RuntimeError` before any I/O, as
  the methods of an instance no repository read or wrote do, with a message that says how to
  pass or set one.
- Blocks nest (the innermost wins), and concurrent tasks do not see each other's. A thread sees
  a block only when it runs in a copy of the context: `asyncio.to_thread` copies it, and so does
  `threading.Thread` on free-threaded Python 3.14+ (`sys.flags.thread_inherit_context`).
- Instances read or written without a client are bound to the client that did it, like any
  other: their `save()`, `update()` and `delete()` go there, also after the block. A new
  instance that nothing read or wrote writes through the current client
  (`await User(...).save()`).
- `dynamoxy.current_client()` returns the client a call without one would use, for what is not
  a model call: `async with dynamoxy.current_client().transaction() as tx: ...`.
- Applications with several clients (accounts, regions) keep passing them. Web applications set
  the process-wide default in their lifespan (see [web applications](patterns.md#web-applications)),
  and tests use a block per test (see [testing](testing.md#a-default-client-per-test)).

## Next steps

- [Modeling](modeling.md) for every field option.
- [Reading data](reading-data.md) and [writing data](writing-data.md).
- [Testing](testing.md) to set up fast tests with the in-memory DynamoDB.
- Run `dynamoxy guide` for the compact reference, or browse the [examples](../../examples/README.md).
