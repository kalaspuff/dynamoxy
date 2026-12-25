# dynamoxy usage guide

dynamoxy is a typed, async DynamoDB ORM for Python with a Rust core. This guide is the compact,
canonical reference for writing applications with it, for developers and AI agents alike. It
ships inside the package, so it always matches the installed version:

```bash
dynamoxy guide          # or: python -m dynamoxy guide
```

Contents: rules of thumb · a complete program · modeling · reading · writing · unique values ·
optimistic locking · transactions · single-table design · tables · the dict-level API and PartiQL
· application patterns · configuration · errors · observability · testing · deployment and limits.

## 1. Rules of thumb

1. **Create one `dynamoxy.Client` per process and share it.** It holds the connection pool,
   retries and metrics. Create it after `fork()` (worker processes create their own) and close it
   at shutdown (`async with client:` or `await client.close()`).
2. **Reach models through the client.** The model's classmethods (`User.create(client, ...)`,
   `User.get(client, ...)`, `User.query(client, ...)`, ...) cover the common calls;
   `client.model(User)` is the model's repository with every typed operation, and a subclass of
   `dynamoxy.Repository` collects an aggregate's queries. Instances a repository read or wrote
   write themselves through it (`await user.save()`). The client argument is optional when a
   default client is set (section 4, "A default client").
3. **Pick the write that states your intent.** `create()` fails if the key exists, `save()`
   checks the version (optimistic locking), `put()` overwrites, and `update()` changes attributes
   in place without reading. Prefer `update()` with atomic actions (`User.visits.add(1)`) to reading first.
4. **Model access patterns, not tables.** Every query needs a partition key value. Add a
   `GlobalIndex` for each additional lookup (`by_email`, `by_status`). Never use `scan()` on hot
   paths.
5. **Let dynamoxy enforce invariants.** Use `unique=True` for values like emails, `version()`
   for concurrent edits, `created_at()`/`updated_at()` for timestamps, field constraints
   (`min_length`, `ge`, `pattern`, ...) and `@dynamoxy.validator` for rules across fields.
6. **Use transactions for multi-item invariants** (`async with client.transaction() as tx:`,
   section 8).
7. **Catch specific errors** (section 14). `ItemAlreadyExistsError`, `VersionConflictError`,
   `UniqueConstraintError` and `ItemNotFoundError` say what went wrong; `ValidationError` is
   raised before any request for invalid values, keys and queries. Throttling, server errors
   and timeouts are retried for you; `WriteOutcomeUnknownError` means a write may have been
   applied: repeat it with the same `token=`, or read (section 13).
8. **Paginate with cursors.** `await query.page()` returns `items` and an opaque `cursor`;
   `query.after(cursor)` continues. `all()` reads every page: use it only for bounded results.
9. **Treat request data as untrusted** (docs/guides/security.md): decide access from the
   session, never from a key or cursor; give a web API's client a `cursor_secret` (section 4,
   "Pagination"); allowlist attribute names; cap the length of lists of ids and filters. dynamoxy logs no item contents, and its error
   messages leave out keys, values and the keys of maps (`.<key 1>` names a map's member;
   `error.key`, `error.value` and `FieldError.value` hold
   them). A `unique=True` value is stored in its guard item's key (section 6), which exports,
   backups and streams carry.
10. **Test with `dynamoxy.testing.memory_client()`.** It is an in-memory DynamoDB with the same
    semantics: tests need no AWS account or emulator (section 16).

## 2. A complete program

```python
import asyncio
from datetime import datetime

import dynamoxy
from dynamoxy import Attr, field, partition_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True, pattern=r"[^@\s]+@[^@\s]+")
    name: Attr[str] = field(min_length=1)
    visits: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()

    by_email = dynamoxy.GlobalIndex(partition_key=email)


async def main() -> None:
    # Region and credentials come from the standard AWS configuration unless given.
    async with dynamoxy.Client(region="eu-west-1") as client:
        await client.ensure_tables(User)  # creates missing tables and indexes; deletes nothing

        ada = await User.create(client, user_id="u1", email="ada@example.com", name="Ada")
        await ada.update(User.visits.add(1), User.tags.add({"admin"}))

        found = await User.query(client, User.email.eq("ada@example.com"), index=User.by_email).first()
        assert found is not None and found.visits == 1


asyncio.run(main())
```

For local development and tests, replace the client with `dynamoxy.testing.memory_client()`, or
point it at an emulator with `dynamoxy.Client(endpoint_url="http://localhost:4566", ...)`.

## 3. Modeling

dynamoxy is tested with pyright (Pylance), mypy, pyrefly and ty (from 1.4): all four infer the same
types for models, repositories, queries, transactions and streams, and refuse the same mistakes, so
run the application's checker over code that uses dynamoxy, in strict mode too (pyright's `strict`,
`mypy --strict`): no `Any` or unknown type of dynamoxy's reaches it. A comparison with a value of
another type than the field's (`User.visits == "3"`) is a `bool` for checkers, which `filter()`,
`where()`, `condition=` and `&`/`|` refuse; compare enum fields with members (`Order.status ==
OrderStatus.PAID`). `field(default=...)` and `default_factory=` must fit the field's type. Paths,
conditions and update actions belong to the model they are read from (`User.visits` is an `Attr[int,
User]`, `User.visits > 3` a `Condition[User]`): a model's writes, filters and transaction steps
refuse another model's (`await user.update(Order.total.set(1))`), and accept those of its base
classes and untyped `F("x")` paths; a collection's reads take any of its models' conditions, also
combined (`(Order.status == "paid") | Customer.name.exists()`). Annotate a condition you pass around
`dynamoxy.Condition[User]` (a bare `dynamoxy.Condition` is any model's). Paths of pydantic models
(`dynamoxy.attr(Wallet.balance)`) have no owner and are taken anywhere: their key values are
`dynamoxy.attr(Wallet.wallet_id).eq("w1")`. `== None` asks whether an item has the attribute, on any
field. ty ignores `# type: ignore[code]` with other checkers' codes (mypy's `arg-type`): use a bare
`# type: ignore` or `# ty: ignore[<rule>]` where ty must be silenced too.

### Fields

A model is a class with `table=`; fields are annotated `Attr[T]`. The annotation decides how
values are stored (see `dynamoxy.codecs`):

| Annotation | Stored as |
| --- | --- |
| `str`, `UUID` | `S` |
| `int`, `float`, `Decimal` | `N` (exact; NaN and infinity rejected) |
| `bool` | `BOOL` |
| `bytes` | `B` |
| `datetime` | `S`: fixed-width ISO 8601 in UTC (`2026-10-13T08:48:47.966937+00:00`), so text order is time order. Naive datetimes are rejected. Formats: see "Timestamp formats" below. |
| `date` | `S` (`YYYY-MM-DD`) |
| `timedelta` | `N` (seconds) |
| `Enum`, `Literal[...]` | the member value (`set()` an `IntEnum` field: `add()` can store a number that is no member and does not read) |
| `list[X]`, `tuple[X, ...]` | `L` |
| `set[X]`, `frozenset[X]` | `SS` / `NS` / `BS` (empty sets are not stored, and read back empty) |
| `dict[str, X]` | `M` |
| a `dynamoxy.Document` or pydantic model | `M` |
| `X \| None`, `Literal[..., None]` | `X`, or nothing when `None`, which reads back as `None` (also with a `codec=` of its own) |
| `Any` | as given (`None` only with `default=None` or as `Any \| None`); numbers read back as `int` when whole, else as `Decimal`, or as `float` with `field(codec=AnyCodec(numbers="float"))` (`DictCodec(AnyCodec(numbers="float"))` for a `dict[str, Any]`; both in `dynamoxy.codecs`) |
| `dynamoxy.JsonValue`, `pydantic.JsonValue` (`dict[str, JsonValue]`, ...) | `M`, `L`, `N`, `S`, `BOOL` (`NULL` inside); numbers read back as `int` when whole (a stored `2.0` as `2`), else as `float` |

Reading is exact: a stored value of another type, or one the field's type cannot hold (`2.5` in an
`int` field, `"false"` in a `bool` field), raises `ItemDecodeError` instead of being converted.
A missing attribute reads as `None` in an `X | None` field and as an empty set in a set field,
whatever the field's default, since that is how they are stored; a `set[X] | None` field reads an
empty set back as `None`. Other fields read a missing attribute (an item written before the field
existed) as their default.

Field specifiers configure fields. Fields without a default are required by the constructor
(type checkers know this too). Give defaults with `field(default=...)`, not a bare value
(`visits: Attr[int] = 0` works at runtime, but type checkers reject it):

```python
from decimal import Decimal
from enum import StrEnum

from dynamoxy import Attr, Document, Model, field, partition_key, sort_key


class Status(StrEnum):
    ACTIVE = "active"
    CLOSED = "closed"


class Address(Document):  # stored as a map inside the item
    street: Attr[str]
    city: Attr[str]


class Account(Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    owner: Attr[str] = field(min_length=1, max_length=200)
    balance: Attr[Decimal] = field(default=Decimal(0), ge=0)
    status: Attr[Status] = field(default=Status.ACTIVE)
    address: Attr[Address | None] = field(default=None)
    labels: Attr[dict[str, str]] = field(default_factory=dict)
    legacy_name: Attr[str | None] = field(default=None, attribute_name="name")  # stored as "name"
    country: Attr[str] = field(default="SE", immutable=True)  # changes of a loaded value are rejected


class Entry(Model, table="ledger"):
    account_id: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    amount: Attr[Decimal]
```

`field()` options: `default`, `default_factory`, `unique`, `min_length`, `max_length`,
`pattern` (full match, unlike pydantic's and FastAPI's search: anchor a pattern you share with
them), `ge`, `gt`, `le`, `lt`, `validators` (callables `value -> value`), `immutable`,
`attribute_name`, `codec`, `template`, `description`, `repr`. The constraints check the value as
given, then the validators run in order: a validator that normalizes (`str.strip`) runs after
`pattern`, so check the format of the normalized value in the validator. A `default_factory`
of one parameter gets the values of the fields declared before it, as in pydantic, typed
`dict[str, object]` so that type checkers check its result against the field's type: narrow a value
with `cast()` (`ttl(default_factory=lambda values: cast(datetime, values["starts_at"]) +
timedelta(days=60))`). It runs for new instances without the value and for stored items without
the attribute.

Automatic fields are set by dynamoxy and are not constructor arguments:

| Specifier | Value |
| --- | --- |
| `dynamoxy.created_at()` | `datetime` of the first write (a `put()` of a new instance over a stored item sets it again) |
| `dynamoxy.updated_at()` | `datetime` of every write |
| `dynamoxy.version()` | `str`, a random token, new on every write; enables optimistic locking |

Items written without them (by other tools, or before the field existed) read them as `None`:
annotate them `Attr[datetime | None]` / `Attr[str | None]` where such items exist.

`dynamoxy.ttl()` declares the Time to Live attribute: a `datetime` (stored as whole epoch seconds: the value is rounded down when set, or by the
write for pydantic models, so the instance holds what a read returns) or
`int` after which DynamoDB deletes the item. The application sets it like any field, and its
annotation decides whether it can be `None`, which is no expiry (no attribute):
`expires_at: Attr[datetime | None] = ttl(default=None)` for items that may never expire, or
`expires_at: Attr[datetime] = ttl(default_factory=lambda values: ...)` when every item must:
`None` is then refused, and a stored item without the attribute reads the default. DynamoDB
deletes expired items within days, and reads return them until then: filter on the attribute
(`.filter((Session.expires_at > now) | Session.expires_at.not_exists())`, or check it after `get()`) where an expired item must not
count, such as an idempotency record.

Numbers are stored as DynamoDB normalizes them: `Decimal("1.50")` reads back as `Decimal("1.5")`
(equal, but its JSON differs). Where the exponent matters, such as prices in an API, quantize in
a property or the API's response model; `field(validators=...)` and constraints (`min_length`,
`ge`, ...) run on construction and assignment, not on reads (a `PydanticModel` is
read with all of pydantic's own checks, `Field(ge=0)`, field and model validators: an older item that breaks one does
not decode; `@dynamoxy.validator` does not run): `instance.validate()` checks a read instance.

Timestamp formats: `"iso"` (default, `2026-10-13T08:48:47.966937+00:00`), `"iso_z"`
(`2026-10-13T08:48:47.966937Z`, the RFC 3339 style with a `Z` suffix), `"epoch"` and
`"epoch_ms"` (numbers). Choose one per model hierarchy with a class keyword; it covers every
`datetime` field and `created_at()`/`updated_at()`:

```python
from datetime import datetime

from dynamoxy import Attr, Model, created_at, partition_key, sort_key


class Base(Model, abstract=True, datetime_format="iso_z"):  # inherited by subclasses
    created_at: Attr[datetime] = created_at()


class Reading(Base, table="readings"):
    sensor_id: Attr[str] = partition_key()
    taken_at: Attr[datetime] = sort_key()  # "2026-10-13T08:48:47.966937Z"
```

A field overrides it with `created_at(format=...)` or `codec=dynamoxy.codecs.DateTimeCodec(...)`.
A subclass that sets another format stores the fields it inherits in it too: build its conditions
and updates from its own attributes (`Reading.created_at`), as those of the base class encode
values in the base's format. Nested `Document`s declare their own
(`class Address(Document, datetime_format="iso_z")`); `PydanticModel` takes the same keyword and
`CreatedAt("iso_z")`. Both ISO styles are always read, but keys, templates and conditions compare
stored text: keep one format per attribute.

Rules that are easy to miss:

- Assigning a field validates it immediately (`user.age = -1` raises `ValidationError`), and so
  does the constructor. `ValidationError.errors` lists every `FieldError`.
  Pydantic models' constructor and assignments raise pydantic's own `ValidationError` instead (`update()` and `patch()` raise dynamoxy's).
- Field names cannot shadow the model API (`key`, `primary_key`, `to_item`, `from_item`,
  `create`, `get`, `get_or_raise`, `exists`, `batch_get`, `query`, `scan`, `save`, `delete`,
  `update`, `add`, `increment`, `decrement`, `refresh`, ...: `TypeError` at class creation), in
  pydantic models too; native models also reserve `validate`, `copy` and `to_dict`. Name the
  field differently and keep the stored name with `attribute_name=`
  (`search_query: Attr[str] = field(attribute_name="query")`; pydantic:
  `Annotated[str, dynamoxy.AttributeName("query")]`, plus `Field(alias="query")` to keep the
  name in pydantic's input and output).
- A field annotated without a specifier (`kind: Attr[str]`) has no class attribute while the
  class body runs. Refer to it by name in index declarations: `GlobalIndex(partition_key="kind")`
  (`sort_key=id` would pass Python's builtin `id`, which raises `TypeError`).
- `item.copy(**changes)` is a new, unsaved instance: its automatic fields (`created_at`,
  `updated_at`, `version`) start empty, so saving it writes a new item. Unknown field names raise
  `TypeError`. `copy.copy(item)` and pydantic's `model_copy()` duplicate the instance as it is,
  loaded state included, and `copy.replace(item, **changes)` (Python 3.13+; `item.__replace__`
  before) is such a duplicate with validated changes: `save()` of it replaces the item it
  mirrors, version checked, as code written for `dataclasses.replace()` expects. A native
  model's duplicate shares lists, sets, maps and documents with the original, as `copy.copy()`.
- A loaded instance keeps its key and its `immutable=True` values: `save()`/`put()` of one whose
  key (or a field its key template uses) or immutable value changed raises `ValueError`, and so
  do `update()`, `delete()` and transactions of one whose key changed. Write a copy instead
  (`create(item.copy(...))`) and delete the old item; `refresh()` reloads the stored item.
- DynamoDB reserved words (`name`, `status`, `count`, ...) are fine as attribute names:
  dynamoxy always uses placeholders.

### Validators and lifecycle hooks

```python
import dynamoxy
from dynamoxy import Attr, partition_key


class Booking(dynamoxy.Model, table="bookings"):
    booking_id: Attr[str] = partition_key()
    nights: Attr[int]
    guests: Attr[int]

    @dynamoxy.validator
    def check_capacity(self) -> None:  # on construction (not a PydanticModel's) and writes, not update()
        if self.guests > 2 * self.nights + 4:
            raise ValueError("too many guests for this stay")

    @dynamoxy.before_save
    async def normalize(self) -> None:  # sync or async; may change the instance; raising aborts the write
        ...

    @dynamoxy.after_save
    async def announce(self) -> None:  # after create, put, save (also booking.save()), batch puts
        ...

    @dynamoxy.after_update
    def forget(self) -> None:  # after update(), add(), increment(), decrement() of an instance
        ...

    @dynamoxy.after_load
    def migrate(self) -> None:  # sync; upgrade old data shapes in memory
        ...
```

The other hook points are `before_update`, `before_delete` and `after_delete`; all but `after_load` may
be async. `before_save` may run twice in one call, the second time on another instance, when an earlier write of the instance was cut
(a timeout, a cancellation) and is found stored: only change the instance there, and send messages in `after_save`. An attribute that is no field, which an `after_load` hook sets as well
(a decrypted copy), may then be refused with `ConditionalCheckFailedError`: `refresh()`, assign it again and repeat. Hooks run in repositories and transactions alike; writes by key run none,
but for a `patch()` of a model with a `before_save` hook or rules of the whole item, which runs `before_save` and `after_save`. `before_update` hooks
can abort, but the update only writes its actions: what they assign to the instance stays in it, and the next `save()` stores it. `after_*`
hooks run when the write is done: a dynamoxy error of one reaches the caller as `AfterHookError`
(never `.retryable`; `.error` is the hook's), so don't make the write again; your own exceptions
pass through. Around a failed `before_*` hook you get the hook's error, and the write was not made.
What must be stored with an item goes in its transaction, not in a hook. Client hooks apply to any model
and receive a `HookContext` (operation, model, `client`; a model's own hook has only the default client):

<!-- example: setup
client = dynamoxy.testing.memory_client()


class AuditLog:
    async def write(self, operation: str, user_id: str) -> None: ...


audit_log = AuditLog()
-->

```python
@client.hook("after_save", User)
async def audit(user: User, context: dynamoxy.HookContext) -> None:
    await audit_log.write(context.operation, user.user_id)
```

### Keys, indexes and key templates

```python
from datetime import datetime

from dynamoxy import Attr, GlobalIndex, LocalIndex, Model, Projection, field, partition_key, sort_key


class Event(Model, table="events"):
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    kind: Attr[str]
    at: Attr[datetime]

    by_kind = GlobalIndex(partition_key="kind", sort_key="at", projection=Projection.keys_only())
    by_time = LocalIndex(sort_key="at")  # same partition key, another sort key
```

Index projections: `Projection.all()` (default), `Projection.keys_only()`,
`Projection.include("a", "b")` (or the fields: `Projection.include(a, b)`). Index names default
to the attribute name. Items without the index key attributes are not in the index (sparse
indexes). Key attributes, of the table or an index, never hold empty text or binary: writes
refuse `""` there with `ValidationError` before any request (except the defaults an upsert
writes only if it creates the item and `set_if_not_exists("")`: DynamoDB refuses those, also a `ValidationError`), so declare an index key field
`X | None` (`None` stores no attribute) rather than `field(default="")`. For models with an entity type, dynamoxy also projects the type attribute (`_type`)
into `KEYS_ONLY`/`INCLUDE` indexes it creates.

Key templates build keys from other fields (`partition_key(template="CUSTOMER#{customer_id}")`,
`field(template="STATUS#{status}")`; section 9 shows them in a shared table). Keys sort
as text, `EVENT#10` before `EVENT#9`: pad numbers (`template="EVENT#{seq:08d}"`). Templated fields
are derived, never passed to the constructor, and are recomputed on every write, including
`update()` of the fields they use. A field with a default that an older item lacks is rendered as
its default (an update stores it only when each read would make another one, such as `uuid4`). A
template whose field is `None`, or a value its codec stores as no attribute, stores no attribute at
all (the item stays out of sparse indexes keyed on it).
Text values (and lists and maps) of the fields a key template reads must not contain the template's separators (the
non-alphanumeric characters around its fields, such as `#`): `order_id="5#LINE#1"` would address
another item, so it raises `ValidationError` before any request (in an update that computes the value, such as
`.set(Order.note)` or `.append([...])`, before it writes). Always put one between two values:
`"T{tenant}U{user}"` renders one key for different pairs, so as a table key, index key or `unique` value it raises `TypeError` when the model is
first used. UUIDs, dates, ISO times, and values whose constraints or enum members keep them apart need none. Only for stored keys that have such a form:
`KeyTemplate("T{tenant}U{user}", allow_ambiguous=True)`, and the application keeps them apart. One value of a template may hold the separator when it is
named: `KeyTemplate("FILE#{drive}#{path}", allow_separators=["path"])`. Encode other free text that people choose (a tenant's name; docs/guides/patterns.md, Multi-tenancy). An item must store the fields a
template uses, unless they are declared `field(from_key=True)` (section 9, existing layouts).

### Pydantic models

```python
from decimal import Decimal
from typing import Annotated, ClassVar

import dynamoxy


class Wallet(dynamoxy.PydanticModel, table="wallets"):
    wallet_id: Annotated[str, dynamoxy.PartitionKey()]
    handle: Annotated[str, dynamoxy.Unique()]
    balance: Decimal = Decimal(0)
    version: Annotated[str | None, dynamoxy.Version()] = None

    by_handle: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="handle")
```

Pydantic validates; dynamoxy maps. Declare indexes of pydantic models `ClassVar` as above (the
unannotated form works at runtime, but pydantic's mypy plugin refuses it). Markers: `PartitionKey`, `SortKey`, `Unique`,
`AttributeName`, `Template`, `FromKey`, `CreatedAt`, `UpdatedAt`, `Version`, `TTL`, `UseCodec`. Give automatic fields
the default `None`: with another default, `created_at` would store that in place of the time of the first write. `Template` takes a string or a `KeyTemplate`. Class
attributes are expression paths at runtime; wrap them in `dynamoxy.attr()` for static typing:
`dynamoxy.attr(Wallet.balance) >= 10`. Install with `pip install 'dynamoxy[pydantic]'`.
`use_enum_values=True`, forward references to classes declared later, `RootModel` fields (stored as their root value) and
default factories that take the data work as in pydantic.
Aliases (`Field(alias=...)`, `alias_generator`) rename fields in pydantic's input and output
only: items store field names (or `AttributeName`); only an `AliasPath` validation alias needs `populate_by_name=True`.
Derive a stored value from others in a `before_save` hook: pydantic's "after" model
validators run on every assignment, so one that assigns calls itself without end.
A union of pydantic models (a discriminated union such as `list[Paragraph | Image]`) is not
stored: the first use of the model raises `TypeError`; give the field a codec of its own
(`UseCodec`, a `dynamoxy.codecs.Codec` around pydantic's `TypeAdapter`). With pydantic's
mypy plugin (`plugins = ["pydantic.mypy"]`), set
`init_typed = true` and `init_forbid_extra = true` in its `[pydantic-mypy]` section, or it types
constructor values as `Any` and takes any keyword.

To store an existing pydantic model without changing it, subclass it together with
`dynamoxy.PydanticModel` and re-declare only the fields that need a marker
(`class ContactRecord(Contact, dynamoxy.PydanticModel, table="contacts")` with
`contact_id: Annotated[str, dynamoxy.PartitionKey()]`). Fields, defaults and validators are
inherited.

An update of a part of a value cannot check the field's own bounds: `add(-3)` below `ge=0`, or `append()` past `max_length`, is applied, and a
`PydanticModel` then cannot read the item at all (`ItemDecodeError`). Always give it the rule as a condition: `condition=attr(Stock.available) >= 3`.

## 4. Reading

<!-- example: setup
from datetime import UTC

from dynamoxy import Model


class Customer(Model, table="app", entity="Customer"):  # section 9 shows them
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    name: Attr[str]


class Order(Model, table="app", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    placed_at: Attr[datetime] = field(default_factory=lambda: datetime.now(UTC))
    total: Attr[Decimal] = field(default=Decimal(0))


class PageStats(Model, table="page-stats"):
    page: Attr[str] = partition_key()
    views: Attr[int] = field(default=0)


await client.create_tables(User, Account, Entry, Event, Customer, Order, PageStats)
await User.create(client, user_id="u1", email="ada@example.com", name="Ada", visits=5)
await Customer.create(client, customer_id="c1", name="Ada")
await Order.create(client, customer_id="c1", order_id="o1", total=Decimal(20))
order = Order(customer_id="c1", order_id="o2", total=Decimal(30))
-->

```python
user = await User.get(client, User.user_id.eq("u1"))  # None when missing; User | None for type checkers
user = await User.get_or_raise(client, User.user_id.eq("u1"))  # ItemNotFoundError when missing
present = await User.exists(client, User.user_id.eq("u1"))
many = await User.batch_get(
    client, [User.user_id.eq("u1"), User.user_id.eq("u2"), User.user_id.eq("u3")]
)  # any number of keys; missing ones are skipped, a key given twice yields the same instance twice
orders = await Order.query(client, Order.customer_id.eq("c1")).descending().limit(10).all()

users = client.model(User)  # the same repository on every call: every read of the model
user = await users.get(User.user_id.eq("u1"))  # what User.get(client, ...) calls
user = await users.get(User.user_id.eq("u1"), consistent=True)  # strongly consistent read
user = await users.get_or_raise(User.user_id.eq("u1"))  # ItemNotFoundError when missing
present = await users.exists(User.user_id.eq("u1"))
await users.refresh(user)  # reload in place
many = await users.batch_get(
    [User.user_id.eq("u1"), User.user_id.eq("u2"), User.user_id.eq("u3")]
)  # any number of keys; missing ones are skipped
```

The model's classmethods `create`, `get`, `get_or_raise`, `exists`, `batch_get`, `query` and
`scan` take the client first (optional with a default client), then the arguments of the same methods
of `client.model(User)`, which they call (not a repository subclass). A key of two fields is two
arguments in `get()` and `exists()`, a tuple in `batch_get()` and in writes. `User.key(...)` and
`User.from_item(item)` take no client.
Every other operation (`count`, `batch_put`, `batch_delete`, `delete_many`, `verify_unique`, ...) is only the
repository's (`dynamoxy.current_client().model(User)` with a default client); count a partition
with `await Order.query(client, Order.customer_id.eq("c1")).count()`.

Keys are given as values of fields, `User.user_id.eq("u1")`, in any order: of the key fields, or of
the fields a key template uses (`orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`).
Checkers refuse a misspelled field, a value of another type and another model's field; a missing
sort key, a field that is no key and an index read with the table's key raise `ValueError` before
any request. `eq()` makes a key value, `==` a condition (`where()`, `filter()`, `condition=`):
neither takes the place of the other. Tuples of key values name items with several key fields in
`batch_get`. In reads, plain values and keyword arguments (`users.get("u1")`,
`orders.query(customer_id="c1")`) raise `TypeError`, and checkers refuse them. A value of a templated key
field is the stored key (`Order.pk.eq("CUSTOMER#c1")`): it must have the template's form, else
`ValidationError`, so pass the template's fields instead. Key values (of reads, queries,
`User.key(...)` and writes by key) are validated like stored values: a normalizing validator applies
(`field(validators=(str.lower,))` makes `User.email.eq("Ada@Example.com")` find `ada@example.com`),
and a value the field refuses raises `ValidationError` before any request; conditions (`where()`,
`filter()`) compare the value as given. Pydantic models run the field's pydantic validators on key
values and on values `update()` sets (also inside a field: an element, a map's member, what is appended), except validators that take a `ValidationInfo` and model
validators.

Stored keys (`{"user_id": "u1"}`, `User.key(User.user_id.eq("u1"))`) are used as they are by the
calls that take one: `get`, `get_or_raise` and `exists` (in place of the key values),
`query(key={...})` (the partition and sort key of the table or an index, by attribute name),
`batch_get`, `update`, `patch`, `delete`, `batch_delete` and transaction operations. Read an item whose key
predates a constraint or validator with `users.get({"user_id": "Ada"})`, and index entries with
`users.query(index=User.by_email, key={"email": "Ada@Example.com"})`.

### A default client

The client of model calls is optional. A call without one uses the innermost
`dynamoxy.use(client)` block of the current context, else the process-wide
`dynamoxy.set_default_client(client)`; with neither, it raises `RuntimeError` before any I/O
(instance methods too). One passed explicitly always wins.

```python
with dynamoxy.use(client):  # this block and the tasks created in it; blocks nest
    user = await User.get(User.user_id.eq("u1"))  # User | None, as User.get(client, User.user_id.eq("u1"))
    orders = await Order.query(Order.customer_id.eq("c1")).limit(10).all()
    await User.create(user_id="u3", email="bo@example.com", name="Bo")
    await User(user_id="u4", email="cy@example.com", name="Cy").save()  # unbound: current client
    async with dynamoxy.current_client().transaction() as tx:  # for what is not a model call
        tx.create(order)

dynamoxy.set_default_client(client)  # process-wide: any task, thread or event loop
dynamoxy.set_default_client(None)  # clears it
```

- Instances read or written without a client stay bound to the client that did it, also after
  the block. Methods of instances nothing read or wrote use the current client.
- Concurrent tasks do not see each other's blocks; a thread sees one only through a copied
  context (`asyncio.to_thread` copies it, and `threading.Thread` does on free-threaded 3.14+).
- Web applications set the process-wide default in the lifespan (section 12): a `use()` block
  there does not reach request handlers, which run in other tasks. Tests use a `use()` block per
  test (section 16), never the process-wide default.
- Repository subclasses (`UserRepository(client)`), transactions, batch writers and
  `client.table()` keep taking the client explicitly.

### Queries

A query reads one partition of the table or of an index:

<!-- example: setup
await client.model(Entry).batch_put(Entry(account_id="a1", seq=seq, amount=Decimal(seq % 3)) for seq in range(80, 200))
-->

```python
entries = client.model(Entry)

recent = (
    entries.query(Entry.account_id.eq("a1"))
    .where(Entry.seq >= 100)  # sort key condition
    .filter(Entry.amount > 0)  # filter: applied after reading (still costs the read)
    .descending()
    .limit(20)
)
async for entry in recent:
    ...

first = await recent.first()  # or .one(), .all(), .count(), .exists()
by_kind = await client.model(Event).query(Event.kind.eq("signup"), index=Event.by_kind).hydrate().all()  # KEYS_ONLY
latest = await entries.query(Entry.account_id.eq("a1"), consistent=True).all()  # strongly consistent read
```

Query builders are immutable: every method returns a new query, so queries can be shared and
reused. What DynamoDB would refuse is refused before any request, with a message that says what
to write instead:

- `where()` takes the one sort key condition DynamoDB allows: a comparison, `between()` or
  `begins_with()` (combine bounds with `between()`); on a templated sort key it replaces the
  prefix condition dynamoxy adds. Another attribute, `is_in()`, `!=`, `|` or a second condition
  there raise `ValidationError` (naming the `index=` whose sort key the attribute is, if any).
- A range of a field in a templated sort key (`"ENTRY#{at}#{id}"`) is a range of the key's text, `.where(Entry.sk.between("ENTRY#2026-05-01", "ENTRY#2026-05-08"))`
  (1 to 7 May, UTC): not a `filter()`, which reads everything.
- Conditions on other attributes go in `filter()`, which takes no key attribute of what the query
  reads (`ValidationError`). A filter only reduces what is returned, not what is read and paid.
- A query by an index's partition key needs `index=` (`users.query(User.email.eq(...),
  index=User.by_email)`); without it the partition key is missing (`ValueError`, naming the index).
- Entries of a `KEYS_ONLY` or `INCLUDE` global index hold only some attributes: model reads of
  one need `.hydrate()` (the full items) or `.project(...)` (dicts of the attributes it holds),
  and raise `ValueError` otherwise;
  `count()` and `exists()` need neither. Local indexes read the missing attributes from the
  table. Query filters on attributes an index does not hold, and projections of them from a
  global index without `.hydrate()`, raise `ValidationError` (DynamoDB refuses them); a scan
  filter of a global index on them raises `ValueError` (it would never match).
- `.project(*fields, as_model=True)` returns partial instances instead of dicts (the keys are
  always read; other fields take their defaults, and required ones stay unset, raising
  `AttributeError` when read). They can be `update()`d, `delete()`d and `refresh()`ed by the key
  as read; writes that store the whole item (`create()`, `put()`, `save()`, upserts, batch and
  transaction writes), `copy()` and `copy.replace()` of them raise `ValueError`.

Reads are eventually consistent by default. `consistent=True` (on `get`, `query`, `scan` and
`count`) reflects every write that succeeded before the read, at twice the read cost: use it to
read your own writes. Global secondary indexes do not support it (`ValidationError` before any
request) and show a write shortly after it succeeds; the table and local indexes do.

### Pagination

```python
page = await entries.query(Entry.account_id.eq("a1")).page_size(50).page()
page.items  # up to 50 items
page.cursor  # opaque string, None on the last page

next_page = await entries.query(Entry.account_id.eq("a1")).page_size(50).after(page.cursor).page()
```

Cursors come back from clients: `after()` raises `InvalidCursorError`, a `ValidationError` (a
400 in an API), before any request, for a cursor dynamoxy did not produce, one of another
partition, one outside the query's sort key condition (another entity's listing of the
partition), or (model reads) one without the key attributes of what the query reads. By default a cursor is
base64url JSON of the last key read: clients can read the key values in it and change it. In a
web API, give the client a secret and cursors are sealed: encrypted, authenticated and bound to
the operation and the query's table, index and partition, so they neither show keys nor continue another query:

<!-- example: no-run: reads a secret from the environment and connects to AWS -->
```python
import os

import dynamoxy

client = dynamoxy.Client(region="eu-west-1", cursor_secret=os.environ["CURSOR_SECRET"])
# a random secret of at least 32 bytes (secrets.token_urlsafe(32)); [new, old] rotates
```

Either way, the query's partition key comes from your own logic (the authenticated user or
tenant), never from the cursor: re-check access on every page.

`page_size(n)` is DynamoDB's `Limit` (items *evaluated* per request, before filters); `limit(n)`
caps the items returned in total, and `page()` evaluates at most `limit` items too. A filtered page
can be empty while `cursor` is set. `pages()` cuts its last page at the limit, with a cursor right
after the page's last item. `first()` and `limit()` read only what they need, also with filters
(each request asks for what the limit still needs, four times more after a page that filters left
short) and for models with an entity type or unique attributes (whose reads carry a filter
dynamoxy adds); only the items returned are decoded.

`.prefetch(pages=1)` makes iteration, `pages()` and `all()` request up to `pages` pages ahead of your
loop's work; a read that stops early may have read them for nothing.

One stored item that does not decode raises `ItemDecodeError` and stops a query, scan or
`batch_get()`, before any item of its page is returned. Jobs that must read the others pass a
handler (sync or async), which gets the error (`.key`; `.errors`: `.path` and `.message` of each) and the item as stored:
`users.scan().on_decode_error(handler)`, also on queries and collection reads, and
`users.batch_get(keys, on_decode_error=handler)`. Each item left out emits `item.decode_failed`
(no values or keys) and does not count toward `limit()`; cursors lose and repeat none; what the
handler raises ends the read. It is not given items that a `filter()` leaves out. `count()` and `exists()` count such items.

A `batch_get()` that leaves keys unread raises `UnprocessedItemsError` and returns none of the items it
read: for a partial answer, make a call for each 100 keys (`asyncio.gather()`), each with its own `except`.

### Scans

```python
async for user in users.scan().filter(User.visits > 100):  # reads the whole table
    ...
busy = await User.scan(client).filter(User.visits > 100).all()  # the same from the model
everyone = await users.scan().segments(4).all()  # parallel scan: 4 segments, up to concurrency=16 at once
part = users.scan().segment(0, 8)  # one segment of a scan spread over workers
```

A segment's `page.cursor` continues only that segment (`users.scan().segment(0, 8).after(cursor)`):
any other read refuses it with `InvalidCursorError` before the request.

### Conditions and paths

Model attributes are typed paths: `User.visits > 3`, `User.name.begins_with("A")`,
`User.tags.contains("admin")`, `User.age.between(18, 65)`, `User.status.is_in([...])`,
`User.email.exists()`, `User.age.not_exists()`, `User.tags.size() > 2`,
`User.address["city"] == "Lund"`, `Stock.reserved < Stock.on_hand`. DynamoDB has no arithmetic in conditions: for `reserved + 3 <= on_hand`,
store `available` too and change it with both. Combine with `&`, `|` and `~` (or `dynamoxy.and_`, `or_`,
`not_`). Values are validated and encoded as the field stores them, also the element of
`contains()` (`Bird.seen.contains(moment)` on a `list[datetime]`). Like in DynamoDB, a comparison with a missing attribute is false (except `!=`): items
whose `tags` set is empty store no `tags` attribute, so select them with `User.tags.not_exists()`
or `User.tags == set()`, not `User.tags.size() == 0`. `None` is no attribute for model fields:
`User.age == None` matches items without `age`, or with a `NULL` (which reads as `None` too), also
for a field that cannot be `None` (items another writer stored without it).
`dynamoxy.F("raw", "path")` builds untyped paths for dict-level code.
`dynamoxy.condition("#s = :s", names={"#s": "status"}, values={":s": "x"})` is the escape
hatch for hand-written expressions: its text is code (a constant), and request data goes in
`values=`. Attribute names from a request (a sort or filter field) go through an allowlist of
model attributes, never `F(name)` (see docs/guides/security.md).

## 5. Writing

<!-- example: setup
stats = client.model(PageStats)
-->

```python
user = await User.create(client, user_id="u2", email="bob@example.com", name="Bob")  # new key only
# or, with an instance: user = User(user_id="u2", ...); await user.create(client)
await users.put(user)  # create or replace
user.name = "Robert"
await users.save(user)  # replace, but only if nobody changed it since it was loaded

await users.update(user, User.visits.add(1), User.tags.add({"vip"}))  # atomic, no read
await users.update(User.user_id.eq("u1"), User.name.set("Ada"))  # by key, without an instance
await users.update(user, User.visits.set(User.visits + 10), condition=User.visits < 100)
await stats.update(PageStats.page.eq("home"), PageStats.views.add(1), upsert=True)  # creates it when missing

deleted = await users.delete(user)  # returns the deleted item, or None (with a version(): VersionConflictError)
await users.delete("u3", condition=User.visits == 0)  # missing: ConditionalCheckFailedError, .item None
```

Update actions: `set(value or path or arithmetic)`, `set_if_not_exists(value)`, `add(n or set)`,
`increment(n)`, `decrement(n)`, `remove()`, `delete(set)` (alias `discard`), `append(list)`,
`append_or_create(list)`, `prepend(list)`. Nested paths work: `User.address["city"].set("Lund")`.
`User.nickname.set(None)` and `User.tags.set(set())` remove the attribute (as `put()` stores
nothing for `None` and empty sets). `remove()` of a field with a default stores no attribute, and
the item reads back the default; fields without one refuse it. Numbers are checked against the field
(`User.visits.increment(0.5)` raises `ValidationError`). Updates refresh the instance in place
with the stored result. What was assigned to other fields and not saved stays on top (`user.name = "x"` before
`users.update(user, User.visits.add(1))`: the item gets the visit, and the next `users.save(user)` the name). Of a field that was assigned
too, `set()`, `remove()` and `patch()` win, and `add()`, `append()` or a nested path raise `ConditionalCheckFailedError`
(`VersionConflictError` with a version) before anything is sent: save first, or `refresh()`, which drops unsaved changes. When the answer shows that another writer changed the assigned field meanwhile, the next `save()` or `put()` raises the same error rather than undo it:
`update()` the field with `.set()`, or `refresh()`, change again, save. Updates re-render templated attributes whose fields change, `updated_at` and
`version` included. Key, derived (templated) and immutable attributes cannot be updated, nor the
fields a key template uses. Keys can be stored keys or field values
(`devices.update({"device_id": uuid}, ...)`).

`User.create(client, ...)` validates its values like the constructor (type checkers check
them too); `await user.create(client)` writes an instance built already and returns it, stored
and bound. Every write of a repository takes `condition=`; when it does not hold,
`ConditionalCheckFailedError` is raised with `.item` set to the stored item.

`upsert=True` creates the item when it is missing, so the result must be a complete item: fields
the actions leave alone get their defaults (and existing items keep their values), derived keys
and the entity type are filled in, and every required field without a default must be set by the
actions, typically with `set_if_not_exists(...)`. Otherwise dynamoxy raises `ValueError` before
any I/O. `X | None` and set fields of key targets get no default, since `if_not_exists` would
replace an existing item's `None` or empty set: a created item reads those unless the actions set
them. For templated keys, pass the key as field values
(`orders.update((Order.customer_id.eq("c1"), Order.order_id.eq("o1")), ..., upsert=True)`, or a
dict of them). An older item that lacks a derived attribute gets it made of its own values: the upsert reads it.

### Partial updates

```python
body = {"name": "Ada Lovelace", "tags": {"vip"}}  # names and values from a request
user = await users.patch(User.user_id.eq("u1"), body, fields=[User.name, User.tags])

user.name = "Ada"
user.tags.add("beta")  # changes in place count
if changed := dynamoxy.changes(user):  # the SET/REMOVE actions of what changed; [] when nothing did
    await user.update(*changed)
```

`patch(target, values, fields=...)` changes an item from a dict; `fields=` (required) names what the
request may change (in a shared constant, by name: `("name", "tags")`; `dynamoxy.ALL_FIELDS` is everything, roles, balances and TTLs too: trusted data only). One `ValidationError` before any request lists every
name that is unknown, a key (or used by a key template), automatic, derived, immutable or not in
`fields=`, and every invalid value. Never build actions from request names with `getattr()`.
Values are validated as assignments (pydantic models: as pydantic does, aliases included). `None`
empties an `X | None` field and is refused by every other one, with a default or not; a name left out
changes nothing, so pass `body.model_dump(exclude_unset=True)`. A nested object replaces the stored one
(change one member with `User.address["city"].set(...)`). `{}` writes nothing and returns the item, after
the checks of an update. Rules that span fields hold (`@dynamoxy.validator`, pydantic model validators,
validators with a `ValidationInfo`), and `before_save` hooks run: for a model with any of these, `patch()` reads
the item, assigns the values at once and calls `save()`, which writes the attributes that changed, only while the item is the one read
(retried otherwise). So `after_save` hooks and an overridden `save()` see it (not `after_update`, `update()`; pass its `condition=` on to whatever writes the item), nothing is written when
nothing changes, the whole item must be valid, and `upsert=` and `token=` raise `TypeError` (`create()` the item; `tx.save()`
it in a transaction with a token). Other models take one `update()` and no read. `update()`
checks each value alone and runs no `before_save`: its values are your code's.
In a transaction: `tx.update(key, *users.patch_actions(body, fields=[User.name]), User.visits.add(1))`,
with the fields your own actions change left out of `fields=`; models with such rules or hooks refuse
it (`TypeError`): load, assign, `tx.save()`.

`dynamoxy.changes(instance)` compares a loaded instance with its item as read: fields that others
changed and the instance did not are not written. It sets whole fields, a set or map changed in place too
(`increment()` a counter; keep others' tags with `condition=User.tags == tags_as_read`),
stores what `save()` would (validators and `before_save` hooks run, on a copy; asynchronous ones raise
`TypeError`), and refuses instances that were not loaded and changed keys (`ValueError`). An unpickled instance
is bound to no repository: call it inside `with dynamoxy.use(client):`, or it raises `RuntimeError`.

### Writing through an instance

An instance that a repository read or wrote (also in a query or transaction) remembers that repository
and writes itself through it, hooks, versions and overrides of repository subclasses included:

```python
user = await users.get_or_raise(User.user_id.eq("u1"))
user.name = "Robert"
await user.save()  # users.save(user): create or replace, version-checked
await user.increment(User.visits)  # users.update(user, User.visits.increment()); a missing number counts as 0
await user.decrement(User.visits, 2, condition=User.visits >= 2)
await user.add(User.tags, "vip")  # a set element, or a set of them
await user.update(User.name.set("Bob"), User.tags.delete({"vip"}))  # any update actions
await user.refresh()  # reload in place
deleted = await user.delete()  # users.delete(user)
```

`add(path, value)` adds to numbers, adds set elements and appends one element to lists (creating
missing lists). `add`, `increment` and `decrement` take nested paths too
(`player.increment(Player.stats["wins"])`) and validate the value against the attribute before
any I/O. New instances, `copy()` results and unpickled instances are not bound: their methods
use the default client (section 4), and raise `RuntimeError` before any I/O without one; write
them with a repository first (`await user.create(client)`).
Instance writes check the version of versioned models (section 7).

### Batches

<!-- example: setup
new_entries = [Entry(account_id="a1", seq=seq, amount=Decimal(1)) for seq in range(1, 60)]
events_to_store = [Event(stream="s", seq=seq, kind="signup", at=datetime.now(UTC)) for seq in range(1, 150)]
-->

```python
await entries.batch_put(new_entries)  # any number; chunked, sent concurrently, unprocessed items retried
await entries.batch_delete([("a1", 1), ("a1", 2)])  # keys (partition, sort), instances or key dicts

async with client.batch_writer() as batch:  # buffers and flushes every 100 operations
    for event in events_to_store:
        await batch.put(event)
    await batch.delete((Event.stream.eq("s"), Event.seq.eq(1)))
```

Batch writes are unconditional and not atomic, and DynamoDB allows no two writes to the same key
in one request: the last one is kept. A batch writer writes the item as it was at
`batch.put()`, which runs `before_save` hooks, so one instance can be put for many items (`event.seq = n; await batch.put(event)`);
what you assign afterwards is an unsaved change. A queued put is left out if the same instance was saved, updated or deleted since. Batches are
refused for models with unique attributes (guard items need transactions; `delete_many()` deletes many, section 6). If items stay
unprocessed after every retry round, or their request failed (a retryable error in every round,
or one that stops the batch: not retried, or a clock skew error), `UnprocessedItemsError.unprocessed` lists
them, the write whose `put()` raised it too, as `("put", item)` or `("delete", key)` pairs of stored dicts (match them to your data by
key; one whose answer was lost may be stored), and `.error` holds the request's error, if one failed; only the writes known to be made update their
instances and run `after_*` hooks. An instance that `batch.put()` refuses (a hook or
validation raised) is not queued, and the others stay; what a flush's `UnprocessedItemsError` reports is no
longer queued. A block that raises writes nothing more (also no automatic flush of what other tasks
queue afterwards); `await batch.flush()` writes what is still queued. After the
`AfterHookError` of a flush, that flush was written and the rest was not; writing the whole block again is
safe while nobody else changed the items. A flush waits for an earlier one still sending the same key,
so the last write queued wins; tasks can share a writer.

A put (`put()`, batch puts) replaces the whole item, attributes that other writers set by
`update()` included (a "processed" flag, a counter): send it only for new items, or with a
condition.

A write of a loaded instance (`save()`, `put()`, batch puts) keeps the stored attributes that no
field declares (written by a newer version of the application during a rolling deploy, or by
another service); remove one with `update(item, F("old_name").remove())`. Documents read from an
item keep the map keys no field declares too; a new document replaces the map.

## 6. Unique values

```python
class Member(dynamoxy.Model, table="members"):
    member_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
```

dynamoxy stores a guard item per unique value (`_unique#Member#email#<value>`) in the same table
and writes it in the same transaction as the item. Creates, saves, puts, updates and deletes
keep the guards consistent; a taken value raises `UniqueConstraintError` (`.field`, `.value`).

- Unique per tenant (or any scope): make a templated field unique,
  `email_key: Attr[str] = field(template=KeyTemplate("EMAIL#{tenant_id}#{email}", allow_separators=["email"]), unique=True)`
  (an email may hold a `#`); writes and `update()`s of `email` render it again and move its guard.
- Without regard to case: `field(unique=True, validators=(str.casefold,))`. To keep the text as typed too, give that its own field and set both in
  every write: `update()` runs no `before_save` hook that would derive one from the other.
- Change unique values with `set(...)` or `remove()` (or `set(None)`; dynamoxy needs the new
  value). Numbers are guarded as DynamoDB stores them: `5`, `5.0` and `Decimal("5.00")` collide.
  Only strings, numbers, binary values and booleans can be unique (not sets, lists or maps).
- A write that creates or deletes an item with a unique value, or changes the value, is a transaction: twice the write capacity, plus two guard writes per
  changed value (one to set, remove or delete it). Other writes cost as usual. Batch writes are refused for them.
- When another writer changed the unique values of a loaded instance, `put()`, and `save()`,
  `update()` and `delete()` of unversioned models without a `condition=`, read the stored item
  and write again. In a transaction, or for an upsert (`update(..., upsert=True)`), such a write
  raises `ConditionalCheckFailedError` instead (a transaction in its `TransactionCanceledError`): `refresh()` the instance and retry. So does an upsert of
  a loaded instance with a unique value that it does not set, when the item is gone: `create()` the instance.
- **Delete many items** (a tenant's members) with `await members.delete_many(instances_or_keys_or_query)`: 50 items with one
  unique value in a transaction, guards included, each on the conditions of `delete()`; returns how many it was given, keys of missing items too. One
  conflict does not keep the others. `ItemsNotDeletedError` reports what is left: `.failed` (`.target`, `.key`, `.error`), `.deleted`.
  When its `.error` is set, the call stopped early (throttling, network, permission; `.failed` items it did not try have the error `None`): make it again
  later. Else the items changed (`VersionConflictError`): read them again, then delete those. An instance with a `version()` whose item another
  call deleted is reported so too, with `.error.item` `None`: nothing is left to do (a query of an index may still return such items). The same call again is safe, but deletes an item that was created under a key, or an instance without a version, since. Never delete
  such items with `table.batch_write()` or `delete_item()`: their values would stay taken. To delete a partition of several models,
  query a `client.collection(...)`, `batch_delete()` the models without unique fields, `delete_many()` the others, and
  repeat until the query is empty.
- Guard items are hidden from repository reads: at a guard's key, `get()` returns `None`,
  `exists()` `False` and `get_or_raise()` raises `ItemNotFoundError` (all raise `ValidationError` where a key template has another form), and queries of its partition
  read nothing (without a request), so no read tells whether a value is taken. Scans and counts
  leave guards out; dict-level reads (`repo.table`) see them. Model writes refuse a partition key
  value that starts with `_unique#` (`ValidationError`, before any request).
- Writing such items with other tools bypasses the guards: route writes through dynamoxy.
  Items stored before a field became `unique=True` have no guards either. A guard is only
  deleted by a write of the item that owns it: when two items hold one value, writes that would
  remove the value of the other one raise `UniqueConstraintError` ("belongs to another item");
  when the owner (`.item["_owner"]`) is gone or holds another value, the guard is stale.
- `await repo.verify_unique()` compares items and guards in one scan (`.missing`, `.orphaned`,
  `.duplicates`, `.invalid`, `.ok`); `await repo.repair_unique()` creates missing guards and
  deletes or reassigns orphaned ones, each on condition that the data is unchanged (`.skipped`
  otherwise: verify again). Values held by several items make it raise `ValueError` unless
  `skip_duplicates=True`: change the data. When their guard is stale, every write of these items is refused
  until `repair_unique(skip_duplicates=True)` deleted it. Do not log reports (they hold values).

## 7. Optimistic locking

With a `version()` field, `save()`, `update()`, `patch()` and `delete()` of a loaded instance check that the stored
version is the one it was loaded with (`put()` and batch writes do not):

```python
async def rename(user_id: str, name: str) -> User:
    user = await users.get_or_raise(User.user_id.eq(user_id))
    for _ in range(3):
        user.name = name
        try:
            return await user.save()
        except dynamoxy.VersionConflictError:
            await user.refresh()  # somebody else saved it meanwhile: reload and re-apply
    raise RuntimeError("too much contention")
```

Three tries suit an item that people edit. On one that many writers change (a balance), try more often and wait a random moment longer each time.

Adding a `version()` to a model in use: processes that still run the older model leave the version as it is, so a `save()` of a newer one can undo their
changes. Deploy the field first and change items by `update()`; deploy code that relies on `save()` once no process runs the older model.

`update()`, `delete()` and the `add()`/`increment()` of an instance check the version too, and for an item
stored before the model had one, loaded with `version` `None`, that it still has none;
`update()` of a key does not (the atomic actions are safe without it). A version a client sent
(an HTTP `If-Match`) needs no read:
`users.update(User.user_id.eq(user_id), User.name.set(name), condition=User.version == expected)`
(`patch()` takes the condition too) raises `ConditionalCheckFailedError` (`.item` is the stored item; `ItemNotFoundError` when it is
missing). Every write, `update()` by key included, gives the item a new version and
`updated_at`: a counter on a versioned item (comments, views) makes every editor's version
stale and moves it in indexes sorted by `updated_at`, so keep hot counters in an item of their
own and update them by key. Versions are random tokens (`Attr[str]`), not counters: an instance
loaded before the item was replaced or deleted and created again never matches them.

## 8. Transactions

<!-- example: setup
class Inventory(Model, table="inventory"):
    sku: Attr[str] = partition_key()
    stock: Attr[int]


class Cart(Model, table="carts"):
    cart_id: Attr[str] = partition_key()


await client.create_tables(Inventory, Cart)
await client.table("audit").create(partition_key=("pk", "S"), sort_key=("sk", "S"))
account = await Account.create(client, account_id="a1", owner="Ada", balance=Decimal(100))
await Inventory.create(client, sku="sku-1", stock=3)
cart = await Cart.create(client, cart_id="cart-1")
order = Order(customer_id="c1", order_id="o3", total=Decimal(30))
-->

```python
async with client.transaction() as tx:  # commits when the block ends without an exception
    tx.create(order)
    tx.update(account, Account.balance.add(-order.total), condition=Account.balance >= order.total)
    tx.check(Inventory, Inventory.sku.eq("sku-1"), Inventory.stock > 0)  # a key of two fields: a tuple
    tx.delete(cart)
    tx.put_item("audit", {"pk": "order#o1", "sk": "created"})  # dict-level operations work too
```

Model operations behave exactly like their repository counterparts (validation, hooks, versions,
timestamps, unique guards, derived keys). Saved and updated instances hold what is stored after the commit.
A transaction is all-or-nothing and costs twice the capacity of the same writes (index writes cost the same). Limits: 100
operations (guard items count), 4 MB, and one operation per item (guard items included: two
steps that take or free one unique value raise `ValidationError` before the commit).

```python
try:
    async with client.transaction() as tx:
        ...
except dynamoxy.TransactionCanceledError as error:
    for reason in error.cancellation_reasons:
        if reason.failed:
            print(reason.operation, reason.code, reason.error)  # e.g. "create Order", ItemAlreadyExistsError
```

`error.errors` holds the specific error of each failed condition (`ItemAlreadyExistsError`,
`VersionConflictError`, `UniqueConstraintError`, `ItemNotFoundError`, else
`ConditionalCheckFailedError` with `.item`, `None` for a missing item). `.item` is the stored
item as a dict (attribute names, plain numbers, `_wid` included), not an instance: decode it with
`client.model(Account).from_item(error.item)`. Match reasons to your
`tx.*()` calls by `reason.step`, their position from 0, and take only those with `code == "ConditionalCheckFailed"` as refused
(a conflict's have steps too): `reason.index` counts the guard items of unique
values too.

dynamoxy's own retries of a commit reuse its idempotency token, so a retried commit is applied
once, and a commit that puts or updates a model item settles an unknown outcome (section 13).
To make *your* retries idempotent (a client repeating a request), create a record keyed by the
request's id in the transaction (section 12, Web applications). `client.transaction(token=request_id)`
does it for 10 minutes without a record: a repeat that is no longer the same request (a new
`updated_at()`) is settled by the write ids the token derives, or raises
`IdempotentParameterMismatchError` when no item holds one. That does not mean "applied already": the
first one was applied and another writer wrote the items since, or it was canceled (DynamoDB keeps that
token too), or the token names another write. Nothing tells which: read the items. The record has no such
case, and lets a request that was refused be made later with its id.

Updates and deletes by key take the model from the key values:
`tx.update(Account.account_id.eq("a1"), Account.balance.add(5))`,
`tx.delete(Cart.cart_id.eq("cart-1"))`. A key without them (`{"cart_id": "cart-1"}`) needs `model=Cart`
unless the actions name the model's attributes.

Consistent multi-item reads:

```python
customer, placed = await client.transact_get(  # a tuple: Customer | None, Order | None
    dynamoxy.Get(Customer, Customer.customer_id.eq("c1")),
    dynamoxy.Get(Order, Order.customer_id.eq("c1"), Order.order_id.eq("o1")),
)
```

## 9. Single-table design

Several models can share a table. Give each an `entity=` (stored in the `_type` attribute) and
key templates:

<!-- example: new-namespace: section 4 declared these models already, in a setup -->

<!-- example: setup
from datetime import UTC, datetime
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, field, partition_key, sort_key


class User(Model, table="users"):  # as in section 2
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
    visits: Attr[int] = field(default=0)

    by_email = GlobalIndex(partition_key=email)


class Event(Model, table="events"):  # as in section 3
    stream: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()


class Account(Model, table="accounts"):  # as in section 3
    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal] = field(default=Decimal(0), ge=0)


client = dynamoxy.testing.memory_client()
-->

```python
class Customer(Model, table="app", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    name: Attr[str]


class Order(Model, table="app", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    status: Attr[str] = field(default="new")
    placed_at: Attr[datetime]
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    gsi1sk: Attr[str] = field(template="{placed_at}")
    total: Attr[Decimal] = field(default=Decimal(0))

    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)
```

- `orders.query(Order.customer_id.eq("c1"))` queries `pk = "CUSTOMER#c1"` and adds
  `begins_with(sk, "ORDER#")` automatically, so only orders come back. A `where()` condition
  replaces it (`.where(Order.sk.begins_with("ORDER#2026"))`); the entity type keeps other models
  out.
- Templates render numbers as stored (`Decimal("1.50")` → `1.5`) and format datetimes with a spec
  (`{placed_at:%Y-%m}`) in UTC, so items read back render the same keys.
- `orders.query(Order.status.eq("paid"), index=Order.by_status)` renders the index key from the template;
  `None`, or a value its codec stores as no attribute (an empty set), raises `ValidationError`,
  since no index entry can have it.
- Updating `status` recomputes `gsi1pk` (an update by key reads the item first when the template needs
  fields that neither the update sets nor the key gives; one of a loaded instance does not. Both require them unchanged when it writes: an update by key reads again if
  another writer changed them).
- `client.collection(Customer, Order).query(Order.customer_id.eq("c1")).all()` returns both entity types,
  decoded by `_type`. Two models of one entity type (an older shape kept for a migration) each
  read the entity's items on their own, but a collection or `streams.changes()` given both raises
  `TypeError`: it could not tell which decodes an item.
- A subclass (`class Admin(Member, entity="Admin")`) has its own repository: `client.model(Member)`
  raises `TypeError` for an `Admin` instance. Document fields refuse instances of subclasses of
  their document class.
- Reads by key see the model's own items, as queries do: where the item with a key is another
  model's (or a guard item, section 6), `get()` returns `None`, `exists()` `False`,
  `batch_get()` and `transact_get()` skip it, and `get_or_raise()` and `refresh()` raise
  `ItemNotFoundError` naming the other model. A key from user input needs no special case for
  another entity's well-known id (a settings row). `from_item()` of another model's item raises
  `ItemDecodeError`.
- `client.create_tables(Customer, Order)` creates the shared table once, with every index.
- Existing layouts without `_type`: `entity=dynamoxy.SortKeyPrefix("round#")` (the model's items
  are those whose sort key starts with it: queries add `begins_with`, scans filter, writes and keys
  without the prefix, `get()`'s too, raise `ValidationError`; of nested prefixes, `order#` and
  `order#line#`, the longest has an item, and the other model neither reads nor writes it) or
  `entity=dynamoxy.FieldValue("record_type", "plan")` (an attribute of their own: queries and scans filter on it, reads by key leave out what another model claims, writes store it; it may be a field such as an
  index key, declared `field(template="plan")`). Collections, `from_item()` and
  `streams.changes()` tell items apart the same way. Keep the old service's timestamp format
  (`datetime_format="iso_z"` for `2026-05-01T12:00:00.000000Z`, a codec as below for whole seconds, for `created_at()` too: `Attr[Annotated[datetime, dynamoxy.UseCodec(Seconds())]]`). Writes add `_wid`: where the old service
  refuses unknown attributes, or a job run again must write equal items, declare the model with `write_ids=False` (costs: section 13).
- Old items whose keys hold values that no attribute does (`sk = "EVT#<time>#<id>"`, no `time` attribute): declare
  the fields `at: Attr[datetime] = field(from_key=True)` with the usual key templates. They are read from the stored key
  and never stored; with `write_ids=False` and `SortKeyPrefix` writes keep the old layout. Give them to reads by key
  and `query()` as usual. Conditions, filters and projections of them raise `ValidationError`, updates `ValueError` (DynamoDB cannot
  see them): use the key, `.where(Event.sk.begins_with("EVT#2026-05"))`. A key in another form than the
  field writes (`12:00:00Z` for `12:00:00.000000+00:00`, `7` for `{n:03d}`) raises `ItemDecodeError`: give the
  field a `codec=` that writes the stored form (`codec=Seconds()` below). Keys that could be read in two ways raise `TypeError` when the class is defined
  (`"{a}{b}"`; two values that may hold a separator). `field(from_key="if_missing")` stores the
  fields with every write of a whole item: `rewrite(lambda item: item)` moves a table to stored fields.

  ```python
  class Seconds(dynamoxy.codecs.DateTimeCodec):  # "2026-05-01T12:00:00Z"
      def validate(self, value: object) -> datetime:
          return super().validate(value).replace(microsecond=0)

      def encode(self, value: datetime) -> str:
          return str(super().encode(value))[:19] + "Z"
  ```

- A model without an entity takes the table's other items: those no other model claims by its
  entity name, `FieldValue` or `SortKeyPrefix` (a thread's replies, keyed by ids, next to a
  `SortKeyPrefix("header")` row). Its reads by key find no item where another model claims the
  item, its queries and scans leave such items out (prefixes in a query of the table are checked
  on the client, and `count()` then transfers the keys of the items it reads), and its writes
  raise `ValidationError` for a key that another model's sort key prefix claims (an update or delete
  by key of an item that another model claims by its entity name is applied, and then raises
  `ItemDecodeError`).

## 10. Tables

```python
await client.create_tables(User, Event)  # ResourceInUseError if one exists (exist_ok=True skips)
await client.ensure_tables(User, Event)  # creates what is missing: tables, global indexes, TTL
await client.delete_tables(Event)

table = client.table("users")  # logical name; table_prefix/table_names apply
await table.describe()  # TableDescription: keys, indexes, billing, stream, ...
await table.update_settings(billing=dynamoxy.Billing.provisioned(5, 5), stream="NEW_AND_OLD_IMAGES")
await table.update_settings(deletion_protection=True)
await table.enable_time_to_live("expires_at")
await table.tag({"team": "payments"})
recovery = await table.enable_point_in_time_recovery()
backup = await table.create_backup("before-migration")
await client.table("users-restored").restore_backup(backup.arn)
await table.restore_to("users-earliest", at=recovery.earliest_restorable)  # at=None: the latest
```

`ensure_tables()` never deletes or changes keys; it raises `TypeError` when a table's key, the key
of an index with the same name or the TTL attribute differs from the models, or when an index
projects less than the models declare (`KEYS_ONLY`/`INCLUDE` where they expect `ALL`), before it
changes that table (create a new table or index and migrate). An index that projects more is
fine. Local indexes can only be created with the table. DynamoDB allows one change of a table's
TTL an hour (`ValidationError` otherwise, in tests too), `delete_table()` waits for an index
being created first, `enable_point_in_time_recovery()` and `create_backup()` wait up to five minutes
until DynamoDB has backups of a new table, and `restore_to()` without `at` restores the table as it was about five
minutes ago (the latest restorable time). A restore takes minutes to hours: `restore_backup()` and `restore_to()` wait up to an hour
(`timeout=`) and then raise `TransportError` while DynamoDB goes on: `wait_until_active(timeout=...)`, don't restore again. In production, prefer
infrastructure as code for tables and call `ensure_tables()` only in development and tests.

`Client(table_prefix="dev-")` separates environments sharing an account (`users` →
`dev-users`, for every operation including `create_tables()`); read the prefix from settings
rather than putting environment names in models. `table_names={"users": "legacy_users"}` maps
individual logical names, used as given without the prefix.

## 11. The dict-level API and PartiQL

For data without a model (migrations, admin tools, other teams' tables):

<!-- example: setup
await client.table("legacy").create(partition_key=("pk", "S"), sort_key=("sk", "N"))
items = [{"pk": "c", "sk": n} for n in range(30)]
keys = [{"pk": "a", "sk": 1}]
-->

```python
from dynamoxy import F

table = client.table("legacy")
await table.put({"pk": "a", "sk": 1, "payload": {"x": 1}}, condition=F("pk").not_exists())
item = await table.get({"pk": "a", "sk": 1})
await table.update({"pk": "a", "sk": 1}, F("payload", "x").add(1))
rows = await table.query(F("pk") == "a", F("sk").between(1, 10)).filter(F("payload").exists()).all()
await table.batch_write(puts=items, deletes=keys)

rows = await client.execute('SELECT * FROM "legacy" WHERE pk = ?', "a")
rows = await client.execute('SELECT * FROM "legacy" WHERE pk IN [?, ?] ORDER BY pk, sk DESC', "a", "b")
await client.execute_transaction([("INSERT INTO \"legacy\" VALUE {'pk': ?, 'sk': ?}", ["b", 1])])
```

`batch_write()` takes each key once: two writes of one key raise an error (`ValidationError` naming
their positions in a batch of over 25 writes, looked up with one `DescribeTable` per table). Give the batch writer's
`put_item()` the item's `key=` where the last write is to win.

Values are plain Python values (`str`, `int`, `Decimal`, `bytes`, `bool`, `None`, `list`,
`dict`, `set`). PartiQL statements take physical table names. In a statement, put double
quotes around attribute names, since DynamoDB refuses some 250 words without them (`SELECT "size"`, `SET "count" = ?`),
and give `SET` a list or map as one parameter (`SET tags = ?`, not `[?]`). `dynamoxy.to_wire()` and
`dynamoxy.from_wire()` convert items to and from DynamoDB's typed JSON (boto3, Streams, exports).

### Streams and Lambda

Turn DynamoDB Streams records (a Lambda event) into changes of models with `dynamoxy.streams`;
never decode stream images by hand: guard items of unique values and other entities of the table
come through the stream too.

<!-- example: no-run: a Lambda handler, which AWS invokes with a DynamoDB Streams event (docs/guides/streams.md runs one) -->

<!-- example: setup
import asyncio


async def project(order: Order | None) -> None: ...
-->

```python
import logging

from dynamoxy import streams

client = dynamoxy.Client()  # module level, reused across invocations


async def handle(event: streams.StreamEvent) -> dict[str, list[dict[str, str | None]]]:
    current: str | None = None
    try:
        for change in streams.changes(event, Order, client=client):  # Iterator[Change[Order]]
            current = change.sequence_number
            if change.event_name == "INSERT":  # "INSERT" | "MODIFY" | "REMOVE"
                await project(change.new)  # change.new / change.old: Order | None
            elif change.expired:  # a REMOVE by Time to Live
                ...
    except dynamoxy.StreamRecordError as error:  # an image that does not fit, a malformed record
        logging.exception("record %s does not decode", error.sequence_number)
        return {"batchItemFailures": [{"itemIdentifier": error.sequence_number}]}
    except dynamoxy.DynamoxyError:
        logging.exception("record %s failed", current)  # Lambda retries it, and logs nothing itself
        return {"batchItemFailures": [{"itemIdentifier": current}]}
    return {"batchItemFailures": []}


def handler(event: streams.StreamEvent, context: object) -> dict[str, list[dict[str, str | None]]]:
    return asyncio.run(handle(event))
```

- Guard items and entities not given are skipped; images are dispatched by the type attribute,
  records without images (`KEYS_ONLY`) by key templates. `change.new`/`change.old` follow the
  stream's view type (`None` when it leaves the image out); `change.key` is the stored key.
- `client=` binds instances to the client's repositories (`save()` works, `after_load` hooks
  run, versions are checked) and reads only the records of the models' tables (a
  `stream.table_skipped` warning names each other table: often a wrong `table_prefix`). Without
  it, instances are unbound and no client is needed.
- One image: `client.model(User).from_item(dynamoxy.from_wire(image))` (bound) or
  `User.from_item(...)` (unbound); both refuse guard items and other models' items
  (`ItemDecodeError`).
- `changes()` ends with the first record that does not decode (its old image counts too), and Lambda retries that record
  until it expires, with the shard's later ones waiting; `MaximumRetryAttempts` alone gives up the rest of its batch with it. Call
  `changes([record], ...)` for each record, put aside what raises `StreamRecordError`, and report the first other failure by its sequence number.
- Lambda delivers records at least once: make effects idempotent (section 12). A counter
  `add(1)` per record counts a redelivered record twice: write it in a transaction with a
  marker on the record's item, by key (`tx.update({"customer_id": ..., "order_id": ...},
  Order.counted_at.set(now), condition=Order.counted_at.not_exists(), model=Order)`; the image as an
  instance would fail its version check once the item was written again), and skip the change only when the marker's own
  `reason.code` is `"ConditionalCheckFailed"` (a `"TransactionConflict"` was not counted). A
  projection of values that change needs a number that every write of the source adds 1 to: write
  the projected item with `condition=Row.revision.not_exists() | (Row.revision < revision)`
  (`version()` is random, not an order), and take its `ConditionalCheckFailedError` as done.

## 12. Application patterns

### Repositories as the data layer

Subclass `Repository` for each aggregate and give it intention-revealing methods. Services
depend on repositories, never on raw DynamoDB calls:

<!-- example: setup
class EmailTakenError(Exception):
    pass
-->

```python
class UserRepository(dynamoxy.Repository[User]):
    async def by_email(self, email: str) -> User | None:
        return await self.query(User.email.eq(email), index=User.by_email).first()

    async def record_visit(self, user_id: str) -> User:
        return await self.update(User.user_id.eq(user_id), User.visits.add(1))


class SignupService:
    def __init__(self, users: UserRepository) -> None:
        self.users = users

    async def sign_up(self, user_id: str, email: str, name: str) -> User:
        try:
            return await self.users.create(User(user_id=user_id, email=email, name=name))
        except dynamoxy.UniqueConstraintError:
            raise EmailTakenError(email) from None
```

Build repositories once from the shared client: `UserRepository(client)`. Instances read
through a repository subclass write through it too (`await user.save()` calls
`UserRepository.save`), so overrides for auditing or tenant checks apply to them.

### Web applications (FastAPI or similar)

Create the client in the application's lifespan and share it:

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    async with dynamoxy.Client() as client:
        app.state.users = UserRepository(client)
        yield


app = FastAPI(lifespan=lifespan)
```

For model calls without a client in handlers, set the process-wide default in the lifespan (a
`dynamoxy.use()` block there does not reach requests, which run in other tasks):

<!-- example: new-namespace: another version of the lifespan above -->

<!-- example: setup
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

import dynamoxy
-->

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    async with dynamoxy.Client() as client:
        dynamoxy.set_default_client(client)
        try:
            yield
        finally:
            dynamoxy.set_default_client(None)
```

An API follows docs/guides/security.md (rule 9: access from the session, bounded input,
allowlisted attribute names, sealed cursors, least-privilege IAM). Map
`ValidationError` (`InvalidCursorError` included) to 400 (or 422, whichever your API answers
invalid input with), `ItemDecodeError` (stored data that does not fit its model) to 500,
`ItemNotFoundError` to 404, `ConditionalCheckFailedError` (its subclasses included) to 409 (412 where the condition is an `If-Match`; the step of a transaction that failed is
`reason.step`, section 8),
`TransactionCanceledError` by its first specific error when it has one (`error.errors[0]`: an
`ItemAlreadyExistsError` of a `tx.create()` is a 409 too; it is not a
`ConditionalCheckFailedError` itself; `.errors` is empty for conflicts and throttling, a 503 when
`.retryable`), `WriteOutcomeUnknownError` to 504 (the write may have been applied: the caller
repeats it with the same `token=` or idempotency key, or reads), `AfterHookError` to 500 (the write
was applied, a hook of it failed) and other errors to 503 when
`.retryable`, else 500 (section 14; docs/guides/patterns.md has the handler). Measure what a request costs with
`dynamoxy.collect()` (section 15) and expose it in logs.

A request the client sends again (a timeout, a dropped connection, a queue's redelivery) must
not apply its writes twice. Create a record of the request in the transaction that does its work,
keyed by its idempotency key (an `Idempotency-Key` header, a message id), and when the transaction
is canceled, look for the record: it answers a repeat however late, a copy that ran at the same
time, and a key used again for something else.

<!-- example: new-namespace: a handler of its own -->

<!-- example: setup
from decimal import Decimal

import dynamoxy
from dynamoxy import Attr, Model, partition_key


class Account(Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal]


class KeyReusedError(Exception): ...


client = dynamoxy.testing.memory_client(tables=(Account,))
await Account.create(client, account_id="a1", balance=Decimal(100))
-->

```python
class Withdrawal(Model, table="withdrawals"):
    request_id: Attr[str] = partition_key()
    account_id: Attr[str]
    amount: Attr[Decimal]


async def withdraw(request_id: str, account_id: str, amount: Decimal) -> Withdrawal:
    wanted = Withdrawal(request_id=request_id, account_id=account_id, amount=amount)
    try:
        async with client.transaction() as tx:
            tx.create(wanted)
            tx.update(
                Account.account_id.eq(account_id), Account.balance.add(-amount), condition=Account.balance >= amount
            )
    except dynamoxy.TransactionCanceledError:
        made = await Withdrawal.get(client, Withdrawal.request_id.eq(request_id), consistent=True)
        if made is None:
            raise  # not made: too little money, or a conflict
        if (made.account_id, made.amount) != (account_id, amount):
            raise KeyReusedError(request_id) from None  # another request with this key: 409 or 422
        return made
    return wanted
```

<!-- example: setup
await client.create_tables(Withdrawal)
first = await withdraw("req-7f3a", "a1", Decimal(10))
assert await withdraw("req-7f3a", "a1", Decimal(10)) == first
try:
    await withdraw("req-7f3a", "a1", Decimal(20))
except KeyReusedError:
    pass
else:
    raise AssertionError
assert (await Account.get_or_raise(client, Account.account_id.eq("a1"))).balance == 90
-->

For a write that needs no record, pass the key as `token=` (1 to 36 ASCII characters) to `update()`,
`delete()` or `client.transaction()`: the retry returns what the first attempt wrote (twice the
write units). It holds for 10 minutes only, and the same key with another amount returns the
first result rather than an error. A token names one write (`f"{key}:debit"` for a second one).
Make it once for each request, outside the loop or function that repeats the call: a
`token=str(uuid.uuid4())` inside names another write for each attempt, and two can be applied.
`IdempotentParameterMismatchError` on a retry means that the first was applied and another writer wrote
the item since, or that it was refused: never answer that it was made, read the item. A write that may be
refused and sent again later (too little money) needs the record. After a `VersionConflictError`, load the
item and use the same token again at once. `WriteOutcomeUnknownError`: make the same call again. `create()` alone needs neither.
Bound handlers with `dynamoxy.deadline()` rather than `asyncio.timeout()`, as it settles a write that it cuts, by a read that may take the
client's `RetryPolicy(total_timeout=)` more (without one, or in a shorter block, as long as the block). So give it the time there is, less
`total_timeout` and the time to answer; without a `total_timeout`, half of the time (docs/guides/deployment.md has a Lambda handler).

A PATCH handler declares the body as a class of optional fields, and passes on what was sent:

<!-- example: new-namespace: a handler of its own -->

<!-- example: setup
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key


class User(Model, table="users"):
    user_id: Attr[str] = partition_key()
    name: Attr[str] = field(min_length=1)
    bio: Attr[str | None] = field(default=None)
    role: Attr[str] = field(default="member")


app = FastAPI()
client = dynamoxy.testing.memory_client(tables=(User,))
users = client.model(User)
await users.create(User(user_id="u1", name="Ada", bio="Mathematician"))
-->

```python
class UserPatch(BaseModel, extra="forbid"):  # only what a client may change: no role
    name: str | None = None
    bio: str | None = None


@app.patch("/users/{user_id}")
async def patch_user(user_id: str, body: UserPatch) -> dict[str, str | None]:
    try:
        user = await users.patch(
            User.user_id.eq(user_id),
            body.model_dump(exclude_unset=True),  # a field not sent stays; {"bio": null} removes it
            fields=[User.name, User.bio],
        )
    except dynamoxy.ItemNotFoundError:
        raise HTTPException(404) from None
    except dynamoxy.ValidationError as error:  # {"name": null}, {"name": ""}; nothing was written
        raise HTTPException(422, [{"field": e.path, "message": e.message} for e in error.errors]) from None
    return {"name": user.name, "bio": user.bio}


assert await patch_user("u1", UserPatch(bio=None)) == {"name": "Ada", "bio": None}
```

Tests of such an application build it with a memory client (a factory parameter of the app, or
a dependency override) and run its lifespan around the requests: httpx's `ASGITransport` does not
run lifespans, so wrap it in `async with app.router.lifespan_context(app):`, or use FastAPI's
`TestClient(app)` as a context manager.

### Idempotent consumers

A queue consumer may see a message twice: create the record of the message id in the transaction of
its writes, as above, and acknowledge the message when the record is there. On a single item, a
condition does: `update(..., condition=Entry.last_message_id != message_id)`.

### Migrations of stored data

Add new fields with defaults (old items decode with the default; `X | None` and set fields read
them as `None` and an empty set, so backfill those that need it). Upgrade old shapes in
`@dynamoxy.after_load`, which runs only on items that decode. Changing a field's type: items stored
with the old type raise `ItemDecodeError`; declare both types (`Attr[int | str]`) until every item
is rewritten. Drop a retired attribute with `update(item, F("old").remove())`. Changing a key or a
key template is a new table.

Rewrite stored items with `repository.rewrite()`, not with a scan loop of your own. It saves what a
function returns for each item, writing only the attributes that changed (nothing: the item is skipped), in parallel segments, with a read capacity limit:

<!-- example: setup
from dynamoxy import field


class Member(dynamoxy.Model, table="guide-members"):
    member_id: Attr[str] = partition_key()
    level: Attr[int]
    plan: Attr[str | None] = field(default=None)


members = dynamoxy.testing.memory_client(tables=(Member,)).model(Member)
await members.table.put({"member_id": "m1", "level": 1})
await members.table.put({"member_id": "m2", "level": "2"})
await members.table.put({"member_id": "m3", "level": "3", "plan": "enterprise"})
cursors: list[str | None] = []


async def store_cursor(progress: dynamoxy.RewriteResult) -> None:
    cursors.append(progress.cursor)
-->

```python
def upgrade(member: Member) -> Member | None:
    if member.plan is not None:
        return None  # nothing to do: an item may be given again
    member.plan = "free"
    return member  # the instance given, changed (not a copy())


def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Member | None:
    # An item that does not decode: return it converted, or None to leave it (it counts as failed).
    if not isinstance(item.get("level"), str):
        return None  # not the old shape: convert only what you recognise
    member = members.from_item({**item, "level": int(item["level"])})  # nothing but what does not decode
    return upgrade(member) or member


result = await members.rewrite(
    upgrade, segments=4, max_read_units=200, on_decode_error=convert, on_progress=store_cursor
)
print(result.read, result.written, result.skipped, result.failed)
```

- For a dry run, return `None` in the transform and in `on_decode_error`, and count there. Written items get a new `updated_at()`, unless `keep_updated_at=True`.
- Store the `cursor` of the `RewriteResult` that `on_progress` (sync or async) is given after each page, which may hold
  no item of the model (guard items); after a crash, `rewrite(..., after=cursor)` continues. It
  never misses an item, but gives some again: functions must bear running twice on one.
- The function changes the instance and returns it, and must not write that same item in another way
  (`save()`, an update by key, a transaction, a batch): it could be given the item again, up to 8 times.
  One that writes the item itself returns `None`. What it does to other items must bear being repeated.
- Other writers keep their changes, with or without a `version()`, dynamoxy's or not (the item's
  attributes are compared, up to 100): a changed item is read and given again, a deleted one stays
  deleted. An attribute that no field declares stays, unseen by your functions: declare a renamed field's old name too.
  Only an item with more than 4 KB of update expression (some 300 attributes changed at once) is put whole.
- A model without `entity=` in a shared table also gets the items of entity types whose models the
  process did not import: `on_decode_error` must check the item (`_type`, its key) before
  converting it, or it stores them as its own model. It cannot change values the key is made from.
  What it raises ends the rewrite, also with `on_error`: return `None` for what it cannot convert.
- Until it is done, `update()` by key of an item in the old shape is applied and then raises `ItemDecodeError`:
  give the field a codec that reads both (`class PointsCodec(dynamoxy.codecs.IntCodec)` with its own
  `decode`), and return each item as it is: those stored differently are written. Conditions, `add()` and a unique value's
  guard still see what is stored (a number stored as text fails `Account.balance >= 5`, whatever the codec reads), and so must a dry run:
  count over `client.table(...).scan()`. `client.table(...).update()` leaves `version()` and the guards of
  `unique` fields as they were, and creates a missing item.
- The first item that does not decode, or whose write is refused, ends the rewrite, unless
  `on_decode_error`, or `on_error` (given the error and the instance), takes it; service failures always end it.

Adding `unique=True` to a field with stored items (or renaming the entity type or a unique
field's stored name): deploy the model, run `repair_unique(skip_duplicates=True)`, then `verify_unique()`,
resolve its `duplicates` (an `.owner` first), then `repair_unique()` until `verify_unique().ok`; until then the stored values are not guarded.
Values are compared as stored: where a validator normalizes them (lower case), `rewrite()` the items first, with a function
that assigns the field again (`user.email = user.email`): reads do not run `field(validators=...)`.

## 13. Configuration cheat sheet

| `Client(...)` option | Default | When to change it |
| --- | --- | --- |
| `region`, `profile`, `credentials` | AWS configuration chain | Explicit environments; prefer roles over static keys |
| `endpoint_url` | AWS | DynamoDB Local, emulators, VPC endpoints |
| `timeout` | `10.0` | Time limit of one attempt (seconds) |
| `connect_timeout` | `3.1` | Connection establishment |
| `max_connections` | `128` | Requests in flight (and HTTP connections) per client; calls beyond it wait for a slot (`request.queued`) for at most the attempt's `timeout` (then a retryable `TransportError` that sent nothing), never past `total_timeout`. Raise it for very high concurrency per process |
| `connection_idle_timeout` | `30.0` | Idle connections closed after this, so none that a frozen Lambda environment lost is reused (in Lambda, `await client.wait_for_hooks()` before each invocation's `asyncio.run()` ends, so async event hooks finish) |
| `retry` | `RetryPolicy(max_attempts=4, base_delay=0.05, max_delay=5.0)` | `RetryPolicy.none()` for latency-critical paths (with `batch_max_rounds=1` for managed batches); more attempts for batch jobs |
| `RetryPolicy(total_timeout=...)` | `None` | The time limit of a call across its attempts and delays; use it instead of `asyncio.timeout()` around a call, which loses `WriteOutcomeUnknownError` and its settlement |
| `with dynamoxy.deadline(seconds):` | none | The same limit for the calls of a block (and its tasks), whichever of the two ends first: the time a web request or Lambda invocation has left (`with ... as d`: `d.remaining`, `None` before the block). Of nested blocks the earliest end counts |
| `RetryPolicy(budget=..., throttle_base_delay=..., throttle_max_delay=...)` | `500`, `1.0`, `20.0` | The client-wide retry budget (retries stop when an outage spends it; conflicts on a hot item take nothing from it; `None` disables it) and the longer backoff after throttling and between rounds of unprocessed batch items |
| `cursor_secret` | none | Seal cursors in web APIs (section 4, "Pagination") |
| `table_prefix`, `table_names` | none | Environments sharing an account (section 10) |
| `consumed_capacity` | `"TOTAL"` | `"INDEXES"` for per-index costs, `"NONE"` to skip reporting |
| `batch_concurrency`, `batch_max_rounds` | `4`, `8` | Large batch jobs |
| `slow_operation_threshold` | none | Emit `request.slow` events for slow requests (each one of a managed batch, not the batch) |
| `telemetry` | `Telemetry()` | `None` to disable OpenTelemetry spans and metrics |
| `logging` | every event to `dynamoxy.*` loggers | Levels per kind, disabled kinds, structured fields |
| `event_buffer` | `10000` | Very bursty hooks |
| `hook_tasks` | `1000` | Async event hooks running at once; past it events are dropped for them (`client.events.dropped_hooks`): keep async hooks quick |

### Retries and unknown outcomes

- Retried, with exponential backoff and full jitter: throttling, server errors, transaction
  conflicts, replicated write conflicts of global tables, too many control-plane operations at
  once (`LimitExceededException`, with throttling's backoff; not the one online index a table
  builds at a time) and timeouts. A signature refused because the host's clock is off is retried
  once, at once (the AWS SDK corrects its clock from the response). Conditional and validation
  failures are never retried.
- A failure to connect (refused, DNS, TLS, no file descriptors, a timeout while connecting) sent
  nothing: every write is sent again after it, increments too.
- A write whose attempt timed out, lost its connection, got a 5xx or an answer that cannot be read
  (empty, cut short, a proxy's page) may have been applied: it is sent again only when it applies
  once even when sent twice (transactions, puts, deletes, `SET` updates; not number increments,
  `append()`, or a change of a list's element, such as `F("tags", 0).delete({"x"})`).
- Model writes store a random write id (`_wid`) and settle such an outcome by reading the item:
  a `create()`, `put()`, `save()`, `update()` or `increment()` that was applied succeeds, applied
  once, also when it writes the guard items of `unique` fields. So do deletes of models with
  `unique` fields that check no version or condition (settled when the item is gone),
  `client.transaction()` commits that put or update a model item, and `repair_unique()` fixes.
  Table operations check the table: a `create_tables()`, `delete_table()`, index or TTL change
  that its own lost attempt applied succeeds.
- Otherwise (another writer wrote in between, other deletes, transactions that delete and
  put or update nothing, the dict-level API, models declared with `write_ids=False`, `create_backup()` and
  restores) the call raises `WriteOutcomeUnknownError`, never a conflict error, a retryable
  `ThrottlingError`/`InternalServerError`, or the `AccessDeniedError` of a token that expired before a
  later attempt: read the item (`.item`), then decide.
- A cancelled call (`asyncio.timeout()`, a disconnected client, a failed `TaskGroup` sibling)
  raises `asyncio.CancelledError`/`TimeoutError` and is not settled: cut before its write was sent, it
  wrote nothing; cut after, it may have been applied (guards stay consistent with their items). The
  instance's next write (not one in a transaction or batch) settles it, whatever its kind: the same `create()`, `save()` or `update()` (its
  condition too; two different `token=` make two updates) returns without applying it twice (but see the next point), another write is made on the item it left, with your unsaved changes on top. A write by key, or of an
  instance read again (a retried request), has nothing pending: see section 12, Web applications.
  An error of an `after_*` or `after_load` hook is no cut: the write was made, and the same `update()` again is another one.
  An instance keeps its last 20 cut writes; when the oldest of them is an `update()`, the next `create()`, `put()`,
  `save()`, `update()` or `patch()` raises `ConditionalCheckFailedError` (`VersionConflictError` with a version) before
  it is sent: `refresh()` the instance. A `delete()` and batch puts are sent.
- **An `update()` in a retry loop counts twice when another writer wrote the item after the attempt that was cut** (any write of it, also of other
  attributes), without an error, in a model without a `version()`. For a counter, make one `token=` for all attempts, before the first:
  `token = str(uuid.uuid4())` above the loop, then `await users.update(user, User.visits.add(1), token=token)` in it. With a `version()` the
  repeat raises `VersionConflictError`, which does not say whether the first attempt was applied. An `update()` by key always needs the token.
- Tasks that write one instance at once: when several of their cut `update()` calls were applied, only the last one is recognized when
  made again, and none that another task's answer or `refresh()` brought into the instance meanwhile. Write by key with a `token=`, or make one `update()`.
  Two overlapping `put()` calls may be applied in either order, and (as two `save()` calls without a `version()`) can undo an `update()` of the instance that was cut before. Give each task an instance of its own.
  Never save one instance from two tasks at the same time when its `before_save` hooks change it (they may store a value unencrypted): give each task a copy, or load it anew. Nor assign to it while an async `before_save` hook of any of its writes waits: the value can be lost.
- One instance that `save()` would refuse refuses its whole `batch_put()`, before anything is sent. A type whose codec writes another text each time needs an `__eq__`.
- Give models with several writers a `version()`. Without one, a cut `save()` that reaches DynamoDB late replaces the
  writes made since, and a cut `update()` can count beside the same one made again with a `token=`, without an error.
  `put()` never checks the version. `delete(token=)` made again deletes what is stored now if the first
  attempt was not applied: add a `condition=`, or delete a versioned instance.
  Bound request handlers with `with dynamoxy.deadline(seconds):` instead, which settles a write it cuts.

### Credentials and region

Without `credentials=`, the first source of the AWS chain that has any wins: keys in the environment (AWS Lambda's role
too); the profile of `profile=`, `AWS_PROFILE` or `default` in `~/.aws` (SSO, `credential_process`, assumed roles); web identity (EKS IRSA);
the container's (ECS task roles, EKS Pod Identity); the EC2 instance's.

- `credentials=dynamoxy.Credentials(...)` replaces the chain entirely; reserve it for emulators
  and tests (`Credentials("test", "test")`), prefer roles in deployments.
- Keys in the environment win over `profile=` too.
- Credentials are resolved on the first request; missing credentials raise `CredentialsError`
  there, not when the client is created.
- Expiring credentials are renewed about 15 minutes ahead (halfway for shorter lifetimes) without holding up
  calls, and loaded again once when DynamoDB refuses them; don't write a refresh of your own or
  recreate clients. A client keeps the identity it connected with: changing `os.environ` (`AWS_PROFILE`, keys) affects new
  clients only; use `profile=` for several accounts in one process. `CredentialsError.retryable` is true when their source was slow or down (nothing was applied: answer 503).
- Region: `region=`, else `AWS_REGION`, else `AWS_DEFAULT_REGION`, else the profile's `region`,
  else EC2 instance metadata. None found → `ConfigurationError` on connect, except with
  `endpoint_url`, where `us-east-1` is used.

## 14. Errors

Every error derives from `dynamoxy.DynamoxyError` and has `.retryable`. Service errors carry
`.code`, `.message`, `.operation`, `.request_id`, `.status_code`, `.attempts`, `.throttles`,
`.requests` and `.duration`. Catch the specific ones first: `ItemAlreadyExistsError`,
`VersionConflictError` and `UniqueConstraintError` are `ConditionalCheckFailedError`s,
`InvalidCursorError` and `ItemTooLargeError` are `ValidationError`s. `WriteOutcomeUnknownError` is no
`TransportError`: that one can be tried again, a write that may have been applied cannot.
`ItemDecodeError` is not a `ValidationError`: the stored data is wrong, not the input. No dynamoxy error is a `ValueError` (the `ValueError`s dynamoxy raises are
mistakes in the calling code, such as an unknown index):

```text
DynamoxyError
├── ValidationError (ItemTooLargeError, InvalidCursorError)
├── ItemDecodeError (StreamRecordError)
├── ItemNotFoundError
├── ServiceError
│   ├── ConditionalCheckFailedError (ItemAlreadyExistsError, VersionConflictError, UniqueConstraintError)
│   ├── TransactionCanceledError, ThrottlingError (.reasons), ResourceNotFoundError, ClockSkewError, ...
├── UnprocessedItemsError
├── ItemsNotDeletedError (.failed, .deleted, .error)
├── TransportError, WriteOutcomeUnknownError, AfterHookError (.hook, .error)
└── ConfigurationError, CredentialsError, ShutdownError
```

| Error | Raised when | What to do |
| --- | --- | --- |
| `ValidationError` | A value or request is invalid (before any I/O for models: constructor, assignment, update actions, key values, query mistakes such as `where()` on a non-key field); `.errors` lists fields. Not a `ValueError` | Fix the input (400/422), or the query the message names |
| `ItemTooLargeError` | A `ValidationError`: an item is over DynamoDB's 400 KB limit (with its local index entries). Model writes, transactions and batches refuse a whole item over it before any request (a batch writer in `put()`); updates and local index entries are DynamoDB's to refuse (in transactions, in `CancellationReason.error`) | Store large values elsewhere (S3) and keep a reference |
| `ItemNotFoundError` | `get_or_raise()`, `one()`, or `update()` of a missing item | 404 or create it |
| `ItemAlreadyExistsError` | `create()` of an existing key | Conflict; choose another key |
| `VersionConflictError` | `save()`/`update()`/`delete()` of a stale instance | Reload, re-apply, retry |
| `UniqueConstraintError` | A unique value is taken (`.field`, `.value`) | Conflict; ask for another value |
| `ConditionalCheckFailedError` | Your `condition=` failed (`.item` is the stored item), or an earlier write of the instance was applied and could not be read back or loaded (the message says `refresh()`; it can follow an `update()` of a unique field or a commit that returned normally, or two `update()` calls at once that changed the same attribute through one instance without a `version()`, and takes a consistent read, so `GetItem` permission), or an unsaved change of the instance would undo what another writer stored in that field (the message names it: set it with an `update()`, or `refresh()`, change again) | Business rule violated |
| `TransactionCanceledError` | A transaction was canceled; see `.cancellation_reasons`, `.errors` | Inspect reasons. When those that `.failed` have the code `ConditionalCheckFailed` (of a condition on what you read) or `TransactionConflict`, another writer was first: read again and decide again. `.retryable` is true only without failed conditions |
| `TransactionConflictError` | A single write met a transaction on its item (retried first). A transaction that meets another one raises `TransactionCanceledError` with the reason `TransactionConflict` | Retry later (503). Bursts on one item: `RetryPolicy(max_attempts=8, total_timeout=...)`; more writes than one item takes: a conditional `update()` instead of a transaction, or split the item |
| `ThrottlingError` | Throughput exceeded after every retry; `.reasons` (`ThrottlingReason`: `.reason` such as `TableWriteKeyRangeThroughputExceeded`, `.resource` the table or index ARN) says which limit | Back off; a `KeyRange` reason is a hot partition key (spread the keys), others need more capacity |
| `ReplicatedWriteConflictError` | A write to a multi-Region strongly consistent global table met a write of the same item in another Region, after every retry; nothing was applied | Retry later; route an item's writes to one Region |
| `LimitExceededError` | Too many control-plane operations at once (after retries), one online index at a time per table, or a quota (tables, tags) | Wait for other table changes, or raise the quota |
| `ResourceNotFoundError` | The table does not exist (a query of a missing index is a `ValidationError`); the message names the table (with model, logical name and `table_prefix`) and where it looked, `.table` the physical name | Create it (`ensure_tables`), or fix `region`/`endpoint_url`/`table_prefix` |
| `ResourceInUseError` | The table exists or is being changed | Wait or skip |
| `ItemsNotDeletedError` | `delete_many()` left items (`.failed`: `.target`, `.error`); the others are deleted | `.error` set: the same call later; else read the changed items again |
| `UnprocessedItemsError` | A batch left items unprocessed after every round, or a request of it failed (`.error`) | Retry `.unprocessed` later; check `.error` when `.retryable` is false |
| `ItemDecodeError` | A stored item does not match its model (another type, a fraction in an `int`) | A server error (500), not the caller's input: fix the data, or declare the stored types (`int \| str`) |
| `TransportError` | Network failure or timeout (retried first); a failure to connect names the endpoint and the cause (`cannot connect to http://localhost:8000: Connection refused`) | Retry later, or fix `endpoint_url` |
| `WriteOutcomeUnknownError` | A write may have been applied, and no answer said whether (`.item`; not `.retryable`, and no `TransportError`); or an update with `token=` was, and reading its item back failed (`refresh()` the instance: until then its `save()`, `put()` and batch puts raise `ConditionalCheckFailedError`) | Answer 504. Repeat the call with the same `token=`, or read the item, then decide; never repeat an increment blindly |
| `AfterHookError` | The write was applied, then an `after_*` hook of it failed with a dynamoxy error (`.error`, `.hook`, `.function`, `.key`) | Never make the write again, also when `.error.retryable`: do the hook's work. Answer 500 |
| `CredentialsError` | No valid credentials, nothing was applied: none configured, or (`.retryable`) their source was slow or down | Fix configuration; answer 503 when `.retryable` |
| `AccessDeniedError` | Missing IAM permissions, or credentials refused again after they were loaded anew | Fix configuration |
| `ClockSkewError` | DynamoDB refused the signature because the host's clock is more than 5 minutes off (retried once first; `.retryable` is false once that retry was refused too) | Synchronize the clock (NTP) |
| `ShutdownError` | The client was closed, or the interpreter is exiting | Create a new client |

## 15. Observability

### Events and logging

Events are structured and logged to `dynamoxy.<category>` loggers (`dynamoxy.request`,
`dynamoxy.batch`, `dynamoxy.table`, `dynamoxy.client`, `dynamoxy.operation`, ...). Every log
record carries the event as `record.dynamoxy`. Run `dynamoxy events` to list every kind.

<!-- example: setup
from collections.abc import Mapping
from typing import Any

client = dynamoxy.testing.memory_client()


class Metrics:
    def increment(self, name: str) -> None: ...


class Alerts:
    async def send(self, message: str, fields: Mapping[str, Any]) -> None: ...


metrics, alerts = Metrics(), Alerts()
-->

```python
client.on("request.throttled", lambda event: metrics.increment("dynamodb.throttled"))


@client.on("operation.failed")
async def report(event: dynamoxy.Event) -> None:  # sync or async; failures never break dynamoxy
    await alerts.send(event.message, event.fields)


client = dynamoxy.Client(logging=dynamoxy.LoggingConfig(levels={"operation.*": "debug"}, disabled=("client.*",)))
```

Useful kinds: `request.retry`, `request.throttled` (field `reasons`: DynamoDB's throttling
reasons and the table or index each names), `credentials.renewal_failed` (alert on it: calls fail in
`int(event.fields["expires_in_s"])` seconds unless `credentials.recovered` comes; keys that do not expire
have no such field. It comes at once, then at most once a minute: count down yourself. It comes only while calls are made: read
something on a timer), `request.gave_up`, `request.slow`,
`batch.unprocessed`, `batch.incomplete`, `operation.failed`, `hook.failed`, `events.dropped`.
A hook is not called for the `operation.*` events of its own calls (an audit write that fails); one of `request.*` or `batch.*` is
called for its own calls' retries: don't call DynamoDB there.
`request.outcome_unknown` comes before `request.outcome_settled` when a repository then finds the
write applied: alert on the `WriteOutcomeUnknownError`s that reach your code instead.

### OpenTelemetry

With `opentelemetry-api` installed (`pip install 'dynamoxy[otel]'`) and an SDK configured by the
application, every call becomes a `CLIENT` span (`PutItem users`) with the database semantic
conventions (`db.system.name=aws.dynamodb`, `db.operation.name`, `db.collection.name`,
`aws.dynamodb.*`), and metrics are recorded: `db.client.operation.duration`,
`db.client.response.returned_rows`, `dynamoxy.consumed_capacity`, `dynamoxy.request.attempts`,
`dynamoxy.request.throttles`; a span of a call that failed with `ThrottlingError` has
`dynamoxy.throttling_reasons`, and one of a cancelled call has the `error.type` `"CancelledError"`. Configure with `dynamoxy.Telemetry(...)` (providers, and
`record_expressions=True` to add expressions, never values, to spans).

### On demand

<!-- example: setup
import logging

logger = logging.getLogger(__name__)


async def handle_request() -> None:
    await client.list_tables()
-->

```python
with dynamoxy.collect() as usage:  # everything in the block, including tasks it starts
    await handle_request()
logger.info("dynamodb usage", extra=usage.summary())  # calls, capacity units, retries, errors

client.metrics()  # counters per operation since the client started: calls, errors, latency buckets
```

### Middleware

Middleware wraps every call (but the polls of waiters) and may inspect or change the request:

<!-- example: setup
def current_tenant() -> str:
    return "tenant-1-"
-->

```python
async def tenant_guard(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
    # None: a transaction, client.batch_writer(), a batch of several tables or PartiQL (see request.params).
    if request.table is None or not request.table.startswith(current_tenant()):
        raise PermissionError(request.table or request.operation)
    return await call_next(request)


client.use(tenant_guard)  # returns a function that removes it
```

## 16. Testing

<!-- example: new-namespace: a test module, whose fixture is named client -->

<!-- example: setup
import dynamoxy
from dynamoxy import Attr, field, partition_key


class User(dynamoxy.Model, table="users"):  # as in section 2
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
-->

```python
import pytest

import dynamoxy
from dynamoxy import testing


@pytest.fixture(scope="session")
def seeded() -> dynamoxy.MemoryStore:  # the data every test starts from
    client = testing.memory_client(tables=(User,))
    testing.load(client, User(user_id="u1", email="a@example.com", name="Ada"))
    return testing.snapshot(client)


@pytest.fixture
def client(seeded: dynamoxy.MemoryStore) -> dynamoxy.Client:  # a store of its own for each test
    return testing.memory_client(store=testing.snapshot(seeded))


async def test_signup(client: dynamoxy.Client) -> None:  # pytest-asyncio, asyncio_mode = "auto"
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await client.model(User).create(User(user_id="u2", email="a@example.com", name="Bob"))
```

<!-- example: setup
memory = testing.memory_client(tables=(User,))  # what pytest does with the fixtures
testing.load(memory, User(user_id="u1", email="a@example.com", name="Ada"))
await test_signup(testing.memory_client(store=testing.snapshot(memory)))
-->

- FastAPI: `app.dependency_overrides[get_users] = lambda: UserRepository(client)` in a fixture, and
  `TestClient(app)` without a `with` block, so that the lifespan opens no real client.
- The same fixtures ready-made: `pytest_plugins = ["dynamoxy.pytest_plugin"]` in the top `conftest.py`, override the session
  fixtures `dynamoxy_models` (return `(User,)`) and `dynamoxy_seed` (return instances), and take `dynamoxy_client` or
  `dynamoxy_store` in tests. It also fails a test whose injected faults never fired.
- `testing.load(client, *instances)` creates instances as `create()` does (validation, hooks, guard items), without awaiting.
  `testing.load_items(client, User, items)` puts raw items (dicts; `dynamoxy.from_wire()` for DynamoDB's JSON) without model
  or guard items, all or none. `testing.items(client, User)` returns every stored item of the table,
  guard items included: assert on what was written with it.
- `testing.snapshot(client_or_store)` returns an independent `MemoryStore`: tables with items, indexes, guard items and
  settings, backups and the clock, without pending faults and transaction tokens.
  `testing.restore(client_or_store, snapshot)` puts a store back to it, at once, for clients that outlive a test;
  instances read before it may then raise `VersionConflictError` when saved.
- Code under test that calls models without a client: wrap each test in
  `with dynamoxy.use(client):` inside the fixture (`with dynamoxy.use(client): yield client`);
  concurrent tests stay apart too. Avoid `set_default_client()` there: the whole process shares it.
- `testing.memory_client(store=...)`: clients sharing a `dynamoxy.MemoryStore` share data.
- `testing.create_tables(client_or_store, *models)` and `testing.memory_client(tables=(User,))`
  create tables at once, without awaiting (`ACTIVE`, TTL enabled); `testing.clear(client_or_store)` empties every table and keeps its definition, and
  `testing.reset(...)` deletes the tables too.
- `testing.inject_fault(client, operation="PutItem", error="throttling", times=2)`: throttling,
  server errors (`"internal"`), any DynamoDB error code, `latency=0.5`, unprocessed batch items (`unprocessed=True`),
  lost responses of applied writes (`lose_response=True`) and connections refused before anything is
  sent (`refuse_connection=True`), one per call; `error="conflict"` on `TransactWriteItems` cancels a
  transaction as another writer's does. Faults belong to the store (`client.store`), so every client of it meets them; they are used in the order they were injected, and
  `testing.clear_faults(client)` drops the rest. `inject_fault()` returns the fault
  (`fault.triggered` calls affected, `fault.pending`, `fault.cancel()`),
  `testing.pending_faults(client)` those waiting: assert that one fired. `times=None` lasts until cleared, `after=N` lets N matching calls through first,
  `table=User` names a model's table. A lost response followed by throttling
  of every retry (`times=3`) leaves the outcome unknown: the writes that section 13 names settle it by a `GetItem`
  (throttle it too, `times=None`, for a `WriteOutcomeUnknownError`), the others raise. `create()`, `save()` and `put()` send a `PutItem`,
  `update()`, `patch()` and nearly every `rewrite()` an `UpdateItem`, and writes with `token=` or guard items of `unique` fields a `TransactWriteItems`.
- Concurrent calls (`asyncio.gather`) interleave on the memory backend as on DynamoDB;
  `latency=` widens a race window.
- `testing.purge_expired(client, at=...)` (synchronous; returns how many): deletes
  expired TTL items; without `at`, by the store's clock when a test
  set it, else by `time.time()` (time-machine and freezegun patch it).
- `testing.set_time(client, datetime(...))` and `testing.advance_time(client, timedelta(...))`
  control the store's clock: TTL purges, transaction tokens (10 minutes), point-in-time
  recovery and, while it is set, `created_at()`/`updated_at()` read it.
  `testing.set_time(client, None)` returns to the system clock.
- `testing.capture_events(client, "request.*")`: collects events in a block.
- No fault makes AWS credentials fail: call a hook of `credentials.*` with
  `dynamoxy.Event(dynamoxy.EventKind.CREDENTIALS_RENEWAL_FAILED, "...", {"expires_in_s": "240"})`, and raise `CredentialsError` in a middleware.
- Emulators: `Client(endpoint_url=..., region="us-east-1", credentials=dynamoxy.Credentials("test", "test"))`.

## 17. Deployment, permissions and limits

- **Processes**: one client per process, created after forking (gunicorn/uvicorn workers,
  multiprocessing). The client works across event loops in one process.
- **Shutdown**: close the client (`async with`) so pending events reach hooks. Calls after
  interpreter shutdown raise `ShutdownError`.
- **IAM**: grant the operations you use on the table ARNs and their `/index/*`:
  `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `BatchGetItem`,
  `BatchWriteItem`, `ConditionCheckItem` and `TransactWriteItems`/`TransactGetItems` (unique
  attributes and transactions), `PartiQL*` for statements, `DescribeTable` and the table
  management operations for `ensure_tables()`.
- **Limits** (DynamoDB's): items up to 400 KB, together with their entries in local indexes;
  transactions up to 100 operations and 4 MB; queries and scans read up to 1 MB per page; batch writes 25 and batch gets 100 per request (and 1 MB per partition: `batch_get()` asks for the rest itself)
  (dynamoxy chunks them); keys up to 2048 (partition) / 1024 (sort) bytes; numbers up to 38
  significant digits; lists and maps nested up to 32 levels; no empty sets.
- **Global tables**: guarantees hold per Region. In multi-Region eventual consistency (MREC)
  mode, transactions are atomic only in their Region and concurrent writes in two Regions are
  last writer wins, so unique values and versions are checked per Region: route a key's writes
  to one home Region. Multi-Region strong consistency (MRSC) has no transactions (so no `unique`
  fields or `client.transaction()`), no TTL and no local indexes; a replicated write conflict
  applied nothing and is retried (`ReplicatedWriteConflictError` after the last attempt).
- **Hot partitions**: spread writes over many partition key values; a single partition serves
  about 3000 reads and 1000 writes per second.
- **Costs**: `consumed_capacity` and `dynamoxy.collect()` show what each request costs; unique
  attributes and transactions double write costs; filters do not reduce read costs.
