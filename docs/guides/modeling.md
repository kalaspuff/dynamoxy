# Modeling

## Models and documents

- `dynamoxy.Model` subclasses with `table="..."` are stored as items.
- `dynamoxy.Document` subclasses are stored as maps inside items (addresses, line items).
- Both declare fields the same way and validate on construction and on assignment.
- A model without `table=` (or with `abstract=True`) is a base class: its fields are inherited.
  A subclass of a model with a table is a model of its own, written and read through its own
  repository (see [single-table design](single-table-design.md#entities)). A field typed as a
  document refuses instances of its subclasses, whose fields it would not store.
- `item.copy(**changes)` makes a new, unsaved instance with the same values: automatic fields
  (`created_at`, `updated_at`, `version`) start empty, so saving the copy writes a new item
  (pass `created_at=item.created_at` to keep one); an unknown field name raises `TypeError`.
  `copy.copy(item)`, `copy.deepcopy(item)` and pydantic's `model_copy()` make exact duplicates
  that still know the item they mirror.
- `copy.replace(item, **changes)` (Python 3.13+, `item.__replace__(**changes)` before) is such a
  duplicate with some fields changed, as `dataclasses.replace()` makes one of a frozen
  dataclass: it keeps the loaded state, the version and the repository, so `save()` of it
  replaces the item it mirrors (and fails with `VersionConflictError` if that item changed
  since). The result is validated as constructing it would be, model validators included,
  which see every change at once (pydantic models too, which pydantic's own `__replace__` does
  not validate); unknown and derived fields raise `TypeError`. As with `copy.copy()`, the
  lists, sets, maps and documents of a native model are shared with the original; a pydantic
  model's validation builds new lists, sets and dicts (nested models are shared).

- Models hold no client. `User.create(client, ...)`, `User.get(client, ...)`,
  `User.query(client, ...)`, `User.scan(client)` and `user.create(client)` take it first; without
  it they use the current client, from `dynamoxy.use(client)` or
  `dynamoxy.set_default_client(client)`: `await User.get(User.user_id.eq("u1"))`
  ([getting started](getting-started.md#without-passing-the-client)).

<!-- example: setup
from datetime import datetime, timedelta
from decimal import Decimal
from typing import cast

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key
-->

```python
class Timestamped(dynamoxy.Model, abstract=True):
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()


class Article(Timestamped, table="articles"):
    article_id: Attr[str] = partition_key()
    title: Attr[str] = field(min_length=1, max_length=300)
```

## Fields and codecs

The annotation selects a codec. The full table is in the [usage guide](../../python/dynamoxy/AGENT_GUIDE.md#fields);
the important rules:

- Numbers are stored exactly. `int` reads back as `int`, `Decimal` as `Decimal`, `float` as
  `float` (which holds about 16 digits of a longer number). NaN and infinity are rejected; DynamoDB keeps 38 significant digits.
- Reading is exact: a stored value of another type, or one the field's type cannot hold exactly
  (`2.5` in an `int` field, `"false"` in a `bool` field, a list in a `set` field), raises
  `ItemDecodeError` instead of being converted, since the next write would store the converted
  value ([ADR 0015](../adr/0015-stored-values-decode-exactly.md)). Unions (`int | str`) read the
  types they name.
- `datetime` values must be timezone-aware; they are stored in UTC as fixed-width ISO 8601 text
  (`2026-01-02T03:04:05.000000+00:00`, or `2026-01-02T03:04:05.000000Z` with
  `datetime_format="iso_z"`), so string order is time order and sort keys and `BETWEEN` work.
  Epoch seconds or milliseconds are possible too (see [timestamp formats](#timestamp-formats)).
- Empty sets are not stored (DynamoDB has no empty sets), and a missing attribute reads back as
  an empty set. A `set[X] | None` field stores `None` and an empty set alike, so an empty set
  reads back as `None` there: declare `set[X]` unless `None` means something else.
- `X | None` fields (and `Literal["a", None]`) store nothing for `None`, also with a codec of
  their own, and a missing attribute reads back as `None`; `REMOVE` and `None` are the same.
- Enums store their value, which must differ between members once stored (`0.1` and
  `Decimal("0.1")` do not). `Literal["a", "b"]` restricts strings (or numbers). A `str`, `int` or `Literal` field holds a plain `str` or `int`: a member of a `(str, Enum)` or `(int, Enum)`
  becomes its value, so keys, templates and unique values render what DynamoDB stores. A
  member of a plain `Enum` in a `Literal` (`Literal[Color.RED]`) is stored as its value and
  reads back as the member, as in an `Enum` field.
- Nested `Document`s and pydantic models are maps; `list[Document]` works too.
- `Any` values are stored as given, and their numbers read back as `int` when they are whole
  and as `Decimal` otherwise (exact). Free-form JSON (webhook payloads, UI state) is better
  declared as `JsonValue` (`Attr[dict[str, dynamoxy.JsonValue]]`, or pydantic's `JsonValue`):
  stored as maps and lists all the same, so conditions and updates reach into it, but validated
  as JSON (no `Decimal`, sets, bytes or datetimes; in a `PydanticModel` use pydantic's type, as pydantic converts a
  `Decimal` or a set given to dynamoxy's) and read back as JSON gives it, fractions as
  `float`, so an API returns `{"ratio": 0.5}` rather than the `"0.5"` that pydantic makes of a
  `Decimal`. A `float` holds about 16 significant digits of DynamoDB's 38. To keep `Any`,
  `field(codec=AnyCodec(numbers="float"))` reads its fractions as `float` too
  (`DictCodec(AnyCodec(numbers="float"))` for a `dict[str, Any]`; both in `dynamoxy.codecs`).

Custom storage: pass `codec=` (or `Annotated[T, dynamoxy.UseCodec(codec)]`). `JsonCodec` stores
any JSON-compatible structure as one string. A codec implements `encode`, `decode`, `validate`
and `key_type` (see `dynamoxy.codecs.Codec`). It stores the values of `T`: a field annotated
`T | None` stays optional (`Attr[dict[str, Any] | None] = field(default=None, codec=JsonCodec())`),
and its codec never sees `None`.

To change how a type is read, subclass its codec and override `dynamoxy.codecs.Codec.decode()`, which raises `ValueError`
for a stored value it does not understand. This one reads points that an older version stored as text
(`"120 p"`), and writes numbers:

```python
class PointsCodec(dynamoxy.codecs.IntCodec):
    def decode(self, value: object) -> int:
        if isinstance(value, str) and value.endswith(" p"):
            value = int(value.removesuffix(" p"))
        return super().decode(value)


class Card(dynamoxy.Model, table="cards"):
    card_id: Attr[str] = partition_key()
    points: Attr[int] = field(default=0, codec=PointsCodec())
```

Conditions compare what is stored, so `Card.points >= 10` does not hold for `"120 p"`: [rewrite the
items](patterns.md#rewriting-stored-items) with a function that returns each as it is
(`cards.rewrite(lambda card: card)`), which writes those that are stored differently.

<!-- example: setup
cards = dynamoxy.testing.memory_client(tables=(Card,)).model(Card)
await cards.table.put({"card_id": "c1", "points": "120 p"})
assert (await cards.rewrite(lambda card: card)).written == 1
assert (await cards.table.get({"card_id": "c1"}) or {})["points"] == 120
assert (await cards.rewrite(lambda card: card)).written == 0
-->

## Constraints and validators

```python
class Product(dynamoxy.Model, table="products"):
    sku: Attr[str] = partition_key(pattern=r"[A-Z]{3}-\d{4}")
    name: Attr[str] = field(min_length=1, max_length=120)
    price: Attr[Decimal] = field(gt=0)
    stock: Attr[int] = field(default=0, ge=0)
    tags: Attr[set[str]] = field(default_factory=set, max_length=20)
    slug: Attr[str] = field(validators=(str.lower,))  # validators may normalize

    @dynamoxy.validator
    def check_name(self) -> None:
        if self.name.lower() in self.tags:
            raise ValueError("the name cannot be a tag")
```

The constraints (`pattern`, which must match the whole value, unlike pydantic's and FastAPI's,
`min_length`, `ge`, ...) check the value as given, and then the validators run in order, each
taking what the one before returned: a validator that normalizes (`str.strip`) runs after
`pattern`, so check the format of the normalized value in the validator itself. Only a write of the
whole item checks the constraints on what the validators returned: with `min_length=1`, a name `" "`
stripped to `""` passes the constructor and `update()`, and `put()`, `create()` and `save()` refuse it.

An option that would have no effect raises `TypeError` when the model is first used, rather than being ignored: `max_length=` of a number,
constraints of a field with a `template=` (give them to the fields it reads), a second codec, and `unique=True`, `immutable=True`, `version()`
or `created_at()` in a `Document`, which only the fields of an item can be.

Numbers are stored as DynamoDB normalizes them: `Decimal("1.50")` reads back as `Decimal("1.5")`
and `Decimal("2.000")` as `Decimal("2")`, equal values but not the same text. Where the exponent
matters (prices in an API's JSON), quantize in a property or the API's response model: validators
run on construction and assignment, not when an item is read (a `PydanticModel`'s pydantic
validators, such as an `AfterValidator`, do run on reads).

Defaults apply to new instances and to stored items without the attribute (written before the
field existed), except where a missing attribute is how a value is stored: `X | None` fields read
it as `None` and set fields as an empty set, whatever their default, so that `None` and emptied
sets read back as written ([ADR 0019](../adr/0019-missing-attributes-read-as-none-or-empty-sets.md)).
A mutable default (`field(default=[])`, a document) is copied for each instance, as in pydantic;
`default_factory=` works too. A factory of one parameter gets the values of the fields declared
before it, by name and validated, as pydantic's `default_factory=lambda data: ...` does, so a
default can follow other fields. The values are typed `dict[str, object]`, so that type checkers
check what the factory returns against the field's type: say what type a value has with `cast()`
(it is the field's, validated):

```python
class Session(dynamoxy.Model, table="sessions"):
    session_id: Attr[str] = partition_key()
    starts_at: Attr[datetime]
    expires_at: Attr[datetime | None] = dynamoxy.ttl(
        default_factory=lambda values: cast(datetime, values["starts_at"]) + timedelta(days=60)
    )
```

It runs for new instances that are not given the value, and for stored items without the
attribute (from their stored values), except where a missing attribute is how a value is stored:
a field that can be `None` reads it as `None`, so this TTL field reads it as no expiry, as
DynamoDB applies none. Declared `Attr[datetime]`, every item expires: `None` is refused, and a
stored item without the attribute reads the factory's value, which the next `save()` stores. An
upsert by key stores its value, and derived attributes built from it, only when every value it
reads is one the upsert knows an item holds (the key, the values the actions set), and leaves them
out otherwise: the item reads the factory's value, and the next write that knows it (`save()`)
stores the derived attributes. (An existing item that lacks a derived attribute, stored before the template was
declared, gets it made of its own values: [upserts](writing-data.md) read such an item.) `remove()` of such a field is refused
(see [updates](writing-data.md)), since what an item without it reads is known only to a read.

Invalid values raise `dynamoxy.ValidationError`; `.errors` lists every `FieldError` (`path`,
`message`, `value`). Validation runs on construction, on attribute assignment, and before every
write of an instance. Values set by `update()` are validated field by field
(`User.age.set(-1)` fails before I/O), not by [model validators](writing-data.md); arithmetic updates need a condition instead. Reading never
fails on constraints (stored data may predate them), only on values of the wrong type
(`ItemDecodeError`); pydantic's constraints and validators in a `PydanticModel` do run on reads.

Key values you give, to reads and to writes by key, are validated like the stored values: those of
`get()`, `get_or_raise()`, `exists()`, `query()` (the partition and sort key values, of the table or
of an index), `User.key(...)` and `dynamoxy.Get(...)`, the keys that `batch_get()`, `update()`,
`delete()` and transactions take as values (`User.user_id.eq("u1")`), and those given as a dict of
field values (`{"device_id": device_uuid}`). A validator that normalizes
(`field(validators=(str.lower,))`) finds what it stored, so `query(User.email.eq("Ada@Example.com"),
index=User.by_email)` returns the item stored with `ada@example.com`, and a value the field refuses
(or `None`) raises `ValidationError` before any request, with its `FieldError` in `.errors`, as the
constructor does: one handler turns invalid input into a 400 or 422 response, whether it arrived as
a key or as a field. Conditions (`where()`, `filter()`, `condition=`) compare with the value you
give: they take prefixes and bounds, which constraints and validators are not made for. Pydantic
models run the field's pydantic validators on key values (see the [pydantic guide](pydantic.md)).

A stored key, a dict of the key attributes with their stored values
(`User.key(User.user_id.eq("u1"))`, `{"user_id": "u1"}`), is used as it is (a key built by a
template must still have the template's form, [ADR
0037](../adr/0037-key-template-values-hold-no-separator.md)). `get()`, `get_or_raise()` and
`exists()` take one in place of the key values, `query()` takes the partition (and sort) key of the
table or an index as stored with `key=`, and `batch_get()`, `update()`, `delete()`, `batch_delete()`
and the `update()`, `delete()` and `check()` of transactions take one too, so they reach an item
whose key predates a constraint or validator that key values would refuse or normalize (a `PydanticModel` whose
constraint refuses the key cannot read the item):

<!-- example: setup
class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key(validators=(str.lower,))


class Account(dynamoxy.Model, table="accounts"):
    account_id: Attr[str] = partition_key()
    email: Attr[str] = field(validators=(str.lower,))

    by_email = dynamoxy.GlobalIndex(partition_key=email)


client = dynamoxy.testing.memory_client(tables=(User, Account))
users, accounts = client.model(User), client.model(Account)
-->

```python
await users.get({"user_id": "Ada"})  # stored before user_id was lower-cased
await accounts.query(index=Account.by_email, key={"email": "Ada@Example.com"}).all()
```

## Automatic fields

| Specifier | Behaviour |
| --- | --- |
| `created_at()` | Set on the first write (`create`, `put` of a new instance, also over a stored item, upserts) |
| `updated_at()` | Set on every write, including `update()` |
| `version()` | a random token (`str`), new on every write; enables optimistic locking |

They are not constructor arguments (type checkers know this too) and are `None` until the
instance is written. Timestamps use the model's `datetime_format` unless they pass `format=`.

`ttl()` declares the Time to Live attribute, when DynamoDB may delete the item: a `datetime`, or
an `int` of epoch seconds, stored as epoch seconds; `ensure_tables()` enables TTL on it. The
application sets it, like any field, and the annotation decides whether it can be `None`, which
is stored as no attribute, no expiry: `expires_at: Attr[datetime | None] = ttl(default=None)`
for items that may never expire. Declared `Attr[datetime]`, it is required unless it has a
default, `None` is refused, and a stored item without the attribute (written by an older version
or another writer) reads the default, as other fields do, so that the next `save()` stores an
expiry; without a default, such an item raises `ItemDecodeError`
([ADR 0026](../adr/0026-ttl-fields-follow-their-annotation.md)).

## Timestamp formats

`datetime` values are stored in UTC in one of four formats:

| Format | Stored as | Example |
| --- | --- | --- |
| `"iso"` (default) | `S` | `2026-10-13T08:48:47.966937+00:00` |
| `"iso_z"` | `S` | `2026-10-13T08:48:47.966937Z` |
| `"epoch"` | `N` | `1791881327` |
| `"epoch_ms"` | `N` | `1791881327966` |

Both ISO formats always have microseconds, so they are fixed width and text order is time order
(sort keys, `between()`). `"iso_z"` is the RFC 3339 style with a `Z` suffix that most other
languages and services write for UTC. Choose the format once for a model and its subclasses with
the `datetime_format` class keyword. It applies to every `datetime` field (also inside lists,
sets and maps) and to `created_at()`/`updated_at()`:

```python
class Base(dynamoxy.Model, abstract=True, datetime_format="iso_z"):
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()


class Reading(Base, table="readings"):
    sensor_id: Attr[str] = partition_key()
    taken_at: Attr[datetime] = sort_key()  # stored as "2026-10-13T08:48:47.966937Z"
```

- A field can still choose for itself: `created_at(format="epoch_ms")`,
  `field(codec=DateTimeCodec("iso"))` or
  `Attr[Annotated[datetime, dynamoxy.UseCodec(DateTimeCodec("iso_z"))]]`, also with `created_at()` and `updated_at()` (`DateTimeCodec` is in
  `dynamoxy.codecs`; a subclass can write [whole seconds](single-table-design.md#values-that-only-the-keys-hold)). TTL attributes are always whole epoch seconds: epoch datetimes are rounded down to what they
  store when validated (native models) or written (pydantic models), so an instance equals the
  item read back (but for datetimes inside the lists, maps and nested models of a pydantic model).
- A subclass can choose another format
  (`class Legacy(Base, table="legacy", datetime_format="iso")`). It stores the fields it inherits
  in that format, and its class attributes encode values in it too (`Legacy.created_at >= moment`).
  The attributes of the base class keep the base's format, so build conditions and updates from
  the class you read or write.
- A nested `Document` has its own format: declare it there too
  (`class Address(dynamoxy.Document, datetime_format="iso_z")`). Plain pydantic models nested in a
  model use the `Annotated` form.
- Reading accepts ISO text in either style whatever the format: `Z` or an offset, with or without
  fractional seconds. Items written by other services, or as ISO text before a change to an epoch format, decode.
  A field that is now ISO does not read epoch numbers, and one that went from `epoch` to `epoch_ms` reads the old values as
  times in January 1970, without an error.
- Epoch formats are exact: a datetime is stored as the whole seconds or milliseconds since 1970
  before it (rounded down, also before 1970), and read back unchanged.
- Keys, key templates, conditions and unique values compare the stored text: a sort key stored as
  `...+00:00` is not found with a key built as `...Z`. Keep one format per attribute, and change
  the format of a key or templated attribute like a key (see
  [evolving data](patterns.md#evolving-data)).

## Keys

Every model has a `partition_key()` and optionally a `sort_key()`. Key values are strings,
numbers or bytes. Keys are immutable: changing a key means writing a new item and deleting the
old one (in a transaction if both must happen). A write of a loaded instance whose key changed
(also through a field its key template uses) raises `ValueError`. Writes through a loaded
instance, and its `primary_key()`, use the key as stored, also when another writer stored it in
a form that decodes to the same values but that dynamoxy would not write (an upper-case UUID, a
date as `20260102`); so do the values of immutable fields.

Keys can be generated (`partition_key(default_factory=lambda: uuid4().hex)`) or built from other
fields with templates (`partition_key(template="USER#{user_id}")`, see
[single-table design](single-table-design.md)). Where existing items hold the values in their keys
only, `field(from_key=True)` reads them from there
([values that only the keys hold](single-table-design.md#values-that-only-the-keys-hold)).

## Secondary indexes

```python
class Order(dynamoxy.Model, table="orders"):
    order_id: Attr[str] = partition_key()
    customer_id: Attr[str]
    status: Attr[str] = field(default="new")
    placed_at: Attr[datetime]

    by_customer = dynamoxy.GlobalIndex(partition_key="customer_id", sort_key="placed_at")
    by_status = dynamoxy.GlobalIndex(partition_key=status, projection=dynamoxy.Projection.keys_only())
```

- `GlobalIndex`: any partition and sort key; eventually consistent; can be added later.
- `LocalIndex`: same partition key, another sort key; strongly consistent reads possible; only at
  table creation; limits item collections to 10 GB.
- Projections: `Projection.all()` (default), `keys_only()`, `include(...)` (field names or the
  fields themselves, also those of the same class body). Model queries of a
  global index that does not hold every field need `.hydrate()` (full items) or `.project(...)`
  (dicts), and raise `ValueError` otherwise; local indexes read the missing attributes from the
  table (see [indexes and projections](reading-data.md#indexes-and-projections)).
- Indexes are sparse: items without the index key attributes are not indexed.
- Key attributes of the table and its indexes never hold empty text or binary, as DynamoDB
  requires: a write (a put, a batch, a transaction, an update's `set("")`, a template that
  renders `""`) refuses one with `ValidationError` before any request, naming the field and the
  index. An upsert's defaults, written only if it creates the item, are DynamoDB's to refuse
  (also a `ValidationError`, after the request). Make an index key field optional (`Attr[str | None]`) so items without a value stay out
  of the index.
- Fields declared without a specifier have no class attribute yet while the class body runs:
  name them as strings (`GlobalIndex(partition_key="kind")`). A field named like a builtin (`id`,
  `type`, `hash`) would otherwise pass the builtin, which raises `TypeError` when the class is
  created.

## Lifecycle hooks

Decorated model methods run around persistence, sync or async (`after_load` hooks are sync):

<!-- example: setup
class Outbox:
    async def publish(self, topic: str, key: str) -> None: ...


outbox = Outbox()
cache: dict[str, object] = {}
-->

```python
class Customer(dynamoxy.Model, table="customers"):
    customer_id: Attr[str] = partition_key()
    email: Attr[str]
    visits: Attr[int] = field(default=0)

    @dynamoxy.before_save
    def normalize(self) -> None:  # may change the instance; raising aborts the write
        self.email = self.email.strip().lower()

    @dynamoxy.after_save
    async def announce(self) -> None:
        await outbox.publish("customer.saved", self.customer_id)

    @dynamoxy.after_update
    def forget(self) -> None:  # the refreshed instance, after update(), add(), increment(), ...
        cache.pop(self.customer_id, None)
```

| Hooks | Run for | Notes |
| --- | --- | --- |
| `before_save`, `after_save` | `create`, `put`, `save` (`customer.save()` too), batch puts, transactions | `before_save` may change the instance, and runs before validation. A `patch()` of a model with a `before_save` hook or rules of the whole item is a save too, and runs both on the item it read ([patches](writing-data.md#patches-of-models-with-rules-or-hooks)); `dynamoxy.changes()` runs `before_save` on a copy. A `save()`, `put()` or `create()` after one that was cut may run `before_save` twice, the second time on another instance: change the instance there, and send messages in `after_save`. A call that is refused or fails before anything is stored puts back what its hooks changed (a put queued in a batch writer once the writer gives it up). An attribute that no field declares and that an `after_load` hook sets as well is carried to it only if both hold the same or the earlier write was a put: otherwise the call raises `ConditionalCheckFailedError` (`VersionConflictError` with a version) and stores nothing. `refresh()` the instance, assign the attribute again and repeat the call |
| `before_update`, `after_update` | `update()` of an instance (and `patch()` of one, for other models), in repositories and transactions, and the instance's `update()`, `add()`, `increment()`, `decrement()` | the update writes its actions only. What `before_update` assigns to the instance is a change like your own: it stays in the instance, and the next `save()` stores it ([unsaved changes](writing-data.md#unsaved-changes-and-updates)). `after_update` sees the refreshed instance; what it assigns there is no change (`changes()` leaves it out, a `save()` stores it), and later updates replace it |
| `before_delete`, `after_delete` | `delete()` of an instance (`customer.delete()` too), batch deletes, transactions | |
| `after_load` | every item a repository decodes | migrate old shapes in memory; one that raises on the item an `update()` left does not undo the update: `refresh()` the instance before saving it. It also runs on the item that an `update()`, `patch()` or `refresh()` leaves an instance with, and what it makes there in an attribute that no field declares (a parsed or decrypted copy) replaces the instance's, unless the hook makes the same of the item before: then an update leaves the instance its own, with your changes. Objects of a class without `==` are compared by their contents; one that cannot be pickled is always replaced, and changes inside it are lost. Attributes that no hook makes stay. If you had changed the attribute and the update changed what it is made of, the instance keeps yours, and with a `before_save` hook its next `save()` or `put()` is refused until you `refresh()` it, which drops your change |

Don't save one instance from two tasks at the same time when its `before_save` hooks change it: a hook of one call may
run on what the other's hooks made or opened, and a value that a hook encrypts can be stored as it is. Give each task a copy
(`copy.deepcopy(customer)`), or load the item anew ([two tasks and one instance](errors-and-retries.md#what-an-instance-cannot-see)).

Nor assign to an instance while an async `before_save` hook waits, in a `save()`, `put()`, `create()`, batch put or transaction: the
value counts as the hook's, and is lost if the write fails or follows one that was cut. Assign before the call, or once it is answered.

Raising in a `before_*` hook aborts the write (in a transaction, the whole transaction). Writes by
key (`customers.update(Customer.customer_id.eq("c1"), ...)`,
`customers.delete(Customer.customer_id.eq("c1"))`) have no instance and run no hooks. Client-level
hooks (`@client.hook("after_update", Customer)`, or without a model for every model) receive
`(instance, HookContext)` (`operation`, `model`, `client`), run after the model's own and suit
cross-cutting concerns such as auditing. A hook that writes another model's items takes `context.client`;
a model's own hook gets no client, so it has only the default one (`dynamoxy.current_client()`, which raises
`RuntimeError` when there is none). An `after_*` hook's own write can fail, or be lost in a crash, when the item
is stored already: what must be stored with the item, such as an outbox row, goes in the same
[`client.transaction()`](transactions.md), not in a hook.

An `after_*` hook runs when the write is done, so nothing it raises undoes the write. A dynamoxy
error it raises, say of a call of its own that cannot connect, reaches the caller as `AfterHookError`
([ADR 0054](../adr/0054-an-after-hooks-error-is-not-the-writes.md)): the message says that the write was
applied and which hook failed, `.error` is the hook's error, and it is never `.retryable`, because
making the write again would apply it twice. Your own exceptions pass through as they are. The hooks
after the one that failed do not run:

<!-- example: setup
client = dynamoxy.testing.memory_client(tables=(Customer,))
customer = await Customer.create(client, customer_id="c1", email="ada@example.com")
retried: list[dict[str, object] | None] = []


@client.hook("after_update", Customer)
def count(customer: Customer, context: dynamoxy.HookContext) -> None:
    raise dynamoxy.TransportError("unreachable")
-->

```python
try:
    await customer.increment(Customer.visits)
except dynamoxy.AfterHookError as error:  # the visit was counted: don't count it again
    retried.append(error.key)  # do what the hook should have done, later
```

<!-- example: setup
assert (customer.visits, retried) == (1, [{"customer_id": "c1"}])
-->

Around a write whose `before_*` hook failed you never get an `AfterHookError`, also when the hook made a write of
its own whose `after_*` hook failed: you get the error that one met, since your write was not made.

What must happen with the write belongs in [its transaction](transactions.md) or in a consumer of the
table's [stream](streams.md), not in an after hook.

## Names to avoid

Field names cannot shadow the model API: `key`, `primary_key`, `is_loaded`, `to_item`,
`from_item`, `create`, `get`, `get_or_raise`, `exists`, `batch_get`, `query`, `scan` and the instance methods `save`, `delete`,
`update`, `add`, `increment`, `decrement`, `refresh`, in native and
[pydantic](pydantic.md#existing-models) models alike. Native models also reserve `validate`, `copy` and `to_dict`; in pydantic models,
pydantic's own names (`copy`, `validate`, ...) follow pydantic's rules. Use another Python name
and keep the stored name with `attribute_name=`:

```python
class Search(dynamoxy.Model, table="searches"):
    search_id: Attr[str] = partition_key()
    search_query: Attr[str] = field(attribute_name="query")  # stored as `query`
```

Pydantic models use `Annotated[str, dynamoxy.AttributeName("query")]`. Queries, conditions and
updates name the field (`Search.search_query == "x"`), and the dict-level API sees `query`.
Documents only reserve `validate`, `copy`, `to_dict`, `to_item` and `from_item`. DynamoDB
reserved words (`name`, `status`, `data`, ...) are fine.
