# Pydantic models

Applications that already use pydantic can store pydantic models directly
(`pip install 'dynamoxy[pydantic]'`, pydantic 2.7 or newer):

```python
from datetime import datetime
from decimal import Decimal
from typing import Annotated, ClassVar

from pydantic import BaseModel, Field

import dynamoxy


class Address(BaseModel):
    street: str
    city: str


class Customer(dynamoxy.PydanticModel, table="customers"):
    customer_id: Annotated[str, dynamoxy.PartitionKey()]
    email: Annotated[str, dynamoxy.Unique()]
    name: str = Field(min_length=1)
    credit: Decimal = Decimal(0)
    address: Address | None = None
    created_at: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    updated_at: Annotated[datetime | None, dynamoxy.UpdatedAt()] = None
    version: Annotated[str | None, dynamoxy.Version()] = None
    expires_at: Annotated[datetime | None, dynamoxy.TTL()] = None

    by_email: ClassVar[dynamoxy.GlobalIndex] = dynamoxy.GlobalIndex(partition_key="email")
```

Indexes are class attributes annotated `ClassVar`, as pydantic expects of every class attribute
that is not a field (the unannotated `by_email = dynamoxy.GlobalIndex(...)` works at runtime and
with pyright, pyrefly, ty and mypy, but pydantic's mypy plugin refuses it). Pydantic validates (types, `Field` constraints, validators); dynamoxy adds the table mapping and
persistence. Everything else works the same: repositories, transactions, unique values,
optimistic locking, hooks, single-table design (`entity=`), indexes. The class is still a pydantic
model: `model_dump()`, JSON schema and FastAPI request and response models work as usual, and
`==` compares values, so an instance read from DynamoDB equals a new one with the same values (derived fields, which a write fills in, included).
Stored items are read like those of native models: a missing attribute reads as `None` in an
`X | None` field and as an empty set in a set field, which is how dynamoxy stores them, and as
the field's default in other fields (see [modeling](modeling.md#fields-and-codecs)).

Key values you give to reads and to writes by key
(`customers.get(attr(Customer.customer_id).eq("c1"))`, `query(attr(Customer.email).eq(...),
index=Customer.by_email)`) and the values `update()` sets (`attr(Customer.name).set(...)`) are
validated like the field of an instance, before any I/O (a value of another type is refused, also one that a `mode="before"`
validator or pydantic would convert; a `Decimal`, `UUID` or enum field takes what it is made from, such as `"1.5"`): its type, `Field` constraints, `Annotated`
validators (`AfterValidator(str.lower)` makes `attr(Customer.customer_id).eq("Ada")` find `ada`) and
`@field_validator`s, under the model's config. Validators that take a `ValidationInfo` do not run on
such values, since they may read other fields, which a single value does not have; nor do model
validators. A field whose `PlainValidator` takes a `ValidationInfo` (it replaces the field's whole
validation, so it cannot be left out) has only its type checked. A value set at a path to a list's element or a
map's member, and what `append()` and `add()` put into a list or set, are held to the element's constraints and
validators too (`delete()` removes an element as given and as they return it), but not to those of the whole field, which only DynamoDB could check. An `append()` or `add()` can take a list or set past its
`max_length`, a removed element take it below its `min_length`, and arithmetic take a number past its `ge` or `le`. The update is applied, and it and every
read of the item then raise `ItemDecodeError`. Give it a condition that says the rule (`condition=attr(Player.scores).size() < 10`,
`condition=attr(Stock.available) >= 3` for `add(-3)`), or set the whole value.
An empty set is stored as no attribute, which has no size: `condition=attr(Post.tags).not_exists() | (attr(Post.tags).size() < 10)`. In a list or map with a `BeforeValidator`,
or a nested model with a `mode="before"` validator, only their types are checked, as that validator may correct them. Pydantic has no public API that
validates one field, so dynamoxy builds a validator from the field's part of the model's core
schema.

## Existing models

A pydantic model that is already used elsewhere, such as an API schema, can stay unchanged.
Subclass it together with `dynamoxy.PydanticModel` and re-declare only the fields that need a
marker. The other fields, their defaults and the validators are inherited:

<!-- example: setup
client = dynamoxy.testing.memory_client()
-->

<!-- example: setup
client = dynamoxy.testing.memory_client(tables=(Customer,))
-->

```python
class Contact(BaseModel):  # unchanged
    contact_id: str
    email: str
    name: str = Field(min_length=1)


class ContactRecord(Contact, dynamoxy.PydanticModel, table="contacts"):
    contact_id: Annotated[str, dynamoxy.PartitionKey()]
    email: Annotated[str, dynamoxy.Unique()]


await client.ensure_tables(ContactRecord)
contacts = client.model(ContactRecord)
contact = Contact(contact_id="c1", email="ada@example.com", name="Ada")  # from an API, say
await contacts.create(ContactRecord.model_validate(contact.model_dump()))  # from a Contact
record = await contacts.get(dynamoxy.attr(ContactRecord.contact_id).eq("c1"))  # a ContactRecord, and therefore a Contact
```

A re-declared field replaces the inherited one, so repeat its type and its default.

Models can also share fields through an abstract `PydanticModel`
(`class Counted(dynamoxy.PydanticModel, abstract=True)`): its subclasses inherit the fields with
their defaults and validators, as in pydantic.

Fields cannot take the names of the model API (`key`, `to_item`, `create`, `get`, `query`,
`scan`, `save`, `update`, `delete`, ... as in [native models](modeling.md#names-to-avoid)): the class
raises `TypeError` when it is defined. When an existing model has such a field, give it another
Python name and keep its name in pydantic's input and output with an alias, and in DynamoDB with
`AttributeName`:

```python
class SearchRequest(BaseModel):  # an API schema whose JSON has a "query" field
    search_id: str
    search_query: str = Field(alias="query")


class SearchRecord(SearchRequest, dynamoxy.PydanticModel, table="searches"):
    search_id: Annotated[str, dynamoxy.PartitionKey()]
    search_query: Annotated[str, dynamoxy.AttributeName("query")] = Field(alias="query")
```

Aliases (`Field(alias=...)`, `validation_alias`, a model's `alias_generator`) name a field in
pydantic's input and output only: DynamoDB stores it under its name, or its `AttributeName`.
Reads hand pydantic each value under the key it reads, so aliased fields read back their stored
value whether or not the model sets `populate_by_name=True`: the alias (the first string of
`AliasChoices`), or the name when the model takes fields by name. When an alias is the name of
another field, or a path into one, reads take every field by its name, so that none gets the
value of another. A model with an `__init__()` of its own cannot be read so, as pydantic calls
it with the aliases in force: it raises `TypeError` when it is first used. Model validators of
`mode="before"` see the values of a read under those keys too, as they see an application's
input. A `validation_alias` that is a path (`AliasPath("names", 0)`), which no single key gives,
needs `populate_by_name=True`: without it the model raises `TypeError` when it is first used.

## Markers

| Marker | Meaning |
| --- | --- |
| `PartitionKey(template=None)` | partition key (optionally templated) |
| `SortKey(template=None)` | sort key |
| `Unique()` | unique value with guard items |
| `AttributeName("name")` | stored attribute name |
| `Template("STATUS#{status}")` | derived field; takes a [`KeyTemplate`](single-table-design.md#separators-in-values) too, as the keys' `template=` does |
| `FromKey()`, `FromKey("if_missing")` | read from the stored key, for items that hold the value in their key only ([guide](single-table-design.md#values-that-only-the-keys-hold)) |
| `CreatedAt()`, `UpdatedAt()`, `Version()` | automatic fields (declare them optional with a `None` default); `CreatedAt("iso_z")` chooses a timestamp format |
| `TTL()` | the Time to Live attribute (epoch seconds), set like any field: `Annotated[datetime \| None, TTL()] = None` for items that may never expire, `Annotated[datetime, TTL()]` when every item must |
| `UseCodec(codec)` | custom storage (`Annotated[X \| None, UseCodec(...)]` stays optional) |

Write the markers at the outside of the annotation: `Annotated[str | None, dynamoxy.Unique()]`. One inside `| None`, a list or a `type`
alias, two that contradict each other, and a `dynamoxy.field()` as the default would have no effect, and raise `TypeError`. So do `Unique()`,
`CreatedAt()`, `UpdatedAt()`, `Version()`, `TTL()` and keys in a model that is nested in an item.

Templated keys and derived fields are not the constructor's to set: declare them optional with a
`None` default, and writes render them
(`pk: Annotated[str | None, dynamoxy.PartitionKey(template="TENANT#{tenant_id}")] = None`,
`email_key: Annotated[str | None, dynamoxy.Template(dynamoxy.KeyTemplate("EMAIL#{tenant_id}#{email}", allow_separators=["email"])), dynamoxy.Unique()] = None`
for an email unique per tenant). Reads take the template's fields, of an index too:
`query(attr(Order.tenant_id).eq("t1"), attr(Order.status).eq("paid"), index=Order.by_status)` for an index on
`Template("{tenant_id}#{status}")`.

Class keywords are the same as for native models, including `datetime_format`
(`class Customer(dynamoxy.PydanticModel, table="customers", datetime_format="iso_z")` stores
datetimes as `2026-10-13T08:48:47.966937Z`; see
[timestamp formats](modeling.md#timestamp-formats)).

## Expressions

At runtime, class attributes are expression paths (`Customer.credit > 10`). Type checkers see
pydantic's field types instead, so wrap them for static typing:

<!-- example: setup
customers = client.model(Customer)
customer = await customers.create(Customer(customer_id="c1", email="ada@example.com", name="Ada Lovelace"))
-->

```python
rich = await Customer.scan(client).filter(dynamoxy.attr(Customer.credit) > 10).all()
await customers.update(customer, dynamoxy.attr(Customer.credit).add(Decimal(5)))
```

Instances have the same persistence methods as native models (`save()`, `delete()`,
`update(...)`, `add(...)`, `increment(...)`, `decrement(...)`, `refresh()`), through the
repository that read or wrote them:

Partial updates from a dict (`customers.patch(key, body.model_dump(exclude_unset=True), fields=...)`, see
[writing data](writing-data.md#partial-updates-from-a-dict)) take the fields' names or their aliases, and
values as pydantic takes them in an assignment: converted where the field is not strict, after its
`mode="before"` validators. A model with model validators, or field validators that take a
`ValidationInfo`, is validated as a whole, with the values of the stored item: `patch()` reads it, assigns the values and saves it
([how](writing-data.md#patches-of-models-with-rules-or-hooks)).
`update()` runs only the validators that one value is enough for, since its values come from your code.

```python
customer = await customers.get_or_raise(dynamoxy.attr(Customer.customer_id).eq("c1"))
customer.name = "Ada"  # validated by pydantic
await customer.save()
await customer.increment(dynamoxy.attr(Customer.credit), Decimal(5))
```

## Nested models

Plain `pydantic.BaseModel` fields (and lists of them) are stored as maps and validated by pydantic
when read. Their `datetime` fields use the default format (`+00:00`); annotate them
`Annotated[datetime, dynamoxy.UseCodec(dynamoxy.codecs.DateTimeCodec("iso_z"))]` for another.
A `pydantic.RootModel` field (`class Tags(RootModel[list[str]])`) is stored as its root value
(here a list) and read back as the root model.

A union of models (a discriminated union such as `list[Paragraph | Image | Code]`) is not stored:
the first use of the model (a repository, `create_tables`) raises `TypeError`. Give such a field a
codec of its own, a `dynamoxy.codecs.Codec` that validates and dumps with pydantic's
`TypeAdapter` (`adapter.dump_python(value, mode="json")` to encode, with fractions as `Decimal`,
and `adapter.validate_python(stored)` to decode), with `UseCodec(...)`.

Annotations may name classes declared later in the module (`shipping: Address | None` above
`class Address(BaseModel)`): dynamoxy resolves them, as pydantic's `model_rebuild()` does, when it
first needs the model's fields (`create_tables`, a repository, a write). A name that is still not
defined then raises `TypeError`; declare it first, or call `Model.model_rebuild()` with the
namespace that has it.

## Differences from native models

- Assignments are validated: `PydanticModel` sets `validate_assignment=True` in its `model_config`.
  So pydantic's "after" model validators run on every assignment, and one that assigns a field calls
  itself without end (`RecursionError`): derive a stored value from others in a `before_save` hook.
- pydantic's mypy plugin (`plugins = ["pydantic.mypy"]`) reads the models as it reads any pydantic
  model, inherited fields included. Declare indexes `ClassVar` (the plugin refuses unannotated
  class attributes), and set `init_typed = true` and `init_forbid_extra = true` in its
  `[pydantic-mypy]` section: without them the plugin types constructor values as `Any` and takes
  any keyword, where pyright, pyrefly, ty and mypy without the plugin refuse wrong values and
  names.
- Defaults for automatic fields must be `None`; dynamoxy fills them on write (a `created_at` with another default would store that default).
- `model_config = ConfigDict(use_enum_values=True)` works: instances hold the members' values,
  which are stored as for enum fields.
- A `default_factory` that takes the validated data (`Field(default_factory=lambda data:
  data["sku"].lower())`) gives the default of items read without the attribute, as pydantic
  computes it. Upserts by key call it with the key's fields and the values the update sets.
- `model_dump()` gives Python values; `dynamoxy.schema_of(Customer).encode(customer)` gives the
  stored form.
