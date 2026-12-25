"""An update() renders derived attributes from what the item reads as, also in fields that the item lacks (#526).

Such items were stored before the model had the field, or an update removed its attribute.
"""

from __future__ import annotations

import itertools
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, cast

import pydantic
import pytest

import dynamoxy
from dynamoxy import Attr, F, FromKey, Model, PydanticModel, field, partition_key, sort_key

made = itertools.count(1)


def new_id() -> str:
    """A value that each call makes anew."""
    return f"made{next(made)}"


class User(Model, table="missing-defaults"):
    user_id: Attr[str] = partition_key()
    name: Attr[str]
    note: Attr[str | None] = field(default=None)
    plan: Attr[int] = field(default=0)  # added later, as the fields below: older items lack them
    label: Attr[str] = field(template="L#{name}#{plan}")
    handle: Attr[str] = field(template="H#{name}#{plan}", unique=True)

    by_label = dynamoxy.GlobalIndex(partition_key=label)


class PydanticUser(PydanticModel, table="missing-defaults-pydantic"):
    user_id: Annotated[str, dynamoxy.PartitionKey()]
    name: str
    note: str | None = None
    plan: int = 0
    label: Annotated[str | None, dynamoxy.Template("L#{name}#{plan}")] = None
    handle: Annotated[str | None, dynamoxy.Template("H#{name}#{plan}"), dynamoxy.Unique()] = None

    by_label = dynamoxy.GlobalIndex(partition_key="label")


class Versioned(User, table="missing-defaults-versioned"):
    version: Attr[str] = dynamoxy.version()


MODELS = [User, PydanticUser, Versioned]

type Update = Callable[[dynamoxy.Client, Any, Any], Awaitable[Any]]


async def by_key(client: dynamoxy.Client, model: Any, user: Any) -> None:
    await client.model(model).update({"user_id": user.user_id}, F("name").set("new"))


async def of_an_instance(client: dynamoxy.Client, model: Any, user: Any) -> None:
    assert await client.model(model).update(user, F("name").set("new")) is user


async def of_an_instance_made_here(client: dynamoxy.Client, model: Any, user: Any) -> None:
    made_here = model(user_id=user.user_id, name="?", plan=7)  # an address: its values are not the item's
    if model is Versioned:
        pytest.skip("it has no version to check, as by key")
    await client.model(model).update(made_here, F("name").set("new"))


async def with_a_token(client: dynamoxy.Client, model: Any, user: Any) -> None:
    for _ in range(2):
        await client.model(model).update({"user_id": user.user_id}, F("name").set("new"), token=TOKENS[user.user_id])


async def of_an_instance_with_a_token(client: dynamoxy.Client, model: Any, user: Any) -> None:
    await client.model(model).update(user, F("name").set("new"), token=TOKENS[user.user_id])


async def patch(client: dynamoxy.Client, model: Any, user: Any) -> None:
    await client.model(model).patch(user, {"name": "new"}, fields=["name"])


async def patch_by_key(client: dynamoxy.Client, model: Any, user: Any) -> None:
    await client.model(model).patch({"user_id": user.user_id}, {"name": "new"}, fields=["name"])


async def in_a_transaction(client: dynamoxy.Client, model: Any, user: Any) -> None:
    async with client.transaction() as tx:
        tx.update(user, F("name").set("new"))


async def in_a_transaction_by_key(client: dynamoxy.Client, model: Any, user: Any) -> None:
    async with client.transaction() as tx:
        tx.update({"user_id": user.user_id}, F("name").set("new"), model=model)


async def save(client: dynamoxy.Client, model: Any, user: Any) -> None:
    user.name = "new"
    await client.model(model).save(user)


UPDATES: list[Update] = [
    by_key,
    of_an_instance,
    of_an_instance_made_here,
    with_a_token,
    of_an_instance_with_a_token,
    patch,
    patch_by_key,
    in_a_transaction,
    in_a_transaction_by_key,
]


class Tokens(dict[str, str]):
    def __missing__(self, key: str) -> str:
        return self.setdefault(key, uuid.uuid4().hex)


TOKENS = Tokens()


async def raw(client: dynamoxy.Client, model: Any, user_id: str) -> dict[str, Any]:
    item = await client.model(model).table.get({"user_id": user_id}, consistent=True)
    assert item is not None
    return item


async def an_older_item(client: dynamoxy.Client, model: Any, how: str = "stored before") -> Any:
    """An item without ``plan``, as read, with the derived attributes and the guard item of a complete one."""
    await client.ensure_tables(model)
    users, user_id = client.model(model), uuid.uuid4().hex
    user = await users.create(model(user_id=user_id, name=user_id, plan=0))
    if how == "removed":
        await users.update(user, F("plan").remove())
    else:
        await users.table.update({"user_id": user_id}, F("plan").remove())
    item = await raw(client, model, user_id)
    assert "plan" not in item
    assert item["label"] == f"L#{user_id}#0"
    return await users.get_or_raise({"user_id": user_id}, consistent=True)


@pytest.mark.parametrize("update", [*UPDATES, save], ids=lambda update: update.__name__)
@pytest.mark.parametrize("model", MODELS)
async def test_an_update_of_an_item_that_lacks_a_default_keeps_its_derived_attributes(
    client: dynamoxy.Client, model: Any, update: Update
) -> None:
    user = await an_older_item(client, model)
    users, user_id = client.model(model), user.user_id
    await update(client, model, user)

    item = await raw(client, model, user_id)
    assert (item["name"], item["label"], item["handle"]) == ("new", "L#new#0", "H#new#0")
    assert ("plan" in item) is (update is save)  # an update stores what its actions name, and the item reads 0
    assert (await users.get_or_raise({"user_id": user_id}, consistent=True)).plan == 0
    found = await users.query(model.label.eq("L#new#0"), index="by_label").all()
    assert [one.user_id for one in found] == [user_id]
    assert (await users.verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):  # its value is not free for others
        await users.create(model(user_id="other", name="new"))
    await users.create(model(user_id="other", name=user_id))  # the one before is
    await users.delete({"user_id": "other"})
    await users.delete({"user_id": user_id})
    assert (await users.verify_unique()).ok


@pytest.mark.parametrize("model", MODELS)
async def test_the_attribute_that_an_update_removed_is_a_default_in_the_next_one(
    client: dynamoxy.Client, model: Any
) -> None:
    user = await an_older_item(client, model, "removed")
    await client.model(model).update(user, F("name").set("new"))
    assert (user.plan, user.label, user.handle) == (0, "L#new#0", "H#new#0")
    item = await raw(client, model, user.user_id)
    assert "plan" not in item
    assert item["label"] == "L#new#0"


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("target", ["by key", "instance"])
async def test_an_upsert_renders_the_default_that_it_fills_in(client: dynamoxy.Client, model: Any, target: str) -> None:
    user = await an_older_item(client, model)
    users, user_id = client.model(model), user.user_id
    plan = 0
    if target == "instance" and model is not Versioned:
        plan = user.plan = 3  # an upsert gives an item what the instance holds in the fields that the item lacks
    await users.update(
        user if target == "instance" else {"user_id": user_id},
        F("name").set("new"),
        upsert=True,
    )
    item = await raw(client, model, user_id)
    assert (item["plan"], item["label"], item["handle"]) == (plan, f"L#new#{plan}", f"H#new#{plan}")
    assert (await users.verify_unique()).ok


@pytest.mark.parametrize("model", [User, PydanticUser])
async def test_an_upsert_that_fills_in_a_field_renders_what_is_made_of_it(client: dynamoxy.Client, model: Any) -> None:
    user = await an_older_item(client, model)
    users, user_id = client.model(model), user.user_id
    user.plan = 3
    await users.update(user, F("note").set("other"), upsert=True)
    item = await raw(client, model, user_id)
    assert (item["plan"], item["label"], item["handle"]) == (3, f"L#{user_id}#3", f"H#{user_id}#3")
    assert (await users.verify_unique()).ok


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("update", [by_key, of_an_instance], ids=lambda update: update.__name__)
async def test_the_field_that_another_writer_stores_meanwhile_is_in_the_derived_attribute(
    client: dynamoxy.Client, model: Any, update: Update
) -> None:
    user = await an_older_item(client, model)
    users, once = client.model(model), iter([True])

    async def another_writer(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation in ("UpdateItem", "TransactWriteItems") and next(once, False):
            await users.update({"user_id": user.user_id}, F("plan").set(5))
        return await call_next(request)

    client.use(another_writer)
    if model is Versioned and update is of_an_instance:
        with pytest.raises(dynamoxy.VersionConflictError):
            await update(client, model, user)
        return
    await update(client, model, user)
    item = await raw(client, model, user.user_id)
    assert (item["name"], item["plan"], item["label"], item["handle"]) == ("new", 5, "L#new#5", "H#new#5")
    assert (await users.verify_unique()).ok


async def test_arithmetic_on_one_field_of_a_template_keeps_the_default_of_another(client: dynamoxy.Client) -> None:
    class Shelf(Model, table="missing-defaults-shelf"):
        user_id: Attr[str] = partition_key()
        count: Attr[int]
        plan: Attr[int] = field(default=4)
        label: Attr[str] = field(template="L#{count}#{plan}")

    await client.ensure_tables(Shelf)
    shelves = client.model(Shelf)
    await shelves.table.put({"user_id": "s", "count": 1, "label": "L#1#4"})
    shelf = await shelves.get_or_raise(Shelf.user_id.eq("s"), consistent=True)
    await shelves.update(shelf, Shelf.count.add(1))
    await shelves.update(Shelf.user_id.eq("s"), Shelf.count.add(1))
    assert (await raw(client, Shelf, "s"))["label"] == "L#3#4"


class Ticket(Model, table="missing-defaults-made"):
    user_id: Attr[str] = partition_key()
    name: Attr[str]
    starts: Attr[datetime]
    ref: Attr[str] = field(default_factory=new_id)
    ends: Attr[datetime] = field(default_factory=lambda values: cast("datetime", values["starts"]) + timedelta(days=60))
    tags: Attr[list[str]] = field(default_factory=list)
    made_at: Attr[datetime] = dynamoxy.created_at()
    label: Attr[str] = field(template="L#{name}#{ref}", unique=True)
    until: Attr[str] = field(template="U#{name}#{ends:%Y-%m-%d}")
    since: Attr[str] = field(template="S#{name}#{made_at:%Y}")
    nick: Attr[str | None] = field(default="nobody")
    nick_key: Attr[str] = field(template="N#{name}#{nick}")


class PydanticTicket(PydanticModel, table="missing-defaults-made-pydantic"):
    user_id: Annotated[str, dynamoxy.PartitionKey()]
    name: str
    starts: datetime
    ref: str = pydantic.Field(default_factory=new_id)
    ends: datetime = pydantic.Field(default_factory=lambda values: values["starts"] + timedelta(days=60))
    tags: list[str] = pydantic.Field(default_factory=list)
    made_at: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    label: Annotated[str | None, dynamoxy.Template("L#{name}#{ref}"), dynamoxy.Unique()] = None
    until: Annotated[str | None, dynamoxy.Template("U#{name}#{ends:%Y-%m-%d}")] = None
    since: Annotated[str | None, dynamoxy.Template("S#{name}#{made_at:%Y}")] = None
    nick: str | None = "nobody"
    nick_key: Annotated[str | None, dynamoxy.Template("N#{name}#{nick}")] = None


@pytest.mark.parametrize("model", [Ticket, PydanticTicket])
@pytest.mark.parametrize("update", [*UPDATES, save], ids=lambda update: update.__name__)
async def test_a_default_that_each_read_makes_anew_is_stored_with_the_key_that_is_made_of_it(
    client: dynamoxy.Client, model: Any, update: Update
) -> None:
    """Else the item would read another value than its key has, each time."""
    if update is of_an_instance_made_here:
        pytest.skip("as by key")
    await client.ensure_tables(model)
    tickets, user_id = client.model(model), uuid.uuid4().hex
    await tickets.table.put({"user_id": user_id, "name": "old", "starts": "2026-01-01T00:00:00.000000+00:00"})
    ticket = await tickets.get_or_raise({"user_id": user_id}, consistent=True)
    shown = ticket.ref
    await update(client, model, ticket)

    item = await raw(client, model, user_id)
    assert item["label"] == f"L#new#{item['ref']}"
    if update in (of_an_instance, of_an_instance_with_a_token, in_a_transaction, save, patch):
        assert item["ref"] == ticket.ref == shown  # what the instance showed all along
    assert item["until"] == "U#new#2026-03-02"
    assert item["ends"].startswith("2026-03-02")
    assert item["since"] == f"S#new#{item['made_at'][:4]}" == f"S#new#{datetime.now(UTC):%Y}"
    assert "nick_key" not in item  # a field that can be None reads as None, and the template has no value
    assert ("tags" in item) is (update is save)  # no template uses it
    again = await tickets.get_or_raise({"user_id": user_id}, consistent=True)
    assert (again.ref, again.label) == (item["ref"], item["label"])
    assert (await tickets.verify_unique()).ok


class Badge(Model, table="missing-defaults-badge"):
    user_id: Attr[str] = partition_key()
    name: Attr[str]
    note: Attr[str | None] = field(default=None)
    ref: Attr[str] = field(default_factory=new_id, unique=True)
    serial: Attr[str] = field(default_factory=new_id, unique=True)
    label: Attr[str] = field(template="L#{name}#{ref}")
    code: Attr[str] = field(template="C#{ref}")
    pair: Attr[str] = field(template="P#{ref}#{serial}", unique=True)
    last: Attr[str] = field(template="S#{serial}")


class PydanticBadge(PydanticModel, table="missing-defaults-badge-pydantic"):
    user_id: Annotated[str, dynamoxy.PartitionKey()]
    name: str
    note: str | None = None
    ref: Annotated[str, dynamoxy.Unique()] = pydantic.Field(default_factory=new_id)
    serial: Annotated[str, dynamoxy.Unique()] = pydantic.Field(default_factory=new_id)
    label: Annotated[str | None, dynamoxy.Template("L#{name}#{ref}")] = None
    code: Annotated[str | None, dynamoxy.Template("C#{ref}")] = None
    pair: Annotated[str | None, dynamoxy.Template("P#{ref}#{serial}"), dynamoxy.Unique()] = None
    last: Annotated[str | None, dynamoxy.Template("S#{serial}")] = None


async def upsert(client: dynamoxy.Client, model: Any, user: Any) -> None:
    await client.model(model).update(user, F("name").set("new"), upsert=True)


@pytest.mark.parametrize("model", [Badge, PydanticBadge])
@pytest.mark.parametrize("update", [*UPDATES, upsert, save], ids=lambda update: update.__name__)
async def test_a_unique_value_made_anew_is_stored_with_its_guard_and_with_all_that_is_made_of_it(
    client: dynamoxy.Client, model: Any, update: Update
) -> None:
    """The update stores ``ref`` for ``label``: ``code`` and ``pair`` need it too, and with ``pair`` ``serial``."""
    if update is of_an_instance_made_here:
        pytest.skip("as by key")
    await client.ensure_tables(model)
    badges, user_id = client.model(model), uuid.uuid4().hex
    await badges.table.put({"user_id": user_id, "name": "old"})
    badge = await badges.get_or_raise({"user_id": user_id}, consistent=True)
    await update(client, model, badge)

    item = await raw(client, model, user_id)
    ref, serial = item["ref"], item["serial"]
    assert (item["label"], item["code"]) == (f"L#new#{ref}", f"C#{ref}")
    assert (item["pair"], item["last"]) == (f"P#{ref}#{serial}", f"S#{serial}")
    assert (await badges.verify_unique()).ok
    for taken in ({"ref": ref}, {"serial": serial}):
        with pytest.raises(dynamoxy.UniqueConstraintError):
            await badges.create(model(user_id=uuid.uuid4().hex, name="other", **taken))
    # The guards follow the item from now on.
    await badges.update({"user_id": user_id}, F("ref").set(new_ref := new_id()))
    assert (await raw(client, model, user_id))["pair"] == f"P#{new_ref}#{serial}"
    await badges.delete({"user_id": user_id})
    assert (await badges.verify_unique()).ok
    await badges.create(model(user_id=uuid.uuid4().hex, name="other", ref=ref, serial=serial))


async def test_a_unique_value_made_anew_that_another_item_has_is_refused(client: dynamoxy.Client) -> None:
    class Seat(Model, table="missing-defaults-seat"):
        user_id: Attr[str] = partition_key()
        name: Attr[str]
        ref: Attr[str] = field(default_factory=lambda: "same", unique=True)
        label: Attr[str] = field(template="L#{name}#{ref}")

    await client.ensure_tables(Seat)
    seats = client.model(Seat)
    await seats.create(Seat(user_id="1", name="first"))
    await seats.table.put(before := {"user_id": "2", "name": "old", "label": "L#old#?"})
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await seats.update({"user_id": "2"}, Seat.name.set("new"))
    assert await raw(client, Seat, "2") == before


async def test_a_made_default_that_the_field_refuses_is_not_stored(client: dynamoxy.Client) -> None:
    class Checked(Model, table="missing-defaults-checked"):
        user_id: Attr[str] = partition_key()
        name: Attr[str]
        ref: Attr[int] = field(default_factory=lambda: -1, ge=0)
        label: Attr[str] = field(template="L#{name}#{ref}")

    await client.ensure_tables(Checked)
    checked = client.model(Checked)
    await checked.table.put(before := {"user_id": "c", "name": "old", "label": "L#old#3"})
    with pytest.raises(dynamoxy.ValidationError, match=r"Checked\.ref"):
        await checked.update(Checked.user_id.eq("c"), Checked.name.set("new"))
    assert await raw(client, Checked, "c") == before


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("update", [by_key, in_a_transaction_by_key], ids=lambda update: update.__name__)
@pytest.mark.parametrize("wrong", [{"plan": "many"}, {"name": None}], ids=["undecodable", "required and missing"])
async def test_an_item_that_does_not_read_keeps_its_derived_attributes(
    client: dynamoxy.Client, model: Any, update: Update, wrong: dict[str, Any]
) -> None:
    """The default is not what is stored, and nothing is the value of a required field."""
    user = await an_older_item(client, model)
    users = client.model(model)
    for name, value in wrong.items():
        action = F(name).remove() if value is None else F(name).set(value)
        await users.table.update({"user_id": user.user_id}, action)
    before = await raw(client, model, user.user_id)
    action = F("name").set("new") if "plan" in wrong else F("plan").set(2)

    async def update_it() -> None:
        if update is by_key:
            await users.update({"user_id": user.user_id}, action)
            return
        async with client.transaction() as tx:
            tx.update({"user_id": user.user_id}, action, model=model)

    with pytest.raises(dynamoxy.ItemDecodeError, match=next(iter(wrong))):
        await update_it()
    assert await raw(client, model, user.user_id) == before
    if "name" in wrong:  # the update that gives it the value is made
        await users.update({"user_id": user.user_id}, F("name").set("new"), F("plan").set(2))
        assert (await raw(client, model, user.user_id))["label"] == "L#new#2"
        assert (await users.verify_unique()).ok


class Reading(Model, table="missing-defaults-keys"):
    pk: Attr[str] = partition_key(template="DEVICE#{device}")
    sk: Attr[str] = sort_key(template="EVT#{seq:04d}")
    device: Attr[str] = field(from_key=True)
    seq: Attr[int] = field(from_key="if_missing")
    status: Attr[str]
    unit: Attr[str] = field(default="C")
    state: Attr[str] = field(template="{status}#{unit}#{device}#{seq}")


class PydanticReading(PydanticModel, table="missing-defaults-keys-pydantic"):
    pk: Annotated[str | None, dynamoxy.PartitionKey(template="DEVICE#{device}")] = None
    sk: Annotated[str | None, dynamoxy.SortKey(template="EVT#{seq:04d}")] = None
    device: Annotated[str, FromKey()]
    seq: Annotated[int, FromKey("if_missing")]
    status: str
    unit: str = "C"
    state: Annotated[str | None, dynamoxy.Template("{status}#{unit}#{device}#{seq}")] = None


@pytest.mark.parametrize("model", [Reading, PydanticReading])
@pytest.mark.parametrize("target", ["by key", "instance"])
async def test_values_in_the_key_and_a_default_make_one_derived_attribute(
    client: dynamoxy.Client, model: Any, target: str
) -> None:
    await client.ensure_tables(model)
    readings, key = client.model(model), {"pk": "DEVICE#d1", "sk": "EVT#0007"}
    await readings.table.put({**key, "status": "ok", "state": "ok#C#d1#7"})
    reading = await readings.get_or_raise(key, consistent=True)
    await readings.update(reading if target == "instance" else key, F("status").set("hot"))
    item = await readings.table.get(key, consistent=True)
    assert item is not None
    assert item["state"] == "hot#C#d1#7"
    assert not item.keys() & {"device", "seq", "unit"}


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("repair", ["save", "rewrite", "update"])
async def test_what_older_versions_removed_is_repaired(client: dynamoxy.Client, model: Any, repair: str) -> None:
    """0.9.1 left the item without its derived attributes and guard item, which verify_unique() cannot tell."""
    user = await an_older_item(client, model)
    users, user_id = client.model(model), user.user_id
    (guard,) = [item for item in await users.table.scan(consistent=True).all() if item["user_id"] != user_id]
    await users.table.delete({"user_id": guard["user_id"]})
    await users.table.update({"user_id": user_id}, F("label").remove(), F("handle").remove())
    report = await users.verify_unique()
    assert report.ok  # nothing says that a value is missing

    damaged = await users.scan().filter(F("label").not_exists()).all()
    assert [one.user_id for one in damaged] == [user_id]
    if repair == "save":
        await users.save(damaged[0])
    elif repair == "rewrite":
        done = await users.rewrite(lambda one: one)
        assert done.written == 1
    else:
        await users.update({"user_id": user_id}, F("name").set(user_id))
    item = await raw(client, model, user_id)
    assert (item["label"], item["handle"]) == (f"L#{user_id}#0", f"H#{user_id}#0")
    assert (await users.verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(model(user_id="other", name=user_id))


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("update", [of_an_instance, of_an_instance_with_a_token, patch, in_a_transaction])
async def test_what_was_assigned_to_the_missing_field_is_rendered_once_it_is_stored(
    client: dynamoxy.Client, model: Any, update: Update
) -> None:
    """The update renders what the item reads as, and leaves the assignment to the next save() (ADR 0066)."""
    user = await an_older_item(client, model)
    user.plan = 5
    await update(client, model, user)
    item = await raw(client, model, user.user_id)
    assert "plan" not in item
    assert (item["label"], item["handle"]) == ("L#new#0", "H#new#0")
    assert (user.name, user.plan) == ("new", 5)
    await client.model(model).save(user)
    item = await raw(client, model, user.user_id)
    assert (item["plan"], item["label"], item["handle"]) == (5, "L#new#5", "H#new#5")
    await client.model(model).create(model(user_id=uuid.uuid4().hex, name="new"))  # H#new#0 is free again
    assert (await client.model(model).verify_unique()).ok
