"""What an instance holds after a write: the item that the write left, with the application's other changes on top.

An answered ``update()`` or ``patch()`` stores its actions only. What was assigned to the instance and not saved
stays in it, and the next ``save()`` stores it (#505, ADR 0066). Sequences of calls are tried in
``test_every_sequence.py``, tasks at once in ``test_shared_instances.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import gc
import pickle
import uuid
import weakref
from collections.abc import Awaitable, Callable
from typing import Annotated, Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, PydanticModel, field, partition_key


class Profile(Model, table="unsaved-profiles"):
    user_id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    city: Attr[str] = field(default="")
    logins: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    links: Attr[dict[str, str]] = field(default_factory=dict)


class VersionedProfile(Profile, table="unsaved-versioned-profiles"):
    version: Attr[str] = dynamoxy.version()


class RuledProfile(Profile, table="unsaved-ruled-profiles"):
    """Its patches read, change and save the whole item (ADR 0057)."""

    @dynamoxy.validator
    def check(self) -> None:
        assert self.logins >= 0


class PydanticProfile(PydanticModel, table="unsaved-pydantic-profiles"):
    user_id: Annotated[str, dynamoxy.PartitionKey()]
    name: str = ""
    city: str = ""
    logins: int = 0
    tags: set[str] = set()  # noqa: RUF012 - pydantic copies defaults
    links: dict[str, str] = {}  # noqa: RUF012
    version: Annotated[str | None, dynamoxy.Version()] = None


MODELS: list[Any] = [Profile, VersionedProfile, RuledProfile, PydanticProfile]

type Write = Callable[[dynamoxy.Client, Any, Any], Awaitable[Any]]


async def by_update(client: dynamoxy.Client, users: Any, user: Any) -> None:
    assert await users.update(user, type(user).logins.set(3)) is user


async def by_add(client: dynamoxy.Client, users: Any, user: Any) -> None:
    await users.update(user, type(user).logins.add(3))


async def by_token(client: dynamoxy.Client, users: Any, user: Any) -> None:
    await users.update(user, type(user).logins.add(3), token=uuid.uuid4().hex)


async def by_transaction(client: dynamoxy.Client, users: Any, user: Any) -> None:
    async with client.transaction() as tx:
        tx.update(user, type(user).logins.add(3))


async def by_patch(client: dynamoxy.Client, users: Any, user: Any) -> None:
    await users.patch(user, {"logins": 3}, fields=["logins"])


async def by_patch_with_token(client: dynamoxy.Client, users: Any, user: Any) -> None:
    if isinstance(user, RuledProfile):
        pytest.skip("a patch that saves the whole item takes no token")
    await users.patch(user, {"logins": 3}, fields=["logins"], token=uuid.uuid4().hex)


WRITES = [by_update, by_add, by_token, by_transaction, by_patch, by_patch_with_token]


@pytest.fixture(params=MODELS, ids=lambda model: model.__name__)
async def users(client: dynamoxy.Client, request: pytest.FixtureRequest) -> Any:
    await client.create_tables(request.param)
    return client.model(request.param)


async def stored(users: Any) -> Any:
    return await users.get_or_raise(users.model_class.user_id.eq("u1"), consistent=True)


async def created(users: Any, **values: Any) -> Any:
    return await users.create(users.model_class(user_id="u1", **values))


@pytest.mark.parametrize("write", WRITES)
async def test_an_answered_update_keeps_what_was_assigned_and_the_next_save_stores_it(
    client: dynamoxy.Client, users: Any, write: Write
) -> None:
    user = await created(users, name="Ada", links={"home": "/"})
    user.name = "Ada L."
    user.links["work"] = "/w"  # in place
    await write(client, users, user)
    assert (user.name, user.links, user.logins) == ("Ada L.", {"home": "/", "work": "/w"}, 3)
    now = await stored(users)
    assert (now.name, now.links, now.logins) == ("Ada", {"home": "/"}, 3)
    assert {str(action.path) for action in dynamoxy.changes(user)} == {"name", "links"}
    await users.save(user)
    assert dynamoxy.changes(user) == []
    assert await stored(users) == user
    assert (user.name, user.links, user.logins) == ("Ada L.", {"home": "/", "work": "/w"}, 3)


@pytest.mark.parametrize("write", [by_update, by_patch, by_patch_with_token])
async def test_an_update_that_replaces_an_assigned_value_came_later(
    client: dynamoxy.Client, users: Any, write: Write
) -> None:
    user = await created(users)
    user.logins, user.name = 9, "Ada"
    await write(client, users, user)
    assert (user.logins, user.name) == (3, "Ada")
    await users.save(user)
    now = await stored(users)
    assert (now.logins, now.name) == (3, "Ada")


@pytest.mark.parametrize("write", [by_add, by_token, by_transaction])
async def test_an_update_of_a_part_of_an_assigned_value_is_refused_before_it_is_sent(
    client: dynamoxy.Client, users: Any, write: Write
) -> None:
    """The item would hold the one change and the instance the other: neither would be what both make."""
    user = await created(users, logins=1)
    user.logins, user.name = 9, "Ada"
    versioned = "version" in type(user).model_fields if isinstance(user, PydanticModel) else hasattr(user, "version")
    refused = dynamoxy.VersionConflictError if versioned else dynamoxy.ConditionalCheckFailedError
    with dynamoxy.collect() as requests, pytest.raises(refused, match=r"changes a part of logins,.*save\(\)") as caught:
        await write(client, users, user)
    assert not requests.records
    assert caught.value.key == {"user_id": "u1"}
    assert (user.logins, user.name) == (9, "Ada")
    await users.save(user)  # as the error says
    await write(client, users, user)
    assert (user.logins, (await stored(users)).logins) == (12, 12)
    user.logins = 7
    await users.refresh(user)  # or drop it
    await users.update(user, type(user).logins.add(1))
    assert user.logins == 13


async def test_an_update_that_makes_the_same_change_as_the_application_is_no_conflict(users: Any) -> None:
    """Code that changes the instance and the item alike, and counts another field besides."""
    model = users.model_class
    user = await created(users, tags={"a"}, logins=1)
    user.tags.add("b")
    user.logins += 1
    await users.update(user, model.tags.add({"b"}), model.logins.add(1))
    assert (user.tags, user.logins) == ({"a", "b"}, 2)
    user.tags.add("c")
    await users.update(user, model.tags.add({"c"}), model.logins.add(5))
    assert (user.tags, user.logins) == ({"a", "b", "c"}, 7)
    assert await stored(users) == user


async def test_an_update_of_one_key_of_a_map_that_was_assigned_is_refused(users: Any) -> None:
    user = await created(users, links={"home": "/"})
    user.links["work"] = "/w"
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="changes a part of links"):
        await users.update(user, type(user).links["home"].set("/h"))
    await users.update(user, type(user).links.set({"home": "/h"}))  # the whole of it
    assert user.links == (await stored(users)).links == {"home": "/h"}


async def test_an_update_after_a_cut_save_that_was_applied_changes_a_part_of_its_values(
    client: dynamoxy.Client, users: Any
) -> None:
    """The assigned value is stored: a read tells, and the update is made on it."""
    user = await created(users, logins=1)

    async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    user.logins = 9
    remove = client.use(cut)
    with pytest.raises(asyncio.CancelledError):
        await users.save(user)
    remove()
    user.name = "Ada"
    await users.update(user, type(user).logins.add(1))
    assert (user.logins, user.name) == (10, "Ada")
    now = await stored(users)
    assert (now.logins, now.name) == (10, "")


@pytest.mark.parametrize("by_token", [False, True], ids=["", "with a token"])
async def test_what_was_assigned_between_a_cut_update_and_the_same_one_again_stays(
    client: dynamoxy.Client, users: Any, by_token: bool
) -> None:
    user = await created(users)
    token = uuid.uuid4().hex if by_token else None

    async def add() -> None:
        await users.update(user, type(user).logins.add(1), token=token)

    async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    remove = client.use(cut)
    with pytest.raises(asyncio.CancelledError):
        await add()
    remove()
    user.logins, user.name = 7, "Ada"
    await add()
    assert (user.logins, user.name, (await stored(users)).logins) == (7, "Ada", 1)
    await users.save(user)
    assert (await stored(users)).logins == 7


@pytest.mark.parametrize("write", WRITES)
async def test_a_refused_write_leaves_the_instance_as_it_was(client: dynamoxy.Client, users: Any, write: Write) -> None:
    user = await created(users)
    await users.delete(users.model_class.key(users.model_class.user_id.eq("u1")))
    user.name = "Ada"
    with pytest.raises(dynamoxy.DynamoxyError):
        await write(client, users, user)
    assert (user.name, user.logins, user.is_loaded) == ("Ada", 0, True)
    assert [str(action.path) for action in dynamoxy.changes(user)] == ["name"]


async def test_an_instance_that_was_never_read_is_an_address_and_becomes_the_item(users: Any) -> None:
    """Its values are those of the constructor, which nobody changed: an update stores its actions only."""
    await created(users, name="Ada", city="London")
    user = users.model_class(user_id="u1", name="?")
    await users.update(user, type(user).logins.add(1))
    assert (user.name, user.city, user.logins) == ("Ada", "London", 1)
    assert dynamoxy.changes(user) == []


async def test_an_instance_with_the_fields_of_a_projection_keeps_what_was_assigned(users: Any) -> None:
    model = users.model_class
    await created(users, name="Ada", city="London")
    user = await users.query(model.user_id.eq("u1")).project(model.name, as_model=True).first()
    user.name = "Ada L."
    await users.update(user, model.logins.add(1))
    assert (user.name, user.city, user.logins) == ("Ada L.", "London", 1)
    await users.save(user)
    assert (await stored(users)).name == "Ada L."


async def test_what_hooks_give_a_field_is_no_change_of_the_applications(client: dynamoxy.Client, users: Any) -> None:
    """Of a loaded or updated item: a masked or decrypted value is not stored in its place by a later save()."""
    model = users.model_class
    await created(users, name="secret", city="London")

    def mask(instance: Any, _context: Any) -> None:
        instance.name = "***"

    client.hook("after_load", model)(mask)
    user = await stored(users)
    user.city = "Paris"
    await users.update(user, model.logins.add(1))
    assert (user.name, user.city, user.logins) == ("***", "Paris", 1)
    assert [str(action.path) for action in dynamoxy.changes(user)] == ["city"]


async def test_a_transaction_that_updates_several_instances_keeps_the_changes_of_each(
    client: dynamoxy.Client, users: Any
) -> None:
    model = users.model_class
    one, two = await created(users), await users.create(model(user_id="u2"))
    one.name, two.name = "one", "two"
    async with client.transaction() as tx:
        tx.update(one, model.logins.add(1))
        tx.update(two, model.logins.add(2))
    assert [(user.name, user.logins) for user in (one, two)] == [("one", 1), ("two", 2)]
    async with client.transaction() as tx:
        tx.save(one)
        tx.save(two)
    assert [
        (await users.get_or_raise(model.user_id.eq(user.user_id), consistent=True)).name for user in (one, two)
    ] == [
        "one",
        "two",
    ]


class Underway:
    """Holds the first ``UpdateItem``: on its way to DynamoDB, or, once it was applied, its answer."""

    def __init__(self, *, applied: bool = False) -> None:
        self.applied = applied
        self.held, self.goes_on = asyncio.Event(), asyncio.Event()
        self.request: asyncio.Future[dynamoxy.Response] | None = None

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation != "UpdateItem" or self.request is not None:
            return await call_next(request)
        self.request = asyncio.ensure_future(self.send(request, call_next))
        return await asyncio.shield(self.request)  # a call that is cut does not stop its request

    async def send(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request) if self.applied else None
        self.held.set()
        await self.goes_on.wait()
        return response if response is not None else await call_next(request)

    async def cut(self, call: Awaitable[Any]) -> None:
        """Makes ``call`` and cuts it while its request is on its way."""
        calling = asyncio.ensure_future(call)
        await asyncio.wait_for(self.held.wait(), 10)
        calling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await calling

    async def arrive(self) -> None:
        self.goes_on.set()
        assert self.request is not None
        await self.request


@pytest.mark.parametrize("read", ["patch", "refresh"])
async def test_a_put_undoes_no_cut_update_that_arrives_after_a_read(client: dynamoxy.Client, read: str) -> None:
    """A read changes no version, which would refuse the request that is still on its way (#507)."""

    class Ruled(VersionedProfile, table="unsaved-versioned-ruled-profiles"):
        @dynamoxy.validator
        def check(self) -> None:
            assert self.logins >= 0

    await client.create_tables(Ruled)
    users = client.model(Ruled)
    user = await users.create(Ruled(user_id="u1", name="Ada"))
    underway = Underway()
    client.use(underway)
    await underway.cut(users.update(user, Ruled.logins.add(1)))
    if read == "patch":
        await users.patch(user, {"name": "Ada"}, fields=["name"])  # nothing to write
    else:
        await users.refresh(user)
    assert user.logins == 0
    await underway.arrive()
    user.city = "London"
    await users.put(user)
    now = await users.get_or_raise(Ruled.user_id.eq("u1"), consistent=True)
    assert (now.logins, now.city) == (1, "London")


@pytest.mark.parametrize("write", ["update", "save", "put", "refresh"])
async def test_a_save_undoes_no_cut_update_that_arrives_after_another_call_was_answered(
    client: dynamoxy.Client, write: str
) -> None:
    """Without a version nothing refuses the request then (#507)."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await users.create(Profile(user_id="u1"))
    underway = Underway()
    client.use(underway)
    await underway.cut(users.update(user, Profile.logins.add(1)))
    if write == "update":
        await users.update(user, Profile.name.set("Ada"))
    else:
        user.name = "" if write == "refresh" else "Ada"
        await getattr(users, write)(user)
    assert user.logins == 0
    await underway.arrive()
    user.name, user.city = "Ada", "London"
    await users.save(user)
    now = await users.get_or_raise(Profile.user_id.eq("u1"), consistent=True)
    assert (now.logins, now.name, now.city) == (1, "Ada", "London")
    assert user == now


async def test_an_answer_does_not_end_a_later_attempt_with_the_token_of_one_that_it_knew(
    client: dynamoxy.Client,
) -> None:
    """The next ``save()`` finds the update that the later attempt made (#507)."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await users.create(Profile(user_id="u1"))
    applied = [False, True]  # what becomes of each attempt, which are both cut

    async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "TransactWriteItems":
            if applied.pop(0):
                await call_next(request)
            raise asyncio.CancelledError
        return await call_next(request)

    client.use(cut)
    with pytest.raises(asyncio.CancelledError):
        await users.update(user, Profile.logins.add(1), token="t1")
    underway = Underway(applied=True)
    client.use(underway)
    updating = asyncio.ensure_future(users.update(user, Profile.name.set("Ada")))  # knows of the first attempt
    await asyncio.wait_for(underway.held.wait(), 10)
    with pytest.raises(asyncio.CancelledError):
        await users.update(user, Profile.logins.add(1), token="t1")
    await underway.arrive()
    await updating
    user.city = "London"
    await users.save(user)
    now = await users.get_or_raise(Profile.user_id.eq("u1"), consistent=True)
    assert (now.logins, now.name, now.city) == (1, "Ada", "London")


@pytest.mark.parametrize("write", ["update", "patch", "empty patch"])
@pytest.mark.parametrize("read", ["name", "city"])
@pytest.mark.parametrize("model", [Profile, VersionedProfile])
async def test_a_change_of_a_projected_instance_can_be_saved_unless_another_writer_changed_what_it_read(
    client: dynamoxy.Client, model: type[Profile], write: str, read: str
) -> None:
    """The instance holds no version that an update could check: only what was read tells of the other writer."""
    await client.create_tables(model)
    users = client.model(model)
    await users.create(model(user_id="u1", name="Ada", city="London"))
    projected = users.query(model.user_id.eq("u1")).project(F(read), as_model=True)
    (user,) = await projected.all()
    user = copy.deepcopy(user) if write == "patch" else user
    await users.update(model.user_id.eq("u1"), model.name.set("Grace"))
    user.name = "Joan"
    if write == "update":
        await users.update(user, model.logins.add(1))
    else:
        values = {"logins": 1} if write == "patch" else {}
        await users.patch(user, values, fields=list(values))
    assert (user.name, user.city) == ("Joan", "London")
    if read == "name":
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="was not sent"):
            await users.save(user)
    else:
        await users.save(user)
    now = await users.get_or_raise(model.user_id.eq("u1"), consistent=True)
    assert now.name == ("Grace" if read == "name" else "Joan")


WRITTEN = ("PutItem", "UpdateItem", "TransactWriteItems", "BatchWriteItem")


class Cut:
    """Cuts a write once it was applied (:meth:`after`) or before it is sent (:meth:`before`)."""

    def __init__(self, client: dynamoxy.Client) -> None:
        self.end = ""
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if not self.end or request.operation not in WRITTEN:
            return await call_next(request)
        if self.end == "after":
            await call_next(request)  # one that is refused is made again
        self.end = ""
        raise asyncio.CancelledError

    async def after(self, call: Awaitable[Any]) -> None:
        self.end = "after"
        with pytest.raises(asyncio.CancelledError):
            await call

    async def before(self, call: Awaitable[Any]) -> None:
        self.end = "before"
        with pytest.raises(asyncio.CancelledError):
            await call


async def test_a_value_set_back_after_a_cut_put_and_a_cut_update_is_stored(client: dynamoxy.Client, users: Any) -> None:
    """The item may hold what the ``save()`` stored: the value that the instance was made with is a change then."""
    user, cut = await created(users, name="Ada"), Cut(client)
    user.name = "Grace"
    await cut.after(users.save(user))
    await cut.after(users.update(user, type(user).logins.add(1)))
    user.name = "Ada"
    await users.save(user)
    assert user.name == (await stored(users)).name == "Ada"


@pytest.mark.parametrize("end", ["after", "before"])
async def test_a_value_set_back_after_a_cut_update_and_a_cut_save_is_stored(
    client: dynamoxy.Client, users: Any, end: str
) -> None:
    user, cut = await created(users, name="Ada"), Cut(client)
    await cut.after(users.update(user, type(user).name.set("Grace")))
    user.name = "Mary"
    await getattr(cut, end)(users.save(user))
    user.name = "Ada"
    await users.save(user)
    assert user.name == (await stored(users)).name == "Ada"


async def test_a_value_set_back_after_a_cut_save_stays_after_an_update(client: dynamoxy.Client, users: Any) -> None:
    user, cut = await created(users, name="Ada"), Cut(client)
    user.name = "Grace"
    await cut.after(users.save(user))
    user.name = "Ada"
    assert [str(action.path) for action in dynamoxy.changes(user)] == ["name"]
    await users.update(user, type(user).logins.add(1))
    assert (user.name, user.logins) == ("Ada", 1)
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.logins) == ("Ada", 1)


async def test_the_same_update_again_holds_what_it_was_made_on(client: dynamoxy.Client, users: Any) -> None:
    """A ``save()`` was cut, then an update of a part of what it stored: the next ``save()`` undoes neither."""
    user, cut = await created(users), Cut(client)
    user.tags = {"a"}
    await cut.after(users.save(user))
    await cut.after(users.update(user, type(user).tags.add({"b"})))
    await users.update(user, type(user).tags.add({"b"}))
    assert user.tags == {"a", "b"}
    await users.save(user)
    assert (await stored(users)).tags == {"a", "b"}


async def test_a_transaction_that_is_not_read_back_ends_the_change_that_it_replaced(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users)
    fails = True

    async def fail_once(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal fails
        if fails and request.operation in ("GetItem", "BatchGetItem"):
            fails = False
            raise dynamoxy.InternalServerError("the read failed")
        return await call_next(request)

    client.use(fail_once)
    user.name = "mine"
    async with client.transaction() as tx:
        tx.update(user, Profile.name.set("later"))
    assert not fails
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await users.save(user)  # it is behind its item
    await users.update(user, Profile.logins.add(1))
    assert user.name == "later"
    await users.save(user)
    assert (await stored(users)).name == "later"


@pytest.mark.parametrize("model", [Profile, VersionedProfile])
async def test_a_change_stays_after_an_update_that_was_not_read_back_and_another(
    client: dynamoxy.Client, model: Any
) -> None:
    """The items follow each other, so that the next ``save()`` stores the change."""
    await client.create_tables(model)
    users = client.model(model)
    user = await created(users)
    reads, lost = iter(()), False

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal lost
        if request.operation not in WRITTEN and next(reads, True) is False:
            raise dynamoxy.InternalServerError("the read failed")
        response = await call_next(request)
        if lost and request.operation in WRITTEN:
            lost = False
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        return response

    client.use(fail)
    user.city, lost, reads = "Oslo", True, iter((True, False))
    with pytest.raises(dynamoxy.DynamoxyError):  # one read tells that it was applied, and the next one fails
        await users.update(user, model.name.set("Grace"), token=uuid.uuid4().hex)
    with pytest.raises((dynamoxy.ConditionalCheckFailedError, dynamoxy.TransactionCanceledError)):
        await users.save(user)
    await users.update(user, model.logins.add(1))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city, now.logins) == ("Grace", "Oslo", 1)


@pytest.mark.parametrize("cut_first", ["create", "upsert"])
async def test_a_field_emptied_after_a_cut_write_that_may_have_created_the_item_is_removed(
    client: dynamoxy.Client, users: Any, cut_first: str
) -> None:
    model, cut = users.model_class, Cut(client)
    user = model(user_id="u1", name="Ada", tags={"a"})
    if cut_first == "create":
        await cut.after(users.create(user))
        await cut.after(users.update(user, model.logins.set(1)))
    else:
        await cut.after(users.update(user, model.logins.set(1), upsert=True))
    user.name, user.tags = "", set()
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.tags, user.name, user.tags) == ("", set(), "", set())


@pytest.mark.parametrize("copied", ["itself", "copied", "pickled"])
@pytest.mark.parametrize("then", [None, *WRITES], ids=lambda write: write.__name__ if write else "nothing")
async def test_what_was_assigned_after_a_cut_create_is_not_saved_over_another_writers_item(
    client: dynamoxy.Client, then: Write | None, copied: str
) -> None:
    """The ``create()`` was refused, and nobody heard of it: the item that the update left is another writer's."""
    await client.create_tables(VersionedProfile)
    users = client.model(VersionedProfile)
    user, cut = VersionedProfile(user_id="u1", name="Ada"), Cut(client)
    await cut.before(users.create(user))
    await created(users, name="Grace", city="Paris")
    user.name = "Mary"
    await users.update(user, VersionedProfile.logins.add(1))
    assert (user.name, user.city, user.logins) == ("Mary", "Paris", 1)
    if copied == "copied":
        user = copy.copy(user)
    elif copied == "pickled":
        user = pickle.loads(pickle.dumps(user))
    if then is not None:  # it knows the item now, but the value was not made from it
        await then(client, users, user)
        assert user.name == "Mary"
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(user)
    assert (await stored(users)).name == "Grace"
    await users.update(user, VersionedProfile.name.set("Mary"))  # replaces it: nothing is left to refuse
    await users.save(user)
    assert (await stored(users)).name == "Mary"
    await users.update(VersionedProfile.user_id.eq("u1"), VersionedProfile.name.set("Grace"))
    await users.refresh(user)
    user.name = "Mary"
    await users.save(user)
    assert (await stored(users)).name == "Mary"


async def test_an_update_with_the_actions_of_changes_that_was_cut_does_not_refuse_the_save(
    client: dynamoxy.Client, users: Any
) -> None:
    """Whichever of the two cut updates came last, the instance holds what they stored."""
    user, cut = await created(users), Cut(client)
    await cut.after(users.update(user, type(user).city.set("London")))
    user.name = "Ada"
    await cut.before(users.update(user, *dynamoxy.changes(user)))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city) == ("Ada", "London")


async def test_cut_updates_are_not_kept_for_as_long_as_the_instance_lives(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    users = client.model(Profile)
    user, cut = await created(users), Cut(client)
    alive = weakref.WeakSet[Any]()
    for number in range(60):
        await cut.before(users.update(user, Profile.logins.add(1)))
        await users.update(user, Profile.name.set(str(number)))
        state = users.schema.state(user)
        assert state is not None
        alive.update(state.pending or ())
    gc.collect()
    assert len(alive) == len(state.pending or ()) <= 40  # none of them holds an earlier one


async def test_what_an_after_update_hook_changes_in_place_is_no_change_of_the_applications(
    client: dynamoxy.Client,
) -> None:
    class Shown(Profile, table="unsaved-shown-profiles"):
        @dynamoxy.after_update
        def show(self) -> None:
            self.links["home"] = self.links["home"].upper()

    await client.create_tables(Shown)
    users = client.model(Shown)
    user = await created(users, links={"home": "/a"})
    for number in range(3):
        await users.update(user, Shown.links["work"].set(f"/{number}"))
        assert user.links == {"home": "/A", "work": f"/{number}"}
    assert (await stored(users)).links == {"home": "/a", "work": "/2"}


class Options(Model, table="unsaved-options"):
    user_id: Attr[str] = partition_key()
    values: Attr[dict[str, Any]] = field(default_factory=dict)
    logins: Attr[int] = field(default=0)


@pytest.mark.parametrize(("first", "then"), [(0, False), (1, True), (True, 1), (False, 0), (1, 2)])
@pytest.mark.parametrize("nested", [False, True])
async def test_a_number_that_becomes_true_is_a_change(
    client: dynamoxy.Client, first: object, then: object, nested: bool
) -> None:
    await client.create_tables(Options)
    options = client.model(Options)
    row = await options.create(Options(user_id="u1", values={"dark": [first] if nested else first}))
    row.values["dark"] = [then] if nested else then
    await options.update(row, Options.logins.add(1))
    await options.save(row)
    now = (await options.get_or_raise(Options.user_id.eq("u1"), consistent=True)).values["dark"]
    value = now[0] if nested else now
    assert (value, isinstance(value, bool)) == (then, isinstance(then, bool))


@pytest.mark.parametrize("write", [by_update, by_token, by_transaction])
async def test_what_a_before_update_hook_assigns_is_stored_by_the_next_save(
    client: dynamoxy.Client, write: Write
) -> None:
    class Stamped(Profile, table="unsaved-stamped-profiles"):
        @dynamoxy.before_update
        def stamp(self) -> None:
            self.city = "from the hook"

    await client.create_tables(Stamped)
    users = client.model(Stamped)
    user = await created(users)
    await write(client, users, user)
    assert (user.city, (await stored(users)).city) == ("from the hook", "")
    await users.save(user)
    assert (await stored(users)).city == "from the hook"
    await users.update(user, Stamped.city.set("from the update"))
    assert (user.city, (await stored(users)).city) == ("from the update", "from the update")


async def test_an_update_of_a_part_goes_on_when_the_item_holds_the_assigned_value(client: dynamoxy.Client) -> None:
    """The ``save()`` that was cut stored it, and another writer wrote the item since."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user, cut = await created(users), Cut(client)
    user.logins = 5
    await cut.after(users.save(user))
    await users.update(Profile.user_id.eq(user.user_id), Profile.city.set("Oslo"))
    await users.update(user, Profile.logins.add(1))
    assert (user.logins, user.city) == (6, "Oslo")


@pytest.mark.parametrize("how", ["update", "transaction"])
async def test_an_update_whose_item_does_not_load_ends_the_change_that_it_replaced(
    client: dynamoxy.Client, how: str
) -> None:
    """The next ``save()`` would take back the update otherwise, which was made."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users)
    key = {"user_id": user.user_id}
    await users.table.update(key, F("logins").set("many"))
    user.name, user.city = "Ada", "Oslo"
    with pytest.raises(dynamoxy.ItemDecodeError):  # noqa: PT012
        if how == "update":
            await users.update(user, Profile.name.set("Grace"))
        else:
            async with client.transaction() as tx:
                tx.update(user, Profile.name.set("Grace"))
    assert [str(action.path) for action in dynamoxy.changes(user)] == ["city"]
    await users.table.update(key, F("logins").set(2))
    await users.update(user, Profile.logins.add(1))
    assert (user.name, user.city, user.logins) == ("Grace", "Oslo", 3)


async def test_a_save_after_a_cut_patch_that_saves_the_whole_item(client: dynamoxy.Client) -> None:
    """Two updates were cut, and the later one sets what was assigned before it."""
    await client.create_tables(RuledProfile)
    users = client.model(RuledProfile)
    user, cut = await created(users), Cut(client)
    user.city = "Oslo"
    await cut.after(users.update(user, RuledProfile.name.set("Grace")))
    await cut.before(users.patch(user, {"city": "Rome"}, fields=["city"]))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="may have changed city"):
        await users.save(user)
    await users.refresh(user)
    user.city = "Rome"
    await cut.after(users.update(user, RuledProfile.name.set("Mary")))
    await cut.before(users.patch(user, {"city": "Rome"}, fields=["city"]))
    await users.save(user)  # the one that was cut stores that very value
    now = await stored(users)
    assert (now.name, now.city) == ("Mary", "Rome")


async def test_the_same_patch_again_holds_what_it_was_made_on(client: dynamoxy.Client, users: Any) -> None:
    """A cut update replaced what was assigned before it, and the patch that was cut after it was made on its item."""
    user, cut = await created(users), Cut(client)
    user.city = "Oslo"
    await cut.after(users.update(user, type(user).city.set("Rome")))
    await cut.after(users.patch(user, {"name": "Grace"}, fields=["name"]))
    await users.patch(user, {"name": "Grace"}, fields=["name"])
    assert (user.name, user.city) == ("Grace", "Rome")
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city) == ("Grace", "Rome")


@pytest.mark.parametrize("how", ["batch_put", "batch_writer", "put"])
@pytest.mark.parametrize("end", ["after", "before"])
@pytest.mark.parametrize("then", ["nothing", "update", "cut update", "add to it"])
async def test_a_value_set_back_after_a_batch_put_was_cut_is_stored(
    client: dynamoxy.Client, how: str, end: str, then: str
) -> None:
    """The item may hold what the batch stored, as after a ``put()`` that was cut."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user, cut = await created(users, name="Ada", logins=1), Cut(client)
    user.name, user.logins = "Grace", 5

    async def write() -> None:
        async with client.batch_writer() as batch:
            await batch.put(user)

    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "batch_put": lambda: users.batch_put([user]),
        "batch_writer": write,
        "put": lambda: users.put(user),
    }
    await getattr(cut, end)(calls[how]())
    user.name, user.logins = "Ada", 1
    added = 0
    if then == "update":
        await users.update(user, Profile.city.set("Oslo"))
    elif then == "cut update":
        await cut.after(users.update(user, Profile.city.set("Oslo")))
    elif then == "add to it":
        if end == "after":
            with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="changes a part of logins"):
                await users.update(user, Profile.logins.add(1))
        else:  # the item holds that very value, as a read tells
            await users.update(user, Profile.logins.add(1))
            added = 1
    assert (user.name, user.logins) == ("Ada", 1 + added)
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.logins, now.city) == ("Ada", 1 + added, "Oslo" if "update" in then else "")


async def test_a_change_does_not_follow_from_an_item_that_a_repeated_token_finds(client: dynamoxy.Client) -> None:
    """The repeat checks no version, and the item that is read after it is another writer's by then."""
    await client.create_tables(VersionedProfile)
    users = client.model(VersionedProfile)
    user, key, token = await created(users), VersionedProfile.user_id.eq("u1"), uuid.uuid4().hex
    reads, lost = iter(()), False

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal lost
        if request.operation not in WRITTEN and next(reads, True) is False:
            raise dynamoxy.InternalServerError("the read failed")
        response = await call_next(request)
        if lost and request.operation in WRITTEN:
            lost = False
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        return response

    client.use(fail)
    user.name, lost, reads = "Ada", True, iter((True, False))
    with pytest.raises(dynamoxy.DynamoxyError):
        await users.update(user, VersionedProfile.logins.add(1), token=token)
    await users.update(key, VersionedProfile.name.set("Grace"))
    await users.update(user, VersionedProfile.logins.add(1), token=token)
    assert (user.name, user.logins) == ("Ada", 1)
    with pytest.raises(dynamoxy.VersionConflictError, match="name was changed in the instance"):
        await users.save(user)
    assert (await stored(users)).name == "Grace"


@pytest.mark.parametrize("model", [Profile, RuledProfile])
@pytest.mark.parametrize("write", ["save", "put"])
async def test_a_put_after_a_cut_update_does_not_undo_what_another_writer_changed(
    client: dynamoxy.Client, model: type[Profile], write: str
) -> None:
    """The put is made on the item of the cut update, which another writer changed since: it tells what that one did."""
    await client.create_tables(model)
    users = client.model(model)
    user = await created(users, name="Ada", city="Lund")
    cut = Cut(client)
    await cut.after(users.update(user, model.logins.add(1)))
    user.name = "Grace"
    # An update that is not dynamoxy's leaves the write id of the cut one in the item.
    await client.execute(f'UPDATE "{users.table_name}" SET "name" = ? WHERE user_id = ?', "Joan", "u1")
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="this would undo that write"):
        await getattr(users, write)(user)
    assert ((await stored(users)).name, user.name) == ("Joan", "Grace")
    await users.refresh(user)
    user.city = "Malmö"
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city, now.logins) == ("Joan", "Malmö", 1)


async def test_a_cut_save_on_the_item_of_a_cut_update_does_not_make_what_it_found_there_its_own(
    client: dynamoxy.Client,
) -> None:
    """The save() stores what another writer changed with the rest of the item. The application never saw that value."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users, name="Ada")
    await users.update(Profile.user_id.eq("u1"), Profile.name.set("Joan"))
    cut = Cut(client)
    await cut.after(users.update(user, Profile.logins.add(1)))
    await cut.after(users.save(user))
    user.name = "Grace"
    await users.update(user, Profile.city.set("Lund"))
    assert (user.name, user.city, user.logins) == ("Grace", "Lund", 1)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="this would undo that write"):
        await users.save(user)
    assert (await stored(users)).name == "Joan"


async def test_a_value_that_a_cut_save_stored_on_the_item_of_a_cut_update_is_the_instances_own(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users, name="Ada")
    cut = Cut(client)
    await cut.after(users.update(user, Profile.logins.add(1)))
    user.name = "Grace"
    await cut.after(users.save(user))
    user.name = "Joan"
    await users.update(user, Profile.city.set("Lund"))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city, now.logins) == ("Joan", "Lund", 1)


@pytest.mark.parametrize(
    ("model", "write"), [(Profile, by_token), (Profile, by_transaction), (VersionedProfile, by_token)]
)
async def test_what_an_update_stored_that_was_not_read_back_is_the_instances_own(
    client: dynamoxy.Client, model: type[Profile], write: Write
) -> None:
    """The instance shows the old value until another update is answered. A later assignment is saved, not refused."""
    await client.create_tables(model)
    users = client.model(model)
    user = await created(users)
    reads, lost = iter((True, False)), True

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal lost
        if request.operation not in WRITTEN and next(reads, True) is False:
            raise dynamoxy.InternalServerError("the read failed")
        response = await call_next(request)
        if lost and request.operation in WRITTEN:
            lost = False
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        return response

    user.name = "Ada"
    client.use(fail)
    with contextlib.suppress(dynamoxy.DynamoxyError):  # one read tells that it was applied, and the next one fails
        await write(client, users, user)
    assert ((await stored(users)).logins, user.logins) == (3, 0)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="repeat this"):
        await users.save(user)
    user.logins = 7
    await users.update(user, model.city.set("Lund"))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city, now.logins) == ("Ada", "Lund", 7)


@pytest.mark.parametrize("name", ["", "Joan"])
@pytest.mark.parametrize("cut_again", [False, True])
async def test_what_was_assigned_after_a_cut_save_stays_through_a_commit_that_is_not_read_back(
    client: dynamoxy.Client, cut_again: bool, name: str
) -> None:
    """The commit ends the cut save, whose item the instance never took: what it stored is still not what is shown."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users)
    user.name = "Ada"
    await Cut(client).after(users.save(user))
    user.name = name  # back to the first value, or to another one
    reads = iter(())

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal reads
        if request.operation == "TransactWriteItems":
            await call_next(request)
            reads = iter((True, False))
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        if next(reads, True):
            return await call_next(request)
        raise asyncio.CancelledError if cut_again else dynamoxy.InternalServerError("the read failed")

    client.use(fail)
    with contextlib.suppress(asyncio.CancelledError):
        async with client.transaction() as tx:
            tx.update(user, Profile.logins.add(1))
    assert user.logins == 0, "it was not read back"
    await users.update(user, Profile.city.set("Lund"))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.city, now.logins) == (name, "Lund", 1)


async def test_an_update_that_was_not_read_back_replaced_what_was_assigned_before_it(client: dynamoxy.Client) -> None:
    """The instance shows the assigned values until the item is known: only what changes from then on is a change."""
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users)
    failing = reads = 0

    async def fail(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal reads
        reads += request.operation not in WRITTEN
        if failing and reads == 2:
            raise dynamoxy.InternalServerError("the read failed")
        response = await call_next(request)
        if failing and request.operation in WRITTEN:
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        return response

    client.use(fail)
    user.name, user.tags, failing = "Ada", {"a"}, 1
    async with client.transaction() as tx:
        tx.update(user, Profile.name.set("Grace"), Profile.tags.set({"b"}))
    failing = 0
    user.tags.add("c")  # in place
    await users.update(user, Profile.city.set("Lund"))
    assert (user.name, user.city, user.tags) == ("Grace", "Lund", {"a", "c"})
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.tags) == ("Grace", {"a", "c"})


async def test_what_an_update_stored_whose_item_did_not_load_is_the_instances_own(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    users = client.model(Profile)
    user = await created(users)
    failing = True

    @client.hook("after_load", Profile)
    def refuse(loaded: Profile, _: dynamoxy.HookContext) -> None:
        if failing and loaded.name == "Ada":
            raise RuntimeError("not today")

    with pytest.raises(RuntimeError, match="not today"):
        async with client.transaction() as tx:
            tx.update(user, Profile.name.set("Ada"))
    failing = False
    user.name = "Grace"
    await users.update(user, Profile.logins.add(1))
    await users.save(user)
    now = await stored(users)
    assert (now.name, now.logins) == ("Grace", 1)


class Ticket(Model, table="unsaved-tickets"):
    ticket_id: Attr[str] = partition_key()
    note: Attr[str] = field(default="", attribute_name="n")
    status: Attr[str] = field(default="open", attribute_name="note")  # which is the name of another field
    labels: Attr[set[str]] = field(default_factory=set, attribute_name="l")
    seen: Attr[int] = field(default=0)


class PydanticTicket(PydanticModel, table="unsaved-pydantic-tickets"):
    ticket_id: Annotated[str, dynamoxy.PartitionKey()]
    note: Annotated[str, dynamoxy.AttributeName("n")] = ""
    status: Annotated[str, dynamoxy.AttributeName("s")] = "open"
    labels: Annotated[set[str], dynamoxy.AttributeName("l")] = set()  # noqa: RUF012
    seen: int = 0


async def conflicting(client: dynamoxy.Client, model: Any) -> tuple[Any, Any]:
    """A ticket whose note and labels another writer changed too, beside a status that nobody else touched."""
    await client.create_tables(model)
    tickets = client.model(model)
    await tickets.create(model(ticket_id="t1"))
    ticket = await tickets.get_or_raise(model.ticket_id.eq("t1"))
    ticket.note, ticket.status = "mine", "paused"
    ticket.labels.add("mine")
    await tickets.update(model.ticket_id.eq("t1"), model.note.set("theirs"), model.labels.set({"theirs"}))
    await tickets.update(ticket, model.seen.add(1))
    assert (ticket.note, ticket.status, ticket.labels) == ("mine", "paused", {"mine"})
    return tickets, ticket


@pytest.mark.parametrize("model", [Ticket, PydanticTicket])
@pytest.mark.parametrize("copied", [False, True])
@pytest.mark.parametrize("way", ["update", "token", "transaction", "patch", "by hand", "refresh"])
async def test_each_way_out_of_a_conflict_ends_it_for_its_field(
    client: dynamoxy.Client, model: Any, way: str, *, copied: bool
) -> None:
    """The refusal stayed as long as any change was left, and named a field that nobody else had changed."""
    tickets, ticket = await conflicting(client, model)
    if copied:
        ticket = pickle.loads(pickle.dumps(ticket))

    async def settle(name: str, mine: Any, theirs: Any) -> Any:
        """Ends the conflict of one field, and returns what is to be stored."""
        action = getattr(model, name).set(mine)
        if way == "update":
            await tickets.update(ticket, action)
        elif way == "token":
            await tickets.update(ticket, action, token=uuid.uuid4().hex)
        elif way == "transaction":
            async with client.transaction() as tx:
                tx.update(ticket, action)
        elif way == "patch":
            await tickets.patch(ticket, {name: mine}, fields=[getattr(model, name)])
        elif way == "by hand":
            setattr(ticket, name, theirs)
            return theirs
        else:
            await tickets.refresh(ticket)
            ticket.status = "paused"
            return theirs
        return mine

    for write in (tickets.save, tickets.put, lambda one: tickets.batch_put([one])):
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=r": labels, note was changed .* set it with an"):
            await write(ticket)
    labels = await settle("labels", {"mine", "again"}, {"theirs"})
    if way != "refresh":  # which ends both
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=": note was changed"):
            await tickets.save(ticket)
    note = await settle("note", "mine, again", "theirs")
    assert ticket.status == "paused"
    await tickets.save(ticket)
    now = await tickets.get_or_raise(model.ticket_id.eq("t1"), consistent=True)
    assert (now.note, now.status, now.labels, now.seen) == (note, "paused", labels, 1)


@pytest.mark.parametrize("model", [Ticket, PydanticTicket])
async def test_a_field_that_was_given_the_stored_value_may_be_assigned_again(
    client: dynamoxy.Client, model: Any
) -> None:
    tickets, ticket = await conflicting(client, model)
    ticket.note, ticket.labels = "theirs", {"theirs"}
    await tickets.update(ticket, model.seen.add(1))
    ticket.note = "mine, from theirs"
    await tickets.save(ticket)
    now = await tickets.get_or_raise(model.ticket_id.eq("t1"), consistent=True)
    assert (now.note, now.labels) == ("mine, from theirs", {"theirs"})


async def test_another_value_than_the_stored_one_ends_no_conflict(client: dynamoxy.Client) -> None:
    tickets, ticket = await conflicting(client, Ticket)
    ticket.note, ticket.labels = "mine, without a look", {"theirs"}
    await tickets.update(ticket, Ticket.status.set("closed"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=": note was changed"):
        await tickets.save(ticket)
