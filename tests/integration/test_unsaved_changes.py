"""What an instance holds after a write: the item that the write left, with the application's other changes on top.

An answered ``update()`` or ``patch()`` stores its actions only. What was assigned to the instance and not saved
stays in it, and the next ``save()`` stores it (#505, ADR 0066). Sequences of calls are tried in
``test_every_sequence.py``, tasks at once in ``test_shared_instances.py``.
"""

from __future__ import annotations

import asyncio
import copy
import uuid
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
async def test_a_change_of_a_projected_instance_can_be_saved_unless_another_writer_changed_what_it_read(
    client: dynamoxy.Client, write: str, read: str
) -> None:
    """The instance holds no version that an update could check: only what was read tells of the other writer."""
    await client.create_tables(VersionedProfile)
    users = client.model(VersionedProfile)
    await users.create(VersionedProfile(user_id="u1", name="Ada", city="London"))
    projected = users.query(VersionedProfile.user_id.eq("u1")).project(F(read), as_model=True)
    (user,) = await projected.all()
    user = copy.deepcopy(user) if write == "patch" else user
    await users.update(VersionedProfile.user_id.eq("u1"), VersionedProfile.name.set("Grace"))
    user.name = "Joan"
    if write == "update":
        await users.update(user, VersionedProfile.logins.add(1))
    else:
        values = {"logins": 1} if write == "patch" else {}
        await users.patch(user, values, fields=list(values))
    assert (user.name, user.city) == ("Joan", "London")
    if read == "name":
        with pytest.raises(dynamoxy.VersionConflictError, match="was not sent"):
            await users.save(user)
    else:
        await users.save(user)
    now = await users.get_or_raise(VersionedProfile.user_id.eq("u1"), consistent=True)
    assert now.name == ("Grace" if read == "name" else "Joan")
