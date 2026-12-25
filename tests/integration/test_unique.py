"""Unique constraints (guard items) on every backend."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key
from tests.models import Account, User


class Membership(Model, table="memberships"):
    """Unique values in a table with a sort key, and no entity type."""

    org_id: Attr[str] = partition_key()
    user_id: Attr[str] = sort_key()
    email: Attr[str] = field(unique=True)


class Profile(Model, table="profiles"):
    """Optional unique values, one of them a number."""

    profile_id: Attr[str] = partition_key()
    handle: Attr[str | None] = field(default=None, unique=True)
    seat: Attr[Decimal | None] = field(default=None, unique=True)


async def guards(repository: dynamoxy.Repository[Any]) -> list[str]:
    """The partition keys of the guard items in the repository's table."""
    partition = repository.schema.partition_key
    assert partition is not None
    items = await repository.table.scan(consistent=True).all()
    return sorted(item[partition.attribute] for item in items if item[partition.attribute].startswith("_unique#"))


def make_user(user_id: str, email: str, **changes: Any) -> User:
    return User(user_id=user_id, email=email, name=user_id, **changes)


@pytest.fixture
async def users(client: dynamoxy.Client) -> dynamoxy.Repository[User]:
    await client.create_tables(User, Account)
    return client.model(User)


async def test_values_are_unique_across_items(users: dynamoxy.Repository[User]) -> None:
    await users.create(make_user("u1", "ada@example.com"))
    with pytest.raises(dynamoxy.UniqueConstraintError) as caught:
        await users.create(make_user("u2", "ada@example.com"))
    error = caught.value
    assert (error.model, error.field, error.value) == (User, "email", "ada@example.com")
    assert isinstance(error, dynamoxy.ConditionalCheckFailedError)
    assert await users.get(User.user_id.eq("u2")) is None, "nothing of the failed write is stored"


async def test_changing_a_value_frees_the_old_one(users: dynamoxy.Repository[User]) -> None:
    ada = await users.create(make_user("u1", "ada@example.com"))
    created_version = ada.version
    await users.update(ada, User.email.set("ada@new.example.com"))
    assert ada.email == "ada@new.example.com"
    assert ada.version not in (None, created_version)
    await users.create(make_user("u2", "ada@example.com"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.update(ada, User.email.set("ada@example.com"))
    stored = await users.get_or_raise(User.user_id.eq("u1"))
    assert stored.email == "ada@new.example.com"


async def test_save_and_put_maintain_guards(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user("u1", "one@example.com"))
    user.email = "two@example.com"
    await users.save(user)
    await users.create(make_user("u2", "one@example.com"))
    # A put of an instance that was never loaded reads the stored item to find the old value.
    await users.put(make_user("u1", "three@example.com"))
    await users.create(make_user("u3", "two@example.com"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.put(make_user("u1", "one@example.com"))


async def test_delete_frees_the_value(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user("u1", "ada@example.com"))
    await users.delete(user)
    await users.create(make_user("u2", "ada@example.com"))
    assert await users.delete("u1") is None
    deleted = await users.delete("u2")
    assert deleted is not None
    assert deleted.email == "ada@example.com"
    await users.create(make_user("u3", "ada@example.com"))


async def test_guard_items_stay_out_of_scans_and_counts(users: dynamoxy.Repository[User]) -> None:
    for index in range(3):
        await users.create(make_user(f"u{index}", f"u{index}@example.com"))
    assert await users.count() == 3
    assert sorted(user.user_id for user in await users.scan().all()) == ["u0", "u1", "u2"]
    raw = await users.table.scan().all()
    assert len(raw) == 6, "three items and three guard items"


async def test_unique_updates_need_plain_values(users: dynamoxy.Repository[User]) -> None:
    user = await users.create(make_user("u1", "ada@example.com"))
    with pytest.raises(ValueError, match=r"update it with \.set"):
        await users.update(user, User.email.set_if_not_exists("x@example.com"))


async def test_batches_refuse_unique_models(users: dynamoxy.Repository[User]) -> None:
    with pytest.raises(TypeError, match="unique attributes"):
        await users.batch_put([make_user("u1", "a@example.com")])


async def test_pydantic_unique_and_versions(client: dynamoxy.Client, users: dynamoxy.Repository[User]) -> None:
    accounts = client.model(Account)
    account = await accounts.create(Account(account_id="a1", owner="Ada", handle="ada"))
    created_version = account.version
    assert created_version is not None
    assert account.is_loaded
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await accounts.create(Account(account_id="a2", owner="Bob", handle="ada"))
    stale = await accounts.get_or_raise(dynamoxy.attr(Account.account_id).eq("a1"))
    await accounts.update(account, Account.balance.add(10))  # type: ignore[arg-type]
    assert account.balance == 10
    assert account.version not in (None, created_version)
    with pytest.raises(dynamoxy.VersionConflictError):
        await accounts.save(stale)


async def test_partitions_of_unique_models_can_be_queried(client: dynamoxy.Client) -> None:
    await client.create_tables(Membership)
    memberships = client.model(Membership)
    for user_id in ("u1", "u2", "u3"):
        await memberships.create(Membership(org_id="o1", user_id=user_id, email=f"{user_id}@example.com"))
    # DynamoDB refuses filters on the key attributes a query reads: guard items need none here.
    assert [member.user_id for member in await memberships.query(Membership.org_id.eq("o1")).all()] == [
        "u1",
        "u2",
        "u3",
    ]
    assert await memberships.count(Membership.org_id.eq("o1")) == 3
    assert [
        member.user_id
        for member in await memberships.query(Membership.org_id.eq("o1")).where(Membership.user_id > "u1").all()
    ] == [
        "u2",
        "u3",
    ]
    assert (await memberships.query(Membership.org_id.eq("o1")).descending().first()).user_id == "u3"  # type: ignore[union-attr]
    assert await memberships.count() == 3, "scans still leave guard items out"
    assert sorted(member.user_id for member in await memberships.scan().all()) == ["u1", "u2", "u3"]


class Badge(Model, table="badges", entity="Badge"):
    """Unique values of a model with an entity type."""

    badge_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True)


async def test_reads_never_return_guard_items(client: dynamoxy.Client, users: dynamoxy.Repository[User]) -> None:
    # A guard item's key holds no item of the model, as scans see it: reads by key and queries of
    # its partition find nothing there, whether the unique value is taken or not, so that none of
    # them tells whether it is.
    await client.create_tables(Membership, Badge)
    memberships, badges, accounts = client.model(Membership), client.model(Badge), client.model(Account)
    await users.create(make_user("u1", "ada@example.com"))
    await memberships.create(Membership(org_id="o1", user_id="u1", email="ada@example.com"))
    await badges.create(Badge(badge_id="b1", code="gold"))
    await accounts.create(Account(account_id="a1", owner="Ada", handle="ada"))
    [taken] = await guards(users)
    for key in (taken, "_unique#User#email#bob@example.com"):
        assert await users.get(User.user_id.eq(key)) is None
        assert not await users.exists(User.user_id.eq(key))
        with pytest.raises(dynamoxy.ItemNotFoundError, match=r"^User does not exist \(see \.key\)$"):
            await users.get_or_raise(User.user_id.eq(key))
        assert [user.user_id for user in await users.batch_get([User.user_id.eq(key), User.user_id.eq("u1")])] == ["u1"]
        assert await client.transact_get(dynamoxy.Get(User, User.user_id.eq(key))) == (None,)
        assert await users.query(User.user_id.eq(key)).all() == []
        assert not await users.query(User.user_id.eq(key)).exists()
        assert await users.count(User.user_id.eq(key)) == 0
    [membership_guard] = await guards(memberships)
    assert await memberships.get(Membership.org_id.eq(membership_guard), Membership.user_id.eq("_unique")) is None
    with dynamoxy.collect() as collected:
        assert await memberships.query(Membership.org_id.eq(membership_guard)).all() == []
        assert await memberships.count(Membership.org_id.eq(membership_guard)) == 0
    assert collected.calls == 0, "a guard item's partition holds nothing to read"
    [badge_guard] = await guards(badges)
    assert await badges.get(Badge.badge_id.eq(badge_guard)) is None
    assert not await badges.exists(Badge.badge_id.eq(badge_guard))
    assert await badges.query(Badge.badge_id.eq(badge_guard)).count() == 0
    [account_guard] = await guards(accounts)
    assert await accounts.get(dynamoxy.attr(Account.account_id).eq(account_guard)) is None
    assert not await accounts.exists(dynamoxy.attr(Account.account_id).eq(account_guard))
    assert await accounts.query(dynamoxy.attr(Account.account_id).eq(account_guard)).count() == 0


async def test_writes_refuse_keys_of_guard_items(client: dynamoxy.Client, users: dynamoxy.Repository[User]) -> None:
    # A key value comes from a request, and guard items share the table: a write at a guard
    # item's key would replace, change or delete it, and so free a unique value someone holds,
    # or take one before its owner registers. Every write refuses such a key before any request.
    await client.create_tables(Membership)
    memberships = client.model(Membership)
    bob = await users.create(make_user("bob", "bob@example.com"))
    await memberships.create(Membership(org_id="o1", user_id="u1", email="bob@example.com"))
    before = await guards(users) + await guards(memberships)
    assert len(before) == 2
    taken, free = "_unique#User#email#bob@example.com", "_unique#User#email#eve@example.com"
    org_guard = (await guards(memberships))[0]
    with dynamoxy.collect() as collected:
        for key in (taken, free):
            attempts: list[Any] = [
                users.create(make_user(key, "mallory@example.com")),
                users.put(make_user(key, "mallory@example.com")),
                users.save(make_user(key, "mallory@example.com")),
                users.delete(key),
                users.delete(key, condition=User.name == "x"),
                users.update({"user_id": key}, User.name.set("x")),
                users.update({"user_id": key}, User.name.set("x"), upsert=True),
                memberships.delete((org_guard, "_unique")),
                memberships.update({"org_id": org_guard, "user_id": "_unique"}, Membership.email.set("x@example.com")),
                memberships.put(Membership(org_id=org_guard, user_id="_unique", email="x@example.com")),
            ]
            for attempt in attempts:
                with pytest.raises(dynamoxy.ValidationError, match="must not start with '_unique#'") as caught:
                    await attempt
                assert key not in str(caught.value), "the message names the prefix, not the value"
                assert [error.path for error in caught.value.errors] in (["user_id"], ["org_id"])
            with pytest.raises(dynamoxy.ValidationError, match="guard items"):
                async with client.transaction() as tx:
                    tx.delete({"user_id": key}, model=User)
            with pytest.raises(dynamoxy.ValidationError, match="guard items"):
                async with client.transaction() as tx:
                    tx.put(make_user(key, "mallory@example.com"))
            # A condition check would tell whether the value is taken (and return the guard).
            with pytest.raises(dynamoxy.ValidationError, match="guard items"):
                async with client.transaction() as tx:
                    tx.check(User, {"user_id": key}, User.name == "x")
    assert collected.calls == 0
    assert await guards(users) + await guards(memberships) == before
    await users.delete(bob)
    assert await guards(users) == []


async def test_batches_of_other_models_refuse_keys_of_guard_items(client: dynamoxy.Client) -> None:
    # Batches refuse models with unique attributes, but another model of the same table batches.
    table = f"guarded-{uuid.uuid4().hex[:8]}"

    class Member(Model, table=table, entity="Member"):
        member_id: Attr[str] = partition_key()
        email: Attr[str] = field(unique=True)

    class Note(Model, table=table, entity="Note"):
        member_id: Attr[str] = partition_key()
        text: Attr[str] = field(default="")

    await client.create_tables(Member)
    await client.model(Member).create(Member(member_id="m1", email="bob@example.com"))
    notes = client.model(Note)
    key = "_unique#Member#email#bob@example.com"
    with dynamoxy.collect() as collected:
        with pytest.raises(dynamoxy.ValidationError, match="guard items"):
            await notes.batch_delete([key])
        with pytest.raises(dynamoxy.ValidationError, match="guard items"):
            await notes.batch_put([Note(member_id=key)])
        with pytest.raises(dynamoxy.ValidationError, match="guard items"):
            async with client.batch_writer() as batch:
                await batch.delete({"member_id": key}, model=Note)
    assert collected.calls == 0
    assert await guards(client.model(Member)) == [key]


async def test_optional_unique_values_can_be_removed_and_set_again(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    profile = await profiles.create(Profile(profile_id="p1", handle="ada"))
    await profiles.update(profile, Profile.handle.set(None))
    assert profile.handle is None
    await profiles.create(Profile(profile_id="p2", handle="ada"))  # the old value is free
    await profiles.update(profile, Profile.handle.set("lovelace"))
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("countess"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "countess"
    assert await guards(profiles) == ["_unique#Profile#handle#ada", "_unique#Profile#handle#countess"]


async def test_unique_values_stored_as_null_can_be_set(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    # A NULL stored by another writer (or by set(None) of older versions) reads as None.
    await profiles.table.put({"profile_id": "p1", "handle": None, "seat": None})
    profile = await profiles.get_or_raise(Profile.profile_id.eq("p1"))
    assert (profile.handle, profile.seat) == (None, None)
    await profiles.update(profile, Profile.handle.set("ada"))
    await profiles.table.put({"profile_id": "p2", "seat": None})
    other = await profiles.get_or_raise(Profile.profile_id.eq("p2"))
    other.seat = Decimal(7)
    await other.save()
    await profiles.table.put({"profile_id": "p3", "handle": None})
    third = await profiles.get_or_raise(Profile.profile_id.eq("p3"))
    third.handle = "grace"
    await profiles.put(third)
    assert await guards(profiles) == [
        "_unique#Profile#handle#ada",
        "_unique#Profile#handle#grace",
        "_unique#Profile#seat#7",
    ]


async def test_unique_numbers_compare_as_numbers(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.create(Profile(profile_id="p1", seat=Decimal("5.0")))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await profiles.create(Profile(profile_id="p2", seat=Decimal(5)))
    loaded = await profiles.get_or_raise(Profile.profile_id.eq("p1"))
    await profiles.update(loaded, Profile.seat.set(Decimal(6)))
    await profiles.create(Profile(profile_id="p3", seat=Decimal("5.00")))  # the guard of 5 went with the change
    assert await guards(profiles) == ["_unique#Profile#seat#5", "_unique#Profile#seat#6"]


async def test_put_of_an_instance_whose_unique_values_changed_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    stale = await profiles.create(Profile(profile_id="p1", handle="one"))
    other = await profiles.get_or_raise(Profile.profile_id.eq("p1"))
    await profiles.update(other, Profile.handle.set("two"))
    stale.seat = Decimal(1)
    await profiles.put(stale)  # put() replaces what is stored: the guards follow the stored item
    stored = await profiles.get_or_raise(Profile.profile_id.eq("p1"))
    assert (stored.handle, stored.seat) == ("one", Decimal(1))
    await profiles.create(Profile(profile_id="p2", handle="two")), "the value of the other write is free again"
    assert await guards(profiles) == [
        "_unique#Profile#handle#one",
        "_unique#Profile#handle#two",
        "_unique#Profile#seat#1",
    ]


def record_write_hooks(client: dynamoxy.Client) -> list[str]:
    """The update and delete hooks that run for profiles from now on, in order."""
    calls: list[str] = []
    client.hook("before_update", Profile)(lambda profile, context: calls.append("before_update"))
    client.hook("after_update", Profile)(lambda profile, context: calls.append("after_update"))
    client.hook("before_delete", Profile)(lambda profile, context: calls.append("before_delete"))
    client.hook("after_delete", Profile)(lambda profile, context: calls.append("after_delete"))
    return calls


async def test_conditional_deletes_of_missing_items_check_the_condition(client: dynamoxy.Client) -> None:
    await client.create_tables(User, Profile)
    profiles = client.model(Profile)
    # As without unique attributes, the condition applies to the missing item: the delete fails
    # unless it holds for an item that does not exist.
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await profiles.delete("p1", condition=Profile.handle == "ada")
    assert type(caught.value) is dynamoxy.ConditionalCheckFailedError
    assert (caught.value.key, caught.value.item) == (Profile.key(Profile.profile_id.eq("p1")), None)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await client.model(User).delete(User.key(User.user_id.eq("u1")), condition=User.name == "Ada")
    assert type(caught.value) is dynamoxy.ConditionalCheckFailedError, "not a version conflict"
    assert await profiles.delete("p1", condition=Profile.handle.not_exists()) is None
    assert await profiles.table.scan(consistent=True).all() == []


async def test_conditional_deletes_of_missing_items_guard_transactions(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile, condition=Profile.handle == "ada")
            tx.create(Profile(profile_id="p2", handle="bo"))
    reasons = dynamoxy.cancellation_reasons(caught.value)
    assert [(reason.operation, reason.code) for reason in reasons] == [
        ("delete Profile", "ConditionalCheckFailed"),
        ("create Profile", "None"),
        ("create Profile", "None"),
    ]
    assert type(reasons[0].error) is dynamoxy.ConditionalCheckFailedError
    assert await profiles.get(Profile.profile_id.eq("p2")) is None, "the rest of the transaction was not applied"
    async with client.transaction() as tx:
        tx.delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile, condition=Profile.handle.not_exists())
        tx.create(Profile(profile_id="p2", handle="bo"))
    assert await profiles.get(Profile.profile_id.eq("p2")) is not None
    with dynamoxy.collect() as collected:
        await client.transaction().delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile).commit()
    # Nothing to delete: the transaction still requires that nothing is stored when it commits.
    assert collected.by_operation() == {"GetItem": 1, "TransactWriteItems": 1}


async def test_conditional_deletes_read_again_when_the_item_is_stored_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)

    async def store_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            remove()
            await profiles.create(Profile(profile_id="p1", handle="ada"))
        return response

    remove = client.use(store_after_the_read)
    # The read finds no item, and the delete requires that there still is none: it fails, and is
    # planned again from the item stored meanwhile, so the item and its guard go together.
    deleted = await profiles.delete("p1", condition=Profile.handle == "ada")
    assert deleted is not None
    assert deleted.handle == "ada"
    assert await profiles.table.scan(consistent=True).all() == []
    # A transaction cannot plan again: it is canceled, and the item keeps its guard.
    remove = client.use(store_after_the_read)
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        await (
            client.transaction()
            .delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile, condition=Profile.handle == "ada")
            .commit()
        )
    (error,) = caught.value.errors
    assert type(error) is dynamoxy.ConditionalCheckFailedError
    assert "another writer stored the item after it was read: retry" in str(error)
    assert await guards(profiles) == ["_unique#Profile#handle#ada"]
    assert await profiles.delete("p1", condition=Profile.handle == "ada") is not None


async def test_deletes_of_instances_deleted_meanwhile_return_none(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    calls = record_write_hooks(client)
    # As without unique attributes: nothing is deleted, and the instance is no longer loaded.
    for profile_id, handle in (("p1", "ada"), ("p2", None)):
        stale = await profiles.create(Profile(profile_id=profile_id, handle=handle))
        await profiles.delete(profile_id)
        assert await profiles.delete(stale) is None
        assert not stale.is_loaded
    assert calls == ["before_delete", "after_delete"] * 2, "hooks of instances only, once per delete"
    assert await profiles.delete(Profile(profile_id="p3")) is None
    assert calls[4:] == ["before_delete", "after_delete"]
    assert await profiles.table.scan(consistent=True).all() == []


async def test_deletes_of_instances_whose_unique_values_changed_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    stale = await profiles.create(Profile(profile_id="p1", handle="one"))
    unset = await profiles.create(Profile(profile_id="p2"))
    await profiles.update(
        Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"), Profile.seat.set(Decimal(1))
    )
    await profiles.update(Profile.key(Profile.profile_id.eq("p2")), Profile.handle.set("three"))
    calls = record_write_hooks(client)
    with dynamoxy.collect() as collected:
        deleted = await profiles.delete(stale)  # reads the stored item, and deletes it with its guards
    assert deleted is not None
    assert (deleted.handle, deleted.seat) == ("two", Decimal(1))
    assert collected.by_operation() == {"TransactWriteItems": 2, "GetItem": 1}
    assert calls == ["before_delete", "after_delete"]
    assert not stale.is_loaded
    deleted = await profiles.delete(unset)  # a delete without guards, which another writer added
    assert deleted is not None
    assert deleted.handle == "three"
    assert await profiles.table.scan(consistent=True).all() == []


async def test_updates_of_instances_whose_unique_values_changed_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    stale = await profiles.create(Profile(profile_id="p1", handle="one"))
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"))
    calls = record_write_hooks(client)
    await profiles.update(stale, Profile.handle.set("three"))  # reads the stored item, and moves its guard
    assert stale.handle == "three"
    assert calls == ["before_update", "after_update"]
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "three"
    assert await guards(profiles) == ["_unique#Profile#handle#three"]
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.remove())
    await stale.update(Profile.seat.set(Decimal(2)), Profile.handle.set("four"))
    assert await guards(profiles) == ["_unique#Profile#handle#four", "_unique#Profile#seat#2"]
    await profiles.delete("p1")
    with pytest.raises(dynamoxy.ItemNotFoundError):
        await profiles.update(stale, Profile.handle.set("five"))
    assert await profiles.table.scan(consistent=True).all() == []


async def test_upserts_of_instances_whose_unique_values_changed_meanwhile_say_so(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    stale = await profiles.create(Profile(profile_id="p1", handle="one", seat=Decimal(1)))
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"))
    # Not written again: had another writer deleted the item, the upsert would create it without
    # the seat, which its actions do not set.
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match=r"loaded: refresh\(\) it and retry") as caught:
        await profiles.update(stale, Profile.handle.set("three"), upsert=True)
    assert type(caught.value) is dynamoxy.ConditionalCheckFailedError
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "two"
    await stale.refresh()
    await profiles.update(stale, Profile.handle.set("three"), upsert=True)
    assert await guards(profiles) == ["_unique#Profile#handle#three", "_unique#Profile#seat#1"]


async def test_transactions_explain_stale_unique_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    stale = await profiles.create(Profile(profile_id="p1", handle="one"))
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"))
    # A transaction cannot read the item again: it is canceled, and says why.
    for transaction in (
        client.transaction().delete(stale),
        client.transaction().update(stale, Profile.handle.set("three")),
    ):
        with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
            await transaction.commit()
        (error,) = caught.value.errors
        assert type(error) is dynamoxy.ConditionalCheckFailedError
        assert "may have changed since the instance was loaded: refresh() it and retry" in str(error)
    await stale.refresh()
    async with client.transaction() as tx:
        tx.delete(stale)
    assert await profiles.table.scan(consistent=True).all() == []


async def test_upserts_read_again_when_the_item_is_created_meanwhile(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)

    async def create_after_the_read(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            remove()
            await profiles.create(Profile(profile_id="p1", handle="ada"))
        return response

    remove = client.use(create_after_the_read)
    # The read finds no item, and the upsert requires that there still is none: it fails, and is
    # planned again from the item created meanwhile, whose guard it then frees.
    updated = await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("bob"), upsert=True)
    assert updated is not None
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "bob"
    assert await guards(profiles) == ["_unique#Profile#handle#bob"]
    await profiles.create(Profile(profile_id="p2", handle="ada"))  # free again
    # A transaction cannot plan again: it is canceled, and the other writer's item stays.
    await profiles.delete("p1")
    await profiles.delete("p2")
    remove = client.use(create_after_the_read)
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        await (
            client.transaction()
            .update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("cy"), upsert=True)
            .commit()
        )
    (error,) = caught.value.errors
    assert type(error) is dynamoxy.ConditionalCheckFailedError
    assert "another writer stored the item after it was read: retry" in str(error)
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "ada"
    assert await guards(profiles) == ["_unique#Profile#handle#ada"]


class Place(Model, table="places"):
    """A unique float."""

    place_id: Attr[str] = partition_key()
    latitude: Attr[float | None] = field(default=None, unique=True)
    name: Attr[str] = field(default="")


async def test_unique_floats_can_be_written_back(client: dynamoxy.Client) -> None:
    await client.create_tables(Place)
    places = client.model(Place)
    await places.create(Place(place_id="p1", latitude=0.1))
    loaded = await places.get_or_raise(Place.place_id.eq("p1"))
    loaded.name = "Null Island"
    await places.save(loaded)
    await places.put(loaded)
    await places.update(loaded, Place.latitude.set(0.1))
    assert await guards(places) == ["_unique#Place#latitude#0.1"]
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await places.create(Place(place_id="p2", latitude=0.1))
    await places.update(loaded, Place.latitude.set(0.2))
    assert await guards(places) == ["_unique#Place#latitude#0.2"]


class TaggedSet(Model, table="tagged"):
    tagged_id: Attr[str] = partition_key()
    tags: Attr[set[str]] = field(unique=True)


class TaggedList(Model, table="tagged"):
    tagged_id: Attr[str] = partition_key()
    tags: Attr[list[str]] = field(unique=True)


class TaggedMap(Model, table="tagged"):
    tagged_id: Attr[str] = partition_key()
    tags: Attr[dict[str, int] | None] = field(default=None, unique=True)


@pytest.mark.parametrize("model", [TaggedSet, TaggedList, TaggedMap])
def test_collections_cannot_be_unique(model: type[Model]) -> None:
    with pytest.raises(TypeError, match=r"\.tags: only strings, numbers, binary values and booleans can be unique"):
        dynamoxy.schema_of(model)


class Labelled(Model, table="labelled"):
    labelled_id: Attr[str] = partition_key()
    label: Attr[Any] = field(default=None, unique=True)


async def test_collection_values_of_any_fields_cannot_be_unique(client: dynamoxy.Client) -> None:
    await client.create_tables(Labelled)
    labelled = client.model(Labelled)
    for value in ({"a", "b"}, ["a"], {"a": 1}):
        with pytest.raises(ValueError, match=r"Labelled\.label is unique: only strings, numbers"):
            await labelled.create(Labelled(labelled_id="l1", label=value))
    assert await labelled.table.scan(consistent=True).all() == [], "refused before any write"
    await labelled.create(Labelled(labelled_id="l1", label="a"))
    assert await guards(labelled) == ["_unique#Labelled#label#a"]


class Legacy(Model, table="legacy"):
    """A model whose email became unique after items were stored (the version before ``Current``)."""

    user_id: Attr[str] = partition_key()
    email: Attr[str]


class Current(Model, table="legacy"):
    """The next version of ``Legacy``: email is unique."""

    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)


async def test_writes_keep_the_guards_of_other_items(client: dynamoxy.Client) -> None:
    await client.create_tables(Legacy)
    await client.model(Legacy).create(Legacy(user_id="u1", email="ada@example.com"))  # stored without a guard
    users = client.model(Current)
    await users.create(Current(user_id="u2", email="ada@example.com"))  # u2 owns the guard
    u1 = await users.get_or_raise(Current.user_id.eq("u1"))
    attempts = [
        lambda: users.delete(u1),
        lambda: users.delete("u1"),
        lambda: users.update(u1, Current.email.set("ada@new.example.com")),
        lambda: users.update(Current.key(Current.user_id.eq("u1")), Current.email.set("ada@new.example.com")),
        lambda: users.put(Current(user_id="u1", email="ada@new.example.com")),
    ]
    for attempt in attempts:
        with pytest.raises(
            dynamoxy.UniqueConstraintError, match=r"belongs to another item.*change or delete the owner first"
        ) as caught:
            await attempt()
        error = caught.value
        assert (error.model, error.field, error.value) == (Current, "email", "ada@example.com")
        assert error.item is not None
        assert error.item["_owner"] == {"user_id": "u2"}
    u1.email = "ada@new.example.com"
    with pytest.raises(dynamoxy.UniqueConstraintError, match="belongs to another item"):
        await users.save(u1)
    with pytest.raises(dynamoxy.TransactionCanceledError) as canceled:
        await client.transaction().delete(await users.get_or_raise(Current.user_id.eq("u1"))).commit()
    (error,) = canceled.value.errors
    assert isinstance(error, dynamoxy.UniqueConstraintError)
    assert "belongs to another item" in str(error)
    # Nothing changed: both items and u2's guard are stored.
    assert (await users.get_or_raise(Current.user_id.eq("u1"))).email == "ada@example.com"
    assert await guards(users) == ["_unique#Current#email#ada@example.com"]
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(Current(user_id="u3", email="ada@example.com"))
    # The owner frees its guard, and then u1's writes need none.
    await users.delete("u2")
    await users.update(Current.key(Current.user_id.eq("u1")), Current.email.set("ada@new.example.com"))
    assert await guards(users) == ["_unique#Current#email#ada@new.example.com"]
    await users.delete("u1")
    assert await users.table.scan(consistent=True).all() == []


async def test_guard_owners_compare_the_whole_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Membership)
    memberships = client.model(Membership)
    await memberships.create(Membership(org_id="o1", user_id="u1", email="ada@example.com"))
    # Another membership of the same partition holds the same value without a guard (a raw write).
    await memberships.table.put({"org_id": "o1", "user_id": "u2", "email": "ada@example.com"})
    with pytest.raises(dynamoxy.UniqueConstraintError, match="belongs to another item"):
        await memberships.delete(("o1", "u2"))
    assert await guards(memberships) == ["_unique#Membership#email#ada@example.com"]
    await memberships.delete(("o1", "u1"))
    assert await guards(memberships) == []
    await memberships.delete(("o1", "u2"))
    assert await memberships.table.scan(consistent=True).all() == []


async def test_guards_of_items_that_are_gone_say_how_to_free_the_value(client: dynamoxy.Client) -> None:
    await client.create_tables(Legacy)
    await client.model(Legacy).create(Legacy(user_id="u1", email="ada@example.com"))
    users = client.model(Current)
    await users.create(Current(user_id="u2", email="ada@example.com"))
    await users.table.delete({"user_id": "u2"})  # by another tool (or TTL): its guard stays
    with pytest.raises(
        dynamoxy.UniqueConstraintError, match=r"skip_duplicates=True\) deletes the stale guard"
    ) as caught:
        await users.delete("u1")
    guard = caught.value.item
    assert guard is not None
    await users.table.delete({"user_id": guard["user_id"]})  # the stale guard
    assert await users.delete("u1") is not None
    assert await users.table.scan(consistent=True).all() == []


def write_after_the_first_read(client: dynamoxy.Client, write: Any) -> None:
    """Run another writer's write right after the next GetItem, once."""

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == "GetItem":
            remove()
            await write()
        return response

    remove = client.use(middleware)


async def test_puts_plan_again_when_the_item_is_written_after_the_read(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    # The read finds no item, another writer creates it with a guard, and the put, which only
    # required that the item was still missing, is planned again: it frees the other value.
    write_after_the_first_read(client, lambda: profiles.create(Profile(profile_id="p1", handle="one")))
    await profiles.put(Profile(profile_id="p1", handle="two"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "two"
    assert await guards(profiles) == ["_unique#Profile#handle#two"]
    # The read finds the item, another writer changes its unique value: the guards follow.
    write_after_the_first_read(
        client, lambda: profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("three"))
    )
    await profiles.put(Profile(profile_id="p1", handle="four"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "four"
    assert await guards(profiles) == ["_unique#Profile#handle#four"]


async def test_writes_by_key_plan_again_when_unique_values_change_after_the_read(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.create(Profile(profile_id="p1", handle="one"))
    write_after_the_first_read(
        client, lambda: profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"))
    )
    await profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("three"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "three"
    assert await guards(profiles) == ["_unique#Profile#handle#three"]
    write_after_the_first_read(
        client, lambda: profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.seat.set(Decimal(1)))
    )
    deleted = await profiles.delete("p1")
    assert deleted is not None
    assert (deleted.handle, deleted.seat) == ("three", Decimal(1))
    assert await profiles.table.scan(consistent=True).all() == [], "the item went with all its guards"


async def test_transactions_refuse_two_operations_on_one_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.create(Profile(profile_id="p1", handle="one"))
    with dynamoxy.collect() as collected:
        guard_twice = r"guard item of a value of Profile\.handle twice \(step 1 \(create Profile\) and step 2 \(create"
        with pytest.raises(dynamoxy.ValidationError, match=guard_twice):
            await (
                client.transaction()
                .create(Profile(profile_id="p2", handle="two"))
                .create(Profile(profile_id="p3", handle="two"))
                .commit()
            )
        with pytest.raises(dynamoxy.ValidationError, match=r"one Profile item twice"):
            await (
                client.transaction()
                .update(Profile.key(Profile.profile_id.eq("p1")), Profile.seat.set(Decimal(1)))
                .delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile)
                .commit()
            )
        # Freeing a value and taking it in the same transaction writes its guard item twice too.
        with pytest.raises(dynamoxy.ValidationError, match=r"guard item of a value of Profile\.handle twice"):
            await (
                client.transaction()
                .update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("three"))
                .create(Profile(profile_id="p2", handle="one"))
                .commit()
            )
    assert "TransactWriteItems" not in collected.by_operation(), "refused before the commit"
    assert await guards(profiles) == ["_unique#Profile#handle#one"]


async def test_transaction_deletes_of_missing_items_fail_when_the_item_is_created_meanwhile(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    # The read finds no item: the transaction still requires that there is none when it commits,
    # so it cannot commit after another writer created the item.
    write_after_the_first_read(client, lambda: profiles.create(Profile(profile_id="p1", handle="one")))
    with pytest.raises(dynamoxy.TransactionCanceledError):  # noqa: PT012 - the block commits
        async with client.transaction() as tx:
            tx.delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile)
            tx.create(Profile(profile_id="p2", handle="two"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "one"
    assert await profiles.get(Profile.profile_id.eq("p2")) is None, "the rest of the transaction was not applied"
    assert await guards(profiles) == ["_unique#Profile#handle#one"]


async def test_transactions_delete_missing_items_and_create_them(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    # The delete finds no item: the create, which requires that none is stored, checks it alone.
    async with client.transaction() as tx:
        tx.delete(Profile.key(Profile.profile_id.eq("p1")), model=Profile)
        tx.create(Profile(profile_id="p1", handle="one"))
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "one"
    assert await guards(profiles) == ["_unique#Profile#handle#one"]
    # Two deletes of a missing key: one check that it is still missing.
    with dynamoxy.collect() as collected:
        await (
            client.transaction()
            .delete(Profile.key(Profile.profile_id.eq("p2")), model=Profile)
            .delete(Profile.key(Profile.profile_id.eq("p2")), model=Profile)
            .commit()
        )
    assert collected.by_operation()["TransactWriteItems"] == 1


async def test_transactions_explain_unique_values_changed_after_the_read(client: dynamoxy.Client) -> None:
    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.create(Profile(profile_id="p1", handle="one"))
    write_after_the_first_read(
        client, lambda: profiles.update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("two"))
    )
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        await (
            client.transaction().update(Profile.key(Profile.profile_id.eq("p1")), Profile.handle.set("three")).commit()
        )
    error = next(error for error in caught.value.errors if error is not None)
    assert type(error) is dynamoxy.ConditionalCheckFailedError
    assert "another writer changed the item's unique values after it was read: retry" in str(error)
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"))).handle == "two"


class TenantUser(Model, table="tenant_users"):
    """A value unique per tenant: a templated (derived) field marked unique."""

    tenant_id: Attr[str] = partition_key()
    user_id: Attr[str] = sort_key()
    email: Attr[str]
    email_key: Attr[str] = field(template="EMAIL#{tenant_id}#{email}", unique=True)


async def test_updates_of_fields_a_unique_template_reads_move_its_guard(client: dynamoxy.Client) -> None:
    await client.create_tables(TenantUser)
    users = client.model(TenantUser)
    ada = await users.create(TenantUser(tenant_id="t1", user_id="u1", email="ada@example.com"))
    await users.create(TenantUser(tenant_id="t2", user_id="u1", email="ada@example.com"))  # another tenant
    await users.update(ada, TenantUser.email.set("ada@lovelace.org"))
    assert ada.email_key == "EMAIL#t1#ada@lovelace.org"
    assert (await users.verify_unique()).ok
    # The old value is free, the new one taken: by instance, by key and in transactions.
    await users.create(TenantUser(tenant_id="t1", user_id="u2", email="ada@example.com"))
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(TenantUser(tenant_id="t1", user_id="u3", email="ada@lovelace.org"))
    await users.update(
        TenantUser.key(TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq("u1")),
        TenantUser.email.set("countess@example.com"),
    )
    assert (await users.verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.update(
            TenantUser.key(TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq("u2")),
            TenantUser.email.set("countess@example.com"),
        )
    async with client.transaction() as tx:
        tx.update(
            TenantUser.key(TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq("u1")),
            TenantUser.email.set("ada@lovelace.org"),
            model=TenantUser,
        )
    assert (await users.verify_unique()).ok
    await users.create(TenantUser(tenant_id="t1", user_id="u4", email="countess@example.com"))
    await users.delete(TenantUser.key(TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq("u1")))
    assert (await users.verify_unique()).ok
    await users.create(TenantUser(tenant_id="t1", user_id="u5", email="ada@lovelace.org"))
    assert (await users.verify_unique()).ok


class Paired(Model, table="paired"):
    """Two unique values, a required field without one, and no version."""

    person_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    handle: Attr[str | None] = field(default=None, unique=True)
    name: Attr[str] = field()
    visits: Attr[int] = field(default=0)


ANY_VISITS = Paired.visits.not_exists() | (Paired.visits >= 0)


@pytest.mark.parametrize(
    ("actions", "options"),
    [
        ([Paired.visits.add(1)], {}),
        ([Paired.visits.add(1)], {"condition": ANY_VISITS}),
        ([Paired.visits.add(1)], {"token": True}),
        ([Paired.email.set("c")], {}),
        ([Paired.email.set("c")], {"condition": ANY_VISITS}),
        ([Paired.email.set("c")], {"condition": ANY_VISITS, "token": True}),
    ],
)
async def test_an_upsert_of_a_loaded_instance_creates_no_item_without_its_unique_values(
    client: dynamoxy.Client, actions: list[Any], options: dict[str, Any]
) -> None:
    """Another writer deleted the item: one without ``email`` does not load, one without ``handle`` lost it (#441)."""
    await client.create_tables(Paired)
    people = client.model(Paired)
    person = await people.create(Paired(person_id="p1", email="a", handle="h", name="Ada"))
    if "token" in options:
        options = {**options, "token": uuid.uuid4().hex}
    # While the item is there, the upsert is an update that leaves the other values alone.
    await people.update(person, *actions, upsert=True, **options)
    assert (person.handle, person.name) == ("h", "Ada")
    await people.delete(Paired.person_id.eq("p1"))
    if "token" in options:
        options = {**options, "token": uuid.uuid4().hex}
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="the item was deleted since") as caught:
        await people.update(person, *actions, upsert=True, **options)
    assert caught.value.item is None
    assert caught.value.key == {"person_id": "p1"}
    assert await people.table.scan(consistent=True).all() == [], "nothing was stored"
    # What the error says to do stores the whole item, with its guards.
    await people.create(person)
    assert (await people.get_or_raise(Paired.person_id.eq("p1"), consistent=True)).handle == "h"
    assert (await people.verify_unique()).ok


async def test_an_upsert_in_a_transaction_creates_no_item_without_its_unique_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Paired)
    people = client.model(Paired)
    person = await people.create(Paired(person_id="p1", email="a", name="Ada"))
    await people.delete(Paired.person_id.eq("p1"))
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        async with client.transaction() as tx:
            tx.update(person, Paired.visits.add(1), upsert=True)
    assert "the item was deleted since the instance was loaded" in str(caught.value.errors[0])
    assert await people.table.scan(consistent=True).all() == []


async def test_upserts_of_instances_still_create_items_that_are_whole(client: dynamoxy.Client) -> None:
    await client.create_tables(Paired, Profile)
    # Not loaded: the actions set every unique value, and the instance gives the required field.
    people, profiles = client.model(Paired), client.model(Profile)
    new = Paired(person_id="p1", email="x", name="Ada")
    assert (await people.update(new, Paired.email.set("a"), upsert=True)).name == "Ada"
    # Loaded, and it holds no unique value that the created item would miss.
    profile = await profiles.create(Profile(profile_id="p1"))
    await profiles.delete(Profile.profile_id.eq("p1"))
    await profiles.update(profile, Profile.handle.remove(), upsert=True)
    assert (await profiles.get_or_raise(Profile.profile_id.eq("p1"), consistent=True)).handle is None
    assert (await people.verify_unique()).ok
    assert (await profiles.verify_unique()).ok


class Room(Model, table="rooms"):
    """A unique derived attribute, which an update may leave untouched."""

    room_id: Attr[str] = partition_key()
    floor: Attr[str] = field(default="1")
    name: Attr[str]
    bookings: Attr[int] = field(default=0)
    place: Attr[str] = field(template="{floor}#{name}", unique=True)


async def test_an_upsert_that_creates_an_item_writes_the_guards_of_its_derived_values(client: dynamoxy.Client) -> None:
    await client.create_tables(Room)
    rooms = client.model(Room)
    await rooms.update(Room(room_id="r1", name="Ada"), Room.bookings.add(1), upsert=True)
    assert (await rooms.verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await rooms.update(Room(room_id="r2", name="Ada"), Room.bookings.add(1), upsert=True)
    # Of an item that is there, the stored values count, not those of the instance.
    again = await rooms.update(Room(room_id="r1", name="Bo"), Room.bookings.add(1), upsert=True)
    assert (again.name, again.place, again.bookings) == ("Ada", "1#Ada", 2)
    assert (await rooms.verify_unique()).ok
    # The upsert of a loaded instance leaves the value to the item, which has to be there.
    await rooms.delete(Room.room_id.eq("r1"))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="the item was deleted since"):
        await rooms.update(again, Room.bookings.add(1), upsert=True)
    assert await rooms.table.scan(consistent=True).all() == []


@pytest.mark.parametrize("by_field_values", [False, True])
async def test_an_upsert_by_key_guards_a_derived_value_made_from_the_key(
    client: dynamoxy.Client, by_field_values: bool
) -> None:
    await client.create_tables(TenantUser)
    users = client.model(TenantUser)

    async def upsert(user_id: str, *actions: Any) -> TenantUser:
        key = (TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq(user_id))
        target = key if by_field_values else TenantUser.key(*key)
        return await users.update(target, *actions, upsert=True)

    assert (await upsert("u1", TenantUser.email.set("a@x"))).email_key == "EMAIL#t1#a@x"
    assert len(await guards(users)) == 1
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await upsert("u2", TenantUser.email.set_if_not_exists("a@x"))
    assert (await upsert("u1", TenantUser.email.set("b@x"))).email_key == "EMAIL#t1#b@x"
    assert len(await guards(users)) == 1
    assert (await users.verify_unique()).ok


class Seat(Model, table="seats"):
    """A key field stored under another name, in a unique template."""

    seat_id: Attr[str] = partition_key(attribute_name="pk")
    holder: Attr[str]
    place: Attr[str] = field(template="{seat_id}#{holder}", unique=True)


@pytest.mark.parametrize("target", ["instance", "values", "dict", "stored key"])
async def test_an_upsert_guards_a_derived_value_made_from_the_key_for_every_target(
    client: dynamoxy.Client, target: str
) -> None:
    await client.create_tables(Seat, TenantUser)
    seats, users = client.model(Seat), client.model(TenantUser)
    seat: Any = {
        "instance": Seat(seat_id="s1", holder="x"),
        "values": Seat.seat_id.eq("s1"),
        "dict": {"seat_id": "s1"},
        "stored key": {"pk": "s1"},
    }[target]
    # Computed by DynamoDB, not set outright.
    assert (await seats.update(seat, Seat.holder.set_if_not_exists("Ada"), upsert=True)).place == "s1#Ada"
    user: Any = {
        "instance": TenantUser(tenant_id="t1", user_id="u1", email="x"),
        "values": (TenantUser.tenant_id.eq("t1"), TenantUser.user_id.eq("u1")),
    }.get(target, {"tenant_id": "t1", "user_id": "u1"})
    created = await users.update(user, TenantUser.email.set_if_not_exists("a@x"), upsert=True)
    assert created.email_key == "EMAIL#t1#a@x"
    assert (len(await guards(seats)), len(await guards(users))) == (1, 1)
    assert (await seats.verify_unique()).ok
    assert (await users.verify_unique()).ok


@pytest.mark.parametrize("deleted", [False, True])
async def test_an_upsert_adds_no_derived_value_without_its_guard_to_an_older_item(
    client: dynamoxy.Client, deleted: bool
) -> None:
    """The item was stored before the model had the unique derived field."""
    await client.create_tables(Room)
    rooms = client.model(Room)
    await rooms.table.put({"room_id": "r1", "floor": "1", "name": "Ada"})
    room = await rooms.get_or_raise(Room.room_id.eq("r1"), consistent=True)
    if deleted:
        await rooms.table.delete({"room_id": "r1"})
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="the item was deleted since"):
            await rooms.update(room, Room.bookings.add(1), upsert=True)
        assert await rooms.table.scan(consistent=True).all() == []
    else:
        await rooms.update(room, Room.bookings.add(1), upsert=True)
        assert room.bookings == 1
        (item,) = await rooms.table.scan(consistent=True).all()
        assert "place" not in item
        await rooms.save(room)
        assert len(await guards(rooms)) == 1
    assert (await rooms.verify_unique()).ok
