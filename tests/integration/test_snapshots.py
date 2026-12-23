"""Snapshots of the in-memory store: a store seeded once, for each test to start from.

Only the in-memory backend has a store, so these tests do not run on the emulator. The backend's
own tests (backend/memory/tests.rs) compare every setting; these cover clients, models and calls
in flight.
"""

from __future__ import annotations

import asyncio
import copy
import threading
from datetime import UTC, datetime

import pytest

import dynamoxy
from dynamoxy import testing
from tests.models import User

AT = datetime(2030, 1, 1, tzinfo=UTC)


def user(name: str) -> User:
    return User(user_id=name, email=f"{name}@example.com", name=name)


async def test_each_client_of_a_snapshot_starts_from_the_same_data() -> None:
    async with testing.memory_client(tables=(User,), table_prefix="t-") as client:
        await client.model(User).create(user("ada"))
        seeded = testing.snapshot(client)
        await client.model(User).create(user("late"))
    for _ in range(2):
        async with testing.memory_client(store=testing.snapshot(seeded), table_prefix="t-") as client:
            users = client.model(User)
            assert [found.name for found in await users.scan().all()] == ["ada"]
            with pytest.raises(dynamoxy.UniqueConstraintError):  # the guard items are there too
                await users.create(User(user_id="other", email="ada@example.com", name="Other"))
            await users.delete(User.user_id.eq("ada"))
            await users.create(user("bob"))


async def test_restoring_keeps_the_clients_of_the_store_working() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        ada = await users.create(user("ada"))
        seeded = testing.snapshot(client)
        async with testing.memory_client(store=client.store) as other:
            await client.delete_tables(User)
            testing.set_time(client, AT)
            testing.restore(client, seeded)
            for each in (client, other):
                assert not testing.pending_faults(each)
                assert testing.store_time(each) < AT
                found = await each.model(User).get(User.user_id.eq("ada"))
                assert found is not None
                assert found.version == ada.version
        # An instance saved after the snapshot holds a version that the store no longer has.
        ada.name = "Ada L."
        await users.save(ada)
        testing.restore(client, seeded)
        ada.name = "Ada Lovelace"
        with pytest.raises(dynamoxy.VersionConflictError):
            await users.save(ada)
        await ada.refresh()
        ada.name = "Ada Lovelace"
        await users.save(ada)


async def test_restoring_drops_pending_faults_and_tokens() -> None:
    async with testing.memory_client(tables=(User,), retry=dynamoxy.RetryPolicy.none()) as client:
        users = client.model(User)
        async with client.transaction(token="seed") as tx:
            tx.create(user("ada"))
        fault = testing.inject_fault(client, error="internal", times=None)
        seeded = testing.snapshot(client)
        assert fault.pending
        assert testing.pending_faults(seeded) == []
        testing.restore(client, seeded)
        assert not fault.pending
        assert not fault.cancel()
        # The token is free for another request.
        async with client.transaction(token="seed") as tx:
            tx.create(user("bob"))
        assert await users.scan().count() == 2


async def test_snapshots_keep_a_set_clock() -> None:
    store = dynamoxy.MemoryStore()
    testing.set_time(store, AT)
    seeded = testing.snapshot(store)
    testing.set_time(store, None)
    assert testing.store_time(seeded) == AT
    testing.restore(store, seeded)
    assert testing.store_time(store) == AT


@pytest.mark.parametrize("copied", [copy.copy, copy.deepcopy, testing.snapshot, dynamoxy.MemoryStore.snapshot])
def test_copies_of_a_store_are_snapshots(copied: object) -> None:
    assert callable(copied)
    store = dynamoxy.MemoryStore()
    testing.create_tables(store, User)
    other = copied(store)
    assert isinstance(other, dynamoxy.MemoryStore)
    store.reset()
    testing.create_tables(store, User)
    with pytest.raises(dynamoxy.ResourceInUseError):
        testing.create_tables(other, User)


async def test_a_waiting_call_is_applied_to_the_restored_state() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        seeded = testing.snapshot(client)
        await users.create(user("ada"))
        latency = testing.inject_fault(client, operation="Scan", latency=0.05)
        waiting = asyncio.create_task(users.scan().all())
        while latency.pending:  # noqa: ASYNC110 - the scan has not started to wait
            await asyncio.sleep(0)
        testing.restore(client, seeded)
        assert await waiting == []


async def test_restoring_in_a_thread_while_calls_run() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        seeds = []
        for name in ("ada", "bob"):
            testing.clear(client)
            await users.create(user(name))  # the item and its guard item: both or neither
            seeds.append(testing.snapshot(client))
        done = threading.Event()

        def restore() -> None:
            for turn in range(400):
                testing.restore(client, seeds[turn % 2])
            done.set()

        thread = threading.Thread(target=restore)
        thread.start()
        try:
            while not done.is_set():
                items = await client.table("users").scan().all()
                assert len(items) == 2, "the item and the guard item of one state"
                assert len({str(item).count("ada@") > 0 for item in items}) == 1
        finally:
            thread.join(timeout=30)
        assert not thread.is_alive()


def test_snapshots_need_an_in_memory_store() -> None:
    client = dynamoxy.Client(region="us-east-1")
    with pytest.raises(TypeError, match="in-memory client"):
        testing.snapshot(client)
    with pytest.raises(TypeError, match="in-memory client"):
        testing.restore(client, dynamoxy.MemoryStore())
