"""The in-memory store's clock: one clock for the backend's times and the models' timestamps.

Only the in-memory backend has a clock tests can set, so these tests do not run on the emulator.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

import dynamoxy
from dynamoxy import testing
from tests.models import Event, User

AT = datetime(2030, 1, 1, tzinfo=UTC)


async def test_models_take_their_timestamps_from_a_set_clock() -> None:
    async with testing.memory_client(tables=(User,)) as client:
        users = client.model(User)
        testing.set_time(client, AT)
        assert testing.store_time(client) == AT
        user = await users.create(User(user_id="u1", email="u1@example.com", name="Ada"))
        assert user.created_at == AT
        testing.advance_time(client, timedelta(hours=1))
        user.name = "Ada L."
        await users.save(user)
        assert user.updated_at == AT + timedelta(hours=1)
        assert user.created_at == AT
        testing.advance_time(client, timedelta(hours=1))
        updated = await users.update(User.key(User.user_id.eq("u1")), User.visits.add(1))
        assert updated.updated_at == AT + timedelta(hours=2)
        # clear() returns the next test sharing the store to the system clock.
        assert client.store is not None
        client.store.clear()
        assert not client.store.time_controlled
        testing.set_time(client, AT)
        testing.set_time(client, None)
        assert abs(testing.store_time(client) - datetime.now(UTC)) < timedelta(seconds=5)


async def test_purge_expired_reads_the_set_clock() -> None:
    async with testing.memory_client(tables=(Event,)) as client:
        events = client.model(Event)
        testing.set_time(client, AT)
        await events.put(Event(stream="s", seq=1, kind="k", expires_at=AT + timedelta(days=30)))
        assert testing.purge_expired(client) == 0
        testing.advance_time(client, timedelta(days=30))
        assert testing.purge_expired(client) == 1


async def test_purge_expired_follows_pythons_clock_unless_the_store_clock_is_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # time-machine and freezegun patch time.time(): what the default of `at` reads.
    async with testing.memory_client(tables=(Event,)) as client:
        events = client.model(Event)
        await events.put(Event(stream="s", seq=1, kind="k", expires_at=AT))
        assert testing.purge_expired(client) == 0, "not expired by the system clock"
        monkeypatch.setattr(testing.time, "time", lambda: AT.timestamp())
        assert testing.purge_expired(client) == 1


async def test_transaction_tokens_last_ten_minutes_of_the_store_clock() -> None:
    async with testing.memory_client() as client:
        await client.table("counters").create(partition_key=("pk", "S"))
        await client.table("counters").put({"pk": "c", "hits": 0})
        statement = [('UPDATE "counters" SET hits = hits + ? WHERE pk = ?', [1, "c"])]
        testing.set_time(client, AT)
        await client.execute_transaction(statement, token="token-1")
        testing.advance_time(client, timedelta(minutes=9))
        await client.execute_transaction(statement, token="token-1")
        assert (await client.table("counters").get({"pk": "c"}) or {})["hits"] == 1, "a replay"
        testing.advance_time(client, timedelta(minutes=1))
        await client.execute_transaction(statement, token="token-1")
        assert (await client.table("counters").get({"pk": "c"}) or {})["hits"] == 2, "a new transaction"


def test_purge_expired_refuses_naive_datetimes() -> None:
    """It was read as the process's local time, and purged items hours early or late."""
    with pytest.raises(ValueError, match="purge_expired: naive datetimes are ambiguous"):
        testing.purge_expired(testing.MemoryStore(), at=datetime(2026, 1, 1))


def test_set_time_refuses_naive_datetimes_and_nonsense() -> None:
    store = dynamoxy.MemoryStore()
    with pytest.raises(ValueError, match="naive datetimes"):
        testing.set_time(store, datetime(2030, 1, 1))
    with pytest.raises(ValueError, match="seconds since the epoch"):
        store.set_time(float("nan"))
    with pytest.raises(ValueError, match="finite"):
        store.advance_time(float("inf"))
    assert not store.time_controlled
