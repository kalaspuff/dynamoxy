"""Many tasks writing one item at once, on every backend: writes planned from a read get through."""

from __future__ import annotations

import asyncio

import pytest

import dynamoxy
from dynamoxy import repository
from tests.models import Player, User


@pytest.fixture
async def players(client: dynamoxy.Client) -> dynamoxy.Repository[Player]:
    await client.create_tables(Player, User)
    await client.model(Player).put(Player(player_id="p1", name="Ada"))
    return client.model(Player)


async def test_concurrent_increments_of_a_field_a_template_reads_all_apply(
    players: dynamoxy.Repository[Player],
) -> None:
    # The rank is rendered from the score the update read: an update whose read another one
    # outdated is planned again, where the second such plan raised ConditionalCheckFailedError.
    await asyncio.gather(*(players.update({"player_id": "p1"}, Player.score.add(1)) for _ in range(12)))
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert (stored.score, stored.rank) == (12, "SCORE#00000012")


async def test_concurrent_changes_of_a_unique_value_all_apply(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    users = client.model(User)
    await users.create(User(user_id="u1", email="u1@example.com", name="Ada"))
    emails = [f"new{index}@example.com" for index in range(8)]
    await asyncio.gather(*(users.update(User.key(User.user_id.eq("u1")), User.email.set(email)) for email in emails))
    stored = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    assert stored.email in emails
    assert (await users.verify_unique()).ok


async def test_writers_that_keep_changing_the_item_are_explained(
    players: dynamoxy.Repository[Player], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(repository, "_REPLANS", 0)
    results = await asyncio.gather(
        *(players.update({"player_id": "p1"}, Player.score.add(1)) for _ in range(6)), return_exceptions=True
    )
    failures = [result for result in results if isinstance(result, BaseException)]
    assert failures, "without planning again, concurrent increments fail"
    for failure in failures:
        assert isinstance(failure, dynamoxy.ConditionalCheckFailedError)
        assert "another writer changed the fields derived attributes are rendered from: retry" in str(failure)
    stored = await players.get_or_raise(Player.player_id.eq("p1"), consistent=True)
    assert stored.score == len(results) - len(failures)


async def test_concurrent_puts_that_change_a_unique_value_all_apply(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    users = client.model(User)
    await users.create(User(user_id="u1", email="u1@example.com", name="Ada"))
    loaded = [await users.get_or_raise(User.user_id.eq("u1"), consistent=True) for _ in range(8)]
    for index, user in enumerate(loaded):
        user.email = f"new{index}@example.com"
    await asyncio.gather(*(users.put(user) for user in loaded))
    stored = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    assert stored.email in {user.email for user in loaded}
    assert (await users.verify_unique()).ok
