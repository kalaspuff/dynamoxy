"""Updates whose key relies on the bounds of a value (ADR 0067), of instances with changes and cut writes (ADR 0066).

Such an update is planned from a new read when what the instance holds would break the key. The read may show what an
earlier attempt of the same update did.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, field, partition_key


class Score(Model, table="checked-scores"):
    player_id: Attr[str] = partition_key()
    points: Attr[int] = field(ge=0, le=999)
    player: Attr[str] = field(default="ann")
    note: Attr[str] = field(default="")
    rank: Attr[str] = field(template="P{points:03d}{player}")
    by_rank = GlobalIndex(partition_key=rank)


class UniqueScore(Model, table="checked-unique-scores"):
    """Its updates are transactions, with the guard of the rank."""

    player_id: Attr[str] = partition_key()
    points: Attr[int] = field(ge=0, le=999)
    player: Attr[str] = field(default="ann")
    note: Attr[str] = field(default="")
    rank: Attr[str] = field(template="P{points:03d}{player}", unique=True)


class VersionedScore(Model, table="checked-versioned-scores"):
    player_id: Attr[str] = partition_key()
    points: Attr[int] = field(ge=0, le=999)
    player: Attr[str] = field(default="ann")
    note: Attr[str] = field(default="")
    rank: Attr[str] = field(template="P{points:03d}{player}")
    version: Attr[str] = dynamoxy.version()
    by_rank = GlobalIndex(partition_key=rank)


class Cut:
    """Cuts the writes of a client before (``-``) or after (``!``) they are applied."""

    def __init__(self, client: dynamoxy.Client) -> None:
        self.end = "+"
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        cuts = request.operation in ("PutItem", "UpdateItem", "TransactWriteItems")
        if cuts and self.end == "-":
            raise asyncio.CancelledError
        response = await call_next(request)
        if cuts and self.end == "!":
            raise asyncio.CancelledError
        return response


UNVERSIONED: Any = pytest.mark.parametrize("model", [Score, UniqueScore])
EVERY: Any = pytest.mark.parametrize("model", [Score, UniqueScore, VersionedScore])


async def begin(client: dynamoxy.Client, model: Any, points: int) -> tuple[Any, Any, Any]:
    await client.create_tables(model)
    scores = client.model(model)
    await scores.create(model(player_id="1", points=points))
    key = model.player_id.eq("1")
    return scores, key, await scores.get_or_raise(key, consistent=True)


async def stored(scores: Any) -> Any:
    now = await scores.get_or_raise(scores.model_class.player_id.eq("1"), consistent=True)
    assert now.rank == f"P{now.points:03d}{now.player}"
    return now


async def add(client: dynamoxy.Client, how: str, scores: Any, score: Any, points: int, token: str = "") -> None:
    action = scores.model_class.points.add(points)
    if how == "transaction":
        async with client.transaction() as tx:
            tx.update(score, action)
    else:
        await scores.update(score, action, **({"token": token or uuid.uuid4().hex} if how == "token" else {}))


@UNVERSIONED
@pytest.mark.parametrize("how", ["update", "token", "transaction"])
async def test_unsaved_changes_stay_when_the_item_is_read_for_the_key(
    client: dynamoxy.Client, model: Any, how: str
) -> None:
    scores, key, score = await begin(client, model, 995)
    await scores.update(key, model.points.set(100))  # another writer
    score.note, score.player = "mine", "eve"
    await add(client, how, scores, score, 10)  # 1005 of what the instance holds
    assert (score.points, score.note, score.player) == (110, "mine", "eve")
    now = await stored(scores)
    assert (now.points, now.note, now.player) == (110, "", "ann")  # the rank is that of the item
    await scores.save(score)
    now = await stored(scores)
    assert (now.points, now.note, now.player) == (110, "mine", "eve")


@UNVERSIONED
async def test_a_change_that_would_undo_another_writers_is_refused_after_the_read_too(
    client: dynamoxy.Client, model: Any
) -> None:
    scores, key, score = await begin(client, model, 995)
    await scores.update(key, model.points.set(100), model.note.set("theirs"))
    score.note = "mine"
    await scores.update(score, model.points.add(10))
    with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="another writer changed it since"):
        await scores.save(score)
    assert (await stored(scores)).note == "theirs"


@EVERY
@pytest.mark.parametrize("how", ["update", "token", "transaction"])
@pytest.mark.parametrize("start", ["loaded", "out of date", "never loaded", "behind"])
async def test_an_update_that_was_applied_is_found_though_it_would_break_the_key_twice(
    client: dynamoxy.Client, model: Any, how: str, start: str
) -> None:
    """The same call again was refused as if the first one had not been made."""
    scores, key, score = await begin(client, model, 900)
    if start == "never loaded":
        score = model(player_id="1", points=1, player="bob")
    elif start == "out of date" and model is not VersionedScore:  # with a version it is refused
        await scores.update(key, model.points.set(960))
        score = await scores.get_or_raise(key, consistent=True)
        await scores.update(key, model.points.set(900))
    elif start == "behind":
        state = dynamoxy.schema_of(model).state(score)
        assert state is not None
        state.unread = True
    if start != "never loaded":
        score.note = "mine"
    cut, token = Cut(client), uuid.uuid4().hex
    cut.end = "!"
    with pytest.raises(asyncio.CancelledError):
        await add(client, how, scores, score, 60, token)
    cut.end = "+"
    if how == "transaction":  # it settles nothing: the item holds a write that was cut
        with pytest.raises(dynamoxy.TransactionCanceledError):
            await add(client, how, scores, score, 60, token)
        assert (await stored(scores)).points == 960
        return
    if how == "update":  # another one is refused for the key, and does not end the first
        with pytest.raises(dynamoxy.ValidationError, match="points"):
            await scores.update(score, model.points.add(50))
    await add(client, how, scores, score, 60, token)
    assert (score.points, score.rank) == (960, "P960ann")
    assert score.note == ("" if start == "never loaded" else "mine")
    assert (await stored(scores)).points == 960
    if how == "update":  # that was the answer of the first one: this is another update
        with pytest.raises(dynamoxy.ValidationError, match="points"):
            await add(client, how, scores, score, 60, token)


async def test_an_update_by_key_with_a_token_is_found_though_it_would_break_the_key_twice(
    client: dynamoxy.Client,
) -> None:
    scores, key, _ = await begin(client, Score, 900)
    cut, token = Cut(client), uuid.uuid4().hex
    cut.end = "!"
    with pytest.raises(asyncio.CancelledError):
        await scores.update(key, Score.points.add(60), token=token)
    cut.end = "+"
    assert (await scores.update(key, Score.points.add(60), token=token)).points == 960
    with pytest.raises(dynamoxy.ValidationError, match="points"):
        await scores.update(key, Score.points.add(60), token=uuid.uuid4().hex)
    assert (await stored(scores)).points == 960


@EVERY
async def test_each_update_counts_once_and_none_breaks_the_key(client: dynamoxy.Client, model: Any) -> None:
    """Drawn updates, cut and made again, between another writer's: refused only when the item says so."""
    await client.create_tables(model)
    scores = client.model(model)
    cut = Cut(client)
    refused = found = 0
    for seed in range(60):
        draw = random.Random(seed)
        key = model.player_id.eq("1")
        await scores.delete(key)
        await scores.create(model(player_id="1", points=900))
        score = await scores.get_or_raise(key, consistent=True)
        for number in range(12):
            step = draw.choice(["theirs", "assign", "add", "add", "add", "save"])
            if step == "theirs":
                await scores.update(key, model.points.set(draw.choice([0, 900, 950])))
            elif step == "assign":
                score.note = f"note {number}"
            elif step == "save":
                note = score.note
                await scores.refresh(score)
                score.note = note
                await scores.save(score)
                assert (await stored(scores)).note == note
            else:
                points, note, before = draw.choice([30, 60]), score.note, (await stored(scores)).points
                fits, applied = before + points <= 999, False
                for cut.end in [*draw.choices("!-", k=draw.randint(0, 3)), "+"]:
                    try:
                        await scores.update(score, model.points.add(points))
                    except asyncio.CancelledError:
                        applied = applied or cut.end == "!"
                    except dynamoxy.ValidationError:
                        assert not fits, f"seed {seed}: refused for another item than the stored one"
                        refused += 1
                        break
                    except dynamoxy.VersionConflictError:
                        assert model is VersionedScore
                        assert not applied, f"seed {seed}: refused for the instance's own write"
                        with contextlib.suppress(asyncio.CancelledError):
                            await scores.refresh(score)
                        score.note, fits = note, False
                        break
                    else:
                        found += applied
                        assert score.points == before + points
                        break
                    finally:
                        cut.end = "+"
                assert score.note == note
                assert (await stored(scores)).points == before + points * fits, f"seed {seed}"
    assert refused
    assert found
