"""Model writes cancelled at their await points, on every backend: what the instances and the table hold after."""

from __future__ import annotations

import asyncio

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
from tests.integration.test_unique import Current, Legacy
from tests.models import Event, Player, User


class Handle(Model, table="handles"):
    """A unique attribute without a version: updates in a transaction read the item back."""

    handle_id: Attr[str] = partition_key()
    handle: Attr[str] = field(unique=True)
    note: Attr[str] = field(default="")


def cancel_at(operation: str, *, nth: int = 1, after: bool = False) -> dynamoxy.Middleware:
    """Middleware that cancels the task making the ``nth`` call of ``operation`` (before it, or after it answered)."""
    seen = 0

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal seen
        if request.operation == operation:
            seen += 1
        hit = request.operation == operation and seen == nth
        if hit and not after:
            asyncio.current_task().cancel()  # type: ignore[union-attr]
            await asyncio.sleep(0)
        response = await call_next(request)
        if hit and after:
            asyncio.current_task().cancel()  # type: ignore[union-attr]
            await asyncio.sleep(0)
        return response

    return middleware


@pytest.fixture
async def users(client: dynamoxy.Client) -> dynamoxy.Repository[User]:
    await client.create_tables(User, Event, Handle)
    return client.model(User)


async def stored_version(users: dynamoxy.Repository[User], user_id: str) -> str:
    stored = await users.get(User.user_id.eq(user_id), consistent=True)
    assert stored is not None
    return stored.version


async def test_a_transaction_cancelled_in_an_after_save_hook_finalizes_every_instance(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    a = await users.create(User(user_id="u1", email="a@example.com", name="A"))
    b = await users.create(User(user_id="u2", email="b@example.com", name="B"))

    async def cancel_in_hook(user: User, context: dynamoxy.HookContext) -> None:
        if user.user_id == "u1":
            asyncio.current_task().cancel()  # type: ignore[union-attr]
            await asyncio.sleep(0)

    remove = client.hooks.add("after_save", cancel_in_hook, User)
    a.name, b.name = "A2", "B2"
    tx = client.transaction().save(a).save(b)
    with pytest.raises(asyncio.CancelledError):
        await tx.commit()
    remove()
    # The transaction was applied: both instances hold the versions stored, so they save again.
    assert (a.version, b.version) == (await stored_version(users, "u1"), await stored_version(users, "u2"))
    b.name = "B3"
    await users.save(b)
    assert (await users.get_or_raise(User.user_id.eq("u2"), consistent=True)).name == "B3"


async def test_a_transaction_cancelled_in_a_read_back_finalizes_the_instances_after_it(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    handles = client.model(Handle)
    h = await handles.create(Handle(handle_id="h1", handle="first"))
    b = await users.create(User(user_id="u2", email="b@example.com", name="B"))
    b.name = "B2"
    remove = client.use(cancel_at("GetItem"))  # the read-back of h1, which has no version to evaluate it by
    tx = client.transaction().update(h, Handle.note.set("noted")).save(b)
    with pytest.raises(asyncio.CancelledError):
        await tx.commit()
    remove()
    assert (await handles.get_or_raise(Handle.handle_id.eq("h1"), consistent=True)).note == "noted"
    assert b.version == await stored_version(users, "u2")
    b.name = "B3"
    await users.save(b)
    h.note = "again"  # the instance forgot its stored copy: a save reads the guards' values again
    await handles.save(h)
    assert (await handles.verify_unique()).ok


async def test_an_instance_that_fails_to_apply_after_a_commit_does_not_leave_the_others_stale(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    handles = client.model(Handle)
    h = await handles.create(Handle(handle_id="h1", handle="first"))
    b = await users.create(User(user_id="u2", email="b@example.com", name="B"))
    saved: list[str] = []

    def refuse(handle: Handle, context: dynamoxy.HookContext) -> None:
        raise RuntimeError("after_load failed")

    remove_load = client.hooks.add("after_load", refuse, Handle)  # runs when h1 is read back
    remove_save = client.hooks.add("after_save", lambda user, context: saved.append(user.user_id), User)
    b.name = "B2"
    tx = client.transaction().update(h, Handle.note.set("noted")).save(b)
    with pytest.raises(RuntimeError, match="after_load failed"):
        await tx.commit()
    remove_load()
    remove_save()
    assert b.version == await stored_version(users, "u2")
    assert saved == ["u2"], "the other instances' after_* hooks run"
    b.name = "B3"
    await users.save(b)


async def test_a_commit_cancelled_while_it_plans_can_be_committed_again(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    await users.create(User(user_id="u1", email="a@example.com", name="A"))
    tx = client.transaction()
    tx.update(User.key(User.user_id.eq("u1")), User.email.set("new@example.com"))  # planned with a read of the item
    remove = client.use(cancel_at("GetItem"))
    with pytest.raises(asyncio.CancelledError):
        await tx.commit()
    remove()
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).email == "a@example.com", (
        "nothing was sent"
    )
    await tx.commit()
    assert (await users.get_or_raise(User.user_id.eq("u1"), consistent=True)).email == "new@example.com"
    with pytest.raises(RuntimeError, match="committed already"):
        await tx.commit()


async def test_an_applied_update_of_a_unique_value_is_not_read_back_when_its_version_was_checked(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    user = await users.create(User(user_id="u1", email="a@example.com", name="A"))
    # A read after the transaction, which a cancellation could cut after the update was applied,
    # leaving the instance on its old version: the version was checked, so it is evaluated locally.
    remove = client.use(cancel_at("GetItem"))
    await users.update(user, User.email.set("new@example.com"))
    remove()
    assert (user.email, user.version) == ("new@example.com", await stored_version(users, "u1"))
    user.name = "Ada"
    await users.save(user)
    assert (await users.verify_unique()).ok


async def test_a_cancelled_read_back_of_a_unique_update_leaves_the_instance_updated(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    handles = client.model(Handle)
    h = await handles.create(Handle(handle_id="h1", handle="first"))
    # No version to evaluate it by: the update reads the item back after its transaction.
    remove = client.use(cancel_at("GetItem", after=False))
    with pytest.raises(asyncio.CancelledError):
        await handles.update(h, Handle.handle.set("second"), Handle.note.set("n"))
    remove()
    assert (h.handle, h.note) == ("second", "n"), "the update was applied: the instance holds it"
    remove = client.use(cancel_at("GetItem", nth=2))  # the plan's read, then the read-back
    with pytest.raises(asyncio.CancelledError):
        await handles.update(Handle.key(Handle.handle_id.eq("h1")), Handle.handle.set("third"))
    remove()
    stored = await handles.get_or_raise(Handle.handle_id.eq("h1"), consistent=True)
    assert (stored.handle, stored.note) == ("third", "n")
    h.note = "again"
    await handles.save(h)
    assert (await handles.verify_unique()).ok


async def test_a_versioned_instance_whose_read_back_was_cancelled_does_not_undo_what_others_wrote(
    client: dynamoxy.Client, users: dynamoxy.Repository[User]
) -> None:
    """Its version is the stored one, and its other fields are of before the other writer's change."""
    await users.create(User(user_id="u9", email="a@example.com", name="A"))
    mine = User(user_id="u9", email="a@example.com", name="A")  # holds no version that the update could check
    applied = other = False

    async def middleware(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal applied, other
        if applied and request.operation == "GetItem":
            raise asyncio.CancelledError  # the read back
        if request.operation != "TransactWriteItems" or other:
            return await call_next(request)
        other = True
        await users.update(User.user_id.eq("u9"), User.name.set("B"))
        response = await call_next(request)
        applied = True
        return response

    remove = client.use(middleware)
    with pytest.raises(asyncio.CancelledError):
        await users.update(mine, User.email.set("b@example.com"))
    remove()
    assert mine.email == "b@example.com"
    with pytest.raises(dynamoxy.VersionConflictError):
        await users.save(mine)
    await users.refresh(mine)
    assert (mine.email, mine.name) == ("b@example.com", "B")


async def test_a_failed_read_back_does_not_fail_an_applied_update_of_a_unique_value() -> None:
    client = testing.memory_client(tables=(User, Handle))
    users, handles = client.model(User), client.model(Handle)
    user = await users.create(User(user_id="u1", email="a@example.com", name="A"))
    h = await handles.create(Handle(handle_id="h1", handle="first"))
    testing.inject_fault(client, operation="GetItem", error="throttling", times=None)
    await users.update(user, User.email.set("new@example.com"))
    assert user.email == "new@example.com"
    # An instance without a version to evaluate it by takes the update evaluated on the item read.
    await handles.update(h, Handle.handle.set("between"), Handle.note.set("n"))
    assert (h.handle, h.note) == ("between", "n")
    # A key target returns the update evaluated on the item its plan read.
    testing.clear_faults(client)
    testing.inject_fault(client, operation="GetItem", error="throttling", times=None, after=1)
    updated = await handles.update(Handle.key(Handle.handle_id.eq("h1")), Handle.handle.set("second"))
    assert (updated.handle, updated.note) == ("second", "n")
    testing.clear_faults(client)
    stored = await users.get_or_raise(User.user_id.eq("u1"), consistent=True)
    assert (stored.email, stored.version) == ("new@example.com", user.version)
    assert (await handles.get_or_raise(Handle.handle_id.eq("h1"), consistent=True)).handle == "second"


async def test_a_repair_whose_fix_was_cancelled_does_not_report_it(client: dynamoxy.Client) -> None:
    await client.create_tables(Legacy)
    current = client.model(Current)
    for user_id, email in {"u1": "a@example.com", "u2": "b@example.com"}.items():
        await client.model(Legacy).create(Legacy(user_id=user_id, email=email))
    remove = client.use(cancel_at("TransactWriteItems"))  # cancels the task of one fix only
    repair = await current.repair_unique()
    remove()
    assert len(repair.created) == 1
    assert len((await current.verify_unique()).missing) == 1
    assert len((await current.repair_unique()).created) == 1
    assert (await current.verify_unique()).ok


@pytest.mark.parametrize("operation", ["PutItem", "TransactWriteItems"])
async def test_a_save_cancelled_after_it_was_applied_is_settled_by_the_next_save(
    client: dynamoxy.Client, operation: str
) -> None:
    # A versioned model written alone (PutItem) or with guard items (TransactWriteItems): the
    # instance keeps its old version after the cancellation, and its next save() finds its own
    # write in the stored item rather than raising VersionConflictError (ADR 0044).
    await client.create_tables(Player, User)
    settled: list[dynamoxy.Event] = []
    client.on("request.outcome_settled", settled.append)
    if operation == "PutItem":
        instance: Player | User = await client.model(Player).create(Player(player_id="p1", name="Ada"))
    else:
        instance = await client.model(User).create(User(user_id="u1", email="a@example.com", name="Ada"))
    old = instance.version
    instance.name = "Bo"
    if isinstance(instance, User):
        instance.email = "b@example.com"  # a new unique value: the item and its guards together
    remove = client.use(cancel_at(operation, after=True))
    with pytest.raises(asyncio.CancelledError):
        await instance.save()
    remove()
    assert instance.version == old, "the instance does not know that its write was applied"
    instance.name = "Cy"
    await instance.save()  # no VersionConflictError on its own write
    assert [event.fields["operation"] for event in settled] == ["save"]
    if isinstance(instance, Player):
        stored: Player | User | None = await client.model(Player).get(Player.player_id.eq("p1"), consistent=True)
    else:
        stored = await client.model(User).get(User.user_id.eq("u1"), consistent=True)
    assert stored is not None
    assert (stored.name, stored.version) == ("Cy", instance.version)
    instance.name = "Di"
    await instance.save()  # settled: an ordinary save again
    assert len(settled) == 1


async def test_a_create_cancelled_after_it_was_applied_is_settled_by_the_next_create(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    players = client.model(Player)
    player = Player(player_id="p1", name="Ada")
    remove = client.use(cancel_at("PutItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await players.create(player)
    remove()
    assert not player.is_loaded
    await players.create(player)  # the earlier attempt created it: no ItemAlreadyExistsError
    assert player.is_loaded
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert stored.version == player.version
    other = Player(player_id="p1", name="Bo")
    with pytest.raises(dynamoxy.ItemAlreadyExistsError):
        await players.create(other)  # another instance's create still conflicts


async def test_a_save_cancelled_before_it_was_sent_is_an_ordinary_conflict_later(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    other = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert other is not None
    remove = client.use(cancel_at("PutItem"))
    player.name = "Bo"
    with pytest.raises(asyncio.CancelledError):
        await player.save()  # not sent
    remove()
    other.name = "Cy"
    await other.save()
    with pytest.raises(dynamoxy.VersionConflictError):
        await player.save()  # another writer's change: its pending id is not in the item


async def test_a_settled_create_runs_its_after_save_hooks_and_keeps_its_timestamps(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    users = client.model(User)
    saved: list[str] = []
    client.hooks.add("after_save", lambda user, context: saved.append(user.name), User)
    user = User(user_id="u1", email="a@example.com", name="Ada")
    remove = client.use(cancel_at("TransactWriteItems", after=True))
    with pytest.raises(asyncio.CancelledError):
        await users.save(user)  # a new instance: stamps created_at
    remove()
    assert saved == [], "cancelled before its answer"
    first = await users.get(User.user_id.eq("u1"), consistent=True)
    assert first is not None
    # A retry cut again before its request is sent (the item it read holds the same unique
    # values, so it is a PutItem): the applied first attempt still settles the third.
    remove = client.use(cancel_at("PutItem"))
    with pytest.raises(asyncio.CancelledError):
        await users.save(user)
    remove()
    user.name = "Bo"
    await users.save(user)
    assert saved == ["Bo"], "one save(), one after_save: the rewrite's, with the values it wrote"
    assert user.created_at == first.created_at, "created_at is the one the first attempt stored"
    stored = await users.get(User.user_id.eq("u1"), consistent=True)
    assert stored is not None
    assert (stored.name, stored.created_at, stored.version) == ("Bo", first.created_at, user.version)

    created = User(user_id="u2", email="c@example.com", name="Cy")
    remove = client.use(cancel_at("TransactWriteItems", after=True))
    with pytest.raises(asyncio.CancelledError):
        await users.create(created)
    remove()
    await users.create(created)
    assert saved[-1] == "Cy", "a settled create() runs its after_save hooks"
    assert created.is_loaded


async def test_another_writers_put_that_keeps_the_write_id_is_still_a_conflict(client: dynamoxy.Client) -> None:
    # A copy of the item put through the table keeps its write id, as a batch put of dynamoxy before
    # 0.9 did (ADR 0016): the stored item is not this instance's write, though it holds the id of
    # its cancelled save.
    await client.create_tables(Player)
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    player.name = "Bo"
    remove = client.use(cancel_at("PutItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await player.save()
    remove()
    item = await players.table.get({"player_id": "p1"}, consistent=True)
    assert item is not None
    await players.table.put({**item, "name": "Cy", "version": "theirs"})
    player.name = "Di"
    with pytest.raises(dynamoxy.VersionConflictError):
        await player.save()
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert stored.name == "Cy"


@pytest.mark.parametrize("cut", ["after", "before"])
async def test_a_settling_save_whose_rewrite_is_cut_leaves_the_instance_as_it_was(
    client: dynamoxy.Client, cut: str
) -> None:
    # ADR 0044: a save() that settles an earlier applied write writes the instance's values again
    # on that write's version. Cut while it does (after the rewrite was sent, or before), the
    # instance stays exactly as it was before the save(), and its next save() settles again.
    await client.create_tables(Player)
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    player.name = "Bo"
    remove = client.use(cancel_at("PutItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await players.save(player)  # applied, its answer lost
    remove()
    player.name = "Cy"
    before = (player.to_dict(), player.is_loaded)
    settled: list[dynamoxy.Event] = []
    client.on("request.outcome_settled", settled.append)
    # The first PutItem fails its version condition (the earlier write's item), the second is the rewrite.
    remove = client.use(cancel_at("PutItem", nth=2, after=cut == "after"))
    with pytest.raises(asyncio.CancelledError):
        await players.save(player)
    remove()
    assert len(settled) == 1, "the earlier write settled"
    assert (player.to_dict(), player.is_loaded) == before, "the instance is as it was before the save()"
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert stored.name == ("Cy" if cut == "after" else "Bo")
    await players.save(player)  # settles again: the rewrite (applied) or the earlier write
    assert len(settled) == 2
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert (stored.name, stored.version, stored.updated_at) == ("Cy", player.version, player.updated_at)


async def test_a_settled_create_of_values_changed_since_writes_them(client: dynamoxy.Client) -> None:
    # ADR 0044: the earlier create() was applied; the instance changed since, and create() is
    # asked to store what it holds now: it writes those values on the stored version, once.
    await client.create_tables(Player)
    players = client.model(Player)
    saved: list[str] = []
    client.hooks.add("after_save", lambda player, context: saved.append(player.name), Player)
    player = Player(player_id="p1", name="Ada")
    remove = client.use(cancel_at("PutItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await players.create(player)
    remove()
    player.name = "Bo"
    await players.create(player)
    assert saved == ["Bo"]
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert (stored.name, stored.version) == ("Bo", player.version)


class Tally(Model, table="cancellation-tallies"):
    """No version: an update's retry is told by the write id alone."""

    tally_id: Attr[str] = partition_key()
    hits: Attr[int] = field(default=0)


async def test_an_update_cut_after_it_was_sent_is_settled_by_the_same_update(client: dynamoxy.Client) -> None:
    # ADR 0044: run again, the same update() finds its earlier attempt applied, and does not
    # apply its relative actions twice; another update applies on top of it.
    await client.create_tables(Player, Tally)
    players, tallies = client.model(Player), client.model(Tally)
    player = await players.create(Player(player_id="p1", name="Ada"))
    tally = await tallies.create(Tally(tally_id="t1"))
    settled: list[dynamoxy.Event] = []
    client.on("request.outcome_settled", settled.append)

    async def cut_then_again[M: Model](
        repository: dynamoxy.Repository[M], instance: M, action: dynamoxy.UpdateAction
    ) -> None:
        remove = client.use(cancel_at("UpdateItem", after=True))
        with pytest.raises(asyncio.CancelledError):
            await repository.update(instance, action)
        remove()
        await repository.update(instance, action)  # the same update: applied once

    await cut_then_again(players, player, Player.score.add(1))
    await cut_then_again(tallies, tally, Tally.hits.add(1))
    assert len(settled) == 2
    assert (player.score, tally.hits) == (1, 1)
    stored_player, stored_tally = (
        await players.get(Player.player_id.eq("p1"), consistent=True),
        await tallies.get(Tally.tally_id.eq("t1"), consistent=True),
    )
    assert stored_player is not None
    assert stored_tally is not None
    assert (stored_player.score, stored_player.version, stored_tally.hits) == (1, player.version, 1)
    remove = client.use(cancel_at("UpdateItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await players.update(player, Player.score.add(1))
    remove()
    await players.update(player, Player.score.add(5))  # another update: on top of the applied one
    assert player.score == 7
    stored_player = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored_player is not None
    assert (stored_player.score, stored_player.version) == (7, player.version)


async def test_a_settling_update_whose_own_update_is_cut_leaves_the_instance_as_it_was(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Player)
    players = client.model(Player)
    player = await players.create(Player(player_id="p1", name="Ada"))
    remove = client.use(cancel_at("UpdateItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await players.update(player, Player.score.add(1))
    remove()
    before = player.to_dict()
    remove = client.use(cancel_at("UpdateItem", nth=2, after=True))  # the second is the new update
    with pytest.raises(asyncio.CancelledError):
        await players.update(player, Player.score.add(5))
    remove()
    assert player.to_dict() == before, "the instance is as it was before the update()"
    await players.update(player, Player.score.add(5))  # the same update, applied: settled
    stored = await players.get(Player.player_id.eq("p1"), consistent=True)
    assert stored is not None
    assert (stored.score, player.score, stored.version) == (6, 6, player.version)


async def test_a_delete_cut_after_it_was_sent_is_settled_by_the_next_delete(client: dynamoxy.Client) -> None:
    # ADR 0044: the item is gone, which is what the delete is for: it returns as deleted.
    await client.create_tables(Player, User)
    players, users = client.model(Player), client.model(User)
    player = await players.create(Player(player_id="p1", name="Ada"))
    user = await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    deleted: list[str] = []
    client.hooks.add("after_delete", lambda instance, context: deleted.append(type(instance).__name__))
    for repository, instance, operation in ((players, player, "DeleteItem"), (users, user, "TransactWriteItems")):
        remove = client.use(cancel_at(operation, after=True))
        with pytest.raises(asyncio.CancelledError):
            await repository.delete(instance)
        remove()
        again = await repository.delete(instance)
        assert again is not None
        assert not instance.is_loaded
    assert deleted == ["Player", "User"]
    assert await players.get(Player.player_id.eq("p1"), consistent=True) is None
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None


class Note(Model, table="cancellation-notes"):
    """No version and no unique attributes: a save() writes without a condition."""

    note_id: Attr[str] = partition_key()
    text: Attr[str] = field(default="")


async def test_a_settled_create_of_changed_values_keeps_another_writers_item(client: dynamoxy.Client) -> None:
    # The rewrite of a settled create() is made only over the earlier write's item: another
    # writer's change since is not overwritten, also without a version.
    await client.create_tables(Note)
    notes = client.model(Note)
    note = Note(note_id="n1", text="a")
    remove = client.use(cancel_at("PutItem", after=True))
    with pytest.raises(asyncio.CancelledError):
        await notes.create(note)
    remove()
    note.text = "b"
    puts = 0

    async def another_writer_first(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal puts
        if request.operation == "PutItem":
            puts += 1
            if puts == 2:  # the rewrite: after the create() found its earlier write, before this
                await notes.table.put({"note_id": "n1", "text": "theirs"})
        return await call_next(request)

    remove = client.use(another_writer_first)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError):
        await notes.create(note)
    remove()
    stored = await notes.get(Note.note_id.eq("n1"), consistent=True)
    assert stored is not None
    assert stored.text == "theirs"
    assert not note.is_loaded, "the instance is as it was before the create()"


async def test_a_delete_cancelled_for_another_reason_is_not_settled() -> None:
    # Only a condition that failed on no item settles a pending delete: a transaction cancelled
    # for a conflict leaves the item (and its guards) stored.
    client = testing.memory_client(tables=(User,), retry=dynamoxy.RetryPolicy(max_attempts=1))
    users = client.model(User)
    user = await users.create(User(user_id="u1", email="a@example.com", name="Ada"))
    remove = client.use(cancel_at("TransactWriteItems"))  # cut before it is sent
    with pytest.raises(asyncio.CancelledError):
        await users.delete(user)
    remove()
    testing.inject_fault(client, operation="TransactWriteItems", error="conflict")
    with pytest.raises(dynamoxy.TransactionCanceledError):
        await users.delete(user)
    assert user.is_loaded
    assert await users.get(User.user_id.eq("u1"), consistent=True) is not None
    await users.delete(user)
    assert await users.get(User.user_id.eq("u1"), consistent=True) is None


class Ranked(Model, table="cancellation-ranked"):
    """No version, and an attribute derived from a counter: another writer's change replans an update."""

    ranked_id: Attr[str] = partition_key()
    score: Attr[int] = field(default=0)
    rank: Attr[str] = field(template="S#{score:04d}")


async def test_a_replanned_update_that_is_cut_is_the_one_settled(client: dynamoxy.Client) -> None:
    await client.create_tables(Ranked)
    ranked = client.model(Ranked)
    instance = await ranked.create(Ranked(ranked_id="r1"))
    await ranked.update(
        Ranked.key(Ranked.ranked_id.eq("r1")), Ranked.score.add(10)
    )  # another writer: the plan is outdated
    # The first UpdateItem fails on the score it rendered rank from; the second (planned again) is cut.
    remove = client.use(cancel_at("UpdateItem", nth=2, after=True))
    with pytest.raises(asyncio.CancelledError):
        await ranked.update(instance, Ranked.score.add(1))
    remove()
    await ranked.update(instance, Ranked.score.add(1))  # the same update: applied once
    stored = await ranked.get(Ranked.ranked_id.eq("r1"), consistent=True)
    assert stored is not None
    assert (stored.score, stored.rank, instance.score) == (11, "S#0011", 11)
