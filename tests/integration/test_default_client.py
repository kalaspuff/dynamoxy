"""The default client of model calls: ``dynamoxy.use(client)``, ``set_default_client()``, ``current_client()``."""

from __future__ import annotations

import asyncio
import contextvars
import sys
import threading
from typing import TYPE_CHECKING, assert_type

import pytest

import dynamoxy
from tests.conftest import ClientFactory
from tests.models import Account, Player

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@pytest.fixture(autouse=True)
def no_default_client() -> Iterator[None]:
    """Every test starts and ends without a process-wide default (it would leak into other tests)."""
    dynamoxy.set_default_client(None)
    yield
    dynamoxy.set_default_client(None)


@pytest.fixture
async def clients(client: dynamoxy.Client, client_factory: ClientFactory) -> tuple[dynamoxy.Client, dynamoxy.Client]:
    """Two clients with tables of their own, each holding player p1 under its own name: "A" and "B"."""
    other = client_factory(table_prefix=f"{client.table_prefix}b-")
    for each, name in ((client, "A"), (other, "B")):
        await each.create_tables(Player, Account)
        await each.model(Player).create(Player(player_id="p1", name=name))
    return client, other


async def name_of_p1() -> str:
    player = await Player.get(Player.player_id.eq("p1"))
    assert player is not None
    return player.name


async def test_explicit_wins_over_a_scope_and_a_scope_over_the_default(
    clients: tuple[dynamoxy.Client, dynamoxy.Client],
) -> None:
    a, b = clients
    dynamoxy.set_default_client(b)
    assert await name_of_p1() == "B"
    with dynamoxy.use(a) as scoped:
        assert scoped is a
        assert dynamoxy.current_client() is a
        assert await name_of_p1() == "A"
        found = await Player.get(b, Player.player_id.eq("p1"))
        assert found is not None
        assert found.name == "B", "a client passed explicitly wins over the scope"
        assert [p.name for p in await Player.query(b, Player.player_id.eq("p1")).all()] == ["B"]
        assert [p.name for p in await Player.scan(b).all()] == ["B"]
        assert [p.name for p in await Player.query(Player.player_id.eq("p1")).all()] == ["A"]
        assert [p.name for p in await Player.scan().all()] == ["A"]
    assert dynamoxy.current_client() is b
    assert await name_of_p1() == "B"


async def test_create_without_a_client(clients: tuple[dynamoxy.Client, dynamoxy.Client]) -> None:
    a, b = clients
    with dynamoxy.use(a):
        created = await Player.create(player_id="p2", name="Cy")
        assert_type(created, Player)
        built = Player(player_id="p3", name="Di")
        assert await built.create() is built
        explicit = await Player.create(b, player_id="p4", name="Ed")
        account = await Account.create(account_id="a1", owner="Ada", handle="ada")
        assert_type(account, Account)
        assert await Account(account_id="a2", owner="Bo", handle="bo").create(b) is not None
    assert {p.player_id for p in await a.model(Player).scan().all()} == {"p1", "p2", "p3"}
    assert {p.player_id for p in await b.model(Player).scan().all()} == {"p1", "p4"}
    assert explicit.is_loaded
    assert await a.model(Account).get(dynamoxy.attr(Account.account_id).eq("a1")) == account
    assert await b.model(Account).get(dynamoxy.attr(Account.account_id).eq("a2")) is not None


async def test_scopes_nest_and_reset(clients: tuple[dynamoxy.Client, dynamoxy.Client]) -> None:
    a, b = clients
    with dynamoxy.use(a):
        with dynamoxy.use(b):
            assert await name_of_p1() == "B"
            with dynamoxy.use(a):
                assert await name_of_p1() == "A"
            assert await name_of_p1() == "B"
        assert await name_of_p1() == "A"
    with pytest.raises(RuntimeError, match="no client is set"):
        dynamoxy.current_client()

    scope = dynamoxy.use(a)
    with scope, pytest.raises(RuntimeError, match="scope is active already"):
        scope.__enter__()
    with scope:  # once exited, a scope can be entered again
        assert dynamoxy.current_client() is a


async def test_a_scope_resets_when_its_block_raises(client: dynamoxy.Client) -> None:
    with pytest.raises(ValueError, match="boom"), dynamoxy.use(client):
        raise ValueError("boom")
    with pytest.raises(RuntimeError, match="no client is set"):
        dynamoxy.current_client()


async def test_concurrent_tasks_do_not_see_each_others_scopes(
    clients: tuple[dynamoxy.Client, dynamoxy.Client],
) -> None:
    a, b = clients
    entered = asyncio.Barrier(2)

    async def read_through(client: dynamoxy.Client) -> list[str]:
        names = []
        with dynamoxy.use(client):
            await entered.wait()  # both scopes are active now
            for _ in range(3):
                names.append(await name_of_p1())
                await asyncio.sleep(0)
        return names

    assert await asyncio.gather(read_through(a), read_through(b)) == [["A"] * 3, ["B"] * 3]


async def test_a_task_created_in_a_scope_keeps_it(clients: tuple[dynamoxy.Client, dynamoxy.Client]) -> None:
    a, b = clients
    started = asyncio.Event()
    go_on = asyncio.Event()

    async def later() -> str:
        started.set()
        await go_on.wait()
        return await name_of_p1()

    with dynamoxy.use(a):
        task = asyncio.create_task(later())  # asyncio copies the context into the task
        await started.wait()
    dynamoxy.set_default_client(b)
    go_on.set()
    assert await task == "A", "the task keeps the scope it was created in, after the block ended"
    assert await name_of_p1() == "B"


async def test_threads_see_a_scope_only_in_a_copied_context(client: dynamoxy.Client) -> None:
    def current() -> dynamoxy.Client | None:
        try:
            return dynamoxy.current_client()
        except RuntimeError:
            return None

    def in_thread(target: Callable[[], dynamoxy.Client | None]) -> dynamoxy.Client | None:
        found: list[dynamoxy.Client | None] = []
        thread = threading.Thread(target=lambda: found.append(target()))
        thread.start()
        thread.join()
        return found[0]

    # Free-threaded builds of Python 3.14+ start threads in a copy of the caller's context.
    inherits = bool(getattr(sys.flags, "thread_inherit_context", False))
    with dynamoxy.use(client):
        assert in_thread(current) is (client if inherits else None)
        context = contextvars.copy_context()
        assert in_thread(lambda: context.run(current)) is client
        assert await asyncio.to_thread(current) is client, "asyncio.to_thread copies the context"

    other = dynamoxy.testing.memory_client()
    dynamoxy.set_default_client(other)
    assert in_thread(current) is other, "the process-wide default reaches every thread"
    with dynamoxy.use(client):
        assert in_thread(current) is (client if inherits else other)
        assert await asyncio.to_thread(current) is client


def test_threads_use_scopes_of_their_own() -> None:
    clients = [dynamoxy.testing.memory_client() for _ in range(8)]
    barrier = threading.Barrier(len(clients))
    seen: list[bool] = []

    def run(client: dynamoxy.Client) -> None:
        with dynamoxy.use(client):
            barrier.wait()
            seen.append(all(dynamoxy.current_client() is client for _ in range(1000)))

    threads = [threading.Thread(target=run, args=(client,)) for client in clients]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert seen == [True] * len(clients)


async def test_calls_without_a_client_fail_before_any_io(client: dynamoxy.Client) -> None:
    await client.create_tables(Player)
    hint = r"or set one with `with dynamoxy\.use\(client\):` or `dynamoxy\.set_default_client\(client\)`"
    with dynamoxy.collect() as usage:
        with pytest.raises(
            RuntimeError, match=r"^Player\.get\(\) needs a client: pass one \(`await Player\.get\(client"
        ):
            await Player.get(Player.player_id.eq("p1"))
        with pytest.raises(RuntimeError, match=r"Player\.query\(\) needs a client: .*" + hint):
            Player.query(Player.player_id.eq("p1"))
        with pytest.raises(RuntimeError, match=r"Player\.scan\(\) needs a client: .*" + hint):
            Player.scan()
        with pytest.raises(RuntimeError, match=r"Player\.create\(\) needs a client: .*" + hint):
            await Player.create(player_id="p1", name="Ada")
        with pytest.raises(RuntimeError, match=r"Player\.create\(\) needs a client: .*" + hint):
            await Player(player_id="p1", name="Ada").create()
        with pytest.raises(RuntimeError, match=r"Account\.get\(\) needs a client"):
            await Account.get(dynamoxy.attr(Account.account_id).eq("a1"))
        with pytest.raises(RuntimeError, match=r"^Player\.get_or_raise\(\) needs a client: .*" + hint):
            await Player.get_or_raise(Player.player_id.eq("p1"))
        with pytest.raises(RuntimeError, match=r"^Player\.exists\(\) needs a client: .*" + hint):
            await Player.exists(Player.player_id.eq("p1"))
        with pytest.raises(
            RuntimeError, match=r"^Account\.batch_get\(\) needs a client: \(?.*`await Account\.batch_get\(client, \["
        ):
            await Account.batch_get([dynamoxy.attr(Account.account_id).eq("a1")])
        with pytest.raises(TypeError, match=r"Player\.create\(\) takes a dynamoxy\.Client first, got str"):
            await Player.create("p1", name="Ada")  # type: ignore[call-overload]
        with pytest.raises(TypeError, match=r"Player\.query\(\) takes a dynamoxy\.Client first, got NoneType"):
            Player.query(None, Player.player_id.eq("p1"))  # type: ignore[call-overload]
        for method in ("save", "delete", "refresh"):
            with pytest.raises(RuntimeError, match=rf"Player\.{method}\(\): .*no client is set.*" + hint):
                await getattr(Player(player_id="p1", name="Ada"), method)()
        with pytest.raises(RuntimeError, match=r"Player\.increment\(\): .*no client is set"):
            await Player(player_id="p1", name="Ada").increment(Player.score)
    assert usage.calls == 0


async def test_instances_stay_bound_to_the_client_that_read_them(
    clients: tuple[dynamoxy.Client, dynamoxy.Client],
) -> None:
    a, b = clients
    with dynamoxy.use(a):
        player = await Player.get(Player.player_id.eq("p1"))
        created = await Player.create(player_id="p2", name="Cy")
    assert player is not None
    dynamoxy.set_default_client(b)
    with dynamoxy.use(b):
        player.name = "A2"
        await player.save()  # through a, which read it
        await created.increment(Player.score)
    assert (await a.model(Player).get_or_raise(Player.player_id.eq("p1"))).name == "A2"
    assert (await a.model(Player).get_or_raise(Player.player_id.eq("p2"))).score == 1
    assert (await b.model(Player).get_or_raise(Player.player_id.eq("p1"))).name == "B"
    assert await b.model(Player).get(Player.player_id.eq("p2")) is None


async def test_unbound_instances_use_the_current_client(clients: tuple[dynamoxy.Client, dynamoxy.Client]) -> None:
    a, b = clients
    with dynamoxy.use(a):
        new = Player(player_id="p2", name="Cy")
        assert await new.save() is new  # as a.model(Player).save(new): creates it, and binds it
        assert new.is_loaded
    await new.increment(Player.score)  # bound to a now, outside the scope too
    assert (await a.model(Player).get_or_raise(Player.player_id.eq("p2"))).score == 1

    dynamoxy.set_default_client(b)
    stale = Player(player_id="p1", name="ignored")
    await stale.refresh()  # as b.model(Player).refresh(stale)
    assert stale.name == "B"
    unbound = Player(player_id="p1", name="B")
    assert await unbound.delete() is not None
    assert await b.model(Player).get(Player.player_id.eq("p1")) is None
    assert await a.model(Player).get(Player.player_id.eq("p1")) is not None

    account = Account(account_id="a1", owner="Ada", handle="ada")
    await account.save()
    assert await b.model(Account).get(dynamoxy.attr(Account.account_id).eq("a1")) == account


async def test_clearing_the_default(client: dynamoxy.Client) -> None:
    dynamoxy.set_default_client(client)
    assert dynamoxy.current_client() is client
    dynamoxy.set_default_client(None)
    with pytest.raises(RuntimeError, match=r"dynamoxy\.current_client\(\): no client is set"):
        dynamoxy.current_client()
    with pytest.raises(RuntimeError, match="needs a client"):
        await Player.get(Player.player_id.eq("p1"))


def test_use_and_set_default_client_take_only_clients() -> None:
    with pytest.raises(TypeError, match=r"dynamoxy\.use\(\) takes a dynamoxy\.Client, got str"):
        dynamoxy.use("client")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"dynamoxy\.use\(\) takes a dynamoxy\.Client, got NoneType"):
        dynamoxy.use(None)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"set_default_client\(\) takes a dynamoxy\.Client or None, got str"):
        dynamoxy.set_default_client("client")  # type: ignore[arg-type]
    client = dynamoxy.testing.memory_client()
    assert repr(dynamoxy.use(client)) == f"dynamoxy.use({client!r})"


async def test_a_closed_default_client_raises_shutdown_error(client_factory: ClientFactory) -> None:
    closed = client_factory()
    await closed.close()
    with dynamoxy.use(closed), pytest.raises(dynamoxy.ShutdownError):
        await Player.get(Player.player_id.eq("p1"))
