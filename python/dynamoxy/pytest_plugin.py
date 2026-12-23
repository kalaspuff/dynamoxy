"""A pytest plugin: an in-memory store with the application's tables and data for each test.

It is not active until you enable it, in the ``conftest.py`` at the top of the project::

    pytest_plugins = ["dynamoxy.pytest_plugin"]

Say there which models have tables, and which instances every test starts with::

    @pytest.fixture(scope="session")
    def dynamoxy_models() -> tuple[type[dynamoxy.Model], ...]:
        return (User, Order)


    @pytest.fixture(scope="session")
    def dynamoxy_seed() -> list[dynamoxy.Model]:
        return [User(user_id="u1", email="ada@example.com", name="Ada")]

Then a test, synchronous or async (pytest-asyncio, anyio), takes the client, and fixtures of the
application are built on it::

    @pytest.fixture
    def users(dynamoxy_client: dynamoxy.Client) -> UserRepository:
        return UserRepository(dynamoxy_client)

The fixtures: :func:`dynamoxy_client` and :func:`dynamoxy_store` for tests, and
:func:`dynamoxy_models`, :func:`dynamoxy_seed` and :func:`dynamoxy_client_options` to override, in a
``conftest.py`` or a test module. The store is seeded once, and each test gets a copy of it
(:func:`dynamoxy.testing.snapshot`), so tests see nothing of each other. A test that leaves a fault
which never fired fails.

Nothing else of dynamoxy imports this module, which is the only one that needs pytest.
"""

from __future__ import annotations

import copy
from collections.abc import Collection
from typing import TYPE_CHECKING, Any

import pytest

from dynamoxy import testing

if TYPE_CHECKING:
    from collections.abc import Generator

    from dynamoxy._core import MemoryStore
    from dynamoxy.client import Client

__all__ = ["dynamoxy_client", "dynamoxy_client_options", "dynamoxy_models", "dynamoxy_seed", "dynamoxy_store"]

#: Whether the test itself passed: after one that failed or was skipped, its unused faults are no news.
_PASSED = pytest.StashKey[bool]()


class _Seeded:
    """The store that tests get copies of: made for the first test, and again when the fixtures give others.

    A session-scoped fixture of its own would not do: pytest keeps the value of one that was made
    with the models of one module for the next module, which overrides them.
    """

    def __init__(self) -> None:
        self._store: MemoryStore | None = None
        self._made_of: tuple[tuple[type[Any], ...], Collection[object], testing.ClientOptions] | None = None

    def snapshot(
        self, models: Collection[type[Any]], seed: Collection[object], options: testing.ClientOptions
    ) -> MemoryStore:
        _check_collection("dynamoxy_models", models)
        _check_collection("dynamoxy_seed", seed)
        tables = tuple(models)
        made_of = self._made_of
        if (
            self._store is None
            or made_of is None
            or made_of[0] != tables
            or made_of[1] is not seed
            or made_of[2] != options
        ):
            client = testing.memory_client(tables=tables, **options)
            # Copies: the instances of the seed stay new ones, whichever client writes them next.
            testing.load(client, *copy.deepcopy(list(seed)))
            self._store = testing.snapshot(client)
            self._made_of = (tables, seed, options)
        return self._store.snapshot()


def _check_collection(fixture: str, value: object) -> None:
    """Refuses a generator, which every test after the first would find empty, and a single class or instance."""
    if not isinstance(value, Collection):
        raise pytest.UsageError(f"the fixture {fixture} must return a list or tuple, not {type(value).__name__}")


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    """Notes whether a test passed, for the check of its faults."""
    report = yield
    if report.when == "call":
        item.stash[_PASSED] = report.passed
    return report


@pytest.fixture(scope="session")
def _dynamoxy_seeded() -> _Seeded:
    return _Seeded()


@pytest.fixture(scope="session")
def dynamoxy_models() -> Collection[type[Any]]:
    """The model classes whose tables the store has: override it."""
    raise pytest.UsageError(
        "dynamoxy.pytest_plugin needs your models: override the fixture dynamoxy_models in conftest.py "
        '(@pytest.fixture(scope="session")) and return their classes, such as (User, Order)'
    )


@pytest.fixture(scope="session")
def dynamoxy_seed() -> Collection[object]:
    """The model instances that every test starts with, none by default: override it.

    They are created in this order (:func:`dynamoxy.testing.load`), once for the tests that share
    the fixture's value. For data that is not made of instances, override :func:`dynamoxy_store`.
    """
    return ()


@pytest.fixture(scope="session")
def dynamoxy_client_options() -> testing.ClientOptions:
    """The options of :func:`dynamoxy_client`, none by default: override it.

    Such as ``table_prefix`` or ``cursor_secret``; the tables have the names that they give.
    """
    return testing.ClientOptions()


@pytest.fixture
def dynamoxy_store(
    request: pytest.FixtureRequest,
    _dynamoxy_seeded: _Seeded,
    dynamoxy_models: Collection[type[Any]],
    dynamoxy_seed: Collection[object],
    dynamoxy_client_options: testing.ClientOptions,
) -> Generator[MemoryStore]:
    """The test's own in-memory store: the tables of ``dynamoxy_models`` with ``dynamoxy_seed`` in them.

    After a test that passed, a fault that no call met, or that still waits for some of its ``times``,
    is an error: what the test meant to try did not happen. One of ``times=None`` (an outage) may stay once it
    fired; remove others on purpose with ``fault.cancel()`` or :func:`dynamoxy.testing.clear_faults`.
    """
    store = _dynamoxy_seeded.snapshot(dynamoxy_models, dynamoxy_seed, dynamoxy_client_options)
    yield store
    if not request.node.stash.get(_PASSED, False):
        return
    unused = [fault for fault in store.pending_faults() if fault.times is not None or not fault.triggered]
    if unused:
        pytest.fail(
            "the test ended before these injected faults were used up (fault.cancel() removes one on purpose):\n"
            + "\n".join(f"  {fault!r}" for fault in unused),
            pytrace=False,
        )


@pytest.fixture
def dynamoxy_client(dynamoxy_store: MemoryStore, dynamoxy_client_options: testing.ClientOptions) -> Client:
    """A client of the test's own store (``dynamoxy_store``), for synchronous and async tests."""
    return testing.memory_client(store=dynamoxy_store, **dynamoxy_client_options)
