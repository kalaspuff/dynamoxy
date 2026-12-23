"""The pytest plugin (dynamoxy.pytest_plugin), in test suites of its own (pytester), as an application runs it."""

from __future__ import annotations

import subprocess
import sys

import pytest

pytest_plugins = ["pytester"]

CONFTEST = """
from collections.abc import Sequence

import pytest

import dynamoxy
from dynamoxy import Attr, field, partition_key

pytest_plugins = ["dynamoxy.pytest_plugin"]


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)


@pytest.fixture(scope="session")
def dynamoxy_models() -> tuple[type[dynamoxy.Model], ...]:
    return (User,)


@pytest.fixture(scope="session")
def dynamoxy_seed() -> Sequence[dynamoxy.Model]:
    return [User(user_id="ada", email="ada@example.com")]
"""

#: Tests that would fail if they saw each other's writes, in any order.
SUITE = """
import asyncio

import pytest

import dynamoxy
from dynamoxy import testing
from conftest import User


@pytest.mark.parametrize("name", ["bob", "eve", "kim", "lee"])
{mark}
async def test_starts_from_the_seed(dynamoxy_client, name):
    users = dynamoxy_client.model(User)
    assert [user.user_id for user in await users.scan().all()] == ["ada"]
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await users.create(User(user_id=name, email="ada@example.com"))
    await users.create(User(user_id=name, email="new@example.com"))
    await users.delete(User.user_id.eq("ada"))


def test_synchronous(dynamoxy_client, dynamoxy_store):
    assert dynamoxy_client.store.items("users") == dynamoxy_store.items("users")
    assert len(testing.items(dynamoxy_client, User)) == 2  # the item and its guard item
    assert asyncio.run(dynamoxy_client.model(User).scan().count()) == 1


@pytest.fixture
def default_client(dynamoxy_client):
    with dynamoxy.use(dynamoxy_client):
        yield


{mark}
async def test_a_default_client(default_client):
    assert await User.get(User.user_id.eq("ada")) is not None
"""

ASYNCIO = "@pytest.mark.asyncio"
ANYIO = "@pytest.mark.anyio"
#: No plugin but the ones a run names, and every warning an error.
BASE = ("-W", "error", "-p", "no:cacheprovider")
STRICT_SCOPE = "asyncio_default_fixture_loop_scope=function"


@pytest.mark.parametrize(
    ("mark", "options"),
    [
        pytest.param("", ("-o", "asyncio_mode=auto", "-o", STRICT_SCOPE), id="asyncio-auto"),
        pytest.param(ASYNCIO, ("-o", "asyncio_mode=strict", "-o", STRICT_SCOPE), id="asyncio-strict"),
        pytest.param(ANYIO, ("-p", "no:asyncio"), id="anyio"),
        pytest.param(ASYNCIO, ("-o", STRICT_SCOPE, "-n", "2"), id="xdist"),
    ],
)
def test_each_test_starts_from_the_seed(pytester: pytest.Pytester, mark: str, options: tuple[str, ...]) -> None:
    backend = "\n\n@pytest.fixture\ndef anyio_backend() -> str:\n    return 'asyncio'\n" if mark == ANYIO else ""
    pytester.makeconftest(CONFTEST + backend)
    pytester.makepyfile(SUITE.format(mark=mark))
    pytester.runpytest_subprocess(*BASE, *options).assert_outcomes(passed=6)


def test_modules_override_the_models_and_the_seed(pytester: pytest.Pytester) -> None:
    pytester.makeconftest(CONFTEST)
    other = """
import pytest

import dynamoxy
from dynamoxy import Attr, partition_key, testing


class Order(dynamoxy.Model, table="orders"):
    order_id: Attr[str] = partition_key()


@pytest.fixture(scope="session")
def dynamoxy_models():
    return (Order,)


@pytest.fixture(scope="session")
def dynamoxy_seed():
    return [Order(order_id="o1"), Order(order_id="o2")]


@pytest.fixture(scope="session")
def dynamoxy_client_options():
    return {"table_prefix": "test-"}


def test_orders(dynamoxy_client):
    assert len(dynamoxy_client.store.items("test-orders")) == 2
    with pytest.raises(dynamoxy.ResourceNotFoundError):
        dynamoxy_client.store.items("test-users")
"""
    users = """
import pytest

from conftest import User
from dynamoxy import testing


@pytest.fixture
def dynamoxy_store(dynamoxy_store):
    testing.load_items(dynamoxy_store, User, [{"user_id": "raw", "email": "raw@example.com"}])
    return dynamoxy_store


@pytest.mark.parametrize("turn", [1, 2])
def test_users(dynamoxy_client, turn):
    assert len(testing.items(dynamoxy_client, User)) == 3
"""
    pytester.makepyfile(test_a_users=users, test_b_orders=other, test_c_users=users)
    pytester.runpytest_subprocess(*BASE, "-p", "no:asyncio").assert_outcomes(passed=5)


def test_faults_that_never_fired_are_errors(pytester: pytest.Pytester) -> None:
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile("""
import asyncio

import pytest

import dynamoxy
from conftest import User
from dynamoxy import testing


def read(client):
    asyncio.run(client.model(User).get(User.user_id.eq("ada")))


def test_fired(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, operation="GetItem", error="throttling")
    read(dynamoxy_client)


def test_an_outage(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, operation="GetItem", error="throttling", times=None)
    with pytest.raises(dynamoxy.ThrottlingError):
        read(dynamoxy_client)


def test_cancelled(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, error="internal").cancel()


def test_never_fired(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, operation="PutItem", error="throttling", times=None)
    read(dynamoxy_client)


def test_fired_too_rarely(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, operation="GetItem", error="throttling", times=2)
    asyncio.run(dynamoxy_client.model(User).scan().all())


def test_failed_before(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, error="internal")
    assert False


def test_skipped(dynamoxy_client):
    testing.inject_fault(dynamoxy_client, error="internal")
    pytest.skip("no news either")
""")
    result = pytester.runpytest_subprocess(*BASE, "-p", "no:asyncio")
    result.assert_outcomes(passed=5, errors=2, failed=1, skipped=1)
    result.stdout.fnmatch_lines(
        ["*ERROR at teardown of test_never_fired*", "*fault.cancel()*", '*operation="PutItem"*']
    )


def test_models_are_asked_for(pytester: pytest.Pytester) -> None:
    pytester.makeconftest('pytest_plugins = ["dynamoxy.pytest_plugin"]')
    pytester.makepyfile("def test_any(dynamoxy_client): ...")
    result = pytester.runpytest_subprocess(*BASE, "-p", "no:asyncio")
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*override the fixture dynamoxy_models in conftest.py*"])


@pytest.mark.parametrize("fixture", ["dynamoxy_models", "dynamoxy_seed"])
def test_a_generator_is_refused_from_the_first_test_on(pytester: pytest.Pytester, fixture: str) -> None:
    pytester.makeconftest(CONFTEST)
    pytester.makepyfile(f"""
import pytest
from conftest import User


@pytest.fixture(scope="session")
def {fixture}():
    return (value for value in [User])


@pytest.mark.parametrize("turn", [1, 2])
def test_any(dynamoxy_client, turn): ...
""")
    result = pytester.runpytest_subprocess(*BASE, "-p", "no:asyncio")
    result.assert_outcomes(errors=2)
    result.stdout.fnmatch_lines([f"*the fixture {fixture} must return a list or tuple, not generator*"])


def test_the_plugin_is_opt_in(pytester: pytest.Pytester) -> None:
    pytester.makepyfile("def test_any(dynamoxy_client): ...")
    result = pytester.runpytest_subprocess(*BASE, "-p", "no:asyncio")
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*fixture 'dynamoxy_client' not found*"])


def test_dynamoxy_does_not_import_pytest() -> None:
    code = "import sys, dynamoxy, dynamoxy.testing; assert 'pytest' not in sys.modules"
    subprocess.run([sys.executable, "-c", code], check=True)
