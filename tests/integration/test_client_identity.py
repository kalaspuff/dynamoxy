"""A client keeps the identity it connected with, whatever changes around it (ADR 0063).

Two clients of one process, each with an identity of its own: the environment names the second one's by
the time the first renews its credentials. A fake AWS for each identity tells whose keys signed a request.
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from tests.credential_sources import Environment, FakeAws, FakeDynamoDB, running

HOME = ("HOME", "USERPROFILE")
Set = Callable[[str, str], None]


class Identity(Environment):
    """An identity ``name``: a home directory, a fake AWS and keys of its own (``<name>...``)."""

    def __init__(self, name: str, setenv: Set, home: Path, aws: FakeAws) -> None:
        self.name = name
        aws.prefix = name
        super().__init__(setenv, home, aws)

    def use_environment(self) -> None:
        self.setenv("AWS_ACCESS_KEY_ID", f"AKID{self.name}X9999999999999")
        self.setenv("AWS_SECRET_ACCESS_KEY", "secret")

    def use_keys_of_a_file(self, name: str = "default") -> None:
        text = f"[{name}]\naws_access_key_id = AKID{self.name}X9999999999999\naws_secret_access_key = secret\n"
        (self.home / ".aws" / "credentials").write_text(text)

    def use_own_files(self) -> None:
        """The files of ``AWS_CONFIG_FILE`` and ``AWS_SHARED_CREDENTIALS_FILE``."""
        self.use_process()
        self.setenv("AWS_CONFIG_FILE", str(self.home / ".aws" / "config"))
        self.setenv("AWS_SHARED_CREDENTIALS_FILE", str(self.home / ".aws" / "credentials"))


#: What a client can take its credentials from, and which of its settings the environment holds.
IDENTITIES: dict[str, Callable[[Identity], None]] = {
    "environment": Identity.use_environment,
    "keys-of-a-file": Identity.use_keys_of_a_file,
    "files": Identity.use_own_files,
    "container": Identity.use_container,
    "pod-identity": Identity.use_pod_identity,
    "instance": Identity.use_instance,
    "web-identity": Identity.use_web_identity,
    "assumed-role": Identity.use_assumed_role,
    "sso": Identity.use_sso,
}


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("AWS_") or name.lower().endswith("_proxy"):
            monkeypatch.delenv(name)


@pytest.fixture
def dynamodb() -> Iterator[FakeDynamoDB]:
    with running(FakeDynamoDB()) as server:
        yield server


@pytest.fixture
def make(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Callable[[str], Identity]]:
    servers: list[FakeAws] = []

    def identity(name: str) -> Identity:
        for variable in list(os.environ):
            if variable.startswith("AWS_"):
                monkeypatch.delenv(variable)
        servers.append(FakeAws(lifetime=2.0))
        return Identity(name, monkeypatch.setenv, tmp_path / name, servers[-1])

    yield identity
    for server in servers:
        server.close()


def connect(dynamodb: FakeDynamoDB, **options: Any) -> dynamoxy.Client:
    retry = dynamoxy.RetryPolicy(max_attempts=2, base_delay=0.01)
    return dynamoxy.Client(region="eu-west-1", endpoint_url=dynamodb.url, retry=retry, **options)


def names(keys: list[str]) -> set[str]:
    return {key.removeprefix("AKID").rstrip("0123456789").removesuffix("X").rstrip("0123456789") for key in keys}


async def use(client: dynamoxy.Client, table: str, until: Callable[[], bool], limit: float = 20.0) -> None:
    async with asyncio.timeout(limit):
        while not until():
            await client.table(table).get({"id": "a"})
            await asyncio.sleep(0.02)


@pytest.mark.parametrize("source", IDENTITIES)
async def test_two_clients_keep_their_identities_when_the_environment_changes(
    source: str, make: Callable[[str], Identity], dynamodb: FakeDynamoDB
) -> None:
    expires = source not in ("environment", "keys-of-a-file")
    IDENTITIES[source](make("ada"))
    async with connect(dynamodb) as ada:
        await ada.table("a").get({"id": "a"})
        IDENTITIES[source](make("bob"))
        async with connect(dynamodb) as bob:
            await bob.table("b").get({"id": "a"})
            make("eve").use_environment()  # comes first in every chain
            if not expires:  # asked for again when they are refused
                dynamodb.revoked.update(dynamodb.keys)
                for client, table in ((ada, "a"), (bob, "b")):
                    with pytest.raises(dynamoxy.AccessDeniedError):
                        await client.table(table).get({"id": "a"})
                dynamodb.revoked.clear()
            wanted = 3 if expires else 1
            if source == "files" and sys.platform == "win32":
                # Their credential_process cannot get its environment back from cmd.exe: nobody else's instead.
                await asyncio.sleep(2.1)
                for client, table in ((ada, "a"), (bob, "b")):
                    with pytest.raises(dynamoxy.CredentialsError, match="ran in another environment"):
                        await client.table(table).get({"id": "a"})
            else:
                for client, table in ((ada, "a"), (bob, "b")):
                    await use(client, table, lambda table=table: len(set(dynamodb.signed[table])) >= wanted)
    assert (names(dynamodb.signed["a"]), names(dynamodb.signed["b"])) == ({"ada"}, {"bob"})
    # What the application asks for on purpose: a new client is who the environment says now.
    async with connect(dynamodb) as eve:
        await eve.table("e").get({"id": "a"})
    assert names(dynamodb.signed["e"]) == {"eve"}


async def test_the_profile_that_the_environment_names_is_kept(
    make: Callable[[str], Identity], dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = make("ada")
    identity.config(
        "[profile base]\naws_access_key_id = AKIABASE\naws_secret_access_key = base\n"
        "[profile a]\nrole_arn = arn:aws:iam::123456789012:role/a\nsource_profile = base\n"
        "[profile b]\nrole_arn = arn:aws:iam::210987654321:role/b\nsource_profile = base\n"
    )
    monkeypatch.setenv("AWS_PROFILE", "a")
    async with connect(dynamodb) as client:
        await client.connect()
        monkeypatch.setenv("AWS_PROFILE", "b")  # before the first load, too
        await use(client, "a", lambda: len(set(dynamodb.signed.get("a", []))) >= 3)
        async with connect(dynamodb) as other:
            await other.table("b").get({"id": "a"})
    assert set(identity.aws.roles) == {"arn:aws:iam::123456789012:role/a", "arn:aws:iam::210987654321:role/b"}
    assert identity.aws.roles.count("arn:aws:iam::210987654321:role/b") == 1, "the other client's one load"


def assumed(role: str, extra: str = "") -> str:
    return (
        "[profile base]\naws_access_key_id = AKIABASE\naws_secret_access_key = base\n"
        f"[profile app]\nrole_arn = {role}\nsource_profile = base\n{extra}"
    )


ROLE = "arn:aws:iam::123456789012:role/app"
OTHER = "arn:aws:iam::210987654321:role/app"


@pytest.mark.parametrize(
    ("then", "says"),
    [
        ("", "the container credentials endpoint"),  # emptied while a tool writes it anew
        (assumed(OTHER), "says another identity"),
        (assumed(ROLE, "external_id = other\n"), "says another identity"),
        ("[profile app]\naws_access_key_id = AKIAEVE\naws_secret_access_key = eve\n", "says another identity"),
        (f'[profile app]\ncredential_process = "{sys.executable}" --version\n', "credential_process failed"),
    ],
)
async def test_a_profile_that_becomes_somebody_else_is_not_followed(
    then: str, says: str, make: Callable[[str], Identity], dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = make("container")
    uri = os.environ["AWS_ENDPOINT_URL_STS"]
    identity = make("ada")
    monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{uri}/creds")
    monkeypatch.setenv("AWS_PROFILE", "app")
    identity.config(assumed(ROLE))
    async with connect(dynamodb) as client:
        table = client.table("a")
        await table.get({"id": "a"})
        expiry = time.time() + identity.aws.lifetime
        identity.config(then)
        while time.time() < expiry - 0.3:  # they are valid: no call fails
            await table.get({"id": "a"})
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.5)
        with pytest.raises(dynamoxy.CredentialsError, match=says) as caught:
            await table.get({"id": "a"})
        assert caught.value.retryable, "as if the source were away"
        identity.config(assumed(ROLE))
        await use(client, "a", lambda: len(set(dynamodb.signed["a"])) >= 2)
    assert names(dynamodb.signed["a"]) == {"ada"}
    assert set(identity.aws.roles) <= {ROLE, OTHER}
    del other


async def test_keys_renewed_in_place_are_the_same_identity(
    make: Callable[[str], Identity], dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = make("ada")
    credentials = identity.home / ".aws" / "credentials"

    def write(key: str, extra: str = "") -> None:
        text = f"[default]\naws_access_key_id = {key}\naws_secret_access_key = secret\n"
        credentials.write_text(f"{text}{extra}")

    write("AKIAONE", "aws_account_id = 123456789012\n")
    async with connect(dynamodb) as client:
        table = client.table("a")
        await table.get({"id": "a"})
        dynamodb.revoked.add("AKIAONE")
        # Other lines that a tool writes next to the keys say nothing of who they are.
        write("AKIATWO", "aws_account_id = 123456789012\nx_security_token_expires = 2030-01-01T00:00:00Z\n")
        await table.get({"id": "a"})
        assert dynamodb.signed["a"] == ["AKIAONE", "AKIATWO"]
    write("AKIAONE", "aws_account_id = 123456789012\n")
    dynamodb.revoked.clear()
    async with connect(dynamodb) as client:
        table = client.table("a")
        await table.get({"id": "a"})
        dynamodb.revoked.add("AKIAONE")
        write("AKIAEVE", "aws_account_id = 210987654321\n")
        # These keys never expire, so this is when the application hears of it.
        with pytest.raises(dynamoxy.CredentialsError, match=r"another AWS account than the client's.* new client"):
            await table.get({"id": "a"})
    assert "AKIAEVE" not in dynamodb.keys + dynamodb.refused


async def test_a_command_runs_in_the_environment_that_the_client_connected_in(
    make: Callable[[str], Identity], dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A credential_process inherits the environment, and may go by what it says.
    identity = make("")
    identity.use_process()
    script = identity.home / "process.py"
    script.write_text(script.read_text().replace("AKID{", "AKID{os.environ.get('AWS_ROLE_ARN', 'ada')}{"))
    async with connect(dynamodb) as client:
        await client.table("a").get({"id": "a"})
        monkeypatch.setenv("AWS_ROLE_ARN", "eve")
        if sys.platform == "win32":  # cmd.exe cannot give it back: refused, as a secret is below
            await asyncio.sleep(2.1)
            with pytest.raises(dynamoxy.CredentialsError, match="ran in another environment"):
                await client.table("a").get({"id": "a"})
        else:
            await use(client, "a", lambda: len(set(dynamodb.signed["a"])) >= 3)
        assert names(dynamodb.signed["a"]) == {"ada"}
    # What cannot be given back without showing it in the list of processes: a token.
    monkeypatch.delenv("AWS_ROLE_ARN")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "of ada")
    async with connect(dynamodb) as client:
        await client.table("b").get({"id": "a"})
        monkeypatch.setenv("AWS_SESSION_TOKEN", "of eve")
        await asyncio.sleep(2.1)
        with pytest.raises(dynamoxy.CredentialsError, match="credential_process ran in another environment") as caught:
            await client.table("b").get({"id": "a"})
        assert caught.value.retryable
        assert "of ada" not in str(caught.value)
        monkeypatch.setenv("AWS_SESSION_TOKEN", "of ada")
        await use(client, "b", lambda: len(set(dynamodb.signed["b"])) >= 2)
