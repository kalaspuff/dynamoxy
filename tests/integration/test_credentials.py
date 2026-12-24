"""Credentials that expire, and sources of them that are slow, down or wrong (ADR 0063).

Against fake sources (``tests/credential_sources.py``), whose credentials last a second or two: the
policy itself is tested with a paused clock in ``crates/dynamoxy-core/src/backend/aws/credentials_tests.rs``.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from dynamoxy import testing
from dynamoxy.expressions import F
from tests.credential_sources import LEAK, SECRET, SOURCES, Environment, FakeAws, FakeDynamoDB, running

ROOT = Path(__file__).parents[2]
# Windows tries a refused connection to this host again for two seconds: the SDK's connect timeout ends first.
UNREACHABLE = "(could not be reached|did not answer in time)" if sys.platform == "win32" else "could not be reached"


class Note(dynamoxy.Model, table="notes"):
    id: str = dynamoxy.partition_key()
    text: str = ""


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("AWS_") or name.lower().endswith("_proxy"):
            monkeypatch.delenv(name)


@pytest.fixture
def aws() -> Iterator[FakeAws]:
    with running(FakeAws(lifetime=3600)) as server:
        yield server


@pytest.fixture
def dynamodb() -> Iterator[FakeDynamoDB]:
    with running(FakeDynamoDB()) as server:
        yield server


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, aws: FakeAws) -> Environment:
    return Environment(monkeypatch.setenv, tmp_path / "home", aws)


def connect(dynamodb: FakeDynamoDB, *, attempts: int = 1, **options: Any) -> dynamoxy.Client:
    retry = dynamoxy.RetryPolicy(max_attempts=attempts, base_delay=0.01)
    return dynamoxy.Client(region="eu-west-1", endpoint_url=dynamodb.url, retry=retry, **options)


async def wait_until(condition: Callable[[], bool], timeout: float = 30.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():  # noqa: ASYNC110 - a counter of another thread
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("source", SOURCES)
async def test_calls_go_on_while_a_source_renews_its_credentials(
    source: str, environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.lifetime = 2.0
    SOURCES[source](environment)
    done = False

    async def work(client: dynamoxy.Client) -> None:
        while not done:
            await client.table("notes").get({"id": "a"})  # any error fails the test
            await asyncio.sleep(0.01)

    async with connect(dynamodb) as client, asyncio.TaskGroup() as group:
        for _ in range(10):
            group.create_task(work(client))
        await wait_until(lambda: dynamodb.distinct >= 3)
        done = True
    assert aws.most_at_once <= 1, "one load at a time, whatever the number of calls"
    assert not [request for request in dynamodb.requests if "GetItem" not in request]
    if source == "sso":
        assert aws.requests.count("POST /token") == 1, "the session's token is renewed once, and kept"


@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_a_source_that_fails_does_not_touch_calls_with_valid_credentials(
    mode: str, environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.lifetime = 4.0
    environment.use_container()
    async with connect(dynamodb, attempts=4) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        expiry = time.monotonic() + aws.lifetime
        aws.mode = mode
        asked = len(aws.requests)
        while time.monotonic() < expiry - 0.5:
            async with asyncio.timeout(1):  # far less than the source takes to fail
                await table.get({"id": "a"})
            await asyncio.sleep(0.01)
        assert dynamodb.distinct == 1
        assert len(aws.requests) > asked, "it was asked for others meanwhile"
        aws.mode = "ok"
        await wait_until(lambda: time.monotonic() > expiry)
        await table.get({"id": "a"})
        assert dynamodb.distinct == 2


async def test_a_call_that_is_given_up_leaves_the_load_to_the_others(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.mode = "hang"
    environment.use_container()
    async with connect(dynamodb) as client:
        table = client.table("notes")
        first = asyncio.create_task(table.get({"id": "a"}))
        await wait_until(lambda: len(aws.requests) == 1)
        others = [asyncio.create_task(table.get({"id": "a"})) for _ in range(5)]
        with dynamoxy.deadline(0.2), pytest.raises(dynamoxy.CredentialsError, match="deadline"):
            await table.get({"id": "a"})
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        aws.mode = "ok"
        await asyncio.gather(*others)
        assert (len(aws.requests), aws.loads) == (1, 1)


async def test_the_first_call_says_that_the_credentials_were_slow(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.mode = "hang"
    environment.use_container()
    async with connect(dynamodb, timeout=0.3) as client:
        with pytest.raises(dynamoxy.CredentialsError) as caught:
            await client.table("notes").update({"id": "a"}, F("n").add(1))
        assert caught.value.retryable
        text = str(caught.value)
        assert "did not arrive within 0.3 seconds (timeout)" in text
        assert f"the container credentials endpoint at {aws.host} has not answered for" in text
        assert "nothing was sent to DynamoDB" in text
        aws.mode = "ok"
        await wait_until(lambda: aws.loads == 1)
        await client.table("notes").get({"id": "a"})
    assert dynamodb.requests == ["DynamoDB_20120810.GetItem"]


async def test_many_new_clients_at_once(environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB) -> None:
    environment.use_web_identity()
    aws.rotate = None

    async def one() -> None:
        async with connect(dynamodb) as client:
            await asyncio.gather(*(client.table("notes").get({"id": "a"}) for _ in range(3)))

    await asyncio.gather(*(one() for _ in range(20)))
    assert aws.loads == 20


SAYS_A_SECRET = f"import sys; sys.stderr.write('{SECRET}'); print('{SECRET}'); sys.exit("


@pytest.mark.parametrize(
    ("source", "mode", "retryable", "says"),
    [
        (None, "ok", False, "no source provides any"),
        ("missing", "ok", False, "profile `nowhere` was not defined"),
        ("container", "down", True, r"the container credentials endpoint at 127\.0\.0\.1:\d+ answered 500"),
        ("container", "denied", False, r"the container credentials endpoint at 127\.0\.0\.1:\d+ answered 403"),
        (
            "container",
            "closes",
            True,
            r"endpoint at \S+ did not answer: connection closed before the answer was complete",
        ),
        ("web-identity", "down", True, r"AWS STS at 127\.0\.0\.1:\d+ answered 500"),
        ("web-identity", "denied", False, "403 AccessDenied: Not authorized to perform sts:AssumeRoleWithWebIdentity"),
        ("assumed-role", "denied", False, "403 AccessDenied: Not authorized to perform sts:AssumeRole"),
        ("instance", "down", True, r"the EC2 instance metadata service at 127\.0\.0\.1:\d+ answered 500"),
        ("sso", "denied", False, "run `aws sso login`"),
        ("sso-expired", "ok", False, "run `aws sso login`"),
        ("sso-legacy-signed-out", "ok", False, "run `aws sso login`"),
        ("unreachable", "ok", True, f"the container credentials endpoint at .* {UNREACHABLE}"),
        ("forbidden-url", "ok", False, "AWS_CONTAINER_CREDENTIALS_FULL_URI .* cannot be used"),
        ("no-token-file", "ok", False, "a file with a token .* cannot be read"),
        ("process-fails", "ok", False, "credential_process failed: it ended with exit (status|code): 3"),
        ("process-babbles", "ok", False, "credential_process failed: it printed something else than credentials"),
    ],
)
async def test_failures_say_what_to_do_and_no_secret(
    source: str | None,
    mode: str,
    retryable: bool,
    says: str,
    environment: Environment,
    aws: FakeAws,
    dynamodb: FakeDynamoDB,
) -> None:
    aws.mode = mode
    match source:
        case None:
            pass
        case "missing":
            environment.config("[profile other]\nregion = eu-west-1\n")
            environment.setenv("AWS_PROFILE", "nowhere")
        case "unreachable":
            environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:1/creds?id={SECRET}")
        case "forbidden-url":
            environment.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://192.0.2.1/creds?id={SECRET}")
        case "no-token-file":
            environment.use_web_identity()
            environment.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(environment.home / "gone"))
        case "sso-expired":
            environment.use_sso()
            for path in (environment.home / ".aws" / "sso" / "cache").iterdir():
                path.unlink()
        case "sso-legacy-signed-out":  # a profile without an sso-session section
            environment.config(
                "[profile app]\nsso_region = eu-west-1\nsso_start_url = https://corp.awsapps.com/start\n"
                "sso_account_id = 123456789012\nsso_role_name = app\n"
            )
            environment.setenv("AWS_PROFILE", "app")
        case "process-fails":
            environment.use_process(SAYS_A_SECRET + "3)")
        case "process-babbles":
            environment.use_process(SAYS_A_SECRET + "0)")
        case _:
            SOURCES[source](environment)
    async with connect(dynamodb, timeout=30) as client:
        note = Note(id="a")
        with pytest.raises(dynamoxy.CredentialsError, match=says) as caught:
            await client.model(Note).save(note)
        error = caught.value
        assert error.retryable is retryable
        for text in (str(error), repr(error), str(error.message)):
            assert SECRET not in text
            assert "{" not in text, "no dump of Rust structures"
            assert "\n" not in text
        assert not dynamodb.requests
    # Nothing was sent, so nothing is left to settle: the next save is an ordinary one. By a new client, as
    # this one keeps the environment that it connected in.
    environment.setenv("AWS_ACCESS_KEY_ID", "AKIANOW")
    environment.setenv("AWS_SECRET_ACCESS_KEY", "now")
    async with connect(dynamodb, timeout=30) as client:
        await client.model(Note).save(note)
        assert dynamodb.requests == ["DynamoDB_20120810.PutItem"]


async def test_an_outage_of_sso_is_no_ended_session(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    # The access token in the cache has expired, and its refresh token would give another.
    environment.use_sso(token_expires_in=-60)
    aws.token = "renewed"
    async with connect(dynamodb) as client:
        # Without another access token, the SDK sends the expired one, which is refused.
        for mode, status in (("no refresh", 500), ("down", 500), ("throttled", 429)):
            aws.mode = mode
            with pytest.raises(dynamoxy.CredentialsError, match=rf"\(SSO\) at .* answered {status}") as caught:
                await client.table("notes").get({"id": "a"})
            assert caught.value.retryable
            assert "aws sso login" not in str(caught.value)
            assert "Unauthorized" not in str(caught.value), "that is the portal's word"
        aws.mode = "denied"  # the refresh token has expired as well
        with pytest.raises(dynamoxy.CredentialsError, match="run `aws sso login`") as caught:
            await client.table("notes").get({"id": "a"})
        assert not caught.value.retryable
        aws.mode = "ok"
        await client.table("notes").get({"id": "a"})


async def test_an_sso_token_service_that_hangs_is_no_ended_session(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    environment.use_sso(token_expires_in=-60)
    aws.token = "renewed"
    aws.mode = "no refresh, hangs"
    # The SDK gives up after three requests of six seconds.
    async with connect(dynamodb, timeout=40) as client:
        with pytest.raises(dynamoxy.CredentialsError, match=r"\(SSO\) at .* did not answer in time") as caught:
            await client.table("notes").get({"id": "a"})
        assert caught.value.retryable
        assert "aws sso login" not in str(caught.value)


@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_a_call_with_refused_credentials_says_that_their_source_is_away(
    mode: str, environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    environment.use_container()
    async with connect(dynamodb, attempts=3, timeout=2.0) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        dynamodb.revoked.update(dynamodb.keys)
        dynamodb.requests.clear()
        aws.mode = mode
        with pytest.raises(dynamoxy.CredentialsError, match="container credentials endpoint") as caught:
            await table.update({"id": "a"}, F("n").add(1))
        assert caught.value.retryable
        assert "nothing was sent" not in str(caught.value)
        assert mode == "down" or "DynamoDB refused the ones before" in str(caught.value)
        assert len(dynamodb.requests) == 1, "the refused keys are not sent again"
        aws.mode = "ok"
        await table.update({"id": "a"}, F("n").add(1))


async def test_a_call_that_was_not_refused_does_not_wait_for_a_source_that_hangs(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    environment.use_container()
    async with connect(dynamodb, attempts=2, timeout=10.0) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        aws.mode = "hang"
        dynamodb.revoked.update(dynamodb.keys)
        refused = asyncio.create_task(table.get({"id": "a"}))
        await wait_until(lambda: len(aws.requests) == 2)
        dynamodb.revoked.clear()  # it was a mistake of the moment
        async with asyncio.timeout(5):
            await table.get({"id": "a"})
        assert not refused.done()
        aws.mode = "ok"
        await refused
    assert dynamodb.distinct == 2


async def test_expired_credentials_do_not_replace_valid_ones(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.lifetime = 4.0
    environment.use_container()
    async with connect(dynamodb) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        aws.lifetime = -60.0
        await use_until(lambda: aws.loads >= 3, table)
        assert not dynamodb.refused
        aws.lifetime = 3600
        await use_until(lambda: dynamodb.distinct == 2, table)


async def use_until(condition: Callable[[], bool], table: dynamoxy.Table) -> None:
    async with asyncio.timeout(30):
        while not condition():
            await table.get({"id": "a"})  # any error fails the test
            await asyncio.sleep(0.01)


async def test_a_call_tries_again_while_the_source_recovers(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    # `down` for longer than one load, whose three requests the SDK sends within about two seconds.
    aws.mode = "down"
    environment.use_container()
    async with connect(dynamodb, attempts=5) as client:
        call = asyncio.create_task(client.table("notes").update({"id": "a"}, F("n").add(1)))
        await wait_until(lambda: len(aws.requests) >= 4)
        aws.mode = "ok"
        await call
    assert dynamodb.requests == ["DynamoDB_20120810.UpdateItem"]


@pytest.mark.parametrize("refusal", ["ExpiredTokenException", "UnrecognizedClientException"])
async def test_refused_credentials_are_loaded_again_once(
    refusal: str, environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    dynamodb.refusal = refusal
    environment.use_container()
    async with connect(dynamodb, attempts=2) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        dynamodb.revoked.update(dynamodb.keys)
        dynamodb.requests.clear()
        # Not an update that may be sent twice after a lost answer: the refusal applied nothing.
        await asyncio.gather(*(table.update({"id": str(n)}, F("n").add(1)) for n in range(10)))
        assert (aws.loads, dynamodb.distinct) == (2, 2)
        assert len(dynamodb.requests) == 10 + len(dynamodb.refused) <= 20


async def test_refused_credentials_are_loaded_again_for_the_next_call_and_batch(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    environment.use_container()
    async with connect(dynamodb, attempts=1) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        dynamodb.revoked.update(dynamodb.keys)
        with pytest.raises(dynamoxy.AccessDeniedError) as caught:
            await table.get({"id": "a"})
        assert caught.value.retryable, "another call gets others"
        await table.get({"id": "a"})
        assert aws.loads == 2
    async with connect(dynamodb, attempts=1) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        dynamodb.revoked.update(dynamodb.keys)
        await table.batch_write(puts=[{"id": str(n)} for n in range(25)])
        assert aws.loads == 4


async def test_a_refusal_of_every_credential_does_not_hammer_the_source(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    # As STS, the source hands out new keys at each load; DynamoDB refuses them all.
    environment.use_container()
    async with connect(dynamodb, attempts=4) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        dynamodb.refuse_all = True
        started = time.monotonic()
        for _ in range(10):
            calls = [table.get({"id": str(n)}) for n in range(20)]
            for error in await asyncio.gather(*calls, return_exceptions=True):
                assert isinstance(error, dynamoxy.AccessDeniedError)
        # The first, one for the refusal, and more only on a machine so slow that the rest of 10 s passed.
        assert aws.loads <= 2 + (time.monotonic() - started) / 10


@pytest.mark.parametrize("mode", ["down", "hang"])
async def test_retry_timeouts_off_ends_a_call_that_got_no_credentials(
    mode: str,
    environment: Environment,
    aws: FakeAws,
    dynamodb: FakeDynamoDB,
    caplog: pytest.LogCaptureFixture,
) -> None:
    aws.mode = mode
    environment.use_container()
    retry = dynamoxy.RetryPolicy(max_attempts=3, base_delay=0.01, retry_timeouts=False)
    timeout = 0.3 if mode == "hang" else 30
    async with dynamoxy.Client(region="eu-west-1", endpoint_url=dynamodb.url, retry=retry, timeout=timeout) as client:
        with pytest.raises(dynamoxy.CredentialsError) as caught:
            await client.table("notes").get({"id": "a"})
        assert (caught.value.attempts, caught.value.retryable) == (1, True)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as unprocessed:
            await client.table("notes").batch_write(puts=[{"id": "a"}])
        assert isinstance(unprocessed.value.error, dynamoxy.CredentialsError)
    assert "reason=retry_timeouts" in caplog.text, "the batch has no other round"


async def test_a_batch_whose_time_ran_out_waiting_for_credentials_says_so(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB, caplog: pytest.LogCaptureFixture
) -> None:
    aws.mode = "hang"
    environment.use_container()
    retry = dynamoxy.RetryPolicy(retry_timeouts=False, total_timeout=0.3)
    async with dynamoxy.Client(region="eu-west-1", endpoint_url=dynamodb.url, retry=retry) as client:
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await client.table("notes").batch_write(puts=[{"id": "a"}])
        assert isinstance(caught.value.error, dynamoxy.CredentialsError)
    assert "reason=total_timeout" in caplog.text


async def test_waiting_for_credentials_takes_nothing_from_the_retry_budget(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    # A budget of one retry: what one call took would be missing for the others.
    environment.use_container()
    retry = dynamoxy.RetryPolicy(max_attempts=5, base_delay=0.01, budget=14)
    async with dynamoxy.Client(region="eu-west-1", endpoint_url=dynamodb.url, retry=retry, timeout=30) as client:
        table = client.table("notes")
        aws.mode = "down"
        calls = [asyncio.create_task(table.get({"id": str(n)})) for n in range(20)]
        await wait_until(lambda: len(aws.requests) >= 4)  # after a failed load, of three requests
        aws.mode = "ok"
        await asyncio.gather(*calls)
        # Nor does the one retry after a refusal, which every call in flight needs at once.
        dynamodb.revoked.update(dynamodb.keys)
        await asyncio.gather(*(table.get({"id": str(n)}) for n in range(20)))
        assert len(dynamodb.refused) > 1


async def test_refused_credentials_without_a_replacement_end_the_call(
    environment: Environment, dynamodb: FakeDynamoDB
) -> None:
    dynamodb.revoked.add("AKIAOLD")
    # The chain's: they are asked for once more, which brings the same.
    environment.setenv("AWS_ACCESS_KEY_ID", "AKIAOLD")
    environment.setenv("AWS_SECRET_ACCESS_KEY", "old")
    async with connect(dynamodb, attempts=4) as client:
        for requests in (2, 3):
            with pytest.raises(dynamoxy.AccessDeniedError, match="ExpiredTokenException") as caught:
                await client.table("notes").get({"id": "a"})
            assert not caught.value.retryable
            assert len(dynamodb.requests) == requests
        with pytest.raises(dynamoxy.UnprocessedItemsError):
            await client.table("notes").batch_write(puts=[{"id": "a"}])
        assert len(dynamodb.requests) == 4
    # Static ones: never.
    dynamodb.requests.clear()
    async with connect(dynamodb, attempts=4, credentials=dynamoxy.Credentials("AKIAOLD", "old")) as client:
        with pytest.raises(dynamoxy.AccessDeniedError) as caught:
            await client.table("notes").get({"id": "a"})
        assert not caught.value.retryable
        assert len(dynamodb.requests) == 1


async def test_keys_renewed_in_the_credentials_file_are_read(environment: Environment, dynamodb: FakeDynamoDB) -> None:
    def write(key: str) -> None:
        text = f"[default]\naws_access_key_id = {key}\naws_secret_access_key = secret\n"
        (environment.home / ".aws" / "credentials").write_text(text)

    write("AKIAOLD")
    async with connect(dynamodb, attempts=2) as client:
        await client.table("notes").get({"id": "a"})
        dynamodb.revoked.add("AKIAOLD")
        write("AKIANEW")
        await client.table("notes").get({"id": "a"})
    assert dynamodb.keys == ["AKIAOLD", "AKIANEW"]


async def test_requests_for_metadata_and_this_host_pass_by_the_proxy(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment.use_container()
    with running(FakeDynamoDB()) as proxy:
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            environment.setenv(name, proxy.url)
        # DynamoDB's requests do go to the proxy, which answers them itself here.
        async with connect(dynamodb) as client:
            await client.table("notes").get({"id": "a"})
        assert (aws.loads, proxy.requests) == (1, ["DynamoDB_20120810.GetItem"])
        proxy.requests.clear()
        # Nothing answers at these addresses, or another cloud's metadata service, which knows no role (404).
        for variable in ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_EC2_METADATA_DISABLED"):
            monkeypatch.delenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", raising=False)
            environment.setenv(variable, "/creds" if "URI" in variable else "false")
            async with connect(dynamodb, timeout=0.3) as client:
                with pytest.raises(dynamoxy.CredentialsError, match=r"169\.254\.|no source provides any"):
                    await client.table("notes").get({"id": "a"})
            monkeypatch.delenv(variable)
        assert not proxy.requests


async def test_the_clients_endpoint_is_not_that_of_sts(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment.use_web_identity()
    monkeypatch.delenv("AWS_ENDPOINT_URL_STS")
    with running(FakeDynamoDB()) as proxy:
        environment.setenv("HTTPS_PROXY", proxy.url)  # so that nothing leaves this host
        async with connect(dynamodb, timeout=0.5) as client:
            with pytest.raises(dynamoxy.CredentialsError):
                await client.table("notes").get({"id": "a"})
        assert set(proxy.requests) == {"CONNECT sts.eu-west-1.amazonaws.com:443"}
    assert not dynamodb.requests


async def test_a_process_that_hangs_blocks_nobody_else(environment: Environment, dynamodb: FakeDynamoDB) -> None:
    environment.use_process("import time; time.sleep(3)")
    static = dynamoxy.Credentials("AKIASTATIC", "static")
    async with connect(dynamodb, timeout=1.0) as hanging, connect(dynamodb, credentials=static) as other:
        # More than there are runtime threads.
        calls = [asyncio.create_task(hanging.table("notes").get({"id": "a"})) for _ in range(32)]
        await asyncio.sleep(0.2)
        async with asyncio.timeout(0.7):
            await other.table("notes").get({"id": "a"})
        for error in await asyncio.gather(*calls, return_exceptions=True):
            assert isinstance(error, dynamoxy.CredentialsError)
            assert "credential_process" in str(error)


SCRIPT = """
import asyncio, sys, dynamoxy

async def main():
    async with dynamoxy.Client(region="eu-west-1", endpoint_url=sys.argv[1]) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        print("ready", flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        await table.get({"id": "a"})
    print("done", flush=True)

asyncio.run(main())
"""


def _run(dynamodb: FakeDynamoDB) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-c", SCRIPT, dynamodb.url],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        cwd=ROOT,
    )


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGSTOP")
def test_a_process_frozen_past_the_expiry_works_at_its_first_call(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    # As AWS Lambda freezes a function between two invocations.
    aws.lifetime = 1.5
    environment.use_container()
    with _run(dynamodb) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        os.kill(process.pid, signal.SIGSTOP)
        time.sleep(1.6)
        process.stdin.write("\n")
        process.stdin.flush()
        os.kill(process.pid, signal.SIGCONT)
        assert process.stdout.readline() == "done\n"
    assert process.returncode == 0
    assert (dynamodb.distinct, dynamodb.refused) == (2, [])


def test_the_process_ends_while_a_load_hangs(environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB) -> None:
    aws.lifetime = 1.0
    environment.use_container()
    with _run(dynamodb) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        aws.mode = "hang"
        time.sleep(0.6)  # the next call starts a load, and does not wait for it
        started = time.monotonic()
        process.stdin.write("\n")
        process.stdin.flush()
        process.stdout.read()
        assert process.wait(30) in (0, 1)  # 1: a machine so slow that the credentials had expired
        assert time.monotonic() - started < 25


FORK = """
import asyncio, os, sys, dynamoxy

async def get(client):
    return await client.table("notes").get({"id": "a"})

def connect():
    return dynamoxy.Client(region="eu-west-1", endpoint_url=sys.argv[1], timeout=20)

async def main():
    client = connect()
    await get(client)
    sys.stdout.write("ready\\n")
    sys.stdout.flush()
    sys.stdin.readline()
    await get(client)  # starts a load that hangs
    return client

client = asyncio.run(main())
pid = os.fork()
if pid == 0:
    try:
        asyncio.run(get(client))
    except dynamoxy.ShutdownError:
        pass
    else:
        os._exit(3)
    del client  # with the load that runs in the parent
    os.environ["AWS_ACCESS_KEY_ID"] = "AKIACHILD"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "child"
    asyncio.run(get(connect()))
    os._exit(0)
print("child", os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), flush=True)
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork()")
def test_a_fork_while_a_load_hangs(environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB) -> None:
    aws.lifetime = 4.0
    environment.use_container()
    command = [sys.executable, "-W", "ignore::DeprecationWarning", "-c", FORK, dynamodb.url]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd=ROOT) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stdout.readline() == "ready\n"
        aws.mode = "hang"
        time.sleep(2.2)  # past half of the lifetime
        process.stdin.write("\n")
        process.stdin.flush()
        assert process.stdout.read() == "child 0\n"
    assert process.returncode == 0


#: The field ``source`` of events, for each of ``SOURCES``.
SOURCE_NAMES = {
    "container": "container",
    "pod-identity": "container",
    "instance": "instance",
    "web-identity": "web_identity",
    "missing-profile": "container",
    "assumed-role": "profile",
    "sso": "profile",
    "process": "profile",
}


@pytest.mark.parametrize("mode", ["leaks", "babbles"])
@pytest.mark.parametrize("source", SOURCES)
async def test_a_failed_renewal_is_an_event_without_anything_the_source_said(
    source: str,
    mode: str,
    environment: Environment,
    aws: FakeAws,
    dynamodb: FakeDynamoDB,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("DEBUG", logger="dynamoxy")
    aws.lifetime = 6.0
    SOURCES[source](environment)
    script = environment.home / "process.py"
    works = script.read_text() if script.exists() else ""
    async with connect(dynamodb) as client:
        table = client.table("notes")
        with testing.capture_events(client, "credentials.*") as events:

            async def call_until(kind: str) -> dynamoxy.Event:
                async with asyncio.timeout(30):
                    while not events or events[-1].kind != kind:
                        await table.get({"id": "a"})  # any error fails the test
                        await asyncio.sleep(0.01)
                return events[-1]

            await table.get({"id": "a"})
            aws.mode = mode
            if works:
                script.write_text(f"import sys; print({LEAK + SECRET!r}); sys.exit({LEAK + SECRET!r})")
            failed = await call_until("credentials.renewal_failed")
            aws.mode = "ok"
            if works:
                script.write_text(works)
            recovered = await call_until("credentials.recovered")
            assert [event.kind for event in events] == [failed.kind, recovered.kind]
    assert failed.level == "warning"
    assert recovered.level == "info"
    assert set(failed.fields) == {"source", "failures", "expires_in_s", "error"}
    assert set(recovered.fields) == {"source", "failures", "expires_in_s"}
    assert failed.fields["source"] == recovered.fields["source"] == SOURCE_NAMES[source]
    assert 0 <= int(failed.fields["expires_in_s"]) <= 3 < int(recovered.fields["expires_in_s"]) <= 6
    assert failed.fields["error"]
    assert failed.fields["error"] in failed.message
    logged = [record for record in caplog.records if record.name == "dynamoxy.credentials"]
    assert [record.levelname for record in logged] == ["WARNING", "INFO"]
    said = f"{events!r} {[str(event) for event in events]} {caplog.text} {[vars(record) for record in caplog.records]}"
    for secret in (SECRET, LEAK, "AKID", "AKIA", "first", "imds-token", "pod-token-", "web-token-"):
        assert secret not in said


async def test_a_client_whose_logs_and_hooks_want_no_events_renews_all_the_same(
    environment: Environment, aws: FakeAws, dynamodb: FakeDynamoDB
) -> None:
    aws.lifetime = 8.0
    environment.use_container()
    async with connect(dynamodb, logging=dynamoxy.LoggingConfig(enabled=False)) as client:
        table = client.table("notes")
        await table.get({"id": "a"})
        aws.mode = "denied"  # which the SDK does not ask again for by itself
        await wait_until_calls_see(table, lambda: aws.requests.count(f"GET /creds?id={SECRET}") >= 2)
        # Who starts to listen in the outage hears of its end only if it was told of it.
        with testing.capture_events(client, "credentials.*") as events:
            aws.mode = "ok"
            await wait_until_calls_see(table, lambda: dynamodb.distinct >= 2)
        assert not [event for event in events if event.kind == "credentials.renewal_failed"]


async def wait_until_calls_see(table: dynamoxy.Table, condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(30):
        while not condition():
            await table.get({"id": "a"})
            await asyncio.sleep(0.01)
