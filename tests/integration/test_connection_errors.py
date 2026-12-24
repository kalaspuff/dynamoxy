"""What an error says of a connection that broke: what happened, and to which connection.

Each case breaks a real connection (``tests/connection_faults.py``). A closed connection used to be
reported as a failed TLS handshake.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.connection_faults import PASSWORD
from tests.e2e.test_probe_aws import certificate

ROOT = Path(__file__).resolve().parents[2]
CONNECT = "cannot connect to https://[^ ]+: "
FAILED = "the connection to https?://[^ ]+ failed: "
CLOSED = "connection closed before the answer was complete"
#: The system's words: "Connection reset by peer (os error 104)".
RESET = r".*\(os error \d+\)"

CASES = {
    "refused": f"cannot connect to http://[^ ]+: {RESET}",
    "unknown host": f"{CONNECT}DNS lookup failed: .+",
    "closed after the request": FAILED + CLOSED,
    "reset after the request": FAILED + RESET,
    "closed in the answer's head": FAILED + CLOSED,
    "closed in the answer": f"could not read the response: {CLOSED}",
    "reset in the answer": f"could not read the response: {RESET}",
    "closed in the handshake": f"{CONNECT}connection closed during the TLS handshake",
    "reset in the handshake": f"{CONNECT}connection lost during the TLS handshake: {RESET}",
    "no TLS": f"{CONNECT}TLS handshake failed: received corrupt message of type InvalidContentType",
    "handshake not answered": f"{CONNECT}timed out after 300ms",
    "proxy: refused": f"{CONNECT}the proxy could not be reached: {RESET}",
    "proxy: unknown host": f"{CONNECT}the proxy could not be reached: DNS lookup failed: .+",
    "proxy: forbids": f"{CONNECT}the proxy did not connect to it",
    "proxy: bad gateway": f"{CONNECT}the proxy did not connect to it",
    "proxy: wants a password": f"{CONNECT}the proxy refused the user name and password of its URL, or wants some",
    "proxy: closes": f"{CONNECT}the proxy closed the connection instead of connecting to it",
    "proxy: resets": f"{CONNECT}the connection to the proxy was lost: {RESET}",
    "proxy: closed behind it": f"{CONNECT}connection closed during the TLS handshake",
    "proxy: no TLS": f"{CONNECT}the proxy could not be reached: TLS failed: received corrupt message .+",
}
TLS_CASES = {
    "TLS: wrong name": f"{CONNECT}TLS handshake failed: invalid peer certificate: certificate not valid for name .+",
    "TLS: closed after the request": FAILED + CLOSED,
    "TLS: close_before": FAILED + CLOSED,
    "TLS: close_in_answer": FAILED + CLOSED,
    "TLS: reset_in_request": FAILED + RESET,
    "TLS: reset_after_forward": FAILED + RESET,
    # The server says why and closes; how much of that arrives is up to the network.
    "TLS: wants a certificate": f"{FAILED}(TLS failed: received fatal alert: CertificateRequired|{RESET}|{CLOSED})",
}


def said_by(*arguments: str, **variables: str) -> dict[str, list[str]]:
    result = subprocess.run(
        [sys.executable, "-m", "tests.connection_faults", *arguments],
        cwd=ROOT,
        env={**os.environ, **variables},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    said: dict[str, list[str]] = json.loads(result.stdout.splitlines()[-1])
    return said


@pytest.fixture(scope="module")
def said(tmp_path_factory: pytest.TempPathFactory) -> dict[str, list[str]]:
    if sys.platform != "linux" or shutil.which("openssl") is None:
        return said_by()
    directory = tmp_path_factory.mktemp("certificate")
    _, _, authority = certificate(directory)
    return said_by(str(directory), SSL_CERT_FILE=str(authority))


@pytest.mark.parametrize("case", CASES)
def test_a_broken_connection_is_described_as_what_happened(case: str, said: dict[str, list[str]]) -> None:
    kind, message = said[case]
    assert kind == "TransportError", message
    assert re.fullmatch(CASES[case], message), message


@pytest.mark.skipif(sys.platform != "linux" or shutil.which("openssl") is None, reason="needs openssl")
@pytest.mark.parametrize("case", TLS_CASES)
def test_a_broken_tls_connection_is_described_as_what_happened(case: str, said: dict[str, list[str]]) -> None:
    assert said["TLS: works"] == ["", ""]
    kind, message = said[case]
    assert kind == "TransportError", message
    assert re.fullmatch(TLS_CASES[case], message), message


def test_no_message_shows_the_password_of_a_proxy(said: dict[str, list[str]]) -> None:
    assert PASSWORD not in json.dumps(said)
