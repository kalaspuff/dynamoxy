"""Fake sources of AWS credentials, and a DynamoDB that checks the credentials of its requests.

No AWS and no waiting for real lifetimes: credentials last a second or two, and an access key
tells when it expires (``AKID<number>X<milliseconds>``), so the fake DynamoDB needs no other word of the
source. :class:`FakeAws` answers as the container endpoint (ECS, EKS Pod Identity), the EC2
instance metadata service, STS and SSO do, by the request's path.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import itertools
import json
import socketserver
import sys
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

SECRET = "wJalrXUtnFEMI-never-show-me"
#: What a source may say besides: an access key id. Not for events, though an error may quote STS.
LEAK = "AKIDLEAKED"


def _iso(at: float) -> str:
    return dt.datetime.fromtimestamp(at, dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Server:
    """An HTTP server on this host; ``requests`` has the method and path (or target) of each request."""

    def __init__(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True  # headers and body are two writes, which waited 40 ms for an ACK

            def _handle(self) -> None:
                body = self.rfile.read(int(self.headers.get("content-length") or 0))
                answer = outer.answer(self, body)
                if answer is None:  # says nothing, and closes the connection when the test ends
                    self.close_connection = True
                    return
                status, content = answer
                self.send_response(status)
                self.send_header("content-type", "application/x-amz-json-1.0")
                self.send_header("content-length", str(len(content)))
                self.send_header("x-aws-ec2-metadata-token-ttl-seconds", "21600")  # of the metadata service's token
                self.end_headers()
                self.wfile.write(content)

            do_GET = do_POST = do_PUT = do_CONNECT = _handle  # noqa: N815 - http.server's names

            def handle(self) -> None:
                with contextlib.suppress(OSError):  # the client gave up
                    super().handle()

            def log_message(self, format: str, *args: Any) -> None:
                pass

        class Listener(ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 100

            def handle_error(self, request: Any, client_address: Any) -> None:
                pass

            def server_bind(self) -> None:  # without HTTPServer's lookup of the host's name (slow on macOS)
                socketserver.TCPServer.server_bind(self)
                self.server_name, self.server_port = "127.0.0.1", self.server_address[1]

        self.requests: list[str] = []
        self.closing = threading.Event()
        self._listener = Listener(("127.0.0.1", 0), Handler)
        self.host = f"127.0.0.1:{self._listener.server_address[1]}"
        self.url = f"http://{self.host}"
        self._thread = threading.Thread(target=self._listener.serve_forever, args=(0.02,), daemon=True)
        self._thread.start()

    def answer(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes] | None:
        raise NotImplementedError

    def close(self) -> None:
        self.closing.set()
        self._listener.shutdown()
        self._thread.join(30)
        self._listener.server_close()


class FakeDynamoDB(Server):
    """Answers every call with ``{}``, unless its access key has expired or was revoked."""

    def __init__(self) -> None:
        super().__init__()
        self.keys: list[str] = []
        self.signed: dict[str, list[str]] = {}  # the keys that asked for each table
        self.refused: list[str] = []
        self.revoked: set[str] = set()
        self.refuse_all = False
        self.refusal = "ExpiredTokenException"

    def answer(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes] | None:
        self.requests.append(request.headers.get("x-amz-target") or f"{request.command} {request.path}")
        authorization = request.headers.get("authorization") or ""
        if "/dynamodb/" not in authorization:
            return 404, b"{}"
        key = authorization.split("Credential=")[1].split("/")[0]
        expiry = float(key.split("X")[1]) / 1000 if key.startswith("AKID") and "X" in key else float("inf")
        if self.refuse_all or key in self.revoked or time.time() > expiry:
            self.refused.append(key)
            message = "The security token included in the request is expired"
            return 400, json.dumps({"__type": f"com.amazon.coral.service#{self.refusal}", "message": message}).encode()
        self.keys.append(key)
        self.signed.setdefault(str(json.loads(body or b"{}").get("TableName")), []).append(key)
        if self.requests[-1].endswith("DescribeTable"): return 200, json.dumps({"Table":{"TableName":json.loads(body)["TableName"],"TableStatus":"ACTIVE","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}}).encode()
        return 200, b"{}"

    @property
    def distinct(self) -> int:
        return len(set(self.keys))


class FakeAws(Server):
    """Every service that hands out credentials.

    ``mode`` is what it does: ``"ok"``, ``"down"`` (500), ``"throttled"`` (429), ``"no refresh"`` (500, of the
    SSO token service only; ``"no refresh, hangs"``: no answer), ``"denied"`` (403), ``"leaks"`` (403, with secrets
    in each field of the error), ``"babbles"`` (200, with no credentials), ``"closes"`` (the connection, without an
    answer) or ``"hang"`` (no answer until ``mode`` changes). ``token`` is the only one it takes, when set:
    ``rotate`` is called after each load to make the next.
    """

    def __init__(self, lifetime: float) -> None:
        self.lifetime = lifetime
        self.mode = "ok"
        self.token: str | None = None
        self.rotate: Callable[[], str] | None = None
        self.prefix = ""  # of the number in its keys: whose they are
        self.roles: list[str] = []  # that STS was asked for
        self.loads = 0
        self.most_at_once = 0
        self._at_once = 0
        self._numbers = itertools.count(1)
        self._lock = threading.Lock()
        super().__init__()

    def _accepts(self, token: str | None) -> bool:
        return self.token is None or token == self.token

    def _credentials(self) -> tuple[str, float]:
        with self._lock:
            self.loads += 1
            expiry = time.time() + self.lifetime
            if self.rotate is not None:
                self.token = self.rotate()
            return f"AKID{self.prefix}{next(self._numbers)}X{int(expiry * 1000)}", expiry

    def answer(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes] | None:
        with self._lock:
            self._at_once += 1
            self.most_at_once = max(self.most_at_once, self._at_once)
            self.requests.append(f"{request.command} {request.path}")
        try:
            while self.mode == "hang" or (self.mode == "no refresh, hangs" and request.path == "/token"):
                if self.closing.wait(0.01):
                    return None
            if self.mode == "closes":
                return None
            if self.mode == "babbles":
                return 200, f"{LEAK} {SECRET}".encode()
            if self.mode == "leaks" and "Action=" in body.decode(errors="replace"):
                error = f"<Type>Sender</Type><Code>AccessDenied</Code><Message>{LEAK} {SECRET}</Message>"
                return 403, f"<ErrorResponse><Error>{error}</Error></ErrorResponse>".encode()
            if self.mode == "leaks":
                names = ("__type", "code", "Code", "message", "error", "error_description")
                return 403, json.dumps(dict.fromkeys(names, f"{LEAK} {SECRET}")).encode()
            if self.mode == "down":
                return 500, f"it broke {SECRET}".encode()
            if self.mode == "throttled":
                return 429, f"slow down {SECRET}".encode()
            return self._respond(request, body)
        finally:
            with self._lock:
                self._at_once -= 1

    def _respond(self, request: BaseHTTPRequestHandler, body: bytes) -> tuple[int, bytes]:
        path = urllib.parse.urlsplit(request.path)
        if path.path == "/latest/api/token":
            return 200, b"imds-token"
        if path.path == "/latest/meta-data/iam/security-credentials/":
            return 200, b"app-role"
        if path.path == "/federation/credentials":
            if self.mode == "denied" or not self._accepts(request.headers.get("x-amz-sso_bearer_token")):
                return 401, b'{"__type": "UnauthorizedException", "message": "Session token not found or invalid"}'
            key, expiry = self._credentials()
            role = {"accessKeyId": key, "secretAccessKey": SECRET, "sessionToken": "t", "expiration": int(expiry * 1e3)}
            return 200, json.dumps({"roleCredentials": role}).encode()
        if path.path == "/token":
            if self.mode == "no refresh":
                return 500, f"it broke {SECRET}".encode()
            if self.mode == "denied":
                return 400, b'{"error": "invalid_grant", "error_description": "Invalid refresh token provided"}'
            self.token = "renewed"
            return 200, json.dumps({"accessToken": self.token, "expiresIn": 3600, "refreshToken": "r2"}).encode()
        if request.command == "POST":
            return self._sts(urllib.parse.parse_qs(body.decode()))
        if self.mode == "denied" or not self._accepts(request.headers.get("authorization")):
            return 403, f'{{"code": "AccessDenied", "message": "{SECRET}"}}'.encode()
        key, expiry = self._credentials()
        fields = {"AccessKeyId": key, "SecretAccessKey": SECRET, "Token": "t", "Expiration": _iso(expiry)}
        return 200, json.dumps(
            {"Code": "Success", "Type": "AWS-HMAC", "LastUpdated": _iso(time.time()), **fields}
        ).encode()

    def _sts(self, form: dict[str, list[str]]) -> tuple[int, bytes]:
        action = form["Action"][0]
        self.roles.append(form["RoleArn"][0])
        if self.mode == "denied" or not self._accepts(form.get("WebIdentityToken", [None])[0]):
            return 403, (
                "<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code>"
                f"<Message>Not authorized to perform sts:{action}</Message></Error></ErrorResponse>"
            ).encode()
        key, expiry = self._credentials()
        return 200, (
            f"<{action}Response><{action}Result><Credentials><AccessKeyId>{key}</AccessKeyId>"
            f"<SecretAccessKey>{SECRET}</SecretAccessKey><SessionToken>t</SessionToken>"
            f"<Expiration>{_iso(expiry)}</Expiration></Credentials></{action}Result></{action}Response>"
        ).encode()


class Environment:
    """The files and variables that configure one source (``use_*``), in a home directory of its own."""

    def __init__(self, setenv: Callable[[str, str], None], home: Path, aws: FakeAws) -> None:
        self.setenv = setenv
        self.home = home
        self.aws = aws
        (home / ".aws" / "sso" / "cache").mkdir(parents=True)
        for name, value in {
            "HOME": str(home),
            "USERPROFILE": str(home),
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_ENDPOINT_URL_STS": aws.url,
            "AWS_ENDPOINT_URL_SSO": aws.url,
            "AWS_ENDPOINT_URL_SSO_OIDC": aws.url,
        }.items():
            setenv(name, value)

    def config(self, text: str) -> None:
        (self.home / ".aws" / "config").write_text(text)

    def _rotating(self, name: str) -> Path:
        path = self.home / name
        numbers = itertools.count(1)

        def rotate() -> str:
            token = f"{name}-{next(numbers)}"
            path.write_text(token)
            return token

        self.aws.token = rotate()
        self.aws.rotate = rotate
        return path

    def use_container(self) -> None:
        self.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{self.aws.url}/creds?id={SECRET}")

    def use_pod_identity(self) -> None:
        self.use_container()
        self.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", str(self._rotating("pod-token")))

    def use_instance(self) -> None:
        self.setenv("AWS_EC2_METADATA_DISABLED", "false")
        self.setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", self.aws.url)

    def use_web_identity(self) -> None:
        self.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(self._rotating("web-token")))
        self.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/app")

    def use_missing_profile(self) -> None:
        """The profile does not exist, so the chain goes on to the container."""
        self.config("[profile other]\nregion = eu-west-1\n")
        self.setenv("AWS_PROFILE", "nowhere")
        self.use_container()

    def use_assumed_role(self) -> None:
        self.config(
            "[profile base]\naws_access_key_id = AKIABASE\naws_secret_access_key = base\n"
            "[profile app]\nrole_arn = arn:aws:iam::123456789012:role/app\nsource_profile = base\n"
        )
        self.setenv("AWS_PROFILE", "app")

    def use_sso(self, token_expires_in: float = 60) -> None:
        """An SSO session whose access token expires soon, so it is renewed as well."""
        self.config(
            "[profile app]\nsso_session = corp\nsso_account_id = 123456789012\nsso_role_name = app\n"
            "[sso-session corp]\nsso_region = eu-west-1\nsso_start_url = https://corp.awsapps.com/start\n"
        )
        self.setenv("AWS_PROFILE", "app")
        now = time.time()
        token = {
            "accessToken": "first",
            "expiresAt": _iso(now + token_expires_in),
            "refreshToken": "r1",
            "clientId": "client",
            "clientSecret": SECRET,
            "registrationExpiresAt": _iso(now + 3600),
            "region": "eu-west-1",
            "startUrl": "https://corp.awsapps.com/start",
        }
        name = hashlib.sha1(b"corp", usedforsecurity=False).hexdigest()
        (self.home / ".aws" / "sso" / "cache" / f"{name}.json").write_text(json.dumps(token))

    def use_process(self, script: str | None = None) -> None:
        """A ``credential_process`` that runs ``script``: by default, one that prints credentials."""
        path = self.home / "process.py"
        path.write_text(
            script
            or (
                "import datetime, json, os, time\n"
                f"expiry = time.time() + {self.aws.lifetime}\n"
                "at = datetime.datetime.fromtimestamp(expiry, datetime.UTC).isoformat()\n"
                "key = f'AKIDPREFIX{os.getpid()}X{int(expiry * 1000)}'\n"
                f"print(json.dumps(dict(Version=1, AccessKeyId=key, SecretAccessKey={SECRET!r}, SessionToken='t',"
                " Expiration=at)))\n"
            ).replace("PREFIX", self.aws.prefix)
        )
        self.config(f'[profile app]\ncredential_process = "{sys.executable}" -I "{path}" --password {SECRET}\n')
        self.setenv("AWS_PROFILE", "app")


SOURCES: dict[str, Callable[[Environment], None]] = {
    "container": Environment.use_container,
    "pod-identity": Environment.use_pod_identity,
    "instance": Environment.use_instance,
    "web-identity": Environment.use_web_identity,
    "missing-profile": Environment.use_missing_profile,
    "assumed-role": Environment.use_assumed_role,
    "sso": Environment.use_sso,
    "process": Environment.use_process,
}


@contextlib.contextmanager
def running[S: Server](server: S) -> Iterator[S]:
    try:
        yield server
    finally:
        server.close()
