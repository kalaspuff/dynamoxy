"""The run of dynamoxy against DynamoDB (``scripts/probe_aws.py``), against the emulator behind TLS.

As on AWS, some of its processes reach the server through a tunnel that cuts connections it cannot read
(``tests.hostile.HostileTunnel``), and some are killed.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import ssl
import subprocess
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[2]
OPENSSL = shutil.which("openssl")

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(sys.platform != "linux" or OPENSSL is None, reason="makes its certificate with openssl"),
]


def certificate(directory: Path) -> tuple[Path, Path, Path]:
    """A certificate for ``localhost``, its key, and the authority that signed it."""

    def openssl(*arguments: str) -> None:
        subprocess.run([str(OPENSSL), *arguments], cwd=directory, check=True, capture_output=True)

    key = ("-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes")
    openssl("req", "-x509", *key, "-keyout", "ca.key", "-out", "ca.pem", "-days", "2", "-subj", "/CN=a test's CA")
    openssl("req", *key, "-keyout", "server.key", "-out", "server.csr", "-subj", "/CN=localhost")
    (directory / "names").write_text("subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n")
    signed = ("-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "2", "-extfile", "names")
    openssl("x509", "-req", "-in", "server.csr", *signed, "-out", "server.pem")
    return directory / "server.pem", directory / "server.key", directory / "ca.pem"


@contextlib.contextmanager
def behind_tls(endpoint: str, chain: Path, key: Path) -> Iterator[int]:
    """The port of a server that speaks TLS and passes everything on to ``endpoint``."""
    server = urlsplit(endpoint)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(chain, key)

    async def pump(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError):
            while data := await source.read(65536):
                sink.write(data)
                await sink.drain()
        sink.close()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream, sink = await asyncio.open_connection(server.hostname, server.port)
        await asyncio.gather(pump(reader, sink), pump(upstream, writer))

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    listening = asyncio.run_coroutine_threadsafe(
        asyncio.start_server(serve, "127.0.0.1", 0, ssl=context, backlog=512), loop
    ).result(10)

    async def end() -> None:
        listening.close()
        tasks = asyncio.all_tasks() - {asyncio.current_task()}
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    try:
        yield listening.sockets[0].getsockname()[1]
    finally:
        asyncio.run_coroutine_threadsafe(end(), loop).result(10)
        loop.call_soon_threadsafe(loop.stop)
        thread.join(10)
        loop.close()


def test_a_run_with_cut_connections_and_killed_processes(emulator_endpoint: str, tmp_path: Path) -> None:
    chain, key, authority = certificate(tmp_path)
    out = tmp_path / "out"
    with behind_tls(emulator_endpoint, chain, key) as port:
        command = [sys.executable, str(ROOT / "scripts" / "probe_aws.py"), "run", "--target", "ministack", "--fast"]
        command += ["--endpoint", f"https://localhost:{port}", "--workload", "5", "--steady", "1", "--out", str(out)]
        trust = {"SSL_CERT_FILE": str(authority), "AWS_CA_BUNDLE": str(authority)}
        environment = {**os.environ, **trust, "DYNAMOXY_PROBE_ROUTE": f"127.0.0.1:{port}"}
        done = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=150, check=False)
    assert done.returncode == 0, done.stderr[-4000:]
    report = json.loads(next(out.glob("*/report.json")).read_text())
    assert (report["findings"], report["ended_by"]) == ([], "complete")
    parts = report["parts"]
    assert parts["workload"]["outcomes"]["done"] > 100
    assert {"b0x", "network", "connections"} <= set(report["worked_s_of_meant"])
    assert parts["stream"]["stored_items_whose_last_state_was_read"] == parts["stream"]["stored_items"] > 0
    lines = [line for path in out.glob("*/journals/b*x.jsonl") for line in path.read_text().splitlines()]
    tunnels = [note[2] for note in map(json.loads, lines) if note[:2] == ["note", "network"]]
    faults = [fault for tunnel in tunnels for fault in tunnel["faults"] if fault != "none"]
    assert faults, "the tunnels cut some connections"
