"""Every Python block of the documentation runs (scripts/doc_examples.py).

Each part of a document runs in a process of its own, as a reader would run it: on the in-memory
backend, or on MiniStack when it builds a ``dynamoxy.Client`` (the AWS SDK reads the endpoint and
credentials from the environment, and every such client gets a table prefix of its own).
``scripts/check_typing.py`` type-checks the same code.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[2] / "scripts"))

import doc_examples

from tests.conftest import emulator_client, unique_name

PARTS = [(part, doc_examples.generate(part).needs_endpoint) for part in doc_examples.parts()]
#: Nothing reaches AWS: a client that is not given an endpoint fails at once on this one.
UNREACHABLE = "http://127.0.0.1:9"


def _environment(endpoint: str, prefix: str | None) -> dict[str, str]:
    environment = {key: value for key, value in os.environ.items() if not key.startswith(("AWS_", "DYNAMOXY_TEST_"))}
    environment.update(
        AWS_ENDPOINT_URL=endpoint,
        AWS_ACCESS_KEY_ID="test",
        AWS_SECRET_ACCESS_KEY="test",
        AWS_REGION="us-east-1",
        AWS_EC2_METADATA_DISABLED="true",
        AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull,
        PYTHONDONTWRITEBYTECODE="1",
        PYTHONIOENCODING="utf-8",
    )
    if prefix is not None:
        environment["DOC_EXAMPLES_TABLE_PREFIX"] = prefix
    return environment


def _run(part: doc_examples.Part, environment: dict[str, str]) -> None:
    command = [sys.executable, str(Path(doc_examples.__file__)), "run", part.document, "--part", str(part.index)]
    result = subprocess.run(
        command,
        env=environment,
        cwd=doc_examples.ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, f"{part.name} failed:\n{result.stdout}\n{result.stderr}"


@pytest.mark.parametrize(
    "part",
    [
        pytest.param(part, id=part.name, marks=[pytest.mark.e2e] if needs_endpoint else [])
        for part, needs_endpoint in PARTS
    ],
)
async def test_doc_examples_run(part: doc_examples.Part, request: pytest.FixtureRequest) -> None:
    if not doc_examples.generate(part).needs_endpoint:
        _run(part, _environment(UNREACHABLE, None))
        return
    endpoint = request.getfixturevalue("emulator_endpoint")
    prefix = f"{unique_name('doc')}-"
    try:
        _run(part, _environment(endpoint, prefix))
    finally:
        cleaner = emulator_client(endpoint)
        try:
            for table in await cleaner.list_tables():
                if table.startswith(prefix):
                    await cleaner.table(table).delete_table(wait=False, missing_ok=True)
        finally:
            await cleaner.close()
