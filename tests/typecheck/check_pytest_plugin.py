"""The pytest plugin's fixtures as an application overrides and takes them (checked, never run)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, assert_type

import pytest

import dynamoxy
from dynamoxy import Attr, Model, partition_key, testing

pytest_plugins = ["dynamoxy.pytest_plugin"]


class Note(Model, table="notes"):
    note_id: Attr[str] = partition_key()


@pytest.fixture(scope="session")
def dynamoxy_models() -> tuple[type[Model], ...]:
    return (Note,)


@pytest.fixture(scope="session")
def dynamoxy_seed() -> Sequence[Model]:
    return [Note(note_id="n1")]


@pytest.fixture(scope="session")
def dynamoxy_client_options() -> testing.ClientOptions:
    return {"table_prefix": "test-"}


@pytest.fixture(scope="session")
def misspelled_options() -> testing.ClientOptions:
    return {"table_prefx": "test-"}  # type: ignore[typeddict-unknown-key]


@pytest.fixture
def notes(dynamoxy_client: dynamoxy.Client, dynamoxy_store: dynamoxy.MemoryStore) -> dynamoxy.Repository[Note]:
    assert_type(testing.items(dynamoxy_store, Note), list[dict[str, Any]])
    return dynamoxy_client.model(Note)


def check_loading(client: dynamoxy.Client, rows: Iterable[dict[str, object]]) -> None:
    testing.load(client, Note(note_id="n1"), Note(note_id="n2"))
    testing.load_items(client, Note, rows)
    testing.load_items(client, "notes", [{"note_id": "n1", "tags": {"a"}}])
    testing.load_items(client, Note, [1])  # type: ignore[list-item]
    testing.items(client, 1)  # type: ignore[arg-type]
    assert_type(testing.snapshot(client), dynamoxy.MemoryStore)
    testing.restore(client, client)  # type: ignore[arg-type]
