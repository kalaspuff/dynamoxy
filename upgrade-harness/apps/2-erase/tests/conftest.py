import hashlib

import dynamoxy
import pytest
from dynamoxy import testing

from app import MODELS, add_member, create_api_key, sign_up


@pytest.fixture
def client() -> dynamoxy.Client:
    return testing.memory_client(tables=MODELS)


def key_hash(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


async def populate(client: dynamoxy.Client, account_id: str, members: int, keys: int = 0) -> None:
    await sign_up(client, account_id, "Acme", f"sub-{account_id}", f"bill@{account_id}.example")
    for n in range(members):
        await add_member(client, account_id, f"m{n:04d}", "Name", f"m{n}@{account_id}.example", f"{account_id}-{n}")
    for n in range(keys):
        await create_api_key(client, account_id, key_hash(f"{account_id}-{n}"), f"key {n}")


def unique_guards(client: dynamoxy.Client) -> list[str]:
    return [str(item["pk"]) for item in testing.items(client, MODELS[0]) if str(item["pk"]).startswith("_unique#")]


def stored(client: dynamoxy.Client, pk: str, sk: str) -> dict[str, object]:
    return next(i for i in testing.items(client, MODELS[0]) if i["pk"] == pk and i["sk"] == sk)
