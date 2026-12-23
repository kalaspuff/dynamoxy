"""Names and numbers that a client chose to collide cost what any others cost.

Map keys and numbers of stored items are often written by an application's users. Converting items
puts them into hash maps on the event loop's thread, so a hash that an attacker can compute would
turn one read into seconds of a blocked process.
"""

from __future__ import annotations

import functools
import itertools
import random
import string
import sys
import time
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Any

import pytest

import dynamoxy
from dynamoxy import Attr, partition_key, testing
from dynamoxy.schema import schema_of

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

#: How much longer colliding input may take: loaded CI machines are noisy, quadratic time is far beyond it.
FACTOR = 10


class Doc(dynamoxy.Model, table="colliding-docs"):
    doc_id: Attr[str] = partition_key()


class Numbered(dynamoxy.Model, table="colliding-numbers"):
    number: Attr[int] = partition_key()


async def fastest(call: Callable[[], Awaitable[object]]) -> float:
    durations = []
    for _ in range(3):
        started = time.perf_counter()
        await call()
        durations.append(time.perf_counter() - started)
    return min(durations)


def fnv_colliding_names(steps: int, bits: int = 22) -> list[str]:
    """``2**steps`` names whose unkeyed FNV-1a hashes agree in their low ``bits``.

    Pairs of blocks that lead to the same state are chained, so that every combination collides.
    """
    blocks = ["".join(block) for block in itertools.product(string.ascii_letters[:40], repeat=3)]
    state = 0xCBF29CE484222325
    pairs: list[tuple[str, str]] = []
    for _ in range(steps):
        seen: dict[int, str] = {}
        for block in blocks:
            following = state
            for byte in block.encode():
                following = ((following ^ byte) * 0x100000001B3) % 2**64
            if (other := seen.setdefault(following % 2**bits, block)) != block:
                pairs.append((other, block))
                state = following
                break
        else:
            raise AssertionError("no pair of blocks collides")
    return ["".join(name) for name in itertools.product(*pairs)]


async def test_map_keys_chosen_to_collide_convert_as_fast_as_others() -> None:
    colliding = fnv_colliding_names(16)
    letters = random.Random(1)
    others = ["".join(letters.choices(string.ascii_letters, k=len(colliding[0]))) for _ in colliding]
    async with testing.memory_client(tables=(Doc,)) as client:
        table = client.table("colliding-docs")
        keys: dict[str, list[dict[str, str]]] = {"others": [], "colliding": []}
        for label, names in (("others", others), ("colliding", colliding)):
            for start in range(0, len(names), 6_000):
                key = {"doc_id": f"{label}-{start}"}
                await table.put({**key, "scores": dict.fromkeys(names[start : start + 6_000], True)})
                keys[label].append(key)
        found = await table.batch_get(keys["colliding"])
        assert {name for item in found for name in item["scores"]} == set(colliding)
        usual = await fastest(lambda: table.batch_get(keys["others"]))
        assert await fastest(lambda: table.batch_get(keys["colliding"])) < FACTOR * usual


async def test_number_keys_chosen_to_collide_read_as_fast_as_others() -> None:
    # Python hashes a number modulo 2**61 - 1, without a random key: these all hash to 0.
    colliding = [number * sys.hash_info.modulus for number in range(1, 10_001)]
    others = [10**20 + number for number in range(10_000)]
    assert {hash(number) for number in colliding} == {0}
    async with testing.memory_client(tables=(Numbered,)) as client:
        numbers = client.model(Numbered)
        usual = await fastest(lambda: numbers.batch_get([Numbered.number.eq(number) for number in others]))
        chosen = await fastest(lambda: numbers.batch_get([Numbered.number.eq(number) for number in colliding]))
        assert chosen < FACTOR * usual


async def test_refused_number_keys_chosen_to_collide_are_refused_as_fast_as_others() -> None:
    # Numbers out of DynamoDB's range are keys of a dict until the request refuses them.
    digits = 10**sys.int_info.default_max_str_digits
    colliding = {
        "decimals": [Decimal(f"{number * sys.hash_info.modulus}E+130") for number in range(1, 10_001)],
        "ints": [(digits + number) * sys.hash_info.modulus for number in range(1, 3_001)],
    }
    others = {
        "decimals": [Decimal(f"{10**18 + number}E+130") for number in range(10_000)],
        "ints": [digits * 10**18 + number for number in range(3_000)],
    }
    async with testing.memory_client(tables=(Numbered,)) as client:
        items = client.model(Numbered)

        async def refused(numbers: list[Any]) -> None:
            with pytest.raises((dynamoxy.ValidationError, dynamoxy.UnprocessedItemsError)):
                await items.batch_get([{"number": number} for number in numbers])

        for kind, numbers in colliding.items():
            assert len({hash(number) for number in numbers}) == 1
            usual = await fastest(functools.partial(refused, others[kind]))
            assert await fastest(functools.partial(refused, numbers)) < FACTOR * usual, kind


class Shard(int, Enum):
    A = 1
    LARGE = 3 * sys.hash_info.modulus


async def test_members_of_int_enums_are_the_keys_of_their_numbers(client: dynamoxy.Client) -> None:
    await client.create_tables(Numbered)
    numbers = client.model(Numbered)
    await numbers.batch_put([Numbered(number=shard.value) for shard in Shard])
    found = await numbers.batch_get([{"number": Shard.A}, {"number": Shard.LARGE}])
    assert [item.number for item in found] == [Shard.A.value, Shard.LARGE.value]


async def test_large_number_keys_are_the_same_key_however_they_are_written(client: dynamoxy.Client) -> None:
    large = 7 * sys.hash_info.modulus
    identity = schema_of(Numbered)._key_identity
    for number in (0, 5, -5, sys.hash_info.modulus - 1, sys.hash_info.modulus, large, -large, 10**30):
        assert identity({"number": number}) == identity({"number": Decimal(number)})
        assert identity({"number": number}) == identity({"number": Decimal(f"{number}.0")})
        assert identity({"number": number}) != identity({"number": number + 1})
    assert identity({"number": 0.1}) == identity({"number": Decimal("0.10")})
    await client.create_tables(Numbered)
    numbers = client.model(Numbered)
    await numbers.batch_put([Numbered(number=large), Numbered(number=2 * large)])
    keys = [Numbered.number.eq(number) for number in (large, 2 * large, large, 3 * large)]
    assert [item.number for item in await numbers.batch_get(keys)] == [large, 2 * large, large]
