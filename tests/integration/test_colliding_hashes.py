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
from typing import TYPE_CHECKING

import pytest

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key, testing
from dynamoxy.schema import schema_of

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

#: How much longer colliding input may take: loaded CI machines are noisy, quadratic time is far beyond it.
FACTOR = 10


class Doc(dynamoxy.Model, table="colliding-docs"):
    doc_id: Attr[str] = partition_key()


class Numbered(dynamoxy.Model, table="colliding-numbers"):
    number: Attr[int] = partition_key()


class Cell(dynamoxy.Model, table="colliding-cells"):
    row: Attr[int] = partition_key()
    column: Attr[int] = sort_key()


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


def colliding_pairs(count: int) -> list[tuple[int, int]]:
    """Pairs of ints below the modulus whose tuples have one hash (CPython's tuple hash is xxHash without a seed)."""
    size, prime1, prime2, prime5 = 2**64, 11400714785074694791, 14029467366897019727, 2870177450012600261
    inverse = pow(prime2, -1, size)
    pairs: list[tuple[int, int]] = []
    for row in itertools.count(1):
        state = (prime5 + row * prime2) % size
        state = ((state << 31 | state >> 33) % size) * prime1 % size
        column = (12345 - state) * inverse % size  # leads every pair to the same state
        if column < sys.hash_info.modulus:
            pairs.append((row, column))
            if len(pairs) == count:
                break
    return pairs


async def test_pairs_of_number_keys_chosen_to_collide_read_as_fast_as_others() -> None:
    colliding = colliding_pairs(6_000)
    assert len({hash(pair) for pair in colliding}) == 1
    others = [(row, 10**17 + row) for row, _ in colliding]
    assert len({hash(pair) for pair in others}) == len(others)
    async with testing.memory_client(tables=(Cell,)) as client:
        cells = client.model(Cell)
        await cells.batch_put([Cell(row=row, column=column) for row, column in (*colliding, *others)])

        async def read(pairs: list[tuple[int, int]]) -> None:
            assert len(await cells.batch_get([{"row": row, "column": column} for row, column in pairs])) == len(pairs)

        usual = await fastest(functools.partial(read, others))
        assert await fastest(functools.partial(read, colliding)) < FACTOR * usual


def test_the_identity_of_a_key_with_numbers_has_a_hash_that_nobody_can_choose() -> None:
    class Named(dynamoxy.Model, table="named-cells"):
        row: Attr[int] = partition_key()
        column: Attr[int] = sort_key()
        name: Attr[str] = field(template="CELL#{row}#{column}")

    class Line(dynamoxy.Model, table="lines"):
        text: Attr[str] = partition_key()
        number: Attr[int] = sort_key()

    class Word(dynamoxy.Model, table="words"):
        number: Attr[int] = partition_key()
        text: Attr[str] = sort_key()

    for model in (Cell, Named):  # also where a template reads the key fields
        identity = schema_of(model)._key_identity
        assert len({hash(identity({"row": row, "column": column})) for row, column in colliding_pairs(100)}) == 100
    large = 7 * sys.hash_info.modulus
    for model in (Line, Word):
        identity = schema_of(model)._key_identity
        assert len({hash(identity({"text": "a", "number": n * sys.hash_info.modulus})) for n in range(1, 101)}) == 100
        assert identity({"text": "a", "number": large}) == identity({"text": "a", "number": Decimal(f"{large}.0")})
        assert identity({"text": "a", "number": 0.1}) == identity({"text": "a", "number": Decimal("0.10")})
        assert identity({"text": "a", "number": 5}) != identity({"text": "b", "number": 5})
        assert identity({"text": "5", "number": 5}) != identity({"text": "5", "number": 6})


async def test_refused_number_keys_chosen_to_collide_are_refused_as_fast_as_others() -> None:
    # Numbers out of DynamoDB's range are keys of a dict until the request refuses them.
    colliding = [Decimal(f"{number * sys.hash_info.modulus}E+130") for number in range(1, 10_001)]
    others = [Decimal(f"{10**18 + number}E+130") for number in range(10_000)]
    assert len({hash(number) for number in colliding}) == 1
    async with testing.memory_client(tables=(Numbered,)) as client:
        items = client.model(Numbered)

        async def refused(numbers: list[Decimal]) -> None:
            with pytest.raises((dynamoxy.ValidationError, dynamoxy.UnprocessedItemsError)):
                await items.batch_get([{"number": number} for number in numbers])

        usual = await fastest(functools.partial(refused, others))
        assert await fastest(functools.partial(refused, colliding)) < FACTOR * usual
    # An int with more digits than str() writes.
    identity = schema_of(Numbered)._key_identity
    long = 10**sys.int_info.default_max_str_digits
    assert len({hash(identity({"number": (long + n) * sys.hash_info.modulus})) for n in range(10)}) == 10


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
