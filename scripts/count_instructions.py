"""Counts the instructions of common calls, and compares two versions of dynamoxy (#188).

    uv run python scripts/count_instructions.py measure here.json            # needs valgrind, about 30 s
    uv run python scripts/count_instructions.py compare main.json here.json  # what costs more, and by how much

Time per call drifts by up to 40% within minutes on a shared machine. The number of instructions does not depend on
what else the machine does. The calls run on the in-memory backend, one at a time: what dynamoxy itself costs, in
Python and in the core. ``cargo bench -p dynamoxy-core --bench aws_adapter -- instructions`` counts the way through
the AWS SDK.

``measure`` measures the dynamoxy that Python imports, so ``PYTHONPATH`` picks the version. It also counts what each
call leaves to the garbage collector: a cycle in what a call makes costs microseconds that the instructions of the
call do not show (#496).

CI (.github/workflows/cost.yml) measures a pull request and what it is merged into, on one machine, and fails when a
call costs more than ``THRESHOLD`` more, or leaves more to the collector. To accept that on purpose, say so in the
message of a commit of the pull request (an empty one will do), with the most that the call may cost::

    Costs-more: get() +5% (each item is checked against its type)
    Costs-more: get() leaves 3 objects (the application holds the plan)
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import itertools
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key, testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

#: How much more a call may cost: well above what the same code differs between two measurements (docs/adr/0066).
THRESHOLD = 0.02

#: Each call is measured this often, and the lowest count is taken.
ROUNDS = 5

#: Valgrind processes at once, each with some of the calls.
PROCESSES = 4

type Call = Callable[[], Awaitable[object]]
#: By call: its instructions, and the objects that it leaves to the garbage collector.
type Costs = dict[str, dict[str, float]]


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str]
    name: Attr[str] = field(min_length=1)
    visits: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()


class Entry(dynamoxy.Model, table="entries"):
    account_id: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    amount: Attr[Decimal]
    note: Attr[str]
    at: Attr[datetime]
    kind: Attr[str] = field(default="debit")

    by_kind = dynamoxy.GlobalIndex(partition_key="kind", sort_key="seq", projection="KEYS_ONLY")


class Order(dynamoxy.Model, table="shop", entity="order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    total: Attr[int] = field(default=0)


class Address(dynamoxy.Model, table="shop", entity="address"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ADDRESS#{address_id}")
    customer_id: Attr[str]
    address_id: Attr[str]
    city: Attr[str]


async def prepare(client: dynamoxy.Client) -> dict[str, tuple[int, Call]]:
    """The calls by name, and how often each is made for one measurement."""
    await client.create_tables(User, Entry, Order, Address)
    users, entries, orders = client.model(User), client.model(Entry), client.model(Order)
    now = datetime(2026, 12, 24, 12, 30, 15, 123456, tzinfo=UTC)

    def user(user_id: str) -> User:
        return User(user_id=user_id, email="ada@example.com", name="Ada", tags={"a"})

    await users.batch_put([user(f"u{n}") for n in range(100)])
    await entries.batch_put(
        [Entry(account_id="a1", seq=n, amount=Decimal("12.50") + n, note=f"entry {n}", at=now) for n in range(100)]
    )
    await orders.batch_put([Order(customer_id="c1", order_id=f"{n:03}", total=n) for n in range(50)])
    await client.model(Address).batch_put(
        [Address(customer_id="c1", address_id=f"{n:03}", city="Paris") for n in range(50)]
    )
    loaded = await users.get_or_raise(User.user_id.eq("u2"))
    keys = [User.user_id.eq(f"u{n}") for n in range(100)]
    new = itertools.count(100_000)  # keys of one length

    async def save() -> None:
        loaded.visits += 1
        await loaded.save()

    async def transaction() -> None:
        async with client.transaction() as tx:
            tx.create(user(f"t{next(new)}"))
            tx.update(User.user_id.eq("u3"), User.visits.add(1))
            tx.check(User, User.user_id.eq("u4"), User.name.exists())

    async def create_and_delete() -> None:
        created = await users.create(user(f"c{next(new)}"))
        await created.delete()

    return {
        "get()": (200, lambda: users.get(User.user_id.eq("u0"))),
        "get() of an entity": (200, lambda: orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("001"))),
        "query() of 1 item": (100, lambda: entries.query(Entry.account_id.eq("a1")).limit(1).all()),
        "query() of 100 items": (15, lambda: entries.query(Entry.account_id.eq("a1")).all()),
        "query() of 100 items, hydrated": (
            10,
            lambda: entries.query(Entry.kind.eq("debit"), index=Entry.by_kind).hydrate().all(),
        ),
        "batch_get() of 100 keys": (10, lambda: users.batch_get(keys)),
        "collection of 100 items": (
            15,
            lambda: client.collection(Order, Address).query(Order.customer_id.eq("c1")).all(),
        ),
        "create() and delete()": (100, create_and_delete),
        "save()": (100, save),
        "update()": (100, lambda: users.update(User.user_id.eq("u1"), User.visits.add(1))),
        "batch_put() of 25 items": (20, lambda: users.batch_put([user(f"u{n}") for n in range(25)])),
        "transaction of 3 operations": (50, transaction),
    }


async def make_calls(names: Sequence[str]) -> list[tuple[str, int, float]]:
    """Makes the calls ``names``, each between two ``getpgid()``: Valgrind writes its counts at each of those."""
    done: list[tuple[str, int, float]] = []
    async with testing.memory_client() as client:
        calls = await prepare(client)
        for name in names or calls:
            count, call = calls[name]
            for _ in range(max(count // 2, 20)):  # the interpreter specializes code that ran a few times
                await call()
            gc.collect()
            gc.freeze()  # what exists by now is not looked at again
            gc.disable()
            garbage = 0
            for _ in range(ROUNDS):
                os.getpgid(0)
                for _ in range(count):
                    await call()
                os.getpgid(0)
                garbage += gc.collect()
            gc.enable()
            done.append((name, count, garbage / ROUNDS))
    return done


def instructions(dump: Path) -> int:
    """The instructions of one of Callgrind's files."""
    total = re.search(r"^(?:totals|summary): (\d+)", dump.read_text(), re.MULTILINE)
    if total is None:
        raise SystemExit(f"{dump} has no total")
    return int(total[1])


def measure_calls(names: Sequence[str], directory: Path) -> Costs:
    valgrind = shutil.which("valgrind")
    if valgrind is None:
        raise SystemExit("Valgrind is not installed (sudo apt-get install valgrind)")
    counts, output = directory / "counts", directory / "calls.json"
    command = [
        valgrind,
        "--tool=callgrind",
        f"--callgrind-out-file={counts}",
        "--dump-before=getpgid",  # no other code calls it
        "--dump-before=__getpgid",  # its other name, which some C libraries show
        *(sys.executable, __file__, "calls", str(output), *names),
    ]
    environment = {**os.environ, "PYTHONHASHSEED": "0"}
    result = subprocess.run(command, env=environment, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise SystemExit(f"the calls {', '.join(names)} failed:\n{result.stdout}\n{result.stderr}")
    costs: Costs = {}
    made = json.loads(output.read_text())
    expected = 2 * ROUNDS * len(made)
    dumps = len(list(directory.glob("counts.*")))
    if dumps not in (expected, expected + 1):  # and one at the end, by some versions
        raise SystemExit(f"Valgrind wrote {dumps} counts, not {expected}: getpgid() was not seen, or called by others")
    # Each getpgid() ends one: what came before the round (odd numbers), then the round (even ones).
    totals = [instructions(Path(f"{counts}.{number}")) for number in range(2, expected + 1, 2)]
    for position, (name, count, garbage) in enumerate(made):
        rounds = totals[position * ROUNDS : (position + 1) * ROUNDS]
        costs[name] = {"instructions": min(rounds) / count, "garbage": garbage / count}
    return costs


async def names_of_calls() -> list[str]:
    async with testing.memory_client() as client:
        return list(await prepare(client))


def measure(names: Sequence[str]) -> Costs:
    unknown = set(names) - set(known := asyncio.run(names_of_calls()))
    if unknown:
        raise SystemExit(f"unknown calls: {', '.join(sorted(unknown))}; there are {', '.join(known)}")
    names = names or known
    groups = [group for start in range(PROCESSES) if (group := names[start::PROCESSES])]
    with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(PROCESSES) as pool:
        directories = [Path(root, str(position)) for position in range(len(groups))]
        for directory in directories:
            directory.mkdir()
        measured: Costs = {}
        for costs in pool.map(measure_calls, groups, directories):
            measured.update(costs)
    return {name: measured[name] for name in names}


#: ``Costs-more: get() +5% (why)`` and ``Costs-more: get() leaves 3 objects (why)`` in a commit's message.
ACCEPTED = re.compile(
    r"^Costs-more: (?P<name>.+?) (?:\+(?P<percent>\d+(?:\.\d+)?)%|leaves (?P<objects>\d+(?:\.\d+)?) objects?)(?= |$)",
    re.MULTILINE,
)


def compare(before: Mapping[str, Mapping[str, float]], after: Costs, messages: str = "") -> tuple[str, list[str]]:
    """A Markdown table of both versions, and what costs more than it may (with what the commit ``messages`` accept)."""
    share: dict[str, float] = {}
    objects: dict[str, float] = {}
    for match in ACCEPTED.finditer(messages):
        kind, value = (share, match["percent"]) if match["percent"] is not None else (objects, match["objects"])
        kind[match["name"]] = float(value)
    rows = ["| call | before | after | change |", "| --- | ---: | ---: | ---: |"]
    problems: list[str] = []
    for name, cost in after.items():
        now, left = cost["instructions"], cost["garbage"]
        if name not in before:
            rows.append(f"| {name} | | {now:,.0f} | new |")
            continue
        then, had = before[name]["instructions"], before[name]["garbage"]
        change = now / then - 1
        note = ""
        if change > max(THRESHOLD, share.get(name, 0.0) / 100):
            note = " **more**"
            most = math.ceil(change * 100)
            problems.append(
                f"{name} takes {change:.1%} more instructions ({then:,.0f} before, {now:,.0f} now). "
                f"To accept it: Costs-more: {name} +{most}% (why)"
            )
        elif change > THRESHOLD:
            note = " (accepted)"
        if left > max(had, objects.get(name, 0.0)) + 0.5:
            note += f" **leaves {left:.0f} objects**"
            problems.append(
                f"{name} leaves {left:.0f} objects to the garbage collector ({had:.0f} before): something it makes "
                f"refers to itself. To accept it: Costs-more: {name} leaves {math.ceil(left)} objects (why)"
            )
        rows.append(f"| {name} | {then:,.0f} | {now:,.0f} | {change:+.1%}{note} |")
    rows += [f"| {name} | {cost['instructions']:,.0f} | | gone |" for name, cost in before.items() if name not in after]
    return "\n".join(rows), problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Counts the instructions of common calls.")
    commands = parser.add_subparsers(dest="command", required=True)
    measuring = commands.add_parser("measure", help="count the instructions of each call")
    measuring.add_argument("output", type=Path, help="the JSON file to write")
    measuring.add_argument("names", nargs="*", metavar="call", help="only these calls")
    comparing = commands.add_parser("compare", help="compare two measurements, and fail when a call costs more")
    comparing.add_argument("before", type=Path)
    comparing.add_argument("after", type=Path)
    comparing.add_argument("--messages", type=Path, help="commit messages, whose Costs-more lines accept a cost")
    comparing.add_argument("--summary", type=Path, help="a file to append the result to, as Markdown")
    calling = commands.add_parser("calls")  # what runs in Valgrind
    calling.add_argument("output", type=Path)
    calling.add_argument("names", nargs="*")
    arguments = parser.parse_args(argv)
    if arguments.command == "calls":
        arguments.output.write_text(json.dumps(asyncio.run(make_calls(arguments.names))))
        return 0
    if arguments.command == "compare":
        before, after = (json.loads(path.read_text()) for path in (arguments.before, arguments.after))
        messages = arguments.messages.read_text() if arguments.messages is not None else ""
        table, problems = compare(before, after, messages)
        text = "\n".join([table, "", *(f"- {problem}" for problem in problems)])
        print(text)
        if arguments.summary is not None:
            with arguments.summary.open("a") as summary:
                summary.write(f"{text}\n")
        if os.environ.get("GITHUB_ACTIONS"):
            for problem in problems:
                print(f"::error title=A call costs more::{problem.replace('%', '%25')}")
        return 1 if problems else 0
    print(f"dynamoxy {dynamoxy.__version__} in {Path(dynamoxy.__file__).parent}")
    costs = measure(arguments.names)
    arguments.output.write_text(json.dumps(costs, indent=2))
    for name, cost in costs.items():
        print(f"{name:<34}{cost['instructions']:>12,.0f}{cost['garbage']:>8.1f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
