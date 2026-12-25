"""Runs dynamoxy against DynamoDB itself, and checks what is stored afterwards. One command, about 30 minutes.

    AWS_PROFILE=<test-profile> uv run python scripts/probe_aws.py run --region eu-north-1

It does three things, and writes all of it into one archive, ``dynamoxy-probe-<target>-<time>.tar.gz``:

* a workload of many tasks in several processes on models of every kind, with contention, throttling, items near
  400 KB, transactions of 100 operations, calls that are cut, connections that are reset and processes that are
  killed. Every write is in a journal; the stored items are compared with it (``scripts/probe_ledger.py``);
* the scenarios of ``scripts/probe_backends.py``, whose facts ``probe_backends.py compare`` compares;
* a steady load for ten minutes, for latencies and reconnects.

It costs cents, and never more than ``plan`` prints: each process holds itself to a budget of requests and
bytes (``scripts/probe_budget.py``). Its tables are named ``dynamoxy-probe-*`` and deleted at the end, also when it is
interrupted (Ctrl-C once) or its time is over; what was measured until then is kept. ``cleanup`` deletes
what a run left that was killed. The archive holds no account ids, credentials or request ids.

    uv run python scripts/probe_aws.py plan
    uv run python scripts/probe_aws.py iam-policy --account <account-id>
    uv run python scripts/probe_aws.py cleanup --target aws --region eu-north-1
    uv run python scripts/probe_aws.py run --target ministack --endpoint http://127.0.0.1:4599
    uv run python scripts/probe_aws.py run --target memory --workload 20 --steady 5
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import contextlib
import dataclasses
import datetime
import json
import os
import random
import secrets
import signal
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if str(Path(__file__).resolve().parent) not in sys.path:  # when a test loads the script
    sys.path.append(str(Path(__file__).resolve().parent))

import probe_backends
import probe_ledger
import probe_workload
from probe_backends import say
from probe_budget import READ_PRICE, WRITE_PRICE, Budget, Meter
from probe_workload import Job, Kind

import dynamoxy
from dynamoxy import streams, testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Iterator

PREFIX = probe_backends.PREFIX
#: What each process may spend. A killed process is replaced by another one, with a budget of its own.
SHARES: dict[str, tuple[int, Budget]] = {
    "contend": (3, Budget(35_000, 30_000, 30_000, 90e6)),
    "tunnel": (2, Budget(20_000, 20_000, 20_000, 90e6)),
    "killed": (8, Budget(5_000, 5_000, 6_000, 25e6)),
    "slow": (1, Budget(12_000, 5_000, 10_000, 15e6)),
    "network": (1, Budget(30_000, 40_000, 40_000, 120e6)),
    "latency": (1, Budget(25_000, 25_000, 30_000, 110e6)),
    "connections": (1, Budget(6_000, 6_000, 8_000, 20e6)),
    "prepare": (1, Budget(6_000, 1_000, 1_000, 5e6)),
    "checks": (1, Budget(1_000, 20_000, 5_000, 80e6)),
    "scenarios": (1, probe_backends.BUDGET),
}
#: Seconds kept for deleting the tables, within the time limit.
DELETING = 150
#: Seconds after which a table that was asked for shows up, if it ever does.
LATE = 6.0
#: The share of its time that a process has to work: with less, the run says little and is not a good one.
ENOUGH = 0.8


def ceiling() -> Budget:
    return sum((share * many for many, share in SHARES.values()), Budget())


def plan(args: argparse.Namespace) -> str:
    most = ceiling()
    return f"""\
dynamoxy {dynamoxy.__version__} on {args.target}{f" in {args.region}" if args.region else ""}
  creates   up to 60 tables named {PREFIX}<random>-*, on demand but for about a dozen with 1 to 4 read and
            write units (most of them restored from a backup), and two backups of tables with a few items.
            Deletes them all at the end, also when it is interrupted (Ctrl-C once)
  takes     {args.limit} minutes at most, and then up to 10 more if DynamoDB is slow to delete tables
  costs     at most {most.dollars:.2f} USD, at {WRITE_PRICE:.2f} USD for a million write units
            and {READ_PRICE:.2f} for as many read units (eu-north-1: 0.67 and 0.13):
            {most.writes:,.0f} write units, {most.reads:,.0f} read units, {most.requests:,} requests,
            {most.received / 1e6:,.0f} MB received; what would go over it is not sent. Less than half of it is expected
"""


class Report:
    """What the run found, written to its directory after every part of it."""

    def __init__(self, directory: Path, args: argparse.Namespace) -> None:
        self.directory = directory
        directory.mkdir(parents=True)
        self.journals = directory / "journals"
        self.journals.mkdir()
        self.values: dict[str, Any] = {
            "target": args.target,
            "region": args.region,
            "dynamoxy": dynamoxy.__version__,
            "commit": _commit(),
            "started": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"),
            "findings": [],
            "worked_s_of_meant": {},
            "parts": {},
        }
        self.write()

    def finding(self, text: str) -> None:
        text = probe_workload.masked(text)
        say(f"  FINDING {text if len(text) < 1000 else f'{text[:300]} ... {text[-600:]}'}")
        self.values["findings"].append(text)
        self.write()

    def part(self, name: str, values: Any) -> None:
        self.values["parts"][name] = values
        self.write()

    def write(self) -> None:
        text = probe_workload.masked(json.dumps(self.values, indent=2))
        (self.directory / "report.json").write_text(text + "\n")

    def facts(self, result: dict[str, Any]) -> None:
        text = probe_workload.masked(json.dumps(result, indent=2, sort_keys=True))
        (self.directory / "facts.json").write_text(text + "\n")

    def archive(self) -> Path:
        for printed in self.journals.glob("*.err"):  # by its processes: tracebacks, mostly
            text = printed.read_text(errors="replace")
            printed.write_text(probe_workload.masked(text))
        path = self.directory.with_suffix(".tar.gz")
        with tarfile.open(path, "w:gz") as archive:
            archive.add(self.directory, arcname=self.directory.name)
        return path


def _commit() -> str | None:
    try:
        command = ["git", "describe", "--always", "--dirty", "--abbrev=12", "--exclude=*"]
        done = subprocess.run(command, cwd=probe_workload.ROOT, capture_output=True, text=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return done.stdout.strip()


class Session:
    """One run: its tables, its processes, its clock."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.prefix = f"{PREFIX}{secrets.token_hex(3)}-"
        stamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S")
        self.report = Report(args.out / f"dynamoxy-probe-{args.target}-{stamp}", args)
        self.random = random.Random(args.seed)
        self.secret = secrets.token_urlsafe(32)
        self.store = dynamoxy.MemoryStore() if args.target == "memory" else None
        self.client = probe_workload.make_client(self.job("checks", "contend", 0), self.store)
        self.meter = Meter(
            self.client,
            SHARES["checks"][1],
            largest=probe_workload.LARGEST,
            indexed=probe_workload.INDEXED,
        )
        self.ends = time.monotonic() + args.limit * 60 - DELETING
        self.prepared: Meter | None = None
        self.processes: list[asyncio.subprocess.Process] = []
        self.scenarios: probe_backends.Run | None = None

    def job(self, name: str, kind: Kind, seconds: float, share: str = "checks", **options: Any) -> Job:
        return Job(
            name=name,
            kind=kind,
            target=self.args.target,
            prefix=self.prefix,
            seconds=seconds,
            budget=SHARES[share][1],
            journal=str(self.report.journals / f"{name}.jsonl"),
            # Idempotency tokens come from it, which DynamoDB remembers for ten minutes: another run needs others.
            seed=self.args.seed if self.store is not None else f"{self.args.seed}-{self.prefix}",
            region=self.args.region,
            endpoint=self.args.endpoint,
            secret=self.secret,
            pause=self.args.pause,
            **options,
        )

    def left(self) -> float:
        return max(0.0, self.ends - time.monotonic())

    # -- processes

    async def spawn(self, job: Job) -> asyncio.subprocess.Process:
        script = str(Path(probe_workload.__file__))
        errors = (self.report.journals / f"{job.name}.err").open("wb")
        try:
            process = await asyncio.create_subprocess_exec(
                sys.executable, script, job.to_json(), stdout=errors, stderr=errors
            )
        finally:
            errors.close()
        self.processes.append(process)
        return process

    async def perform(self, job: Job, *, kill_after: float | None = None) -> None:
        """Runs ``job`` to its end, or kills it: a process, or a task on the in-memory backend."""
        if self.store is not None:
            work = asyncio.create_task(probe_workload.work(job, self.store))
            if kill_after is None:
                await work
                return
            await asyncio.wait({work}, timeout=kill_after)
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
            return
        process = await self.spawn(job)
        patience = kill_after if kill_after is not None else job.seconds + 90
        try:
            async with asyncio.timeout(patience):
                code = await process.wait()
        except TimeoutError:
            process.kill()
            await process.wait()
            if kill_after is None:
                self.report.finding(f"the process {job.name} did not end by itself, and was killed")
            return
        except asyncio.CancelledError:
            await self.end([process])
            raise
        errors = (self.report.journals / f"{job.name}.err").read_text(errors="replace").strip()
        if code != 0:
            self.report.finding(f"the process {job.name} exited with {code}: {errors[-1500:]}")

    async def end(self, processes: list[asyncio.subprocess.Process]) -> None:
        """Lets processes write what they measured, and kills those that take long."""
        running = [process for process in processes if process.returncode is None]
        for process in running:
            with contextlib.suppress(ProcessLookupError):
                process.terminate()
        if running:
            await asyncio.wait([asyncio.create_task(process.wait()) for process in running], timeout=8)
        for process in running:
            if process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await process.wait()

    # -- parts

    async def prepare(self) -> None:
        tables = [self.client.create_tables(*probe_workload.ON_DEMAND)]
        await asyncio.gather(*tables)
        await self.client.model(probe_workload.Named).table.update_settings(stream="NEW_IMAGE")
        await self.client.create_tables(probe_workload.Slow, billing=dynamoxy.Billing.provisioned(1, 1))
        if self.store is None:
            from tests import hostile_workload

            job = dataclasses.replace(self.job("checks", "network", 0), prefix=self.prefix + probe_workload.NETWORK)
            async with probe_workload.make_client(job, cursor_secret=None) as client:
                self.prepared = Meter(client, SHARES["prepare"][1], default=2)
                await hostile_workload.prepare(client)

    async def workload(self, seconds: float) -> None:
        """The writers, for ``seconds``, some of them killed on the way."""
        async with asyncio.TaskGroup() as group:
            for number in range(SHARES["contend"][0]):
                group.create_task(
                    self.perform(self.job(f"a{number}x", "contend", seconds, "contend", large=number < 2))
                )
            for number in range(SHARES["tunnel"][0]):
                kind: Kind = "contend" if self.store is not None else "tunnel"
                group.create_task(self.perform(self.job(f"b{number}x", kind, seconds, "tunnel", tasks=8)))
            group.create_task(self.perform(self.job("sx", "slow", seconds, "slow", tasks=8)))
            group.create_task(self.killed(seconds))
            if self.store is None:
                group.create_task(self.perform(self.job("network", "network", seconds * 0.6, "network")))
            else:
                group.create_task(self.trouble(seconds))

    async def killed(self, seconds: float) -> None:
        until = time.monotonic() + seconds
        for number in range(SHARES["killed"][0]):
            life = seconds / SHARES["killed"][0] * (0.5 + 0.8 * self.random.random())
            if time.monotonic() + life > until:
                return
            kind: Kind = "tunnel" if number % 3 == 2 and self.store is None else "contend"
            job = self.job(f"k{number}x", kind, life * 1.5, "killed", tasks=8)
            await self.perform(job, kill_after=life)

    async def trouble(self, seconds: float) -> None:
        """What AWS does by itself and the in-memory backend does not: conflicts, throttling, lost answers."""
        assert self.store is not None
        until = time.monotonic() + seconds
        slow = self.prefix + "slow"
        kinds: list[dict[str, Any]] = [
            {"operation": "TransactWriteItems", "error": "conflict"},
            {"operation": "UpdateItem", "error": "conflict"},
            {"operation": "UpdateItem", "error": "throttling", "throttling_reasons": ["TableWriteKeyRange"]},
            {"operation": "TransactWriteItems", "lose_response": True},
            {"operation": "UpdateItem", "lose_response": True},
            {"operation": "PutItem", "lose_response": True},
            {"error": "internal"},
            {"refuse_connection": True},
            {"latency": 0.02},
            {"table": slow, "error": "throttling", "times": 3, "throttling_reasons": ["TableWriteProvisioned"]},
        ]
        while time.monotonic() < until:
            fault = dict(self.random.choice(kinds))
            fault.setdefault("times", self.random.randrange(1, 4))
            testing.inject_fault(self.store, **fault)
            await asyncio.sleep(0.01)
        testing.clear_faults(self.store)

    def journals(self, names: str) -> Iterator[str]:
        for path in sorted(self.report.journals.glob(names)):
            with path.open() as lines:
                yield from lines

    async def check(self) -> None:
        """Compares every table with the journals; what does not fit is a finding."""
        writes, notes = probe_ledger.read(self.journals("*.jsonl"))
        for problem in notes["problem"]:
            self.report.finding(problem)
        cut = sum(times for seen in notes["network"] for fault, times in seen["faults"].items() if fault != "none")
        if self.store is None and not cut:
            self.report.finding("no connection was cut: the requests did not go through the tunnels")
        await asyncio.sleep(0 if self.store is not None else 5)  # for requests whose sender was killed
        tables = {}
        for name in probe_workload.JOURNALED:
            tables[name] = await self.client.table(name).scan(consistent=True).all()
        for problem in probe_ledger.verify(writes, tables, probe_workload.UNIQUE):
            self.report.finding(problem)
        for model in (probe_workload.Owned, probe_workload.Named, probe_workload.Slow):
            report = await self.client.model(model).verify_unique()
            if not report.ok:
                self.report.finding(f"verify_unique() of {model.__name__}: {report}")
        self.check_time("[abs]*x", "network")
        await self.check_index()
        outcomes = collections.Counter(f"{write.kind}: {write.outcome}" for write in writes.values())
        summary = {
            "writes": dict(sorted(outcomes.items())),
            "outcomes": dict(collections.Counter(write.outcome for write in writes.values())),
            "never_told": sum(write.open > 0 for write in writes.values()),
            "stored_unknown": self._stored_unknown(writes, tables),
            "items": {name: len(items) for name, items in tables.items()},
            "largest_item_kb": self.largest(tables),
            "stored_kb": {name: probe_backends.kilobytes(items) for name, items in tables.items()},
        }
        self.report.part("workload", summary | self.gathered("[abks]*x.jsonl"))
        self.report.part("network", self.gathered("network.jsonl"))
        await self.check_stream(tables["named"])

    def check_time(self, *names: str) -> None:
        """Every process worked for as long as it was meant to: a finding, if one did not."""
        worked = self.report.values["worked_s_of_meant"]
        for path in sorted(path for name in names for path in self.report.journals.glob(f"{name}.jsonl")):
            with path.open() as lines:
                stats = probe_ledger.read(lines)[1]["stats"]
            if not stats:
                self.report.finding(f"the process {path.stem} did not say what it did")
                continue
            did, meant = stats[-1]["worked_s"], stats[-1]["meant_s"]
            worked[path.stem] = [did, meant]
            if did < ENOUGH * meant:
                refused = stats[-1]["refused_by_budget"]
                self.report.finding(
                    f"the process {path.stem} worked for {did} of {meant} seconds only ({refused} calls over budget)"
                )

    def largest(self, tables: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        """The size of each table's largest item, which the budgets count on (``probe_workload.LARGEST``)."""
        sizes = {
            name: max((probe_backends.kilobytes([item]) for item in items), default=0) for name, items in tables.items()
        }
        for name, size in sizes.items():
            if size >= probe_workload.LARGEST[name]:
                self.report.finding(f"an item of {name} has {size} KB, more than the budgets count on")
        return sizes

    @staticmethod
    def _stored_unknown(writes: dict[str, probe_ledger.Write], tables: dict[str, list[dict[str, Any]]]) -> int:
        """How many writes of an unknown outcome were applied."""
        held = {op for items in tables.values() for item in items for op in item.get("log", ())}
        return sum(write.outcome == "unknown" and op in held for op, write in writes.items())

    async def check_index(self) -> None:
        """The global index holds, in the end, what the table does."""
        table = self.client.table("shop")
        orders = {
            (item["pk"], item["sk"]): item["by"]
            for item in await table.scan(consistent=True).all()
            if item.get("_type") == "Order"
        }
        for _ in range(60):
            found = await table.scan(index="by-status").all()
            entries = {(item["pk"], item["sk"]): item["by"] for item in found}
            if entries == orders and len(found) == len(entries):
                return
            await asyncio.sleep(0.5)
        self.report.finding(f"the index of the orders holds {len(entries)} entries, and the table {len(orders)}")

    async def check_stream(self, stored: list[dict[str, Any]]) -> None:
        """The stream of the named items shows every state they had: no write took another one back."""
        if self.store is not None:
            return
        arn = (await self.client.table("named").describe()).stream_arn
        try:
            read = await asyncio.wait_for(asyncio.to_thread(self.records, arn), min(120.0, self.left()))
        except Exception as error:  # noqa: BLE001 - the stream is extra: the tables were checked
            self.report.part("stream", {"not_read": f"{type(error).__name__}: {error}"})
            return
        histories: dict[str, list[tuple[int, dict[str, Any]]]] = collections.defaultdict(list)
        decoded = 0
        for change in streams.changes({"Records": read}, probe_workload.Named):
            decoded += 1
            if change.new is not None:
                image = {"pk": change.new.pk, "log": change.new.log}
                histories[change.new.pk].append((int(change.sequence_number or 0), image))
        for history in histories.values():
            for problem in probe_ledger.check_history(image for _, image in sorted(history, key=lambda one: one[0])):
                self.report.finding(f"stream: {problem}")
        last = {pk: max(history, key=lambda one: one[0])[1]["log"] for pk, history in histories.items()}
        items = [item for item in stored if not str(item["pk"]).startswith(probe_ledger.GUARD)]
        self.report.part(
            "stream",
            {
                "records": len(read),
                "changes_of_items": decoded,
                "items": len(histories),
                "stored_items_whose_last_state_was_read": sum(last.get(item["pk"]) == item["log"] for item in items),
                "stored_items": len(items),
            },
        )

    def records(self, arn: str | None) -> list[dict[str, Any]]:
        """The records of a stream, read with boto3: dynamoxy decodes them, and reads no streams itself."""
        import boto3

        options: dict[str, Any] = {"region_name": self.args.region}
        if self.args.target != "aws":
            options |= {"endpoint_url": self.args.endpoint, "aws_access_key_id": "test"}
            options |= {"aws_secret_access_key": "test", "region_name": self.args.region or "us-east-1"}
        client = boto3.client("dynamodbstreams", **options)
        shards: list[str] = []
        asked: dict[str, Any] = {"StreamArn": arn}
        while True:
            described = client.describe_stream(**asked)["StreamDescription"]
            shards += [shard["ShardId"] for shard in described["Shards"]]
            if "LastEvaluatedShardId" not in described:
                break
            asked["ExclusiveStartShardId"] = described["LastEvaluatedShardId"]
        records: list[dict[str, Any]] = []
        requests = 0
        for shard in shards:
            start = {"StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"}
            iterator = client.get_shard_iterator(**start)["ShardIterator"]
            empty = 0
            while iterator and empty < 3 and requests < 3000:
                page = client.get_records(ShardIterator=iterator, Limit=1000)
                requests += 1
                records += page["Records"]
                empty = 0 if page["Records"] else empty + 1
                iterator = page.get("NextShardIterator")
        return records

    async def steady(self, seconds: float) -> None:
        """The steady load, for latencies, beside a light one through a tunnel that counts connections."""
        connecting = await self.connect_times()
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(self.perform(self.job("latency", "latency", seconds, "latency")))
                if self.store is None:
                    job = self.job("connections", "connections", seconds, "connections")
                    group.create_task(self.perform(job))
        finally:
            for name in ("latency", "connections"):
                gathered = self.gathered(f"{name}.jsonl")
                if name == "latency":
                    gathered["connect_ms"] = connecting
                self.report.part(name, gathered)
        self.check_time("latency", "connections")
        for problem in probe_ledger.read(self.journals("[lc][ao][tn]*.jsonl"))[1]["problem"]:
            self.report.finding(problem)

    async def connect_times(self) -> dict[str, float]:
        """How long the network alone takes, to read the latencies by: a TCP connection opened, 20 times."""
        if self.store is not None:
            return {}
        endpoint = urlsplit(self.args.endpoint or f"https://dynamodb.{self.args.region}.amazonaws.com")
        port = endpoint.port or (443 if endpoint.scheme == "https" else 80)
        took = []
        for _ in range(20):
            started = time.perf_counter()
            with contextlib.suppress(OSError):
                _, writer = await asyncio.open_connection(endpoint.hostname, port)
                took.append(time.perf_counter() - started)
                writer.close()
        return probe_workload.percentiles(took)

    def gathered(self, names: str) -> dict[str, Any]:
        """What the processes said last of themselves, added up."""
        counts: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
        spent, refused, result = Budget(), 0, dict[str, Any]()
        network: list[Any] = []
        for path in sorted(self.report.journals.glob(names)):
            with path.open() as lines:
                notes = probe_ledger.read(lines)[1]
            network += notes["network"]
            if notes["budget"]:
                result.setdefault("stopped_by_budget", []).append(path.stem)
            if not notes["stats"]:
                continue
            last = notes["stats"][-1]
            spent += Budget(**last["spent"])
            refused += last["refused_by_budget"]
            for kind, counted in last["counts"].items():
                counts[kind].update(counted)
            result.setdefault("waited_for_budget_s", {})[path.stem] = last["waited_s"]
            for name in ("latency_ms", "failed", "tally"):
                if name in last:
                    result[name] = last[name]
            if last.get("index_lag"):
                result.setdefault("index_lag_ms", {})[path.stem] = last["index_lag"]
        result |= {"spent": spent.summary(), "refused_by_budget": refused}
        if network:
            result["network"] = network
        return result | {kind: dict(counter.most_common()) for kind, counter in counts.items()}

    async def run(self) -> None:
        """Every part, in the order of what matters most, until the time is over."""
        args = self.args
        await self.prepare()
        self.scenarios = probe_backends.Run(args, self.prefix + "facts-", SHARES["scenarios"][1])
        names = [name for name in probe_backends.SCENARIOS if not (args.fast and name in probe_backends.WAITING)]
        waiting = asyncio.create_task(self.waiting(names))
        try:
            await self.part("workload", self.workload(min(args.workload, self.left() / 2)))
            await self.part("checks", self.check())
            await self.part("scenarios", self.scenarios.working(names))
            seconds = min(args.steady, self.left() - 60)
            if seconds > 0:
                await self.part("steady load", self.steady(seconds))
            await self.part("waiting for the slow scenarios", waiting)
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)

    async def waiting(self, names: list[str]) -> None:
        assert self.scenarios is not None
        if self.store is None:
            await self.scenarios.waiting(names)
            return
        for name in names:  # they set the clock of their own store forward
            if name in probe_backends.WAITING:
                await self.scenarios.scenario(name)

    async def part(self, name: str, work: Awaitable[None]) -> None:
        say(f"[{datetime.datetime.now():%H:%M:%S}] {name}")
        try:
            await work
        finally:
            if self.scenarios is not None:
                self.report.facts(self.scenarios.result())

    async def finish(self) -> bool:
        """Ends the processes, deletes the tables, writes the results; whether every table is gone."""
        await self.end(self.processes)
        for name, facts in (self.scenarios.probe.facts if self.scenarios is not None else {}).items():
            if "scenario_failed" in facts:
                self.report.finding(f"the scenario {name} did not end: {json.dumps(facts['scenario_failed'])}")
        spent = self.meter.spent
        for part in ("workload", "network", "latency", "connections"):
            for path in {"workload": "[abks]*x", "network": "network"}.get(part, part).split():
                values = self.gathered(f"{path}.jsonl")["spent"]
                spent += Budget(
                    values["write_units"], values["read_units"], values["requests"], values["received_mb"] * 1e6
                )
        if self.scenarios is not None:
            spent += self.scenarios.spent
            self.report.facts(self.scenarios.result())
        self.report.values["spent"] = {**spent.summary(), "at_most": ceiling().summary()}
        self.report.write()
        gone = await self.delete()
        if self.scenarios is not None:
            await self.scenarios.client.close()
        await self.client.close()
        return gone

    @property
    def tables(self) -> set[str]:
        """The tables that this run asked for, by their whole names."""
        asked = set(self.meter.tables)
        asked |= self.prepared.tables if self.prepared is not None else set()
        return asked | (self.scenarios.tables if self.scenarios is not None else set())

    async def delete(self) -> bool:
        """Deletes the tables; whether none is left.

        A request that was interrupted may make its table after this looked, and ``ListTables`` shows a new table
        late: it is done when it found nothing twice, by name nor in the list, some seconds apart.
        """
        say("deleting the tables ...")
        apart = 0.0 if self.store is not None else LATE if self.args.target == "aws" else 1.0
        until, quiet = time.monotonic() + 600, 0
        while time.monotonic() < until:
            left: list[str] | None = None
            with contextlib.suppress(TimeoutError, dynamoxy.DynamoxyError):
                async with asyncio.timeout(until - time.monotonic()):
                    # Without the meter, which may be used up: these requests cost nothing.
                    async with probe_workload.make_client(self.job("checks", "contend", 0), self.store) as client:
                        left = await probe_backends.delete_tables(client, self.prefix, self.tables)
                        left += [name for name in await client.list_tables() if name.startswith(self.prefix)]
                        if not left and quiet == 0:  # nothing is being restored any longer
                            await probe_backends.delete_backups(client, self.prefix)
            quiet = quiet + 1 if left == [] else 0
            if quiet == 2:
                return True
            await asyncio.sleep(apart)
        return False


async def run(args: argparse.Namespace) -> int:
    say(plan(args))
    if args.target != "memory":
        try:  # credentials that are missing or may not do this, or no server: before anything is made
            async with probe_backends.make_client(args.target, "", args) as client:
                await client.list_tables()
        except dynamoxy.DynamoxyError as error:
            say(f"nothing was created: {probe_workload.masked(str(error))}")
            return 2
    session = Session(args)
    report = session.report
    main = asyncio.create_task(session.run())
    told: list[str] = []

    def stop(name: str) -> None:
        say(f"\n{name}: ending, and deleting the tables. Please wait.")
        if not told:
            main.cancel()
        told.append(name)

    loop = asyncio.get_running_loop()
    for name in ("SIGINT", "SIGTERM", "SIGHUP"):
        with contextlib.suppress(AttributeError, NotImplementedError):  # Windows: Ctrl-C cancels this call instead
            loop.add_signal_handler(getattr(signal, name), stop, name)
    ended = "complete"
    try:
        done, _ = await asyncio.wait({main}, timeout=session.left())
        if not done:
            ended = "the time limit"
            say("the time is over: what was measured is kept")
            main.cancel()
        await asyncio.gather(main, return_exceptions=True)
        if told:
            ended = told[0]
        elif done and (error := main.exception()) is not None:
            ended = "an error"
            report.finding(f"the run failed: {''.join(_lines(error))}")
    finally:
        main.cancel()
        await asyncio.gather(main, return_exceptions=True)
        report.values["ended_by"] = ended
        gone = await session.finish()
    path = report.archive()
    findings = len(report.values["findings"])
    for finding in report.values["findings"][:20]:
        say(f"  FINDING {finding[:300]}")
    worked = ", ".join(
        f"{name} {did:.0f}/{meant:.0f}" for name, (did, meant) in report.values["worked_s_of_meant"].items()
    )
    say(f"seconds worked, of those meant: {worked or 'none'}")
    say(f"ended by: {ended}; {findings} findings; spent {json.dumps(report.values['spent'])}")
    if not gone:
        where = f" --region {args.region}" if args.region else ""
        say(f"SOME TABLES ARE LEFT: run probe_aws.py cleanup --target {args.target}{where}")
    say(f"send back: {path}", to=sys.stdout)
    return 0 if gone and ended == "complete" and not findings else 1


def _lines(error: BaseException) -> list[str]:
    import traceback

    return traceback.format_exception(error)[-12:]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in (("run", "run everything"), ("plan", "print what a run creates and costs at most")):
        one = commands.add_parser(name, help=text)
        one.add_argument("--target", default="aws", choices=["aws", "ministack", "memory"])
        one.add_argument("--region", default=os.environ.get("AWS_REGION"), help="the AWS region (or AWS_REGION)")
        one.add_argument("--endpoint", help="the emulator's URL")
        one.add_argument("--limit", type=float, default=30, help="the time limit in minutes (30)")
        one.add_argument("--workload", type=float, default=360, help="seconds of the workload (360)")
        one.add_argument("--steady", type=float, default=600, help="seconds of the steady load (600)")
        one.add_argument("--pause", type=float, default=0.2, help="seconds between a task's steps (0.2)")
        one.add_argument("--fast", action="store_true", help="leave out the scenarios that wait for minutes")
        one.add_argument("--seed", default="1")
        one.add_argument("--out", type=Path, default=Path(), help="the directory for the results")
    policy = commands.add_parser("iam-policy", help="print the IAM policy that a run on AWS needs")
    policy.add_argument("--account", default="<account-id>")
    cleanup = commands.add_parser("cleanup", help="delete the tables and backups that a killed run left")
    cleanup.add_argument("--target", default="aws", choices=["aws", "ministack"])
    cleanup.add_argument("--endpoint")
    cleanup.add_argument("--region", default=os.environ.get("AWS_REGION"))
    args = parser.parse_args(argv)
    if args.command == "iam-policy":
        print(json.dumps(probe_backends.iam_policy(args.account), indent=2))
        return 0
    if args.target == "aws" and args.region is None and args.command != "plan":
        parser.error("--region (or AWS_REGION) says where the tables are created")
    if args.target == "ministack":
        if args.endpoint is None:
            parser.error("--endpoint is needed for ministack")
        args.region = args.region or "us-east-1"
    if args.command == "plan":
        print(plan(args), end="")
        return 0
    if args.command == "cleanup":
        return probe_backends.main(
            ["cleanup", "--target", args.target]
            + (["--endpoint", args.endpoint] if args.endpoint else [])
            + (["--region", args.region] if args.region else [])
        )
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
