"""The run of dynamoxy against DynamoDB (``scripts/probe_aws.py``): its journal, its budget and a short run of it."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import io
import json
import sys
import tarfile
import time
from pathlib import Path
from typing import Any

import pytest

import dynamoxy
from dynamoxy.testing import inject_fault, memory_client

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


@pytest.fixture(autouse=True)
def scripts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(SCRIPTS)


def script(name: str) -> Any:
    return importlib.import_module(name)


# ---- the journal -------------------------------------------------------------------------------


def journal(path: Path) -> list[str]:
    """Two writes of one item in ``named``, a refused one, and one of an unknown outcome on two items."""
    ledger = script("probe_ledger").Ledger(path)
    ledger.start("a", "create", {"named/1": {"note": "a", "handle": "h"}})
    ledger.end("a", "done", version="v1")
    ledger.start("b", "save()", {"named/1": {"note": "b"}}, base="v1")
    ledger.end("b", "done", version="v2")
    ledger.start("c", "save()", {"named/1": {"note": "c"}}, base="v1")
    ledger.end("c", "refused", "VersionConflictError")
    ledger.start("d", "transaction()", {"loose/1": {}, "loose/2": {}})
    ledger.end("d", "unknown", "WriteOutcomeUnknownError")
    ledger.start("e", "update()", {"loose/3": {}})  # its process was killed
    ledger.close()
    return [*path.read_text().splitlines(), '["start","f']


def tables() -> dict[str, list[dict[str, Any]]]:
    """What the writes of :func:`journal` leave."""
    item = {"pk": "1", "n": 2, "log": ["a", "b"], "note": "b", "handle": "h", "version": "v2"}
    guard = {"pk": "_unique#Named#handle#h", "_owner": {"pk": "1"}}
    return {"named": [item, guard], "loose": [{"pk": key, "n": 1, "log": ["d"]} for key in "12"]}


def problems(tmp_path: Path, stored: dict[str, list[dict[str, Any]]]) -> list[str]:
    ledger = script("probe_ledger")
    writes, _ = ledger.read(journal(tmp_path / "journal.jsonl"))
    return ledger.verify(writes, stored, {"named": "handle"})


def test_tables_that_fit_the_journal_have_no_problems(tmp_path: Path) -> None:
    assert problems(tmp_path, tables()) == []
    without = {**tables(), "loose": []}
    assert problems(tmp_path, without) == [], "a write of an unknown outcome may be stored or not"


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"n": 1, "log": ["a"], "note": "a", "version": "v1"}, "LOST: save() b was acknowledged"),
        ({"n": 3, "log": ["a", "b", "b"]}, "TWICE: save() b"),
        ({"n": 3, "log": ["a", "b", "c"], "note": "c", "version": "v3"}, "MISREPORTED: save() c was refused"),
        ({"n": 3}, "n is 3, and its log has 2 writes"),
        ({"n": 3, "log": ["a", "b", "x"]}, "holds x, which the journal does not have"),
        ({"note": "a"}, "its note is not what the last write that set it wrote"),
        ({"version": "v1"}, "VERSION: it is not the one that its last write, b, reported"),
        ({"handle": "g"}, "UNIQUE: the handle g of 1 has no guard"),
    ],
)
def test_an_item_that_does_not_fit_is_a_problem(tmp_path: Path, change: dict[str, Any], expected: str) -> None:
    stored = tables()
    stored["named"][0] |= change
    assert any(expected in problem for problem in problems(tmp_path, stored)), problems(tmp_path, stored)


def test_torn_transactions_and_wrong_guards_are_problems(tmp_path: Path) -> None:
    stored = tables()
    del stored["loose"][1]
    assert problems(tmp_path, stored) == ["TORN: transaction() d is stored in some of its 2 items only"]
    stored = tables()
    stored["named"].append({"pk": "_unique#Named#handle#old", "_owner": {"pk": "1"}})
    assert problems(tmp_path, stored) == ["named: UNIQUE: 2 guards for 1 values"]
    stored = tables()
    stored["named"][1]["_owner"] = {"pk": "2"}
    assert problems(tmp_path, stored) == ["named: UNIQUE: the guard of h names another owner than 1"]


def test_a_write_of_an_unknown_outcome_that_was_read_must_stay(tmp_path: Path) -> None:
    ledger = script("probe_ledger")
    lines = [*journal(tmp_path / "journal.jsonl"), '["seen","e"]']
    writes, _ = ledger.read(lines)
    assert ledger.verify(writes, tables(), {}) == ["loose/3: LOST: update() e was read, and is not stored"]


def test_a_refused_delete_does_not_hide_a_lost_write(tmp_path: Path) -> None:
    ledger = script("probe_ledger")
    lines = journal(tmp_path / "journal.jsonl")
    lines += ['["start","g","delete_many()",{"named/1":{"gone":true}},null]', '["end","g","refused",null,null]']
    stored = tables()
    stored["named"][0] |= {"n": 1, "log": ["a"], "note": "a", "version": "v1"}
    writes, _ = ledger.read(lines)
    assert ledger.verify(writes, stored, {}) == ["named/1: LOST: save() b was acknowledged, and is not stored"]


def test_a_history_in_which_a_write_vanishes_is_a_problem() -> None:
    check = script("probe_ledger").check_history
    images = [{"pk": "1", "log": log} for log in (["a"], ["a", "b"], ["a", "b", "c"])]
    assert check(images) == []
    assert check([*images, {"pk": "1", "log": ["a", "c", "d"]}]) == ["1: a write took ['b'] back"]


# ---- the budget --------------------------------------------------------------------------------


@pytest.mark.parametrize("applied", [True, False])
async def test_a_write_that_was_refused_after_an_unknown_attempt_may_be_stored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, applied: bool
) -> None:
    """The answer of an update's first attempt is lost, and the next one is refused before it is sent."""
    workload = script("probe_workload")
    async with memory_client(tables=(workload.Big,), logging=None) as client:
        crew = argparse.Namespace(
            job=argparse.Namespace(name="a0", seed=1),
            client=client,
            ledger=script("probe_ledger").Ledger(tmp_path / "journal.jsonl"),
            counts=workload.Counts(),
            cut=0.01,
        )
        writer = workload.Large(crew, 0)
        writer.cuts = 0
        await writer.put(3)
        assert writer.large == {3: "a00.1"}
        call = writer.call
        told = [workload.Told("refused", error=dynamoxy.ThrottlingError("too much")), workload.Told("unknown")]
        told[0].error.retryable = False

        async def ends(what: str, make: Any, *expected: type[Exception]) -> Any:
            if applied and len(told) == 2:
                assert (await call(what, make, *expected)).outcome == "done"
            return told.pop()

        monkeypatch.setattr(writer.random, "random", lambda: 0.0)  # it is made again
        monkeypatch.setattr(writer, "call", ends)
        await writer.put(3)
        assert not told
        monkeypatch.setattr(writer, "call", call)
        await writer.pages()
    crew.ledger.close()
    assert "problem" not in (tmp_path / "journal.jsonl").read_text()


async def test_a_call_over_the_budget_is_not_sent() -> None:
    budget = script("probe_budget")
    async with memory_client(logging=None) as client:
        table = client.table("items")
        await table.create(partition_key=("pk", "S"))
        meter = budget.Meter(client, budget.Budget(writes=40, reads=10_000, requests=1000, received=1e9), default=1)
        sent = 0
        with contextlib.suppress(budget.BudgetError):
            for sent in range(1000):
                await table.put({"pk": str(sent)})
        stored = await table.scan(consistent=True).all()
    assert 0 < len(stored) == sent <= 40
    assert meter.spent.writes == len(stored), "each write cost what DynamoDB reports, not what was set aside for it"
    assert meter.refused == 1


async def test_a_call_waits_for_what_others_have_set_aside() -> None:
    budget = script("probe_budget")
    async with memory_client(logging=None) as client:
        table = client.table("items")
        await table.create(partition_key=("pk", "S"))
        # Room for the attempts of two or three writes at once, and for all of them one after the other.
        limit = budget.Budget(writes=25, reads=10_000, requests=1000, received=1e9)
        meter = budget.Meter(client, limit, default=1)
        await asyncio.gather(*(table.put({"pk": str(number)}) for number in range(15)))
    assert (meter.spent.writes, meter.refused, meter.reserved) == (15, 0, budget.Budget())
    assert meter.waited > 0


async def test_a_budget_is_spread_over_the_time_of_a_job() -> None:
    budget, workload = script("probe_budget"), script("probe_workload")
    async with memory_client(logging=None) as client:
        meter = budget.Meter(client, budget.Budget(writes=100, reads=100, requests=100, received=100))
        pace = workload.Pace(meter, 0.5)
        spent = []
        while await pace.turn():
            meter.spent += budget.Budget(writes=1)
            spent.append(time.monotonic() - pace.started)
    assert len(spent) <= 86, "the last calls find something left"
    assert len([at for at in spent if at < 0.25]) < 70, "half of the time has half of the budget"


async def test_a_call_that_cost_a_lot_holds_the_others_up_for_one_slot_at_most() -> None:
    budget, workload = script("probe_budget"), script("probe_workload")
    async with memory_client(logging=None) as client:
        meter = budget.Meter(client, budget.Budget(writes=1000, reads=100, requests=100, received=100))
        pace = workload.Pace(meter, 100.0)
        assert pace.room(1, left=100)
        pace.steps = 10
        meter.spent = budget.Budget(writes=400)
        assert not pace.room(1, left=99), "this slot is used up"
        assert not pace.room(2, left=98), "the next one makes up for it"
        assert pace.room(3, left=96), "and the one after that has a part of what is left"
        meter.spent = budget.Budget(writes=400 + 450 / 48 + 1)
        assert not pace.room(3, left=96), "an even one"
        pace.planned = 440
        assert not pace.room(5, left=92), "but for what is planned"
        pace.planned = 0
        meter.spent = budget.Budget(writes=850)
        assert not pace.room(6, left=90), "the rest is for the last calls"


async def test_a_throttled_call_of_a_scenario_is_made_again(monkeypatch: pytest.MonkeyPatch) -> None:
    backends = script("probe_backends")
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async with memory_client(logging=None, retry=dynamoxy.RetryPolicy.none()) as client:
        table = client.table("items")
        await table.create(partition_key=("pk", "S"))
        client.use(backends.patient)
        inject_fault(client, operation="PutItem", error="throttling", times=2)
        with monkeypatch.context() as patched:
            patched.setattr(backends.asyncio, "sleep", sleep)
            await table.put({"pk": "1"})
        assert await table.get({"pk": "1"}) is not None
    assert waits == [5, 10]


def test_a_run_whose_terminal_is_gone_deletes_its_tables_and_keeps_its_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Gone(io.StringIO):
        def write(self, text: str) -> int:
            raise OSError(5, "Input/output error")

    probe, backends = script("probe_aws"), script("probe_backends")
    deleted: list[str] = []
    delete_tables = backends.delete_tables

    async def watched(*arguments: Any) -> list[str]:
        deleted.extend(await delete_tables(*arguments))
        return deleted[len(deleted) :]

    monkeypatch.setattr(backends, "delete_tables", watched)
    monkeypatch.setattr(backends, "SCENARIOS", {})
    arguments = ["run", "--target", "memory", "--fast", "--workload", "1", "--steady", "0", "--pause", "0.02"]
    with monkeypatch.context() as patched:
        patched.setattr(sys, "stderr", Gone())
        patched.setattr(sys, "stdout", Gone())
        probe.main([*arguments, "--out", str(tmp_path)])
    assert any(name.endswith("-versioned") for name in deleted)
    assert list(tmp_path.glob("*.tar.gz"))


async def test_a_scenario_that_breaks_is_a_finding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probe, backends = script("probe_aws"), script("probe_backends")

    async def breaks(_: Any) -> None:
        raise script("probe_budget").BudgetError("Scan was not sent")

    monkeypatch.setitem(backends.SCENARIOS, "breaks", breaks)
    arguments = argparse.Namespace(target="memory", region=None, endpoint=None, out=tmp_path, seed="1", limit=1.0)
    session = probe.Session(argparse.Namespace(**vars(arguments), pause=0.1))
    session.scenarios = backends.Run(arguments, session.prefix)
    await session.scenarios.scenario("breaks")
    assert await session.finish()
    assert ["the scenario breaks did not end" in finding for finding in session.report.values["findings"]] == [True]


def test_a_process_that_worked_too_little_is_a_finding(tmp_path: Path) -> None:
    probe = script("probe_aws")
    arguments = argparse.Namespace(target="memory", region=None, endpoint=None, out=tmp_path, seed="1", limit=1.0)
    session = probe.Session(argparse.Namespace(**vars(arguments), pause=0.1))
    for name, worked in (("a0x", 85.0), ("a1x", 79.0), ("k0x", 1.0)):
        ledger = script("probe_ledger").Ledger(session.report.journals / f"{name}.jsonl")
        ledger.note("stats", {"worked_s": worked, "meant_s": 100.0, "refused_by_budget": 7})
        ledger.close()
    (session.report.journals / "network.jsonl").touch()
    session.check_time("[abs]*x", "network")
    assert session.report.values["findings"] == [
        "the process a1x worked for 79.0 of 100.0 seconds only (7 calls over budget)",
        "the process network did not say what it did",
    ]


async def test_a_table_that_shows_up_late_is_deleted_too(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probe = script("probe_aws")
    arguments = argparse.Namespace(target="memory", region=None, endpoint=None, out=tmp_path, seed="1", limit=1.0)
    session = probe.Session(argparse.Namespace(**vars(arguments), pause=0.1))
    looks = 0

    async def list_tables(client: dynamoxy.Client) -> list[str]:
        nonlocal looks
        looks += 1
        if looks == 2:  # a request that was interrupted made this one, after the first look
            await session.client.table("late").create(partition_key=("pk", "S"))
        return []  # ListTables shows neither yet

    await session.client.table("asked").create(partition_key=("pk", "S"))
    session.meter.tables.add(f"{session.prefix}late")
    with monkeypatch.context() as patched:
        patched.setattr(dynamoxy.Client, "list_tables", list_tables)
        assert await session.delete()
    assert await session.client.list_tables() == []
    assert looks > 2
    await session.client.close()


def test_the_plan_names_the_most_that_a_run_costs(capsys: pytest.CaptureFixture[str]) -> None:
    probe = script("probe_aws")
    assert probe.ceiling().dollars < 0.8
    assert probe.main(["plan"]) == 0
    assert f"at most {probe.ceiling().dollars:.2f} USD" in capsys.readouterr().out
    assert probe.main(["iam-policy", "--account", "123456789012"]) == 0
    resources = json.loads(capsys.readouterr().out)["Statement"][0]["Resource"]
    assert all(":123456789012:table/dynamoxy-probe-*" in resource for resource in resources)


# ---- a run -------------------------------------------------------------------------------------


def test_a_short_run_on_the_memory_backend(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    arguments = ["run", "--target", "memory", "--fast", "--workload", "3", "--steady", "0.5", "--pause", "0.02"]
    code = script("probe_aws").main([*arguments, "--out", str(tmp_path)])
    report = json.loads(next(tmp_path.glob("*/report.json")).read_text())
    assert (report["findings"], report["ended_by"], code) == ([], "complete", 0)
    outcomes = report["parts"]["workload"]["outcomes"]
    assert outcomes["done"] > 100
    assert {"a0x", "sx", "latency"} <= set(report["worked_s_of_meant"])
    assert outcomes["unknown"] > 0, "some of its calls were cut"
    with tarfile.open(next(tmp_path.glob("*.tar.gz"))) as archive:
        names = [Path(name).name for name in archive.getnames()]
    assert {"report.json", "facts.json", "a0x.jsonl"} <= set(names)
    assert "send back: " in capsys.readouterr().out


def test_ids_and_names_of_the_account_are_masked() -> None:
    said = "User: arn:aws:iam::123456789012:user/ann may not; arn:aws:dynamodb:eu-north-1:123456789012:table/t"
    masked = script("probe_workload").masked(f"{said} {Path.home()}/x (request id: {'0AB1' * 13})")
    assert masked == "User: <identity> may not; arn:aws:dynamodb:eu-north-1:<account>:table/t ~/x (request id: <id>)"


def test_the_tunnel_breaks_the_connections_to_an_account_s_own_endpoint_too() -> None:
    workload, budget = script("probe_workload"), script("probe_budget")
    job = workload.Job("b", "tunnel", "aws", "p-", 1.0, budget.Budget(), "b.jsonl", region="eu-north-1")
    names = {"dynamodb.eu-north-1.amazonaws.com", "123456789012.ddb.eu-north-1.amazonaws.com"}
    others = {"sts.eu-north-1.amazonaws.com", "portal.sso.eu-north-1.amazonaws.com"}
    assert {name for name in names | others if any(part in name for part in workload.hosts_of(job))} == names


def test_the_error_of_a_retry_has_a_short_reason() -> None:
    reason_of = script("probe_workload").reason_of
    assert reason_of("attempt 1 failed: ServiceUnavailable: try again") == "ServiceUnavailable"
    assert reason_of("ThrottlingException: Rate exceeded") == "ThrottlingException"
    assert reason_of("connection reset by peer") == "connection reset"
