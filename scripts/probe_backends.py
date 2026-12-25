"""Probes dynamoxy on one backend, and compares the facts of two runs.

The in-memory backend models DynamoDB, and the end-to-end tests run on emulators; this checks all
of them against DynamoDB itself. ``run`` performs about fifty scenarios through dynamoxy (models,
tables, transactions, PartiQL and native calls) on a target and writes what happened as facts:
outcomes, exception classes, error codes and messages, cancellation reasons, sizes and counts.
``compare`` lists every fact that differs between two runs, the first one usually DynamoDB's.

    uv run python scripts/probe_backends.py run --target memory
    uv run python scripts/probe_backends.py run --target ministack --endpoint http://127.0.0.1:4599
    uv run python scripts/probe_backends.py run --target localstack      # http://127.0.0.1:4566
    AWS_PROFILE=<test-profile> uv run python scripts/probe_backends.py run --target aws --region eu-north-1
    uv run python scripts/probe_backends.py compare probe-aws.json probe-memory.json
    uv run python scripts/probe_backends.py iam-policy --account <account-id>
    uv run python scripts/probe_backends.py cleanup --target aws --region eu-north-1

``scripts/probe_aws.py`` runs these scenarios on AWS together with a workload that checks its results.

Every table is named ``dynamoxy-probe-<random>-<name>`` and deleted at the end, as are the two backups that a
run makes (``cleanup`` deletes what an interrupted run left). A run on AWS takes 15 to 35 minutes, most of
it waiting for restores, global indexes, billing switches and the ten minutes of an idempotency token
(``--fast`` leaves those scenarios out), and costs cents, held to a budget (``scripts/probe_budget.py``). The
facts hold no account ids, credentials or request ids; table names appear without the random prefix.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import re
import secrets
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, TextIO

if str(Path(__file__).resolve().parent) not in sys.path:  # when a test loads the script
    sys.path.append(str(Path(__file__).resolve().parent))

from probe_budget import Budget, BudgetError, Meter

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, testing
from dynamoxy.table import IndexDefinition, Projection

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

PREFIX = "dynamoxy-probe-"
WAIT = 1500  # seconds: DynamoDB took up to 506 s to backfill a global index of one item
KB = 1024
#: What a run may cost at most: 0.22 USD at the prices of ``probe_budget.py``.
BUDGET = Budget(writes=110_000, reads=90_000, requests=5_000, received=600e6)
#: The size in KB that no item of a table reaches; 4 for the others.
LARGEST = {"big": 400, "lsi": 400, "expr": 130, "batch": 310, "partition": 310, "throttled": 160, "pqr": 410}
#: Characters asked for in tags: DynamoDB's documentation names letters, spaces, digits and ``+-=._:/`` alone.
TAG_CHARACTERS = " +-=._:/@,;!?\"'`#$%&*()<>[]{}|\\^~\t\n\u00e9\u65e5\u20ac\U0001f600"
DEFAULT_ENDPOINTS = {"localstack": "http://127.0.0.1:4566"}


class Player(Model, table="players"):
    """A versioned model."""

    player_id: Attr[str] = partition_key()
    name: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


class Account(Model, table="accounts"):
    """A model with a unique attribute."""

    account_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)


class Wallet(Model, table="wallets"):
    """Versioned, without timestamps: a transaction planned again is the same request."""

    wallet_id: Attr[str] = partition_key()
    balance: Attr[int] = field(default=0)
    version: Attr[str] = dynamoxy.version()


class Probe:
    """One scenario of a run: the client, the facts it collects, and helpers for native calls."""

    def __init__(
        self,
        client: dynamoxy.Client,
        prefix: str,
        facts: dict[str, dict[str, Any]] | None = None,
        scenario: str = "",
        *,
        target: str = "memory",
        another: Callable[..., dynamoxy.Client] | None = None,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.facts: dict[str, dict[str, Any]] = {} if facts is None else facts
        self.scenario = scenario
        self.target = target
        self._another = another
        self._opened: list[dynamoxy.Client] = []

    def of(self, scenario: str) -> Probe:
        """The probe of one scenario, so that several run at once."""
        self.facts[scenario] = {}
        return Probe(self.client, self.prefix, self.facts, scenario, target=self.target, another=self._another)

    def another(self, **options: Any) -> dynamoxy.Client:
        """Another client of the same tables, with other options."""
        assert self._another is not None
        client = self._another(**options)
        self._opened.append(client)
        return client

    async def close(self) -> None:
        for client in self._opened:
            await client.close()

    async def sleep(self, seconds: float) -> None:
        """Waits; the in-memory backend's clock is set forward instead."""
        if self.target == "memory":
            testing.advance_time(self.client, seconds)
            await asyncio.sleep(0)
        else:
            await asyncio.sleep(seconds)

    def name(self, logical: str) -> str:
        return self.client.table_name(logical)

    def normalize(self, text: str | None) -> str | None:
        """Without the run's prefix and random tokens, so that runs compare."""
        if text is None:
            return None
        text = text.replace(self.prefix, "")
        return re.sub(r"\b[0-9a-f]{16}\b", "<token>", text)

    def error(self, error: BaseException) -> dict[str, Any]:
        fact: dict[str, Any] = {"error": type(error).__name__}
        code = getattr(error, "code", None)
        if code:
            fact["code"] = code
        message = getattr(error, "message", None) if isinstance(error, dynamoxy.DynamoxyError) else str(error)
        fact["message"] = self.normalize(str(message) if message is not None else str(error))
        reasons = getattr(error, "cancellation_reasons", None)
        if reasons:
            fact["reasons"] = [[reason.code, self.normalize(reason.message)] for reason in reasons]
        return fact

    async def fact(self, name: str, action: Awaitable[Any], summary: Callable[[Any], Any] | None = None) -> Any:
        """Records the outcome of ``action`` as the fact ``name``; returns its result (or None)."""
        try:
            result = await action
        except (dynamoxy.DynamoxyError, ValueError, TypeError) as error:
            self.facts[self.scenario][name] = self.error(error)
            return None
        self.facts[self.scenario][name] = {"ok": summary(result) if summary is not None else True}
        return result

    def note(self, name: str, value: Any) -> None:
        self.facts[self.scenario][name] = value

    async def call(self, method: str, operation: str, **params: Any) -> Any:
        table = params.get("table_name")
        return await self.client.call(method, operation, table=table, **params)

    async def table(self, logical: str, **options: Any) -> dynamoxy.table.Table:
        table = self.client.table(logical)
        await table.create(**options)
        return table


def count(output: Any) -> Any:
    return output["count"]


def size_message(output: Any) -> Any:
    return len(output["responses"])


# ---- scenarios -------------------------------------------------------------------------------


async def versions(probe: Probe) -> None:
    """#84: a stale instance never matches a version again."""
    await probe.client.ensure_tables(Player)
    players = probe.client.model(Player)
    await players.create(Player(player_id="p1", name="Ada"))
    stale = await players.get_or_raise(Player.player_id.eq("p1"))
    await players.put(Player(player_id="p1", name="Replaced"))
    stale.name = "Stale"
    await probe.fact("save_after_put", players.save(stale))
    await players.delete(Player.player_id.eq("p1"))
    await players.create(Player(player_id="p1", name="Again"))
    await probe.fact("save_after_delete_and_create", players.save(stale))


async def constraints(probe: Probe) -> None:
    await probe.client.ensure_tables(Account, Player)
    accounts, players = probe.client.model(Account), probe.client.model(Player)
    await accounts.create(Account(account_id="c1", email="c1@example.com"))
    await probe.fact("unique", accounts.create(Account(account_id="c2", email="c1@example.com")))
    await probe.fact("create_existing", accounts.create(Account(account_id="c1", email="c3@example.com")))
    player = await players.create(Player(player_id="c1"))
    await probe.fact("condition", players.update(player, Player.name.set("x"), condition=Player.name == "other"))


async def transactions(probe: Probe) -> None:
    await probe.client.ensure_tables(Account, Wallet)
    await probe.client.model(Account).create(Account(account_id="t1", email="t1@example.com"))
    wallets = probe.client.model(Wallet)
    await wallets.create(Wallet(wallet_id="w1"))

    async def canceled() -> None:
        async with probe.client.transaction() as tx:
            tx.create(Account(account_id="t1", email="t2@example.com"))
            tx.update(Wallet.wallet_id.eq("w1"), Wallet.balance.add(1), condition=Wallet.balance > 5)

    await probe.fact("reasons", canceled())
    token = uuid.uuid4().hex
    for _ in range(2):
        async with probe.client.transaction(token=token) as tx:
            tx.update(Wallet.wallet_id.eq("w1"), Wallet.balance.add(10))
    probe.note("planned_again_with_token", (await wallets.get_or_raise(Wallet.wallet_id.eq("w1"))).balance)

    async def twice() -> None:
        async with probe.client.transaction() as tx:
            tx.update(Wallet.wallet_id.eq("w1"), Wallet.balance.add(1))
            tx.check(Wallet, Wallet.wallet_id.eq("w1"), Wallet.balance >= 0)

    await probe.fact("one_item_twice", twice())


async def index_reads(probe: Probe) -> None:
    """#106: filters and projections of attributes an index does not hold."""
    await probe.table(
        "idx",
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[
            IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S"), projection=Projection.keys_only()),
            IndexDefinition("gsi", "global", ("gk", "S"), projection=Projection.keys_only()),
        ],
    )
    name = probe.name("idx")
    item = {"pk": "a", "sk": "1", "lsk": "x", "gk": "g", "secret": "s", "note": "o", "m": {"x": "s"}}
    await probe.call("put_item", "PutItem", table_name=name, item=item)
    query = {"table_name": name, "index_name": "lsi", "key_condition_expression": "pk = :p"}
    values = {":p": "a", ":s": "s"}
    for select in (None, "ALL_ATTRIBUTES", "COUNT"):
        params = {**query, "filter_expression": "secret = :s", "expression_attribute_values": values}
        if select:
            params["select"] = select
        await probe.fact(f"lsi_query_filter_{select or 'default'}", probe.call("query", "Query", **params), count)
    await probe.fact(
        "lsi_query_filter_order",
        probe.call(
            "query",
            "Query",
            **query,
            filter_expression="note = :o AND m.x = :s AND size(secret) > :n",
            expression_attribute_values={":p": "a", ":o": "o", ":s": "s", ":n": 0},
        ),
        count,
    )
    await probe.fact(
        "lsi_query_filter_with_held",
        probe.call(
            "query",
            "Query",
            **query,
            filter_expression="sk = :one AND secret = :s",
            expression_attribute_values={":p": "a", ":one": "1", ":s": "s"},
        ),
        count,
    )
    await probe.fact(
        "lsi_query_projection",
        probe.call(
            "query", "Query", **query, projection_expression="pk, secret", expression_attribute_values={":p": "a"}
        ),
        lambda output: output["items"],
    )
    await probe.fact(
        "gsi_query_projection",
        probe.call(
            "query",
            "Query",
            table_name=name,
            index_name="gsi",
            key_condition_expression="gk = :g",
            projection_expression="note, m.x, pk, secret",
            expression_attribute_values={":g": "g"},
        ),
        count,
    )
    for index, select, projection in (
        ("lsi", None, None),
        ("lsi", "ALL_ATTRIBUTES", None),
        ("lsi", None, "pk, secret"),
        ("gsi", None, None),
    ):
        params: dict[str, Any] = {
            "table_name": name,
            "index_name": index,
            "filter_expression": "secret = :s",
            "expression_attribute_values": {":s": "s"},
        }
        if select:
            params["select"] = select
        if projection:
            params["projection_expression"] = projection
        label = f"{index}_scan_filter_{select or projection or 'default'}".replace(", ", "_")
        await probe.fact(label, probe.call("scan", "Scan", **params), count)


async def expressions(probe: Probe) -> None:
    """#97: placeholders, long names, attribute_type with a path, the envelope of writes."""
    await probe.table("expr", partition_key=("pk", "S"), sort_key=("sk", "S"))
    name = probe.name("expr")
    key = {"pk": "a", "sk": "1"}
    for size in (255, 256):
        placeholder = "#" + "n" * (size - 1)
        await probe.fact(
            f"name_placeholder_{size}",
            probe.call(
                "get_item",
                "GetItem",
                table_name=name,
                key=key,
                projection_expression=placeholder,
                expression_attribute_names={placeholder: "x"},
            ),
        )
    for used in (True, False):
        await probe.fact(
            f"dash_placeholder_{'used' if used else 'unused'}",
            probe.call(
                "get_item",
                "GetItem",
                table_name=name,
                key=key,
                projection_expression="#a-b" if used else "pk",
                expression_attribute_names={"#a-b": "x"},
            ),
        )
    await probe.fact(
        "dash_placeholder_put",
        probe.call(
            "put_item",
            "PutItem",
            table_name=name,
            item=key,
            condition_expression="attribute_not_exists(#a-b)",
            expression_attribute_names={"#a-b": "x"},
        ),
    )
    for size in (65_535, 65_536):
        await probe.fact(
            f"item_name_{size}", probe.call("put_item", "PutItem", table_name=name, item={**key, "n" * size: "v"})
        )
        await probe.fact(
            f"placeholder_name_{size}",
            probe.call(
                "get_item",
                "GetItem",
                table_name=name,
                key=key,
                projection_expression="#n",
                expression_attribute_names={"#n": "n" * size},
            ),
        )
    await probe.fact(
        "map_key_65536",
        probe.call("put_item", "PutItem", table_name=name, item={**key, "m": {"n" * 65_536: "v"}}),
    )
    await probe.call("put_item", "PutItem", table_name=name, item={**key, "a": "x", "b": "S"})
    await probe.fact(
        "attribute_type_path_filter",
        probe.call(
            "query",
            "Query",
            table_name=name,
            key_condition_expression="pk = :p",
            filter_expression="attribute_type(a, b)",
            expression_attribute_values={":p": "a"},
        ),
        count,
    )
    await probe.fact(
        "attribute_type_path_update",
        probe.call(
            "update_item",
            "UpdateItem",
            table_name=name,
            key=key,
            update_expression="SET c = :c",
            condition_expression="attribute_type(a, b)",
            expression_attribute_values={":c": "c"},
        ),
    )
    await probe.fact(
        "reserved_word_put",
        probe.call("put_item", "PutItem", table_name=name, item=key, condition_expression="attribute_exists(status)"),
    )
    await probe.fact(
        "reserved_word_get",
        probe.call("get_item", "GetItem", table_name=name, key=key, projection_expression="status"),
    )
    missing = probe.name("missing")
    select = f'SELECT * FROM "{name}" WHERE pk = ? AND sk = ?'
    await probe.fact(
        "read_transaction_missing_table",
        probe.client.execute_transaction(
            [(select, ["a", "1"]), (f'SELECT * FROM "{missing}" WHERE pk = ? AND sk = ?', ["a", "1"])]
        ),
    )
    await probe.fact(
        "transact_get_missing_table",
        probe.call("transact_get_items", "TransactGetItems", transact_items=[{"table_name": missing, "key": key}]),
    )
    await probe.fact("get_missing_table", probe.call("get_item", "GetItem", table_name=missing, key=key))


async def sizes(probe: Probe) -> None:
    """#93: local index entries in the 400 KB limit, the 4 MB of transactions."""
    await probe.table(
        "lsi",
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S"), projection=Projection.all())],
    )
    await probe.table("big", partition_key=("pk", "S"), sort_key=("sk", "S"))
    lsi, big = probe.name("lsi"), probe.name("big")

    def sized(total: int, sk: str, **extra: str) -> dict[str, Any]:
        item: dict[str, Any] = {"pk": "b", "sk": sk, **extra}
        used = sum(len(name) + len(value) for name, value in item.items()) + len("filler")
        return {**item, "filler": "a" * (total - used)}

    for total in (204_800, 204_801):
        await probe.fact(
            f"local_index_put_{total}",
            probe.call("put_item", "PutItem", table_name=lsi, item=sized(total, f"all{total}", lsk="x")),
        )
    await probe.call("put_item", "PutItem", table_name=lsi, item=sized(150 * KB, "grow", lsk="x"))
    await probe.fact(
        "local_index_update",
        probe.call(
            "update_item",
            "UpdateItem",
            table_name=lsi,
            key={"pk": "b", "sk": "grow"},
            update_expression="SET more = :v",
            expression_attribute_values={":v": "m" * (60 * KB)},
        ),
    )
    await probe.fact(
        "local_index_transaction_put",
        probe.call(
            "transact_write_items",
            "TransactWriteItems",
            transact_items=[{"kind": "put", "table_name": lsi, "item": sized(210 * KB, "tx", lsk="x")}],
        ),
    )
    filler = "c" * (390 * KB)

    def updates(many: int, pk: str = "upd", condition: str | None = None) -> list[dict[str, Any]]:
        operations: list[dict[str, Any]] = []
        for sk in range(many):
            operation: dict[str, Any] = {
                "kind": "update",
                "table_name": big,
                "key": {"pk": pk, "sk": f"{sk:02}"},
                "update_expression": "SET filler = :v",
                "expression_attribute_values": {":v": filler},
            }
            if condition is not None:
                operation["condition_expression"] = condition
                used = {":w": "w", ":ww": "ww", ":t": "S"}  # :t a type name, as long as :w
                extra = {name: value for name, value in used.items() if re.search(rf"{name}\b", condition)}
                operation["expression_attribute_values"] = {":v": filler, **extra}
            operations.append(operation)
        return operations

    await probe.fact(
        "payload_updates_11", probe.call("transact_write_items", "TransactWriteItems", transact_items=updates(11))
    )
    await probe.fact(
        "payload_updates_longer_key",
        probe.call("transact_write_items", "TransactWriteItems", transact_items=updates(11, "updupd")),
    )
    puts = [
        {"kind": "put", "table_name": big, "item": {"pk": "upd", "sk": f"{sk:02}", "filler": filler}}
        for sk in range(11)
    ]
    await probe.fact("payload_puts_11", probe.call("transact_write_items", "TransactWriteItems", transact_items=puts))
    # How conditions, deletes and condition checks count (the payload size of the refusal says).
    for label, condition in (
        ("exists_pk", "attribute_exists(pk)"),
        ("exists_long", "attribute_exists(abcdefghij)"),
        ("exists_nested", "attribute_exists(ab.cd)"),
        ("compare", "note = :w"),
        ("compare_longer_value", "note = :ww"),
        ("compare_paths", "note = alt"),
        ("compare_size", "size(note) > :w"),
        ("not_equal", "note <> :w"),
        ("begins_with", "begins_with(note, :w)"),
        ("contains", "contains(note, :w)"),
        ("attribute_type", "attribute_type(note, :t)"),
        ("between", "note BETWEEN :w AND :w"),
        ("in", "note IN (:w, :w)"),
        ("and", "attribute_exists(pk) AND attribute_exists(pk)"),
        ("or", "attribute_exists(pk) OR attribute_exists(pk)"),
        ("not", "NOT attribute_exists(pk)"),
    ):
        await probe.fact(
            f"payload_updates_condition_{label}",
            probe.call("transact_write_items", "TransactWriteItems", transact_items=updates(11, condition=condition)),
        )
    extra_key = {"pk": "other", "sk": "00"}
    for label, extra in (
        ("delete", {"kind": "delete", "table_name": big, "key": extra_key}),
        (
            "check",
            {
                "kind": "condition_check",
                "table_name": big,
                "key": extra_key,
                "condition_expression": "attribute_not_exists(pk)",
            },
        ),
        (
            "put_with_condition",
            {"kind": "put", "table_name": big, "item": extra_key, "condition_expression": "attribute_not_exists(pk)"},
        ),
    ):
        await probe.fact(
            f"payload_updates_plus_{label}",
            probe.call("transact_write_items", "TransactWriteItems", transact_items=[*updates(11), extra]),
        )
    # Open after the run of 2026-12-24, which found that an expression counts as its text and its values: what the
    # name behind a placeholder adds, spaces, and the values of a DELETE.
    for label, expression, names, values in (
        ("placeholder", "SET #f = :v", {"#f": "filler"}, {}),
        ("spaces", "SET  filler  =  :v", None, {}),
        ("second_value", "SET filler = :v, note = :w", None, {":w": "w"}),
        ("delete_from_set", "SET filler = :v DELETE tags :s", None, {":s": {"abc"}}),
    ):
        operations = updates(11)
        for operation in operations:
            operation["update_expression"] = expression
            operation["expression_attribute_values"] = {":v": filler, **values}
            if names:
                operation["expression_attribute_names"] = names
        await probe.fact(
            f"payload_updates_{label}",
            probe.call("transact_write_items", "TransactWriteItems", transact_items=operations),
        )
    # Open after run 6: whether that name counts as often as it is used, or once. It is long, so that the size says it.
    for times in (1, 2, 3):
        operations = updates(11, condition=" AND ".join(["attribute_exists(#n)"] * times))
        for operation in operations:
            operation["expression_attribute_names"] = {"#n": "n" * 1000}
        await probe.fact(
            f"payload_updates_placeholder_used_{times}",
            probe.call("transact_write_items", "TransactWriteItems", transact_items=operations),
        )
    await probe.fact(
        "payload_updates_10", probe.call("transact_write_items", "TransactWriteItems", transact_items=updates(10))
    )
    for sk in range(11):
        await probe.call("put_item", "PutItem", table_name=big, item={"pk": "get", "sk": f"{sk:02}", "filler": filler})
    for many in (10, 11):
        gets = [{"table_name": big, "key": {"pk": "get", "sk": f"{sk:02}"}} for sk in range(many)]
        await probe.fact(
            f"transact_get_{many}",
            probe.call("transact_get_items", "TransactGetItems", transact_items=gets),
            size_message,
        )
    await probe.fact(
        "update_charge_over_400kb",
        probe.call(
            "update_item",
            "UpdateItem",
            table_name=big,
            key={"pk": "new", "sk": "00"},
            update_expression="SET filler = :v",
            expression_attribute_values={":v": "c" * 409_580},
        ),
    )
    # Open after the same run: whether a value over 400 KB that the item would not store is refused, and before the
    # condition is.
    for label, expression, condition in (
        ("unused", "SET padded = if_not_exists(padded, :v)", None),
        ("condition_fails", "SET added = :v", "attribute_not_exists(pk)"),
    ):
        if label == "unused":
            await probe.call("put_item", "PutItem", table_name=big, item={"pk": "small", "sk": "00", "padded": "x"})
        await probe.fact(
            f"update_value_over_400kb_{label}",
            probe.call(
                "update_item",
                "UpdateItem",
                table_name=big,
                key={"pk": "small", "sk": "00"},
                update_expression=expression,
                condition_expression=condition,
                expression_attribute_values={":v": "c" * 409_700},
            ),
        )
    # Which mistake a batch with a key given twice and an item over 400 KB is refused for (#492).
    twice = [("delete", {"pk": "twice", "sk": "0"})] * 2
    large = [("put", sized(410_000, "large"))]
    for label, requests in (
        ("twice_then_too_large", {big: [*twice, *large]}),
        ("too_large_then_twice", {big: [*large, *twice]}),
    ):
        await probe.fact(f"batch_{label}", probe.call("batch_write_item", "BatchWriteItem", request_items=requests))
    # The AWS SDK sends the tables in a random order: every answer that twelve requests get.
    for label, requests in (
        ("twice_in_big_too_large_in_lsi", {big: twice, lsi: large}),
        ("twice_in_lsi_too_large_in_big", {lsi: twice, big: large}),
    ):
        answers = set()
        for _ in range(12):
            try:
                await probe.call("batch_write_item", "BatchWriteItem", request_items=requests)
            except dynamoxy.DynamoxyError as error:
                answers.add(json.dumps(probe.error(error), sort_keys=True))
        probe.note(f"batch_{label}", [json.loads(answer) for answer in sorted(answers)])


async def tables(probe: Probe) -> None:
    """#87: changes while a table or index is being created, and billing switches."""
    table = probe.client.table("creating")
    await table.create(partition_key=("pk", "S"), wait=False)
    await probe.fact("ttl_while_creating", table.enable_time_to_live("expires"))
    await probe.fact(
        "index_while_creating",
        table.add_index(IndexDefinition("by_a", "global", ("a", "S")), billing=dynamoxy.Billing(), wait=False),
    )
    await table.wait_until_active(timeout=WAIT)
    # Another name: emulators take the first index while the table is being created.
    await table.add_index(IndexDefinition("by_c", "global", ("c", "S")), wait=False)
    await probe.fact(
        "second_index_while_creating",
        table.add_index(IndexDefinition("by_b", "global", ("b", "S")), billing=dynamoxy.Billing(), wait=False),
    )
    await table.wait_until_active(timeout=WAIT)

    billed = await probe.table(
        "billing", partition_key=("pk", "S"), indexes=[IndexDefinition("gsi1", "global", ("gk", "S"))]
    )
    name = probe.name("billing")
    await probe.fact(
        "provisioned_without_index_capacity",
        probe.call(
            "update_table",
            "UpdateTable",
            table_name=name,
            billing_mode="PROVISIONED",
            provisioned_throughput=(1, 1),
        ),
    )
    await billed.wait_until_active(timeout=WAIT)
    await probe.fact("provisioned", billed.update_settings(billing=dynamoxy.Billing.provisioned(1, 1)))
    await probe.fact(
        "index_without_capacity_on_provisioned",
        probe.call(
            "update_table",
            "UpdateTable",
            table_name=name,
            attribute_definitions=[("gk2", "S")],
            global_secondary_index_updates=[
                {"create": {"index_name": "gsi2", "key_schema": ("gk2", None), "projection": ("KEYS_ONLY", [])}}
            ],
        ),
    )
    await billed.wait_until_active(timeout=WAIT)
    await probe.fact("on_demand_again", billed.update_settings(billing=dynamoxy.Billing()))
    described = await probe.call("describe_table", "DescribeTable", table_name=name)
    capacity = described["global_secondary_indexes"][0]["provisioned_throughput"]
    probe.note("index_capacity_on_demand", list(capacity) if capacity else [0, 0])
    await probe.fact(
        "index_capacity_on_on_demand",
        probe.call(
            "update_table",
            "UpdateTable",
            table_name=name,
            global_secondary_index_updates=[{"update": {"index_name": "gsi1", "provisioned_throughput": (1, 1)}}],
        ),
    )
    await billed.wait_until_active(timeout=WAIT)


async def partiql(probe: Probe) -> None:
    await probe.table("pq", partition_key=("pk", "S"), sort_key=("sk", "S"))
    name = probe.name("pq")
    insert = f"INSERT INTO \"{name}\" VALUE {{'pk': ?, 'sk': ?}}"
    for sk in ("1", "2", "3", "4"):
        await probe.client.execute(insert, "a", sk)
    await probe.fact("insert_existing", probe.client.execute(insert, "a", "1"))
    await probe.fact(
        "transaction_insert_existing", probe.client.execute_transaction([(insert, ["b", "1"]), (insert, ["a", "1"])])
    )
    await probe.fact(
        "batch_insert_existing",
        probe.client.batch_execute([(insert, ["c", "1"]), (insert, ["a", "1"])]),
        lambda rows: [row["error"][0] if row["error"] else None for row in rows],
    )
    await probe.fact(
        "select_page",
        probe.call(
            "execute_statement",
            "ExecuteStatement",
            statement=f'SELECT * FROM "{name}" WHERE pk = ?',
            parameters=["a"],
            consistent_read=True,
            limit=2,
        ),
        lambda output: {
            "items": len(output["items"]),
            "next": output["next_token"] is not None,
            "last": output["last_evaluated_key"],
        },
    )


async def partiql_rules(probe: Probe) -> None:
    """What dynoxide-rs's captures and the differential tests leave open (docs/parity, open questions)."""
    await probe.table(
        "pqr",
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S"), projection=Projection.all())],
    )
    name = probe.name("pqr")
    here = f'"{name}"'

    def seen(output: Any) -> Any:
        units = output["consumed_capacity"]["capacity_units"] if output["consumed_capacity"] else None
        return {
            "keys": [item.get("pk", "") + item.get("sk", "") for item in output["items"]],
            "units": units,
            "next": output["next_token"] is not None,
        }

    async def ask(fact: str, text: str, *parameters: Any, **options: Any) -> None:
        options = {"return_consumed_capacity": "TOTAL"} | options
        call = probe.call(
            "execute_statement", "ExecuteStatement", statement=text, parameters=list(parameters) or None, **options
        )
        await probe.fact(fact, call, seen)

    for pk, sk in (("a", "1"), ("a", "2"), ("a", "3"), ("b", "1"), ("b", "2")):
        item = {"pk": pk, "sk": sk, "lsk": sk, "n": 1, "tags": {"x"}, "z": "z" * 700}
        await probe.call("put_item", "PutItem", table_name=name, item=item)

    # A negated sort key in an OR: refused beside pk = 'a'. Is it beside an IN?
    await ask("negated_key_equal", f"SELECT * FROM {here} WHERE pk = 'a' AND (n = 5 OR NOT sk = '1')")
    await ask("negated_key_in_one", f"SELECT * FROM {here} WHERE pk IN ['a'] AND (n = 5 OR NOT sk = '1')")
    await ask("negated_key_in_two", f"SELECT * FROM {here} WHERE pk IN ['a', 'b'] AND (n = 5 OR NOT sk = '1')")
    await ask("negated_key_scan", f"SELECT * FROM {here} WHERE size(pk) > 0 AND (n = 5 OR NOT sk = '1')")
    # The order of the sort key when ORDER BY names the partition key alone.
    await ask("order_by_partition", f"SELECT * FROM {here} WHERE pk = 'a' ORDER BY pk")
    await ask("order_by_partition_ascending", f"SELECT * FROM {here} WHERE pk = 'a' ORDER BY pk ASC")
    await ask("order_by_partitions", f"SELECT * FROM {here} WHERE pk IN ['a', 'b'] ORDER BY pk ASC")
    # Keys given an empty value.
    await ask("empty_key_update", f"UPDATE {here} SET n = 2 WHERE pk = 'a' AND sk = ''")
    await ask("empty_key_delete", f"DELETE FROM {here} WHERE pk = 'a' AND sk = ''")
    await ask("empty_key_select", f"SELECT * FROM {here} WHERE pk = 'a' AND sk = ''")
    delete = f"DELETE FROM {here} WHERE pk = 'a' AND sk = ''"
    await probe.fact(
        "empty_key_batch",
        probe.client.batch_execute([(delete, [])]),
        lambda rows: [row["error"][:2] if row["error"] else None for row in rows],
    )
    await probe.fact("empty_key_transaction", probe.client.execute_transaction([(delete, [])]))
    # A whole item as a parameter, and parameters inside values outside INSERT.
    await ask("insert_value_parameter", f"INSERT INTO {here} VALUE ?", {"pk": "i", "sk": "1"})
    await ask("set_list_of_parameters", f"UPDATE {here} SET l = [?] WHERE pk = 'a' AND sk = '1'", 1)
    await ask("set_map_of_parameters", f"UPDATE {here} SET m = {{'x': ?}} WHERE pk = 'a' AND sk = '1'", 1)
    # set_add and set_delete of another type, with a condition that fails.
    for function in ("set_add", "set_delete"):
        text = f"UPDATE {here} SET tags = {function}(tags, ?) WHERE pk = 'a' AND sk = '1'"
        await ask(f"{function}_of_text", text, "y")
        await ask(f"{function}_of_text_unmet", f"{text} AND n = 9", "y")
        await ask(f"{function}_of_numbers", text, {1})
    # Two mistakes in one DELETE: which is named.
    await ask(
        "delete_two_mistakes",
        f"DELETE FROM {here} WHERE pk = 'a' AND sk = '1' AND begins_with(n, 1) RETURNING ALL NEW *",
    )
    # What reads cost, of a table of a few partitions, and of keys.
    await ask("units_scan", f"SELECT * FROM {here}")
    await ask("units_scan_filter", f"SELECT * FROM {here} WHERE n = 5")
    await ask("units_keys", f"SELECT * FROM {here} WHERE pk = 'a' AND sk IN ['1', '2', '3', '9']")
    await ask("units_partitions", f"SELECT * FROM {here} WHERE pk IN ['a', 'b', 'none']")
    # Whether a NextToken belongs to its statement.
    page = await probe.call(
        "execute_statement", "ExecuteStatement", statement=f"SELECT * FROM {here} WHERE pk = 'a'", limit=1
    )
    token = page["next_token"]
    await ask("token_same_statement", f"SELECT * FROM {here} WHERE pk = 'a'", next_token=token)
    await ask("token_other_limit", f"SELECT * FROM {here} WHERE pk = 'a'", next_token=token, limit=2)
    await ask("token_other_statement", f"SELECT * FROM {here} WHERE pk = 'b'", next_token=token)
    # Reserved words that are no component of a path (after a dot DynamoDB refuses each).
    for word in ("size", "value", "group", "date", "count"):
        await ask(f"reserved_{word}_selected", f"SELECT {word} FROM {here} WHERE pk = 'a'")
        await ask(f"reserved_{word}_compared", f"SELECT * FROM {here} WHERE pk = 'a' AND {word} = 1")
        await ask(f"reserved_{word}_set", f"UPDATE {here} SET {word} = 1 WHERE pk = 'a' AND sk = '1'")
    # A key as a bound of BETWEEN: whether it gives the read a range, which overlaps with every other.
    await ask("key_as_bound", f"SELECT * FROM {here} WHERE pk = 'a' AND (z BETWEEN sk AND 'zz' OR n = 5)")
    await ask("in_none", f"SELECT * FROM {here} WHERE pk = 'a' AND n IN []")
    many = ", ".join(f"'k{number}'" for number in range(51))
    await ask("in_51_partitions", f"SELECT * FROM {here} WHERE pk IN [{many}]")
    await ask("insert_key_twice", f"INSERT INTO {here} VALUE {{'pk': 'i2', 'sk': '1', 'n': 1, 'n': 2}}")
    await ask("insert_key_twice_stored", f"SELECT * FROM {here} WHERE pk = 'i2' AND n = 2")

    # Item collections of deletes of missing items, of condition checks, and of several writes of one collection.
    def collections(output: Any) -> Any:
        found = output["item_collection_metrics"] or {}
        entries = [found] if "item_collection_key" in found else found.get(name, [])
        return sorted(entry["item_collection_key"]["pk"] for entry in entries)

    options = {"return_item_collection_metrics": True}
    missing = probe.call("delete_item", "DeleteItem", table_name=name, key={"pk": "none", "sk": "1"}, **options)
    await probe.fact("collections_delete_missing", missing, collections)
    deletes = [("delete", {"pk": pk, "sk": sk}) for pk, sk in (("a", "8"), ("a", "9"), ("none", "1"))]
    batch = probe.call("batch_write_item", "BatchWriteItem", request_items={name: deletes}, **options)
    await probe.fact("collections_batch", batch, collections)
    actions = [
        {"kind": "delete", "table_name": name, "key": {"pk": "a", "sk": "9"}},
        {"kind": "put", "table_name": name, "item": {"pk": "a", "sk": "8"}},
        {
            "kind": "condition_check",
            "table_name": name,
            "key": {"pk": "b", "sk": "1"},
            "condition_expression": "attribute_exists(pk)",
        },
        {"kind": "delete", "table_name": name, "key": {"pk": "none", "sk": "1"}},
    ]
    transaction = probe.call("transact_write_items", "TransactWriteItems", transact_items=actions, **options)
    await probe.fact("collections_transaction", transaction, collections)

    # What a transaction costs that makes an item with a local index entry smaller (#506).
    def units(output: Any) -> Any:
        return [entry["capacity_units"] for entry in output["consumed_capacity"]]

    for fact, size in (("units_grown", 20_000), ("units_shrunk", 0)):
        put = {"kind": "put", "table_name": name, "item": {"pk": "s", "sk": "1", "lsk": "l", "z": "z" * size}}
        written = probe.call(
            "transact_write_items", "TransactWriteItems", transact_items=[put], return_consumed_capacity="TOTAL"
        )
        await probe.fact(fact, written, units)
    # What a condition check costs, of an item of 20 KB.
    await probe.call("put_item", "PutItem", table_name=name, item={"pk": "s", "sk": "2", "z": "z" * 20_000})
    check = {
        "kind": "condition_check",
        "table_name": name,
        "key": {"pk": "s", "sk": "2"},
        "condition_expression": "attribute_exists(pk)",
    }
    await probe.fact(
        "units_condition_check",
        probe.call(
            "transact_write_items", "TransactWriteItems", transact_items=[check], return_consumed_capacity="TOTAL"
        ),
        lambda output: [
            [entry["capacity_units"], entry["read_capacity_units"], entry["write_capacity_units"]]
            for entry in output["consumed_capacity"]
        ],
    )
    # Two mistakes in one PutItem: an item over 400 KB, and redundant parentheses (#506).
    await probe.fact(
        "put_two_mistakes",
        probe.call(
            "put_item",
            "PutItem",
            table_name=name,
            item={"pk": "t", "sk": "1", "z": "z" * 409_700},
            condition_expression="((n = :n))",
            expression_attribute_values={":n": 1},
        ),
    )


async def partiql_open(probe: Probe) -> None:
    """What run 6 left open of PartiQL, and of what reads cost (docs/parity, open questions)."""
    await probe.table(
        "pqo",
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[
            IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S"), projection=Projection.all()),
            IndexDefinition("gsi", "global", ("gk", "S"), projection=Projection.all()),
        ],
    )
    await probe.table("pqbinary", partition_key=("pk", "S"), sort_key=("sk", "B"))
    name = probe.name("pqo")
    here, binary = f'"{name}"', f'"{probe.name("pqbinary")}"'
    one = "WHERE pk = 'a' AND sk = '1'"

    def units(output: Any) -> Any:
        return output["consumed_capacity"]["capacity_units"] if output["consumed_capacity"] else None

    def seen(output: Any) -> Any:
        return {"found": len(output["items"]), "units": units(output)}

    async def ask(fact: str, text: str, *parameters: Any) -> None:
        call = probe.call(
            "execute_statement",
            "ExecuteStatement",
            statement=text,
            parameters=list(parameters) or None,
            return_consumed_capacity="TOTAL",
        )
        await probe.fact(fact, call, seen)

    async def stored(fact: str, *names: str) -> None:
        item = await probe.client.table("pqo").get({"pk": "a", "sk": "1"}, consistent=True)
        probe.note(fact, {each: (item or {}).get(each) for each in names})

    for pk, sk in (("a", "1"), ("a", "2"), ("a", "3"), ("b", "1"), ("b", "2")):
        item = {"pk": pk, "sk": sk, "lsk": sk, "gk": "g", "l": ["x"], "m": {"x": "y"}}
        await probe.call("put_item", "PutItem", table_name=name, item=item)

    # A parameter in a list or a map, which SET l = [?] and SET m = {'x': ?} refuse, elsewhere.
    await ask("list_append_of_parameter", f"UPDATE {here} SET l = list_append(l, [?]) {one}", "z")
    await ask("list_append_of_whole_list", f"UPDATE {here} SET l = list_append(l, ?) {one}", ["w"])
    await ask("if_not_exists_of_parameter", f"UPDATE {here} SET q = if_not_exists(q, [?]) {one}", "z")
    await stored("list_append_stored", "l", "q")
    await ask("list_of_parameter_compared", f"SELECT * FROM {here} WHERE pk = 'b' AND l = [?]", "x")
    await ask("map_of_parameter_compared", f"SELECT * FROM {here} WHERE pk = 'b' AND m = {{'x': ?}}", "y")
    await ask("list_of_parameter_in_update", f"UPDATE {here} SET n = 1 WHERE pk = 'b' AND sk = '1' AND l = [?]", "x")
    # A map with a key given twice.
    await ask("set_map_key_twice", f"UPDATE {here} SET twice = {{'a': 1, 'a': 2}} {one}")
    await stored("set_map_key_twice_stored", "twice")
    await ask("map_key_twice_compared", f"SELECT * FROM {here} WHERE pk = 'a' AND m = {{'x': 'z', 'x': 'y'}}")

    # Whether sort key values count toward the 50 reads.
    def listed(many: int, prefix: str = "") -> str:
        return ", ".join(f"'{prefix}{number}'" for number in range(many))

    await ask("reads_50_sort_keys", f"SELECT * FROM {here} WHERE pk = 'a' AND sk IN [{listed(50)}]")
    await ask("reads_51_sort_keys", f"SELECT * FROM {here} WHERE pk = 'a' AND sk IN [{listed(51)}]")
    for sorts in (5, 6):
        text = f"SELECT * FROM {here} WHERE pk IN [{listed(10, 'k')}] AND sk IN [{listed(sorts)}]"
        await ask(f"reads_10_by_{sorts}_keys", text)
    # Empty bounds and prefixes, empty binary keys, and an empty key that a transaction or a batch reads.
    await ask("empty_bound_above", f"SELECT * FROM {here} WHERE pk = 'a' AND sk > ''")
    await ask("empty_bound_below", f"SELECT * FROM {here} WHERE pk = 'a' AND sk < ''")
    await ask("empty_bound_between", f"SELECT * FROM {here} WHERE pk = 'a' AND sk BETWEEN '' AND '2'")
    await ask("empty_prefix", f"SELECT * FROM {here} WHERE pk = 'a' AND begins_with(sk, '')")
    key = "WHERE pk = 'a' AND sk = ?"
    await ask("empty_binary_select", f"SELECT * FROM {binary} {key}", b"")
    await ask("empty_binary_update", f"UPDATE {binary} SET n = 1 {key}", b"")
    await ask("empty_binary_delete", f"DELETE FROM {binary} {key}", b"")
    await ask("empty_binary_insert", f"INSERT INTO {binary} VALUE {{'pk': 'a', 'sk': ?}}", b"")
    await ask("empty_binary_bound", f"SELECT * FROM {binary} WHERE pk = 'a' AND sk > ?", b"")
    read = [(f"SELECT * FROM {here} WHERE pk = 'a' AND sk = ''", [])]
    await probe.fact("empty_key_transaction_select", probe.client.execute_transaction(read))
    await probe.fact(
        "empty_key_batch_select",
        probe.client.batch_execute(read),
        lambda rows: [row["error"][:2] if row["error"] else None for row in rows],
    )
    # What reads without a key cost of a small on-demand table and its indexes.
    for _ in range(100):  # the global index follows the table
        if await probe.client.table("pqo").query(dynamoxy.F("gk") == "g", index="gsi").count() == 5:
            break
        await asyncio.sleep(0.2)
    for index in ("lsi", "gsi"):
        await ask(f"units_select_of_{index}", f'SELECT * FROM {here}."{index}"')
        await ask(f"units_select_of_{index}_filter", f'SELECT * FROM {here}."{index}" WHERE l = 5')
    scans: dict[str, dict[str, Any]] = {
        "table": {},
        "table_consistent": {"consistent_read": True},
        "table_one_of_4_segments": {"segment": 0, "total_segments": 4},
        "lsi": {"index_name": "lsi"},
        "gsi": {"index_name": "gsi"},
    }
    for label, options in scans.items():
        scan = probe.call("scan", "Scan", table_name=name, return_consumed_capacity="TOTAL", **options)
        await probe.fact(f"units_scan_of_{label}", scan, units)


async def table_settings(probe: Probe) -> None:
    table = await probe.table("ttl", partition_key=("pk", "S"))
    await table.enable_time_to_live("expires")
    await table.delete_table()
    await table.create(partition_key=("pk", "S"))
    probe.note("ttl_after_created_again", (await table.time_to_live()).status)
    # Tags that DynamoDB's documentation rules out, one by one: the code and the message of each.
    refused: tuple[tuple[str, dict[str, str]], ...] = (
        ("reserved", {"aws:team": "a"}),
        ("empty_key", {"": "a"}),
        ("empty_value", {"team": ""}),
        ("character", {"team#1": "a"}),
        ("long_key", {"k" * 129: "a"}),
        ("long_value", {"team": "v" * 257}),
        ("none", {}),
    )
    for label, tags in refused:
        await probe.fact(f"tag_{label}", table.tag(tags))
    # Open after run 6: the same tags of a new table, and which characters a value may hold.
    for label, tags in refused[:-1]:
        new = probe.client.table(f"tagged-{label.replace('_', '-')}")
        await probe.fact(f"create_tag_{label}", new.create(partition_key=("pk", "S"), tags=tags, wait=False))
    for part in ("key", "value"):
        taken, not_taken = "", dict[str, str | None]()
        for character in TAG_CHARACTERS:
            tag = {f"k{character}k": "a"} if part == "key" else {"team": f"a{character}a"}
            try:
                await table.tag(tag)
                taken += character
                if part == "key":  # a table holds 50 tags
                    await table.untag(*tag)
            except dynamoxy.DynamoxyError as error:  # whatever it is: the other characters are asked for all the same
                not_taken[character] = probe.error(error)["message"]
            if probe.target == "aws":  # which takes five of these a second
                await asyncio.sleep(0.5)
        probe.note(f"tag_{part}_characters", {"taken": taken, "refused": not_taken})
    await probe.table(
        "icm",
        partition_key=("pk", "S"),
        sort_key=("sk", "S"),
        indexes=[IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S"), projection=Projection.keys_only())],
    )
    name = probe.name("icm")

    def metrics(entries: Any) -> Any:
        return [entry["size_estimate_range_gb"] for entry in entries]

    put = await probe.call(
        "put_item",
        "PutItem",
        table_name=name,
        item={"pk": "c", "sk": "1", "lsk": "x"},
        return_item_collection_metrics=True,
    )
    probe.note("metrics_put", metrics([put["item_collection_metrics"]]) if put["item_collection_metrics"] else None)
    batch = await probe.call(
        "batch_write_item",
        "BatchWriteItem",
        request_items={name: [("put", {"pk": "c", "sk": "2", "lsk": "y"})]},
        return_item_collection_metrics=True,
    )
    probe.note("metrics_batch", metrics(batch["item_collection_metrics"].get(name, [])))
    transaction = await probe.call(
        "transact_write_items",
        "TransactWriteItems",
        transact_items=[{"kind": "put", "table_name": name, "item": {"pk": "c", "sk": "3", "lsk": "z"}}],
        return_item_collection_metrics=True,
    )
    probe.note("metrics_transaction", metrics(transaction["item_collection_metrics"].get(name, [])))
    cost = await probe.call(
        "put_item",
        "PutItem",
        table_name=name,
        item={"pk": "d", "sk": "1", "lsk": "x", "filler": "f" * 1500},
        return_consumed_capacity="INDEXES",
    )
    probe.note("capacity_put", cost["consumed_capacity"]["capacity_units"] if cost["consumed_capacity"] else None)
    read = await probe.call(
        "get_item",
        "GetItem",
        table_name=name,
        key={"pk": "d", "sk": "1"},
        consistent_read=True,
        return_consumed_capacity="TOTAL",
    )
    probe.note("capacity_get", read["consumed_capacity"]["capacity_units"] if read["consumed_capacity"] else None)


# ---- what came after 0.4.0 ---------------------------------------------------------------------


class Ticket(Model, table="tickets"):
    """Versioned, with a unique code."""

    ticket_id: Attr[str] = partition_key()
    code: Attr[str] = field(unique=True)
    note: Attr[str] = field(default="")
    version: Attr[str] = dynamoxy.version()


class Session(Model, table="sessions"):
    session_id: Attr[str] = partition_key()
    expires_at: Attr[datetime] = dynamoxy.ttl()


class Tenant(Model, table="shared", entity="Tenant"):
    pk: Attr[str] = partition_key(template="T#{tenant}")
    sk: Attr[str] = sort_key(template="PROFILE")
    tenant: Attr[str]


class Invoice(Model, table="shared", entity="Invoice"):
    """Its number is stored in its key only."""

    pk: Attr[str] = partition_key(template="T#{tenant}")
    sk: Attr[str] = sort_key(template="I#{number}")
    tenant: Attr[str]
    number: Attr[str] = field(from_key=True)
    status: Attr[str] = field(default="open")

    by_status = dynamoxy.GlobalIndex("by-status", partition_key=status)


class Lose:
    """A middleware that takes the answer of the next request of ``operation``, after it was applied."""

    def __init__(self, client: dynamoxy.Client) -> None:
        self.operation = ""
        self.how: type[BaseException] = asyncio.CancelledError
        client.use(self)

    async def __call__(self, request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if request.operation == self.operation:
            self.operation = ""
            if self.how is asyncio.CancelledError:
                raise asyncio.CancelledError
            raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
        return response


async def settling(probe: Probe) -> None:
    """ADR 0036, 0044, 0046: a write whose answer is lost, and the same call made again after a cut one."""
    await probe.client.ensure_tables(Wallet, Ticket)
    client = probe.another()
    lose = Lose(client)
    wallets, tickets = client.model(Wallet), client.model(Ticket)

    once = uuid.uuid4().hex[:12]  # DynamoDB remembers a token for ten minutes, also for another run's tables

    async def held(key: str) -> Any:
        item = await wallets.get(Wallet.wallet_id.eq(key), consistent=True)
        return None if item is None else item.balance

    async def token_update(key: str) -> Any:
        return await wallets.update(Wallet.wallet_id.eq(key), Wallet.balance.add(1), token=f"{once}-{key}")

    for how, label in ((dynamoxy.WriteOutcomeUnknownError, "lost"), (asyncio.CancelledError, "cut")):
        for kind, operation in (
            ("create", "PutItem"),
            ("save", "PutItem"),
            ("update", "UpdateItem"),
            ("update_token", "TransactWriteItems"),
            ("transaction", "TransactWriteItems"),
            ("delete", "DeleteItem"),
        ):
            key = f"{label}-{kind}"
            wallet = Wallet(wallet_id=key, balance=1)
            if kind != "create":
                await wallets.create(wallet)
                wallet.balance = 2 if kind == "save" else 1

            async def make(kind: str = kind, key: str = key, wallet: Wallet = wallet) -> None:
                match kind:
                    case "create":
                        await wallets.create(wallet)
                    case "save":
                        await wallets.save(wallet)
                    case "update":
                        await wallets.update(wallet, Wallet.balance.add(1))
                    case "update_token":
                        await token_update(key)
                    case "transaction":
                        async with client.transaction() as tx:
                            tx.update(wallet, Wallet.balance.add(1))
                    case _:
                        await wallets.delete(wallet)

            lose.operation, lose.how = operation, how
            if label == "cut":
                try:
                    await make()
                except asyncio.CancelledError:
                    pass
                else:
                    probe.note(f"{key}_was_not_cut", True)
                if kind == "transaction":  # settled by the instance's next write alone
                    await probe.fact(f"{key}_then_save", wallets.save(wallet))
                else:
                    await probe.fact(f"{key}_again", make())
            else:
                await probe.fact(key, make())
            probe.note(f"{key}_holds", await held(key))
    # Writes with guard items are transactions.
    ticket = Ticket(ticket_id="t1", code="c1")
    lose.operation, lose.how = "TransactWriteItems", asyncio.CancelledError
    try:
        await tickets.create(ticket)
    except asyncio.CancelledError:
        await probe.fact("cut_unique_create_again", tickets.create(ticket))
    ticket.code = "c2"
    lose.operation = "TransactWriteItems"
    try:
        await tickets.save(ticket)
    except asyncio.CancelledError:
        ticket.note = "changed since"
        await probe.fact("cut_unique_save_then_another", tickets.save(ticket))
    report = await tickets.verify_unique()
    probe.note("unique_after_cut_writes", [report.ok, report.items, report.guards])


async def tokens(probe: Probe) -> None:
    """ADR 0056: what a used token says, and what uses one up."""
    await probe.client.ensure_tables(Wallet)
    client = probe.client
    wallets = client.model(Wallet)
    table = await probe.table(
        "tokens", partition_key=("pk", "S"), indexes=[IndexDefinition("gsi", "global", ("gk", "S"))]
    )
    name = table.physical_name
    await wallets.create(Wallet(wallet_id="k1"))
    key = Wallet.wallet_id.eq("k1")
    applied, rejected, used = (uuid.uuid4().hex for _ in range(3))
    await wallets.update(key, Wallet.balance.add(5), token=applied)
    await probe.fact("another_write_after_applied", wallets.update(key, Wallet.balance.add(7), token=applied))
    refused = wallets.update(key, Wallet.balance.add(-50), condition=Wallet.balance >= 50, token=rejected)
    await probe.fact("refused", refused)
    await probe.fact("another_write_after_refused", wallets.update(key, Wallet.balance.add(1), token=rejected))
    stale = await wallets.get_or_raise(key, consistent=True)
    await wallets.update(key, Wallet.balance.add(1))
    await probe.fact("stale_instance", wallets.update(stale, Wallet.balance.add(1), token=used))
    fresh = await wallets.get_or_raise(key, consistent=True)
    await probe.fact("fresh_instance_same_token", wallets.update(fresh, Wallet.balance.add(1), token=used))
    probe.note("balance", (await wallets.get_or_raise(key, consistent=True)).balance)

    # Open after round 8: a cancellation with a ValidationError reason that is not about the table's key.
    def put(item: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"kind": "put", "table_name": name, "item": item}]

    await probe.call("put_item", "PutItem", table_name=name, item={"pk": "text", "a": "x"})
    operand = {
        "kind": "update",
        "table_name": name,
        "key": {"pk": "text"},
        "update_expression": "SET c = a + :one",
        "expression_attribute_values": {":one": 1},
    }
    # Open after the run of 2026-12-24: the same for an update that gives an index key the wrong type.
    index_key = {**operand, "update_expression": "SET gk = :one"}
    for label, items in (
        ("index_key", put({"pk": "n", "gk": 1})),
        ("operand", [operand]),
        ("index_key_update", [index_key]),
    ):
        token = uuid.uuid4().hex
        for step, sent in (("", items), ("_then_another", put({"pk": label})), ("_then_the_first", items)):
            await probe.fact(
                f"reason_{label}{step}",
                probe.call(
                    "transact_write_items", "TransactWriteItems", transact_items=sent, client_request_token=token
                ),
            )


async def tokens_by_the_clock(probe: Probe) -> None:
    """Whether another request that is refused for its token starts the ten minutes anew (no, 2026-12-24)."""
    table = await probe.table("clock", partition_key=("pk", "S"))
    name = table.physical_name

    async def send(label: str, token: str, pk: str, *, holds: bool = True) -> None:
        item = {"kind": "put", "table_name": name, "item": {"pk": pk}}
        if not holds:
            item["condition_expression"] = "attribute_exists(pk)"
        await probe.fact(
            label,
            probe.call("transact_write_items", "TransactWriteItems", transact_items=[item], client_request_token=token),
        )

    asked, alone = uuid.uuid4().hex, uuid.uuid4().hex
    await send("asked_refused_at_0s", asked, "a", holds=False)
    await send("alone_refused_at_0s", alone, "b", holds=False)
    await probe.sleep(300)
    await send("asked_another_at_300s", asked, "a2")
    await probe.sleep(390)
    await send("asked_another_at_690s", asked, "a3")
    await send("alone_another_at_690s", alone, "b3")


async def throttled_token(probe: Probe) -> None:
    """Whether a transaction cancelled for throttling keeps its token (no, 2026-12-24)."""
    if probe.target != "aws":
        return  # nothing else throttles a table
    table = probe.client.table("throttled")
    await table.create(partition_key=("pk", "S"), billing=dynamoxy.Billing.provisioned(1, 1))
    client = probe.another(retry=dynamoxy.RetryPolicy.none())
    name = table.physical_name

    async def send(token: str, pk: str) -> str:
        item = {"kind": "put", "table_name": name, "item": {"pk": pk}}
        try:
            await client.call(
                "transact_write_items", "TransactWriteItems", transact_items=[item], client_request_token=token
            )
        except dynamoxy.TransactionCanceledError as error:
            return "cancelled: " + ",".join(reason.code for reason in error.cancellation_reasons)
        except dynamoxy.DynamoxyError as error:
            return type(error).__name__
        return "taken"

    for _ in range(6):
        for number in range(30):  # 150 write units each, of the 300 or so that a new table has saved up
            try:
                await client.table("throttled").put({"pk": f"fill{number % 3}", "fill": "f" * 150 * KB})
            except dynamoxy.ThrottlingError as error:
                probe.note("put", [error.code, sorted(reason.reason for reason in error.reasons)])
                break
        token = uuid.uuid4().hex
        first = await send(token, "first")
        if first != "taken":
            break
    probe.note("transaction", first)
    outcomes = []
    for _ in range(90):
        outcomes.append(await send(token, "another"))
        if not outcomes[-1].startswith("cancelled") and outcomes[-1] != "ThrottlingError":
            break
        await asyncio.sleep(2)
    probe.note("another_request_with_its_token", list(dict.fromkeys(outcomes)))


async def batch_get(probe: Probe) -> None:
    """What the keys cost that are left (open), and whether 1 MiB reaches the 1 MB of a partition (it does)."""
    table = await probe.table("batch", partition_key=("pk", "S"), sort_key=("sk", "S"))
    name = table.physical_name
    gate = asyncio.Semaphore(4)

    async def put(item: dict[str, Any]) -> None:
        async with gate:
            await probe.call("put_item", "PutItem", table_name=name, item=item)

    async def ask(keys: list[dict[str, str]], **options: str) -> tuple[int, int, float | None]:
        output = await probe.call(
            "batch_get_item",
            "BatchGetItem",
            request_items={name: {"keys": keys, **options}},
            return_consumed_capacity="TOTAL",
        )
        left = output["unprocessed_keys"].get(name, {"keys": []})["keys"]
        capacity = output["consumed_capacity"]
        found = len(output["responses"].get(name, ()))
        return found, len(left), capacity[0]["capacity_units"] if capacity else None

    wide = [{"pk": f"wide{number:02}", "sk": "0"} for number in range(60)]
    await asyncio.gather(*(put({**key, "fill": "w" * 300_000}) for key in wide))
    probe.note("60_items_of_300_kb", dict(zip(("found", "left", "units"), await ask(wide), strict=True)))
    # Open after run 6, which was charged for 19 of 39 keys left, as run 5 for 24 of 38: which they are. Whether the
    # answer repeats; which keys are read of each quarter of the hashes (a new on-demand table has four partitions, and
    # so has a scan of four segments), in the order of the request; what the keys of each quarter cost alone; and the
    # same of one partition key, whose items are together for certain.
    held: list[list[dict[str, str]]] = []
    for segment in range(4):
        rows = await table.scan(consistent=True).project("pk", "sk").segment(segment, 4).all()
        here = {row["pk"] for row in rows}
        held.append([key for key in wide if key["pk"] in here])

    async def ask_which(keys: list[dict[str, str]], within: dynamoxy.table.Table) -> dict[str, Any]:
        output = await probe.call(
            "batch_get_item",
            "BatchGetItem",
            request_items={within.physical_name: {"keys": keys}},
            return_consumed_capacity="TOTAL",
        )
        capacity = output["consumed_capacity"]
        return {
            "read": {(item["pk"], item["sk"]) for item in output["responses"].get(within.physical_name, ())},
            "units": capacity[0]["capacity_units"] if capacity else None,
        }

    def marked(keys: list[dict[str, str]], answer: dict[str, Any]) -> str:
        return "".join("r" if (key["pk"], key["sk"]) in answer["read"] else "-" for key in keys)

    probe.note(
        "60_items_by_quarter",
        [
            {"read": [marked(keys, answer) for keys in held], "units": answer["units"]}
            for answer in [await ask_which(wide, table) for _ in range(4)]
        ],
    )
    alone = [(keys, await ask_which(keys, table)) for keys in held if keys]
    probe.note("each_quarter_alone", [{"read": marked(keys, one), "units": one["units"]} for keys, one in alone])
    single = await probe.table("partition", partition_key=("pk", "S"), sort_key=("sk", "S"))
    together = [{"pk": "one", "sk": f"{number:02}"} for number in range(34)]
    for key in together:  # one after the other: a partition takes 1,000 write units a second
        await probe.call("put_item", "PutItem", table_name=single.physical_name, item={**key, "fill": "w" * 300_000})
    asked = {}
    for many in (3, 4, 5, 8, 16, 17, 34):
        answer = await ask_which(together[:many], single)
        asked[str(many)] = {"read": marked(together[:many], answer), "units": answer["units"]}
    probe.note("one_partition", asked)
    # Four items that come to so many bytes together, and a small one: which is read last is arbitrary, so ask often.
    for label, extra in (("1_mib_less_1", -1), ("1_mib", 0), ("1_mib_and_1", 1)):
        size = 1_048_576 // 4 - len("pk") - len(label) - len("sk") - len("b0") - len("fill")
        keys = [{"pk": label, "sk": f"b{number}"} for number in range(4)]
        fills = [size + (extra if number == 0 else 0) for number in range(4)]
        await asyncio.gather(*(put({**key, "fill": "m" * fill}) for key, fill in zip(keys, fills, strict=True)))
        keys.append({"pk": label, "sk": "small"})
        await put(keys[-1])
        found = [(await ask(keys, projection_expression="pk, sk"))[0] for _ in range(30)]
        probe.note(f"{label}_and_a_small_item", {"found_at_least": min(found)})


async def restore(probe: Probe) -> None:
    """Open after round 8: which writes a restore to a time after the latest restorable one holds."""
    table = await probe.table("recovery", partition_key=("pk", "S"))
    await table.put({"pk": "before", "at": 0})
    # Waits until DynamoDB has backups of a new table, which it had not in the run of 2026-12-24.
    active = time.monotonic()
    await table.enable_point_in_time_recovery()
    probe.note("minutes_until_backups", round((time.monotonic() - active) / 60, 1))
    written = []
    for number in range(12):
        await probe.sleep(10)
        await table.put({"pk": f"w{number:02}", "at": number})
        written.append(f"w{number:02}")
    await probe.sleep(2)
    at = testing.store_time(probe.client) if probe.target == "memory" else datetime.now(UTC)
    recovery = await table.continuous_backups()
    latest = recovery.latest_restorable
    probe.note("latest_restorable_is_behind", latest is None or latest < at - timedelta(seconds=60))
    restored = await probe.fact("restore_to_now", table.restore_to("recovered", at=at, wait=False))
    if restored is None:
        return
    target = probe.client.table("recovered")
    started = time.monotonic()
    await target.wait_until_active(timeout=WAIT)
    probe.note("minutes_until_active", round((time.monotonic() - started) / 60, 1))
    found = {item["pk"] for item in await target.scan(consistent=True).all()}
    probe.note("holds_the_item_from_before", "before" in found)
    probe.note("writes_of_two_minutes_missing", [key for key in written if key not in found])


async def restore_provisioned(probe: Probe) -> None:
    """Not asked before: an on-demand table restored as a provisioned one, without a capacity, or without its index's.

    Either is refused, or the new table has a capacity that nobody named: the facts hold which.
    """
    sources = {
        "without_capacity": (await probe.table("ondemand", partition_key=("pk", "S")), None),
        "without_index_capacity": (
            await probe.table(
                "ondemandgsi",
                partition_key=("pk", "S"),
                indexes=[IndexDefinition("gsi", "global", ("gk", "S"), projection=Projection.keys_only())],
            ),
            (1, 1),
        ),
    }

    def capacity(description: Any) -> Any:
        return {
            "billing": description["billing_mode"],
            "table": description["provisioned_throughput"],
            "indexes": [index["provisioned_throughput"] for index in description["global_secondary_indexes"]],
        }

    async def one(name: str, source: dynamoxy.table.Table, throughput: tuple[int, int] | None) -> None:
        await source.put({"pk": "a", "gk": "g"})
        await source.enable_point_in_time_recovery()
        await probe.sleep(20)
        now = testing.store_time(probe.client) if probe.target == "memory" else datetime.now(UTC)
        target = probe.client.table(f"{source.name}restored")
        restored = await probe.fact(
            name,
            probe.call(
                "restore_table_to_point_in_time",
                "RestoreTableToPointInTime",
                source_table_name=source.physical_name,
                target_table_name=target.physical_name,
                use_latest_restorable_time=False,
                restore_date_time=(now - timedelta(seconds=2)).timestamp(),
                billing_mode="PROVISIONED",
                provisioned_throughput=throughput,
            ),
            capacity,
        )
        if restored is None:
            return
        await target.wait_until_active(timeout=WAIT)
        described = await probe.call("describe_table", "DescribeTable", table_name=target.physical_name)
        probe.note(f"{name}_once_active", capacity(described))

    if probe.target == "memory":  # whose clock each of them sets forward
        for name, (source, throughput) in sources.items():
            await one(name, source, throughput)
        return
    async with asyncio.TaskGroup() as group:
        for name, (source, throughput) in sources.items():
            group.create_task(one(name, source, throughput))


async def restore_backups(probe: Probe) -> None:
    """Open after run 6: whether DynamoDB restores a backup as provisioned with a capacity for each global index.

    That is what ``restore_backup(billing=...)`` sends since #552. And what it says of an index that the backup
    lacks, one that is left out, and a table that is provisioned already.
    """

    def index(name: str, key: str, capacity: dynamoxy.table.Throughput | None = None) -> IndexDefinition:
        return IndexDefinition(name, "global", (key, "S"), projection=Projection.keys_only(), throughput=capacity)

    def capacity(description: Any) -> Any:
        globals_ = description["global_secondary_indexes"]
        return {
            "billing": description["billing_mode"],
            "indexes": {each["index_name"]: each["provisioned_throughput"] for each in globals_},
        }

    backups: list[tuple[dynamoxy.table.Table, str]] = []

    async def backup_of(name: str, billing: dynamoxy.Billing) -> str:
        indexes = [index("gsi", "gk", dynamoxy.table.Throughput(1, 2) if billing.throughput else None)]
        indexes.append(index("other", "ok"))
        source = await probe.table(name, partition_key=("pk", "S"), indexes=indexes, billing=billing)
        await source.put({"pk": "a", "gk": "g", "ok": "o"})
        backup = await source.create_backup(f"{PREFIX}{name}")
        backups.append((source, backup.arn))
        for _ in range(100):  # a backup is AVAILABLE some seconds after it was made
            described = await probe.call("describe_backup", "DescribeBackup", backup_arn=backup.arn)
            if described["backup_status"] != "CREATING":
                break
            await asyncio.sleep(3)
        probe.note(f"describe_{name}", {**capacity(described), "status": described["backup_status"]})
        return backup.arn

    async def one(fact: str, restore: Callable[[dynamoxy.table.Table], Awaitable[Any]]) -> None:
        target = probe.client.table(f"r-{fact.replace('_', '-')}")
        until = time.monotonic() + WAIT
        while True:  # DynamoDB may restore one table at a time from a backup: the question is another one
            try:
                await restore(target)
            except dynamoxy.DynamoxyError as error:
                if getattr(error, "code", None) in ("BackupInUseException", "LimitExceededException"):
                    probe.note(f"{fact}_waited_for", getattr(error, "code", None))
                    if time.monotonic() < until:
                        await asyncio.sleep(15)
                        continue
                probe.note(fact, probe.error(error))
                return
            break
        try:
            await look_at(fact, target)
        except dynamoxy.DynamoxyError as error:  # which is no reason to end the other restores
            probe.note(f"{fact}_not_seen", probe.error(error))

    async def look_at(fact: str, target: dynamoxy.table.Table) -> None:
        await target.wait_until_active(timeout=WAIT)
        described = await probe.call("describe_table", "DescribeTable", table_name=target.physical_name)
        probe.note(fact, {"ok": {**capacity(described), "table": described["provisioned_throughput"]}})
        held = {"table": await target.scan(consistent=True).count()}
        for name, key, value in (("gsi", "gk", "g"), ("other", "ok", "o")):
            if any(each["index_name"] == name for each in described["global_secondary_indexes"]):
                held[name] = await target.query(dynamoxy.F(key) == value, index=name).count()
        probe.note(f"{fact}_items", held)

    def override(name: str, key: str = "gk", kind: str = "KEYS_ONLY") -> dict[str, Any]:
        attributes = ["pk"] if kind == "INCLUDE" else []
        return {
            "index_name": name,
            "key_schema": (key, None),
            "projection": (kind, attributes),
            "provisioned_throughput": (3, 4),
        }

    try:
        on_demand = await backup_of("ondemandbackup", dynamoxy.Billing.on_demand())
        provisioned = await backup_of("provisionedbackup", dynamoxy.Billing.provisioned(1, 1))

        def native(arn: str, **params: Any) -> Callable[[dynamoxy.table.Table], Awaitable[Any]]:
            return lambda target: probe.call(
                "restore_table_from_backup",
                "RestoreTableFromBackup",
                target_table_name=target.physical_name,
                backup_arn=arn,
                billing_mode="PROVISIONED",
                **params,
            )

        def through_dynamoxy(arn: str) -> Callable[[dynamoxy.table.Table], Awaitable[Any]]:
            billing = dynamoxy.Billing.provisioned(2, 1)
            return lambda target: target.restore_backup(arn, billing=billing, wait=False)

        both = [override("gsi"), override("other", "ok")]
        asked = {
            "as_provisioned": through_dynamoxy(on_demand),
            "index_unknown": native(
                on_demand, provisioned_throughput=(2, 1), global_secondary_indexes=[*both, override("lacking")]
            ),
            "index_of_another_key": native(
                on_demand, provisioned_throughput=(2, 1), global_secondary_indexes=[override("gsi", "ok"), both[1]]
            ),
            "index_of_another_projection": native(
                on_demand,
                provisioned_throughput=(2, 1),
                global_secondary_indexes=[override("gsi", kind="ALL"), both[1]],
            ),
            "index_left_out": native(
                on_demand, provisioned_throughput=(2, 1), global_secondary_indexes=[override("gsi")]
            ),
            "every_index_left_out": native(on_demand, provisioned_throughput=(2, 1), global_secondary_indexes=[]),
            "provisioned_without_capacity": native(provisioned),
            "provisioned_with_capacity": through_dynamoxy(provisioned),
        }
        if probe.target == "memory":
            for fact, restore in asked.items():
                await one(fact, restore)
        else:
            async with asyncio.TaskGroup() as group:
                for fact, restore in asked.items():
                    group.create_task(one(fact, restore))
    finally:
        # A backup outlives its table. What is still being restored keeps it: ``delete_backups`` comes for it later.
        for source, arn in backups:
            try:
                await source.delete_backup(arn)
            except dynamoxy.DynamoxyError as error:
                say(f"could not delete the backup {arn} yet ({error})")


async def edits(probe: Probe) -> None:
    """ADR 0049, 0050, 0057: patch(), changes() and rewrite(), with another writer in between."""
    await probe.client.ensure_tables(Player, Wallet)
    players, wallets = probe.client.model(Player), probe.client.model(Wallet)
    await players.create(Player(player_id="e1", name="Ada"))
    key = Player.player_id.eq("e1")
    await probe.fact("patch", players.patch(key, {"name": "Eva"}, fields=("name",)), lambda item: item.name)
    await probe.fact(
        "patch_condition", players.patch(key, {"name": "x"}, fields=("name",), condition=Player.name == "other")
    )
    await probe.fact("patch_missing", players.patch(Player.player_id.eq("none"), {"name": "x"}, fields=("name",)))
    held = await players.get_or_raise(key, consistent=True)
    await players.table.update({"player_id": "e1"}, dynamoxy.F("theirs").set(1))
    held.name = "Ida"
    await probe.fact("changes", players.update(held, *dynamoxy.changes(held)), lambda item: item.name)
    stored = await players.table.get({"player_id": "e1"}, consistent=True)
    probe.note("changes_keeps_theirs", stored is not None and stored.get("theirs") == 1)

    for number in range(30):
        await wallets.create(Wallet(wallet_id=f"r{number:02}", balance=number))
    met: set[str] = set()

    async def transform(wallet: Wallet) -> Wallet | None:
        if not wallet.wallet_id.startswith("r") or wallet.balance >= 1000:
            return None
        if wallet.wallet_id in ("r03", "r04") and wallet.wallet_id not in met:
            met.add(wallet.wallet_id)  # another writer changes the item after it was read
            await wallets.update(Wallet.wallet_id.eq(wallet.wallet_id), Wallet.balance.add(100))
        wallet.balance += 1000
        return wallet

    result = await probe.fact(
        "rewrite", wallets.rewrite(transform, segments=4, consistent=True), lambda done: [done.written, done.failed]
    )
    if result is not None:
        rows = await wallets.scan(consistent=True).filter(Wallet.balance >= 1000).all()
        probe.note("rewritten", [len(rows), sum(row.balance for row in rows)])


async def delete_many(probe: Probe) -> None:
    """ADR 0062: 60 items with their guard items, one of them changed since it was read."""
    await probe.client.ensure_tables(Ticket)
    tickets = probe.client.model(Ticket)
    items = [Ticket(ticket_id=f"d{number:02}", code=f"d{number:02}") for number in range(60)]
    for item in items:
        await tickets.create(item)
    await tickets.update(Ticket.ticket_id.eq("d07"), Ticket.note.set("changed"))
    try:
        await tickets.delete_many(items)
    except dynamoxy.ItemsNotDeletedError as error:
        left = [[failed.key["ticket_id"], type(failed.error).__name__] for failed in error.failed]
        probe.note("left", {"deleted": error.deleted, "failed": left, "stopped": error.error is not None})
    await probe.fact("by_key", tickets.delete_many([Ticket.ticket_id.eq("d07"), Ticket.ticket_id.eq("none")]), int)
    keys = {f"d{number:02}" for number in range(60)}
    stored = await tickets.table.scan(consistent=True).all()
    mine = [item for item in stored if any(str(value).rpartition("#")[2] in keys for value in item.values())]
    probe.note("items_and_guards_left", len(mine))
    report = await tickets.verify_unique()
    probe.note("unique", report.ok)


async def cursors(probe: Probe) -> None:
    """Sealed and plain cursors of the table, both kinds of index, and segments."""
    indexes = [
        IndexDefinition("lsi", "local", ("pk", "S"), ("lsk", "S")),
        IndexDefinition("gsi", "global", ("gk", "S"), ("sk", "S")),
    ]
    await probe.table("pages", partition_key=("pk", "S"), sort_key=("sk", "S"), indexes=indexes)
    sealed = probe.another(cursor_secret="a secret of the probe, 32 bytes or more")
    rows = [{"pk": pk, "sk": f"{number:02}", "lsk": f"{99 - number}", "gk": "g"} for pk in "ab" for number in range(25)]
    await probe.client.table("pages").batch_write(puts=rows)
    for _ in range(100):  # the global index follows the table
        if (await probe.client.table("pages").query(dynamoxy.F("gk") == "g", index="gsi").count()) == 50:
            break
        await asyncio.sleep(0.2)
    for label, client in (("plain", probe.client), ("sealed", sealed)):
        table = client.table("pages")
        reads = {
            "table": table.query(dynamoxy.F("pk") == "a"),
            "local": table.query(dynamoxy.F("pk") == "a", index="lsi"),
            "global": table.query(dynamoxy.F("gk") == "g", index="gsi"),
            "scan": table.scan(),
            "segment": table.scan().segment(0, 2),
        }
        for name, query in reads.items():
            found, pages, cursor = [], 0, None
            while pages < 60:
                page = await query.page_size(7).after(cursor).page()
                found += [(item["pk"], item["sk"]) for item in page.items]
                pages, cursor = pages + 1, page.cursor
                if cursor is None:
                    break
            fact: dict[str, Any] = {"once": len(set(found)) == len(found)}
            if name != "segment":  # which items a segment holds differs
                fact["found"] = len(found)
            probe.note(f"{label}_{name}", fact)
        first = (await reads["table"].page_size(7).page()).cursor
        other = table.query(dynamoxy.F("pk") == "b").page_size(7)

        async def page(query: Any = other, cursor: str | None = first) -> None:
            await query.after(cursor).page()

        await probe.fact(f"{label}_of_another_partition", page())
        part = (await table.scan().segment(0, 2).page_size(3).page()).cursor
        await probe.fact(f"{label}_of_another_segment", page(table.scan().segment(1, 2), part))
    everything = await probe.client.table("pages").scan(consistent=True).segments(5).all()
    probe.note("scan_of_5_segments", len({(item["pk"], item["sk"]) for item in everything}))
    probe.note("scan_of_5_segments_items", len(everything))


async def time_to_live(probe: Probe) -> None:
    await probe.client.ensure_tables(Session)
    table = probe.client.model(Session).table
    setting = await table.time_to_live()
    probe.note("after_ensure_tables", [setting.status, setting.attribute])
    await probe.fact("ensure_tables_again", probe.client.ensure_tables(Session), list)
    await probe.fact("disabled_at_once", table.disable_time_to_live(), lambda now: now.status)
    await probe.fact("enabled_for_another_attribute", table.enable_time_to_live("other"))
    soon = datetime.now(UTC) + timedelta(days=30)
    await Session.create(probe.client, session_id="s1", expires_at=soon)
    stored = await table.get({"session_id": "s1"}, consistent=True)
    probe.note("stored_as_whole_seconds", stored is not None and stored["expires_at"] == int(soon.timestamp()))


async def single_table(probe: Probe) -> None:
    """Collections, fields that are stored in a key only (ADR 0061), hydrated index entries."""
    await probe.client.ensure_tables(Tenant, Invoice)
    client = probe.client
    await Tenant.create(client, tenant="t1")
    for number in range(3):
        await Invoice.create(client, tenant="t1", number=f"{number:03}")
    found = await client.collection(Tenant, Invoice).query(Tenant.tenant.eq("t1"), consistent=True).all()
    probe.note("collection", [type(item).__name__ for item in found])
    invoices = client.model(Invoice)
    where = (Invoice.tenant.eq("t1"), Invoice.number.eq("001"))
    await probe.fact("update", invoices.update(where, Invoice.status.set("paid")), lambda item: item.number)
    await probe.fact(
        "transact_get",
        client.transact_get(dynamoxy.Get(Tenant, Tenant.tenant.eq("t1")), dynamoxy.Get(Invoice, *where)),
        lambda pair: [type(item).__name__ for item in pair],
    )
    for _ in range(100):
        paid = await invoices.query(Invoice.status.eq("paid"), index=Invoice.by_status).hydrate().all()
        if paid:
            break
        await asyncio.sleep(0.2)
    probe.note("from_the_index", [item.number for item in paid])


SCENARIOS: dict[str, Callable[[Probe], Awaitable[None]]] = {
    "versions": versions,
    "constraints": constraints,
    "transactions": transactions,
    "index_reads": index_reads,
    "expressions": expressions,
    "sizes": sizes,
    "tables": tables,
    "partiql": partiql,
    "partiql_rules": partiql_rules,
    "partiql_open": partiql_open,
    "table_settings": table_settings,
    "settling": settling,
    "tokens": tokens,
    "tokens_by_the_clock": tokens_by_the_clock,
    "throttled_token": throttled_token,
    "batch_get": batch_get,
    "restore": restore,
    "restore_provisioned": restore_provisioned,
    "restore_backups": restore_backups,
    "edits": edits,
    "delete_many": delete_many,
    "cursors": cursors,
    "time_to_live": time_to_live,
    "single_table": single_table,
}

#: Scenarios that wait for most of their time, and run beside the others.
WAITING = ("tables", "tokens_by_the_clock", "throttled_token", "restore", "restore_provisioned", "restore_backups")


# ---- commands --------------------------------------------------------------------------------


def say(text: str, *, to: TextIO | None = None) -> None:
    """Prints to stderr, or ``to``; nothing when nobody reads it any longer, so that a run still tidies up.

    A closed terminal, or a pipe whose reader ended, raises ``OSError``.
    """
    with contextlib.suppress(OSError):
        print(text, file=to or sys.stderr, flush=True)


async def patient(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
    """Makes a call again that is throttled in all its attempts: a new on-demand table does that to large writes.

    Eleven items of 390 KB at once are enough. Rather than more attempts of the client, since a budget
    (:class:`Meter`) sets aside what all of them could cost, and a call of 8,600 write units has four.
    """
    for wait in (5, 10, 20, 30):
        try:
            return await call_next(request)
        except dynamoxy.ThrottlingError:
            pass
        except dynamoxy.TransactionCanceledError as error:
            if not {"ThrottlingError", "ProvisionedThroughputExceeded"} & {
                each.code for each in error.cancellation_reasons
            }:
                raise
        await asyncio.sleep(wait)
    return await call_next(request)


def make_client(target: str, prefix: str, args: argparse.Namespace, **options: Any) -> dynamoxy.Client:
    if target == "memory":
        return testing.memory_client(table_prefix=prefix, **options)
    if target == "aws":
        retry = options.pop("retry", None)
        policy = retry or dynamoxy.RetryPolicy(base_delay=0.5, max_delay=20)
        client = dynamoxy.Client(region=args.region, table_prefix=prefix, retry=policy, **options)
        if retry is None:
            client.use(patient)
        return client
    endpoint = args.endpoint or DEFAULT_ENDPOINTS.get(target)
    if endpoint is None:
        raise SystemExit(f"--endpoint is needed for {target}")
    return dynamoxy.Client(
        endpoint_url=endpoint,
        region=args.region or "us-east-1",
        credentials=dynamoxy.Credentials("test", "test"),
        table_prefix=prefix,
        **options,
    )


async def delete_tables(client: dynamoxy.Client, prefix: str, asked: Iterable[str] = ()) -> list[str]:
    """Deletes the tables named with ``prefix``, eight at once, waiting for each to be active first.

    ``asked`` names tables that may exist though ``ListTables``, which is eventually consistent, leaves them out.

    A table that cannot be deleted is reported on stderr and left: ``cleanup`` deletes it later.
    """
    gate = asyncio.Semaphore(8)

    async def delete(name: str) -> str | None:
        table = client.table(name.removeprefix(client.table_prefix))
        async with gate:
            try:
                description = await table.describe()
                if description.status == "DELETING":
                    return None  # an interrupted run's deletion, still going
                if not description.active:
                    # Also an ACTIVE table whose index is still being created: DynamoDB refuses to
                    # delete it ("Cannot delete table while indexes are being created").
                    await table.wait_until_active(timeout=WAIT)
                await table.delete_table(missing_ok=True)
            except dynamoxy.ResourceNotFoundError:
                return None  # deleted meanwhile
            except dynamoxy.DynamoxyError as error:
                say(f"could not delete {name} ({error}): run cleanup later")
                return None
        return name

    names = sorted({*asked, *(name for name in await client.list_tables() if name.startswith(prefix))})
    return [name for name in await asyncio.gather(*map(delete, names)) if name is not None]


async def delete_backups(client: dynamoxy.Client, prefix: str) -> list[str]:
    """Deletes the backups of tables named with ``prefix``, which outlive the tables; the names of those tables.

    One that cannot be deleted, or a target without backups, is reported on stderr.
    """
    deleted: list[str] = []
    try:
        start: str | None = None
        while True:
            page = await client.call("list_backups", "ListBackups", exclusive_start_backup_arn=start)
            for backup in page["backups"]:
                name = backup["table_name"]
                if not name.startswith(prefix) or backup["backup_status"] == "DELETED":
                    continue
                try:
                    await client.call("delete_backup", "DeleteBackup", backup_arn=backup["backup_arn"])
                except dynamoxy.DynamoxyError as error:
                    if getattr(error, "code", None) != "BackupNotFoundException":  # deleted meanwhile
                        say(f"could not delete the backup {backup['backup_arn']} ({error}): run cleanup later")
                    continue
                deleted.append(name)
            start = page["last_evaluated_backup_arn"]
            if start is None:
                return deleted
    except dynamoxy.DynamoxyError as error:
        say(f"could not list the backups ({error}): the scenarios delete their own")
        return deleted


class Run:
    """The scenarios of one run, all held to one budget."""

    def __init__(self, args: argparse.Namespace, prefix: str, limit: Budget = BUDGET) -> None:
        self.prefix = prefix
        self.target: str = args.target
        self._args = args
        self._meters: list[Meter] = []
        self.client = make_client(args.target, prefix, args)
        self._meter(self.client, limit * 0.8)
        # What is left is for the clients that some scenarios open, five at most.
        self._share = limit * 0.04
        self.probe = Probe(self.client, prefix, target=args.target, another=self._another)

    def _meter(self, client: dynamoxy.Client, limit: Budget) -> None:
        self._meters.append(Meter(client, limit, largest=LARGEST, default=4))

    def _another(self, **options: Any) -> dynamoxy.Client:
        if self.client.store is not None:
            options["store"] = self.client.store
        client = make_client(self.target, self.prefix, self._args, **options)
        if len(self._meters) > 5:
            raise AssertionError("more clients than the budget has shares for")
        self._meter(client, self._share)
        return client

    @property
    def spent(self) -> Budget:
        return sum((meter.spent for meter in self._meters), Budget())

    @property
    def tables(self) -> set[str]:
        """The tables that the scenarios asked for, by their whole names."""
        return {name for meter in self._meters for name in meter.tables}

    async def scenario(self, name: str) -> None:
        probe = self.probe.of(name)
        say(f"{name} ...")
        started = time.monotonic()
        try:
            await SCENARIOS[name](probe)
        except (Exception, BudgetError) as error:  # noqa: BLE001 - a scenario that breaks is a fact too
            self.probe.facts[name]["scenario_failed"] = probe.error(error)
        finally:
            await probe.close()
        say(f"{name} took {time.monotonic() - started:.0f} s")

    async def waiting(self, names: list[str]) -> None:
        """Those of ``names`` that mostly wait, at once."""
        async with asyncio.TaskGroup() as group:
            for name in names:
                if name in WAITING:
                    group.create_task(self.scenario(name))

    async def working(self, names: list[str]) -> None:
        """The others, one after the other."""
        for name in names:
            if name not in WAITING:
                await self.scenario(name)

    def result(self) -> dict[str, Any]:
        return {"target": self.target, "dynamoxy": dynamoxy.__version__, "facts": self.probe.facts}


async def run(args: argparse.Namespace) -> dict[str, Any]:
    prefix = f"{PREFIX}{secrets.token_hex(3)}-"
    selected = args.only or [name for name in SCENARIOS if not (args.fast and name in WAITING)]
    say(f"at most {BUDGET.dollars:.2f} USD")
    one = Run(args, prefix)
    try:
        if args.target == "memory":  # whose clock scenarios set forward
            for name in selected:
                await one.scenario(name)
        else:
            async with asyncio.TaskGroup() as group:
                group.create_task(one.waiting(selected))
                group.create_task(one.working(selected))
    finally:
        try:
            await delete_tables(one.client, prefix)
            if "restore_backups" in selected:
                await delete_backups(one.client, prefix)
        finally:
            await one.client.close()
    say(f"spent: {json.dumps(one.spent.summary())}")
    return one.result()


def kilobytes(items: list[dict[str, Any]]) -> int:
    """The size of items as DynamoDB counts it."""
    return sum(dynamoxy._core.item_size(item)[0] for item in items) // KB


def compare(reference: dict[str, Any], other: dict[str, Any]) -> tuple[list[str], list[str], list[str]]:
    """The facts both runs hold that differ (``scenario.fact`` and both values, three lines each),
    and the facts only the first and only the second run holds."""
    differing, only_first, only_second = [], [], []
    left, right = reference["facts"], other["facts"]
    for scenario in sorted(set(left) | set(right)):
        facts_left, facts_right = left.get(scenario, {}), right.get(scenario, {})
        for name in sorted(set(facts_left) | set(facts_right)):
            if name not in facts_right:
                only_first.append(f"{scenario}.{name}")
            elif name not in facts_left:
                only_second.append(f"{scenario}.{name}")
            elif facts_left[name] != facts_right[name]:
                differing.append(f"{scenario}.{name}:")
                differing.append(f"  {reference['target']}: {json.dumps(facts_left[name])}")
                differing.append(f"  {other['target']}: {json.dumps(facts_right[name])}")
    return differing, only_first, only_second


def iam_policy(account: str) -> dict[str, Any]:
    """The least a run on AWS needs: everything on the probe's tables and their backups, and listing both."""
    tables = f"arn:aws:dynamodb:*:{account}:table/{PREFIX}*"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": [tables, f"{tables}/index/*"]},
            {"Effect": "Allow", "Action": ["dynamodb:ListTables", "dynamodb:ListBackups"], "Resource": "*"},
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="probe one target and write its facts")
    run_parser.add_argument("--target", required=True, choices=["memory", "ministack", "localstack", "aws"])
    run_parser.add_argument("--endpoint", help="the emulator's URL")
    run_parser.add_argument("--region", help="the AWS region (aws), us-east-1 for emulators")
    run_parser.add_argument("--only", nargs="*", choices=list(SCENARIOS), help="scenarios to run (all by default)")
    run_parser.add_argument("--fast", action="store_true", help="leave out the scenarios that wait for minutes")
    run_parser.add_argument("--out", type=Path, help="where to write the facts (probe-<target>.json)")
    compare_parser = commands.add_parser("compare", help="list the facts that differ between two runs")
    compare_parser.add_argument("reference", type=Path)
    compare_parser.add_argument("other", type=Path)
    policy_parser = commands.add_parser("iam-policy", help="print the IAM policy a run on AWS needs")
    policy_parser.add_argument("--account", default="<account-id>")
    cleanup_parser = commands.add_parser("cleanup", help="delete the tables and backups interrupted runs left")
    cleanup_parser.add_argument("--target", required=True, choices=["ministack", "localstack", "aws"])
    cleanup_parser.add_argument("--endpoint")
    cleanup_parser.add_argument("--region")
    args = parser.parse_args(argv)

    if args.command == "run":
        result = asyncio.run(run(args))
        out = args.out or Path(f"probe-{args.target}.json")
        out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        print(f"wrote {out}")
    elif args.command == "compare":
        differing, only_first, only_second = compare(
            json.loads(args.reference.read_text()), json.loads(args.other.read_text())
        )
        print("\n".join(differing) if differing else "no differences")
        for label, facts in (("the first run", only_first), ("the second run", only_second)):
            if facts:
                print(f"\nFacts only {label} holds:\n" + "\n".join(facts))
        print(
            f"{len(differing) // 3} differing facts; {len(only_first)} only in the first run, "
            f"{len(only_second)} only in the second",
            file=sys.stderr,
        )
    elif args.command == "iam-policy":
        print(json.dumps(iam_policy(args.account), indent=2))
    else:

        async def cleanup() -> list[str]:
            client = make_client(args.target, "", args)
            try:
                tables = await delete_tables(client, PREFIX)
                return tables + [f"a backup of {name}" for name in await delete_backups(client, PREFIX)]
            finally:
                await client.close()

        for name in asyncio.run(cleanup()):
            print(f"deleted {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
