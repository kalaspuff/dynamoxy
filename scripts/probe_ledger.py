"""The journal of the workload's writes, and the check of the tables against it.

Every write has an id. It adds the id to the ``log`` of each item it writes and 1 to the item's ``n``, in one
request or one transaction, so that a stored item says which writes it holds and in which order. A
:class:`Ledger` appends a line before a write is sent and another when its caller was told how it ended;
a process that is killed in between leaves the first line only. :func:`verify` then says what does not fit:

* a write that was acknowledged, or read once, and is not stored, or that was refused and is;
* one that is stored twice, or in some of the items of its transaction only;
* an item whose values are not those of the last writes in its log;
* a version that is not the one its last write reported, or a write made on another version than the one
  that the write before it stored.
"""

from __future__ import annotations

import collections
import dataclasses
import json
import os
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

type Outcome = Literal["done", "refused", "unknown"]

GUARD = "_unique#"


class Ledger:
    """One process's journal: a line is written at once, so that it outlives a killed process."""

    def __init__(self, path: Path) -> None:
        self._file = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def _write(self, entry: list[Any]) -> None:
        os.write(self._file, (json.dumps(entry, separators=(",", ":")) + "\n").encode())

    def start(self, op: str, kind: str, items: Mapping[str, Mapping[str, Any]], base: str | None = None) -> None:
        """``op`` is sent (again). ``items``: what it sets in each item (``{"table/key": {"note": ...}}``).

        ``gone`` among them says that it deletes the item. ``base`` is the version that the instance written has.
        """
        self._write(["start", op, kind, items, base])

    def end(self, op: str, outcome: Outcome, error: str | None = None, version: str | None = None) -> None:
        """How the caller was told that the write ended; ``version`` is what the item has after it."""
        self._write(["end", op, outcome, error, version])

    def seen(self, op: str) -> None:
        """``op`` was read from its item: from then on it is stored, whatever its caller was told."""
        self._write(["seen", op])

    def note(self, kind: str, values: Any) -> None:
        self._write(["note", kind, values])

    def close(self) -> None:
        os.close(self._file)


@dataclasses.dataclass
class Write:
    """What the journal says of one write, over all the times it was sent."""

    kind: str
    items: dict[str, dict[str, Any]]
    base: str | None = None
    done: bool = False
    refused: int = 0
    unknown: int = 0
    open: int = 0  # sent, and nobody was told how it ended
    version: str | None = None
    seen: bool = False

    @property
    def outcome(self) -> Outcome:
        if self.done:
            return "done"
        return "unknown" if self.unknown or self.open else "refused"


def read(lines: Iterable[str]) -> tuple[dict[str, Write], dict[str, list[Any]]]:
    """The writes of journals, by id, and their notes, by kind."""
    writes: dict[str, Write] = {}
    notes: dict[str, list[Any]] = collections.defaultdict(list)
    for line in lines:
        try:
            entry = json.loads(line)
        except ValueError:
            continue  # the last line of a process killed while it wrote it
        if entry[0] == "start":
            _, op, kind, items, base = entry
            write = writes.setdefault(op, Write(kind, items))
            write.base = base
            write.open += 1
        elif entry[0] == "end":
            _, op, outcome, _, version = entry
            write = writes[op]
            write.open -= 1
            write.done |= outcome == "done"
            write.refused += outcome == "refused"
            write.unknown += outcome == "unknown"
            write.version = version or write.version
        elif entry[0] == "seen":
            writes[entry[1]].seen = True
        else:
            notes[entry[1]].append(entry[2])
    return writes, notes


def verify(
    writes: Mapping[str, Write], tables: Mapping[str, list[dict[str, Any]]], unique: Mapping[str, str]
) -> list[str]:
    """What does not fit between the journal and the stored items of each table (by its logical name).

    ``unique`` names the unique attribute of the tables that have one.
    """
    problems: list[str] = []
    stored: dict[str, dict[str, Any]] = {}
    for table, items in tables.items():
        for item in items:
            if not str(item["pk"]).startswith(GUARD):
                stored[key_of(table, item)] = item
    written: dict[str, list[str]] = collections.defaultdict(list)
    for op, write in writes.items():
        for key in write.items:
            written[key].append(op)
    deleted = {
        key
        for key, ops in written.items()
        if any("gone" in writes[op].items[key] and writes[op].outcome != "refused" for op in ops)
    }

    for key, item in stored.items():
        problems += _check_item(key, item, writes)
    for key, ops in written.items():
        log = stored.get(key, {}).get("log", ())
        for op in ops:
            write = writes[op]
            if "gone" in write.items[key]:
                if write.done and key in stored:
                    creates = [writes[one] for one in log if one in writes and writes[one].kind == "create"]
                    # A create() whose request was cut may arrive after the delete: a write of its own by then.
                    late = len(log) == 1 and creates and (creates[0].unknown or creates[0].open)
                    if not late:
                        problems.append(f"{key}: its delete {op} was acknowledged, and it is stored ({log})")
                if write.outcome == "refused" and key not in stored and _alone(key, ops, writes, op):
                    problems.append(f"{key}: its only delete {op} was refused, and it is gone")
            elif (write.done or write.seen) and op not in log and key not in deleted:
                known = "acknowledged" if write.done else "read"
                problems.append(f"{key}: LOST: {write.kind} {op} was {known}, and is not stored")
    for op, write in writes.items():
        keys = [key for key in write.items if key not in deleted]
        held = {op in stored.get(key, {}).get("log", ()) for key in keys}
        if len(held) > 1:
            problems.append(f"TORN: {write.kind} {op} is stored in some of its {len(keys)} items only")
    for table, attribute in unique.items():
        problems += _check_guards(table, attribute, tables[table])
    return problems


def key_of(table: str, item: Mapping[str, Any]) -> str:
    return f"{table}/{item['pk']}" + (f"/{item['sk']}" if "sk" in item else "")


def _alone(key: str, ops: list[str], writes: Mapping[str, Write], delete: str) -> bool:
    """Whether no other delete explains that the item is gone, and it was there."""
    others = any("gone" in writes[op].items[key] and writes[op].outcome != "refused" for op in ops if op != delete)
    return not others and any(writes[op].kind == "create" and writes[op].done for op in ops)


def _check_item(key: str, item: Mapping[str, Any], writes: Mapping[str, Write]) -> list[str]:
    log = [str(op) for op in item.get("log", ())]
    problems = []
    if twice := [op for op, times in collections.Counter(log).items() if times > 1]:
        problems.append(f"{key}: TWICE: {', '.join(f'{_kind(writes, op)} {op}' for op in twice[:3])}")
    if item.get("n") != len(log):
        problems.append(f"{key}: n is {item.get('n')}, and its log has {len(log)} writes")
    held: dict[str, Any] = {}
    before: Write | None = None
    for op in log:
        write = writes.get(op)
        if write is None or key not in write.items:
            problems.append(f"{key}: holds {op}, which the journal does not have")
            before = None
            continue
        if write.outcome == "refused":
            problems.append(f"{key}: MISREPORTED: {write.kind} {op} was refused, and is stored")
        held |= write.items[key]
        # Which version a write of an unknown outcome stored, nobody was told.
        if before is not None and before.version is not None and write.base not in (None, before.version):
            problems.append(
                f"{key}: VERSION: {write.kind} {op} was made on another version than the write before stored"
            )
        before = write
    for name, value in held.items():
        if item.get(name) != value:
            problems.append(f"{key}: its {name} is not what the last write that set it wrote")
    if before is not None and before.done and before.version not in (None, item.get("version")):
        problems.append(f"{key}: VERSION: it is not the one that its last write, {log[-1]}, reported")
    return problems


def _kind(writes: Mapping[str, Write], op: str) -> str:
    return writes[op].kind if op in writes else "?"


def _check_guards(table: str, attribute: str, items: list[dict[str, Any]]) -> list[str]:
    """Every unique value has one owner and one guard, and every guard an owner."""
    problems = []
    guards = {item["pk"]: item for item in items if str(item["pk"]).startswith(GUARD)}
    owners: dict[Any, list[str]] = collections.defaultdict(list)
    for item in items:
        if item["pk"] not in guards and attribute in item:
            owners[item[attribute]].append(item["pk"])
    for value, keys in owners.items():
        if len(keys) > 1:
            problems.append(f"{table}: UNIQUE: {len(keys)} items hold the {attribute} {value}: {keys}")
        guard = next((guard for pk, guard in guards.items() if pk.endswith(f"#{attribute}#{value}")), None)
        if guard is None:
            problems.append(f"{table}: UNIQUE: the {attribute} {value} of {keys[0]} has no guard")
        elif keys[0] not in str(guard.get("_owner")):
            problems.append(f"{table}: UNIQUE: the guard of {value} names another owner than {keys[0]}")
    if len(guards) != len(owners):
        problems.append(f"{table}: UNIQUE: {len(guards)} guards for {len(owners)} values")
    return problems


def check_history(images: Iterable[Mapping[str, Any]]) -> list[str]:
    """What a stream's images of one item, in order, show: a write that vanished, or came twice."""
    problems = []
    log: list[str] = []
    for image in images:
        now = [str(op) for op in image.get("log", ())]
        if now and now[: len(log)] != log and len(now) > 1:
            problems.append(f"{image['pk']}: a write took {sorted(set(log) - set(now))} back")
        if len(set(now)) != len(now):
            problems.append(f"{image['pk']}: a write came twice")
        log = now
    return problems
