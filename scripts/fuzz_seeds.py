"""Write the seed corpora of the fuzz targets (fuzz/seeds/<target>/) from the existing tests.

The expressions, PartiQL statements and numbers that the Rust tests, the Python expression tests
and the DynamoDB probe rounds (scripts/probe_dynamodb.sh) use become inputs in the targets' text
formats (fuzz/fuzz_targets/*.rs): a fuzzer that starts from them reaches deep into the grammar at
once instead of rediscovering it. Run it after adding tests worth seeding from:

    uv run python scripts/fuzz_seeds.py

The seeds are committed; the corpora the fuzzers grow from them are not (CI caches its own).
"""

from __future__ import annotations

import hashlib
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEEDS = ROOT / "fuzz" / "seeds"

SOURCES = [
    "crates/dynamoxy-core/src/expr/tests.rs",
    "crates/dynamoxy-core/src/backend/memory/tests.rs",
    "crates/dynamoxy-core/src/value/number.rs",
    "crates/dynamoxy-core/src/value/mod.rs",
    "crates/dynamoxy-core/tests/emulator.rs",
    "crates/dynamoxy-core/src/client/tests.rs",
    "tests/unit/test_expressions.py",
    "scripts/probe_dynamodb.sh",
]

STRING = re.compile(r'"((?:[^"\\\n]|\\.)*)"|\'((?:[^\'\\\n]|\\.)*)\'')
PARTIQL = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE\s+FROM|EXISTS)\b", re.IGNORECASE)
UPDATE = re.compile(r"^\s*(SET|REMOVE|ADD|DELETE)\s", re.IGNORECASE)
CONDITION = re.compile(
    r"(<>|<=|>=|[=<>]|\b(?:BETWEEN|IN|AND|OR|NOT)\b|attribute_(?:not_)?exists|attribute_type|begins_with|contains|size)\s*",
    re.IGNORECASE,
)
PROJECTION = re.compile(r"^[#\w]+(?:[.\[\]\w#]*)(?:\s*,\s*[#\w]+(?:[.\[\]\w#]*))*$")
NUMBER = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")
NUMBER_CALL = re.compile(r'(?:Number::parse|n_str|Number::from_str)\(\s*"([^"]*)"')
#: Probe messages and test names that only look like expressions.
NOT_EXPRESSION = re.compile(r"Exception|ValidationError|\b(?:must|cannot|should|provided|invalid)\b", re.IGNORECASE)


def literals(text: str) -> list[str]:
    found = []
    for match in STRING.finditer(text):
        value = match.group(1) if match.group(1) is not None else match.group(2)
        found.append(value.replace('\\"', '"').replace("\\'", "'"))
    return found


def expression_inputs(literal: str) -> list[str]:
    if len(literal) > 300 or NOT_EXPRESSION.search(literal) or PARTIQL.match(literal):
        return []
    if UPDATE.match(literal):
        return [f"U {literal}"]
    if (":" in literal or "#" in literal or "(" in literal) and CONDITION.search(literal):
        inputs = [f"C {literal}", f"F {literal}"]
        if re.search(r"\bpk\b", literal):
            inputs.append(f"K {literal}")
        return inputs
    if PROJECTION.match(literal) and ("," in literal or "." in literal or "[" in literal or "#" in literal):
        return [f"P {literal}"]
    return []


def partiql_input(literal: str) -> str | None:
    if len(literal) > 400 or not PARTIQL.match(literal) or NOT_EXPRESSION.search(literal):
        return None
    parameters = ["? S user#1", "? N 1", "? S active", "? N 2"]
    lines = [f"S {literal}", *parameters[: literal.count("?")]]
    return "\n".join(lines)


def write(target: str, inputs: set[str]) -> int:
    directory = SEEDS / target
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    for text in sorted(inputs):
        name = hashlib.sha1(text.encode()).hexdigest()
        (directory / name).write_text(text + "\n", encoding="utf-8")
    return len(inputs)


def main() -> None:
    expressions: set[str] = set()
    statements: set[str] = set()
    numbers: set[str] = set()
    for source in SOURCES:
        text = (ROOT / source).read_text(encoding="utf-8")
        for literal in literals(text):
            expressions.update(expression_inputs(literal))
            if (statement := partiql_input(literal)) is not None:
                statements.add(statement)
            if NUMBER.match(literal) and len(literal) < 200:
                numbers.add(literal)
        numbers.update(NUMBER_CALL.findall(text))
    # Statements together: a write and the read after it, in each mode.
    ordered = sorted(statements)
    for mode in "bt":
        for first, second in zip(ordered[::2], ordered[1::2], strict=False):
            statements.add(f"M {mode}\n{first}\n{second}")
    statements.add("L 1\nS SELECT * FROM items WHERE pk = ?\n? S user#1")
    pairs = {f"{left}\n{right}" for left, right in zip(sorted(numbers), sorted(numbers)[1:], strict=False)}
    counts = {
        "expr": write("expr", expressions),
        "partiql": write("partiql", statements),
        "number": write("number", numbers | pairs),
    }
    for target, count in counts.items():
        print(f"fuzz/seeds/{target}: {count} inputs")


if __name__ == "__main__":
    main()
