"""Runs and type-checks the Python examples of the documentation.

    uv run python scripts/doc_examples.py list                  # documents, parts and markers
    uv run python scripts/doc_examples.py generate [DIR]        # the modules the checkers read
    uv run python scripts/doc_examples.py run DOCUMENT [--part N]

Applications, and their coding agents, learn dynamoxy from these documents, so every ```python
block in them is code that runs: the blocks of a document run in order, in one namespace, as a
reader follows them (``tests/integration/test_doc_examples.py`` runs every document, on the
in-memory backend or, when it builds a ``dynamoxy.Client``, on MiniStack), and
``scripts/check_typing.py`` type-checks the same code with pyright, mypy, pyrefly and ty.

A document becomes one module per part. Statements that do not await (imports, classes,
functions, and what comes before the first ``await``) stay at module level; the rest goes into
``async def _run_document()``, in order, which the runner awaits after importing the module.

Markers are HTML comments right before a block (so rendered documents do not show them); several
may precede one block:

``<!-- example: setup ... -->``
    Hidden code that runs (and is type-checked) before the next block: the models, client and
    variables a block uses without defining them. The code starts on the line after
    ``example: setup`` and ends before ``-->``.
``<!-- example: no-run: <reason> -->``
    The next block is type-checked but not run (a Lambda handler, a web application, code that
    needs AWS credentials or a running server). It goes under ``if TYPE_CHECKING:``.
``<!-- example: skip: <reason> -->``
    The next block is neither run nor type-checked (deliberately wrong code, a fragment that is
    not Python on its own). Use it only when ``no-run`` cannot work.
``<!-- example: new-namespace: <reason> -->``
    The next block starts a new part: a namespace (and module) of its own, for a document that
    declares the same model twice, for example.

A setup at the end of a document (after its last block) runs after it, to check a result.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import importlib.util
import json
import os
import re
import shutil
import sys
import tempfile
import textwrap
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
#: The documents whose Python blocks are checked.
DOCUMENTS = (
    "README.md",
    *sorted(path.relative_to(ROOT).as_posix() for path in (ROOT / "docs" / "guides").glob("*.md")),
    "python/dynamoxy/AGENT_GUIDE.md",
    "skills/dynamoxy/SKILL.md",
    "examples/README.md",
)
#: Where ``generate`` writes the modules (ignored by git).
GENERATED = ROOT / "build" / "doc_examples"

FENCE = re.compile(r"^(?P<indent> *)(?P<fence>```+|~~~+)(?P<info>[^\n`]*)$")
MARKER = re.compile(r"<!--\s*example:\s*(?P<kind>[a-z-]+)(?P<rest>.*?)-->", re.DOTALL)
KINDS = ("setup", "no-run", "skip", "new-namespace")


class DocExampleError(Exception):
    """A document's blocks or markers cannot be turned into a module."""


@dataclass
class Block:
    """A piece of Python code of a document: a block a reader sees, or a hidden setup."""

    code: str
    line: int  # the document line of the code's first line
    hidden: bool = False
    run: bool = True
    reason: str = ""


@dataclass
class Part:
    """Blocks that share a namespace: one module."""

    document: str
    index: int
    blocks: list[Block] = field(default_factory=list)

    @property
    def module(self) -> str:
        stem = re.sub(r"\W", "_", self.document.removesuffix(".md").lower())
        return f"doc_{stem}" + (f"_{self.index}" if self.index else "")

    @property
    def name(self) -> str:
        return f"{self.document}#{self.index}" if self.index else self.document


@dataclass
class Generated:
    """A part's module and the document line of each of its lines (0: generated)."""

    part: Part
    source: str
    lines: list[int]
    needs_endpoint: bool


def parse(document: str, text: str | None = None) -> list[Part]:
    """The parts of a document, with their blocks and hidden setups.

    Raises:
        DocExampleError: A marker is unknown, lacks a reason, or precedes no Python block.
    """
    if text is None:
        text = (ROOT / document).read_text(encoding="utf-8")
    lines = text.splitlines()
    parts = [Part(document, 0)]
    pending: list[tuple[str, str, int]] = []  # markers waiting for the next block
    index = 0
    while index < len(lines):
        line = lines[index]
        fence = FENCE.match(line)
        if fence:
            end = index + 1
            closing = fence["fence"]
            while end < len(lines) and not (
                lines[end].strip().startswith(closing[0] * len(closing)) and not lines[end].strip().strip(closing[0])
            ):
                end += 1
            info = fence["info"].strip().split()
            if info and info[0] in ("python", "py"):
                code = textwrap.dedent("\n".join(line_[len(fence["indent"]) :] for line_ in lines[index + 1 : end]))
                _add_block(parts, pending, Block(code, index + 2), document)
                pending = []
            elif pending:
                raise DocExampleError(
                    f"{document}:{pending[0][2]}: an example marker precedes a block that is not Python"
                )
            index = end + 1
            continue
        if "<!--" in line and "example:" in line:
            start = index
            chunk = line
            while "-->" not in chunk and index + 1 < len(lines):
                index += 1
                chunk += "\n" + lines[index]
            marker = MARKER.search(chunk)
            if marker is None:
                raise DocExampleError(f"{document}:{start + 1}: unreadable example marker")
            kind, rest = marker["kind"], marker["rest"]
            if kind not in KINDS:
                raise DocExampleError(
                    f"{document}:{start + 1}: unknown example marker {kind!r} (one of {', '.join(KINDS)})"
                )
            if kind == "setup":
                first = chunk.index("\n") + 1 if "\n" in rest else None
                if first is None:
                    raise DocExampleError(f"{document}:{start + 1}: the code of a setup starts on the next line")
                code = textwrap.dedent(chunk[first : chunk.rindex("-->")])
                pending.append((kind, code, start + 2))
            else:
                reason = rest.strip().removeprefix(":").strip()
                if not reason:
                    raise DocExampleError(
                        f"{document}:{start + 1}: '{kind}' needs a reason: <!-- example: {kind}: why -->"
                    )
                pending.append((kind, reason, start + 1))
        index += 1
    for kind, value, line_number in pending:  # after the last block: only setups, run at the end
        if kind != "setup":
            raise DocExampleError(f"{document}:{line_number}: '{kind}' precedes no Python block")
        parts[-1].blocks.append(Block(value, line_number, hidden=True))
    return [part for part in parts if part.blocks]


def _add_block(parts: list[Part], pending: list[tuple[str, str, int]], block: Block, document: str) -> None:
    """Adds a block and the markers before it, in their order (a setup before ``new-namespace`` ends the part)."""
    skip = False
    for kind, value, line_number in pending:
        if kind == "setup":
            parts[-1].blocks.append(Block(value, line_number, hidden=True))
        elif kind == "new-namespace":
            if parts[-1].blocks:
                parts.append(Part(document, len(parts)))
        elif kind == "no-run":
            block.run, block.reason = False, value
        else:  # skip
            block.reason, skip = value, True
    if not skip:
        parts[-1].blocks.append(block)


def _bound(node: ast.stmt) -> set[str]:
    """The names a statement binds in the scope it runs in."""
    names: set[str] = set()

    def visit(current: ast.AST) -> None:
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(current.name)
            return
        if isinstance(current, (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            return
        if isinstance(current, (ast.Import, ast.ImportFrom)):
            for alias in current.names:
                names.add((alias.asname or alias.name).split(".")[0])
            return
        if isinstance(current, ast.Name) and isinstance(current.ctx, ast.Store):
            names.add(current.id)
        elif isinstance(current, ast.ExceptHandler) and current.name:
            names.add(current.name)
        for child in ast.iter_child_nodes(current):
            visit(child)

    visit(node)
    return names


def _loaded(node: ast.AST) -> set[str]:
    return {child.id for child in ast.walk(node) if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Load)}


def _awaits(node: ast.AST) -> bool:
    """Whether a statement awaits outside the functions it defines."""
    if isinstance(node, (ast.Await, ast.AsyncFor, ast.AsyncWith)):
        return True
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        return any(_awaits(child) for child in node.decorator_list) if not isinstance(node, ast.Lambda) else False
    if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)) and any(
        generator.is_async for generator in node.generators
    ):
        return True
    return any(_awaits(child) for child in ast.iter_child_nodes(node))


def _builds_client(tree: ast.AST) -> bool:
    """Whether code calls ``Client(...)`` (a client for DynamoDB, or an emulator)."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            function = node.func
            name = function.attr if isinstance(function, ast.Attribute) else getattr(function, "id", None)
            if name == "Client":
                return True
    return False


def generate(part: Part) -> Generated:
    """The module of a part.

    Raises:
        DocExampleError: A block is not valid Python.
    """
    module: list[tuple[str, int]] = []  # (line, document line)
    function: list[tuple[str, int]] = []
    future: set[str] = set()
    in_function: set[str] = set()
    at_module: set[str] = set()
    started = False
    needs_endpoint = False
    for block in part.blocks:
        try:
            tree = ast.parse(block.code)
        except SyntaxError as error:
            line = block.line + (error.lineno or 1) - 1
            where = "the setup at" if block.hidden else ""
            raise DocExampleError(f"{part.document}:{line}: {where}invalid Python: {error.msg}") from None
        if block.run:
            needs_endpoint = needs_endpoint or _builds_client(tree)
        source = block.code.splitlines()
        groups: list[tuple[bool, list[tuple[str, int]]]] = []
        for statement in tree.body:
            if isinstance(statement, ast.ImportFrom) and statement.module == "__future__":
                future.update(alias.name for alias in statement.names)
                continue
            definition = isinstance(
                statement, (ast.Import, ast.ImportFrom, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
            )
            uses_function_names = bool(_loaded(statement) & in_function)
            if definition:
                to_module = not uses_function_names
            else:
                to_module = not started and not _awaits(statement) and not uses_function_names
            if to_module:
                at_module.update(_bound(statement))
            else:
                started = True
                in_function.update(_bound(statement))
            first = min(
                [statement.lineno, *(decorator.lineno for decorator in getattr(statement, "decorator_list", []))]
            )
            lines = [
                (source[number - 1], block.line + number - 1)
                for number in range(first, (statement.end_lineno or statement.lineno) + 1)
            ]
            if groups and groups[-1][0] == to_module:
                groups[-1][1].extend(lines)
            else:
                groups.append((to_module, lines))
        for to_module, lines in groups:
            target = module if to_module else function
            if block.run:
                target.extend(lines)
            else:
                target.append((f"if _typing.TYPE_CHECKING:  # not run: {block.reason}", 0))
                target.extend((f"    {line}" if line.strip() else line, number) for line, number in lines)
    header = [
        (f"# Generated from {part.document} by scripts/doc_examples.py: do not edit.", 0),
        *((f"from __future__ import {name}", 0) for name in sorted(future)),
        ("import typing as _typing", 0),
        ("", 0),
    ]
    body: list[tuple[str, int]] = [("", 0), ("", 0), ("async def _run_document() -> None:", 0)]
    shared = sorted(in_function & at_module)
    if shared:
        body.append((f"    global {', '.join(shared)}", 0))
    body.extend((f"    {line}" if line.strip() else line, number) for line, number in function)
    if not function:
        body.append(("    pass", 0))
    lines = header + module + body
    return Generated(part, "\n".join(line for line, _ in lines) + "\n", [number for _, number in lines], needs_endpoint)


def parts(documents: tuple[str, ...] = DOCUMENTS) -> list[Part]:
    return [part for document in documents for part in parse(document)]


def write(directory: Path = GENERATED) -> dict[str, tuple[str, list[int]]]:
    """Writes every part's module into ``directory`` (emptied first).

    Returns:
        For each module file name, its document and the document line of each of its lines.
    """
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    mapping: dict[str, tuple[str, list[int]]] = {}
    for part in parts():
        generated = generate(part)
        (directory / f"{part.module}.py").write_text(generated.source, encoding="utf-8")
        mapping[f"{part.module}.py"] = (part.document, generated.lines)
    (directory / "lines.json").write_text(json.dumps(mapping), encoding="utf-8")
    return mapping


def locate(text: str, mapping: dict[str, tuple[str, list[int]]]) -> str:
    """Replaces every ``.../doc_examples/<module>.py:<line>`` in a checker's output by the document line."""

    def replace(match: re.Match[str]) -> str:
        document, lines = mapping.get(match["file"], ("", []))
        number = int(match["line"])
        if document and 0 < number <= len(lines) and lines[number - 1]:
            return f"{document}:{lines[number - 1]}"
        return match[0]

    return re.sub(r"[^\s\"']*doc_examples[/\\](?P<file>doc_\w+\.py):(?P<line>\d+)", replace, text)


def run(document: str, index: int = 0) -> None:
    """Runs a part of a document: imports its module, then awaits ``_run_document()``.

    With ``DOC_EXAMPLES_TABLE_PREFIX`` set, clients for an endpoint get that ``table_prefix``
    unless they set one (the emulator is shared with other tests).
    """
    part = next((part for part in parse(document) if part.index == index), None)
    if part is None:
        raise DocExampleError(f"{document} has no part {index}")
    generated = generate(part)
    prefix = os.environ.get("DOC_EXAMPLES_TABLE_PREFIX")
    if prefix:
        _prefix_tables(prefix)
    with tempfile.TemporaryDirectory(prefix="doc-examples-") as directory:
        path = Path(directory) / f"{part.module}.py"
        path.write_text(generated.source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(part.module, path)
        if spec is None or spec.loader is None:
            raise DocExampleError(f"cannot import {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[part.module] = module
        try:
            spec.loader.exec_module(module)
            asyncio.run(module._run_document())
        except Exception:  # noqa: BLE001 - any error of the examples: say where it is in the document
            _report(generated, path)
            raise SystemExit(1) from None


def _prefix_tables(prefix: str) -> None:
    import dynamoxy

    original = dynamoxy.Client.__init__

    def prefixed(self: dynamoxy.Client, **options: Any) -> None:
        if options.get("store") is None:
            options.setdefault("table_prefix", prefix)
        original(self, **options)

    dynamoxy.Client.__init__ = prefixed  # type: ignore[method-assign]


def _report(generated: Generated, path: Path) -> None:
    """Prints where in the document the traceback's innermost line of the module is."""
    import traceback

    error = sys.exc_info()[1]
    traceback.print_exc()
    frames = traceback.extract_tb(error.__traceback__) if error is not None else []
    for frame in reversed(frames):
        if Path(frame.filename) == path and frame.lineno and generated.lines[frame.lineno - 1]:
            print(
                f"{generated.part.document}:{generated.lines[frame.lineno - 1]}: {type(error).__name__}: {error}",
                file=sys.stderr,
            )
            return


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="the documents, their parts and blocks")
    generate_command = commands.add_parser("generate", help="write the modules for the type checkers")
    generate_command.add_argument("directory", nargs="?", type=Path, default=GENERATED)
    run_command = commands.add_parser("run", help="run a document's examples")
    run_command.add_argument("document")
    run_command.add_argument("--part", type=int, default=0)
    arguments = parser.parse_args()
    try:
        if arguments.command == "list":
            for part in parts():
                shown = [block for block in part.blocks if not block.hidden]
                not_run = [block for block in shown if not block.run]
                endpoint = " (needs an endpoint: MiniStack)" if generate(part).needs_endpoint else ""
                print(f"{part.name}: {len(shown)} blocks, {len(not_run)} not run{endpoint}")
                for block in not_run:
                    print(f"  {part.document}:{block.line}: not run: {block.reason}")
        elif arguments.command == "generate":
            write(arguments.directory)
        else:
            run(arguments.document, arguments.part)
    except DocExampleError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
