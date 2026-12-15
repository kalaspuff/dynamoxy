"""Finds the API that the documentation's prose names in inline code and that does not exist.

    uv run python scripts/doc_api_names.py

``scripts/check_consistency.py`` runs it. The Python blocks of the documents run and type-check
(``scripts/doc_examples.py``); their prose names the API in inline code too (`User.query(...)`,
`dynamoxy.UniqueConstraintError`, `client.transaction(token=...)`). This check resolves such names
against the installed package: ``dynamoxy.<name>`` chains, error classes, methods of the objects
that the documents' variables stand for (``client``, ``users``, ``tx``, a model class or instance,
a field path) and of what their methods return, and keyword arguments of the calls it resolves.
Names it cannot tie to the API (a variable it does not know, a field) are left alone.
"""

from __future__ import annotations

import ast
import builtins
import importlib
import inspect
import re
import sys
import types
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import dynamoxy
from dynamoxy import Repository, attributes, query, results, streams, table, testing, transactions

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import doc_examples  # noqa: E402 - after sys.path setup

if TYPE_CHECKING:
    from collections.abc import Iterator

FENCE = re.compile(r"^ *(```|~~~)")
SPAN = re.compile(r"(?<!`)`([^`]+?)`(?!`)")
#: A name followed by attributes, calls and subscripts: ``users.query(index=...).first()``.
CHAIN = re.compile(
    r"(?<![\w.\"'#/:@$-])[A-Za-z_]\w*(?:(?:\.[A-Za-z_]\w*|\((?:[^()]|\((?:[^()]|\([^()]*\))*\))*\)?|\[[^\]]*\]))*"
)
SEGMENT = re.compile(
    r"\.(?P<name>[A-Za-z_]\w*)|(?P<call>\((?:[^()]|\((?:[^()]|\([^()]*\))*\))*\)?)|(?P<index>\[[^\]]*\])"
)
KEYWORD = re.compile(r"(?:^|[(,]\s*)([A-Za-z_]\w*)\s*=(?!=)")


class _Model:
    """A model class of the documents: class attributes are the model API or field paths."""


class _Instance:
    """An instance of a model: attributes are the model API or field values."""


class _Unknown:
    """Something the check does not follow."""


#: The variables of the documents' prose and what they stand for.
RECEIVERS: dict[str, Any] = {
    "dynamoxy": dynamoxy,
    "testing": testing,
    "streams": streams,
    "client": dynamoxy.Client,
    "tx": transactions.Transaction,
    "transaction": transactions.Transaction,
    "table": table.Table,
    "batch": dynamoxy.BatchWriter,
    "store": dynamoxy.MemoryStore,
    "query": query.Query,
    "scan": query.Scan,
    "page": query.Page,
    "change": streams.Change,
    "snapshot": dynamoxy.MetricsSnapshot,
    "reason": dynamoxy.CancellationReason,
    "repository": Repository,
    "repo": Repository,
    **dict.fromkeys(
        ("users", "orders", "customers", "accounts", "entries", "events", "devices", "stats", "contacts", "members"),
        Repository,
    ),
    **dict.fromkeys(
        ("user", "order", "customer", "account", "item", "instance", "ada", "bo", "player", "booking", "sale"),
        _Instance,
    ),
}
#: Calls the prose shows of other libraries and of DynamoDB's expressions.
EXTERNAL = {
    *dir(__import__("pydantic").BaseModel),
    "fork",
    "list_append",
    "if_not_exists",
    "attribute_not_exists",
    "attribute_exists",
    "begins_with",
}
#: Bare names whose calls the prose may show: functions and methods of these.
API: tuple[Any, ...] = (
    dynamoxy,
    testing,
    streams,
    dynamoxy.Client,
    Repository,
    dynamoxy.Model,
    query.Query,
    query.Scan,
    transactions.Transaction,
    table.Table,
    dynamoxy.BatchWriter,
    dynamoxy.MemoryStore,
    attributes.Attr,
    dynamoxy.Projection,
    dynamoxy.Billing,
    dynamoxy.RetryPolicy,
    results.TableDescription,
)


@dataclass
class Problem:
    document: str
    line: int
    span: str
    message: str

    def __str__(self) -> str:
        return f"{self.document}:{self.line}: `{self.span}`: {self.message}"


def _names_of_the_package() -> set[str]:
    """Names such as loggers, metrics, span attributes and event kinds: ``dynamoxy.request``."""
    names = {kind.value for kind in dynamoxy.EventKind}
    names.update(f"dynamoxy.{kind.value.split('.')[0]}" for kind in dynamoxy.EventKind)  # loggers
    for path in (ROOT / "python" / "dynamoxy").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and re.fullmatch(r"[\w.]+", node.value):
                names.add(node.value)
    return names


def _assigned_in_init(owner: type, name: str) -> bool:
    """Whether a class's ``__init__`` sets the attribute (``self.table = ...``)."""
    for klass in owner.__mro__:
        init = vars(klass).get("__init__")
        if init is None:
            continue
        try:
            source = inspect.getsource(init)
        except (OSError, TypeError):
            continue
        if re.search(rf"self\.{name}\b\s*(?::[^=]*)?=", source):
            return True
    return False


def _classes_of_documents() -> tuple[set[str], set[str]]:
    """The model classes and the repository classes that the documents' Python blocks declare."""
    bases: dict[str, set[str]] = {}
    for part in doc_examples.parts():
        for block in part.blocks:
            for node in ast.walk(ast.parse(block.code)):
                if isinstance(node, ast.ClassDef):
                    names = {
                        base.attr if isinstance(base, ast.Attribute) else getattr(base, "id", "")
                        for base in (base.value if isinstance(base, ast.Subscript) else base for base in node.bases)
                    }
                    bases.setdefault(node.name, set()).update(names)
    models = {"Model", "PydanticModel"}
    repositories = {"Repository"}
    changed = True
    while changed:
        changed = False
        for name, parents in bases.items():
            for known in (models, repositories):
                if name not in known and parents & known:
                    known.add(name)
                    changed = True
    return models - {"Model", "PydanticModel"}, repositories - {"Repository"}


def _returns(target: Any, owner: Any) -> Any:
    """The class of what calling ``target`` returns, by its return annotation; ``_Unknown`` otherwise.

    Only the class the annotation starts with counts (``Query[M]``: ``Query``; ``M | None``:
    nothing the check follows).
    """
    function = target.fget if isinstance(target, property) else target
    function = getattr(function, "__func__", function)
    annotation = getattr(function, "__annotations__", {}).get("return")
    if annotation is None:
        return _Unknown
    text = annotation if isinstance(annotation, str) else getattr(annotation, "__name__", "")
    head = re.match(r"[A-Za-z_][\w.]*", text)
    if head is None or "|" in text:
        return _Unknown
    if head[0] == "Self":
        return owner
    namespace = {**vars(dynamoxy), **getattr(function, "__globals__", {})}
    found = namespace.get(head[0])
    if isinstance(found, type) and found.__module__.startswith("dynamoxy"):
        return found
    return _Unknown


def _keywords(arguments: str) -> list[str]:
    """The keyword names of a call's arguments (at its top level)."""
    depth, top = 0, []
    for character in arguments[1:-1] if arguments.endswith(")") else arguments[1:]:
        depth += character in "([{"
        depth -= character in ")]}"
        top.append(character if depth == 0 else " ")
    return KEYWORD.findall("".join(top))


def _check_call(target: Any, arguments: str) -> str | None:
    if "..." in arguments and not KEYWORD.search(arguments):
        return None
    try:
        signature = inspect.signature(target)
    except (TypeError, ValueError):
        return None
    parameters = signature.parameters
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()):
        return None
    unknown = [name for name in _keywords(arguments) if name not in parameters or name in ("self", "cls")]
    if unknown:
        return f"{getattr(target, '__qualname__', target)}() takes no {', '.join(unknown)}"
    return None


def _lookup(owner: Any, name: str) -> Any:
    """The attribute of a module or class, or ``None`` when it has none."""
    if isinstance(owner, types.ModuleType):
        if hasattr(owner, name):
            return getattr(owner, name)
        try:
            return importlib.import_module(f"{owner.__name__}.{name}")
        except ImportError:
            return None
    for klass in getattr(owner, "__mro__", ()):
        if name in vars(klass):
            return vars(klass)[name]
    if name in getattr(owner, "__dataclass_fields__", {}) or name in getattr(owner, "__slots__", ()):
        return _Unknown
    if isinstance(owner, type) and (
        any(name in getattr(klass, "__annotations__", {}) for klass in owner.__mro__) or _assigned_in_init(owner, name)
    ):
        return _Unknown
    return None


def check_chain(chain: str, models: set[str], repositories: set[str]) -> str | None:
    """What is wrong with one chain of names, or ``None``."""
    head = re.match(r"[A-Za-z_]\w*", chain)
    assert head is not None
    name = head[0]
    rest = chain[head.end() :]
    current: Any
    if name in RECEIVERS and not (rest.startswith("(") and isinstance(RECEIVERS[name], type)):
        current = RECEIVERS[name]
    elif name in models:
        current = _Model
    elif name in repositories or name == "Repository":
        current = Repository
    elif name.endswith("Error") and name[0].isupper():
        if not hasattr(dynamoxy, name) and not hasattr(builtins, name):
            return f"dynamoxy has no {name}"
        return None
    elif name[0].isupper() and rest.startswith("(") and hasattr(dynamoxy, name):
        current = getattr(dynamoxy, name)
    elif rest.startswith("(") and name[0].islower() and not hasattr(builtins, name) and name not in EXTERNAL:
        targets = [getattr(owner, name) for owner in API if _lookup(owner, name) is not None]
        targets = [target for target in targets if callable(target) and not isinstance(target, types.ModuleType)]
        if not targets:
            return f"no {name}() in dynamoxy's API"
        problems = [_check_call(target, rest[: _call_end(rest)]) for target in targets]
        return None if None in problems else problems[0]
    else:
        return None
    segments = list(SEGMENT.finditer(rest))
    for position, segment in enumerate(segments):
        called = position + 1 < len(segments) and segments[position + 1]["call"] is not None
        if segment["name"]:
            attribute = segment["name"]
            if current is _Unknown:
                return None
            if current in (_Model, _Instance):
                found = _lookup(dynamoxy.Model, attribute)
                if found is None and called:
                    return f"models have no {attribute}()"
                if found is None:  # a field: its path on the class, its value on an instance
                    if current is _Instance:
                        return None
                    current = attributes.Attr
                else:
                    current = (found, dynamoxy.Model)
                continue
            if isinstance(current, tuple):  # an attribute that was not called: what it holds
                target, owner = current
                current = _returns(target, owner) if isinstance(target, property) else _Unknown
                if current is _Unknown:
                    return None
            found = _lookup(current, attribute)
            if found is None:
                if current is attributes.Attr and not called:
                    return None  # a nested field of a document
                return f"{getattr(current, '__name__', current)} has no {attribute}"
            if isinstance(found, (types.ModuleType, type)):
                current = found
            elif found is _Unknown:
                current = _Unknown
            else:
                current = (found, current)
        elif segment["call"]:
            if isinstance(current, tuple):
                target, owner = current
                if isinstance(target, (staticmethod, classmethod)):
                    target = target.__func__
                problem = _check_call(target, segment["call"])
                if problem:
                    return problem
                current = _returns(target, owner)
            elif isinstance(current, type) and current not in (_Model, _Instance, _Unknown):
                problem = _check_call(current, segment["call"])
                if problem:
                    return problem
            else:
                current = _Unknown
        elif current is attributes.Attr:
            continue  # a nested path: User.address["city"]
        else:
            current = _Unknown
    return None


def _call_end(rest: str) -> int:
    depth = 0
    for index, character in enumerate(rest):
        depth += character == "("
        depth -= character == ")"
        if depth == 0:
            return index + 1
    return len(rest)


def spans(document: str) -> Iterator[tuple[int, str]]:
    """The inline code of a document's prose (which may wrap over lines), with its first line."""
    fenced = False
    lines = []
    for line in (ROOT / document).read_text(encoding="utf-8").splitlines():
        if FENCE.match(line):
            fenced = not fenced
            lines.append("")
        else:
            lines.append("" if fenced else line)
    text = "\n".join(lines)
    for span in SPAN.finditer(text):
        yield text.count("\n", 0, span.start()) + 1, " ".join(span[1].split())


def problems() -> list[Problem]:
    models, repositories = _classes_of_documents()
    names = _names_of_the_package()
    found: list[Problem] = []
    for document in doc_examples.DOCUMENTS:
        for line, span in spans(document):
            if span.startswith(("pip ", "uv ", "python ", "$", "--", "class ", "def ", "async def ")) or span in names:
                continue
            for chain in CHAIN.finditer(span):
                if chain[0] in names:
                    continue
                message = check_chain(chain[0].replace(" ", ""), models, repositories)
                if message:
                    found.append(Problem(document, line, span, message))
    return found


def main() -> int:
    found = problems()
    for problem in found:
        print(problem)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
