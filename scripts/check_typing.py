"""Type-checks the typing suite, the examples and the docs' examples with pyright, mypy, pyrefly and ty.

    uv run python scripts/check_typing.py

Applications use any of the four checkers (VS Code's Pylance is pyright), and they disagree on
details such as which metaclasses apply ``dataclass_transform``. pyright runs in strict mode (but
for the rules about unused names, which documentation snippets have) and mypy with ``--strict``,
as applications that check strictly run them: an ``Any`` or unknown type of dynamoxy's that
reaches their code, or a function of the docs without annotations, fails. The suite pins what
the public API promises: ``assert_type`` lines must hold, and each line marked ``# type: ignore[<mypy's code>]``
must be refused. mypy (``--warn-unused-ignores``) and pyright (``reportUnnecessaryTypeIgnoreComment``
in ``tests/typecheck/pyrightconfig.json``) check the marks themselves. pyrefly runs with ``# type:
ignore`` disabled, and its errors must fall on exactly the marked lines. ty never honours ``# type:
ignore[code]`` with codes of other checkers (only a bare ``# type: ignore``, which this script turns
off too), so its diagnostics must fall on exactly the marked lines as well.

mypy runs twice: as it is, and with pydantic's mypy plugin (``tests/typecheck/mypy-pydantic.ini``,
with the plugin's strict settings ``init_typed`` and ``init_forbid_extra``), which replaces the
``dataclass_transform`` of pydantic models by its own reading of them.

The Python blocks of the documentation (``scripts/doc_examples.py`` turns each document into a
module in ``build/doc_examples``) must type-check without any error; errors there name the
document line too.

Last, ``pyright --verifytypes`` checks that every symbol of dynamoxy's public interface has a
known type (the completeness score must stay 100%): what pyright reports to applications in strict
mode as unknown or partially unknown, and what checkers could infer differently (an attribute
assigned without a declared type, an override of a declared attribute without one).

Where ty or pyrefly legitimately differs from the others, the line says so, with a description of
the gap (and a link to the checker's issue only where one already exists: nothing is filed upstream
without the maintainer's say):

* a marked line that ty or pyrefly accepts adds ``# ty accepts: <description or link>`` (or
  ``# pyrefly accepts: ...``) after the mark; the script then requires that checker to accept it,
  so the line is revisited when the checker changes;
* a line that ty refuses and the others accept carries ``# ty: ignore[<rule>]  # <description or link>``; ty
  reports the suppression once it no longer applies (``unused-ignore-comment``).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import sysconfig
import tempfile
import tokenize
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import doc_examples  # noqa: E402 - after sys.path setup

SUITE = ROOT / "tests" / "typecheck"
#: The oldest Python dynamoxy supports, so that newer syntax in the suite or the examples fails.
PYTHON_VERSION = "3.12"
IGNORE = re.compile(r"#\s*type:\s*ignore\b")
#: After a mark: pyrefly or ty accepts the line, a known gap of that checker (followed by a description).
ACCEPTS = re.compile(r"#\s*(pyrefly|ty) accepts:\s*\S")
#: ty checks the examples too; pyrefly checks them in ``pyrefly check`` (the whole project).
EXAMPLES = ROOT / "examples"
#: mypy's configuration with pydantic's plugin (``plugins = ["pydantic.mypy"]``), which many
#: pydantic code bases enable: the suite, the examples and the docs must hold with it too.
MYPY_PYDANTIC = SUITE / "mypy-pydantic.ini"
#: The modules made of the documentation's Python blocks (written by ``main()``).
DOCS = doc_examples.GENERATED
LINES: dict[str, tuple[str, list[int]]] = {}


def run(name: str, command: list[str]) -> bool:
    print(f"==> {name}: {' '.join(command)}", flush=True)
    result = subprocess.run(command, cwd=ROOT, check=False, capture_output=True, text=True)
    print(doc_examples.locate(result.stdout + result.stderr, LINES), end="", flush=True)
    return result.returncode == 0


def marked_lines() -> tuple[set[tuple[str, int]], dict[str, set[tuple[str, int]]]]:
    """The lines of the suite marked as refused, and those of them that pyrefly or ty accepts."""
    marked: set[tuple[str, int]] = set()
    accepts: dict[str, set[tuple[str, int]]] = {"pyrefly": set(), "ty": set()}
    for file in sorted(SUITE.glob("*.py")):
        path = file.relative_to(ROOT).as_posix()
        with file.open("rb") as source:
            for token in tokenize.tokenize(source.readline):
                if token.type == tokenize.COMMENT and IGNORE.match(token.string):
                    marked.add((path, token.start[0]))
                    for checker in ACCEPTS.findall(token.string):
                        accepts[checker].add((path, token.start[0]))
    return marked, accepts


def compare(
    name: str, found: dict[tuple[str, int], list[str]], refused: set[tuple[str, int]], accepted: set[tuple[str, int]]
) -> bool:
    """Prints and counts the lines where a checker's errors differ from the expectations.

    ``refused`` lines must have errors; ``accepted`` lines (marked, but a known gap of the checker)
    must have none.
    """
    marked = refused | accepted
    problems = [
        doc_examples.locate(f"{path}:{line}: unexpected error: {message}", LINES)
        for (path, line), messages in sorted(found.items())
        if (path, line) not in marked
        for message in messages
    ]
    problems += [
        f"{path}:{line}: {name} accepts a line marked as refused" for path, line in sorted(refused - found.keys())
    ]
    problems += [
        f"{path}:{line}: {name} now refuses a line marked '{name} accepts': drop that note"
        for path, line in sorted(accepted & found.keys())
    ]
    for problem in problems:
        print(problem)
    print(f"{name}: {len(problems)} problems, {len(refused)} refused and {len(accepted)} accepted lines checked")
    return not problems


def relative(path: str) -> str:
    return (ROOT / path).resolve().relative_to(ROOT).as_posix()


def pyrefly() -> bool:
    """Runs pyrefly on the suite and compares the lines of its errors with the marked lines."""
    command = [
        sys.executable,
        "-m",
        "pyrefly",
        "check",
        str(SUITE.relative_to(ROOT)),
        str(DOCS.relative_to(ROOT)),
        "--enabled-ignores=pyrefly",
        "--output-format=json",
    ]
    print(f"==> pyrefly: {' '.join(command[2:])}", flush=True)
    result = subprocess.run(command, cwd=ROOT, check=False, capture_output=True, text=True)
    try:
        errors = json.loads(result.stdout)["errors"]
    except (json.JSONDecodeError, KeyError):
        print(result.stdout, result.stderr, sep="\n")
        return False
    found: dict[tuple[str, int], list[str]] = {}
    for error in errors:
        found.setdefault((relative(error["path"]), error["line"]), []).append(
            f"{error['description']} [{error['name']}]"
        )
    marked, accepts = marked_lines()
    return compare("pyrefly", found, marked - accepts["pyrefly"], accepts["pyrefly"])


def ty() -> bool:
    """Runs ty on the suite and the examples and compares the lines of its diagnostics with the marks.

    Every diagnostic counts, warnings too (``unused-ignore-comment`` among them).
    """
    command = [
        sys.executable,
        "-m",
        "ty",
        "check",
        str(SUITE.relative_to(ROOT)),
        str(EXAMPLES.relative_to(ROOT)),
        str(DOCS.relative_to(ROOT)),
        "--python-version",
        PYTHON_VERSION,
        "--config",
        "analysis.respect-type-ignore-comments=false",
        "--output-format=gitlab",
        "--no-progress",
    ]
    print(f"==> ty: {' '.join(command[2:])}", flush=True)
    result = subprocess.run(command, cwd=ROOT, check=False, capture_output=True, text=True)
    try:
        diagnostics = json.loads(result.stdout)
    except json.JSONDecodeError:
        print(result.stdout, result.stderr, sep="\n")
        return False
    if result.returncode not in (0, 1):  # 1: diagnostics; anything else: ty itself failed
        print(result.stderr)
        return False
    found: dict[tuple[str, int], list[str]] = {}
    for diagnostic in diagnostics:
        location = diagnostic["location"]
        line = location["positions"]["begin"]["line"]
        found.setdefault((relative(location["path"]), line), []).append(diagnostic["description"])
    marked, accepts = marked_lines()
    return compare("ty", found, marked - accepts["ty"], accepts["ty"])


def verifytypes() -> bool:
    """Runs ``pyright --verifytypes dynamoxy`` on the package as a wheel installs it.

    pyright reads the package of the environment it runs in, and only from a site directory (an
    editable install's path, or ``--pythonpath``, is not enough): the package is copied into a
    fresh environment, whose other imports (pydantic) come from this one through a ``.pth`` file.
    Types of other packages are ignored (``--ignoreexternal``).
    """
    print("==> pyright --verifytypes dynamoxy --ignoreexternal", flush=True)
    with tempfile.TemporaryDirectory() as directory:
        environment = Path(directory) / "venv"
        venv.EnvBuilder(with_pip=False).create(environment)
        python = environment / ("Scripts" if os.name == "nt" else "bin") / "python"
        site = Path(
            subprocess.run(
                [str(python), "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
        )
        shutil.copytree(ROOT / "python" / "dynamoxy", site / "dynamoxy", ignore=shutil.ignore_patterns("__pycache__"))
        (site / "_dependencies.pth").write_text(sysconfig.get_path("purelib") + "\n")
        path = f"{python.parent}{os.pathsep}{os.environ['PATH']}"
        env = {**os.environ, "VIRTUAL_ENV": str(environment), "PATH": path}
        result = subprocess.run(
            [sys.executable, "-m", "pyright", "--verifytypes", "dynamoxy", "--ignoreexternal", "--outputjson"],
            cwd=directory,
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
    try:
        report = json.loads(result.stdout)
    except json.JSONDecodeError:
        print(result.stdout, result.stderr, sep="\n")
        return False
    completeness = report["typeCompleteness"]
    problems = [
        diagnostic
        for diagnostic in report["generalDiagnostics"]
        if diagnostic["severity"] == "error" and diagnostic["file"]
    ]
    problems += [
        {"file": "", "message": f"{symbol['name']}: {diagnostic['message']}"}
        for symbol in completeness["symbols"]
        if not symbol["isTypeKnown"] or symbol["isTypeAmbiguous"]
        for diagnostic in symbol["diagnostics"]
        if diagnostic["severity"] == "error"
    ]
    for problem in problems:
        print(f"{problem['file']}: {problem['message']}" if problem["file"] else problem["message"])
    score = completeness["completenessScore"]
    print(f"pyright --verifytypes: type completeness score {score:.1%}")
    return not problems and score == 1 and completeness["packageRootDirectory"] != ""


def main() -> int:
    LINES.update(doc_examples.write(DOCS))
    targets = [str(SUITE.relative_to(ROOT)), "examples", str(DOCS.relative_to(ROOT))]
    results = [
        run(
            "pyright",
            [
                sys.executable,
                "-m",
                "pyright",
                "--pythonpath",
                sys.executable,
                "--project",
                str((SUITE / "pyrightconfig.json").relative_to(ROOT)),
            ],
        ),
        run(
            "mypy",
            [
                sys.executable,
                "-m",
                "mypy",
                "--python-version",
                PYTHON_VERSION,
                "--strict",
                "--warn-unused-ignores",
                "--no-incremental",
                *targets,
            ],
        ),
        run(
            "mypy with pydantic's plugin",
            [
                sys.executable,
                "-m",
                "mypy",
                "--config-file",
                str(MYPY_PYDANTIC.relative_to(ROOT)),
                "--python-version",
                PYTHON_VERSION,
                "--strict",
                "--warn-unused-ignores",
                "--no-incremental",
                *targets,
            ],
        ),
        pyrefly(),
        ty(),
        verifytypes(),
    ]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
