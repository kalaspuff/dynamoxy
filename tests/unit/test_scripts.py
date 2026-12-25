"""The repository scripts (consistency checks, release helpers, wheel smoke test, benchmarks) keep working."""

from __future__ import annotations

import asyncio
import datetime
import fnmatch
import importlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
import zipfile
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import pytest

import dynamoxy
from dynamoxy.testing import memory_client

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"scripts_{name}", SCRIPTS / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_code_and_docs_are_consistent(capsys: pytest.CaptureFixture[str]) -> None:
    assert load("check_consistency").main() == 0, capsys.readouterr().out


@pytest.mark.parametrize(("version", "due"), [("0.4.0", False), ("0.4.9", False), ("0.5.0", True), ("1.0.0", True)])
def test_deprecated_apis_fail_the_checks_once_due(monkeypatch: pytest.MonkeyPatch, version: str, due: bool) -> None:
    check_consistency = load("check_consistency")
    read = check_consistency.read
    cargo = f'[workspace.package]\nversion = "{version}"\n'
    monkeypatch.setattr(check_consistency, "read", lambda path: cargo if path == "Cargo.toml" else read(path))
    monkeypatch.setattr(
        check_consistency,
        "DEPRECATED",
        {
            "Client.model": (dynamoxy.Client, "model", "0.5.0"),
            "Client.gone": (dynamoxy.Client, "gone", "0.5.0"),  # already removed: never reported
        },
    )
    problems = list(check_consistency.deprecations_removed_on_schedule())
    assert len(problems) == int(due)
    if due:
        assert "Client.model is deprecated and due for removal in 0.5.0" in problems[0]
    assert check_consistency.version_tuple("0.5.0-rc.1+build.7") == (0, 5, 0)


@pytest.mark.parametrize(
    ("edit", "problem"),
    [
        (
            lambda init: init.replace("from dynamoxy import errors as errors\n", ""),
            "must import `from dynamoxy import errors as errors`",
        ),
        (
            lambda init: init + "\n\ndef __getattr__(name: str) -> object:\n    raise AttributeError(name)\n",
            "must define __getattr__ under `if not TYPE_CHECKING:`",
        ),
    ],
)
def test_submodules_the_type_checkers_cannot_see_fail_the_checks(
    monkeypatch: pytest.MonkeyPatch, edit: Callable[[str], str], problem: str
) -> None:
    check_consistency = load("check_consistency")
    read = check_consistency.read
    init = edit(read("python/dynamoxy/__init__.py"))
    assert init != read("python/dynamoxy/__init__.py")
    monkeypatch.setattr(check_consistency, "read", lambda path: init if path.endswith("__init__.py") else read(path))
    assert [problem in found for found in check_consistency.submodules_typed()] == [True]


@pytest.mark.parametrize(
    ("check", "path", "edit", "problem"),
    [
        (
            "configuration_reference",
            "docs/reference/configuration.md",
            ("| `timeout` | `10.0` |", "| `timeout` | `5.0` |"),
            "gives `5.0` as the default of `timeout`, the code 10.0",
        ),
        (
            "configuration_reference",
            "docs/reference/configuration.md",
            ("| `budget` | `500` |", "| `budget` | five hundred |"),
            "gives five hundred as the default of `budget`, the code 500",
        ),
        (
            "error_reference",
            "docs/reference/errors.md",
            ("| `ThrottlingError` | yes |", "| `ThrottlingError` | no |"),
            "says 'no' of `ThrottlingError`, whose .retryable is True",
        ),
    ],
)
def test_reference_tables_that_contradict_the_code_fail_the_checks(
    monkeypatch: pytest.MonkeyPatch, check: str, path: str, edit: tuple[str, str], problem: str
) -> None:
    check_consistency = load("check_consistency")
    read = check_consistency.read
    text = read(path)
    assert edit[0] in text
    monkeypatch.setattr(check_consistency, "read", lambda name: text.replace(*edit) if name == path else read(name))
    (found,) = getattr(check_consistency, check)()
    assert problem in found


def test_generated_reference_is_current() -> None:
    generate_reference = load("generate_reference")
    assert generate_reference.EVENTS.read_text(encoding="utf-8") == generate_reference.render_events()


@pytest.mark.parametrize(
    ("current", "requested", "expected"),
    [
        ("0.4.2", "patch", "0.4.3"),
        ("0.4.2", "minor", "0.5.0"),
        ("0.4.2", "major", "0.5.0"),
        ("1.2.3", "major", "2.0.0"),
        ("0.1.0", "1.0.0", "1.0.0"),
    ],
)
def test_next_version(current: str, requested: str, expected: str) -> None:
    assert load("release").next_version(current, requested) == expected


def test_invalid_versions_are_refused() -> None:
    with pytest.raises(SystemExit, match="invalid version"):
        load("release").next_version("0.1.0", "huge")


def test_changelog_update_moves_unreleased_notes(tmp_path: Path) -> None:
    release = load("release")
    changelog = tmp_path / "CHANGELOG.md"
    changelog.write_text("# Changelog\n\n## [Unreleased]\n\nHand-written note.\n\n## [0.1.0] - 2026-01-01\n\nOld.\n")
    release.update_changelog(
        "0.2.0", generated="## [0.2.0] - 2026-02-02\n\n### Features\n\n- New thing", path=changelog
    )
    text = changelog.read_text()
    assert "## [Unreleased]\n\n## [0.2.0] - 2026-02-02\n\nHand-written note.\n\n### Features" in text
    assert load("release_notes").section(text, "0.2.0") == "Hand-written note.\n\n### Features\n\n- New thing"


def test_first_release_dates_the_placeholder(tmp_path: Path) -> None:
    release = load("release")
    changelog = tmp_path / "CHANGELOG.md"
    changelog.write_text("# Changelog\n\n## [Unreleased]\n\n## [0.1.0] - Unreleased\n\nFirst release.\n")
    release.update_changelog("0.1.0", path=changelog, today=datetime.date(2026, 10, 13))
    text = changelog.read_text()
    assert "## [0.1.0] - 2026-10-13\n" in text
    assert load("release_notes").section(text, "0.1.0") == "First release."


def release_artifacts(root: Path, version: str) -> Path:
    """The artifacts of the build jobs, as they are downloaded."""
    for artifact, name in load("release_files").expected(version).items():
        (root / artifact).mkdir(parents=True)
        if name.endswith(".whl"):
            with zipfile.ZipFile(root / artifact / name, "w") as wheel:
                wheel.writestr("dynamoxy/__init__.py", "")
        else:
            tarfile.open(root / artifact / name, "w:gz").close()
    return root


def test_a_release_has_exactly_the_files_of_its_build_jobs(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    release_files = load("release_files")
    artifacts = release_artifacts(tmp_path / "artifacts", "0.10.0")
    dist = tmp_path / "dist"
    assert release_files.main(["0.10.0", str(artifacts), str(dist)]) == 0
    assert {path.name for path in dist.iterdir()} == {  # those of 0.10.0 on PyPI
        "dynamoxy-0.10.0-cp312-abi3-macosx_11_0_arm64.whl",
        "dynamoxy-0.10.0-cp312-abi3-macosx_11_0_x86_64.whl",
        "dynamoxy-0.10.0-cp312-abi3-manylinux2014_aarch64.manylinux_2_17_aarch64.whl",
        "dynamoxy-0.10.0-cp312-abi3-manylinux2014_x86_64.manylinux_2_17_x86_64.whl",
        "dynamoxy-0.10.0-cp312-abi3-musllinux_1_2_aarch64.whl",
        "dynamoxy-0.10.0-cp312-abi3-musllinux_1_2_x86_64.whl",
        "dynamoxy-0.10.0-cp312-abi3-win_amd64.whl",
        "dynamoxy-0.10.0-cp312-abi3-win_arm64.whl",
        "dynamoxy-0.10.0.tar.gz",
    }
    shutil.copytree(dist, artifacts / release_files.CHECKED)  # the job runs again
    shutil.rmtree(artifacts / "wheel-aarch64-pc-windows-msvc")  # best effort
    assert release_files.main(["0.10.0", str(artifacts), str(tmp_path / "without")]) == 0
    assert "::warning::wheel-aarch64-pc-windows-msvc is missing" in capsys.readouterr().out
    assert len(list((tmp_path / "without").iterdir())) == 8


def test_a_release_with_other_files_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    release_files = load("release_files")
    artifacts = release_artifacts(tmp_path / "artifacts", "0.10.0")
    linux = artifacts / "wheel-x86_64-unknown-linux-gnu"
    (linux / "dynamoxy-0.10.1-py3-none-any.whl").write_bytes(b"")
    (artifacts / "wheel-extra").mkdir()
    (artifacts / "sdist" / "dynamoxy-0.10.0.tar.gz").write_bytes(b"no archive")
    shutil.rmtree(artifacts / "wheel-aarch64-apple-darwin")
    windows = artifacts / "wheel-x86_64-pc-windows-msvc"
    next(windows.iterdir()).rename(windows / "dynamoxy-0.9.0-cp312-abi3-win_amd64.whl")
    assert release_files.main(["0.10.0", str(artifacts), str(tmp_path / "dist")]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "::error::unexpected artifact wheel-extra",
        "::error::unexpected file wheel-x86_64-unknown-linux-gnu/dynamoxy-0.10.1-py3-none-any.whl",
        "::error::no artifact wheel-aarch64-apple-darwin",
        "::error::unexpected file wheel-x86_64-pc-windows-msvc/dynamoxy-0.9.0-cp312-abi3-win_amd64.whl",
        "::error::wheel-x86_64-pc-windows-msvc lacks dynamoxy-0.10.0-cp312-abi3-win_amd64.whl",
        "::error::sdist/dynamoxy-0.10.0.tar.gz is no archive",
    ]
    assert not (tmp_path / "dist").exists()


def test_the_release_workflow_builds_the_files_expected_with_pinned_tools() -> None:
    workflow = (SCRIPTS.parent / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    built = set(re.findall(r"\b(?:x86_64|aarch64)-(?:unknown-linux|apple|pc-windows)-[a-z]+\b", workflow))
    assert {f"wheel-{target}" for target in built} == set(load("release_files").WHEELS)
    assert re.search(r'^  RUSTUP_TOOLCHAIN: "1\.[0-9]+\.[0-9]+"$', workflow, re.MULTILINE)
    assert workflow.count("dtolnay/rust-toolchain@") == workflow.count("toolchain: ${{ env.RUSTUP_TOOLCHAIN }}")
    assert workflow.count("astral-sh/setup-uv@") == workflow.count("require-checksums: true")
    assert "uvx" not in workflow
    # A job that is run again replaces what it uploaded before.
    assert f"name: {load('release_files').CHECKED}\n" in workflow
    for artifact in ("sdist", load("release_files").CHECKED):
        assert re.search(rf"name: {artifact}\n(?: {{10}}.*\n)*? {{10}}overwrite: true", workflow)
    # No job may both sign and write, and those that do either run nothing that was built.
    for job in re.split(r"^  (?=[a-z-]+:$)", workflow.partition("\njobs:\n")[2], flags=re.MULTILINE):
        assert not ("id-token: write" in job and "contents: write" in job)


def test_cargo_bump(tmp_path: Path) -> None:
    release = load("release")
    cargo = tmp_path / "Cargo.toml"
    cargo.write_text((SCRIPTS.parent / "Cargo.toml").read_text(encoding="utf-8"))
    version = release.current_version()
    release.bump_cargo(version, "9.8.7", path=cargo, update_lock=False)
    text = cargo.read_text()
    assert 'version = "9.8.7"' in text
    assert 'dynamoxy-core = { path = "crates/dynamoxy-core", version = "9.8.7" }' in text


def test_cargo_bump_updates_the_lock_file_of_the_fuzz_crate_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    release = load("release")
    cargo = tmp_path / "Cargo.toml"
    cargo.write_text((SCRIPTS.parent / "Cargo.toml").read_text(encoding="utf-8"))
    commands: list[list[str]] = []
    monkeypatch.setattr(release.subprocess, "run", lambda command, **options: commands.append(command))
    release.bump_cargo(release.current_version(), "9.8.7", path=cargo)
    manifests = [Path(command[-1]).relative_to(SCRIPTS.parent).as_posix() for command in commands]
    assert manifests == ["Cargo.toml", "fuzz/Cargo.toml"]


def test_a_lock_file_that_a_version_bump_left_behind_fails_the_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    check_consistency = load("check_consistency")
    read = check_consistency.read
    bumped = '[workspace.package]\nversion = "9.8.7"\n'
    monkeypatch.setattr(check_consistency, "read", lambda path: bumped if path == "Cargo.toml" else read(path))
    problems = list(check_consistency.lock_files_have_the_version())
    assert [problem.split(" has ")[0] for problem in problems] == ["Cargo.lock", "fuzz/Cargo.lock"]


def test_release_notes_of_the_current_version() -> None:
    release = load("release")
    result = subprocess.run(
        [sys.executable, str(SCRIPTS / "release_notes.py"), f"v{release.current_version()}"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip()


def test_smoke_test_passes() -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "smoke_test.py")], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    assert "OK on" in result.stdout


def benchmark(*arguments: str) -> str:
    """Runs scripts/benchmark.py with tiny parameters and returns its output."""
    result = subprocess.run(
        [sys.executable, str(SCRIPTS / "benchmark.py"), *arguments, "--rounds", "1"],
        capture_output=True,
        encoding="utf-8",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_benchmark_on_the_memory_backend() -> None:
    output = benchmark("memory", "--seconds", "0.001")
    assert "In memory: a get() " in output
    assert f"Measured with dynamoxy {dynamoxy.__version__}" in output  # the README's line goes with its numbers


@pytest.mark.e2e
def test_benchmark_against_the_emulator(emulator_endpoint: str) -> None:
    options = ("--endpoint", emulator_endpoint, "--calls", "2", "--query-calls", "1", "--runs", "1")
    assert "| `GetItem`, one item | " in benchmark("emulator", *options)
    assert "Cold start, from the first import to the first item: dynamoxy " in benchmark("cold-start", *options)


def test_probe_backends_runs_on_the_memory_backend(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # By its own name, which probe_aws.py imports too: a model's table is registered once per process.
    monkeypatch.syspath_prepend(SCRIPTS)
    probe = importlib.import_module("probe_backends")
    out = tmp_path / "probe-memory.json"
    assert probe.main(["run", "--target", "memory", "--only", "versions", "index_reads", "--out", str(out)]) == 0
    facts = json.loads(out.read_text())["facts"]
    assert facts["versions"]["save_after_put"]["error"] == "VersionConflictError"
    assert facts["index_reads"]["lsi_scan_filter_ALL_ATTRIBUTES"] == {"ok": 1}
    assert "dynamoxy-probe-" not in out.read_text(), "the run's table prefix is left out"
    assert probe.main(["compare", str(out), str(out)]) == 0
    assert "no differences" in capsys.readouterr().out
    assert '"dynamodb:ListTables"' in json.dumps(probe.iam_policy("123456789012"))


def test_the_probe_asks_every_open_question_of_the_parity_documentation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.syspath_prepend(SCRIPTS)
    probe = importlib.import_module("probe_backends")
    text = (SCRIPTS.parent / "docs/parity/README.md").read_text(encoding="utf-8")
    questions = text.partition("### Open questions\n")[2].partition("\n### ")[0]
    bullets = questions.split("\n- ")[1:]
    asked = [re.findall(rf"`((?:{'|'.join(probe.SCENARIOS)})\.[\w*]+)`", bullet) for bullet in bullets]
    assert bullets, "remove this test when no question is open"
    assert all(asked), "each open question names the facts that answer it"
    patterns = {pattern for names in asked for pattern in names}
    out = tmp_path / "probe-memory.json"
    scenarios = sorted({pattern.partition(".")[0] for pattern in patterns})
    assert probe.main(["run", "--target", "memory", "--only", *scenarios, "--out", str(out)]) == 0
    facts = {f"{name}.{fact}" for name, held in json.loads(out.read_text())["facts"].items() for fact in held}
    assert not [fact for fact in facts if fact.endswith("scenario_failed")]
    for pattern in patterns:
        assert fnmatch.filter(facts, pattern), f"no fact answers {pattern}"
    # The scenarios of open questions alone: each of their facts belongs to one.
    for fact in facts:
        if fact.startswith(("partiql_open.", "restore_backups.")):
            assert any(fnmatch.fnmatch(fact, pattern) for pattern in patterns), f"{fact} is on no list"


def test_the_probe_deletes_the_backups_it_made(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(SCRIPTS)
    probe = importlib.import_module("probe_backends")

    async def check() -> None:
        async with memory_client(logging=None) as client:
            for name in ("dynamoxy-probe-1-a", "dynamoxy-probe-1-b", "others"):
                table = client.table(name)
                await table.create(partition_key=("pk", "S"))
                await table.create_backup("nightly")
            left = client.table("others")
            await probe.delete_tables(client, probe.PREFIX)
            assert sorted(await probe.delete_backups(client, probe.PREFIX)) == [
                "dynamoxy-probe-1-a",
                "dynamoxy-probe-1-b",
            ]
            assert len(await left.backups()) == 1, "a backup of another table is nobody's to delete"
            assert await probe.delete_backups(client, probe.PREFIX) == []

    asyncio.run(check())


def _cliff_commit(message: str, group: str, pr_number: int | None) -> dict[str, object]:
    remote = {
        "username": None,
        "pr_author": None,
        "pr_title": None,
        "pr_number": pr_number,
        "pr_numbers": [pr_number] if pr_number else [],
        "pr_labels": [],
        "is_first_time": False,
    }
    no_remote = {**remote, "pr_number": None, "pr_numbers": []}
    person = {"name": "a", "email": "a@example.com", "timestamp": 0}
    return {
        "id": message,
        "message": message,
        "group": group,
        "scope": None,
        "breaking": False,
        "links": [],
        "conventional": True,
        "merge_commit": False,
        "author": person,
        "committer": person,
        "remote": remote,
        "github": remote,
        **dict.fromkeys(("gitlab", "gitea", "bitbucket", "azure_devops"), no_remote),
    }


@pytest.mark.skipif(shutil.which("uvx") is None, reason="needs uvx to run git-cliff")
def test_changelog_template_lists_each_pull_request_once(tmp_path: Path) -> None:
    # With a GitHub token (as in the "Prepare release" workflow) git-cliff knows each commit's pull
    # request, and the subjects of squash merges end with its number already ("(#42) (#42)").
    context = [
        {
            "version": "v0.3.0",
            "timestamp": 0,
            "commits": [
                _cliff_commit("fix the thing (#5)", "<!-- 1 -->Bug fixes", 5),
                _cliff_commit("add the other thing", "<!-- 0 -->Features", 7),
                _cliff_commit("pushed directly", "<!-- 0 -->Features", None),
            ],
            "submodule_commits": {},
            **{key: {"contributors": []} for key in ("github", "gitlab", "gitea", "bitbucket", "azure_devops")},
        }
    ]
    path = tmp_path / "context.json"
    path.write_text(json.dumps(context))
    git_cliff = ["uvx", load("release").GIT_CLIFF]
    # uvx downloads git-cliff on first use: a network or cache hiccup (parallel workers installing the
    # same tool) skips the test, as CI installs it beforehand; only git-cliff's own failure fails it.
    for attempt in range(3):
        probe = subprocess.run([*git_cliff, "--version"], capture_output=True, text=True)
        if probe.returncode == 0:
            break
        time.sleep(2 * (attempt + 1))
    else:
        pytest.skip(f"uvx could not run git-cliff (exit {probe.returncode}): {probe.stderr.strip()}")
    result = subprocess.run(
        [*git_cliff, "--config", "cliff.toml", "--from-context", str(path), "--strip", "all"],
        cwd=SCRIPTS.parent,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"git-cliff exited with {result.returncode}: {result.stderr}"
    assert result.stdout.strip().partition("\n")[2].strip() == (
        "### Features\n\n- Add the other thing (#7)\n- Pushed directly\n\n### Bug fixes\n\n- Fix the thing (#5)"
    )


@pytest.mark.skipif(not hasattr(os, "getpgid"), reason="the script marks its calls with getpgid(): not on Windows")
def test_every_call_whose_instructions_are_counted_can_be_made(tmp_path: Path) -> None:
    # Without Valgrind, which only counts what the same process does.
    script, output = SCRIPTS / "count_instructions.py", tmp_path / "calls.json"
    subprocess.run([sys.executable, script, "calls", output], check=True, timeout=120)
    made = json.loads(output.read_text())
    assert {"get()", "query() of 100 items", "save()"} <= {name for name, _, _ in made}


def cost(instructions: float, garbage: float = 0.0) -> dict[str, float]:
    return {"instructions": instructions, "garbage": garbage}


def test_a_call_that_costs_more_is_named_with_how_much_and_how_to_accept_it() -> None:
    compare = load("count_instructions").compare
    before = {"get()": cost(100_000), "save()": cost(200_000), "gone()": cost(1)}
    table, problems = compare(before, {"get()": cost(101_900), "save()": cost(100_000), "new()": cost(5)})
    assert problems == []  # within the threshold, less, and nothing to compare with
    assert "| get() | 100,000 | 101,900 | +1.9% |" in table
    assert "| save() | 200,000 | 100,000 | -50.0% |" in table
    assert "| new() | | 5 | new |" in table
    assert "| gone() | 1 | | gone |" in table

    after = {"get()": cost(104_200), "save()": cost(200_000, garbage=33)}
    table, problems = compare(before, after)
    assert "| get() | 100,000 | 104,200 | +4.2% **more** |" in table
    assert [problem.split(" (")[0] for problem in problems] == [
        "get() takes 4.2% more instructions",
        "save() leaves 33 objects to the garbage collector",
    ]
    # What the problems say to write accepts them.
    messages = "\n".join(problem.partition("To accept it: ")[2] for problem in problems)
    assert messages == "Costs-more: get() +5% (why)\nCosts-more: save() leaves 33 objects (why)"
    table, problems = compare(before, after, f"feat: x\n\n{messages}\n\nCo-authored-by: A <a@example.com>")
    assert problems == []
    assert "+4.2% (accepted)" in table


@pytest.mark.parametrize(
    "message",
    [
        "Costs-more: get() +5%",
        "Costs-more: save() +50%",
        "Costs-more: get()",
        "get() +50%",
        "Costs-more: get() leaves 9 objects",
    ],
)
def test_a_cost_is_accepted_for_its_call_and_up_to_its_limit_only(message: str) -> None:
    _, problems = load("count_instructions").compare({"get()": cost(100_000)}, {"get()": cost(106_000)}, message)
    assert len(problems) == 1


def test_the_newest_line_that_accepts_a_cost_counts() -> None:
    compare = load("count_instructions").compare
    before, after = {"get()": cost(100_000)}, {"get()": cost(108_000, garbage=5)}
    raised = "Costs-more: get() +9%\nCosts-more: get() leaves 5 objects"
    first = "Costs-more: get() +5%\nCosts-more: get() leaves 2 objects"
    assert (
        compare(before, after, f"fix: newer\n\n{raised}\n\nfeat: older\n\n{first}")[1] == []
    )  # as git log prints them
    assert len(compare(before, after, f"fix: newer\n\n{first}\n\nfeat: older\n\n{raised}")[1]) == 2


def test_objects_that_a_call_left_before_are_no_problem() -> None:
    compare = load("count_instructions").compare
    assert compare({"tx": cost(100, 33)}, {"tx": cost(100, 33.2)})[1] == []
    assert len(compare({"tx": cost(100, 33)}, {"tx": cost(100, 34)})[1]) == 1


def test_a_call_that_costs_more_by_chance_is_measured_again() -> None:
    counting = load("count_instructions")
    base = Path("base")

    def check(after: list[float], *, garbage: float = 0.0) -> tuple[list[str], list[tuple[str, ...]]]:
        """The problems, and the calls asked for of this version, whose costs of get() are ``after`` in turn."""
        costs, asked = iter(after), []

        def measuring(path: Path, names: tuple[str, ...]) -> dict[str, dict[str, float]]:
            if path == base:
                return {name: cost(100_000) for name in names or ("get()", "save()")}
            asked.append(tuple(names))
            found = {"get()": cost(next(costs), garbage), "save()": cost(100_000)}
            return {name: found[name] for name in names or found}

        return counting.check(base, "", measuring, lambda _: ["get()", "save()"])[1], asked

    assert check([101_000]) == ([], [()])
    assert check([103_000, 100_500]) == ([], [(), ("get()",)])
    problems, asked = check([103_000, 102_500, 102_800])
    assert asked == [(), ("get()",), ("get()",)]
    assert len(problems) == 1
    assert problems[0].startswith("get() takes 2.5% more instructions")
    problems, _ = check([100_000] * 3, garbage=3)
    assert len(problems) == 1
    assert problems[0].startswith("get() leaves 3 objects")


def test_only_the_calls_that_the_base_can_make_are_compared() -> None:
    check, asked = load("count_instructions").check, []

    def measuring(path: Path, names: list[str]) -> dict[str, dict[str, float]]:
        if path != Path("base"):
            return {"get()": cost(150), "new()": cost(5)}
        asked.append(list(names))
        return {name: cost(100) for name in names}

    table, problems = check(Path("base"), "", measuring, lambda _: ["get()"])
    assert asked == [["get()"]] * 3
    assert "| new() | | 5 | new |" in table
    assert len(problems) == 1  # the new call hides nothing of the others

    table, problems = check(Path("base"), "", measuring, lambda _: [])
    assert "nothing was compared" in table
    assert len(problems) == 1
    accepted = problems[0].partition("To accept it: ")[2]
    assert check(Path("base"), f"feat: x\n\n{accepted}", measuring, lambda _: [])[1] == []


def test_a_measurement_that_fails_fails_the_check(monkeypatch: pytest.MonkeyPatch) -> None:
    counting = load("count_instructions")
    monkeypatch.setattr(counting, "run_with", lambda *_: None)  # as when Valgrind crashes
    with pytest.raises(SystemExit, match="could not be measured with base"):
        counting.measured_in(Path("base"), ["get()"])
    assert counting.possible_in(Path("base")) == []
