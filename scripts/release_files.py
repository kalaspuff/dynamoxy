"""Check that the build jobs of release.yml gave exactly the files of a release, and collect them.

``release_files.py 0.10.0 artifacts dist`` compares ``artifacts/`` (a directory for each artifact, as
``actions/download-artifact`` writes them) with the files that each job builds, by their full names, and copies them
to ``dist/`` with nothing else. An artifact or a file that is missing, that has another name or that no job builds
ends the release before anything is attested or published. Only the wheel for Windows on Arm may be missing: its job
is best effort.

A new target of release.yml is added to :data:`WHEELS` too.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tarfile
import zipfile
from pathlib import Path

#: The platform tag of the wheel in each artifact.
WHEELS = {
    "wheel-x86_64-unknown-linux-gnu": "manylinux2014_x86_64.manylinux_2_17_x86_64",
    "wheel-aarch64-unknown-linux-gnu": "manylinux2014_aarch64.manylinux_2_17_aarch64",
    "wheel-x86_64-unknown-linux-musl": "musllinux_1_2_x86_64",
    "wheel-aarch64-unknown-linux-musl": "musllinux_1_2_aarch64",
    "wheel-aarch64-apple-darwin": "macosx_11_0_arm64",
    "wheel-x86_64-apple-darwin": "macosx_11_0_x86_64",
    "wheel-x86_64-pc-windows-msvc": "win_amd64",
    "wheel-aarch64-pc-windows-msvc": "win_arm64",
}
#: The artifact that the check's own job makes of the files: there when the job is run again, and then replaced.
CHECKED = "release-files"
#: Artifacts of jobs that may fail.
BEST_EFFORT = frozenset({"wheel-aarch64-pc-windows-msvc"})


def expected(version: str) -> dict[str, str]:
    """The file of each artifact of a release."""
    files = {artifact: f"dynamoxy-{version}-cp312-abi3-{platform}.whl" for artifact, platform in WHEELS.items()}
    return {**files, "sdist": f"dynamoxy-{version}.tar.gz"}


def problems(version: str, artifacts: Path) -> list[str]:
    """What is wrong with the downloaded ``artifacts`` (empty: nothing)."""
    files = expected(version)
    found: list[str] = []
    present = {path.name: path for path in artifacts.iterdir() if path.name != CHECKED}
    found.extend(f"unexpected artifact {name}" for name in sorted(present.keys() - files.keys()))
    for artifact, name in files.items():
        directory = present.get(artifact)
        if directory is None:
            if artifact not in BEST_EFFORT:
                found.append(f"no artifact {artifact}")
            continue
        entries = sorted(directory.rglob("*")) if directory.is_dir() and not directory.is_symlink() else [directory]
        others = [entry.relative_to(artifacts).as_posix() for entry in entries if entry != directory / name]
        found.extend(f"unexpected file {other}" for other in others)
        file = directory / name
        if not file.is_file() or file.is_symlink():
            found.append(f"{artifact} lacks {name}")
        elif not (tarfile.is_tarfile(file) if name.endswith(".tar.gz") else zipfile.is_zipfile(file)):
            found.append(f"{artifact}/{name} is no archive")
    return found


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    parser.add_argument("version")
    parser.add_argument("artifacts", type=Path)
    parser.add_argument("dist", type=Path, help="created: the files of the release alone")
    options = parser.parse_args(arguments)
    found = problems(options.version, options.artifacts)
    for problem in found:
        print(f"::error::{problem}")
    if found:
        return 1
    options.dist.mkdir()  # fails if it exists: nothing but the files checked goes in
    for artifact, name in expected(options.version).items():
        if (options.artifacts / artifact).is_dir():
            shutil.copyfile(options.artifacts / artifact / name, options.dist / name)
            print(name)
        else:
            print(f"::warning::{artifact} is missing: its job is best effort")
    return 0


if __name__ == "__main__":
    sys.exit(main())
