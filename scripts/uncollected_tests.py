"""Fail when a tracked file is named like a test but no test run collects it.

A `test_*.py` outside its package's pytest `testpaths`, or one in `scripts/`
that `validate-scripts.sh` does not discover, never runs, so it never fails.
Each `packages/*/pyproject.toml` with pytest settings is one test run: its
`testpaths` (or the whole package without them) and `python_files`, skipping
pytest's default `norecursedirs`. `scripts/test_*.py` run through unittest
discovery, which does not descend into folders.
"""

import fnmatch
import re
import subprocess
import sys
import tomllib
from pathlib import Path, PurePosixPath
from typing import NamedTuple, cast

TEST_NAMED = re.compile(r"(?:^|/)(?:test_[^/]*|[^/]*_test)\.py$")
DEFAULT_FILES = ("test_*.py", "*_test.py")
# pytest's default norecursedirs.
SKIPPED_FOLDERS = (
    "*.egg",
    ".*",
    "_darcs",
    "build",
    "CVS",
    "dist",
    "node_modules",
    "venv",
    "{arch}",
)


class Suite(NamedTuple):
    """The folders one test run collects from, and the file names it collects."""

    roots: tuple[str, ...]
    patterns: tuple[str, ...]
    recursive: bool = True


# validate-scripts.sh: python3 -m unittest discover -s scripts -p 'test_*.py'
SCRIPTS = Suite(("scripts/",), ("test_*.py",), recursive=False)


def _strings(value: object) -> tuple[str, ...] | None:
    if isinstance(value, str):
        return tuple(value.split())
    if isinstance(value, list):
        return tuple(str(item) for item in cast(list[object], value))
    return None


def _table(value: object, key: str) -> dict[str, object] | None:
    """The TOML table at ``key`` of ``value``, if there is one."""
    if not isinstance(value, dict):
        return None
    found = cast(dict[str, object], value).get(key)
    return cast(dict[str, object], found) if isinstance(found, dict) else None


def package_suite(directory: str, pyproject: str) -> Suite | None:
    """The pytest run of one package, or None when it has no pytest settings."""
    document = cast(object, tomllib.loads(pyproject))
    settings = _table(_table(_table(document, "tool"), "pytest"), "ini_options")
    if settings is None:
        return None
    paths = _strings(settings.get("testpaths")) or ("",)
    roots = tuple(str(PurePosixPath(directory, path)) + "/" for path in paths)
    return Suite(roots, _strings(settings.get("python_files")) or DEFAULT_FILES)


def _collects(suite: Suite, file: str) -> bool:
    for root in suite.roots:
        if not file.startswith(root):
            continue
        *folders, name = file.removeprefix(root).split("/")
        if folders and not suite.recursive:
            continue
        skipped = any(
            fnmatch.fnmatchcase(folder, pattern)
            for folder in folders
            for pattern in SKIPPED_FOLDERS
        )
        if not skipped and any(fnmatch.fnmatchcase(name, p) for p in suite.patterns):
            return True
    return False


def uncollected(files: list[str], suites: tuple[Suite, ...]) -> list[str]:
    """Describe each test-named file that no suite collects."""
    return [
        f"{file} is named like a test, but no test run collects it."
        for file in files
        if TEST_NAMED.search(file) and not any(_collects(s, file) for s in suites)
    ]


def tracked_files() -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z"], check=True, capture_output=True, text=True
    ).stdout
    return sorted(name for name in listed.split("\0") if name)


def main() -> int:
    files = tracked_files()
    suites = [SCRIPTS]
    for file in files:
        if re.fullmatch(r"packages/[^/]+/pyproject\.toml", file):
            text = Path(file).read_text(encoding="utf-8")
            suite = package_suite(str(PurePosixPath(file).parent), text)
            if suite is not None:
                suites.append(suite)
    found = uncollected(files, tuple(suites))
    for problem in found:
        print(problem, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
