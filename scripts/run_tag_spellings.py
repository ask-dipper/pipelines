"""Fail when code spells a run tag outside `run_tags.py`.

Dagster's run coordinator and tools such as Dipper read run tags, so each tag
has one spelling in `packages/client-config/.../run_tags.py` and code imports
it. A second spelling drifts silently: rename the tag there and the copy keeps
the old name, so a limit or a reader stops matching with every check green
(issues 244 and 446).

A tag is a string such as `analytics/run-lane`. The check reads the Python in
`packages/*/src` and `deploy/dagster` and reports a tag spelled where code
names or looks one up: a constant's value, a mapping key, a subscript, or the
key of a `.get(...)`. A tag only mentioned elsewhere, such as an API path
passed as an argument, is not reported. Tests spell tags on purpose, to pin
what users rely on, so they are not read.
"""

import ast
import re
import subprocess
import sys
from collections.abc import Iterable, Iterator
from pathlib import PurePosixPath

HOME = "packages/client-config/src/analytics_client_config/run_tags.py"
SCANNED = ("packages/*/src/**/*.py", "deploy/dagster/*.py")
TAG = re.compile(r"(?:analytics|dipper)/[a-z0-9][a-z0-9_-]*")


def _tag(node: ast.expr | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value if TAG.fullmatch(node.value) else None
    return None


def _spelled(tree: ast.AST) -> Iterator[tuple[int, str]]:
    """Each tag the code names or looks up, with its line."""
    for node in ast.walk(tree):
        candidates: list[ast.expr | None] = []
        if isinstance(node, ast.Assign | ast.AnnAssign):
            candidates = [node.value]
        elif isinstance(node, ast.Dict):
            candidates = list(node.keys)
        elif isinstance(node, ast.Subscript):
            candidates = [node.slice]
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
            and node.args
        ):
            candidates = [node.args[0]]
        for candidate in candidates:
            if candidate is not None and (found := _tag(candidate)):
                yield candidate.lineno, found


def findings(files: Iterable[tuple[str, str]]) -> list[str]:
    """`path:line: tag` for each tag spelled outside its home."""
    found: list[str] = []
    for path, text in files:
        if path == HOME:
            continue
        for line, tag in _spelled(ast.parse(text, path)):
            found.append(f"{path}:{line}: {tag}")
    return found


def scanned_files() -> Iterator[tuple[str, str]]:
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--", *SCANNED],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    for path in sorted(name for name in listed.split("\0") if name):
        if PurePosixPath(path).suffix == ".py":
            with open(path, encoding="utf-8") as handle:
                yield path, handle.read()


def main() -> int:
    found = findings(scanned_files())
    for location in found:
        print(
            f"{location} spells a run tag outside run_tags.py. Name it in "
            f"{HOME} and import it from there.",
            file=sys.stderr,
        )
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
