"""Fail when a commit would add a data file or a large file.

Run by the commit hook (.githooks/pre-commit). A DuckDB file or an export
committed while debugging a load would put client data in history for good.
Small, made-up test data may use data formats in a package's tests/fixtures/.
"""

import math
import re
import subprocess
import sys
from typing import NamedTuple

DATA = re.compile(
    r"\.(?:parquet|duckdb|wal|db|sqlite3?|csv|tsv|xlsx?|arrow|feather|avro|orc)$",
    re.IGNORECASE,
)
# The only committed data today: dbt seed fixtures of the transformations tests.
FIXTURES = re.compile(r"^packages/[^/]+/tests/fixtures/")
LOCKFILES = {"uv.lock"}
MAX_BYTES = 500 * 1024


class Staged(NamedTuple):
    path: str
    size: int


def staged_problems(files: list[Staged]) -> list[str]:
    """Describe every staged file that may not be committed."""
    found: list[str] = []
    for path, size in files:
        if DATA.search(path) and not FIXTURES.match(path):
            found.append(
                f"{path} is a data file. Keep data out of git; small made-up "
                "test data goes in a package's tests/fixtures/."
            )
        if size > MAX_BYTES and path.rsplit("/", 1)[-1] not in LOCKFILES:
            kilobytes = math.ceil(size / 1024)
            found.append(f"{path} is {kilobytes} KB. The limit is 500 KB.")
    return found


def git(*arguments: str) -> str:
    return subprocess.run(
        ["git", *arguments], check=True, capture_output=True, text=True
    ).stdout


def staged_files() -> list[Staged]:
    """Files of this folder added, copied, modified or renamed in the index, with
    blob sizes."""
    listed = git(
        *("diff", "--cached", "--relative"),
        *("--name-only", "--diff-filter=ACMR", "-z"),
    )
    return [
        Staged(path, int(git("cat-file", "-s", f":./{path}")))
        for path in listed.split("\0")
        if path
    ]


def main() -> int:
    found = staged_problems(staged_files())
    for problem in found:
        print(f"staged files: {problem}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
