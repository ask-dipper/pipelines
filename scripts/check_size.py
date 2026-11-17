"""Hold code size to today's: each file's excess over the size limits only goes down.

The limits: a function's cyclomatic complexity is at most 10 (Ruff C901), a
function takes at most 4 parameters (Ruff PLR0913), and a file has at most 400
lines that are neither blank nor comments. A file's excess is how far it goes
over: the complexity above 10 summed over its functions, the parameters above 4
summed over its functions, and its lines above 400.

`size-limits.json` holds each file's allowed excess for each limit. New code
stays within the limits, a file may not exceed its allowance, and an allowance a
file no longer needs must be lowered with `--tighten`, which never raises one.
Split code by responsibility rather than raising an allowance.

`scripts/check-size.sh` runs the pinned Ruff for the function limits and passes
its JSON report on standard input.
"""

import json
import re
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import cast

from check_suppressions import compare, tracked_files
from check_suppressions import tighten as tighten_one

ALLOWANCES = Path("size-limits.json")
TIGHTEN_COMMAND = "sh scripts/check-size.sh --tighten"
MAX_LINES = 400
RULES = {"C901": "complexity", "PLR0913": "parameters"}
NOUNS = {
    "complexity": "excess complexity point",
    "parameters": "excess parameter",
    "lines": "excess line",
}
# Ruff reports the measured value and the limit, as in "(13 > 10)".
MEASURED = re.compile(r"\((\d+) > (\d+)\)")

Excess = dict[str, dict[str, int]]


def _field(item: Mapping[object, object], key: str) -> str:
    value = item.get(key)
    if not isinstance(value, str):
        raise ValueError(f"Ruff finding without a {key}: {item}")
    return value


def ruff_excess(report: object, root: Path, tracked: set[str]) -> Excess:
    """Each tracked file's summed excess per function limit, from Ruff's JSON."""
    if not isinstance(report, list):
        raise ValueError("The Ruff report must be a JSON list of findings")
    measured: Excess = {limit: {} for limit in RULES.values()}
    for item in cast(list[object], report):
        if not isinstance(item, dict):
            raise ValueError(f"Ruff finding is not an object: {item}")
        found = cast(dict[object, object], item)
        limit = RULES.get(_field(found, "code"))
        path = Path(_field(found, "filename")).relative_to(root).as_posix()
        if limit is None or path not in tracked:
            continue
        match = MEASURED.search(_field(found, "message"))
        if match is None:
            raise ValueError(f"No measured value in Ruff finding: {found}")
        over = int(match.group(1)) - int(match.group(2))
        measured[limit][path] = measured[limit].get(path, 0) + over
    return measured


def code_lines(source: str) -> int:
    """How many lines are neither blank nor only a comment."""
    return sum(
        1
        for line in source.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    )


def excess(functions: Excess, sources: Mapping[str, str]) -> Excess:
    """Add each file's lines over the file limit to the function excess."""
    lines = {path: code_lines(source) - MAX_LINES for path, source in sources.items()}
    return {**functions, "lines": {path: n for path, n in lines.items() if n > 0}}


def problems(current: Excess, allowances: Excess) -> list[str]:
    """Every file whose excess differs from its allowance, for every limit."""
    return [
        problem
        for limit, noun in NOUNS.items()
        for problem in compare(
            current[limit],
            allowances[limit],
            f"{ALLOWANCES} ({limit})",
            noun=noun,
            tighten_command=TIGHTEN_COMMAND,
        )
    ]


def tighten(current: Excess, allowances: Excess) -> Excess:
    """Lower each allowance to the current excess; never raise or add one."""
    return {limit: tighten_one(current[limit], allowances[limit]) for limit in NOUNS}


def _counts(limit: str, value: object) -> dict[str, int]:
    if not isinstance(value, dict):
        raise ValueError(f"{ALLOWANCES}: {limit} must map file paths to counts")
    counts: dict[str, int] = {}
    for file, count in cast(dict[object, object], value).items():
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            raise ValueError(
                f"{ALLOWANCES}: {limit} {file} needs a whole number above 0"
            )
        counts[str(file)] = count
    return counts


def read_limits(path: Path) -> Excess:
    """Parse the allowance file: one object of file counts per limit."""
    parsed = cast(object, json.loads(path.read_text(encoding="utf-8")))
    if not isinstance(parsed, dict):
        raise ValueError(f"{path} must hold an object of limits")
    limits = cast(dict[object, object], parsed)
    if set(limits) != set(NOUNS):
        raise ValueError(f"{path} must list exactly these limits: {', '.join(NOUNS)}")
    return {limit: _counts(limit, limits[limit]) for limit in NOUNS}


def write_limits(path: Path, allowances: Excess) -> None:
    _ = path.write_text(json.dumps(allowances, indent=2) + "\n", encoding="utf-8")


def measure(report: object) -> Excess:
    """The repository's current excess, from Ruff's report and the tracked files."""
    tracked = tracked_files("*.py")
    sources = {path: Path(path).read_text(encoding="utf-8") for path in tracked}
    return excess(ruff_excess(report, Path.cwd(), set(tracked)), sources)


def main(arguments: list[str]) -> int:
    if arguments not in ([], ["--tighten"]):
        print(f"Usage: {TIGHTEN_COMMAND.removesuffix(' --tighten')} [--tighten]")
        return 2
    current = measure(cast(object, json.load(sys.stdin)))
    allowances = read_limits(ALLOWANCES)
    if arguments:
        write_limits(ALLOWANCES, tighten(current, allowances))
        return 0
    found = problems(current, allowances)
    for problem in found:
        print(problem, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
