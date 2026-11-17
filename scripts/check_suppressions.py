"""Check lint, type and test suppressions: each has a reason, and they only go down.

Reasons: every `# pyright: ignore[...]`, `# type: ignore[...]` and `# noqa: CODE`
comment in a tracked Python file needs explanatory text after the bracket or the
codes, for example `# pyright: ignore[reportAny]  # dlt returns Any here`. A
blanket suppression with no rule fails too.

Ratchet: `suppressions.json` lists how many suppressions each tracked file may
have. The Python count covers `noqa`, `type: ignore`, `pyright: ignore`,
`fmt: off|skip` comments and `pytest.mark.skip|skipif|xfail`, `pytest.skip(`
and `pytest.xfail(` in code; the SQL count covers SQLFluff `-- noqa`. A file may
not exceed its allowance, and an allowance it no longer needs must be lowered
with `--tighten`, which never raises one.

Only real comments and code count, so a string that contains a pragma is not
checked or counted. With file arguments, only those files' reasons are checked.
"""

import io
import json
import re
import subprocess
import sys
import tokenize
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import cast

# Each pattern captures the text after the pragma, which is the reason.
BRACKETED = (
    ("pyright: ignore", re.compile(r"#\s*pyright:\s*ignore\b(\[[^\]]*\])?(.*)$")),
    ("type: ignore", re.compile(r"#\s*type:\s*ignore\b(\[[^\]]*\])?(.*)$")),
)
NOQA = re.compile(r"#\s*noqa\b(?::\s*([A-Z]+\d+(?:\s*,\s*[A-Z]+\d+)*))?(.*)$")
MINIMUM_WORDS = 2

ALLOWANCES = Path("suppressions.json")
COUNTED_COMMENT = re.compile(
    r"#\s*(?:noqa\b|(?:type|pyright):\s*ignore\b|fmt:\s*(?:off|skip)\b)"
)
# Matched on code tokens joined by spaces, so strings and comments never match.
COUNTED_CODE = re.compile(
    r"(?<!\. )\bpytest \. (?:mark \. (?:skipif|skip|xfail)\b|(?:skip|xfail) \()"
)
COUNTED_SQL = re.compile(r"--\s*noqa\b")
CODE_TOKENS = {tokenize.NAME, tokenize.OP}


def has_reason(text: str) -> bool:
    """Whether the text after a pragma explains it in at least two words."""
    reason = re.sub(r"^[\s#:;,.\-]+", "", text)
    return len(reason.split()) >= MINIMUM_WORDS


def comment_problems(comment: str) -> list[str]:
    """What is wrong with the suppressions in one comment, if anything."""
    found: list[str] = []
    for name, pattern in BRACKETED:
        match = pattern.search(comment)
        if match is None:
            continue
        if match.group(1) is None:
            found.append(f"`# {name}` must name the rule in brackets")
        elif not has_reason(match.group(2)):
            found.append(f"`# {name}{match.group(1)}` needs a reason after it")
    match = NOQA.search(comment)
    if match is not None:
        if match.group(1) is None:
            found.append("`# noqa` must name the rule codes")
        elif not has_reason(match.group(2)):
            found.append(f"`# noqa: {match.group(1)}` needs a reason after it")
    return found


def _tokens(source: str) -> Iterator[tokenize.TokenInfo]:
    return tokenize.generate_tokens(io.StringIO(source).readline)


def problems(path: str, source: str) -> list[str]:
    """Every suppression in the source that lacks a rule or a reason."""
    found: list[str] = []
    try:
        for token in _tokens(source):
            if token.type == tokenize.COMMENT:
                found.extend(
                    f"{path}:{token.start[0]}: {problem}"
                    for problem in comment_problems(token.string)
                )
    except (tokenize.TokenError, SyntaxError) as error:
        found.append(f"{path}: cannot read comments: {error}")
    return found


def count_python(source: str) -> int:
    """How many suppressions one Python file's comments and code contain."""
    comments = 0
    code: list[str] = []
    for token in _tokens(source):
        if token.type == tokenize.COMMENT:
            comments += len(COUNTED_COMMENT.findall(token.string))
        elif token.type in CODE_TOKENS:
            code.append(token.string)
    return comments + len(COUNTED_CODE.findall(" ".join(code)))


def count_sql(source: str) -> int:
    """How many SQLFluff `-- noqa` comments one SQL file contains."""
    return len(COUNTED_SQL.findall(source))


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def compare(
    counts: Mapping[str, int],
    allowances: Mapping[str, int],
    name: str,
    *,
    noun: str = "suppression",
    tighten_command: str = "python3 scripts/check_suppressions.py --tighten",
) -> list[str]:
    """Describe every file whose count of ``noun`` differs from its allowance.

    ``name`` is the allowance file and ``tighten_command`` lowers its numbers.
    """
    found: list[str] = []
    for path in sorted({*counts, *allowances}):
        count = counts.get(path, 0)
        allowed = allowances.get(path, 0)
        if count > allowed:
            found.append(
                f"{path} has {_plural(count, noun)}, but {name} allows "
                f"{allowed}. Fix the code instead; raising an allowance needs review."
            )
        elif count < allowed:
            found.append(
                f"{path} now has {count} of its {allowed} allowed in {name}. "
                f"Run `{tighten_command}`."
            )
    return found


def tighten(counts: Mapping[str, int], allowances: Mapping[str, int]) -> dict[str, int]:
    """Lower each allowance to the current count; never raise or add one."""
    lowered = {
        path: min(allowed, counts.get(path, 0)) for path, allowed in allowances.items()
    }
    return {path: allowed for path, allowed in sorted(lowered.items()) if allowed > 0}


def read_allowances(path: Path) -> dict[str, int]:
    """Parse an allowance file: an object of file paths and whole numbers above 0."""
    parsed = cast(object, json.loads(path.read_text(encoding="utf-8")))
    if not isinstance(parsed, dict):
        raise ValueError(f"{path} must hold an object of file paths and counts")
    allowances: dict[str, int] = {}
    for file, count in cast(dict[object, object], parsed).items():
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            raise ValueError(f"{path}: {file} needs a whole number above 0")
        allowances[str(file)] = count
    return allowances


def write_allowances(path: Path, allowances: Mapping[str, int]) -> None:
    _ = path.write_text(json.dumps(allowances, indent=2) + "\n", encoding="utf-8")


def tracked_files(*patterns: str) -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z", *patterns],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return sorted(name for name in listed.split("\0") if name)


def _read(name: str) -> str:
    with open(name, encoding="utf-8") as handle:
        return handle.read()


def suppression_counts(python: list[str], sql: list[str]) -> dict[str, int]:
    """Each file's suppression count, leaving out files with none."""
    counts: dict[str, int] = {}
    for name in python:
        try:
            counts[name] = count_python(_read(name))
        except (tokenize.TokenError, SyntaxError):
            continue  # The reason check already reports an unreadable file.
    for name in sql:
        counts[name] = count_sql(_read(name))
    return {name: count for name, count in counts.items() if count}


def main(arguments: list[str]) -> int:
    tightening = arguments == ["--tighten"]
    explicit = [] if tightening else arguments
    python = explicit or tracked_files("*.py")
    found = [problem for name in python for problem in problems(name, _read(name))]
    if not explicit:
        counts = suppression_counts(python, tracked_files("*.sql"))
        allowances = read_allowances(ALLOWANCES)
        if tightening:
            write_allowances(ALLOWANCES, tighten(counts, allowances))
        else:
            found.extend(compare(counts, allowances, str(ALLOWANCES)))
    for problem in found:
        print(problem, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
