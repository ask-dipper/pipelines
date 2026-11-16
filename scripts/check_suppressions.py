"""Fail when a lint or type suppression names no rule or gives no reason.

Every `# pyright: ignore[...]`, `# type: ignore[...]` and `# noqa: CODE` comment
in a tracked Python file needs explanatory text after the bracket or the codes,
for example `# pyright: ignore[reportAny]  # dlt returns Any here`. A blanket
suppression with no rule fails too. Only real comments count, so a string that
contains a pragma is not checked.
"""

import io
import re
import subprocess
import sys
import tokenize

# Each pattern captures the text after the pragma, which is the reason.
BRACKETED = (
    ("pyright: ignore", re.compile(r"#\s*pyright:\s*ignore\b(\[[^\]]*\])?(.*)$")),
    ("type: ignore", re.compile(r"#\s*type:\s*ignore\b(\[[^\]]*\])?(.*)$")),
)
NOQA = re.compile(r"#\s*noqa\b(?::\s*([A-Z]+\d+(?:\s*,\s*[A-Z]+\d+)*))?(.*)$")
MINIMUM_WORDS = 2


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


def problems(path: str, source: str) -> list[str]:
    """Every suppression in the source that lacks a rule or a reason."""
    found: list[str] = []
    try:
        for token in tokenize.generate_tokens(io.StringIO(source).readline):
            if token.type == tokenize.COMMENT:
                found.extend(
                    f"{path}:{token.start[0]}: {problem}"
                    for problem in comment_problems(token.string)
                )
    except (tokenize.TokenError, SyntaxError) as error:
        found.append(f"{path}: cannot read comments: {error}")
    return found


def tracked_python_files() -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z", "*.py"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return sorted(name for name in listed.split("\0") if name)


def main() -> int:
    found: list[str] = []
    for name in sys.argv[1:] or tracked_python_files():
        with open(name, encoding="utf-8") as handle:
            found.extend(problems(name, handle.read()))
    for problem in found:
        print(problem, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
