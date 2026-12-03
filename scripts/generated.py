"""Hold generated files equal to what builds them, or rewrite them.

A generator script calls ``main`` with its builder. ``build(root)`` returns
each generated path, relative to the repository root, with its expected text.
Without ``--write`` the script fails when a file differs; with it, the files
are rewritten.
"""

import sys
from collections.abc import Callable, Mapping
from pathlib import Path

Build = Callable[[Path], Mapping[str, str]]


def main(script: str, build: Build, arguments: list[str], advice: str = "") -> int:
    write = "--write" in arguments
    roots = [argument for argument in arguments if argument != "--write"]
    if len(roots) > 1:
        _ = sys.stderr.write(f"Usage: {script} [--write] [repository root]\n")
        return 2
    root = Path(roots[0]) if roots else Path(__file__).parent.parent
    try:
        expected = build(root)
    except (ValueError, KeyError) as error:
        _ = sys.stderr.write(f"{error}\n")
        return 1
    stale = [
        name
        for name, text in expected.items()
        if not (root / name).is_file() or (root / name).read_text() != text
    ]
    if write:
        for name in stale:
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            _ = (root / name).write_text(expected[name])
        return 0
    if stale:
        _ = sys.stderr.write(
            f"{', '.join(stale)}: differs from what scripts/{script} builds. "
            f"Review the change, then run: python3 scripts/{script} --write\n{advice}"
        )
        return 1
    return 0
