"""Check the agent guides: each stays short, and Claude Code can read each one.

Agents skim long instruction files, so every tracked ``AGENTS.md`` holds at
most ``MAX_LINES`` lines; push detail into a README or a doc it links to. Codex
and Pi read ``AGENTS.md``, Claude Code reads ``CLAUDE.md``, so every
``AGENTS.md`` a folder holds for its own scope has a ``CLAUDE.md`` beside it
that resolves to the same file. The canonical copies in ``.agents/`` and the
``.pi/`` link are not folder scopes and need none.
"""

import subprocess
import sys
from pathlib import Path, PurePosixPath

MAX_LINES = 80
NO_CLAUDE_LINK = (".agents/", ".pi/")


def guides(root: Path) -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--", "AGENTS.md", "**/AGENTS.md"],
        cwd=root,
        check=True,
        capture_output=True,
    ).stdout.decode()
    return sorted(
        name
        for name in listed.split("\0")
        if name and not name.startswith(".agents/skills/")
    )


def problems(root: Path, names: list[str]) -> list[str]:
    found: list[str] = []
    for name in names:
        guide = root / name
        lines = len(guide.read_text(encoding="utf-8").rstrip("\n").split("\n"))
        # A link is counted once, at the file it points to.
        if not guide.is_symlink() and lines > MAX_LINES:
            found.append(f"{name} has {lines} lines. The limit is {MAX_LINES}.")
        if name.startswith(NO_CLAUDE_LINK):
            continue
        claude = root / PurePosixPath(name).parent / "CLAUDE.md"
        if not (claude.is_symlink() and claude.resolve() == guide.resolve()):
            found.append(
                f"{claude.relative_to(root)} must be a symlink to the AGENTS.md "
                "beside it, so Claude Code reads the same guide."
            )
    return found


def main(arguments: list[str]) -> int:
    root = Path(arguments[0]) if arguments else Path.cwd()
    found = problems(root, guides(root))
    for problem in found:
        _ = sys.stderr.write(f"{problem}\n")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
