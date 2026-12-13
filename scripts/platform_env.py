"""Validate deployment environment file metadata without reading credentials."""

import os
import stat
import sys
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parents[1] / "deploy/compose"
LOCAL = EXAMPLES / ".env.local.example"
DEVELOPMENT = EXAMPLES / ".env.development.example"


def check(target: str, file: Path) -> None:
    path = file.absolute()
    if target == "ci" and path != LOCAL:
        raise ValueError("CI requires the checked-in local example environment file")
    try:
        info = path.lstat()
    except OSError as error:
        raise ValueError("cannot inspect the selected environment file") from error
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("use a regular environment file without links")
    if path in (LOCAL, DEVELOPMENT):
        # Only these two tracked fixtures are intentionally public.
        return
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) not in (0o400, 0o600):
        raise ValueError("own the environment file and set mode 0400 or 0600")


if __name__ == "__main__":
    try:
        check(sys.argv[1], Path(sys.argv[2]))
    except ValueError as problem:
        print(f"ANALYTICS_ENV_FILE: {problem}", file=sys.stderr)
        sys.exit(2)
