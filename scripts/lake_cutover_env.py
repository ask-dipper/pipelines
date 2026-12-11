"""Persist the selected data root in a host deployment environment file."""

import argparse
import os
import re
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import cast


def update(file: Path, values: dict[str, str], check: bool = False) -> None:
    if file.is_symlink() or not file.is_file():
        raise ValueError("select an existing regular deployment environment file")
    stat = file.stat()
    pattern = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z_0-9]*)\s*=")
    kept = [
        line
        for line in file.read_text().splitlines(keepends=True)
        if not ((match := pattern.match(line)) and match[1] in values)
    ]
    if kept and not kept[-1].endswith("\n"):
        kept.append("\n")
    for key, value in values.items():
        if not re.fullmatch(r"[A-Za-z0-9./_:\- ]*", value):
            raise ValueError(f"{key} contains unsupported environment-file characters")
        kept.append(f'{key}="{value}"\n' if " " in value else f"{key}={value}\n")
    with NamedTemporaryFile("w", dir=file.parent, delete=False) as temp:
        name = Path(temp.name)
        try:
            os.fchown(temp.fileno(), stat.st_uid, stat.st_gid)
            os.fchmod(temp.fileno(), stat.st_mode & 0o777)
            temp.writelines(kept)
            temp.flush()
            os.fsync(temp.fileno())
            if not check:
                os.replace(name, file)
                fd = os.open(file.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        finally:
            name.unlink(missing_ok=True)


def main(args: list[str]) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_const", const="yes")
    for name in ("file", "root"):
        parser.add_argument(name)
    opts = cast(dict[str, str], vars(parser.parse_args(args)))
    update(
        Path(opts["file"]), {"DUCKLAKE_DATA_PATH": opts["root"]}, opts["check"] == "yes"
    )


if __name__ == "__main__":
    main(sys.argv[1:])
