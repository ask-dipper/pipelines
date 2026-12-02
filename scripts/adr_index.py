"""Build the table of records in ``docs/adrs/README.md`` from the records.

Each ``docs/adrs/NNNN-*.md`` gives one row: its number, title and link from the
file name and the first heading, ``# NNNN: Title``. So a new record needs no
row written by hand, and a row cannot name a record that is gone.

The status cell is a person's summary of the record's Status, which also names
the later records that amend it, so no rule derives it. The table's own cell is
kept. A record without a row starts with the first clause under its
``## Status``, such as "Accepted by the owner on 2026-11-04".

The repository check fails when the table differs;
``python3 scripts/adr_index.py --write`` rewrites it.
"""

import re
import sys
from pathlib import Path

INDEX = "docs/adrs/README.md"
HEADING = re.compile(r"# (\d{4}): (.+)")
STATUS = re.compile(r"^## Status\n+(.+?)(?=\n\n|\n## |\Z)", re.MULTILINE | re.DOTALL)
# A clause ends at punctuation before a space or the end; a link's ".md)" and
# a name such as client.yaml do not end one.
CLAUSE = re.compile(r"(.+?)[.,:;](?:\s|$)")
TABLE = re.compile(r"(?<=^## Records\n\n).*?(?=\n## )", re.MULTILINE | re.DOTALL)
ROW = re.compile(r"^\| (\d{4}) \| \[.*\]\([^)]*\) \| (.*) \|$", re.MULTILINE)
HEADER = (
    "<!-- `python3 scripts/adr_index.py --write` builds the rows: "
    "edit only a status. -->\n\n| Number | Decision | Status |\n| --- | --- | --- |\n"
)


def row(path: Path, statuses: dict[str, str]) -> str:
    text = path.read_text()
    heading = HEADING.fullmatch(text.split("\n", 1)[0])
    if heading is None or heading.group(1) != path.name[:4]:
        raise ValueError(f"{path}: the first line must be '# {path.name[:4]}: Title'")
    title = heading.group(2).replace("|", "\\|")
    summary = statuses.get(heading.group(1))
    if summary is None:
        status = STATUS.search(text)
        if status is None:
            raise ValueError(f"{path}: no text under '## Status'")
        paragraph = " ".join(status.group(1).split())
        clause = CLAUSE.match(paragraph)
        summary = (clause.group(1) if clause else paragraph).replace("|", "\\|")
    return f"| {heading.group(1)} | [{title}]({path.name}) | {summary} |\n"


def build(root: Path) -> str:
    index = (root / INDEX).read_text()
    records = sorted((root / INDEX).parent.glob("[0-9][0-9][0-9][0-9]-*.md"))
    current = TABLE.search(index)
    if current is None:
        raise ValueError(f"{INDEX}: no table under '## Records'")
    statuses = dict(ROW.findall(current.group()))
    table = HEADER + "".join(row(record, statuses) for record in records)
    return TABLE.sub(lambda _: table, index, count=1)


def main(arguments: list[str]) -> int:
    write = "--write" in arguments
    roots = [argument for argument in arguments if argument != "--write"]
    if len(roots) > 1:
        _ = sys.stderr.write("Usage: adr_index.py [--write] [repository root]\n")
        return 2
    root = Path(roots[0]) if roots else Path(__file__).parent.parent
    try:
        expected = build(root)
    except ValueError as error:
        _ = sys.stderr.write(f"{error}\n")
        return 1
    if write:
        _ = (root / INDEX).write_text(expected)
        return 0
    if (root / INDEX).read_text() != expected:
        _ = sys.stderr.write(
            f"{INDEX}: the table differs from the records. Run: "
            "python3 scripts/adr_index.py --write\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
