"""Offline regression checks for the table of decision records."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from adr_index import INDEX, build

REPOSITORY = Path(__file__).resolve().parent.parent
SCRIPT = REPOSITORY / "scripts/adr_index.py"
README = """# Records

## Records

| Number | Decision | Status |
| --- | --- | --- |
| 0001 | [Old title](0001-use-a.md) | Accepted; amended by 0002 |
| 0009 | [Gone](0009-gone.md) | Accepted |

## Convention

Kept.
"""


def run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


def write(root: Path, name: str, text: str) -> None:
    path = root / "docs/adrs" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(text)


class IndexTests(unittest.TestCase):
    def test_the_committed_table_matches_the_records(self) -> None:
        self.assertEqual((REPOSITORY / INDEX).read_text(), build(REPOSITORY))

    def test_rows_follow_the_records_and_keep_their_status_cells(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write(root, "README.md", README)
            write(
                root,
                "0002-use-b.md",
                "# 0002: Use `b` | c\n\n## Status\n\nAccepted by the\n"
                "owner on [a day](client.yaml), after a review.\n\n## Context\n",
            )
            write(
                root,
                "0001-use-a.md",
                "# 0001: Use a\n\n## Status\n\nAccepted.\n\n## Context\n",
            )
            write(root, "notes.md", "Not a record.\n")
            self.assertEqual(run(directory).returncode, 1)
            self.assertEqual(run("--write", directory).returncode, 0)
            self.assertEqual(run(directory).returncode, 0)
            table = (root / INDEX).read_text()
            self.assertIn(
                "| 0001 | [Use a](0001-use-a.md) | Accepted; amended by 0002 |\n"
                "| 0002 | [Use `b` \\| c](0002-use-b.md) | "
                "Accepted by the owner on [a day](client.yaml) |\n\n",
                table,
            )
            self.assertNotIn("0009", table)
            self.assertTrue(table.endswith("\n## Convention\n\nKept.\n"))

    def test_a_record_without_a_status_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write(root, "README.md", README)
            write(root, "0002-use-b.md", "# 0002: Use b\n\n## Context\n")
            result = run(directory)
            self.assertEqual(result.returncode, 1)
            self.assertIn("no text under '## Status'", result.stderr)


if __name__ == "__main__":
    _ = unittest.main()
