"""Offline regression checks for the staged data and large-file guard."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from staged_files import Staged, staged_problems

SCRIPT = Path(__file__).resolve().parent / "staged_files.py"
LIMIT = 500 * 1024


class StagedProblemTests(unittest.TestCase):
    def test_code_and_small_files_pass(self) -> None:
        staged = [
            Staged("packages/ingestion/src/analytics_ingestion/source.py", 4_000),
            Staged("README.md", LIMIT),
        ]
        self.assertEqual(staged_problems(staged), [])

    def test_a_data_file_is_rejected(self) -> None:
        for path in (
            "orders.parquet",
            "local/dev.duckdb",
            "local/dev.duckdb.wal",
            "packages/ingestion/export.CSV",
            "notes/report.xlsx",
            "state.sqlite3",
        ):
            with self.subTest(path=path):
                self.assertEqual(
                    staged_problems([Staged(path, 10)]),
                    [
                        (
                            f"{path} is a data file. Keep data out of git; small "
                            "made-up test data goes in a package's tests/fixtures/."
                        )
                    ],
                )

    def test_data_in_a_package_test_fixture_folder_passes(self) -> None:
        path = "packages/transformations/tests/fixtures/valid/seeds/countries.csv"
        self.assertEqual(staged_problems([Staged(path, 100)]), [])

    def test_other_fixture_or_seed_folders_are_not_allowed(self) -> None:
        for path in (
            "fixtures/orders.csv",
            "packages/transformations/dbt/seeds/countries.csv",
            "packages/ingestion/src/tests/fixtures/orders.csv",
        ):
            with self.subTest(path=path):
                self.assertEqual(len(staged_problems([Staged(path, 10)])), 1)

    def test_a_file_over_the_limit_is_rejected(self) -> None:
        self.assertEqual(
            staged_problems([Staged("docs/diagram.png", LIMIT + 1)]),
            ["docs/diagram.png is 501 KB. The limit is 500 KB."],
        )

    def test_a_large_lockfile_passes(self) -> None:
        self.assertEqual(
            staged_problems([Staged("packages/ingestion/uv.lock", LIMIT * 4)]), []
        )

    def test_a_large_fixture_data_file_is_still_too_large(self) -> None:
        path = "packages/ingestion/tests/fixtures/orders.parquet"
        self.assertEqual(
            staged_problems([Staged(path, LIMIT * 2)]),
            [f"{path} is 1000 KB. The limit is 500 KB."],
        )


class CommandTests(unittest.TestCase):
    def git(self, directory: str, *arguments: str) -> None:
        _ = subprocess.run(
            ["git", "-C", directory, *arguments],
            check=True,
            capture_output=True,
        )

    def test_the_command_reads_the_staged_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.git(directory, "init", "-q")
            _ = (Path(directory) / "code.py").write_text("x = 1\n", encoding="utf-8")
            self.git(directory, "add", "code.py")
            result = subprocess.run(
                [sys.executable, str(SCRIPT)],
                cwd=directory,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            _ = (Path(directory) / "orders.csv").write_text("id\n1\n", encoding="utf-8")
            self.git(directory, "add", "orders.csv")
            result = subprocess.run(
                [sys.executable, str(SCRIPT)],
                cwd=directory,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("orders.csv is a data file", result.stderr)


if __name__ == "__main__":
    unittest.main()
