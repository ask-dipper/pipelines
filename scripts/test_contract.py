"""Offline regression checks for the contract file."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import cast

from contract import CONTRACT, RECORDS, build

REPOSITORY = Path(__file__).resolve().parent.parent
SCRIPT = REPOSITORY / "scripts/contract.py"


def copy(directory: str) -> Path:
    """The contract and its records, copied into ``directory``."""
    root = Path(directory)
    for path in (CONTRACT, *RECORDS.values()):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        _ = shutil.copy(REPOSITORY / path, root / path)
    return root


def run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


class ContractTests(unittest.TestCase):
    def test_the_committed_contract_matches_its_records(self) -> None:
        self.assertEqual((REPOSITORY / CONTRACT).read_text(), build(REPOSITORY))

    def test_it_lists_what_users_rely_on_and_no_raw_tables(self) -> None:
        contract = cast(
            dict[str, object], json.loads((REPOSITORY / CONTRACT).read_text())
        )
        self.assertEqual(
            sorted(contract),
            [
                "client_pipes",
                "client_yaml",
                "coverage",
                "dbt_jobs",
                "drop_jobs",
                "format",
                "google_sheets_tabs",
                "raw_look",
                "raw_upgrade",
                "schedule_tags",
                "secrets_folder",
                "staging",
                "startable_jobs",
            ],
        )
        self.assertNotIn("_raw", json.dumps(contract["staging"]))

    def test_a_changed_record_makes_the_contract_stale(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = copy(directory)
            self.assertEqual(run(directory).returncode, 0)
            record = root / RECORDS["ingestion"]
            _ = record.write_text(record.read_text().replace("klaviyo_load", "gone"))

            stale = run(directory)

            self.assertEqual(stale.returncode, 1)
            self.assertIn("contract.py --write", stale.stderr)
            self.assertIn("major", stale.stderr)
            self.assertEqual(run("--write", directory).returncode, 0)
            self.assertEqual(run(directory).returncode, 0)

    def test_a_missing_record_is_named(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = copy(directory)
            (root / RECORDS["staging"]).unlink()

            missing = run(directory)

            self.assertEqual(missing.returncode, 1)
            self.assertIn("staging.json", missing.stderr)


if __name__ == "__main__":
    _ = unittest.main()
