"""Offline regression checks for the staging-form agreement cross-check."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from staging_agreement import (
    INGESTION_RECORD,
    TRANSFORMATIONS_RECORD,
    compare,
    problems,
)

REPOSITORY = Path(__file__).resolve().parent.parent


class CompareTests(unittest.TestCase):
    def test_matching_sources_pass(self) -> None:
        self.assertEqual(compare({"veracore"}, {"veracore"}), [])

    def test_differences_are_reported_in_both_directions(self) -> None:
        self.assertEqual(
            compare({"veracore", "only_ingestion"}, {"veracore", "only_dbt"}),
            [
                (
                    "only_ingestion: marked shared-staging in ingestion, but no "
                    "dbt source sets meta.connections: true"
                ),
                (
                    "only_dbt: dbt source sets meta.connections: true, but is not "
                    "marked shared-staging in ingestion"
                ),
            ],
        )


class RepositoryTests(unittest.TestCase):
    """The committed records agree, and removing a source from either side fails."""

    def copy(self, root: Path) -> None:
        for relative in (INGESTION_RECORD, TRANSFORMATIONS_RECORD):
            source = REPOSITORY / relative
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            _ = shutil.copy2(source, target)

    def test_repository_records_agree(self) -> None:
        self.assertEqual(problems(REPOSITORY), [])

    def test_removing_from_ingestion_record_fails(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.copy(root)
            _ = (root / INGESTION_RECORD).write_text(
                json.dumps({"shared_staging": []}) + "\n"
            )
            result = subprocess.run(
                [
                    sys.executable,
                    str(REPOSITORY / "scripts/staging_agreement.py"),
                    str(root),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("veracore", result.stderr)

    def test_removing_from_transformations_record_fails(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.copy(root)
            _ = (root / TRANSFORMATIONS_RECORD).write_text(
                json.dumps({"connection_sources": []}) + "\n"
            )
            result = subprocess.run(
                [
                    sys.executable,
                    str(REPOSITORY / "scripts/staging_agreement.py"),
                    str(root),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("veracore", result.stderr)
