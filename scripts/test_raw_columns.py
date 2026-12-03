"""Offline regression checks for the raw column cross-check."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import cast

from raw_columns import INVENTORY, SNAPSHOT_INDEX, SNAPSHOTS, compare, problems

REPOSITORY = Path(__file__).resolve().parent.parent


class CompareTests(unittest.TestCase):
    def test_matching_names_pass(self) -> None:
        inventory = {"source.analytics_toolkit.shop.orders": ["id", "total"]}
        snapshots = {"shop": {"orders": ["id", "total"], "rejects": ["id"]}}
        self.assertEqual(compare(inventory, snapshots, {"shop": "shop"}, {}), [])

    def test_differences_are_reported(self) -> None:
        inventory = {
            "source.analytics_toolkit.shop.orders": ["id", "_dlt_load_id", "note"],
            "source.analytics_toolkit.shop.gone": ["id"],
            "source.analytics_toolkit.other.rows": ["id"],
            "source.analytics_toolkit.manual.rows": ["id"],
        }
        snapshots = {"shop": {"orders": ["id", "total"]}}
        self.assertEqual(
            compare(
                inventory,
                snapshots,
                {"shop": "shop"},
                {"manual": "columns are read at run time"},
            ),
            [
                (
                    "other: dbt source has no ingestion snapshot; declare its "
                    "columns in ingestion, or list it as not covered in "
                    "scripts/raw_columns.py"
                ),
                "shop.gone: dbt declares a table ingestion does not write",
                "shop.orders.note: declared by dbt, not written by ingestion",
                "shop.orders.total: written by ingestion, not declared by dbt",
            ],
        )

    def test_a_mapped_source_needs_a_snapshot(self) -> None:
        inventory = {"source.analytics_toolkit.shop.orders": ["id"]}
        self.assertEqual(
            compare(inventory, {}, {"shop": "shop_raw"}, {}),
            ["shop: ingestion snapshot shop_raw.json is missing"],
        )

    def test_a_source_both_mapped_and_excused_is_reported(self) -> None:
        # An excuse would otherwise silently skip a source that has a snapshot.
        inventory = {"source.analytics_toolkit.shop.orders": ["id", "note"]}
        snapshots = {"shop": {"orders": ["id"]}}
        self.assertEqual(
            compare(inventory, snapshots, {"shop": "shop"}, {"shop": "why"}),
            [
                (
                    "shop: mapped to a snapshot and listed as not covered; "
                    "remove one in scripts/raw_columns.py"
                ),
                "shop.orders.note: declared by dbt, not written by ingestion",
            ],
        )


class RepositoryTests(unittest.TestCase):
    """The committed artifacts agree, and a one-sided column fails."""

    def copy(self, root: Path) -> None:
        for relative in (INVENTORY, SNAPSHOTS, SNAPSHOT_INDEX):
            source = REPOSITORY / relative
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            if source.is_dir():
                _ = shutil.copytree(source, target)
            else:
                _ = shutil.copy(source, target)

    def test_committed_artifacts_agree(self) -> None:
        self.assertEqual(problems(REPOSITORY), [])

    def test_a_column_added_to_dbt_only_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.copy(root)
            path = root / INVENTORY
            inventory = cast(dict[str, list[str]], json.loads(path.read_text()))
            inventory["source.analytics_toolkit.shopify_orders.orders"].append(
                "new_field"
            )
            _ = path.write_text(json.dumps(inventory))
            self.assertEqual(
                problems(root),
                [
                    (
                        "shopify_orders.orders.new_field: declared by dbt, "
                        "not written by ingestion"
                    )
                ],
            )

    def test_a_column_added_to_ingestion_only_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.copy(root)
            path = root / SNAPSHOTS / "shopify_customers.json"
            schema = cast(dict[str, dict[str, object]], json.loads(path.read_text()))
            schema["customers"]["new_field"] = {"data_type": "text", "nullable": True}
            _ = path.write_text(json.dumps(schema))
            result = subprocess.run(
                [sys.executable, str(REPOSITORY / "scripts/raw_columns.py"), directory],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn(
                "shopify_customers.customers.new_field: written by ingestion, "
                "not declared by dbt",
                result.stderr,
            )


if __name__ == "__main__":
    unittest.main()
