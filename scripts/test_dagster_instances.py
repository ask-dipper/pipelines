"""Offline regression checks for the Dagster instance files."""

import re
import unittest
from pathlib import Path

from dagster_instances import INSTANCES, build

REPOSITORY = Path(__file__).resolve().parent.parent


class InstanceTests(unittest.TestCase):
    def test_the_committed_instances_match_the_template(self) -> None:
        for name, expected in build(REPOSITORY).items():
            self.assertEqual((REPOSITORY / name).read_text(), expected, name)

    def test_every_instance_folder_is_built(self) -> None:
        folders = (REPOSITORY / "deploy/dagster/instances").iterdir()
        self.assertEqual({folder.name for folder in folders}, set(INSTANCES))

    def test_an_instance_admits_its_warehouse_runs_and_one_rules_check(self) -> None:
        built = build(REPOSITORY)
        for name, (_, warehouse_runs) in INSTANCES.items():
            text = built[f"deploy/dagster/instances/{name}/dagster.yaml"]
            self.assertIn(f"max_concurrent_runs: {warehouse_runs + 1}\n", text)
            limit = re.search(r'uses-warehouse\n +value: "true"\n +limit: (\d+)', text)
            assert limit is not None
            self.assertEqual(int(limit.group(1)), warehouse_runs)


if __name__ == "__main__":
    _ = unittest.main()
