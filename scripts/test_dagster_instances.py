"""Offline regression checks for the Dagster instance files."""

import re
import runpy
import unittest
from pathlib import Path
from typing import cast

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
        # Read the shared constants without installing a package in script CI.
        module = (
            REPOSITORY
            / "packages/client-config/src/analytics_client_config/run_tags.py"
        )
        tags = cast(dict[str, object], runpy.run_path(str(module)))
        lane = cast(str, tags["RUN_LANE"])
        warehouse = cast(dict[str, str], tags["USES_WAREHOUSE"])
        built = build(REPOSITORY)
        for name, (_, warehouse_runs) in INSTANCES.items():
            text = built[f"deploy/dagster/instances/{name}/dagster.yaml"]
            self.assertIn(f"max_concurrent_runs: {warehouse_runs + 1}\n", text)
            limits = text.split("tag_concurrency_limits:\n", 1)[1].split("\n\n", 1)[0]
            expected = [
                (key, value, str(warehouse_runs)) for key, value in warehouse.items()
            ]
            for tag, limit in (
                ("WORK_LANE", "3"),
                ("CHECK_LANE", "1"),
                ("RULES_LANE", "1"),
            ):
                value = cast(dict[str, str], tags[tag])[lane]
                expected.append((lane, value, limit))
            expected.extend(
                (cast(str, tags[tag]), "applyLimitPerUniqueValue: true", "1")
                for tag in ("EXCLUSIVE_RESOURCE", "API_BUDGET")
            )
            entries = re.findall(
                r'- key: (\S+)\s+value:\s+"?([^"\n]+)"?\s+limit: (\d+)', limits
            )
            self.assertEqual(limits.count("- key:"), len(expected))
            self.assertCountEqual(entries, expected)


if __name__ == "__main__":
    _ = unittest.main()
