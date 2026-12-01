"""Read-only smoke checks for the installed run coordinator and its limits.

Uses the pinned coordinator's admission counter without connecting to storage
or launching runs. ``DAGSTER_HOME`` names the instance in use; its folder's
name says how many runs may open the warehouse at once (ADR 0060).
"""

import os
import unittest
from pathlib import Path

import yaml
from dagster import DagsterRun
from dagster._core.instance.ref import InstanceRef
from dagster._core.run_coordinator.queued_run_coordinator import QueuedRunCoordinator
from dagster._utils.tags import TagConcurrencyLimitsCounter

HOME = Path(os.environ["DAGSTER_HOME"])
# Runs that open the warehouse at once, by instance.
WAREHOUSE_RUNS = {"duckdb": 1, "concurrent-writers": 4}
WAREHOUSE = {"analytics/uses-warehouse": "true"}
LOAD = DagsterRun(job_name="load", tags={"analytics/run-lane": "work", **WAREHOUSE})
CHECK = DagsterRun(job_name="check", tags={"analytics/run-lane": "check", **WAREHOUSE})
RULES = DagsterRun(job_name="rules", tags={"analytics/run-lane": "rules"})


def coordinator() -> QueuedRunCoordinator:
    configured = InstanceRef.from_dir(str(HOME)).run_coordinator
    if not isinstance(configured, QueuedRunCoordinator):
        raise AssertionError("Expected QueuedRunCoordinator")
    return configured


def counter(active: list[DagsterRun]) -> TagConcurrencyLimitsCounter:
    limits = coordinator().get_run_queue_config().tag_concurrency_limits or []
    return TagConcurrencyLimitsCounter(limits, active)


class ConcurrencyChecks(unittest.TestCase):
    def test_runs_at_once_follow_the_target(self) -> None:
        warehouse = WAREHOUSE_RUNS[HOME.name]
        self.assertEqual(
            coordinator().get_run_queue_config().max_concurrent_runs, warehouse + 1
        )

    def test_a_rules_check_runs_beside_every_warehouse_run(self) -> None:
        warehouse = WAREHOUSE_RUNS[HOME.name]
        # On DuckDB one load fills the warehouse's place; elsewhere three loads
        # and a check do.
        active = [LOAD] if warehouse == 1 else [LOAD, LOAD, LOAD, CHECK]
        admitted = counter(active)
        self.assertTrue(admitted.is_blocked(LOAD))
        self.assertTrue(admitted.is_blocked(CHECK))
        self.assertFalse(admitted.is_blocked(RULES))
        admitted.update_counters_with_launched_item(RULES)
        self.assertTrue(admitted.is_blocked(RULES))

    def test_work_leaves_a_place_for_a_check_and_checks_take_turns(self) -> None:
        if WAREHOUSE_RUNS[HOME.name] == 1:
            self.skipTest("One warehouse run at a time leaves no lane to share")
        admitted = counter([LOAD, LOAD])
        self.assertFalse(admitted.is_blocked(LOAD))
        admitted.update_counters_with_launched_item(LOAD)
        self.assertTrue(admitted.is_blocked(LOAD))
        self.assertFalse(admitted.is_blocked(CHECK))
        admitted.update_counters_with_launched_item(CHECK)
        self.assertTrue(admitted.is_blocked(CHECK))

    def test_shared_resource_blocks_only_its_own_writers(self) -> None:
        active = DagsterRun(
            job_name="writer", tags={"analytics/exclusive-resource": "dataset-a"}
        )
        admitted = counter([active])
        self.assertTrue(admitted.is_blocked(active))
        self.assertFalse(admitted.is_blocked(DagsterRun(job_name="validation")))
        independent = DagsterRun(
            job_name="writer", tags={"analytics/exclusive-resource": "dataset-b"}
        )
        self.assertFalse(admitted.is_blocked(independent))
        admitted.update_counters_with_launched_item(independent)
        self.assertTrue(admitted.is_blocked(independent))

    def test_api_budget_serializes_only_runs_sharing_the_same_budget(self) -> None:
        active = DagsterRun(
            job_name="shopify_inventory_history_load",
            tags={"analytics/api-budget": "shopifyql"},
        )
        same_budget = DagsterRun(
            job_name="shopify_sessions_load",
            tags={"analytics/api-budget": "shopifyql"},
        )
        other_budget = DagsterRun(
            job_name="other_load",
            tags={"analytics/api-budget": "other"},
        )
        admitted = counter([active])
        self.assertTrue(admitted.is_blocked(same_budget))
        self.assertFalse(admitted.is_blocked(other_budget))
        self.assertFalse(admitted.is_blocked(DagsterRun(job_name="untagged")))
        admitted.update_counters_with_launched_item(other_budget)
        self.assertTrue(admitted.is_blocked(other_budget))

    def test_the_instances_differ_only_in_their_run_limits(self) -> None:
        def settings(name: str) -> dict[str, object]:
            path = HOME.parent / name / "dagster.yaml"
            loaded = yaml.safe_load(path.read_text())
            assert isinstance(loaded, dict)
            queue = loaded["run_coordinator"]["config"]
            queue["max_concurrent_runs"] = None
            for limit in queue["tag_concurrency_limits"]:
                if limit["key"] == "analytics/uses-warehouse":
                    limit["limit"] = None
            return loaded

        self.assertEqual(set(WAREHOUSE_RUNS), {p.name for p in HOME.parent.iterdir()})
        self.assertEqual(settings("duckdb"), settings("concurrent-writers"))


if __name__ == "__main__":
    unittest.main()
