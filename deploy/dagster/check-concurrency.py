"""Read-only smoke checks for the installed run coordinator and its limits.

Uses the pinned coordinator's admission counter without connecting to storage
or launching runs.
"""

import os
import unittest

from dagster import DagsterRun
from dagster._core.instance.ref import InstanceRef
from dagster._core.run_coordinator.queued_run_coordinator import QueuedRunCoordinator
from dagster._utils.tags import TagConcurrencyLimitsCounter


def coordinator() -> QueuedRunCoordinator:
    configured = InstanceRef.from_dir(os.environ["DAGSTER_HOME"]).run_coordinator
    if not isinstance(configured, QueuedRunCoordinator):
        raise AssertionError("Expected QueuedRunCoordinator")
    return configured


class ConcurrencyChecks(unittest.TestCase):
    def test_runs_at_once_follow_the_target(self) -> None:
        expected = int(os.environ["ANALYTICS_MAX_CONCURRENT_RUNS"])
        self.assertIn(expected, (1, 2))
        self.assertEqual(
            coordinator().get_run_queue_config().max_concurrent_runs, expected
        )

    def test_each_lane_runs_one_run_and_a_check_runs_beside_a_load(self) -> None:
        limits = coordinator().get_run_queue_config().tag_concurrency_limits or []
        load = DagsterRun(job_name="load", tags={"analytics/run-lane": "work"})
        check = DagsterRun(job_name="check", tags={"analytics/run-lane": "check"})
        counter = TagConcurrencyLimitsCounter(limits, [load])
        self.assertTrue(counter.is_blocked(load))
        self.assertFalse(counter.is_blocked(check))
        counter.update_counters_with_launched_item(check)
        self.assertTrue(counter.is_blocked(check))

    def test_shared_resource_blocks_only_its_own_writers(self) -> None:
        limits = coordinator().get_run_queue_config().tag_concurrency_limits or []
        active = DagsterRun(
            job_name="writer", tags={"analytics/exclusive-resource": "dataset-a"}
        )
        counter = TagConcurrencyLimitsCounter(limits, [active])
        self.assertTrue(counter.is_blocked(active))
        self.assertFalse(counter.is_blocked(DagsterRun(job_name="validation")))
        independent = DagsterRun(
            job_name="writer", tags={"analytics/exclusive-resource": "dataset-b"}
        )
        self.assertFalse(counter.is_blocked(independent))
        counter.update_counters_with_launched_item(independent)
        self.assertTrue(counter.is_blocked(independent))


if __name__ == "__main__":
    unittest.main()
