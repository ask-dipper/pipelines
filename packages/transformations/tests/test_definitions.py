from pathlib import Path

from dagster import Definitions

import analytics_transformations
from analytics_transformations.definitions import defs


def test_installed_definitions_load() -> None:
    assert "site-packages" in Path(analytics_transformations.__file__).parts
    Definitions.validate_loadable(defs())


def test_every_job_but_the_diagnostic_queues_in_a_lane() -> None:
    jobs = defs().jobs or []
    lanes = {job.name: (job.tags or {}).get("analytics/run-lane") for job in jobs}
    assert lanes.pop("scaffold_check") is None
    assert lanes.pop("dbt_check") == "check"
    assert lanes
    assert set(lanes.values()) == {"work"}
