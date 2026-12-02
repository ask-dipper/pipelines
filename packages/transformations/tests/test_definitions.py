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
    assert lanes.pop("dbt_check_drop") == "check"
    assert lanes.pop("dbt_rules") == "rules"
    assert lanes.pop("dbt_history_trim_check") == "rules"
    assert lanes.pop("dbt_staging_owners") == "rules"
    assert lanes
    assert set(lanes.values()) == {"work"}


def test_the_build_and_the_docs_job_never_overlap() -> None:
    jobs = {job.name: job.tags or {} for job in defs().jobs or []}
    writers = {
        name: tags.get("analytics/exclusive-resource")
        for name, tags in jobs.items()
        if tags.get("analytics/run-lane") == "work"
    }
    assert writers
    assert set(writers.values()) == {"dbt_project"}


def test_only_the_rules_check_and_the_diagnostic_leave_the_warehouse_alone() -> None:
    # The instance limits runs that open the warehouse to its writers, so a
    # rules check runs beside a load even on DuckDB (ADR 0060).
    jobs = {job.name: job.tags or {} for job in defs().jobs or []}
    free = {
        name
        for name, tags in jobs.items()
        if tags.get("analytics/uses-warehouse") != "true"
    }
    assert free == {
        "dbt_rules",
        "dbt_history_trim_check",
        "dbt_staging_owners",
        "scaffold_check",
    }
