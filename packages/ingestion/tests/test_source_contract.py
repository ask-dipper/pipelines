"""What every source's definitions promise, loaded together as the code location
loads them: every settings file present and every source listed."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import LANES
from analytics_client_config.run_tags import LOADS_RAW
from dagster._core.definitions.assets.job.asset_job import IMPLICIT_ASSET_JOB_NAME

from analytics_ingestion.definitions import defs
from tests.source_environment import SOURCES, write_environment

ZONE = "America/Denver"
# The infrastructure diagnostic is no source's load.
DIAGNOSTIC = "scaffold_check"
# Jobs that write nothing: the diagnostic, the look at a raw dataset, and the
# list of a spreadsheet's tabs, which is there before Google Sheets is listed.
# A history trim names its source's resource when launched, not in its definition.
NOT_LOADS = {
    DIAGNOSTIC,
    "bigquery_estimate",
    "google_sheets_tabs",
    "raw_look",
    "source_history_trim",
}
# Lookup and removal jobs exist even when a source isn't enabled.
ALWAYS = {"bigquery_estimate", "google_sheets_tabs", "source_table_drop"}
# Jobs each of whose runs takes its source's exclusive-resource tag.
PER_RUN_RESOURCE = {"raw_upgrade", "source_table_drop"}


def load(
    monkeypatch: pytest.MonkeyPatch, root: Path, unlisted: tuple[str, ...] = ()
) -> dg.Definitions:
    env = write_environment(monkeypatch, root, zone=ZONE, unlisted=unlisted)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return defs()


def names(loaded: dg.Definitions) -> set[str]:
    """Every job, schedule, sensor and asset the definitions register."""
    registered = {job.name for job in loaded.jobs or []}
    registered |= {schedule.name for schedule in loaded.schedules or []}
    registered |= {sensor.name for sensor in loaded.sensors or []}
    for asset in loaded.assets or []:
        if isinstance(asset, dg.AssetsDefinition):
            registered |= {"/".join(key.path) for key in asset.keys}
    return registered


def test_refreshes_start_stopped_in_the_reporting_zone_and_loads_are_exclusive(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = load(monkeypatch, tmp_path)

    registered = list(loaded.schedules or [])
    schedules = {s.name: s for s in registered if isinstance(s, dg.ScheduleDefinition)}
    assert len(schedules) == len(registered) > 0
    # Only an audit schedule starts on: it follows its refresh (ADR 0088).
    assert {n: s.default_status for n, s in schedules.items()} == {
        n: dg.DefaultScheduleStatus.RUNNING
        if s.tags["analytics/schedule-role"].endswith("_audit")
        else dg.DefaultScheduleStatus.STOPPED
        for n, s in schedules.items()
    }
    assert {n: s.execution_timezone for n, s in schedules.items()} == dict.fromkeys(
        schedules, ZONE
    )
    loads = [job for job in loaded.jobs or [] if job.name not in NOT_LOADS]
    assert loads
    assert {
        job.name
        for job in loads
        if "analytics/exclusive-resource" not in (job.tags or {})
    } == PER_RUN_RESOURCE
    # Every load queues in the work lane, which leaves a place for a check.
    assert {(job.tags or {}).get("analytics/run-lane") for job in loads} == {"work"}
    # Every ShopifyQL report job shares the shopifyql API budget tag so the
    # run coordinator serializes them against the shop's shared quota.
    shopifyql_jobs = {
        "shopify_costs_load",
        "shopify_gift_cards_load",
        "shopify_inventory_history_load",
        "shopify_landing_pages_load",
        "shopify_sessions_load",
        "shopify_store_credit_summaries_load",
        "shopify_store_credit_transactions_load",
        "shopify_subscriptions_load",
    }
    meta_ads_jobs = {
        "meta_ads_breakdowns_load",
        "meta_ads_hourly_load",
        "meta_ads_insights_load",
        "meta_ads_objects_load",
    }
    assert {
        job.name
        for job in loads
        if (job.tags or {}).get("analytics/api-budget") == "shopifyql"
    } == shopifyql_jobs
    assert {
        job.name
        for job in loads
        if (job.tags or {}).get("analytics/api-budget") == "meta-ads"
    } == meta_ads_jobs
    assert {
        job.name for job in loads if "analytics/api-budget" in (job.tags or {})
    } == shopifyql_jobs | meta_ads_jobs


def test_exactly_the_jobs_that_write_raw_assets_start_a_dbt_build(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The dbt build sensor counts a run as a load by its tag or as Dagster's
    own asset job, so a job that wrote raw assets without the tag would
    never start a build, and nothing else would fail."""
    jobs = load(monkeypatch, tmp_path).get_repository_def().get_all_jobs()

    writes = {
        job.name
        for job in jobs
        if job.asset_layer.selected_asset_keys and job.name != IMPLICIT_ASSET_JOB_NAME
    }
    tagged = {job.name for job in jobs if LOADS_RAW.items() <= job.tags.items()}

    assert writes
    assert tagged == writes


def test_every_source_has_a_lane_and_registers_a_schedule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        s
        for s in load(monkeypatch, tmp_path).schedules or []
        if isinstance(s, dg.ScheduleDefinition)
    ]

    def scheduling(source: str) -> set[str]:
        return {s.name for s in schedules if source in s.name or source in s.job_name}

    assert set(SOURCES) == set(LANES)
    assert {source for source in LANES if not scheduling(source)} == set()


@pytest.mark.parametrize("source", list(SOURCES))
def test_a_source_not_listed_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    # shopify_inventory_history's names contain shopify_inventory's.
    longer = [other for other in SOURCES if other != source and source in other]

    def own(name: str) -> bool:
        if name in ALWAYS:
            return False
        return source in name and not any(other in name for other in longer)

    listed = names(load(monkeypatch, tmp_path))
    unlisted = names(load(monkeypatch, tmp_path, (source,)))

    assert {name for name in listed if own(name)}
    assert {name for name in unlisted if own(name)} == set()
