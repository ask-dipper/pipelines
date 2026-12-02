"""Meta Ads in the reference Dagster consumer: one asset per table across four
sources sharing the meta-ads API budget."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.meta_ads.fields import (
    BREAKDOWNS_SOURCE,
    HOURLY_SOURCE,
    INSIGHTS_SOURCE,
    OBJECTS_SOURCE,
)
from analytics_ingestion.meta_ads.source import (
    META_ADS_BREAKDOWNS,
    META_ADS_HOURLY,
    META_ADS_INSIGHTS,
    META_ADS_OBJECTS,
)
from tests.client_files import client, listing
from tests.test_meta_ads import environment, fixture, rows

ALL_SOURCES = {
    OBJECTS_SOURCE: (META_ADS_OBJECTS, 14),
    INSIGHTS_SOURCE: (META_ADS_INSIGHTS, 7),
    BREAKDOWNS_SOURCE: (META_ADS_BREAKDOWNS, 2),
    HOURLY_SOURCE: (META_ADS_HOURLY, 2),
}


def listed(source_name: str, *, scheduled: bool = False) -> str:
    body = f"sources:\n  {source_name}:\n    history_start: 2026-10-01\n"
    if scheduled:
        body += "    schedule: {refresh: daily}\n"
    return body


def definitions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    source_name: str,
    *,
    scheduled: bool = False,
) -> dg.Definitions:
    """One Meta Ads source's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    build = for_source(source_name)
    return build(
        client(monkeypatch, tmp_path, listed(source_name, scheduled=scheduled)), env
    )


def key(source_name: str, table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", source_name, table])


@pytest.mark.parametrize("source_name", tuple(ALL_SOURCES))
def test_each_source_exposes_its_assets_budget_and_backfill_policy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    windowed_src, days_per_run = ALL_SOURCES[source_name]
    loaded = definitions(monkeypatch, tmp_path, source_name)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(source_name, t.name) for t in windowed_src.tables
    }
    partitioned = {
        k.path[-1] for k in graph.get_all_asset_keys() if graph.get(k).is_partitioned
    }
    snapshots: set[str] = (
        {"ad_accounts", "campaign_ids", "ad_set_ids", "ad_ids"}
        if source_name == OBJECTS_SOURCE
        else set()
    )
    assert partitioned == {t.name for t in windowed_src.tables} - snapshots
    job = loaded.resolve_job_def(f"{source_name}_load")
    assert job.tags["analytics/exclusive-resource"] == source_name.replace("_", "-")
    assert job.tags["analytics/api-budget"] == "meta-ads"
    assert job.backfill_policy is not None
    assert job.backfill_policy.max_partitions_per_run == days_per_run
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    meta = fixture()

    class Answered:
        """dlt's ``Client`` as the source opens it, answered by the fake."""

        def __init__(self, **_: object) -> None:
            self.session = meta

    monkeypatch.setattr("analytics_ingestion.meta_ads.source.Client", Answered)
    job = definitions(monkeypatch, tmp_path, INSIGHTS_SOURCE).resolve_job_def(
        f"{INSIGHTS_SOURCE}_load"
    )

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key="2026-10-30",
            asset_selection=[key(INSIGHTS_SOURCE, "ad_insights")],
        )

    assert result.success
    assert rows(
        tmp_path,
        "select count(*) from raw_meta_ads_insights.ad_insights",
        source_name=INSIGHTS_SOURCE,
    ) == [(2,)]


@pytest.mark.parametrize("source_name", tuple(ALL_SOURCES))
def test_a_schedule_block_adds_a_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    schedules = [
        schedule.name
        for schedule in definitions(
            monkeypatch, tmp_path, source_name, scheduled=True
        ).schedules
        or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]
    assert schedules == [f"{source_name}_refresh_schedule"]


@pytest.mark.parametrize("source_name", tuple(ALL_SOURCES))
def test_meta_needs_its_listing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    env = environment(tmp_path)
    assert not for_source(source_name)(listing(monkeypatch, tmp_path), env).jobs
