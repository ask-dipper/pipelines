"""Meta Ads in the reference Dagster consumer: one asset per table."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.meta_ads.source import META_ADS
from tests.client_files import client, listing
from tests.test_meta_ads import environment, fixture, rows

JOB_NAME = "meta_ads_load"
build_definitions = for_source("meta_ads")

LISTED = """\
sources:
  meta_ads:
    history_start: 2026-10-01
"""
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """Meta's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "meta_ads", table])


def test_each_table_is_an_asset_and_the_account_a_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {key(t.name) for t in META_ADS.tables}
    partitioned = {
        k.path[-1] for k in graph.get_all_asset_keys() if graph.get(k).is_partitioned
    }
    snapshots = {"ad_accounts", "campaign_ids", "ad_set_ids", "ad_ids"}
    assert partitioned == {t.name for t in META_ADS.tables} - snapshots
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "meta-ads"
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
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key="2026-10-30",
            asset_selection=[key("campaigns"), key("ad_insights")],
        )

    assert result.success
    assert rows(tmp_path, "select count(*) from raw_meta_ads.ad_insights") == [(2,)]


def test_a_schedule_block_adds_a_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        schedule.name
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]
    assert schedules == ["meta_ads_refresh_schedule"]


def test_meta_needs_its_listing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
