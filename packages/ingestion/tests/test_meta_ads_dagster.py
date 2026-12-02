"""Meta Ads in the reference Dagster consumer: one asset per table across four
sources sharing the meta-ads API budget."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit import partitioned
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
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
from tests.duckdb_reads import coverage
from tests.meta_fakes import Meta
from tests.test_meta_ads import campaign, environment, fixture, insight, rows
from tests.test_partitioned import ticked

ALL_SOURCES = {
    OBJECTS_SOURCE: (META_ADS_OBJECTS, 14),
    INSIGHTS_SOURCE: (META_ADS_INSIGHTS, 7),
    BREAKDOWNS_SOURCE: (META_ADS_BREAKDOWNS, 2),
    HOURLY_SOURCE: (META_ADS_HOURLY, 2),
}


def listed(source_name: str, *, refresh: str | None = None) -> str:
    body = f"sources:\n  {source_name}:\n    history_start: 2026-10-01\n"
    if refresh is not None:
        body += f"    schedule: {{refresh: {refresh}}}\n"
    return body


def definitions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    source_name: str,
    *,
    refresh: str | None = None,
) -> dg.Definitions:
    """One Meta Ads source's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    build = for_source(source_name)
    return build(
        client(monkeypatch, tmp_path, listed(source_name, refresh=refresh)), env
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
            monkeypatch, tmp_path, source_name, refresh="daily"
        ).schedules
        or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]
    assert schedules == [f"{source_name}_refresh_schedule"]


@pytest.mark.parametrize("source_name", (OBJECTS_SOURCE, HOURLY_SOURCE))
def test_weekly_refresh_covers_full_week_for_objects_and_hourly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    loaded = definitions(monkeypatch, tmp_path, source_name, refresh="weekly")
    schedule = loaded.resolve_schedule_def(f"{source_name}_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    first = ticked(schedule, datetime(2026, 10, 18, 15, tzinfo=UTC))
    second = ticked(schedule, datetime(2026, 10, 25, 15, tzinfo=UTC))

    assert (first.tags[RANGE_START], first.tags[RANGE_END]) == (
        "2026-10-11",
        "2026-10-18",
    )
    assert (second.tags[RANGE_START], second.tags[RANGE_END]) == (
        "2026-10-18",
        "2026-10-25",
    )


@pytest.mark.parametrize("source_name", tuple(ALL_SOURCES))
def test_daily_refresh_uses_each_sources_rerun_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    loaded = definitions(monkeypatch, tmp_path, source_name, refresh="daily")
    schedule = loaded.resolve_schedule_def(f"{source_name}_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    request = ticked(schedule, datetime(2026, 10, 18, 15, tzinfo=UTC))
    expected_start = (
        "2026-10-16" if source_name in (OBJECTS_SOURCE, HOURLY_SOURCE) else "2026-10-11"
    )
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        expected_start,
        "2026-10-18",
    )


def _tick_at(
    schedule: dg.ScheduleDefinition, instance: dg.DagsterInstance, at: datetime
) -> dg.RunRequest:
    with dg.build_schedule_context(
        instance=instance, scheduled_execution_time=at
    ) as context:
        data = schedule.evaluate_tick(context)
    [request] = data.run_requests or []
    return request


def test_daily_refresh_recovers_after_two_missed_ticks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(partitioned, "RETRY", dg.RetryPolicy(max_retries=0))
    clock = [datetime(2026, 10, 12, 10, tzinfo=UTC)]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr(partitioned, "datetime", Frozen)
    healthy = Meta(
        {
            "campaigns": [
                campaign("1", at="2026-10-12T05:00:00-0400"),
                campaign("2", at="2026-10-12T15:00:00-0400"),
            ]
        }
    )
    failing = Meta(
        errors={"campaigns": (400, '{"error":{"message":"throttled","code":17}}')}
    )
    sessions = [healthy]

    class Answered:
        def __init__(self, **_: object) -> None:
            self.session = sessions[0]

    monkeypatch.setattr("analytics_ingestion.meta_ads.source.Client", Answered)
    loaded = definitions(monkeypatch, tmp_path, OBJECTS_SOURCE, refresh="daily")
    job = loaded.resolve_job_def(f"{OBJECTS_SOURCE}_load")
    schedule = loaded.resolve_schedule_def(f"{OBJECTS_SOURCE}_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)
    campaigns = [key(OBJECTS_SOURCE, "campaigns")]

    with dg.instance_for_test() as instance:
        monday = _tick_at(schedule, instance, clock[0])
        assert (monday.tags[RANGE_START], monday.tags[RANGE_END]) == (
            "2026-10-10",
            "2026-10-12",
        )
        assert job.execute_in_process(
            instance=instance, tags=monday.tags, asset_selection=campaigns
        ).success
        assert rows(
            tmp_path,
            "select id from raw_meta_ads_objects.campaigns order by id",
            source_name=OBJECTS_SOURCE,
        ) == [("1",)]

        # Two consecutive missed daily refreshes (Tuesday fails, Wednesday skipped).
        clock[0] = datetime(2026, 10, 13, 10, tzinfo=UTC)
        sessions[0] = failing
        tuesday = _tick_at(schedule, instance, clock[0])
        assert (tuesday.tags[RANGE_START], tuesday.tags[RANGE_END]) == (
            "2026-10-11",
            "2026-10-13",
        )
        assert not job.execute_in_process(
            instance=instance,
            tags=tuesday.tags,
            asset_selection=campaigns,
            raise_on_error=False,
        ).success

        clock[0] = datetime(2026, 10, 15, 10, tzinfo=UTC)
        sessions[0] = healthy
        thursday = _tick_at(schedule, instance, clock[0])
        assert (thursday.tags[RANGE_START], thursday.tags[RANGE_END]) == (
            "2026-10-12",
            "2026-10-15",
        )
        assert job.execute_in_process(
            instance=instance, tags=thursday.tags, asset_selection=campaigns
        ).success
        assert rows(
            tmp_path,
            "select id from raw_meta_ads_objects.campaigns order by id",
            source_name=OBJECTS_SOURCE,
        ) == [("1",), ("2",)]


def test_hourly_daily_refresh_recovers_after_two_missed_ticks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [datetime(2026, 10, 12, 10, tzinfo=UTC)]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr(partitioned, "datetime", Frozen)
    monkeypatch.setattr("analytics_ingestion.meta_ads.source.datetime", Frozen)
    meta = Meta(
        {"insights": [insight("101", "2026-10-11"), insight("101", "2026-10-12")]}
    )

    class Answered:
        def __init__(self, **_: object) -> None:
            self.session = meta

    monkeypatch.setattr("analytics_ingestion.meta_ads.source.Client", Answered)
    loaded = definitions(monkeypatch, tmp_path, HOURLY_SOURCE, refresh="daily")
    job = loaded.resolve_job_def(f"{HOURLY_SOURCE}_load")
    schedule = loaded.resolve_schedule_def(f"{HOURLY_SOURCE}_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)
    hourly_asset = [key(HOURLY_SOURCE, "ad_insights_hourly")]

    with dg.instance_for_test() as instance:
        monday = _tick_at(schedule, instance, clock[0])
        assert (monday.tags[RANGE_START], monday.tags[RANGE_END]) == (
            "2026-10-10",
            "2026-10-12",
        )
        assert job.execute_in_process(
            instance=instance, tags=monday.tags, asset_selection=hourly_asset
        ).success

        # Skip Tuesday and Wednesday, then evaluate Thursday morning.
        clock[0] = datetime(2026, 10, 15, 10, tzinfo=UTC)
        thursday = _tick_at(schedule, instance, clock[0])
        assert (thursday.tags[RANGE_START], thursday.tags[RANGE_END]) == (
            "2026-10-12",
            "2026-10-15",
        )


def test_hourly_dagster_run_rejects_out_of_retention_window_without_publishing_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(partitioned, "RETRY", dg.RetryPolicy(max_retries=0))
    old_day = (datetime.now(UTC).date() - timedelta(days=400)).isoformat()
    meta = fixture()

    class Answered:
        def __init__(self, **_: object) -> None:
            self.session = meta

    monkeypatch.setattr("analytics_ingestion.meta_ads.source.Client", Answered)
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    cfg = client(
        monkeypatch,
        tmp_path,
        f"sources:\n  {HOURLY_SOURCE}:\n    history_start: {old_day}\n",
    )
    job = for_source(HOURLY_SOURCE)(cfg, env).resolve_job_def(f"{HOURLY_SOURCE}_load")
    hourly_asset = key(HOURLY_SOURCE, "ad_insights_hourly")

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key=old_day,
            asset_selection=[hourly_asset],
            raise_on_error=False,
        )
        assert not result.success
        assert not instance.get_materialized_partitions(hourly_asset)

    assert not meta.query("insights")
    db = tmp_path / f"state/{HOURLY_SOURCE}/local/{HOURLY_SOURCE}.duckdb"
    assert not db.exists() or coverage(db) == {}


@pytest.mark.parametrize("source_name", tuple(ALL_SOURCES))
def test_meta_needs_its_listing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    env = environment(tmp_path)
    assert not for_source(source_name)(listing(monkeypatch, tmp_path), env).jobs


def _freeze_meta(monkeypatch: pytest.MonkeyPatch, at: datetime) -> list[datetime]:
    """Freeze Dagster/Meta clocks and wire Meta Client to an offline fixture."""
    clock = [at]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    meta = fixture()

    class Answered:
        def __init__(self, **_: object) -> None:
            self.session = meta

    monkeypatch.setattr(partitioned, "datetime", Frozen)
    monkeypatch.setattr("analytics_ingestion.meta_ads.source.datetime", Frozen)
    monkeypatch.setattr("analytics_ingestion.meta_ads.source.Client", Answered)
    return clock


def _configured_job(
    monkeypatch: pytest.MonkeyPatch, root: Path, spec: tuple[str, str, str]
) -> tuple[dg.JobDefinition, Path]:
    """Build ``<source>_load`` and its DuckDB path for ``(source, start, zone)``."""
    source_name, start, zone = spec
    root.mkdir(parents=True, exist_ok=True)
    env = environment(root)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    cfg = client(
        monkeypatch,
        root,
        f"sources:\n  {source_name}:\n    history_start: {start}\n",
        zone=zone,
    )
    job = for_source(source_name)(cfg, env).resolve_job_def(f"{source_name}_load")
    return job, root / f"state/{source_name}/local/{source_name}.duckdb"


@pytest.mark.parametrize(
    "source_name", (INSIGHTS_SOURCE, BREAKDOWNS_SOURCE, HOURLY_SOURCE)
)
def test_report_sources_cap_coverage_at_last_complete_account_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_name: str
) -> None:
    _ = _freeze_meta(monkeypatch, datetime(2026, 1, 10, 10, tzinfo=UTC))
    job, db = _configured_job(monkeypatch, tmp_path, (source_name, "2026-01-09", "UTC"))
    with dg.instance_for_test() as instance:
        assert job.execute_in_process(
            instance=instance,
            tags={RANGE_START: "2026-01-09", RANGE_END: "2026-01-10"},
        ).success

    assert coverage(db) == {source_name: datetime(2026, 1, 10, 8, tzinfo=UTC)}


def test_partial_breakdowns_and_incomplete_first_day_respect_account_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = _freeze_meta(monkeypatch, datetime(2026, 1, 10, 10, tzinfo=UTC))
    ins_job, ins_db = _configured_job(
        monkeypatch,
        tmp_path / "insights",
        (INSIGHTS_SOURCE, "2026-01-10", "America/Los_Angeles"),
    )
    with dg.instance_for_test() as instance:
        assert ins_job.execute_in_process(
            instance=instance, partition_key="2026-01-10"
        ).success
    assert not ins_db.exists() or coverage(ins_db) == {}

    bd_job, bd_db = _configured_job(
        monkeypatch, tmp_path / "breakdowns", (BREAKDOWNS_SOURCE, "2026-01-09", "UTC")
    )
    age = [key(BREAKDOWNS_SOURCE, "ad_insights_age_gender")]
    rest = [
        key(BREAKDOWNS_SOURCE, "ad_insights_placement"),
        key(BREAKDOWNS_SOURCE, "ad_insights_device"),
    ]
    day8 = {BREAKDOWNS_SOURCE: datetime(2026, 1, 9, 8, tzinfo=UTC)}
    with dg.instance_for_test() as instance:
        clock[0] = datetime(2026, 1, 10, 7, tzinfo=UTC)
        assert bd_job.execute_in_process(
            instance=instance,
            tags={RANGE_START: "2026-01-09", RANGE_END: "2026-01-10"},
        ).success
        assert coverage(bd_db) == day8

        clock[0] = datetime(2026, 1, 10, 9, tzinfo=UTC)
        assert bd_job.execute_in_process(
            instance=instance, partition_key="2026-01-10", asset_selection=age
        ).success
        assert coverage(bd_db) == day8

        assert bd_job.execute_in_process(
            instance=instance, partition_key="2026-01-10", asset_selection=rest
        ).success
        assert coverage(bd_db) == {
            BREAKDOWNS_SOURCE: datetime(2026, 1, 10, 8, tzinfo=UTC)
        }
