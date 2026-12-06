"""Meta Ads in the reference Dagster consumer: one asset per table across four
sources sharing the meta-ads API budget."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit import partitioned
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.meta_ads.fields import (
    BREAKDOWNS_SOURCE,
    HOURLY_SOURCE,
    INSIGHTS_SOURCE,
)
from tests.client_files import client
from tests.duckdb_reads import coverage
from tests.test_meta_ads import environment, fixture


def _freeze_clock(monkeypatch: pytest.MonkeyPatch, at: datetime) -> list[datetime]:
    """Freeze Dagster and Meta source clocks at ``at``."""
    clock = [at]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr(partitioned, "datetime", Frozen)
    monkeypatch.setattr("analytics_ingestion.meta_ads.source.datetime", Frozen)
    return clock


def key(source_name: str, table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", source_name, table])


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
    defs = build_definitions(cfg, env, sources=(HOURLY_SOURCE,))
    job = defs.resolve_job_def(f"{HOURLY_SOURCE}_load")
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


def _freeze_meta(monkeypatch: pytest.MonkeyPatch, at: datetime) -> list[datetime]:
    """Freeze Dagster/Meta clocks and wire Meta Client to an offline fixture."""
    clock = _freeze_clock(monkeypatch, at)
    meta = fixture()

    class Answered:
        def __init__(self, **_: object) -> None:
            self.session = meta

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
    defs = build_definitions(cfg, env, sources=(source_name,))
    job = defs.resolve_job_def(f"{source_name}_load")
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
