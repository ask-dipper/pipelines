"""ShopifyQL reports in the reference Dagster consumer: one asset per
report, partitioned by day."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import build_definitions as _build_sources
from analytics_ingestion.shopify.report_source import KEYS
from analytics_ingestion.shopify.reports import ReportKind
from tests.client_files import client
from tests.source_environment import write_settings
from tests.test_report_source import Reports, query, row


def definitions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kind: ReportKind,
    schedule: str = "",
) -> dg.Definitions:
    """One report's definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    body = f"sources:\n  shopify_{kind}:\n    history_start: 2026-09-01\n" + (
        f"    schedule: {{refresh: {schedule}}}\n" if schedule else ""
    )
    return _build_sources(
        client(monkeypatch, tmp_path, body), env, sources=(f"shopify_{kind}",)
    )


@pytest.mark.parametrize("kind", list(KEYS))
def test_each_report_is_one_partitioned_asset_of_its_own_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: ReportKind
) -> None:
    loaded = definitions(monkeypatch, tmp_path, kind)
    graph = loaded.resolve_asset_graph()
    asset = dg.AssetKey(["raw", f"shopify_{kind}", kind])

    assert set(graph.get_all_asset_keys()) == {asset}
    assert graph.get(asset).is_partitioned
    job = loaded.resolve_job_def(f"shopify_{kind}_load")
    assert job.tags["analytics/dataset"] == f"raw_shopify_{kind}"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_shop_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # The reporting time zone is UTC; the shop's is Los Angeles, so a UTC
    # day touches two shop days.
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[date(2026, 10, 1)] = [row(date(2026, 10, 1))]
    job = definitions(monkeypatch, tmp_path, "sessions").resolve_job_def(
        "shopify_sessions_load"
    )

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-01")

    assert result.success
    assert reports.reads == [date(2026, 9, 30), date(2026, 10, 1)]
    assert query(tmp_path, "select day from raw_shopify_sessions.sessions") == [
        (date(2026, 10, 1),)
    ]


def test_a_schedule_block_adds_a_stopped_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        schedule
        for schedule in definitions(monkeypatch, tmp_path, "costs", "hourly").schedules
        or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]

    assert [s.name for s in schedules] == ["shopify_costs_refresh_schedule"]
    assert schedules[0].default_status == dg.DefaultScheduleStatus.STOPPED
