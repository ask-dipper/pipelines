"""Klaviyo in the reference Dagster consumer: one asset per table."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.client_files import client, listing
from tests.klaviyo_fakes import FakeKlaviyo, environment, metric, record, rows

JOB_NAME = "klaviyo_load"
build_definitions = for_source("klaviyo")

LISTED = """\
sources:
  klaviyo:
    history_start: 2026-01-01
"""
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
DATED = ("events", "event_attributions", "profiles", "flow_daily")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """Klaviyo's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "klaviyo", table])


def test_each_table_is_an_asset_and_activity_is_partitioned_by_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {key(t.name) for t in KLAVIYO.tables}
    partitioned = {
        t.name for t in KLAVIYO.tables if graph.get(key(t.name)).is_partitioned
    }
    assert partitioned == set(DATED)
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "klaviyo"
    assert job.tags["dagster/max_runtime"] == "14400"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_reads_that_days_events(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    klaviyo = FakeKlaviyo(
        {
            "events": [
                [
                    record(
                        "event",
                        "E1",
                        {"metric": "OE1", "profile": "P1"},
                        datetime="2026-01-09T12:00:00+00:00",
                    )
                ]
            ]
        }
    ).install(monkeypatch)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key="2026-01-09",
            asset_selection=[key("events")],
        )

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.materialization.metadata["dagster/row_count"].value == 1
    [request] = [r for r in klaviyo.requests if "/api/events" in (r.url or "")]
    assert "2026-01-09T00%3A00%3A00%2B00%3A00" in (request.url or "")
    assert "2026-01-10T00%3A00%3A00%2B00%3A00" in (request.url or "")
    assert rows(tmp_path, "select id from raw_klaviyo.events") == [("E1",)]


def test_a_snapshot_run_replaces_its_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = FakeKlaviyo({"metrics": [[metric("M1"), metric("M2")]]}).install(monkeypatch)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance, asset_selection=[key("metrics")]
        )

    assert result.success
    assert rows(tmp_path, "select count(*) from raw_klaviyo.metrics") == [(2,)]


def test_a_schedule_block_adds_a_daily_refresh_and_weekly_segment_membership(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["klaviyo_refresh_schedule", "klaviyo_weekly_schedule"]
    assert all(
        s.default_status == dg.DefaultScheduleStatus.STOPPED for s in schedules.values()
    )
    # Segment membership takes most of a day, so only Sunday's run reads it.
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 1, 4, 6, tzinfo=UTC),
        ) as context,
    ):
        refresh = schedules["klaviyo_refresh_schedule"].evaluate_tick(context)
        weekly = schedules["klaviyo_weekly_schedule"].evaluate_tick(context)
    [daily] = refresh.run_requests or []
    [sunday] = weekly.run_requests or []
    assert key("segment_members") not in (daily.asset_selection or [])
    assert key("list_members") in (daily.asset_selection or [])
    assert key("profile_ids") not in (daily.asset_selection or [])
    assert set(sunday.asset_selection or []) == {
        key("segment_members"),
        key("profile_ids"),
    }


def test_klaviyo_needs_its_listing_and_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/klaviyo.json").unlink()
    with pytest.raises(ValueError, match="klaviyo.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
