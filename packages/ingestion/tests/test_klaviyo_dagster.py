"""Klaviyo asset, job and schedule."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.klaviyo import JOB_NAME, build_definitions
from tests.client_files import client, listing
from tests.klaviyo_fakes import FakeKlaviyo, environment, metric, rows

SCHEDULED = """\
sources:
  klaviyo:
    schedule:
      start: "2026-11-01T00:00:00+00:00"
      refresh: daily
"""
TICK = datetime(2026, 11, 14, 10, 0, 0, 250000, tzinfo=UTC)


def test_a_run_sweeps_and_reports_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    _ = FakeKlaviyo({"metrics": [[metric("M1"), metric("M2")]]}).install(monkeypatch)
    definitions = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)

    with dg.instance_for_test() as instance:
        result = definitions.resolve_job_def(JOB_NAME).execute_in_process(
            instance=instance
        )

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.asset_key == dg.AssetKey(["raw", "klaviyo", "klaviyo_raw"])
    metadata = event.materialization.metadata
    assert metadata["metrics_rows"].value == 2
    [(run_id,)] = rows(
        tmp_path,
        "select distinct run_id from raw_klaviyo.klaviyo_batch_evidence",
    )
    assert run_id == metadata["run_id"].value


def test_the_job_needs_the_listing_and_a_readable_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(
        listing(monkeypatch, tmp_path, "impact_radius"), env
    ).jobs
    definitions = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)
    job = definitions.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "klaviyo"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert definitions.schedules is None
    (tmp_path / "secrets/klaviyo.json").unlink()
    with pytest.raises(ValueError, match="klaviyo.json must be readable"):
        _ = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)


def test_one_stopped_daily_sweep_schedule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    config = client(monkeypatch, tmp_path, SCHEDULED, zone="America/Denver")
    [schedule] = build_definitions(config, env).schedules or []
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert (
        schedule.name,
        schedule.cron_schedule,
        schedule.execution_timezone,
        schedule.default_status,
    ) == (
        "klaviyo_refresh_schedule",
        "12 6 * * *",
        "America/Denver",
        dg.DefaultScheduleStatus.STOPPED,
    )
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=TICK
        ) as context,
    ):
        [request] = schedule.evaluate_tick(context).run_requests or []
    assert request.tags["dagster/priority"] == "10"

    overridden = SCHEDULED.replace("daily", "weekly")
    [schedule] = (
        build_definitions(client(monkeypatch, tmp_path, overridden), env).schedules
        or []
    )
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.cron_schedule == "12 6 * * 0"
