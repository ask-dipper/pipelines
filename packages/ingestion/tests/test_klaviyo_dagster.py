"""Klaviyo asset, job and schedule."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.klaviyo import (
    ACTIVITY_JOB_NAME,
    JOB_NAME,
    build_definitions,
)
from tests.client_files import client, listing
from tests.dagster_runs import tick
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
    definitions = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)
    job = definitions.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "klaviyo"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert not definitions.schedules
    activity = definitions.resolve_job_def(ACTIVITY_JOB_NAME)
    assert activity.tags["analytics/exclusive-resource"] == "klaviyo"
    (tmp_path / "secrets/klaviyo.json").unlink()
    with pytest.raises(ValueError, match="klaviyo.json must be readable"):
        _ = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)


def test_every_job_gets_a_schedule_at_the_settable_cadence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    config = client(monkeypatch, tmp_path, SCHEDULED)
    schedules = {
        s.name: s
        for s in build_definitions(config, env).schedules or []
        if isinstance(s, dg.ScheduleDefinition)
    }
    assert set(schedules) == {
        "klaviyo_refresh_schedule",
        "klaviyo_activity_refresh_schedule",
        "klaviyo_membership_refresh_schedule",
    }
    sweep = schedules["klaviyo_refresh_schedule"]
    assert sweep.cron_schedule == "12 6 * * *"
    [request] = tick(sweep, TICK).requests
    assert request.tags["dagster/priority"] == "10"

    overridden = SCHEDULED.replace("daily", "weekly")
    weekly = build_definitions(client(monkeypatch, tmp_path, overridden), env)
    crons = {
        s.cron_schedule
        for s in weekly.schedules or []
        if isinstance(s, dg.ScheduleDefinition)
    }
    assert all(str(cron).endswith(" * * 0") for cron in crons)
