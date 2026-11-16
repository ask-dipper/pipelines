"""Klaviyo asset, job and schedule."""

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest

from analytics_ingestion.defs.klaviyo import JOB_NAME, OP_NAME, build_definitions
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


def launch(
    definitions: dg.Definitions, config: dict[str, object]
) -> dg.ExecuteInProcessResult:
    job = definitions.resolve_job_def(JOB_NAME)
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            run_config={"ops": {OP_NAME: {"config": config}}},
            raise_on_error=False,
        )


@pytest.mark.parametrize(
    "config",
    [
        pytest.param({}, id="manual"),
        pytest.param(
            {
                "kind": "sweep",
                "start": "2026-11-01T00:00:00+00:00",
                "end": "2026-11-14T10:00:00+00:00",
            },
            id="scheduled",
        ),
    ],
)
def test_a_run_sweeps_and_reports_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config: dict[str, object]
) -> None:
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    _ = FakeKlaviyo({"metrics": [[metric("M1"), metric("M2")]]}).install(monkeypatch)
    definitions = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)

    result = launch(definitions, config)

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.asset_key == dg.AssetKey(["raw", "klaviyo", "klaviyo_raw"])
    metadata = event.materialization.metadata
    assert (metadata["kind"].value, metadata["metrics_rows"].value) == ("sweep", 2)
    [(run_id,)] = rows(
        tmp_path,
        "select distinct run_id from raw_klaviyo.klaviyo_batch_evidence",
    )
    assert run_id == result.run_id


def test_a_kind_other_than_sweep_fails_without_retries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    klaviyo = FakeKlaviyo().install(monkeypatch)
    definitions = build_definitions(listing(monkeypatch, tmp_path, "klaviyo"), env)
    result = launch(definitions, {"kind": "refresh"})
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "kind" in str(failure.step_failure_data.error)
    assert not klaviyo.requests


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
    assert definitions.schedules == []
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
        "klaviyo_sweep_schedule",
        "30 6 * * *",
        "America/Denver",
        dg.DefaultScheduleStatus.STOPPED,
    )
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=TICK
        ) as context,
    ):
        [request] = cast(
            list[dg.RunRequest], schedule.evaluate_tick(context).run_requests
        )  # pyright: ignore[reportAny]
    assert request.run_config["ops"][OP_NAME]["config"]["kind"] == "sweep"
    assert request.tags["dagster/priority"] == "10"

    overridden = SCHEDULED.replace("daily", "weekly")
    [schedule] = (
        build_definitions(client(monkeypatch, tmp_path, overridden), env).schedules
        or []
    )
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.cron_schedule == "30 6 * * 0"
