"""Roster jobs and schedules."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.roster import (
    JOB_NAME,
    REREAD_JOB_NAME,
    REREAD_OP_NAME,
    build_definitions,
)
from tests.client_files import client, listing
from tests.conftest import ThrottledAdapter
from tests.dagster_runs import tick
from tests.roster_fakes import FakeRoster, environment, rows

SCHEDULED = """\
sources:
  roster:
    schedule:
      refresh: daily
"""
TICK = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
ASSET = dg.AssetKey(["raw", "roster", "roster_raw"])


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str | None = None
) -> dg.Definitions:
    """Roster's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    if body is None:
        return build_definitions(listing(monkeypatch, tmp_path, "roster"), env)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def test_a_load_run_reads_roster_and_reports_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeRoster().install(throttled_adapter)
    loaded = definitions(monkeypatch, tmp_path)

    with dg.instance_for_test() as instance:
        result = loaded.resolve_job_def(JOB_NAME).execute_in_process(instance=instance)

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.asset_key == ASSET
    assert event.materialization.metadata["contacts_rows"].value == 5
    assert rows(tmp_path, "select count(*) from raw_roster.contacts") == [(5,)]


def test_a_load_run_with_a_start_reads_those_days_in_pieces(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)
    [op] = job.graph.node_names()
    days = {"start": "2025-12-01", "end": "2026-01-10"}

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance, run_config={"ops": {op: {"config": days}}}
        )

    [event] = result.get_asset_materialization_events()
    metadata = event.materialization.metadata
    # 41 days are two pieces of at most 30.
    assert (metadata["pieces"].value, metadata["referral_rewards_rows"].value) == (
        2,
        10,
    )
    starts = {params["updatedAtMin"] for params in roster.asked("/v2/referral-rewards")}
    assert starts == {"2025-12-01T00:00:00.000Z", "2025-12-31T00:00:00.000Z"}


def test_a_reread_run_passes_its_days_and_reports_deletions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(REREAD_JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={"ops": {REREAD_OP_NAME: {"config": {"days": 45}}}},
        )

    assert result.success
    [output] = [e for e in result.all_events if e.event_type_value == "STEP_OUTPUT"]
    metadata = output.step_output_data.metadata
    # 44 days of history are two windows; the fake's rows are older still.
    assert (metadata["windows"].value, metadata["attributions_deleted"].value) == (2, 0)
    assert roster.asked("/v2/contacts") == []


def test_the_definitions_build_a_repository(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    repository = definitions(monkeypatch, tmp_path, SCHEDULED).get_repository_def()

    assert {job.name for job in repository.get_all_jobs()} >= {
        JOB_NAME,
        REREAD_JOB_NAME,
    }


def test_bad_reread_days_fail_without_a_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeRoster().install(throttled_adapter)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(REREAD_JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={"ops": {REREAD_OP_NAME: {"config": {"days": 0}}}},
            raise_on_error=False,
        )

    assert not result.success
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


def test_both_jobs_need_the_listing_and_never_write_at_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    load, reread = (
        loaded.resolve_job_def(name) for name in (JOB_NAME, REREAD_JOB_NAME)
    )
    assert load.tags["analytics/exclusive-resource"] == "roster"
    assert reread.tags["analytics/exclusive-resource"] == "roster"
    assert (load.tags["dagster/max_runtime"], reread.tags["dagster/max_runtime"]) == (
        "7200",
        "28800",
    )
    # Only the load is marked safe for an outside tool to start.
    assert load.tags.get("analytics/startable") == "true"
    assert "analytics/startable" not in reread.tags
    assert not loaded.schedules

    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/roster.json").unlink()
    with pytest.raises(ValueError, match="roster.json must be readable"):
        _ = build_definitions(listing(monkeypatch, tmp_path, "roster"), env)


def test_a_schedule_block_adds_the_load_and_a_weekly_reread(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert {name: s.cron_schedule for name, s in schedules.items()} == {
        "roster_refresh_schedule": "34 6 * * *",
        "roster_reread_schedule": "48 4 * * 0",
    }
    assert {s.default_status for s in schedules.values()} == {
        dg.DefaultScheduleStatus.STOPPED
    }
    [request] = tick(schedules["roster_reread_schedule"], TICK).requests
    assert request.tags["dagster/priority"] == "-5"
    assert request.run_config == {}
