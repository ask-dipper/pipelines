"""Tests for per-source Plan options on partitioned_capture."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import Refresh
from analytics_client_config.run_tags import API_BUDGET

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import WindowedSource
from tests.client_files import client
from tests.duckdb_reads import coverage
from tests.test_partitioned import (
    EVENTS,
    FIRST,
    JOB,
    NAME,
    OTHERS,
    TABLES,
    Recorder,
    database,
    definitions,
    env,
    run,
    ticked,
)

__all__ = ["env"]


@pytest.mark.usefixtures("env")
def test_a_plan_can_set_days_per_run_and_api_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    recorder.days_per_run = 3
    recorder.api_budget = "shopifyql"
    defs = definitions(monkeypatch, tmp_path, recorder)
    job = defs.resolve_job_def(JOB)

    assert job.backfill_policy == dg.BackfillPolicy.multi_run(3)
    assert job.tags[API_BUDGET] == "shopifyql"

    with pytest.raises(ValueError, match="days_per_run"):
        Plan(date(2026, 7, 1), Load(JOB, "raw_fake"), None, days_per_run=0)


@pytest.mark.usefixtures("env")
def test_a_plain_run_respects_custom_days_per_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        recorder.windows.clear()

        # Four days behind exceeds days_per_run=3 and refuses without reading.
        class Frozen(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:
                assert tz is UTC
                return datetime(2026, 7, 5, 16, tzinfo=UTC)

        monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)
        with pytest.raises(dg.Failure, match="reads at most 3 days"):
            run(defs, instance, None)
        assert recorder.windows == []


@pytest.mark.usefixtures("env")
def test_weekly_refresh_overlaps_consecutive_ticks_without_gaps(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder(), Refresh("weekly"))
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    first = ticked(schedule, datetime(2026, 7, 12, 15, tzinfo=UTC))
    second = ticked(schedule, datetime(2026, 7, 19, 15, tzinfo=UTC))

    assert (first.tags[RANGE_START], first.tags[RANGE_END]) == (
        "2026-07-05",
        "2026-07-12",
    )
    assert (second.tags[RANGE_START], second.tags[RANGE_END]) == (
        "2026-07-12",
        "2026-07-19",
    )


@pytest.mark.usefixtures("env")
def test_weekly_refresh_keeps_larger_rerun_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(
        monkeypatch,
        tmp_path,
        "sources:\n  roster: {history_start: 2026-07-01}\n",
        zone="America/New_York",
    )
    recorder = Recorder()
    source = WindowedSource(NAME, TABLES, recorder.pipeline, recorder.read)
    plan = Plan(
        FIRST,
        Load(JOB, "raw_fake"),
        Refresh("weekly"),
        rerun_days=10,
    )
    defs = partitioned_capture(config, dict(os.environ), source, plan)
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    request = ticked(schedule, datetime(2026, 7, 19, 15, tzinfo=UTC))
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        "2026-07-09",
        "2026-07-19",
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


@pytest.mark.usefixtures("env")
def test_refresh_fills_a_large_gap_oldest_first_a_bounded_span_at_a_time(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [datetime(2026, 7, 2, 16, tzinfo=UTC)]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("daily"))
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        # Days 2 to 14 never loaded: the refresh starts at the first of them
        # and reads at most days_per_run days besides it.
        request = _tick_at(schedule, instance, datetime(2026, 7, 15, 15, tzinfo=UTC))
        assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-05",
        )
        clock[0] = datetime(2026, 7, 15, 15, tzinfo=UTC)
        assert run(
            defs,
            instance,
            (request.tags[RANGE_START], request.tags[RANGE_END]),
        ).success

        following = _tick_at(schedule, instance, datetime(2026, 7, 16, 15, tzinfo=UTC))
        assert (following.tags[RANGE_START], following.tags[RANGE_END]) == (
            "2026-07-06",
            "2026-07-09",
        )

    # Coverage moves on with each filled span, never past a day not yet read.
    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 6, 4, tzinfo=UTC)}

    clock[0] = datetime(2026, 7, 1, 16, tzinfo=UTC)
    bounded_path = tmp_path / "bounded"
    bounded_path.mkdir()
    config = client(
        monkeypatch,
        bounded_path,
        "sources:\n  roster: {history_start: 2026-07-01}\n",
        zone="America/New_York",
    )
    bounded_rec = Recorder()
    bounded_source = WindowedSource(
        NAME, TABLES, bounded_rec.pipeline, bounded_rec.read
    )
    bounded_defs = partitioned_capture(
        config,
        dict(os.environ),
        bounded_source,
        Plan(
            FIRST,
            Load(JOB, "raw_fake"),
            Refresh("daily"),
            rerun_days=7,
            days_per_run=7,
        ),
    )
    bounded_sched = bounded_defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(bounded_sched, dg.ScheduleDefinition)
    with dg.instance_for_test() as instance:
        assert run(bounded_defs, instance, ("2026-07-01", "2026-07-01")).success
        within_cap = _tick_at(
            bounded_sched, instance, datetime(2026, 7, 9, 15, tzinfo=UTC)
        )
        after_partial_predecessor = _tick_at(
            bounded_sched, instance, datetime(2026, 7, 10, 15, tzinfo=UTC)
        )
        beyond_cap = _tick_at(
            bounded_sched, instance, datetime(2026, 7, 11, 15, tzinfo=UTC)
        )

    assert (within_cap.tags[RANGE_START], within_cap.tags[RANGE_END]) == (
        "2026-07-01",
        "2026-07-08",
    )
    assert (
        after_partial_predecessor.tags[RANGE_START],
        after_partial_predecessor.tags[RANGE_END],
    ) == (
        "2026-07-02",
        "2026-07-09",
    )
    # A day never read does not age out of recovery.
    assert (beyond_cap.tags[RANGE_START], beyond_cap.tags[RANGE_END]) == (
        "2026-07-02",
        "2026-07-09",
    )


def _utc_plan(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, at: datetime
) -> tuple[list[datetime], dg.Definitions, dg.ScheduleDefinition]:
    """Freeze partitioned clocks and build a 2-rerun / 7-per-run UTC test plan."""
    clock = [at]

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)
    config = client(
        monkeypatch,
        tmp_path,
        "sources:\n  roster: {history_start: 2026-07-01}\n",
        zone="UTC",
    )
    recorder = Recorder()
    source = WindowedSource(NAME, TABLES, recorder.pipeline, recorder.read)
    defs = partitioned_capture(
        config,
        dict(os.environ),
        source,
        Plan(
            FIRST,
            Load(JOB, "raw_fake"),
            Refresh("daily"),
            rerun_days=2,
            days_per_run=7,
        ),
    )
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)
    return clock, defs, schedule


@pytest.mark.usefixtures("env")
def test_newer_backfill_does_not_hide_earlier_partial_day_from_recovery_or_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, schedule = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 5, 10, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        # July 1-4 complete, July 5 partial (read through 10:00 UTC).
        assert run(defs, instance, ("2026-07-01", "2026-07-05")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 5, 10, tzinfo=UTC)
        }

        # Backfill July 6-8 completely; gap_free must withhold advancing coverage
        # past partial July 5, and July 10 refresh must recover from July 5.
        clock[0] = datetime(2026, 7, 9, 10, tzinfo=UTC)
        assert run(defs, instance, ("2026-07-06", "2026-07-08")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 5, 10, tzinfo=UTC)
        }

        clock[0] = datetime(2026, 7, 10, 10, tzinfo=UTC)
        refresh = _tick_at(schedule, instance, clock[0])
        assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
            "2026-07-05",
            "2026-07-10",
        )
        assert run(
            defs, instance, (refresh.tags[RANGE_START], refresh.tags[RANGE_END])
        ).success

    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 10, 10, tzinfo=UTC)}


@pytest.mark.usefixtures("env")
def test_refresh_recovers_when_last_completed_day_immediately_precedes_recovery_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, schedule = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 2, 10, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 2, 0, tzinfo=UTC)
        }

        # July 1 immediately precedes the 7-day recovery window (July 2-8) on July 9,
        # so the tick must pull the start back to July 2 rather than July 7, and
        # a day later July 2 is still the first day never read.
        clock[0] = datetime(2026, 7, 9, 10, tzinfo=UTC)
        refresh = _tick_at(schedule, instance, clock[0])
        assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )
        beyond = _tick_at(schedule, instance, datetime(2026, 7, 10, 10, tzinfo=UTC))
        assert (beyond.tags[RANGE_START], beyond.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )
        assert run(
            defs, instance, (refresh.tags[RANGE_START], refresh.tags[RANGE_END])
        ).success

    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 9, 10, tzinfo=UTC)}


@pytest.mark.usefixtures("env")
def test_partial_table_refresh_caps_coverage_at_unselected_tables_last_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, _ = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 10, 9, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-10")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 10, 9, tzinfo=UTC)
        }

        clock[0] = datetime(2026, 7, 10, 13, tzinfo=UTC)
        assert run(defs, instance, ("2026-07-10", "2026-07-10"), [EVENTS]).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 10, 9, tzinfo=UTC)
        }

        assert run(defs, instance, ("2026-07-10", "2026-07-10"), [OTHERS]).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 10, 13, tzinfo=UTC)
        }


@pytest.mark.usefixtures("env")
def test_refresh_recovers_missing_history_start_when_later_days_loaded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, schedule = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 5, 10, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-02", "2026-07-04")).success
        assert coverage(database(tmp_path)) == {}

        refresh = _tick_at(schedule, instance, clock[0])
        assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
            "2026-07-01",
            "2026-07-05",
        )
        assert run(
            defs, instance, (refresh.tags[RANGE_START], refresh.tags[RANGE_END])
        ).success

    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 5, 10, tzinfo=UTC)}


@pytest.mark.usefixtures("env")
def test_refresh_recovers_missing_day_when_preceding_partition_is_partial(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, schedule = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 1, 10, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 1, 10, tzinfo=UTC)
        }

        # While July 1 preceding the 7-day window is partial, missed days in
        # the window still recover, and on July 10 too: they never age out.
        clock[0] = datetime(2026, 7, 9, 10, tzinfo=UTC)
        before_gap = _tick_at(schedule, instance, clock[0])
        assert (before_gap.tags[RANGE_START], before_gap.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )
        later = _tick_at(schedule, instance, datetime(2026, 7, 10, 10, tzinfo=UTC))
        assert (later.tags[RANGE_START], later.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )

        # Skip July 2 while July 1 preceding the 7-day window is partial.
        assert run(defs, instance, ("2026-07-03", "2026-07-08")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 1, 10, tzinfo=UTC)
        }

        refresh = _tick_at(schedule, instance, clock[0])
        assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )
        assert run(
            defs, instance, (refresh.tags[RANGE_START], refresh.tags[RANGE_END])
        ).success

    # Coverage remains withheld until July 1 is backfilled completely.
    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 1, 10, tzinfo=UTC)}


@pytest.mark.usefixtures("env")
def test_refresh_recovers_earlier_gap_when_only_today_is_materialized(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock, defs, schedule = _utc_plan(
        monkeypatch, tmp_path, datetime(2026, 7, 8, 10, tzinfo=UTC)
    )

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-08", "2026-07-08")).success
        assert coverage(database(tmp_path)) == {}

        refresh = _tick_at(schedule, instance, clock[0])
        assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
            "2026-07-01",
            "2026-07-08",
        )
        assert run(
            defs, instance, (refresh.tags[RANGE_START], refresh.tags[RANGE_END])
        ).success

    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 8, 10, tzinfo=UTC)}
