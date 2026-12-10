"""The reference Dagster consumer's incremental refresh: a day's first tick
reads in full, and each later one reads the windowed tables on from the last
read of today."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest
from analytics_client_config import Refresh

from analytics_ingestion.kit.dagster import BACKGROUND_PRIORITY, Load
from analytics_ingestion.kit.incremental import READ_FROM
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import Table, WindowedSource
from tests.client_files import client
from tests.dagster_runs import turn_on_refresh
from tests.duckdb_reads import coverage
from tests.source_environment import write_settings
from tests.test_partitioned import (
    EVENTS,
    JOB,
    NAME,
    OTHERS,
    TABLES,
    Recorder,
    database,
    definitions,
    run,
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)


CHANGES = Table("changes", ("day",), "at", "Fake changes.")
PRUNING = Table("ids", ("day",), None, "Every fake key.", prunes="changes")
IDS = dg.AssetKey(["raw", NAME, "ids"])
CHANGED = dg.AssetKey(["raw", NAME, "changes"])


ZONE = ZoneInfo("America/New_York")


def today() -> str:
    return datetime.now(ZONE).date().isoformat()


def windows(request: dg.RunRequest) -> dict[str, str]:
    """The tags of ``request`` that choose what its run reads."""
    chosen = (RANGE_START, RANGE_END, READ_FROM)
    return {name: str(value) for name, value in request.tags.items() if name in chosen}


def refreshed(
    defs: dg.Definitions,
    instance: dg.DagsterInstance,
    name: str = "fake_refresh_schedule",
) -> dg.RunRequest:
    schedule = defs.resolve_schedule_def(name)
    assert isinstance(schedule, dg.ScheduleDefinition)
    now = datetime.now(UTC) + timedelta(minutes=1)
    with dg.build_schedule_context(
        instance=instance, scheduled_execution_time=now
    ) as context:
        turn_on_refresh(instance, schedule)
        [request] = schedule.evaluate_tick(context).run_requests or []
    return request


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_on_from_the_last_read_of_today(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    yesterday = date.fromisoformat(today()) - timedelta(days=1)
    recorder = Recorder((*TABLES, CHANGES, PRUNING), yesterday, incremental=True)
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("every_5_minutes"))
    with dg.instance_for_test() as instance:
        assert run(
            defs,
            instance,
            (yesterday.isoformat(), yesterday.isoformat()),
            [EVENTS, OTHERS, CHANGED],
        ).success
        # Sub-daily refresh reads today's windowed tables only (snapshots run
        # on the daily audit schedule).
        first = refreshed(defs, instance)
        assert first.asset_selection == [EVENTS, OTHERS, CHANGED]
        assert READ_FROM not in first.tags
        assert (first.tags[RANGE_START], first.tags[RANGE_END]) == (today(), today())
        result = defs.resolve_job_def(JOB).execute_in_process(
            instance=instance,
            tags=windows(first),
            asset_selection=first.asset_selection,
        )
        assert result.success
        read = recorder.windows[-1][1]

        later = refreshed(defs, instance)
        assert later.asset_selection == [EVENTS, OTHERS, CHANGED]
        assert (later.tags[RANGE_START], later.tags[RANGE_END]) == (today(), today())
        since = datetime.fromisoformat(later.tags[READ_FROM])
        # Never before today began, which the overlap reaches just after midnight.
        began = datetime.fromisoformat(today()).replace(tzinfo=ZONE)
        assert since == max(began, read - timedelta(minutes=5))
        result = defs.resolve_job_def(JOB).execute_in_process(
            instance=instance,
            tags=windows(later),
            asset_selection=later.asset_selection,
        )
        assert result.success
        assert recorder.windows[-1][0] == since

        # Daily audit includes the snapshot and rereads yesterday + today in full.
        audit = refreshed(defs, instance, "fake_daily_audit_schedule")
        assert audit.asset_selection is None
        assert READ_FROM not in audit.tags
        assert audit.tags[RANGE_START] == yesterday.isoformat()
        assert audit.tags[RANGE_END] == today()
        assert audit.tags["dagster/priority"] == BACKGROUND_PRIORITY["dagster/priority"]

    # The ID snapshot only prunes, so coverage does not wait for it.
    [(source, claim)] = coverage(database(tmp_path)).items()
    assert (source, claim) == (NAME, recorder.windows[-1][1])


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_in_full_while_a_windowed_table_missed_today(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, CHANGES, PRUNING), incremental=True),
        Refresh("every_5_minutes"),
    )
    with dg.instance_for_test() as instance:
        assert run(defs, instance, (today(), today()), [EVENTS, OTHERS]).success
        # CHANGED has not materialized today yet, so refresh omits READ_FROM.
        missing = refreshed(defs, instance)
        assert missing.asset_selection == [EVENTS, OTHERS, CHANGED]
        assert READ_FROM not in missing.tags
        assert run(defs, instance, (today(), today()), [CHANGED]).success
        # Snapshots do not block narrow incremental refreshes once all windowed
        # tables have read today.
        ready = refreshed(defs, instance)
        assert ready.asset_selection == [EVENTS, OTHERS, CHANGED]
        assert READ_FROM in ready.tags


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_recovers_oldest_recoverable_gap_before_it_ages_out(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [datetime(2026, 7, 2, 10, tzinfo=UTC)]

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
    source = WindowedSource(NAME, TABLES, recorder.read)
    defs = partitioned_capture(
        config,
        dict(os.environ),
        source,
        Plan(
            date(2026, 7, 1),
            Load(JOB, "raw_roster"),
            Refresh("every_5_minutes"),
            rerun_days=1,
            days_per_run=7,
            incremental=True,
        ),
    )
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)

    def tick_at(at: datetime) -> dg.RunRequest:
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=at
        ) as context:
            [req] = schedule.evaluate_tick(context).run_requests or []
        return req

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-02")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 2, 10, tzinfo=UTC)
        }

        clock[0] = datetime(2026, 7, 9, 10, tzinfo=UTC)
        assert run(defs, instance, ("2026-07-03", "2026-07-09")).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 2, 10, tzinfo=UTC)
        }

        clock[0] = datetime(2026, 7, 9, 10, 5, tzinfo=UTC)
        request = tick_at(clock[0])
        assert request.asset_selection == [EVENTS, OTHERS]
        assert request.tags[READ_FROM] == "2026-07-02T09:55:00+00:00"
        assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-09",
        )
        assert (
            defs.resolve_job_def(JOB)
            .execute_in_process(
                instance=instance,
                tags=windows(request),
                asset_selection=request.asset_selection,
            )
            .success
        )
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 9, 10, 5, tzinfo=UTC)
        }

        # Across UTC midnight, the incomplete previous day closes out with READ_FROM.
        clock[0] = datetime(2026, 7, 10, 0, 5, tzinfo=UTC)
        midnight = tick_at(clock[0])
        assert midnight.tags[READ_FROM] == "2026-07-09T10:00:00+00:00"
        assert (midnight.tags[RANGE_START], midnight.tags[RANGE_END]) == (
            "2026-07-09",
            "2026-07-10",
        )


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_in_full_across_an_unmaterialized_gap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [datetime(2026, 7, 3, 23, 55, tzinfo=UTC)]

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
    source = WindowedSource(NAME, TABLES, recorder.read)
    defs = partitioned_capture(
        config,
        dict(os.environ),
        source,
        Plan(
            date(2026, 7, 1),
            Load(JOB, "raw_roster"),
            Refresh("every_5_minutes"),
            rerun_days=1,
            days_per_run=7,
            incremental=True,
        ),
    )
    schedule = defs.resolve_schedule_def("fake_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)
    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        assert run(defs, instance, ("2026-07-03", "2026-07-03")).success
        # 2026-07-02 was never materialized, so recovery starts in full from 00:00.
        clock[0] = datetime(2026, 7, 4, 0, 5, tzinfo=UTC)
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=clock[0]
        ) as context:
            [req] = schedule.evaluate_tick(context).run_requests or []
        assert READ_FROM not in req.tags
        assert (req.tags[RANGE_START], req.tags[RANGE_END]) == (
            "2026-07-02",
            "2026-07-04",
        )
