"""The reference Dagster consumer of a windowed source: one asset per table,
partitions, runs, schedule and coverage, proven with a source that records
the windows it is asked for."""

from __future__ import annotations

import os
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import dlt
import pytest
from analytics_client_config import Refresh
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import (
    RANGE_END,
    RANGE_START,
    READ_FROM,
    Plan,
    partitioned_capture,
)
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.windowed import Table, WindowedSource
from tests.client_files import client
from tests.duckdb_reads import coverage, raw_rows
from tests.source_environment import write_settings

FIRST = date(2026, 7, 1)
FIRST_INSTANT = datetime(2026, 7, 1, 4, tzinfo=UTC)  # Midnight in New York.
NAME = "roster"  # Any listed source with a settings file will do.
JOB = "fake_load"
EVENTS = dg.AssetKey(["raw", NAME, "events"])
OTHERS = dg.AssetKey(["raw", NAME, "others"])
LISTS = dg.AssetKey(["raw", NAME, "lists"])
TABLES = tuple(
    Table(name, ("day",), "day", f"Fake {name}.") for name in ("events", "others")
)
SNAPSHOT = Table("lists", ("id",), None, "A fake snapshot.")


class Recorder:
    def __init__(
        self,
        tables: tuple[Table, ...] = TABLES,
        first: date | None = FIRST,
        *,
        incremental: bool = False,
    ) -> None:
        self.tables = tables
        self.first = first
        # Plan.incremental for the definitions built on this source.
        self.incremental = incremental
        self.windows: list[tuple[datetime, datetime]] = []

    def pipeline(self, env: Mapping[str, str]) -> Pipeline:
        return target(env, NAME).source_pipeline("raw_fake")

    def read(
        self, _env: Mapping[str, str], start: datetime, end: datetime
    ) -> DltSource:
        self.windows.append((start, end))
        day = {"day": start.date().isoformat()}

        tables = self.tables

        @dlt.source(name="fake")
        def fake() -> Iterator[object]:
            for table in tables:
                if table.windowed:
                    # A table filtered on an instant has one, as kit.prune needs.
                    at = {"at": start} if table.window_field == "at" else {}
                    yield dlt.resource(
                        [{**day, **at}],
                        name=table.name,
                        primary_key="day",
                        write_disposition="merge",
                    )
                else:
                    # A pruning snapshot lists the key of what it prunes.
                    row = {"id": 1, **(day if table.prunes else {})}
                    yield dlt.resource(
                        [row], name=table.name, write_disposition="replace"
                    )

        return fake()


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
    found = write_settings(tmp_path)
    for name, value in found.items():
        monkeypatch.setenv(name, value)
    return found


def definitions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    recorder: Recorder,
    schedule: Refresh | None = None,
) -> dg.Definitions:
    config = client(
        monkeypatch,
        tmp_path,
        "sources:\n  roster: {history_start: 2026-07-01}\n",
        zone="America/New_York",
    )
    source = WindowedSource(NAME, recorder.tables, recorder.pipeline, recorder.read)
    plan = Plan(
        recorder.first,
        Load(JOB, "raw_fake"),
        schedule,
        incremental=recorder.incremental,
    )
    return partitioned_capture(config, dict(os.environ), source, plan)


def run(
    defs: dg.Definitions,
    instance: dg.DagsterInstance,
    days: tuple[str, str] | None,
    tables: list[dg.AssetKey] | None = None,
) -> dg.ExecuteInProcessResult:
    tags: dict[str, str] = {}
    if days is not None:
        tags = {RANGE_START: days[0], RANGE_END: days[1]}
    return defs.resolve_job_def(JOB).execute_in_process(
        instance=instance, tags=tags, asset_selection=tables
    )


def materialized(
    result: dg.ExecuteInProcessResult,
) -> dict[dg.AssetKey | None, object]:
    """Each table's rows, by asset."""
    return {
        event.asset_key: event.materialization.metadata["dagster/row_count"].value
        for event in result.get_asset_materialization_events()
    }


def database(tmp_path: Path) -> Path:
    return tmp_path / "state" / NAME / "local" / f"{NAME}.duckdb"


@pytest.mark.usefixtures("env")
def test_a_range_of_days_reads_as_one_window_in_the_reporting_zone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        result = run(defs, instance, ("2026-07-01", "2026-07-03"))

    assert result.success
    assert recorder.windows == [
        (datetime(2026, 7, 1, 4, tzinfo=UTC), datetime(2026, 7, 4, 4, tzinfo=UTC))
    ]
    assert materialized(result) == {EVENTS: 1, OTHERS: 1}


@pytest.mark.usefixtures("env")
def test_selecting_one_table_asset_loads_only_that_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder())
    with dg.instance_for_test() as instance:
        result = run(defs, instance, ("2026-07-01", "2026-07-01"), [EVENTS])

    assert result.success
    assert [e.asset_key for e in result.get_asset_materialization_events()] == [EVENTS]
    tables = raw_rows(
        database(tmp_path),
        "select table_name from information_schema.tables "
        "where table_schema = 'raw_fake' and table_name not like '_dlt%'",
    )
    assert tables == [("events",)]


@pytest.mark.usefixtures("env")
def test_coverage_is_claimed_only_once_no_table_misses_an_earlier_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder())
    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-03", "2026-07-03")).success
        assert coverage(database(tmp_path)) == {}

        # Only one table has the earlier days, so the source has a gap.
        assert run(defs, instance, ("2026-07-01", "2026-07-02"), [EVENTS]).success
        assert run(defs, instance, ("2026-07-03", "2026-07-03")).success
        assert coverage(database(tmp_path)) == {}

        assert run(defs, instance, ("2026-07-01", "2026-07-02"), [OTHERS]).success
        assert run(defs, instance, ("2026-07-03", "2026-07-03")).success

    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 4, 4, tzinfo=UTC)}
    assert raw_rows(database(tmp_path), "select count(*) from raw_fake.events") == [
        (2,)
    ]


@pytest.mark.usefixtures("env")
def test_today_reads_only_up_to_the_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    defs = definitions(monkeypatch, tmp_path, recorder)
    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    with dg.instance_for_test() as instance:
        before = datetime.now(UTC).replace(microsecond=0)
        assert run(defs, instance, (today, today)).success

    [(start, end)] = recorder.windows
    assert start < before <= end <= datetime.now(UTC)


@pytest.mark.usefixtures("env")
def test_the_job_is_startable_serialized_and_may_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder())
    tags = defs.resolve_job_def(JOB).tags

    assert tags[EXCLUSIVE_RESOURCE] == NAME
    assert tags["analytics/dataset"] == "raw_fake"
    assert STARTABLE.items() <= tags.items()
    assert "dagster/retry_on_asset_or_op_failure" not in tags
    assert list(defs.schedules or []) == []


@pytest.mark.usefixtures("env")
def test_the_jobs_steps_take_turns_on_the_one_pipeline(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # The windowed and snapshot steps write one dlt pipeline and destination;
    # run at once, one step's load moved the other's package files.
    defs = definitions(monkeypatch, tmp_path, Recorder((*TABLES, SNAPSHOT)))
    assert defs.resolve_job_def(JOB).executor_def is dg.in_process_executor


@pytest.mark.usefixtures("env")
def test_a_refresh_reads_today_and_the_days_before_it_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder(), Refresh("hourly"))
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.name == "fake_refresh_schedule"
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert schedule.execution_timezone == "America/New_York"
    assert (
        schedule.tags["analytics/cadence-setting"] == "sources.roster.schedule.refresh"
    )

    # Closing the context releases the instance Dagster binds to it.
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 7, 10, 15, tzinfo=UTC),
        ) as context,
    ):
        data = schedule.evaluate_tick(context)

    [request] = data.run_requests or []
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        "2026-07-09",
        "2026-07-10",
    )


def test_an_unlisted_source_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    config = client(monkeypatch, tmp_path)
    source = WindowedSource(NAME, TABLES, Recorder().pipeline, Recorder().read)
    plan = Plan(FIRST, Load(JOB, "raw_fake"), None)
    assert list(partitioned_capture(config, env, source, plan).assets or []) == []


@pytest.mark.usefixtures("env")
def test_a_refresh_of_days_also_reads_each_snapshot_table_in_full(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder((*TABLES, SNAPSHOT))
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        before = datetime.now(UTC).replace(microsecond=0)
        result = run(defs, instance, ("2026-07-01", "2026-07-01"))
        snapshot = instance.get_latest_materialization_event(LISTS)

    assert result.success
    assert materialized(result) == {EVENTS: 1, OTHERS: 1, LISTS: 1}
    assert snapshot is not None
    assert snapshot.asset_materialization is not None
    assert snapshot.asset_materialization.partition is None
    # The day's window, then the snapshot's: the first day up to the run.
    day, whole = sorted(recorder.windows)
    assert day == (FIRST_INSTANT, datetime(2026, 7, 2, 4, tzinfo=UTC))
    assert whole[0] == FIRST_INSTANT
    assert before <= whole[1] <= datetime.now(UTC)


@pytest.mark.usefixtures("env")
def test_a_snapshot_table_loads_on_its_own_without_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder((*TABLES, SNAPSHOT)))
    with dg.instance_for_test() as instance:
        result = run(defs, instance, None, [LISTS])

    assert result.success
    assert materialized(result) == {LISTS: 1}
    assert raw_rows(database(tmp_path), "select id from raw_fake.lists") == [(1,)]


@pytest.mark.usefixtures("env")
def test_coverage_waits_for_every_snapshot_table_and_counts_from_its_load(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder((*TABLES, SNAPSHOT)))
    with dg.instance_for_test() as instance:
        assert run(
            defs, instance, ("2026-07-01", "2026-07-01"), [EVENTS, OTHERS]
        ).success
        assert coverage(database(tmp_path)) == {}

        assert run(defs, instance, None, [LISTS]).success
        loaded = datetime.now(UTC)
        assert run(
            defs, instance, ("2026-07-02", "2026-07-02"), [EVENTS, OTHERS]
        ).success

    # The days end before the snapshot's load, so they bound the claim.
    assert coverage(database(tmp_path)) == {NAME: datetime(2026, 7, 3, 4, tzinfo=UTC)}
    assert loaded > datetime(2026, 7, 3, 4, tzinfo=UTC)


@pytest.mark.usefixtures("env")
def test_a_snapshot_source_runs_unpartitioned_and_claims_its_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder((SNAPSHOT,)), Refresh("daily"))
    with dg.instance_for_test() as instance:
        before = datetime.now(UTC).replace(microsecond=0)
        assert run(defs, instance, None).success

    [(source, claim)] = coverage(database(tmp_path)).items()
    assert source == NAME
    assert before <= claim <= datetime.now(UTC)
    assert defs.resolve_job_def(JOB).partitions_def is None

    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 7, 10, 15, tzinfo=UTC),
        ) as context,
    ):
        data = schedule.evaluate_tick(context)

    [request] = data.run_requests or []
    assert RANGE_START not in request.tags


@pytest.mark.usefixtures("env")
def test_a_snapshot_source_needs_no_first_day_and_reads_from_the_epoch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder((SNAPSHOT,), first=None)
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        assert run(defs, instance, None).success

    [(start, _)] = recorder.windows
    assert start == datetime(1970, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="no first day"):
        _ = definitions(monkeypatch, tmp_path, Recorder(first=None))


CHANGES = Table("changes", ("day",), "at", "Fake changes.")
PRUNING = Table("ids", ("day",), None, "Every fake key.", prunes="changes")
IDS = dg.AssetKey(["raw", NAME, "ids"])
CHANGED = dg.AssetKey(["raw", NAME, "changes"])


def today() -> str:
    return datetime.now(ZoneInfo("America/New_York")).date().isoformat()


def windows(request: dg.RunRequest) -> dict[str, str]:
    """The tags of ``request`` that choose what its run reads."""
    chosen = (RANGE_START, RANGE_END, READ_FROM)
    return {name: str(value) for name, value in request.tags.items() if name in chosen}


def refresh(defs: dg.Definitions, instance: dg.DagsterInstance) -> dg.RunRequest:
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    now = datetime.now(UTC) + timedelta(minutes=1)
    with dg.build_schedule_context(
        instance=instance, scheduled_execution_time=now
    ) as context:
        [request] = schedule.evaluate_tick(context).run_requests or []
    return request


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_on_from_the_last_read_of_today(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # From yesterday, so the first refresh leaves no day unread.
    yesterday = date.fromisoformat(today()) - timedelta(days=1)
    recorder = Recorder((*TABLES, CHANGES, PRUNING), yesterday, incremental=True)
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("every_5_minutes"))
    with dg.instance_for_test() as instance:
        # The day's first refresh reads the day before and every table.
        first = refresh(defs, instance)
        assert first.asset_selection is None
        assert READ_FROM not in first.tags
        assert first.tags[RANGE_END] == today()
        assert first.tags[RANGE_START] < today()
        result = defs.resolve_job_def(JOB).execute_in_process(
            instance=instance, tags=windows(first)
        )
        assert result.success
        # Windowed tables load first, then the snapshot.
        read = recorder.windows[0][1]

        later = refresh(defs, instance)
        assert later.asset_selection == [EVENTS, OTHERS, CHANGED]
        assert (later.tags[RANGE_START], later.tags[RANGE_END]) == (today(), today())
        since = datetime.fromisoformat(later.tags[READ_FROM])
        assert since == read - timedelta(minutes=5)
        result = defs.resolve_job_def(JOB).execute_in_process(
            instance=instance,
            tags=windows(later),
            asset_selection=later.asset_selection,
        )
        assert result.success
        assert recorder.windows[-1][0] == since

    # The ID snapshot only prunes, so coverage does not wait for it.
    [(source, claim)] = coverage(database(tmp_path)).items()
    assert (source, claim) == (NAME, recorder.windows[-1][1])


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_in_full_while_a_table_missed_today(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, CHANGES, PRUNING), incremental=True),
        Refresh("every_5_minutes"),
    )
    with dg.instance_for_test() as instance:
        assert run(
            defs, instance, (today(), today()), [EVENTS, OTHERS, CHANGED]
        ).success
        # The ID snapshot was never read, so the refresh reads every table.
        assert refresh(defs, instance).asset_selection is None
        assert run(defs, instance, None, [IDS]).success
        assert refresh(defs, instance).asset_selection == [EVENTS, OTHERS, CHANGED]
