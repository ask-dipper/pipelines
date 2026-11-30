"""The reference Dagster consumer's incremental refresh: a day's first tick
reads in full, and each later one reads the windowed tables on from the last
read of today."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest
from analytics_client_config import Refresh

from analytics_ingestion.kit.incremental import READ_FROM
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import Table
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


def refreshed(defs: dg.Definitions, instance: dg.DagsterInstance) -> dg.RunRequest:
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
        first = refreshed(defs, instance)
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
        assert refreshed(defs, instance).asset_selection is None
        assert run(defs, instance, None, [IDS]).success
        assert refreshed(defs, instance).asset_selection == [EVENTS, OTHERS, CHANGED]
