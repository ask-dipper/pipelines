"""Plain runs of a windowed source, with no days: a run started by hand
without a schedule catches up from the last loaded day, or refuses and
points to a history load (``kit.partitioned``)."""

from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest

from analytics_ingestion.kit.incremental import read_on_from
from analytics_ingestion.kit.plan import Days, NeedsHistory, catch_up
from tests.duckdb_reads import coverage
from tests.source_environment import write_settings
from tests.test_partitioned import (
    EVENTS,
    JOB,
    LISTS,
    NAME,
    OTHERS,
    SNAPSHOT,
    TABLES,
    Recorder,
    database,
    definitions,
    materialized,
    run,
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
    found = write_settings(tmp_path)
    for name, value in found.items():
        monkeypatch.setenv(name, value)
    return found


ZONE = ZoneInfo("America/New_York")


def _days_before_today(count: int) -> list[str]:
    """``count`` days, oldest first, ending the day before today."""
    today = datetime.now(ZONE).date()
    return [(today - timedelta(days=n)).isoformat() for n in range(count, 0, -1)]


def _start_of(day: str) -> datetime:
    return datetime.combine(date.fromisoformat(day), time(), ZONE).astimezone(UTC)


def plain_run(
    defs: dg.Definitions,
    instance: dg.DagsterInstance,
    tables: list[dg.AssetKey] | None = None,
) -> dg.ExecuteInProcessResult:
    """A run with no days, as load.start without a schedule starts."""
    return defs.resolve_job_def(JOB).execute_in_process(
        instance=instance, asset_selection=tables, raise_on_error=False
    )


@pytest.mark.usefixtures("env")
def test_a_plain_run_catches_up_from_the_last_loaded_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder()
    defs = definitions(monkeypatch, tmp_path, recorder)
    loaded = _days_before_today(3)
    today = datetime.now(ZONE).date().isoformat()
    with dg.instance_for_test() as instance:
        assert run(defs, instance, (loaded[0], loaded[-1])).success
        recorder.windows.clear()
        before = datetime.now(UTC).replace(microsecond=0)
        result = plain_run(defs, instance)
        days = {
            key: instance.get_materialized_partitions(key) for key in (EVENTS, OTHERS)
        }

    assert result.success
    assert not [
        e
        for e in result.all_events
        if e.event_type == dg.DagsterEventType.ASSET_FAILED_TO_MATERIALIZE
    ]
    [(start, end)] = recorder.windows
    # The last loaded day was yesterday; one day before it is read again.
    assert start == _start_of(loaded[-2])
    assert before <= end <= datetime.now(UTC)
    assert days[EVENTS] == days[OTHERS] == {*loaded, today}
    events = [e.materialization for e in result.get_asset_materialization_events()]
    assert {e.partition for e in events} == {loaded[-2], loaded[-1], today}
    counted = [e for e in events if "dagster/row_count" in e.metadata]
    assert {e.partition for e in counted} == {today}


@pytest.mark.usefixtures("env")
@pytest.mark.parametrize("behind", [None, 8])
def test_a_plain_run_that_needs_history_refuses_before_it_reads(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, behind: int | None
) -> None:
    recorder = Recorder((*TABLES, SNAPSHOT))
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        if behind is not None:
            # The last day loaded is ``behind`` days before today.
            day = _days_before_today(behind)[0]
            assert run(defs, instance, (day, day), [EVENTS, OTHERS]).success
            recorder.windows.clear()
        result = plain_run(defs, instance)

    assert not result.success
    assert recorder.windows == []
    failures = result.get_step_failure_events()
    assert len(failures) == 2
    reason = "has never loaded its days" if behind is None else "8 days behind"
    for failure in failures:
        message = failure.step_failure_data.error
        assert message is not None
        assert JOB in message.message
        assert reason in message.message
        assert "history load" in message.message
    assert not [e for e in result.all_events if e.is_step_up_for_retry]


@pytest.mark.usefixtures("env")
def test_a_plain_run_of_only_snapshot_tables_needs_no_days(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(monkeypatch, tmp_path, Recorder((*TABLES, SNAPSHOT)))
    with dg.instance_for_test() as instance:
        result = plain_run(defs, instance, [LISTS])

    assert result.success
    assert materialized(result) == {LISTS: 1}


@pytest.mark.usefixtures("env")
def test_an_incremental_refresh_reads_on_after_a_catch_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = Recorder(incremental=True)
    defs = definitions(monkeypatch, tmp_path, recorder)
    loaded = _days_before_today(2)
    today = datetime.now(ZONE).date().isoformat()
    with dg.instance_for_test() as instance:
        assert run(defs, instance, (loaded[0], loaded[-1])).success
        recorder.windows.clear()
        assert plain_run(defs, instance).success
        # No READ_FROM in a plain run: it reads whole days.
        [(start, _)] = recorder.windows
        assert start == _start_of(loaded[0])
        since = read_on_from(instance, [EVENTS, OTHERS], (today, _start_of(today)))
        assert since is not None
        recorder.windows.clear()
        assert run(defs, instance, (today, today)).success


@pytest.mark.usefixtures("env")
def test_a_catch_up_claims_coverage_only_without_a_gap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = _days_before_today(5)
    recorder = Recorder((*TABLES, SNAPSHOT), first=date.fromisoformat(loaded[0]))
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        # EVENTS misses the first two days: an earlier gap.
        assert run(defs, instance, (loaded[0], loaded[-1]), [OTHERS]).success
        assert run(defs, instance, (loaded[2], loaded[-1]), [EVENTS]).success
        assert run(defs, instance, None, [LISTS]).success
        assert plain_run(defs, instance).success
        assert coverage(database(tmp_path)) == {}

        assert run(defs, instance, (loaded[0], loaded[1]), [EVENTS]).success
        assert plain_run(defs, instance).success

    [(source, claim)] = coverage(database(tmp_path)).items()
    assert source == NAME
    # Held back to a snapshot read made today, before the run's end.
    assert _start_of(loaded[-1]) < claim <= datetime.now(UTC)


def _read_all_of(
    instance: dg.DagsterInstance, daily: dg.DailyPartitionsDefinition, *days: str
) -> None:
    """Record EVENTS as read through the end of each of ``days``."""
    for day in days:
        end = daily.time_window_for_partition_key(day).end.astimezone(UTC)
        instance.report_runless_asset_event(
            dg.AssetMaterialization(
                EVENTS, partition=day, metadata={"window_end": end.isoformat()}
            )
        )


def test_catch_up_reads_at_most_a_week() -> None:
    daily = dg.DailyPartitionsDefinition(
        start_date="2026-07-01", timezone="America/New_York", end_offset=1
    )
    days = Days(daily, 1, {"events": EVENTS, "others": OTHERS})
    now = datetime(2026, 7, 20, 15, tzinfo=UTC)

    with dg.instance_for_test() as instance:
        _read_all_of(instance, daily, "2026-07-13")
        # Seven days after the 13th, through the 20th, today.
        assert catch_up(instance, days, [EVENTS], now) == ("2026-07-12", "2026-07-20")
        _read_all_of(instance, daily, "2026-07-20")
        # The 14th to the 19th were skipped: the run starts at the first of them.
        assert catch_up(instance, days, [EVENTS], now) == ("2026-07-14", "2026-07-20")

    with dg.instance_for_test() as instance:
        _read_all_of(instance, daily, "2026-07-12")
        with pytest.raises(NeedsHistory, match="8 days behind"):
            _ = catch_up(instance, days, [EVENTS], now)
        with pytest.raises(NeedsHistory, match="never loaded"):
            _ = catch_up(instance, days, [EVENTS, OTHERS], now)

    with dg.instance_for_test() as instance:
        _read_all_of(instance, daily, "2026-07-02", "2026-07-19")
        # A hole too old to read with the days since names its first day.
        with pytest.raises(NeedsHistory, match="has not read all of 2026-07-03"):
            _ = catch_up(instance, days, [EVENTS], now)

    with dg.instance_for_test() as instance:
        # A read of the 13th that stopped before the day ended.
        instance.report_runless_asset_event(
            dg.AssetMaterialization(EVENTS, partition="2026-07-13")
        )
        _read_all_of(instance, daily, "2026-07-20")
        # The run starts at the day cut short, before the skipped ones.
        assert catch_up(instance, days, [EVENTS], now) == ("2026-07-13", "2026-07-20")
