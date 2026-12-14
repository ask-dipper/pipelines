"""A schedule after a stop reads the current days on every tick and, beside
them, fills what no run read, from the day the last run before the stop cut
short, a bounded span a tick, until coverage moves on."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import Refresh

from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from tests.dagster_runs import turn_on_refresh
from tests.duckdb_reads import coverage
from tests.test_partitioned import (
    EVENTS,
    NAME,
    OTHERS,
    Recorder,
    database,
    definitions,
    env,
    run,
)

__all__ = ["env"]

# The last run before the stop: 16:00 in New York, so July 1 is read in part.
STOPPED = datetime(2026, 7, 1, 20, tzinfo=UTC)


def _freeze(monkeypatch: pytest.MonkeyPatch, clock: list[datetime]) -> None:
    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)


def _ticks(
    schedule: dg.ScheduleDefinition, instance: dg.DagsterInstance, at: datetime
) -> list[dg.RunRequest]:
    with dg.build_schedule_context(
        instance=instance, scheduled_execution_time=at
    ) as context:
        turn_on_refresh(instance, schedule)
        return list(schedule.evaluate_tick(context).run_requests or [])


def _span(request: dg.RunRequest) -> tuple[str, str]:
    return request.tags[RANGE_START], request.tags[RANGE_END]


def _schedule(defs: dg.Definitions, name: str) -> dg.ScheduleDefinition:
    found = defs.resolve_schedule_def(name)
    assert isinstance(found, dg.ScheduleDefinition)
    return found


@pytest.mark.usefixtures("env")
def test_a_stop_fills_from_the_day_cut_short_while_today_is_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [STOPPED]
    _freeze(monkeypatch, clock)
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("daily"))
    schedule = _schedule(defs, "fake_refresh_schedule")

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        # Back on July 15: July 1 again and three days past it, and today.
        clock[0] = datetime(2026, 7, 15, 15, tzinfo=UTC)
        gap, recent = _ticks(schedule, instance, clock[0])
        assert _span(gap) == ("2026-07-01", "2026-07-04")
        assert gap.asset_selection == [EVENTS, OTHERS]
        assert _span(recent) == ("2026-07-14", "2026-07-15")
        spans = [_span(gap), _span(recent)]
        for request in (gap, recent):
            assert run(defs, instance, _span(request)).success
        while len(spans) < 20:
            clock[0] += timedelta(days=1)
            requests = _ticks(schedule, instance, clock[0])
            today = clock[0].date().isoformat()
            assert requests[-1].tags[RANGE_END] == today
            for request in requests:
                spans.append(_span(request))
                assert run(defs, instance, _span(request)).success
            if len(requests) == 1:
                break

    assert ("2026-07-05", "2026-07-08") in spans
    assert len(spans) < 20
    # Every day is read in full but today, so coverage reaches this morning.
    assert coverage(database(tmp_path)) == {NAME: clock[0]}


@pytest.mark.usefixtures("env")
def test_a_recent_day_read_in_part_goes_before_an_old_gap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A gap fills a few days a tick, so a recent day waiting behind it would
    leave the look-back unread, and then no tick would read it again."""
    clock = [STOPPED]
    _freeze(monkeypatch, clock)
    recorder = Recorder()
    recorder.days_per_run = 1
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("daily"))
    schedule = _schedule(defs, "fake_refresh_schedule")

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        # August 5 to 10 read in full, August 11 until its run, and August 12
        # not at all: its run failed.
        clock[0] = datetime(2026, 8, 11, 15, tzinfo=UTC)
        assert run(defs, instance, ("2026-08-05", "2026-08-11")).success
        at = datetime(2026, 8, 13, 15, tzinfo=UTC)
        repair, recent = _ticks(schedule, instance, at)
        with dg.ScheduleEvaluationContext(
            instance.get_ref(), at, None, "repo", schedule.name
        ) as manual:
            [requested] = schedule.evaluate_tick(manual).run_requests or []
            assert _span(requested) == _span(recent)
            assert requested.asset_selection == recent.asset_selection

    assert _span(repair) == ("2026-08-11", "2026-08-11")
    assert _span(recent) == ("2026-08-12", "2026-08-13")


@pytest.mark.usefixtures("env")
def test_a_weekly_refresh_reads_its_week_beside_the_gap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [STOPPED]
    _freeze(monkeypatch, clock)
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("weekly"))
    schedule = _schedule(defs, "fake_refresh_schedule")

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        gap, week = _ticks(schedule, instance, datetime(2026, 7, 26, 15, tzinfo=UTC))

    assert _span(gap) == ("2026-07-01", "2026-07-08")
    assert _span(week) == ("2026-07-19", "2026-07-26")


@pytest.mark.usefixtures("env")
def test_the_daily_audit_leaves_an_old_gap_to_the_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A history load fills an old gap in order; an audit that read it too
    would read the same days twice."""
    clock = [STOPPED]
    _freeze(monkeypatch, clock)
    recorder = Recorder()
    recorder.days_per_run = 3
    defs = definitions(monkeypatch, tmp_path, recorder, Refresh("hourly"))
    audit = _schedule(defs, "fake_daily_audit_schedule")

    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-01")).success
        # Days 8 to 14 loaded again; 2 to 7, before the audit's week, did not.
        clock[0] = datetime(2026, 7, 14, 15, tzinfo=UTC)
        assert run(defs, instance, ("2026-07-08", "2026-07-14")).success
        [request] = _ticks(audit, instance, datetime(2026, 7, 15, 15, tzinfo=UTC))

    assert _span(request) == ("2026-07-14", "2026-07-15")
