"""Paired narrow refresh, daily audit and weekly audit schedules (ADR 0077)."""

from datetime import UTC, datetime, time
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import Audit, Audits, Refresh
from analytics_client_config.run_tags import (
    DAILY_AUDIT_ROLE,
    REFRESH_ROLE,
    SCHEDULE_ROLE,
    TIME_SETTING,
    WEEKLY_AUDIT_ROLE,
)

from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_HOUR,
    REFRESH_PRIORITY,
)
from analytics_ingestion.kit.incremental import READ_FROM
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from tests.dagster_runs import tick as evaluate_schedule
from tests.source_environment import write_settings
from tests.test_partitioned import (
    EVENTS,
    JOB,
    LISTS,
    OTHERS,
    SNAPSHOT,
    TABLES,
    Recorder,
    definitions,
    run,
    ticked,
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)


def _schedules(defs: dg.Definitions) -> dict[str, dg.ScheduleDefinition]:
    return {
        s.name: s for s in defs.schedules or [] if isinstance(s, dg.ScheduleDefinition)
    }


@pytest.mark.usefixtures("env")
def test_sub_daily_windowed_source_pairs_narrow_refresh_with_daily_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, SNAPSHOT)),
        Refresh("hourly"),
    )
    schedules = _schedules(defs)
    assert set(schedules) == {
        "fake_refresh_schedule",
        "fake_daily_audit_schedule",
    }
    refresh = schedules["fake_refresh_schedule"]
    daily = schedules["fake_daily_audit_schedule"]

    assert refresh.tags[SCHEDULE_ROLE] == REFRESH_ROLE
    assert daily.tags == {
        "analytics/calendar": "{}",
        SCHEDULE_ROLE: DAILY_AUDIT_ROLE,
        TIME_SETTING: "sources.roster.schedule.audits.daily.at",
    }
    assert refresh.default_status == dg.DefaultScheduleStatus.STOPPED
    assert daily.execution_timezone == "America/New_York"
    assert str(daily.cron_schedule).endswith(f" {REFRESH_HOUR} * * *")
    assert (refresh.description or "").strip()
    assert (daily.description or "").strip()

    at = datetime(2026, 7, 10, 15, tzinfo=UTC)
    refresh_req = ticked(refresh, at)
    assert refresh_req.asset_selection == [EVENTS, OTHERS]
    assert (refresh_req.tags[RANGE_START], refresh_req.tags[RANGE_END]) == (
        "2026-07-10",
        "2026-07-10",
    )
    assert refresh_req.tags["dagster/priority"] == REFRESH_PRIORITY["dagster/priority"]

    daily_req = ticked(daily, at)
    assert daily_req.asset_selection is None
    assert READ_FROM not in daily_req.tags
    assert (daily_req.tags[RANGE_START], daily_req.tags[RANGE_END]) == (
        "2026-07-09",
        "2026-07-10",
    )
    assert daily_req.tags["dagster/priority"] == BACKGROUND_PRIORITY["dagster/priority"]

    # Refresh skips while a job run is active; daily audit queues behind it.
    busy_refresh = evaluate_schedule(refresh, at, running=JOB)
    assert busy_refresh.requests == []
    assert busy_refresh.skip_message is not None
    busy_audit = evaluate_schedule(daily, at, running=JOB)
    assert len(busy_audit.requests) == 1


@pytest.mark.usefixtures("env")
def test_midnight_boundary_recovery_and_audit_time_overrides(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source_recorder = Recorder((*TABLES, SNAPSHOT), weekly=frozenset({"lists"}))
    source_recorder.weekly_rereads = {"others": 5}
    defs = definitions(
        monkeypatch,
        tmp_path,
        source_recorder,
        Refresh(
            "hourly",
            audits=Audits(daily=Audit(at=time(4, 15)), weekly=Audit(at=time(2, 45))),
        ),
    )
    schedules = _schedules(defs)
    assert set(schedules) == {
        "fake_refresh_schedule",
        "fake_daily_audit_schedule",
        "fake_weekly_audit_schedule",
    }
    refresh = schedules["fake_refresh_schedule"]
    daily = schedules["fake_daily_audit_schedule"]
    weekly = schedules["fake_weekly_audit_schedule"]

    assert daily.cron_schedule == "15 4 * * *"
    assert weekly.cron_schedule == "45 2 * * 0"
    assert weekly.tags == {
        "analytics/calendar": "{}",
        SCHEDULE_ROLE: WEEKLY_AUDIT_ROLE,
        TIME_SETTING: "sources.roster.schedule.audits.weekly.at",
    }

    clock = [datetime(2026, 7, 10, 2, tzinfo=UTC)]  # 22:00 New York on July 9

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return clock[0]

    monkeypatch.setattr("analytics_ingestion.kit.partitioned.datetime", Frozen)

    # Simulate an incomplete day before midnight (run at 22:00 New York on July 9).
    with dg.instance_for_test() as instance:
        assert run(
            defs, instance, ("2026-07-09", "2026-07-09"), [EVENTS, OTHERS]
        ).success
        clock[0] = datetime(2026, 7, 10, 5, tzinfo=UTC)  # 01:00 New York on July 10
        after_midnight = clock[0]
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=after_midnight
        ) as context:
            [req] = refresh.evaluate_tick(context).run_requests or []
        assert req.asset_selection == [EVENTS, OTHERS]
        assert (req.tags[RANGE_START], req.tags[RANGE_END]) == (
            "2026-07-09",
            "2026-07-10",
        )

    # Daily audit excludes weekly snapshots and queues; weekly audit queues too.
    daily_req = ticked(daily, datetime(2026, 7, 10, 15, tzinfo=UTC))
    assert set(daily_req.asset_selection or []) == {EVENTS, OTHERS}
    busy_weekly = evaluate_schedule(
        weekly, datetime(2026, 7, 10, 15, tzinfo=UTC), running=JOB
    )
    assert len(busy_weekly.requests) == 1
    assert (
        busy_weekly.requests[0].tags["dagster/priority"]
        == BACKGROUND_PRIORITY["dagster/priority"]
    )
    assert set(busy_weekly.requests[0].asset_selection or []) == {LISTS, OTHERS}


@pytest.mark.usefixtures("env")
def test_snapshot_and_timed_refreshes_have_no_daily_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    snap_defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((SNAPSHOT,)),
        Refresh("hourly"),
    )
    assert set(_schedules(snap_defs)) == {"fake_refresh_schedule"}

    daily_defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, SNAPSHOT)),
        Refresh("daily"),
    )
    assert set(_schedules(daily_defs)) == {"fake_refresh_schedule"}

    weekly_only_defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, SNAPSHOT), weekly=frozenset({"lists"})),
        Refresh("weekly"),
    )
    schedules = _schedules(weekly_only_defs)
    assert set(schedules) == {"fake_refresh_schedule", "fake_weekly_audit_schedule"}
    assert str(schedules["fake_weekly_audit_schedule"].cron_schedule).endswith(
        f" {NIGHTLY_HOUR} * * 0"
    )


@pytest.mark.usefixtures("env")
def test_audit_schedules_start_on_and_run_only_while_the_refresh_is_on(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(
        monkeypatch,
        tmp_path,
        Recorder((*TABLES, SNAPSHOT), weekly=frozenset({"lists"})),
        Refresh("hourly"),
    )
    schedules = _schedules(defs)
    at = datetime(2026, 7, 10, 15, tzinfo=UTC)
    assert (
        schedules["fake_refresh_schedule"].default_status
        == dg.DefaultScheduleStatus.STOPPED
    )
    for name in ("fake_daily_audit_schedule", "fake_weekly_audit_schedule"):
        audit = schedules[name]
        assert audit.default_status == dg.DefaultScheduleStatus.RUNNING
        with (
            dg.instance_for_test() as instance,
            dg.build_schedule_context(
                instance=instance, scheduled_execution_time=at
            ) as context,
        ):
            off = audit.evaluate_tick(context)
            with dg.ScheduleEvaluationContext(
                instance.get_ref(), at, None, "repo", name
            ) as manual:
                [request] = audit.evaluate_tick(manual).run_requests or []
            assert (
                request.asset_selection
                == evaluate_schedule(audit, at).requests[0].asset_selection
            )
            assert not audit.evaluate_tick(context).run_requests
        assert not off.run_requests
        assert off.skip_message == "fake_refresh_schedule is off"
        assert len(evaluate_schedule(audit, at).requests) == 1
