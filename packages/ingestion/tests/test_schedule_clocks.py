"""Clock changes and recovery through Dagster's actual schedule iterator."""

from datetime import UTC, datetime, timedelta
from itertools import takewhile

import dagster as dg
import pytest
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import schedule
from dagster._utils.schedules import schedule_execution_time_iterator

from analytics_ingestion.kit.dagster import ScheduleSpec, cadence_tags, refresh_schedule
from tests.dagster_runs import tick


def _timer(calendar: dict[str, object]) -> dg.ScheduleDefinition:
    settings = {"refresh": "hourly", "calendar": calendar}
    refresh = schedule(Reader("test", "schedule", settings), "sub_hourly")
    spec = ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders")
    return refresh_schedule(spec, refresh, "UTC")


def test_pause_alone_does_not_change_the_daily_clock_after_it_ends() -> None:
    payload = {
        "refresh": "daily",
        "at": "02:30",
        "calendar": {"pauseUntil": "2026-03-08T06:30:00Z"},
    }
    refresh = schedule(Reader("test", "schedule", payload), "hourly")
    spec = ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders")
    timer = refresh_schedule(spec, refresh, "America/New_York")
    assert not tick(timer, datetime(2026, 3, 7, 7, 30, tzinfo=UTC)).requests
    ticks = schedule_execution_time_iterator(
        datetime(2026, 3, 8, 6, tzinfo=UTC).timestamp(),
        timer.cron_schedule,
        timer.execution_timezone,
    )
    first = next(ticks)
    assert first.astimezone(UTC) == datetime(2026, 3, 8, 7, tzinfo=UTC)
    assert tick(timer, first).requests


def test_late_evening_fold_is_reachable_in_the_dagster_iterator() -> None:
    timer = _timer({"zone": "America/Santiago", "rules": [{"start": "23:30"}]})
    start = datetime(2026, 4, 4, 20, tzinfo=UTC)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    end = datetime(2026, 4, 5, 12, tzinfo=UTC)
    starts = [
        at.astimezone(UTC)
        for at in takewhile(lambda when: when < end, ticks)
        if tick(timer, at).requests
    ]
    assert starts == [datetime(2026, 4, 5, 3, 30, tzinfo=UTC)]


def test_midnight_gap_never_delays_or_hides_the_next_valid_starts() -> None:
    timer = _timer(
        {
            "zone": "America/Santiago",
            "rules": [{"start": "00:55"}, {"start": "01:00"}, {"start": "01:20"}],
        }
    )
    start = datetime(2026, 9, 6, 3, 50, tzinfo=UTC)
    end = datetime(2026, 9, 6, 5, 0, tzinfo=UTC)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda at: at.timestamp() < end.timestamp(), ticks))
    instants = [at.astimezone(UTC) for at in due]
    assert instants == sorted(instants)
    assert [at.astimezone(UTC) for at in due if tick(timer, at).requests] == [
        datetime(2026, 9, 6, 4, minute, tzinfo=UTC) for minute in (0, 20)
    ]


def test_valid_start_just_after_a_quarter_hour_clock_change() -> None:
    timer = _timer(
        {"zone": "Pacific/Chatham", "rules": [{"start": "02:55"}, {"start": "03:55"}]}
    )
    start = datetime(2026, 9, 26, 13, tzinfo=UTC)
    end = start + timedelta(hours=2)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    assert [
        at.astimezone(UTC)
        for at in takewhile(lambda t: t.timestamp() < end.timestamp(), ticks)
        if tick(timer, at).requests
    ] == [datetime(2026, 9, 26, 14, 10, tzinfo=UTC)]


def test_latest_tick_after_restart_is_the_real_midday_start() -> None:
    timer = _timer(
        {"zone": "America/New_York", "rules": [{"start": "00:10"}, {"start": "12:20"}]}
    )
    start = datetime(2026, 12, 25, 17, 15, tzinfo=UTC)
    end = start + timedelta(hours=1)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    # Without a partition set the daemon keeps only the latest due tick.
    due = list(takewhile(lambda t: t.timestamp() <= end.timestamp(), ticks))
    assert due[-1].astimezone(UTC) == datetime(2026, 12, 25, 17, 20, tzinfo=UTC)
    assert tick(timer, due[-1]).requests


@pytest.mark.parametrize(
    ("zone", "expected"),
    [
        ("Pacific/Chatham", datetime(2026, 9, 19, 15, 10, tzinfo=UTC)),
        ("Antarctica/Troll", datetime(2026, 3, 29, 1, 55, tzinfo=UTC)),
    ],
)
def test_restart_keeps_the_last_real_window(zone: str, expected: datetime) -> None:
    timer = _timer({"zone": zone, "rules": [{"start": "02:55"}, {"start": "03:55"}]})
    start = expected - timedelta(minutes=5)
    end = expected + timedelta(minutes=80)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda t: t.timestamp() < end.timestamp(), ticks))
    assert due[-1].astimezone(UTC) == expected
    assert tick(timer, due[-1]).requests
