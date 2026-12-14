"""Clock changes and recovery through Dagster's actual schedule iterator."""

from datetime import UTC, datetime, timedelta
from itertools import takewhile

import dagster as dg
import pytest
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import AuditSlot, schedule
from dagster._core.storage.tags import SCHEDULE_NAME_TAG
from dagster._utils.schedules import schedule_execution_time_iterator

from analytics_ingestion.kit.calendar_ticks import audit_schedule_name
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


@pytest.mark.parametrize("restricted", [{}, {"weekdays": [7]}, {"monthDay": 6}])
def test_midnight_gap_never_delays_or_hides_the_next_valid_starts(
    restricted: dict[str, object],
) -> None:
    timer = _timer(
        {
            "zone": "America/Santiago",
            "rules": [
                {"start": at, **restricted} for at in ("00:55", "01:00", "01:20")
            ],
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
@pytest.mark.parametrize("restricted", [{}, {"weekdays": [7]}, {"monthDay": 29}])
def test_restart_keeps_the_last_real_window(
    zone: str, expected: datetime, restricted: dict[str, object]
) -> None:
    timer = _timer(
        {
            "zone": zone,
            "rules": [{"start": "02:55", **restricted}, {"start": "03:55"}],
        }
    )
    start = expected - timedelta(minutes=5)
    end = expected + timedelta(minutes=80)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda t: t.timestamp() < end.timestamp(), ticks))
    assert due[-1].astimezone(UTC) == expected
    assert tick(timer, due[-1]).requests


@pytest.mark.parametrize(
    ("restricted", "shift"),
    [
        ({"weekdays": [7]}, 0),
        ({"monthDay": 27}, 0),
        ({"monthDay": "firstWeekday"}, 0),
        ({"monthDay": 26}, 180),
    ],
)
def test_gap_mask_never_adds_a_later_tick_on_an_unrelated_day(
    restricted: dict[str, object], shift: int
) -> None:
    timer = _timer(
        {
            "zone": "Pacific/Chatham",
            "offsetMinutes": shift,
            "rules": [
                {"start": "23:55" if shift else "02:55", **restricted},
                {"start": "22:55", "weekdays": [7]}
                if shift
                else {"start": "01:55", "weekdays": [1]},
            ],
        }
    )
    # Monday 21 September, 01:50 through 03:05 local. The Sunday/27th
    # clock must not displace the Monday tick when the daemon restarts.
    start = datetime(2026, 9, 20, 13, 5, tzinfo=UTC)
    end = start + timedelta(minutes=75)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda t: t.timestamp() < end.timestamp(), ticks))
    assert [at.astimezone(UTC) for at in due] == [start + timedelta(minutes=5)]
    assert tick(timer, due[-1]).requests


@pytest.mark.parametrize(
    ("restricted", "expected"),
    [
        ({"weekdays": [7]}, datetime(2026, 9, 19, 14, 10, tzinfo=UTC)),
        ({"monthDay": 27}, datetime(2027, 9, 26, 13, 10, tzinfo=UTC)),
        ({"weekdays": [7, 1]}, datetime(2026, 9, 27, 13, 10, tzinfo=UTC)),
    ],
)
def test_restricted_windows_keep_valid_starts_in_a_transition_month(
    restricted: dict[str, object],
    expected: datetime,
) -> None:
    timer = _timer(
        {
            "zone": "Pacific/Chatham",
            "rules": [{"start": "02:55", **restricted}],
        }
    )
    ticks = schedule_execution_time_iterator(
        expected.timestamp() - 60, timer.cron_schedule, timer.execution_timezone
    )
    start = next(ticks)
    assert start.astimezone(UTC) == expected
    assert tick(timer, start).requests


@pytest.mark.parametrize(
    ("day", "offset", "expected"),
    [
        ("firstWeekday", 0, datetime(2026, 8, 3, 9, tzinfo=UTC)),
        ("firstWeekday", -600, datetime(2026, 2, 1, 23, tzinfo=UTC)),
        (31, 960, datetime(2026, 2, 1, 1, tzinfo=UTC)),
        (1, -600, datetime(2028, 2, 29, 23, tzinfo=UTC)),
    ],
)
def test_monthly_clocks_emit_the_shifted_date_with_no_daily_polling(
    day: str | int, offset: int, expected: datetime
) -> None:
    timer = _timer(
        {
            "rules": [{"start": "09:00", "monthDay": day}],
            "offsetMinutes": offset,
        }
    )
    ticks = schedule_execution_time_iterator(
        (expected - timedelta(days=10)).timestamp(),
        timer.cron_schedule,
        timer.execution_timezone,
    )
    assert next(ticks) == expected
    assert tick(timer, expected).requests


def test_sunday_windows_still_reach_the_real_chatham_start_on_the_gap_day() -> None:
    timer = _timer(
        {
            "zone": "Pacific/Chatham",
            "rules": [{"start": at, "weekdays": [7]} for at in ("02:55", "03:55")],
        }
    )
    start = datetime(2026, 9, 26, 13, tzinfo=UTC)
    expected = datetime(2026, 9, 26, 14, 10, tzinfo=UTC)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda t: t.timestamp() <= expected.timestamp(), ticks))
    assert due[-1].astimezone(UTC) == expected
    assert tick(timer, due[-1]).requests


@pytest.mark.parametrize("slot", ["daily", "weekly"])
def test_an_audit_run_of_the_input_does_not_satisfy_the_dependency(
    slot: AuditSlot,
) -> None:
    timer = _timer({"after": ["items_load"]})
    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="items_load",
                run_id="audit",
                status=dg.DagsterRunStatus.SUCCESS,
                tags={SCHEDULE_NAME_TAG: audit_schedule_name("items_load", slot)},
            )
        )
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=datetime.now(UTC)
        ) as context:
            assert not timer.evaluate_tick(context).run_requests
