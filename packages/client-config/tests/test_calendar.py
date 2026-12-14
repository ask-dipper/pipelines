"""Combined rules, not a single convenient frequency, must respect the lane."""

import pytest

from analytics_client_config.reader import ConfigError, Reader
from analytics_client_config.schedules import schedule


def test_overlapping_windows_and_the_week_boundary_count_together() -> None:
    for first, second in [
        ({"start": "08:17", "everyMinutes": 120}, {"start": "10:35"}),
        ({"start": "23:57", "weekdays": [7]}, {"start": "00:01", "weekdays": [1]}),
        ({"start": "23:57", "monthDay": 31}, {"start": "00:01", "monthDay": 1}),
    ]:
        payload = {"refresh": "daily", "calendar": {"rules": [first, second]}}
        with pytest.raises(ConfigError, match="60 minutes"):
            schedule(Reader("test", "schedule", payload), "hourly")


def test_all_shifted_windows_can_be_removed_without_restoring_the_preset() -> None:
    payload: dict[str, object] = {
        "refresh": "hourly",
        "calendar": {"rules": [], "offsetMinutes": 10},
    }
    refresh = schedule(Reader("test", "schedule", payload), "hourly")
    assert refresh.calendar is not None
    assert refresh.calendar.rules == ()


def test_weekday_windows_and_an_independent_audit() -> None:
    rules = [
        {
            "start": "08:17",
            "end": "17:00",
            "everyMinutes": 240,
            "weekdays": [1, 2, 3, 4, 5],
        },
        {"start": "23:17"},
    ]
    calendar = {"rules": rules, "zone": "America/New_York", "except": ["2026-12-25"]}
    audit = {"calendar": {"pauseUntil": "2026-12-28T13:00:00Z"}}
    payload = {"refresh": "hourly", "calendar": calendar, "audits": {"daily": audit}}
    parsed = schedule(Reader("test", "schedule", payload), "hourly", audits=("daily",))
    assert parsed.calendar is not None
    assert parsed.calendar.zone == "America/New_York"
    assert parsed.audits.daily and parsed.audits.daily.calendar is not None


@pytest.mark.parametrize(
    "invalid",
    [
        {"rules": [{"start": "11:66"}]},
        {"rules": [{"start": "09:00", "end": "08:00", "everyMinutes": 60}]},
        {"rules": [{"start": "09:00", "weekdays": [8]}]},
        {"after": ["orders_load"], "rules": [{"start": "08:00"}]},
        {"zone": "bad/zone"},
        {"pauseUntil": "2026-12-25"},
        {"except": ["2026-02-29"]},
        {"offsetMinutes": 0},
        {"typo": True},
    ],
)
def test_bad_calendar_names_the_setting(invalid: dict[str, object]) -> None:
    with pytest.raises(ConfigError, match=r"orders.schedule.calendar"):
        schedule(
            Reader(
                "test", "orders.schedule", {"refresh": "daily", "calendar": invalid}
            ),
            "hourly",
        )
