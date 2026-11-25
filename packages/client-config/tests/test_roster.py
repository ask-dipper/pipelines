"""Roster's settings: a first day, and a schedule that names only a cadence."""

from datetime import date

import pytest

from analytics_client_config import ConfigError, Refresh, Windowed, parse
from tests.test_config import FULL, MINIMAL


def test_roster_takes_a_first_day_and_an_optional_refresh_cadence() -> None:
    listed = MINIMAL + "sources:\n  roster: {history_start: 2024-06-01}\n"
    assert parse(listed).sources.roster == Windowed(date(2024, 6, 1), None)
    assert parse(FULL).sources.roster == Windowed(date(2024, 6, 1), Refresh("daily"))


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ("{}", r"sources\.roster\.history_start must be a date"),
        (
            "{history_start: 2024-06-01, schedule: {refresh: hourly}}",
            r"sources\.roster\.schedule\.refresh must be one of daily, weekly",
        ),
        # The consumer picks the days; the first day is history_start.
        (
            (
                "{history_start: 2024-06-01, "
                "schedule: {start: 2024-01-01T00:00:00Z, refresh: daily}}"
            ),
            r"sources\.roster\.schedule\.start is not a setting",
        ),
    ],
)
def test_roster_needs_a_first_day_and_refuses_a_faster_cadence_and_a_start(
    settings: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + f"sources:\n  roster: {settings}\n")
