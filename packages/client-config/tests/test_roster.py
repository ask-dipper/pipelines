"""Roster's settings: a schedule that names only a cadence."""

import pytest

from analytics_client_config import ConfigError, Refresh, Roster, parse
from tests.test_config import FULL, MINIMAL


def test_roster_takes_an_optional_refresh_cadence() -> None:
    assert parse(MINIMAL + "sources:\n  roster:\n").sources.roster == Roster(None)
    assert parse(FULL).sources.roster == Roster(Refresh("daily"))


@pytest.mark.parametrize(
    ("schedule", "message"),
    [
        (
            "{refresh: hourly}",
            r"sources\.roster\.schedule\.refresh must be one of daily, weekly",
        ),
        # A run reads from where the last one stopped; history loads by request.
        (
            "{start: 2024-01-01T00:00:00Z, refresh: daily}",
            r"sources\.roster\.schedule\.start is not a setting",
        ),
    ],
)
def test_roster_refuses_a_faster_cadence_and_a_start(
    schedule: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        _ = parse(MINIMAL + f"sources:\n  roster: {{schedule: {schedule}}}\n")
