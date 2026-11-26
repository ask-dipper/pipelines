"""Fairing's settings: a first day, and a schedule that names only a cadence."""

from datetime import date

from analytics_client_config import Refresh, Windowed, parse
from tests.test_config import FULL, MINIMAL


def test_fairing_takes_a_first_day_and_an_optional_refresh_cadence() -> None:
    listed = MINIMAL + "sources:\n  fairing: {history_start: 2024-06-01}\n"
    assert parse(listed).sources.fairing == Windowed(date(2024, 6, 1), None)
    assert parse(FULL).sources.fairing == Windowed(date(2024, 6, 1), Refresh("daily"))
