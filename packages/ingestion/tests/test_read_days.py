"""A day-grain source claims coverage only to the end of its API's last
finished day, wherever the reporting zone puts the window."""

from datetime import UTC, date, datetime

import dlt
from dlt.extract.source import DltSource

from analytics_ingestion.kit.windowed import read_days

PACIFIC = "America/Los_Angeles"


@dlt.source(name="fake_days")
def _nothing() -> list[object]:
    return []


def test_a_london_day_read_in_pacific_days_claims_only_the_finished_one() -> None:
    """London's 1 December ends at 16:00 Pacific, before Pacific's ends."""
    asked: list[tuple[date, date]] = []

    def read(days: tuple[date, date]) -> DltSource:
        asked.append(days)
        return _nothing()

    found = read_days(
        read,
        datetime(2026, 12, 1, tzinfo=UTC),
        datetime(2026, 12, 2, tzinfo=UTC),
        PACIFIC,
    )

    assert asked == [(date(2026, 11, 30), date(2026, 12, 1))]
    # The end of Pacific's 30 November, not London's 1 December.
    assert found.coverage_end == datetime(2026, 12, 1, 8, tzinfo=UTC)


def test_a_window_inside_one_unfinished_day_claims_nothing() -> None:
    found = read_days(
        lambda _days: _nothing(),
        datetime(2026, 12, 1, 9, tzinfo=UTC),
        datetime(2026, 12, 1, 10, tzinfo=UTC),
        PACIFIC,
    )

    assert found.coverage_end is None
