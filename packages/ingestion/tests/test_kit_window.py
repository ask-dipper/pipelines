"""One report-window rule for every daily report source."""

from datetime import UTC, date, datetime, timedelta

import pytest

from analytics_ingestion.kit.window import (
    complete_until,
    local_day,
    reread_window,
    split,
    split_days,
)

LAST = date(2026, 11, 20)


def window(
    first: date | None, covered: date | None, last: date = LAST
) -> tuple[date, date] | None:
    return reread_window(first, covered, last, lookback=7, max_days=30)


def test_the_first_run_starts_at_the_first_day_or_the_lookback() -> None:
    assert window(date(2026, 11, 1), None) == (date(2026, 11, 1), LAST)
    assert window(None, None) == (date(2026, 11, 13), LAST)


def test_later_runs_reread_the_lookback_before_the_covered_day() -> None:
    assert window(date(2026, 1, 1), LAST) == (date(2026, 11, 13), LAST)
    assert window(None, date(2026, 11, 19)) == (date(2026, 11, 12), LAST)


def test_later_runs_never_start_before_the_first_day() -> None:
    assert window(date(2026, 11, 18), LAST) == (date(2026, 11, 18), LAST)


def test_a_long_history_catches_up_in_bounded_runs() -> None:
    assert window(date(2026, 1, 1), None) == (date(2026, 1, 1), date(2026, 1, 30))
    assert window(date(2026, 1, 1), date(2026, 1, 30)) == (
        date(2026, 1, 23),
        date(2026, 2, 21),
    )


def test_a_future_first_day_reads_nothing() -> None:
    assert window(date(2026, 11, 21), None) is None
    assert window(date(2026, 11, 21), LAST) is None


def test_days_are_local_to_the_zone() -> None:
    # 03:00 UTC is still the previous evening in Los Angeles.
    instant = datetime(2026, 11, 21, 3, 0, tzinfo=UTC)
    assert local_day(instant, "UTC") == date(2026, 11, 21)
    assert local_day(instant, "America/Los_Angeles") == LAST


def test_whole_days_are_complete_until_the_day_after_the_last_one() -> None:
    """While a history catches up, the days not yet read may hold anything."""
    started = datetime(2026, 11, 20, 9, 30, tzinfo=UTC)

    until = complete_until(started, date(2026, 6, 29), "America/New_York")

    assert until == datetime(2026, 6, 30, 4, tzinfo=UTC)


def test_a_day_still_in_progress_is_complete_until_the_read_started() -> None:
    started = datetime(2026, 11, 20, 9, 30, tzinfo=UTC)

    assert complete_until(started, date(2026, 11, 20), "UTC") == started


def test_a_span_splits_into_pieces_no_longer_than_the_largest() -> None:
    start = datetime(2026, 7, 1, tzinfo=UTC)
    week = timedelta(days=7)

    # The pieces touch, each ends where the next starts, and the last is cut.
    assert split(start, start + timedelta(days=16), week) == [
        (start, start + week),
        (start + week, start + 2 * week),
        (start + 2 * week, start + timedelta(days=16)),
    ]
    assert split(start, start + 2 * week, week) == [
        (start, start + week),
        (start + week, start + 2 * week),
    ]
    assert split(start, start + timedelta(hours=1), week) == [
        (start, start + timedelta(hours=1))
    ]


def test_an_empty_or_reversed_span_has_no_pieces() -> None:
    start = datetime(2026, 7, 1, tzinfo=UTC)

    assert split(start, start, timedelta(days=1)) == []
    assert split(start, start - timedelta(days=1), timedelta(days=1)) == []
    assert split_days(date(2026, 7, 2), date(2026, 7, 1), 30) == []


def test_days_split_into_inclusive_ranges() -> None:
    assert split_days(date(2026, 1, 1), date(2026, 3, 5), 30) == [
        (date(2026, 1, 1), date(2026, 1, 30)),
        (date(2026, 1, 31), date(2026, 3, 1)),
        (date(2026, 3, 2), date(2026, 3, 5)),
    ]
    assert split_days(date(2026, 1, 1), date(2026, 1, 30), 30) == [
        (date(2026, 1, 1), date(2026, 1, 30))
    ]
    assert split_days(date(2026, 1, 1), date(2026, 1, 1), 30) == [
        (date(2026, 1, 1), date(2026, 1, 1))
    ]


def test_the_largest_piece_must_be_positive() -> None:
    start = datetime(2026, 7, 1, tzinfo=UTC)

    with pytest.raises(ValueError, match="positive"):
        _ = split(start, start + timedelta(days=1), timedelta(0))
    with pytest.raises(ValueError, match="positive"):
        _ = split_days(date(2026, 1, 1), date(2026, 1, 2), 0)
