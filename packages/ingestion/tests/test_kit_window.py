"""One report-window rule for every daily report source."""

from datetime import UTC, date, datetime, timedelta

import pytest

from analytics_ingestion.kit.window import (
    DayRequest,
    Days,
    Reread,
    complete_until,
    covered_day,
    covered_through,
    local_day,
    pieces,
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


def chosen(
    request: DayRequest | None, first: date | None = None, covered: date | None = None
) -> Days | None:
    return Reread(lookback=7, max_days=30).days(request, first, covered, LAST)


def test_a_run_with_no_request_reads_recent_days() -> None:
    assert chosen(None) == Days(date(2026, 11, 13), LAST, requested=False)
    assert chosen(None, date(2026, 1, 1), date(2026, 11, 19)) == Days(
        date(2026, 11, 12), LAST, requested=False
    )
    assert chosen(None, date(2026, 11, 21)) is None


def test_a_request_reads_exactly_the_days_asked_for() -> None:
    september = DayRequest(date(2026, 9, 1), date(2026, 9, 30))

    assert chosen(september) == Days(
        date(2026, 9, 1), date(2026, 9, 30), requested=True
    )
    # A request may reach before the first day scheduled runs start at, and
    # where earlier runs got to does not move it.
    assert chosen(september, date(2026, 10, 1), LAST) == Days(
        date(2026, 9, 1), date(2026, 9, 30), requested=True
    )


def test_a_request_without_an_end_reads_through_the_last_day() -> None:
    assert chosen(DayRequest(date(2026, 11, 10))) == Days(
        date(2026, 11, 10), LAST, requested=True
    )


def test_a_request_the_source_cannot_serve_is_refused() -> None:
    with pytest.raises(ValueError, match="after its end"):
        _ = chosen(DayRequest(date(2026, 9, 2), date(2026, 9, 1)))
    with pytest.raises(ValueError, match="2026-11-20"):
        _ = chosen(DayRequest(date(2026, 11, 1), date(2026, 11, 21)))
    with pytest.raises(ValueError, match="30 days"):
        _ = chosen(DayRequest(date(2026, 9, 1), date(2026, 9, 30) + timedelta(days=1)))


def test_run_settings_become_a_request() -> None:
    assert DayRequest.parse(None, None) is None
    assert DayRequest.parse("2026-09-01", None) == DayRequest(date(2026, 9, 1))
    assert DayRequest.parse("2026-09-01", "2026-09-30") == DayRequest(
        date(2026, 9, 1), date(2026, 9, 30)
    )
    with pytest.raises(ValueError, match="start"):
        _ = DayRequest.parse(None, "2026-09-30")
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        _ = DayRequest.parse("September", None)


def test_only_a_recent_run_moves_the_place_or_claims_coverage() -> None:
    recent = Days(date(2026, 11, 13), LAST, requested=False)
    asked = Days(date(2026, 9, 1), date(2026, 9, 30), requested=True)
    state: dict[str, object] = {"covered_through": "2026-11-01"}

    asked.save(state)
    assert state == {"covered_through": "2026-11-01"}
    recent.save(state)
    assert state == {"covered_through": "2026-11-20"}
    assert covered_day(recent) == LAST
    assert covered_day(asked) is None
    assert covered_day(None) is None


def test_a_saved_place_reads_back_as_the_same_day() -> None:
    state: dict[str, object] = {}
    assert covered_through(state, "tiktok_ads") is None

    Days(date(2026, 11, 13), LAST, requested=False).save(state)
    assert covered_through(state, "tiktok_ads") == LAST


@pytest.mark.parametrize("value", [20261120, "", "yesterday"])
def test_a_damaged_place_stops_the_run_rather_than_rereading_history(
    value: object,
) -> None:
    with pytest.raises(ValueError, match="tiktok_ads dlt state covered_through"):
        _ = covered_through({"covered_through": value}, "tiktok_ads")


def test_a_long_request_is_cut_into_pieces_oldest_first() -> None:
    year = DayRequest(date(2026, 1, 1), date(2026, 7, 4))

    assert pieces(year, 90, LAST) == [
        DayRequest(date(2026, 1, 1), date(2026, 3, 31)),
        DayRequest(date(2026, 4, 1), date(2026, 6, 29)),
        DayRequest(date(2026, 6, 30), date(2026, 7, 4)),
    ]
    short = DayRequest(date(2026, 9, 1), date(2026, 9, 30))
    assert pieces(short, 90, LAST) == [short]


def test_a_request_without_an_end_keeps_its_last_piece_open() -> None:
    """The source ends that piece at the last day it can report, which may be
    a day either side of today where the job runs."""
    cut = pieces(DayRequest(date(2026, 8, 1)), 90, LAST)

    assert cut == [
        DayRequest(date(2026, 8, 1), date(2026, 10, 29)),
        DayRequest(date(2026, 10, 30)),
    ]
    # Starting today or later is still one open piece for the source to judge.
    assert pieces(DayRequest(LAST), 90, LAST) == [DayRequest(LAST)]
    late = DayRequest(date(2026, 12, 1))
    assert pieces(late, 90, LAST) == [late]


def test_an_open_request_after_the_last_day_reads_nothing() -> None:
    assert chosen(DayRequest(date(2026, 11, 21))) is None
