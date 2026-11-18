"""Which days a run of a daily report reads.

Ad platforms and GA4 keep revising recent days, so every run rereads the
``lookback`` days before the last day it covered, and that day. The first
run starts at the source's first day (its history or schedule start), or
``lookback`` days before the last readable day when it has none. No run
starts before the first day or reads more than ``max_days`` days, so a long
history or a long gap catches up over several runs.

Days are calendar days in one zone: the zone the source reports its days in
when its API says so, otherwise the client's reporting time zone. ``local_day``
turns both the current instant and ``schedule.start`` into such days.

The last covered day is kept in dlt state under ``COVERED`` and saved with the
run's load package, so a failed run repeats its window.

A span longer than a source can read at once is cut by ``split`` (instants)
or ``split_days`` (calendar days) into pieces no longer than the source's
largest, so every source splits the same way.
"""

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

COVERED = "covered_through"


def local_day(instant: datetime, zone: str) -> date:
    """The calendar day ``instant`` falls on in ``zone``."""
    return instant.astimezone(ZoneInfo(zone)).date()


def complete_until(started: datetime, covered: date, zone: str) -> datetime:
    """How far a source of whole days is complete (``kit.coverage``) after a
    read that began at ``started`` and holds every day through ``covered``, a
    day in ``zone``: the end of that day, or ``started`` if the day had not
    ended, since later rows of that day are not loaded."""
    after = datetime.combine(covered + timedelta(days=1), time(), ZoneInfo(zone))
    return min(started, after).astimezone(UTC)


def reread_window(
    first: date | None,
    covered: date | None,
    last: date,
    *,
    lookback: int,
    max_days: int,
) -> tuple[date, date] | None:
    """The inclusive days the next run reads, or None while ``first`` is after
    ``last``, the newest day the source can report."""
    if covered is None:
        start = last - timedelta(days=lookback) if first is None else first
    else:
        start = covered - timedelta(days=lookback)
        if first is not None:
            start = max(start, first)
    if start > last:
        return None
    return start, min(last, start + timedelta(days=max_days - 1))


def split[T: date](start: T, end: T, largest: timedelta) -> list[tuple[T, T]]:
    """``start`` up to, not including, ``end``, cut into touching pieces no
    longer than ``largest``, oldest first; the last piece is what remains.
    An empty or reversed span has no pieces."""
    if largest <= timedelta(0):
        raise ValueError("The largest piece of a window must be positive")
    pieces: list[tuple[T, T]] = []
    while start < end:
        stop = min(start + largest, end)
        pieces.append((start, stop))
        start = stop
    return pieces


def split_days(start: date, end: date, largest: int) -> list[tuple[date, date]]:
    """The days ``start`` through ``end``, both included, cut into ranges of at
    most ``largest`` days, oldest first."""
    day = timedelta(days=1)
    return [
        (first, after - day) for first, after in split(start, end + day, largest * day)
    ]
