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
"""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

COVERED = "covered_through"


def local_day(instant: datetime, zone: str) -> date:
    """The calendar day ``instant`` falls on in ``zone``."""
    return instant.astimezone(ZoneInfo(zone)).date()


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
