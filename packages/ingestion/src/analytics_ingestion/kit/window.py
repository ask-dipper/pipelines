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

from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

COVERED = "covered_through"


def covered_through(state: Mapping[str, object], source: str) -> date | None:
    """The last covered day kept in a source's or resource's dlt ``state``,
    or None before any run covered a day."""
    value = state.get(COVERED)
    if value is None:
        return None
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ValueError(f"{source} dlt state {COVERED} must be a day as YYYY-MM-DD")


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


@dataclass(frozen=True)
class DayRequest:
    """Days a run was asked to read, both included, instead of recent days.
    Without an ``end`` it reads through the last day the source can report."""

    start: date
    end: date | None = None

    @classmethod
    def parse(cls, start: str | None, end: str | None) -> "DayRequest | None":
        """A job's ``start`` and ``end`` run settings; None when neither is set."""
        if start is None:
            if end is not None:
                raise ValueError("A run with an end needs a start")
            return None
        return cls(_day("start", start), None if end is None else _day("end", end))


def _day(name: str, value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{name} must be a day as YYYY-MM-DD, not {value!r}") from None


@dataclass(frozen=True)
class Days:
    """The inclusive days a run reads. A ``requested`` run read days someone
    asked for: it says nothing about how far the source is covered, so it
    neither saves ``COVERED`` nor publishes coverage."""

    start: date
    end: date
    requested: bool

    def save(self, state: MutableMapping[str, object]) -> None:
        """Record in dlt ``state`` that recent runs got to ``end``; a
        requested run leaves their place where it was."""
        if not self.requested:
            state[COVERED] = self.end.isoformat()


def window_metadata(days: Days | None, prefix: str = "window") -> dict[str, str]:
    """Run metadata for the days a run read: ``<prefix>_start`` and
    ``<prefix>_end``, or nothing when it read no days."""
    if days is None:
        return {}
    return {
        f"{prefix}_start": days.start.isoformat(),
        f"{prefix}_end": days.end.isoformat(),
    }


def covered_day(days: Days | None) -> date | None:
    """The day a finished run may publish coverage through: the last day of a
    recent run, and nothing after a requested run or one that read no days."""
    return None if days is None or days.requested else days.end


@dataclass(frozen=True)
class Reread:
    """How a source of daily reports rereads: the ``lookback`` days before
    the last covered day, at most ``max_days`` days a run."""

    lookback: int
    max_days: int

    def days(
        self,
        request: DayRequest | None,
        first: date | None,
        covered: date | None,
        last: date,
    ) -> Days | None:
        """The days the run reads: recent days by ``reread_window``, or
        exactly the ``request``, which may reach before ``first``. A request
        the source cannot serve is refused."""
        if request is None:
            found = reread_window(
                first, covered, last, lookback=self.lookback, max_days=self.max_days
            )
            return None if found is None else Days(*found, requested=False)
        if request.end is None and request.start > last:
            return None  # An open request for days the source has not reached.
        end = last if request.end is None else request.end
        if end > last:
            raise ValueError(
                f"end {end} is after {last}, the last day the source reports"
            )
        if request.start > end:
            raise ValueError(f"start {request.start} is after its end {end}")
        if (end - request.start).days >= self.max_days:
            raise ValueError(f"A run reads at most {self.max_days} days; ask for fewer")
        return Days(request.start, end, requested=True)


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


def pieces(request: DayRequest, largest: int, today: date) -> list[DayRequest]:
    """``request`` cut into requests of at most ``largest`` days, oldest
    first, for a source to load one at a time. Without an end the last piece
    stays open, and the source ends it at the last day it can report; that day
    may be the day after ``today``, where the job runs, so the cut allows for
    it."""
    if request.end is not None:
        spans = split_days(request.start, request.end, largest)
        return [DayRequest(start, end) for start, end in spans]
    spans = split_days(request.start, today + timedelta(days=1), largest)
    closed = [DayRequest(start, end) for start, end in spans[:-1]]
    return [*closed, DayRequest(spans[-1][0] if spans else request.start)]
