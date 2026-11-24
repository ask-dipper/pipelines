"""A source's ``schedule`` setting: when its scheduled loads start and how
often they run, no faster than the source's lane (ADR 0040)."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from analytics_client_config.lanes import LANES, Cadence, Lane
from analytics_client_config.reader import Reader


@dataclass(frozen=True)
class Schedule:
    """Turns on a source's schedules. ``refresh`` is how often the client
    wants its load to run, no faster than the source's lane."""

    start: datetime
    refresh: Cadence


@dataclass(frozen=True)
class Refresh:
    """Turns on the schedule of a source that needs no start instant.
    ``refresh`` is how often the client wants its load to run, no faster than
    the source's lane."""

    refresh: Cadence


def schedule(source: Reader, lane: Lane) -> Schedule | None:
    if not source.has("schedule"):
        return None
    reader = source.child("schedule")
    reader.only("start", "refresh")
    return Schedule(reader.instant("start"), reader.cadence("refresh", lane))


def refresh(source: Reader, lane: Lane) -> Refresh | None:
    if not source.has("schedule"):
        return None
    reader = source.child("schedule")
    reader.only("refresh")
    return Refresh(reader.cadence("refresh", lane))


def refreshed[T](
    sources: Reader, name: str, kind: Callable[[Refresh | None], T]
) -> T | None:
    """A listed source whose only setting is a ``schedule`` without a start."""
    if not sources.has(name):
        return None
    source = sources.child(name)
    source.only("schedule")
    return kind(refresh(source, LANES[name]))
