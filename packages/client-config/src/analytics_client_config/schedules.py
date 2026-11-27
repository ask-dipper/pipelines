"""A source's ``schedule`` setting: how often its scheduled loads run, no
faster than the source's lane (ADR 0040)."""

from dataclasses import dataclass

from analytics_client_config.lanes import Cadence, Lane
from analytics_client_config.reader import Reader


@dataclass(frozen=True)
class Refresh:
    """Turns on a source's schedules. ``refresh`` is how often the client
    wants its load to run, no faster than the source's lane."""

    refresh: Cadence


def refresh(source: Reader, lane: Lane) -> Refresh | None:
    if not source.has("schedule"):
        return None
    reader = source.child("schedule")
    reader.only("refresh")
    return Refresh(reader.cadence("refresh", lane))
