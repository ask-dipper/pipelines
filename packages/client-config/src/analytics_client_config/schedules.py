"""A source's ``schedule`` setting: how often its scheduled loads run, no
faster than the source's lane (ADR 0040), and for a daily or weekly load the
time of day it starts (ADR 0063)."""

import re
from dataclasses import dataclass
from datetime import time

from analytics_client_config.lanes import Cadence, Lane
from analytics_client_config.reader import Reader

# The cadences that start once a day or less, and so may name a time of day.
TIMED: tuple[Cadence, ...] = ("daily", "weekly")
# A time of day on the 24-hour clock, such as 00:00 or 18:30.
AT = re.compile(r"([01][0-9]|2[0-3]):[0-5][0-9]")


@dataclass(frozen=True)
class Refresh:
    """Turns on a source's schedules. ``refresh`` is how often the client
    wants its load to run, no faster than the source's lane. ``at`` is the
    time of day a daily or weekly run starts, in the reporting time zone;
    None leaves it to the toolkit."""

    refresh: Cadence
    at: time | None = None


def schedule(reader: Reader, lane: Lane) -> Refresh:
    """The ``schedule`` block ``reader`` reads: ``refresh`` and, for a daily
    or weekly refresh, an optional ``at``."""
    reader.only("refresh", "at")
    cadence = reader.cadence("refresh", lane)
    if not reader.has("at"):
        return Refresh(cadence)
    if cadence not in TIMED:
        raise reader.error(
            f"needs a refresh of {' or '.join(TIMED)}; {cadence} has no time of day",
            "at",
        )
    if not isinstance(reader.raw("at"), str):
        raise reader.error('must be a quoted time of day, such as "00:00"', "at")
    at = reader.text("at", AT)
    return Refresh(cadence, time.fromisoformat(at))


def refresh(source: Reader, lane: Lane) -> Refresh | None:
    if not source.has("schedule"):
        return None
    return schedule(source.child("schedule"), lane)
