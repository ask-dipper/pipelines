"""Optional wall-clock rules and temporary holds on a single schedule.

Windows are half-open. Day numbers are ISO (Monday=1); a missing month
day does not move into the following month. All rules share a time zone.
The lane applies to their union, including the wrap to the next day.
"""

import json
import re
from dataclasses import dataclass
from datetime import date, datetime, time
from itertools import pairwise
from typing import cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics_client_config.lanes import Cadence
from analytics_client_config.reader import Reader

AT = re.compile(r"([01][0-9]|2[0-3]):[0-5][0-9]")
PAUSE_UNTIL = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")
MINUTES: dict[Cadence, int] = {
    "every_5_minutes": 5,
    "every_15_minutes": 15,
    "every_30_minutes": 30,
    "hourly": 60,
    "daily": 1440,
    "weekly": 10080,
}
_DAY = 1440
_JOB = re.compile(r"[a-zA-Z0-9_]+")
_ALL = tuple(range(1, 8))


@dataclass(frozen=True)
class Window:
    minutes: range
    weekdays: tuple[int, ...]
    month_day: int | str | None
    enabled: bool

    def matches(self, day: int, weekday: int) -> bool:
        if not self.enabled or weekday not in self.weekdays:
            return False
        if self.month_day == "firstWeekday":
            return weekday <= 5 and (day == 1 or (day <= 3 and weekday == 1))
        return self.month_day is None or day == self.month_day


@dataclass(frozen=True)
class Calendar:
    """The parsed schedule and its validated JSON for discovery by clients."""

    rules: tuple[Window, ...] | None
    zone: str | None
    excluded: frozenset[date]
    pause_until: datetime | None
    after: tuple[str, ...]
    offset: int
    minimum_minutes: int
    definition: str

    def accepts(self, local: datetime) -> bool:
        """Match weekday and month on the original day when shifting past midnight."""
        return any(
            rule.matches(local.day, local.isoweekday())
            and local.hour * 60 + local.minute in rule.minutes
            for rule in self.rules or ()
        )


def _items(reader: Reader, key: str, limit: int) -> list[object]:
    if not reader.has(key):
        return []
    raw = reader.raw(key)
    if not isinstance(raw, list):
        raise reader.error("must be a list", key)
    items = cast(list[object], raw)
    minimum = 0 if key == "rules" else 1
    if not minimum <= len(items) <= limit:
        raise reader.error(f"needs {minimum} to {limit} entries", key)
    return items


def _days(reader: Reader) -> tuple[int, ...]:
    days: list[int] = []
    for day in _items(reader, "weekdays", 7):
        if type(day) is not int or not 1 <= day <= 7 or day in days:
            raise reader.error("use distinct days from 1 (Monday) to 7", "weekdays")
        days.append(day)
    return tuple(days) or _ALL


def _month_day(reader: Reader) -> str | int | None:
    if not reader.has("monthDay"):
        return None
    day = reader.raw("monthDay")
    if reader.has("weekdays"):
        raise reader.error("use weekdays or monthDay, not both")
    if day == "firstWeekday":
        return "firstWeekday"
    if type(day) is not int or not 1 <= day <= 31:
        raise reader.error("use 1 to 31 or firstWeekday", "monthDay")
    return day


def _minute(reader: Reader, key: str) -> int:
    value = time.fromisoformat(reader.text(key, AT))
    return value.hour * 60 + value.minute


def _window(reader: Reader) -> Window:
    reader.only("start", "end", "everyMinutes", "weekdays", "monthDay", "enabled")
    start = _minute(reader, "start")
    end = _DAY
    if reader.has("end"):
        if not reader.has("everyMinutes"):
            raise reader.error("end needs everyMinutes")
        if reader.raw("end") != "24:00":
            end = _minute(reader, "end")
    every = reader.integer("everyMinutes", _DAY, 1)
    if every > _DAY or start >= end:
        raise reader.error("use up to 1440 minutes and an end after the start")
    return Window(
        range(start, end, every),
        _days(reader),
        _month_day(reader),
        reader.boolean("enabled", True),
    )


def _close(minutes: list[int], minimum: int) -> bool:
    return any(b - a < minimum for a, b in pairwise(minutes))


def _too_fast(rules: tuple[Window, ...], minimum: int) -> bool:
    """Every possible month length and starting weekday, plus one week
    into the following month. Seven days is the longest lane. Cache each
    combination of windows rather than walking years of minute ticks."""
    if not rules:
        return False
    monthly = any(rule.month_day is not None for rule in rules)
    months = range(28, 32) if monthly else [7]
    weekdays = range(7) if monthly else [0]
    seen: dict[tuple[Window, ...], list[int]] = {}
    for length in months:
        for first in weekdays:
            last = -10080
            for n in range(length + 7):
                today = tuple(
                    r for r in rules if r.matches(n % length + 1, (n + first) % 7 + 1)
                )
                if today not in seen:
                    times = sorted({m for rule in today for m in rule.minutes})
                    if _close(times, minimum):
                        return True
                    seen[today] = times
                if times := seen[today]:
                    if n * _DAY + times[0] - last < minimum:
                        return True
                    last = n * _DAY + times[-1]
    return False


def _zone(reader: Reader) -> str | None:
    if not reader.has("zone"):
        return None
    zone = reader.text("zone")
    try:
        if zone != "UTC" and ("/" not in zone or zone.startswith(("posix/", "right/"))):
            raise ValueError
        _ = ZoneInfo(zone)
    except (ValueError, ZoneInfoNotFoundError):
        raise reader.error("use an IANA time zone", "zone") from None
    return zone


def _pause(reader: Reader) -> datetime | None:
    if not reader.has("pauseUntil"):
        return None
    value = reader.text("pauseUntil", PAUSE_UNTIL)
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise reader.error("use a UTC instant", "pauseUntil") from None


def _excluded(reader: Reader) -> frozenset[date]:
    days: set[date] = set()
    for raw in _items(reader, "except", 366):
        if not isinstance(raw, str) or not re.fullmatch(r"\d{4}-\d\d-\d\d", raw):
            raise reader.error("use quoted YYYY-MM-DD dates", "except")
        try:
            days.add(date.fromisoformat(raw))
        except ValueError:
            raise reader.error("use valid calendar dates", "except") from None
    return frozenset(days)


def _parents(reader: Reader, minimum: int) -> tuple[str, ...]:
    jobs: list[str] = []
    for name in _items(reader, "after", 32):
        if not isinstance(name, str) or not _JOB.fullmatch(name) or name in jobs:
            raise reader.error("use distinct job names", "after")
        jobs.append(name)
    if jobs and (minimum > _DAY or reader.has("rules") or reader.has("offsetMinutes")):
        raise reader.error("after replaces time rules and needs a daily or faster lane")
    return tuple(jobs)


def calendar(parent: Reader, minimum: int) -> Calendar | None:
    if not parent.has("calendar"):
        return None
    reader = parent.child("calendar")
    reader.only("rules", "zone", "except", "pauseUntil", "after", "offsetMinutes")
    if not reader.values:
        raise reader.error("needs a rule, zone, exclusion, dependency or pause")
    rules = tuple(
        _window(Reader(reader.origin, f"{reader.path}.rules[{n}]", raw))
        for n, raw in enumerate(_items(reader, "rules", 32))
    )
    if _too_fast(rules, minimum):
        raise reader.error(f"leave at least {minimum} minutes between combined runs")
    offset = reader.integer("offsetMinutes", 0, -10080)
    if offset > 10080 or (reader.has("offsetMinutes") and not reader.has("rules")):
        raise reader.error("shift explicit rules by at most one week", "offsetMinutes")
    return Calendar(
        rules if reader.has("rules") else None,
        _zone(reader),
        _excluded(reader),
        _pause(reader),
        _parents(reader, minimum),
        offset,
        minimum,
        json.dumps(reader.values, sort_keys=True, separators=(",", ":")),
    )
