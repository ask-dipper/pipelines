"""A source's ``schedule`` setting: how often its scheduled loads run, no
faster than the source's lane (ADR 0040), and for a daily or weekly load or
companion audit schedule the time of day it starts (ADRs 0063, 0077)."""

from dataclasses import dataclass
from datetime import time
from typing import Literal

from analytics_client_config.calendars import AT, MINUTES, Calendar, calendar
from analytics_client_config.lanes import FASTEST, Cadence, Lane, in_lane
from analytics_client_config.reader import Reader

# The cadences that start once a day or less, and so may name a time of day.
TIMED: tuple[Cadence, ...] = ("daily", "weekly")
AuditSlot = Literal["daily", "weekly"]
AUDIT_SLOTS: tuple[AuditSlot, ...] = ("daily", "weekly")


@dataclass(frozen=True)
class Audit:
    """Optional time-of-day override for a companion audit schedule (ADR 0077)."""

    at: time | None = None
    calendar: Calendar | None = None


@dataclass(frozen=True)
class Audits:
    """Optional per-slot time-of-day overrides under ``schedule.audits``."""

    daily: Audit | None = None
    weekly: Audit | None = None

    def at(self, slot: AuditSlot) -> time | None:
        entry = self.daily if slot == "daily" else self.weekly
        return None if entry is None else entry.at


@dataclass(frozen=True)
class Refresh:
    """Turns on a source's schedules. ``refresh`` is how often the client
    wants its load to run, no faster than the source's lane. ``at`` is the
    time of day a daily or weekly run starts, in the reporting time zone;
    None leaves it to the toolkit. ``audits`` holds optional time-of-day
    overrides for companion daily or weekly audit schedules."""

    refresh: Cadence
    at: time | None = None
    audits: Audits = Audits()
    calendar: Calendar | None = None


def allowed_audit_slots(
    lane: Lane, *, windowed: bool = False, weekly_audit: bool = False
) -> tuple[AuditSlot, ...]:
    """Audit slots a source with ``lane`` may configure under ``schedule.audits``."""
    slots: list[AuditSlot] = []
    if windowed and any(cadence not in TIMED for cadence in in_lane(lane)):
        slots.append("daily")
    if windowed and weekly_audit:
        slots.append("weekly")
    return tuple(slots)


@dataclass(frozen=True)
class Rules:
    """What a source's declaration fixes about its client.yaml block: its
    lane, the audit times ``schedule.audits`` may set, and whether the block
    takes ``retain_from``. A declaration works these out once and hands them
    to both its parser and its JSON Schema, so the two cannot disagree."""

    lane: Lane
    audits: tuple[AuditSlot, ...] = ()
    history_trim: bool = False

    def schedule(self, block: Reader) -> Refresh | None:
        """``block``'s ``schedule``, or None when it sets none."""
        return refresh(block, self.lane, audits=self.audits)


def _time_of_day(reader: Reader, key: str) -> time:
    if not isinstance(reader.raw(key), str):
        raise reader.error('must be a quoted time of day, such as "00:00"', key)
    return time.fromisoformat(reader.text(key, AT))


def _parse_audit_entry(audits: Reader, slot: AuditSlot, cadence: Cadence) -> Audit:
    if slot == "daily" and cadence in TIMED:
        raise audits.error(
            f"needs a refresh faster than daily; {cadence} has no daily audit",
            slot,
        )
    if not isinstance(audits.raw(slot), dict):
        raise audits.error("must be a mapping", slot)
    entry = audits.child(slot)
    entry.only("at", "calendar")
    at = _time_of_day(entry, "at") if entry.has("at") else None
    return Audit(at, calendar(entry, MINUTES[slot]))


def _parse_audits(
    reader: Reader, cadence: Cadence, slots: tuple[AuditSlot, ...]
) -> Audits:
    if not reader.has("audits"):
        return Audits()
    if not isinstance(reader.raw("audits"), dict):
        raise reader.error("must be a mapping", "audits")
    audits = reader.child("audits")
    audits.only(*slots)
    parsed: dict[AuditSlot, Audit | None] = {"daily": None, "weekly": None}
    for slot in slots:
        if audits.has(slot):
            parsed[slot] = _parse_audit_entry(audits, slot, cadence)
    return Audits(daily=parsed["daily"], weekly=parsed["weekly"])


def schedule(
    reader: Reader, lane: Lane, *, audits: tuple[AuditSlot, ...] = ()
) -> Refresh:
    """The ``schedule`` block ``reader`` reads: ``refresh``, an optional ``at``
    for a daily or weekly refresh, and optional ``audits`` time overrides."""
    allowed_keys = ("refresh", "at", "audits") if audits else ("refresh", "at")
    reader.only(*allowed_keys, "calendar")
    cadence = reader.cadence("refresh", lane)
    at: time | None = None
    if reader.has("at"):
        if cadence not in TIMED:
            timed = " or ".join(TIMED)
            raise reader.error(
                f"needs a refresh of {timed}; {cadence} has no time of day",
                "at",
            )
        at = _time_of_day(reader, "at")
    parsed_audits = _parse_audits(reader, cadence, audits) if audits else Audits()
    return Refresh(cadence, at, parsed_audits, calendar(reader, MINUTES[FASTEST[lane]]))


def refresh(
    source: Reader, lane: Lane, *, audits: tuple[AuditSlot, ...] = ()
) -> Refresh | None:
    if not source.has("schedule"):
        return None
    return schedule(source.child("schedule"), lane, audits=audits)
