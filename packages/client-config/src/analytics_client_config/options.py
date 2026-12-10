"""Parsed client.yaml option blocks that several connectors' sources share."""

from dataclasses import dataclass
from datetime import date

from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules


@dataclass(frozen=True)
class Refreshed:
    """A source of snapshot tables: only how often its schedule refreshes."""

    schedule: Refresh | None


@dataclass(frozen=True)
class Windowed:
    """A source read in daily windows from ``history_start``, its first day:
    in the ad account's time zone for Meta Ads, else the reporting time zone."""

    history_start: date
    schedule: Refresh | None
    retain_from: date | None = None


def parse_windowed(source: Reader, rules: Rules) -> Windowed:
    retention = ("retain_from",) if rules.history_trim else ()
    source.only("history_start", "schedule", *retention)
    first = source.day("history_start")
    floor = source.day("retain_from") if source.has("retain_from") else None
    if floor is not None and first < floor:
        raise source.error("must be on or after retain_from", "history_start")
    return Windowed(first, rules.schedule(source), floor)


def parse_refreshed(source: Reader, rules: Rules) -> Refreshed:
    source.only("schedule")
    return Refreshed(rules.schedule(source))
