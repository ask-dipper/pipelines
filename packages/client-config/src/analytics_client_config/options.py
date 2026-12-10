"""Parsed client.yaml option blocks shared across source declarations."""

from dataclasses import dataclass
from datetime import date

from analytics_client_config.lanes import Lane
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, allowed_audit_slots, refresh


@dataclass(frozen=True)
class ShopifyCustomers:
    # The first day of customer updates, in the reporting time zone.
    history_start: date
    schedule: Refresh | None
    collect_tax_id: bool
    # Exact (namespace, key) pairs; empty collects no metafield values.
    approved_metafields: frozenset[tuple[str, str]]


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


@dataclass(frozen=True)
class LoopReturns:
    shop_id: str
    # The first day of returns, in the reporting time zone.
    history_start: date
    schedule: Refresh | None


@dataclass(frozen=True)
class ExtensivConnection:
    """One Extensiv warehouse account: the customer and facility it reads, as
    Extensiv numbers them, and the facility's time zone, which its times are
    written in. ``history_start`` is a day in the reporting time zone."""

    customer_id: str
    facility_id: str
    time_zone: str
    history_start: date
    schedule: Refresh | None


def parse_windowed(
    source: Reader,
    lane: Lane,
    *,
    history_trim: bool = False,
    weekly_audit: bool = False,
) -> Windowed:
    retention = ("retain_from",) if history_trim else ()
    source.only("history_start", "schedule", *retention)
    first = source.day("history_start")
    floor = source.day("retain_from") if source.has("retain_from") else None
    if floor is not None and first < floor:
        raise source.error("must be on or after retain_from", "history_start")
    audits = allowed_audit_slots(lane, windowed=True, weekly_audit=weekly_audit)
    return Windowed(first, refresh(source, lane, audits=audits), floor)


def parse_refreshed(source: Reader, lane: Lane) -> Refreshed:
    source.only("schedule")
    return Refreshed(refresh(source, lane))
