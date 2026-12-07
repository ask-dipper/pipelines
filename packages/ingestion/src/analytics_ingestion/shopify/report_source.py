"""Shopify's ShopifyQL reports, read by shop-local day (ADR 0058).

``windowed(kind)`` is one report's source: its manifest, one table windowed
on ``day``, and ``kit.windowed.load``. It imports no orchestrator.

ShopifyQL reports group by the shop's own calendar, so a window ``[start,
end)`` reads every day it touches in the shop's time zone, each complete.
The load then replaces those days of the shop in the table: rows Shopify no
longer reports for them go, and a day with no rows is left empty. Reading a
window twice is harmless. Shopify can still revise a day after it ends, so a
caller rereads recent days. Coverage stops at the end of the last shop day
that had finished when it was read (``kit.windowed.WindowRead``), so a window
that ends inside a shop day does not claim that day. A retention floor
excludes earlier shop days from both the read and the write. ``day`` stays
the shop's calendar date; each row
also carries the shop's time zone, the day's bounds as UTC instants, and
whether the day had ended when it was read.

The readers are in ``reports`` and ``finance_reports``; the columns are in
``report_model`` and ``finance_model``.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from datetime import time as day_time
from zoneinfo import ZoneInfo

import dlt
from dlt.extract.source import DltSource

from analytics_ingestion.kit.history_trim import TrimTimeZoneMismatch
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    complete_day_end,
    local_days,
)
from analytics_ingestion.shopify import finance_model, report_model
from analytics_ingestion.shopify.client import ExecutionLimits, Transport
from analytics_ingestion.shopify.extract import Shop
from analytics_ingestion.shopify.pipeline import (
    SCHEMA_CONTRACT,
    Row,
    column_hints,
)
from analytics_ingestion.shopify.reports import (
    ReportKind,
    report_rows,
    report_shop,
    shop_currency,
)
from analytics_ingestion.shopify.settings import credentials_from_env

COLUMNS = {**report_model.TABLES, **finance_model.TABLES}
DESCRIPTIONS = {**report_model.TABLE_DESCRIPTIONS, **finance_model.TABLE_DESCRIPTIONS}
# Each row's grain within its shop and day. Session groups can have null
# dimensions, so the load replaces whole days rather than merging on a key.
KEYS: Mapping[ReportKind, tuple[str, ...]] = {
    "sessions": (
        "hour",
        "device_type",
        "country_code",
        "traffic_type",
        "marketing_channel",
        "is_bot",
    ),
    "landing_pages": ("landing_page_type", "landing_page_path", "is_bot"),
    "costs": ("sale_id",),
    "inventory_history": ("inventory_item_id", "location_id"),
    "gift_cards": ("currency_code",),
    "store_credit_summaries": ("currency_code",),
    "store_credit_transactions": ("store_credit_id",),
    "subscriptions": (),
}
REQUIRED_SCOPES = frozenset({"read_reports"})
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=100_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)


def table(kind: ReportKind) -> Table:
    """The report's one table, windowed on its shop-local ``day``."""
    return Table(kind, ("shop_id", "day", *KEYS[kind]), "day", DESCRIPTIONS[kind])


def windowed(
    kind: ReportKind,
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    *,
    retain_from: date | None = None,
) -> WindowedSource:
    """One report behind the ``kit.windowed`` interface; tests pass a fake
    ``transport``."""
    source = f"shopify_{kind}"

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        shop = Shop(
            credentials_from_env(env, source),
            REQUIRED_SCOPES,
            LIMITS,
            transport,
            sleeper,
        )
        shop_id, zone = report_shop(shop.client)
        # Costs are amounts in the shop's currency; the other reports count
        # or carry their own currency.
        extra: Row = {"shop_id": shop_id}
        if kind == "costs":
            extra["currency_code"] = shop_currency(shop.client)
        first, last = local_days(start, end, zone.key)
        # A shop day still open when read is partial, so coverage stops at
        # the end of the last one that has finished.
        ceiling = complete_day_end(first, last, zone.key, min(end, datetime.now(UTC)))
        if retain_from is not None:
            first = max(first, retain_from)

        def rows() -> Iterator[object]:
            day = first
            while day <= last:
                day_end = midnight(day + timedelta(days=1), zone)
                bounds: Row = {
                    "shop_time_zone": zone.key,
                    "day_start": midnight(day, zone),
                    "day_end": day_end,
                    "is_day_closed": day_end <= datetime.now(UTC),
                }
                for row in report_rows(shop.client, kind, day, zone):
                    yield {**row, **extra, **bounds}
                day += timedelta(days=1)
            yield dlt.mark.materialize_table_schema()

        resource = dlt.resource(
            rows(),
            name=kind,
            write_disposition={
                "disposition": "merge",
                "strategy": "delete-insert",
                # Replaces exactly the days read, including empty ones.
                "destination_scope": (
                    f"shop_id = '{shop_id}' AND day >= '{first.isoformat()}' "
                    f"AND day <= '{last.isoformat()}'"
                ),
            },
            columns=column_hints(COLUMNS[kind]),
            schema_contract=SCHEMA_CONTRACT,
        )
        return WindowRead(DltSource(dlt.Schema(source), source, [resource]), ceiling)

    return WindowedSource(source, (table(kind),), read)


def verify_shop_zone(env: Mapping[str, str], source: str, expected: ZoneInfo) -> None:
    """Verify the report calendar even when the warehouse has no report rows."""
    credentials = credentials_from_env(env, source)
    shop = Shop(credentials, REQUIRED_SCOPES, LIMITS, None, time.sleep)
    _, found = report_shop(shop.client)
    if found.key != expected.key:
        raise TrimTimeZoneMismatch(
            f"The report's shop time zone does not match {expected.key}"
        )


def midnight(day: date, zone: ZoneInfo) -> datetime:
    """The UTC instant ``day`` starts in ``zone``."""
    return datetime.combine(day, day_time(), zone).astimezone(UTC)
