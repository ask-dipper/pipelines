"""Extract ShopifyQL sessions and landing pages for one shop-local calendar day.

Adapted from Dipper's session_report, landing_report and sales_report readers.
The shared client pins the Admin API version and rejects partial GraphQL data.
Every page sorts by all grouping fields; duplicate groups, including zero-count
rows, fail the extraction. Zero-count rows are retained, not assumed absent.

Shopify can return null bot classification for historical data and empty hourly
buckets. That is unknown (``is_bot=None``), never human. The selected field must
still exist; unrecognized non-null classifications fail.

Landing paths retain case but never query strings or fragments. Only home and
public products/collections/pages/blogs paths with simple ASCII handle segments
are retained. Encoded, traversal, credential-like and other paths become null.
Counts are validated before these privacy-normalized groups are combined. This
is extraction only: no sales, cost, loading, checkpoint or business models.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    gid,
    objects,
    optional_str,
    required_instant,
    required_str,
    selected_value,
)

if TYPE_CHECKING:
    from analytics_ingestion.shopify.client import ShopifyClient
    from analytics_ingestion.shopify.pipeline import Row

ReportKind = Literal["sessions", "landing_pages"]
PAGE_SIZE = 5000
SESSION_DIMENSIONS = {
    "device_type": "session_device_type",
    "country_code": "session_country_code",
    "traffic_type": "traffic_type",
    "marketing_channel": "marketing_channel",
}
LANDING_DIMENSIONS = {
    "landing_page_type": "landing_page_type",
    "landing_page_path": "landing_page_path",
}
SESSION_COUNTS = (
    "sessions",
    "sessions_with_cart_additions",
    "sessions_that_reached_checkout",
    "sessions_that_completed_checkout",
)
LANDING_COUNTS = (
    "sessions",
    "bounces",
    "pageviews",
    "sessions_with_cart_additions",
    "sessions_that_completed_checkout",
)
BOT = "human_or_bot_session"
_REPORT = """
query($query: String!) {
  shopifyqlQuery(query: $query) { parseErrors tableData { rows } }
}
"""
_SHOP_FACTS = """
query {
  shop { id ianaTimezone }
  currentAppInstallation { accessScopes { handle } }
}
"""
_PUBLIC_PATH = re.compile(
    r"/|/(?:products|collections|pages|blogs)(?:/[A-Za-z0-9_-]+)+/?"
)


def report_shop(client: ShopifyClient) -> tuple[str, ZoneInfo]:
    """Validate report access and return shop GID and its IANA calendar zone."""
    data = client.query(_SHOP_FACTS, path="report_shop")
    installation = as_object(data.get("currentAppInstallation"), "installation")
    scopes = {
        required_str(scope, "handle")
        for scope in objects(installation.get("accessScopes"), "accessScopes")
    }
    if "read_reports" not in scopes:
        raise SourceError("Shopify report extraction requires read_reports")
    shop = as_object(data.get("shop"), "shop")
    identity = gid(shop.get("id"), "Shop", "shop.id")
    name = required_str(shop, "ianaTimezone")
    try:
        zone = ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ContractError("Invalid Shopify shop ianaTimezone") from None
    return identity, zone


def report_rows(
    client: ShopifyClient, kind: ReportKind, day: date, zone: ZoneInfo
) -> list[Row]:
    """Read all groups for a local day, with UTC session hours and typed counts.

    Call ``report_shop`` once before reading days; pass its zone unchanged.
    Rows have no shop ID: the caller attaches the validated shop identity.
    Reads are not a point-in-time snapshot of a report Shopify is still changing.
    """
    if kind == "sessions":
        dimensions, counts, period = SESSION_DIMENSIONS, SESSION_COUNTS, "hour"
    elif kind == "landing_pages":
        dimensions, counts, period = LANDING_DIMENSIONS, LANDING_COUNTS, "day"
    else:
        raise ValueError("Unsupported Shopify report kind")
    groups = (*dimensions.values(), BOT)
    order = ", ".join(f"{name} ASC" for name in (period, *groups))
    when = day.isoformat()
    found: dict[tuple[object, ...], Row] = {}
    seen: set[tuple[object, ...]] = set()
    offset = 0
    while True:
        query = (
            f"FROM sessions SHOW {', '.join(counts)} "
            f"GROUP BY {', '.join(groups)} TIMESERIES {period} "
            f"SINCE {when} UNTIL {when} ORDER BY {order} "
            f"LIMIT {PAGE_SIZE} OFFSET {offset}"
        )
        page = _page(client, query, kind)
        if len(page) > PAGE_SIZE:
            raise SourceError("ShopifyQL exceeded the requested page size")
        for item in page:
            row: Row = {
                "day": day,
                **{
                    column: optional_str(item, name)
                    for column, name in dimensions.items()
                },
                "is_bot": _is_bot(item),
                **{name: _count(item, name) for name in counts},
            }
            if period == "hour":
                hour = required_instant(item, "hour")
                if hour.astimezone(zone).date() != day:
                    raise ContractError(
                        "ShopifyQL hour is outside the selected local day"
                    )
                row["hour"] = hour
            if period == "day" or "day" in item:
                _check_day(item, day, zone)
            key = tuple(row[name] for name in (period, *dimensions, "is_bot"))
            if key in seen:
                raise SourceError("ShopifyQL returned a report group twice")
            seen.add(key)
            if kind == "landing_pages":
                row["landing_page_path"] = _public_path(
                    optional_str(item, "landing_page_path")
                )
                key = tuple(row[name] for name in (period, *dimensions, "is_bot"))
                if key in found:
                    earlier = found[key]
                    for name in counts:
                        row[name] = _count(earlier, name) + _count(row, name)
            found[key] = row
        if len(page) < PAGE_SIZE:
            return list(found.values())
        offset += PAGE_SIZE


def _page(client: ShopifyClient, query: str, kind: ReportKind) -> list[JsonObject]:
    data = client.query(_REPORT, {"query": query}, path=kind)
    result = as_object(data.get("shopifyqlQuery"), "shopifyqlQuery")
    errors = as_list(selected_value(result, "parseErrors"), "parseErrors")
    if errors:
        # Shopify parse errors can echo private inputs. Never interpolate them.
        raise SourceError("ShopifyQL rejected the report query")
    table = as_object(result.get("tableData"), "tableData")
    return objects(table.get("rows"), "rows")


def _count(row: JsonObject, field: str) -> int:
    value = selected_value(row, field)
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        try:
            return int(value)
        except ValueError:
            pass
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise ContractError(f"Expected nonnegative integer count: {field}")


def _is_bot(item: JsonObject) -> bool | None:
    value = optional_str(item, BOT)
    if value is None:
        return None
    if value in {"human", "bot"}:
        return value == "bot"
    raise ContractError("Expected human, bot or null: human_or_bot_session")


def _check_day(item: JsonObject, day: date, zone: ZoneInfo) -> None:
    value = required_str(item, "day")
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise ContractError("Invalid ShopifyQL day") from None
    local = stamp if stamp.tzinfo is None else stamp.astimezone(zone)
    if local.date() != day:
        raise ContractError("ShopifyQL day is outside the selected local day")


def _public_path(path: str | None) -> str | None:
    if path is None:
        return None
    clean = re.split(r"[?#]", path, maxsplit=1)[0]
    return clean if _PUBLIC_PATH.fullmatch(clean) else None
