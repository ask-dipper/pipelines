"""Extract ShopifyQL sessions, landing pages and sale costs for one shop-local
calendar day.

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
Counts are validated before these privacy-normalized groups are combined.

Costs are the cost of goods Shopify recorded for each product sale when it
sold, so a later change of an item's cost leaves earlier sales alone. The
order API does not return it; ShopifyQL's ``sales`` schema does, by sale ID,
the ID of a row in the orders source's ``orders__agreements__sales``. A sale
with no recorded cost comes back with none and gets no row: unknown, not zero.
Amounts are in the shop's currency (``shop_currency``).

Inventory history is ShopifyQL's ``inventory_by_location`` schema: Shopify's
own daily snapshots of each tracked item's stock at each location, which the
Admin API has no history of. A day reads each item and location's units at
the start and end of that shop-local day. Units can be negative, and a
missing value stays null.

This is extraction only: no loading, checkpoint or business models.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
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
    parse_decimal,
    required_instant,
    required_str,
    selected_value,
)

if TYPE_CHECKING:
    from analytics_ingestion.shopify.client import ShopifyClient
    from analytics_ingestion.shopify.pipeline import Row

ReportKind = Literal["sessions", "landing_pages", "costs", "inventory_history"]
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


@dataclass(frozen=True)
class _Shape:
    """The groups, counts and time bucket of one sessions report."""

    dimensions: Mapping[str, str]
    counts: tuple[str, ...]
    period: Literal["hour", "day"]

    def key(self, row: Row) -> tuple[object, ...]:
        """The row's report group: its time bucket, dimensions and bot class."""
        return tuple(row[name] for name in (self.period, *self.dimensions, "is_bot"))


_SHAPES: dict[ReportKind, _Shape] = {
    "sessions": _Shape(SESSION_DIMENSIONS, SESSION_COUNTS, "hour"),
    "landing_pages": _Shape(LANDING_DIMENSIONS, LANDING_COUNTS, "day"),
}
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
_SHOP_CURRENCY = "query { shop { currencyCode } }"
_SALE_NUMBER = re.compile(r"[0-9]+")
_INTEGER = re.compile(r"-?[0-9]+")
INVENTORY_UNITS = {
    "starting_units": "starting_inventory_units_at_location",
    "ending_units": "ending_inventory_units_at_location",
}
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


def shop_currency(client: ShopifyClient) -> str:
    """The currency of every cost: the shop's own."""
    data = client.query(_SHOP_CURRENCY, path="report_currency")
    return required_str(as_object(data.get("shop"), "shop"), "currencyCode")


def _cost_rows(client: ShopifyClient, day: date) -> list[Row]:
    """Every product sale on ``day`` with a recorded cost, paged by sale ID."""
    when = day.isoformat()
    found: dict[str, Row] = {}
    offset = 0
    while True:
        query = (
            "FROM sales SHOW cost_of_goods_sold WHERE line_type = 'product' "
            f"GROUP BY sale_id SINCE {when} UNTIL {when} "
            f"ORDER BY sale_id ASC LIMIT {PAGE_SIZE} OFFSET {offset}"
        )
        page = _page(client, query, "costs")
        if len(page) > PAGE_SIZE:
            raise SourceError("ShopifyQL exceeded the requested page size")
        for item in page:
            number = selected_value(item, "sale_id")
            if not isinstance(number, str) or not _SALE_NUMBER.fullmatch(number):
                raise ContractError("Expected a sale number: sale_id")
            sale_id = f"gid://shopify/Sale/{number}"
            if sale_id in found:
                raise SourceError("ShopifyQL returned a sale twice")
            amount = selected_value(item, "cost_of_goods_sold")
            if amount is not None:
                found[sale_id] = {
                    "day": day,
                    "sale_id": sale_id,
                    "cost": parse_decimal(amount, "cost_of_goods_sold"),
                }
        if len(page) < PAGE_SIZE:
            return list(found.values())
        offset += PAGE_SIZE


def _identity(item: JsonObject, field: str, kind: str) -> str:
    """A ShopifyQL identity as a global ID; Shopify returns the number."""
    value = selected_value(item, field)
    prefix = f"gid://shopify/{kind}/"
    if isinstance(value, str):
        number = value.removeprefix(prefix)
        if _SALE_NUMBER.fullmatch(number):
            return prefix + number
    raise ContractError(f"Expected a {kind} number: {field}")


def _units(item: JsonObject, field: str) -> int | None:
    """Stock units, which can be negative; a missing value stays null."""
    value = selected_value(item, field)
    if value is None:
        return None
    if isinstance(value, str) and _INTEGER.fullmatch(value):
        return int(value)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise ContractError(f"Expected integer units: {field}")


def _inventory_rows(client: ShopifyClient, day: date) -> list[Row]:
    """Every item's stock at every location over ``day``, paged by both IDs."""
    when = day.isoformat()
    found: dict[tuple[str, str], Row] = {}
    offset = 0
    while True:
        query = (
            f"FROM inventory_by_location SHOW {', '.join(INVENTORY_UNITS.values())} "
            "GROUP BY inventory_item_id, inventory_location_id "
            f"SINCE {when} UNTIL {when} "
            "ORDER BY inventory_item_id ASC, inventory_location_id ASC "
            f"LIMIT {PAGE_SIZE} OFFSET {offset}"
        )
        page = _page(client, query, "inventory_history")
        if len(page) > PAGE_SIZE:
            raise SourceError("ShopifyQL exceeded the requested page size")
        for item in page:
            key = (
                _identity(item, "inventory_item_id", "InventoryItem"),
                _identity(item, "inventory_location_id", "Location"),
            )
            if key in found:
                raise SourceError("ShopifyQL returned an item's location twice")
            found[key] = {
                "day": day,
                "inventory_item_id": key[0],
                "location_id": key[1],
                **{
                    column: _units(item, name)
                    for column, name in INVENTORY_UNITS.items()
                },
            }
        if len(page) < PAGE_SIZE:
            return list(found.values())
        offset += PAGE_SIZE


# Reports read row by row rather than as grouped session counts.
_BY_ROW = {"costs": _cost_rows, "inventory_history": _inventory_rows}


def report_rows(
    client: ShopifyClient, kind: ReportKind, day: date, zone: ZoneInfo
) -> list[Row]:
    """Read all groups for a local day, with UTC session hours and typed counts.

    Call ``report_shop`` once before reading days; pass its zone unchanged.
    Rows have no shop ID: the caller attaches the validated shop identity.
    Reads are not a point-in-time snapshot of a report Shopify is still changing.
    """
    if kind in _BY_ROW:
        return _BY_ROW[kind](client, day)
    shape = _SHAPES[kind]
    groups = (*shape.dimensions.values(), BOT)
    order = ", ".join(f"{name} ASC" for name in (shape.period, *groups))
    when = day.isoformat()
    found: dict[tuple[object, ...], Row] = {}
    seen: set[tuple[object, ...]] = set()
    offset = 0
    while True:
        query = (
            f"FROM sessions SHOW {', '.join(shape.counts)} "
            f"GROUP BY {', '.join(groups)} TIMESERIES {shape.period} "
            f"SINCE {when} UNTIL {when} ORDER BY {order} "
            f"LIMIT {PAGE_SIZE} OFFSET {offset}"
        )
        page = _page(client, query, kind)
        if len(page) > PAGE_SIZE:
            raise SourceError("ShopifyQL exceeded the requested page size")
        for item in page:
            row = _group_row(item, shape, day, zone)
            key = shape.key(row)
            if key in seen:
                raise SourceError("ShopifyQL returned a report group twice")
            seen.add(key)
            if kind == "landing_pages":
                row["landing_page_path"] = _public_path(
                    optional_str(item, "landing_page_path")
                )
                key = shape.key(row)
                if key in found:
                    earlier = found[key]
                    for name in shape.counts:
                        row[name] = _count(earlier, name) + _count(row, name)
            found[key] = row
        if len(page) < PAGE_SIZE:
            return list(found.values())
        offset += PAGE_SIZE


def _group_row(item: JsonObject, shape: _Shape, day: date, zone: ZoneInfo) -> Row:
    """One report group as a typed row, checked to fall on the local ``day``."""
    row: Row = {
        "day": day,
        **{
            column: optional_str(item, name)
            for column, name in shape.dimensions.items()
        },
        "is_bot": _is_bot(item),
        **{name: _count(item, name) for name in shape.counts},
    }
    if shape.period == "hour":
        hour = required_instant(item, "hour")
        if hour.astimezone(zone).date() != day:
            raise ContractError("ShopifyQL hour is outside the selected local day")
        row["hour"] = hour
    if shape.period == "day" or "day" in item:
        _check_day(item, day, zone)
    return row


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
