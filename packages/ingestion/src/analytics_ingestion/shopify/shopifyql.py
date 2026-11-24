"""ShopifyQL paging and value checks shared by the report extractors.

Every query sorts by all its grouping fields and pages with LIMIT and OFFSET.
Parse errors fail without their text: Shopify can echo private inputs in them.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from datetime import date, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    objects,
    required_str,
    selected_value,
)

if TYPE_CHECKING:
    from analytics_ingestion.shopify.client import ShopifyClient

PAGE_SIZE = 5000
_REPORT = """
query($query: String!) {
  shopifyqlQuery(query: $query) { parseErrors tableData { rows } }
}
"""


def page(client: ShopifyClient, query: str, path: str) -> list[JsonObject]:
    """One page of rows; more than ``PAGE_SIZE`` fails."""
    data = client.query(_REPORT, {"query": query}, path=path)
    result = as_object(data.get("shopifyqlQuery"), "shopifyqlQuery")
    errors = as_list(selected_value(result, "parseErrors"), "parseErrors")
    if errors:
        # Shopify parse errors can echo private inputs. Never interpolate them.
        raise SourceError("ShopifyQL rejected the report query")
    table = as_object(result.get("tableData"), "tableData")
    rows = objects(table.get("rows"), "rows")
    if len(rows) > PAGE_SIZE:
        raise SourceError("ShopifyQL exceeded the requested page size")
    return rows


def every_row(
    client: ShopifyClient, query: Callable[[str], str], path: str
) -> Iterator[JsonObject]:
    """Every row of a query, given its text for a ``LIMIT ... OFFSET ...``."""
    offset = 0
    while True:
        rows = page(client, query(f"LIMIT {PAGE_SIZE} OFFSET {offset}"), path)
        yield from rows
        if len(rows) < PAGE_SIZE:
            return
        offset += PAGE_SIZE


def count(row: JsonObject, field: str) -> int:
    value = selected_value(row, field)
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        try:
            return int(value)
        except ValueError:
            pass
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise ContractError(f"Expected nonnegative integer count: {field}")


def check_day(item: JsonObject, day: date, zone: ZoneInfo) -> None:
    value = required_str(item, "day")
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise ContractError("Invalid ShopifyQL day") from None
    local = stamp if stamp.tzinfo is None else stamp.astimezone(zone)
    if local.date() != day:
        raise ContractError("ShopifyQL day is outside the selected local day")
