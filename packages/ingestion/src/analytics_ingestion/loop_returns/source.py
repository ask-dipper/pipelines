"""Loop Returns headers and lines for one window of update times (ADR 0058).

``windowed(shop_id)`` is the source's public interface: its manifest,
``TABLES``, and ``kit.windowed.load``. It imports no orchestrator.

``read`` is the whole source: a dlt ``rest_api`` config for ``RETURNS``,
Loop's ``/warehouse/return/list`` filtered on ``updated_at`` in
``[start, end)``, once for each return state in ``STATES``. Loop cancels
returns rather than deleting them, and its list leaves cancelled and
in-review returns out unless asked for them by state, one state a request;
asking for each keeps a cancelled return from staying open in raw. dlt
follows ``nextPageUrl``, retries, and merges rows on ``(shop_id,
return_id)``, so a return changed again later lands once, at its latest
state. The merge replaces both line lists. Customer,
address, tracking and comment fields are dropped. Amounts load as exact
decimals and times as UTC timestamps; a value of another type fails the
load.

Each request pads the window by a second, since the API's bounds may be
exclusive; merge makes the overlap harmless.
"""

from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import cast

import dlt
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.rest import Row, TableSpec, resource
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import WindowedSource, utc_text
from analytics_ingestion.loop_returns.source_declaration import SETTINGS

SOURCE = "loop_returns"
BASE_URL = "https://api.loopreturns.com/api/v1/"
PAGE_SIZE = 750
# A full page of the list endpoint can take over a minute; dlt's default of
# 60 seconds timed out live and only a retry succeeded.
REQUEST_TIMEOUT_SECONDS = 180
PAD = timedelta(seconds=1)
# Every state the list filters on; without one it lists only open, closed
# and expired returns.
STATES = ("open", "closed", "cancelled", "expired", "review")
# How Loop writes a value it does not have, such as an amount.
ABSENT = ("", "N/A")

RETURNS = TableSpec(
    name="returns",
    path="warehouse/return/list",
    selector="returns",
    key=("shop_id", "return_id"),
    window="updated_at",
    required=(
        "shopify_order_id",
        "return_state",
        "created_at",
        "updated_at",
        "currency",
    ),
    description="Loop return headers, each at its latest state, by update time.",
    lists={"return_lines": ("line_items",), "exchange_lines": ("exchanges",)},
    nested_required={
        "return_lines": ("line_item_id",),
        "exchange_lines": ("exchange_id",),
    },
    nested={
        "return_lines": {
            "line_item_id": ("text", "Loop line item identifier."),
            "provider_line_item_id": (
                "text",
                "Shopify line item ID (from provider_line_item_id).",
            ),
            "product_id": ("text", "Store product ID."),
            "variant_id": ("text", "Store variant ID."),
            "sku": ("text", "Returned SKU."),
            "title": ("text", "Product title."),
            "price": ("decimal", "Unit price of the returned item."),
            "discount": ("decimal", "Discount applied to the returned line."),
            "tax": ("decimal", "Tax on the returned line."),
            "refund": ("decimal", "Refund amount for the returned line."),
            "returned_at": (
                "timestamp",
                "Timestamp when the line item was marked returned, UTC.",
            ),
            "exchange_variant": ("text", "Exchange variant identifier if exchanged."),
            "return_reason": ("text", "Customer-selected return reason."),
            "parent_return_reason": ("text", "Top-level return reason category."),
            "barcode": ("text", "Item barcode."),
        },
        "exchange_lines": {
            "exchange_id": ("text", "Loop exchange identifier."),
            "product_id": ("text", "Replacement product ID."),
            "variant_id": ("text", "Replacement variant ID."),
            "sku": ("text", "Replacement SKU."),
            "type": ("text", "Exchange item type (exchange, upsell, etc.)."),
            "title": ("text", "Replacement product title."),
            "price": ("decimal", "Price of the exchange item."),
            "discount": ("decimal", "Discount on the exchange item."),
            "tax": ("decimal", "Tax on the exchange item."),
            "total": ("decimal", "Total for the exchange item."),
        },
    },
    fields={
        "shop_id": ("text", "Shopify store identifier the return belongs to."),
        "return_id": ("text", "Loop return identifier."),
        "shopify_order_id": (
            "text",
            "Numeric Shopify order identifier for the returned order.",
        ),
        "return_state": (
            "text",
            (
                "Current Loop return state, such as open, closed, cancelled, "
                "expired or review."
            ),
        ),
        "created_at": ("timestamp", "When the return was created in Loop, UTC."),
        "updated_at": ("timestamp", "When the return was last updated in Loop, UTC."),
        "currency": ("text", "ISO 4217 currency code of the return amounts."),
        "return_total": ("decimal", "Total value of returned items."),
        "refund": ("decimal", "Refund amount issued for the return."),
        "handling_fee": ("decimal", "Handling fee charged on the return."),
        "gift_card": ("decimal", "Gift card amount issued for the return."),
        "exchange_total": ("decimal", "Total value of exchange items."),
        "upsell": ("decimal", "Additional upsell amount paid on an exchange."),
    },
)
# The manifest: what this source can load, for any orchestrator.
TABLES = (RETURNS.manifest,)


def windowed(shop_id: str) -> WindowedSource:
    """Loop Returns for one shop, behind the ``kit.windowed`` interface."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, shop_id, start, end)

    return WindowedSource(SOURCE, TABLES, window)


def read(
    env: Mapping[str, str], shop_id: str, start: datetime, end: datetime
) -> DltSource:
    """Every header updated in ``[start, end)``, in any state, as one merge
    resource. Settings fail before any request."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "headers": {"Accept": "application/json"},
            "auth": APIKeyAuth(
                name="X-Authorization",
                api_key=text_value(SETTINGS.read(env), "api_key"),
                location="header",
            ),
            "paginator": JSONLinkPaginator(next_url_path="nextPageUrl"),
            "session": Client(request_timeout=REQUEST_TIMEOUT_SECONDS).session,
        },
        "resources": [
            # One page of states, as rest_api reads a parent's pages.
            dlt.resource(
                [[{"state": state} for state in STATES]],
                name="return_states",
                selected=False,
            ),
            resource(
                RETURNS,
                {
                    "from": utc_text(start - PAD, "+00:00"),
                    "to": utc_text(end + PAD, "+00:00"),
                    "filter": "updated_at",
                    "state": "{resources.return_states.state}",
                    "paginate": "true",
                    "pageSize": PAGE_SIZE,
                },
                _return_row(shop_id),
            ),
        ],
    }
    return rest_api_source(config, name=SOURCE)


def _return_row(shop_id: str) -> Callable[[object], Row]:
    """A dlt map step: a return and its lines in ``shop_id``. Three fields take
    their raw names, and a value Loop does not have loads as null."""

    def row(item: object) -> Row:
        record = {
            name: None if value in ABSENT else value
            for name, value in (json_object(item) or {}).items()
        }
        result = RETURNS.row(
            record
            | {
                "shop_id": shop_id,
                "return_id": record.get("id"),
                "shopify_order_id": record.get("provider_order_id"),
                "return_state": record.get("state"),
            }
        )
        for child, (key,) in RETURNS.nested_required.items():
            seen: set[str] = set()
            for line in cast(list[Row], result[child]):
                for name, value in line.items():
                    if value in ABSENT:
                        line[name] = None
                if line[key] is None or str(line[key]) in seen:
                    raise ValueError(f"Loop returned missing or duplicate {key}")
                seen.add(str(line[key]))
        return result

    return row
