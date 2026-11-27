"""An offline Loop Returns list endpoint behind dlt's own HTTP session.

``FakeLoop`` answers ``/warehouse/return/list`` through the
``throttled_adapter`` fixture, filtering its records on ``updated_at`` within
the request's inclusive ``from`` and ``to`` and on its one ``state``, or the
live API's default of open, closed and expired, ``page`` rows a page, with a
``nextPageUrl`` until the last page. A first page with no rows is the bare
``[]`` the live API sends.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from urllib.parse import parse_qs, urlencode, urlsplit

import requests

from tests.conftest import ThrottledAdapter

SHOP_ID = "gid://shopify/Shop/1"
HOST = "api.loopreturns.com"
LIST_URL = f"https://{HOST}/api/v1/warehouse/return/list"
# What the list returns when asked for no state.
DEFAULT_STATES = ("open", "closed", "expired")


def api_return(
    return_id: str | int,
    created: str,
    *,
    state: object = "closed",
    order_id: object = "12600441897332",
    **changes: object,
) -> dict[str, object]:
    """One list-endpoint object with the fields the source reads plus PII."""
    record: dict[str, object] = {
        "id": return_id,
        "state": state,
        "created_at": created,
        "updated_at": created,
        "provider_order_id": order_id,
        "order_name": "#1001",
        "currency": "USD",
        "return_total": "189.48",
        "refund": "174.48",
        "handling_fee": "15",
        "gift_card": "0",
        "exchange_total": "N/A",
        "upsell": "0.00",
        "customer": "buyer@example.com",
        "email": "buyer@example.com",
        "tracking_number": "1Z-fixture",
        "line_items": [{"line_item_id": 1, "sku": "SKU-1"}],
        "exchanges": [],
    }
    record.update(changes)
    return record


@dataclass
class FakeLoop:
    records: list[dict[str, object]] = field(default_factory=list)
    page: int = 2
    asked: list[dict[str, str]] = field(default_factory=list)
    keys: list[str] = field(default_factory=list)
    timeouts: list[object] = field(default_factory=list)

    def install(self, adapter: ThrottledAdapter) -> FakeLoop:
        self.timeouts = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        url = urlsplit(request.url or "")
        assert url.path == urlsplit(LIST_URL).path
        query = {key: values[0] for key, values in parse_qs(url.query).items()}
        self.asked.append(query)
        self.keys.append(str(request.headers.get("X-Authorization")))
        low = datetime.fromisoformat(query["from"])
        high = datetime.fromisoformat(query["to"])
        assert query["filter"] == "updated_at"
        states = [query["state"]] if "state" in query else list(DEFAULT_STATES)
        found = [
            record
            for record in self.records
            if low <= datetime.fromisoformat(str(record["updated_at"])) <= high
            and record["state"] in states
        ]
        offset = int(query.get("offset", "0"))
        rows = found[offset : offset + self.page]
        if offset == 0 and not rows:
            return "[]"
        more = offset + self.page < len(found)
        following = {**query, "offset": str(offset + self.page)}
        return json.dumps(
            {
                "returns": rows,
                "nextPageUrl": f"{LIST_URL}?{urlencode(following)}" if more else None,
                "previousPageUrl": None,
            }
        )
