"""Deterministic Admin GraphQL fake for offline inventory tests."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from analytics_ingestion.kit.runtime import Target
from analytics_ingestion.shopify.client import HttpResponse
from analytics_ingestion.shopify.inventory_queries import QUANTITY_NAMES
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object, load_object
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.settings import Settings, ShopifyCredentials
from tests.shopify_fakes import DOMAIN, SHOP

SCOPES = [
    "read_inventory",
    "read_inventory_shipments",
    "read_inventory_transfers",
    "read_locations",
    "read_products",
]
# Nested connections the fake stores as lists, by GraphQL type.
CONNECTIONS = {
    "InventoryItem": ["countryHarmonizedSystemCodes"],
    "InventoryTransfer": ["lineItems", "shipments"],
    "InventoryShipment": ["lineItems"],
}


def _address(city: str = "Salt Lake City") -> JsonObject:
    return {
        "address1": "1 Main St",
        "address2": None,
        "city": city,
        "province": "Utah",
        "provinceCode": "UT",
        "country": "United States",
        "countryCode": "US",
        "zip": "84101",
        "phone": None,
        "latitude": 40.76,
        "longitude": -111.89,
    }


def location(number: int, name: str = "Warehouse") -> JsonObject:
    return {
        "id": f"gid://shopify/Location/{number}",
        "legacyResourceId": str(number),
        "name": name,
        "isActive": True,
        "addressVerified": True,
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-09-01T00:00:00Z",
        "deactivatedAt": None,
        "fulfillsOnlineOrders": True,
        "isFulfillmentService": False,
        "shipsInventory": True,
        "fulfillmentService": None,
        "address": _address(),
        "localPickupSettingsV2": None,
    }


def item(number: int, cost: str = "45.0", codes: int = 0) -> JsonObject:
    return {
        "id": f"gid://shopify/InventoryItem/{number}",
        "legacyResourceId": str(number),
        "sku": f"SKU-{number}",
        "tracked": True,
        "requiresShipping": True,
        "unitCost": {"amount": cost, "currencyCode": "USD"},
        "countryCodeOfOrigin": "US",
        "provinceCodeOfOrigin": None,
        "harmonizedSystemCode": None,
        "measurement": {"weight": {"unit": "POUNDS", "value": 8.2}},
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-09-01T00:00:00Z",
        "variants": {
            "nodes": [{"id": f"gid://shopify/ProductVariant/{number}"}],
            "pageInfo": {"hasNextPage": False},
        },
        "countryHarmonizedSystemCodes": [
            {"countryCode": f"C{n}", "harmonizedSystemCode": f"6301.{n}"}
            for n in range(codes)
        ],
    }


def level(
    item_number: int,
    location_number: int,
    available: int = 10,
    updated: str = "2026-10-01T00:00:00Z",
) -> JsonObject:
    quantities = {name: 0 for name in QUANTITY_NAMES}
    quantities.update(available=available, on_hand=available)
    return {
        "id": (
            f"gid://shopify/InventoryLevel/{location_number}"
            f"?inventory_item_id={item_number}"
        ),
        "isActive": True,
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": updated,
        "item": {"id": f"gid://shopify/InventoryItem/{item_number}"},
        "location": {"id": f"gid://shopify/Location/{location_number}"},
        "quantities": [
            {
                "name": name,
                "quantity": value,
                "updatedAt": updated if value else None,
            }
            for name, value in quantities.items()
        ],
    }


def _snapshot(number: int) -> JsonObject:
    return {
        "name": f"Location {number}",
        "snapshottedAt": "2026-10-01T00:00:00Z",
        "location": {"id": f"gid://shopify/Location/{number}"},
        "address": _address(),
    }


def transfer(number: int, lines: int = 1, status: str = "IN_PROGRESS") -> JsonObject:
    return {
        "id": f"gid://shopify/InventoryTransfer/{number}",
        "name": f"#T{number:04}",
        "referenceName": None,
        "status": status,
        "note": None,
        "tags": ["restock"],
        "dateCreated": "2026-10-01T00:00:00Z",
        "totalQuantity": lines,
        "receivedQuantity": 0,
        "hasTimelineComment": False,
        "origin": _snapshot(1),
        "destination": _snapshot(2),
        "lineItems": [
            {
                "id": f"gid://shopify/InventoryTransferLineItem/{number * 100 + n}",
                "title": "Blanket",
                "inventoryItem": {"id": f"gid://shopify/InventoryItem/{n + 1}"},
                "totalQuantity": 1,
                "shippedQuantity": 1,
                "pickedForShipmentQuantity": 0,
                "processableQuantity": 0,
                "shippableQuantity": 0,
            }
            for n in range(lines)
        ],
        "shipments": [{"id": f"gid://shopify/InventoryShipment/{number}"}],
    }


def shipment(number: int) -> JsonObject:
    return {
        "id": f"gid://shopify/InventoryShipment/{number}",
        "name": f"#T{number:04}-1",
        "barcode": None,
        "status": "IN_TRANSIT",
        "dateCreated": "2026-10-01T00:00:00Z",
        "dateShipped": None,
        "dateReceived": None,
        "lineItemTotalQuantity": 1,
        "totalAcceptedQuantity": 0,
        "totalCanceledQuantity": 0,
        "totalReceivedQuantity": 0,
        "totalRejectedQuantity": 0,
        "tracking": {
            "company": None,
            "trackingNumber": None,
            "trackingUrl": None,
            "arrivesAt": "2026-10-05T00:00:00Z",
        },
        "lineItems": [
            {
                "id": f"gid://shopify/InventoryShipmentLineItem/{number}",
                "inventoryItem": {"id": "gid://shopify/InventoryItem/1"},
                "quantity": 1,
                "acceptedQuantity": 0,
                "rejectedQuantity": 0,
                "canceledQuantity": 0,
                "unreceivedQuantity": 1,
                "createdAt": "2026-10-01T00:00:00Z",
            }
        ],
    }


def _page(nodes: list[JsonObject], start: int, size: int) -> JsonObject:
    more = start + size < len(nodes)
    return {
        "nodes": nodes[start : start + size],
        "pageInfo": {
            "hasNextPage": more,
            "endCursor": str(start + size) if more else None,
        },
    }


@dataclass
class FakeInventoryShop:
    """In-memory shop; tests mutate its lists to inject source behavior.
    ``child_size`` is the page size of every nested connection."""

    locations: list[JsonObject] = field(default_factory=list)
    items: list[JsonObject] = field(default_factory=list)
    levels: list[JsonObject] = field(default_factory=list)
    transfers: list[JsonObject] = field(default_factory=list)
    shipments: list[JsonObject] = field(default_factory=list)
    scopes: list[str] = field(default_factory=lambda: list(SCOPES))
    page_size: int = 50
    child_size: int = 50
    # Locations whose node reads return null, as if deleted mid-run.
    vanished: set[str] = field(default_factory=set)
    on_page: Callable[[FakeInventoryShop, str], None] | None = None
    calls: list[str] = field(default_factory=list)

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, headers, timeout
        request = load_object(body, "request")
        variables = as_object(request.get("variables", {}), "variables")
        payload = {"data": self._route(str(request["query"]), variables)}
        return HttpResponse(200, API_VERSION, None, json.dumps(payload).encode())

    def _route(self, query: str, variables: JsonObject) -> JsonObject:
        if "currentAppInstallation" in query:
            return {
                "shop": {"id": SHOP, "myshopifyDomain": DOMAIN},
                "currentAppInstallation": {
                    "accessScopes": [{"handle": s} for s in self.scopes]
                },
            }
        start = int(str(variables.get("after") or 0))
        if "inventoryLevels(" in query:
            self.calls.append("levels")
            scope = str(variables["id"])
            if scope in self.vanished:
                return {"node": None}
            mine = [
                n for n in self.levels if as_object(n["location"], "l")["id"] == scope
            ]
            return {
                "node": {
                    "id": scope,
                    "inventoryLevels": _page(mine, start, self.page_size),
                }
            }
        if "node(id" in query:
            self.calls.append("follow")
            match = re.search(r"\{ (\w+)\(first: \d+, after: \$after", query)
            assert match is not None
            for store in (self.items, self.transfers, self.shipments):
                for node in store:
                    if node["id"] == variables["id"]:
                        nodes = node[match[1]]
                        assert isinstance(nodes, list)
                        return {
                            "node": {
                                "id": node["id"],
                                match[1]: _page(nodes, start, self.child_size),  # pyright: ignore[reportUnknownArgumentType]
                            }
                        }
            return {"node": None}
        for name, store in (
            ("locations", self.locations),
            ("inventoryItems", self.items),
            ("inventoryTransfers", self.transfers),
            ("inventoryShipments", self.shipments),
        ):
            if f"{{ {name}(first" in query:
                self.calls.append(name)
                if self.on_page is not None:
                    self.on_page(self, name)
                return {
                    name: _page([self._shape(n) for n in store], start, self.page_size)
                }
        raise AssertionError(f"unrouted query: {query[:60]}")

    def _shape(self, data: JsonObject) -> JsonObject:
        """``data`` with each list of nested nodes served as a connection."""
        shaped = dict(data)
        for name in CONNECTIONS.get(str(data["id"]).split("/")[3], []):
            nodes = data[name]
            assert isinstance(nodes, list)
            shaped[name] = _page(nodes, 0, self.child_size)  # pyright: ignore[reportUnknownArgumentType]
        return shaped


def inventory_settings(root: Path) -> Settings:
    """Local settings that load ``root / "shopify_inventory.duckdb"``."""
    return Settings(
        credentials=ShopifyCredentials(DOMAIN, "fixture-token-not-a-secret"),
        dataset="shopify_inventory_raw",
        target=Target("shopify_inventory", "local", root, None),
    )
