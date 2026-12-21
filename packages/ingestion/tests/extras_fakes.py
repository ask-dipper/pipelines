"""Fake Admin GraphQL answers for an order's fulfillment and attribution reads.

``FakeShop.extras`` holds each order's extras with whole lists; these
functions serve them paged and truncated as Shopify does.
"""

from __future__ import annotations

from collections.abc import Mapping

from analytics_ingestion.shopify.jsonvalue import JsonObject, as_list, objects
from analytics_ingestion.shopify.order_queries import (
    EXTRA_CONNECTIONS,
    EXTRA_FIRST_PAGE,
    EXTRA_FOLLOW_PAGE,
    EXTRA_FULFILLMENT_PAGE,
    EXTRA_LINE_PAGE,
    EXTRA_LINES,
    EXTRA_METAFIELD_PAGE,
    FULFILLMENT_LIMIT,
    FULFILLMENT_ORDER_FULFILLMENT_PAGE,
)

EMPTY: JsonObject = {
    "note": None,
    "sourceIdentifier": None,
    "customAttributes": [],
    "app": None,
    "channelInformation": None,
    "customerJourneySummary": None,
    "fulfillments": [],
    "fulfillmentOrders": [],
    "metafields": [],
}


def nodes_page(nodes: list[JsonObject], start: int, size: int) -> JsonObject:
    """One page of ``nodes`` whose cursor is the offset of the next page."""
    more = start + size < len(nodes)
    return {
        "nodes": nodes[start : start + size],
        "pageInfo": {
            "hasNextPage": more,
            "endCursor": str(start + size) if more else None,
        },
    }


def visit(source: str, campaign: str | None = None) -> JsonObject:
    return {
        "id": f"gid://shopify/CustomerVisit/{source}",
        "occurredAt": "2026-09-29T12:00:00Z",
        "source": source,
        "sourceType": "AD" if campaign else None,
        "sourceDescription": None,
        "landingPage": "https://shop.example/products/blanket",
        "referrerUrl": None,
        "referralCode": None,
        "utmParameters": None
        if campaign is None
        else {
            "source": source,
            "medium": "cpc",
            "campaign": campaign,
            "content": None,
            "term": None,
        },
    }


def fulfillment_order(number: int, lines: int = 1) -> JsonObject:
    return {
        "id": f"gid://shopify/FulfillmentOrder/{number}",
        "status": "CLOSED",
        "requestStatus": "ACCEPTED",
        "createdAt": "2026-09-30T00:00:00Z",
        "updatedAt": "2026-10-01T00:00:00Z",
        "fulfillAt": None,
        "fulfillBy": None,
        "assignedLocation": {
            "name": "3PL",
            "location": {"id": "gid://shopify/Location/4"},
        },
        "deliveryMethod": {
            "methodType": "SHIPPING",
            "serviceCode": "ground",
            "presentedName": "Ground",
        },
        "fulfillmentHolds": [],
        "lineItems": [
            {
                "id": f"gid://shopify/FulfillmentOrderLineItem/{number * 100 + n}",
                "totalQuantity": 1,
                "remainingQuantity": 0,
                "lineItem": {"id": f"gid://shopify/LineItem/{n}"},
            }
            for n in range(1, lines + 1)
        ],
    }


def fulfillment(number: int, lines: int = 1) -> JsonObject:
    return {
        "id": f"gid://shopify/Fulfillment/{number}",
        "name": f"#1-F{number}",
        "status": "SUCCESS",
        "displayStatus": "DELIVERED",
        "createdAt": "2026-09-30T06:00:00Z",
        "updatedAt": "2026-10-01T00:00:00Z",
        "deliveredAt": "2026-10-01T00:00:00Z",
        "estimatedDeliveryAt": None,
        "inTransitAt": None,
        "totalQuantity": lines,
        "location": {"id": "gid://shopify/Location/4"},
        "service": {"handle": "manual", "serviceName": "Manual"},
        "trackingInfo": [
            {"company": "UPS", "number": f"1Z{number}", "url": None},
        ],
        "fulfillmentLineItems": [
            {
                "id": f"gid://shopify/FulfillmentLineItem/{number * 100 + n}",
                "quantity": 1,
                "lineItem": {"id": f"gid://shopify/LineItem/{n}"},
            }
            for n in range(1, lines + 1)
        ],
    }


def _served(full: JsonObject) -> JsonObject:
    """An extras node as the batched read serves it: first pages only."""
    all_fulfillments = objects(full["fulfillments"], "fulfillments")
    count = full.get(
        "fulfillmentsCount",
        {"count": len(all_fulfillments), "precision": "EXACT"},
    )
    return {
        **full,
        "fulfillmentsCount": count,
        "fulfillments": [
            {**item, "fulfillmentLineItems": _first(item, "fulfillmentLineItems")}
            for item in all_fulfillments[:EXTRA_FULFILLMENT_PAGE]
        ],
        "fulfillmentOrders": nodes_page(
            [
                {**item, "lineItems": _first(item, "lineItems")}
                for item in objects(full["fulfillmentOrders"], "fulfillmentOrders")
            ],
            0,
            EXTRA_FIRST_PAGE,
        ),
        "metafields": nodes_page(
            objects(full["metafields"], "metafields"), 0, EXTRA_METAFIELD_PAGE
        ),
    }


def _first(item: JsonObject, name: str) -> JsonObject:
    return nodes_page(objects(item[name], name), 0, EXTRA_LINE_PAGE)


def _full(
    orders: Mapping[str, JsonObject], extras: Mapping[str, JsonObject], identity: str
) -> JsonObject | None:
    data = orders.get(identity)
    if data is None:
        return None
    return {
        "id": identity,
        "updatedAt": data["updatedAt"],
        **EMPTY,
        **extras.get(identity, {}),
    }


def route_extras(
    orders: Mapping[str, JsonObject],
    extras: Mapping[str, JsonObject],
    query: str,
    variables: JsonObject,
) -> JsonObject | None:
    """The answer to an extras read, or None for any other query."""
    if "customerJourneySummary" in query:
        ids = as_list(variables["ids"], "ids")
        found = [_full(orders, extras, str(item)) for item in ids]
        return {"nodes": [None if item is None else _served(item) for item in found]}
    if "... on FulfillmentOrder { order { id updatedAt } fulfillments(" in query:
        return _fulfillment_order_fulfillments_page(orders, extras, variables)
    if any(f"... on {kind} {{" in query for kind in EXTRA_LINES):
        return _lines_page(extras, query, variables)
    if "order(id: $id) { id updatedAt" not in query:
        return None
    full = _full(orders, extras, str(variables["id"]))
    if full is None:
        return {"order": None}
    head: JsonObject = {"id": full["id"], "updatedAt": full["updatedAt"]}
    if f"fulfillments(first: {FULFILLMENT_LIMIT})" in query:
        all_items = objects(full["fulfillments"], "fulfillments")
        items = all_items[:FULFILLMENT_LIMIT]
        served = [
            {**item, "fulfillmentLineItems": _first(item, "fulfillmentLineItems")}
            for item in items
        ]
        count = full.get(
            "fulfillmentsCount",
            {"count": len(all_items), "precision": "EXACT"},
        )
        return {
            "order": {
                **head,
                "fulfillmentsCount": count,
                "fulfillments": served,
            }
        }
    name = next(name for name in EXTRA_CONNECTIONS if f"{name}(first" in query)
    nodes = [
        {**item, "lineItems": _first(item, "lineItems")}
        if "lineItems" in item
        else item
        for item in objects(full[name], name)
    ]
    page = nodes_page(nodes, int(str(variables["after"])), EXTRA_FOLLOW_PAGE)
    return {"order": {**head, name: page}}


def _fulfillment_order_fulfillments_page(
    orders: Mapping[str, JsonObject],
    extras: Mapping[str, JsonObject],
    variables: JsonObject,
) -> JsonObject:
    start = 0 if variables.get("after") is None else int(str(variables["after"]))
    for order_id, value in extras.items():
        for fo in objects(value.get("fulfillmentOrders", []), "fulfillmentOrders"):
            if fo["id"] == variables["id"]:
                full = _full(orders, extras, order_id)
                if full is None:
                    return {"node": None}
                raw = objects(fo.get("fulfillments", []), "fulfillments")
                served = [
                    {
                        **item,
                        "fulfillmentLineItems": _first(item, "fulfillmentLineItems"),
                    }
                    for item in raw
                ]
                page = nodes_page(served, start, FULFILLMENT_ORDER_FULFILLMENT_PAGE)
                return {
                    "node": {
                        "order": {"id": full["id"], "updatedAt": full["updatedAt"]},
                        "fulfillments": page,
                    }
                }
    return {"node": None}


def _lines_page(
    extras: Mapping[str, JsonObject], query: str, variables: JsonObject
) -> JsonObject:
    kind = next(kind for kind in EXTRA_LINES if f"... on {kind} {{" in query)
    name = EXTRA_LINES[kind][0]
    owners = "fulfillmentOrders" if kind == "FulfillmentOrder" else "fulfillments"
    for value in extras.values():
        for owner in objects(value.get(owners, []), owners):
            if owner["id"] == variables["id"]:
                lines = objects(owner[name], name)
                page = nodes_page(lines, int(str(variables["after"])), 100)
                return {"node": {"id": variables["id"], name: page}}
    return {"node": None}


def metafield(number: int, namespace: str = "custom") -> JsonObject:
    return {
        "id": f"gid://shopify/Metafield/{number}",
        "namespace": namespace,
        "key": f"key_{number}",
        "type": "single_line_text_field",
        "value": f"value {number}",
        "createdAt": "2026-09-30T00:00:00Z",
        "updatedAt": "2026-09-30T00:00:00Z",
    }


def rich_extras() -> JsonObject:
    """Extras with every list filled and longer than its first page."""
    held = fulfillment_order(1, lines=EXTRA_LINE_PAGE + 2)
    held["fulfillmentHolds"] = [{"reason": "AWAITING_PAYMENT", "reasonNotes": None}]
    app = {"id": "gid://shopify/App/580111", "name": "Online Store"}
    return {
        "note": "Gift wrap, please",
        "sourceIdentifier": None,
        "customAttributes": [{"key": "gift", "value": "yes"}],
        "app": app,
        "channelInformation": {
            "channelId": "gid://shopify/Channel/1",
            "app": {"id": app["id"], "title": "Online Store"},
        },
        "customerJourneySummary": {
            "ready": True,
            "customerOrderIndex": 0,
            "daysToConversion": 2,
            "momentsCount": {"count": 3, "precision": "EXACT"},
            "firstVisit": visit("google", "fall_sale"),
            "lastVisit": visit("email"),
        },
        "fulfillmentOrders": [held, *(fulfillment_order(n) for n in range(2, 5))],
        "fulfillments": [
            fulfillment(n, lines=EXTRA_LINE_PAGE + 1 if n == 1 else 1)
            for n in range(1, EXTRA_FULFILLMENT_PAGE + 2)
        ],
        "metafields": [
            *(metafield(n) for n in range(1, EXTRA_METAFIELD_PAGE + 4)),
            metafield(99, "secret_tokens"),
        ],
    }
