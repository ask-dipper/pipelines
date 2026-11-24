"""Raw contract of an order's attribution and fulfillment data (revision 5).

``order_extras`` reads this data beside each order page. The order columns
here extend ``orders``; the lists become child tables nested under it. Every
column is stored nullable: orders loaded before revision 5 have no evidence
for them. A selected field missing from a response still fails the order.

=================================  ==========================================
Logical table                      Physical table
=================================  ==========================================
order_custom_attributes            ``orders__custom_attributes``
order_metafields                   ``orders__metafields``
fulfillment_orders                 ``orders__fulfillment_orders``
fulfillment_order_lines            ``orders__fulfillment_orders__lines``
fulfillment_order_holds            ``orders__fulfillment_orders__holds``
fulfillments                       ``orders__fulfillments``
fulfillment_lines                  ``orders__fulfillments__lines``
fulfillment_tracking               ``orders__fulfillments__tracking``
=================================  ==========================================
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import replace

from analytics_ingestion.shopify.columns import (
    POSITION,
    SHOP_ID,
    boolean,
    integer,
    metafield_columns,
    text,
    timestamp,
)
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    gid,
    objects,
    optional_bool,
    optional_instant,
    optional_int,
    optional_object,
    optional_ref,
    optional_str,
    required_instant,
    required_int,
    required_str,
)
from analytics_ingestion.shopify.parse import metafield_rows
from analytics_ingestion.shopify.pipeline import Column, Row

Read = Callable[[JsonObject], object]
# A column and how it is read from its source object.
Spec = tuple[Column, Read]

ORDER_ID = text("order_id", "Shopify global ID of the order.", False)


def _specs(*pairs: Spec) -> list[Spec]:
    return [(replace(column, nullable=True), read) for column, read in pairs]


def _columns(specs: Sequence[Spec]) -> list[Column]:
    return [column for column, _ in specs]


def _row(specs: Sequence[Spec], data: JsonObject | None) -> Row:
    return {column.name: None if data is None else read(data) for column, read in specs}


def _in(field: str, read: Read) -> Read:
    """``read`` applied to the nullable object ``field``; null without it."""

    def inner(data: JsonObject) -> object:
        nested = optional_object(data, field)
        return None if nested is None else read(nested)

    return inner


def _str(field: str) -> Read:
    return lambda data: optional_str(data, field)


def _at(field: str) -> Read:
    return lambda data: optional_instant(data, field)


def _int(field: str) -> Read:
    return lambda data: optional_int(data, field)


def _id(kind: str) -> Read:
    return lambda data: gid(data.get("id"), kind, f"{kind}.id")


VISIT = (
    ("id", "id", "Shopify global ID of the {0} visit."),
    ("occurred_at", "occurredAt", "UTC instant the {0} visit started."),
    ("source", "source", "Where the {0} visit came from, such as google or email."),
    ("source_type", "sourceType", "Marketing tactic of the {0} visit, such as AD."),
    (
        "source_description",
        "sourceDescription",
        "Shopify's description of the {0} visit source.",
    ),
    ("landing_page", "landingPage", "URL the {0} visit landed on."),
    ("referrer_url", "referrerUrl", "Page that linked to the store on the {0} visit."),
    (
        "referral_code",
        "referralCode",
        "ref, source or r URL parameter of the {0} visit.",
    ),
)
UTM = ("source", "medium", "campaign", "content", "term")


def _visit(which: str) -> list[Spec]:
    """First or last visit columns, null when the journey has no such visit."""
    specs: list[Spec] = [
        (
            timestamp(f"{which}_visit_{name}", description.format(which))
            if name == "occurred_at"
            else text(f"{which}_visit_{name}", description.format(which)),
            _at(field) if name == "occurred_at" else _str(field),
        )
        for name, field, description in VISIT
    ]
    specs.extend(
        (
            text(
                f"{which}_visit_utm_{utm}",
                f"utm_{utm} URL parameter of the {which} visit.",
            ),
            _in("utmParameters", _str(utm)),
        )
        for utm in UTM
    )
    return [(column, _in(f"{which}Visit", read)) for column, read in specs]


def _journey(read: Read) -> Read:
    return _in("customerJourneySummary", read)


ORDER_SPECS = _specs(
    (text("note", "Order note entered by the customer or staff."), _str("note")),
    (
        text(
            "source_identifier",
            "ID of the order in the channel or app that created it, such as a "
            "marketplace order number.",
        ),
        _str("sourceIdentifier"),
    ),
    (text("app_id", "ID of the app that created the order."), _in("app", _str("id"))),
    (
        text(
            "app_name", "Name of the app that created the order, such as Online Store."
        ),
        _in("app", _str("name")),
    ),
    (
        text("channel_id", "ID of the sales channel the order came from."),
        _in("channelInformation", _str("channelId")),
    ),
    (
        text("channel_app_id", "ID of the app that manages the sales channel."),
        _in("channelInformation", _in("app", _str("id"))),
    ),
    (
        text("channel_app_title", "Title of the app that manages the sales channel."),
        _in("channelInformation", _in("app", _str("title"))),
    ),
    (
        boolean(
            "journey_ready",
            "Whether Shopify had attributed the order's visits when it was read; "
            "visit columns are null while it had not. Null without a journey.",
        ),
        _journey(lambda data: optional_bool(data, "ready")),
    ),
    (
        integer(
            "journey_customer_order_index",
            "Position of the order in the customer's order history.",
        ),
        _journey(_int("customerOrderIndex")),
    ),
    (
        integer(
            "journey_days_to_conversion",
            "Days from the first visit to the order.",
        ),
        _journey(_int("daysToConversion")),
    ),
    (
        integer("journey_moments_count", "Visits and events before the order."),
        _journey(_in("momentsCount", _int("count"))),
    ),
    (
        text(
            "journey_moments_count_precision",
            "Precision of journey_moments_count: EXACT or AT_LEAST.",
        ),
        _journey(_in("momentsCount", _str("precision"))),
    ),
    *((column, _journey(read)) for column, read in [*_visit("first"), *_visit("last")]),
)

ATTRIBUTE_SPECS = _specs(
    (text("key", "Custom attribute key, such as a cart attribute name."), _str("key")),
    (text("value", "Custom attribute value."), _str("value")),
)

FULFILLMENT_ORDER_SPECS = _specs(
    (
        text("fulfillment_order_id", "Shopify global ID of the fulfillment order."),
        _id("FulfillmentOrder"),
    ),
    (
        text("status", "Fulfillment order status, such as OPEN, ON_HOLD or CLOSED."),
        lambda data: required_str(data, "status"),
    ),
    (
        text(
            "request_status",
            "Status of the request to a fulfillment service, such as ACCEPTED.",
        ),
        lambda data: required_str(data, "requestStatus"),
    ),
    (
        timestamp("created_at", "UTC instant the fulfillment order was created."),
        lambda data: required_instant(data, "createdAt"),
    ),
    (
        timestamp("updated_at", "UTC instant the fulfillment order last changed."),
        lambda data: required_instant(data, "updatedAt"),
    ),
    (
        timestamp(
            "fulfill_at", "UTC instant the fulfillment order is ready to fulfill."
        ),
        _at("fulfillAt"),
    ),
    (
        timestamp("fulfill_by", "UTC instant by which it must be fulfilled."),
        _at("fulfillBy"),
    ),
    (
        text("assigned_location_id", "Shopify global ID of the assigned location."),
        _in(
            "assignedLocation", lambda data: optional_ref(data, "location", "Location")
        ),
    ),
    (
        text("assigned_location_name", "Name of the assigned location."),
        _in("assignedLocation", _str("name")),
    ),
    (
        text(
            "delivery_method_type",
            "Delivery method, such as SHIPPING, LOCAL or PICK_UP.",
        ),
        _in("deliveryMethod", _str("methodType")),
    ),
    (
        text("delivery_service_code", "Code of the chosen shipping rate."),
        _in("deliveryMethod", _str("serviceCode")),
    ),
    (
        text("delivery_presented_name", "Delivery method name shown to the customer."),
        _in("deliveryMethod", _str("presentedName")),
    ),
)

LINE_ITEM: Spec = (
    text("line_item_id", "Shopify global ID of the order line."),
    lambda data: optional_ref(data, "lineItem", "LineItem"),
)

FULFILLMENT_ORDER_LINE_SPECS = _specs(
    (
        text(
            "fulfillment_order_line_item_id",
            "Shopify global ID of the fulfillment order line.",
        ),
        _id("FulfillmentOrderLineItem"),
    ),
    LINE_ITEM,
    (
        integer("total_quantity", "Units of the order line in the fulfillment order."),
        lambda data: required_int(data, "totalQuantity"),
    ),
    (
        integer("remaining_quantity", "Units still to fulfill."),
        lambda data: required_int(data, "remainingQuantity"),
    ),
)

HOLD_SPECS = _specs(
    (
        text("reason", "Why the fulfillment order is held, such as AWAITING_PAYMENT."),
        lambda data: required_str(data, "reason"),
    ),
    (text("reason_notes", "Staff notes on the hold."), _str("reasonNotes")),
)

FULFILLMENT_SPECS = _specs(
    (
        text("fulfillment_id", "Shopify global ID of the fulfillment."),
        _id("Fulfillment"),
    ),
    (text("name", "Fulfillment name, such as #1001-F1."), _str("name")),
    (
        text("status", "Fulfillment status, such as SUCCESS or CANCELLED."),
        lambda data: required_str(data, "status"),
    ),
    (
        text("display_status", "Shipment status, such as IN_TRANSIT or DELIVERED."),
        _str("displayStatus"),
    ),
    (
        timestamp("created_at", "UTC instant the fulfillment was created."),
        lambda data: required_instant(data, "createdAt"),
    ),
    (
        timestamp("updated_at", "UTC instant the fulfillment last changed."),
        lambda data: required_instant(data, "updatedAt"),
    ),
    (timestamp("delivered_at", "UTC instant of delivery."), _at("deliveredAt")),
    (
        timestamp("estimated_delivery_at", "UTC instant of expected delivery."),
        _at("estimatedDeliveryAt"),
    ),
    (timestamp("in_transit_at", "UTC instant the shipment left."), _at("inTransitAt")),
    (
        integer("total_quantity", "Units in the fulfillment."),
        lambda data: required_int(data, "totalQuantity"),
    ),
    (
        text("location_id", "Shopify global ID of the location it shipped from."),
        lambda data: optional_ref(data, "location", "Location"),
    ),
    (
        text("service_handle", "Handle of the fulfillment service, such as manual."),
        _in("service", _str("handle")),
    ),
    (
        text("service_name", "Name of the fulfillment service."),
        _in("service", _str("serviceName")),
    ),
)

FULFILLMENT_LINE_SPECS = _specs(
    (
        text("fulfillment_line_item_id", "Shopify global ID of the fulfillment line."),
        _id("FulfillmentLineItem"),
    ),
    LINE_ITEM,
    (integer("quantity", "Units of the order line shipped."), _int("quantity")),
)

TRACKING_SPECS = _specs(
    (text("company", "Carrier name, such as UPS."), _str("company")),
    (text("number", "Tracking number."), _str("number")),
    (text("url", "Tracking URL."), _str("url")),
)

_ORDER = [SHOP_ID, ORDER_ID]
_FULFILLMENT_ORDER = [
    *_ORDER,
    text("fulfillment_order_id", "Owning fulfillment order.", False),
]
_FULFILLMENT = [*_ORDER, text("fulfillment_id", "Owning fulfillment.", False)]

ORDER_COLUMNS = _columns(ORDER_SPECS)
NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("custom_attributes",): [*_ORDER, POSITION, *_columns(ATTRIBUTE_SPECS)],
    ("metafields",): [*_ORDER, *metafield_columns("order")],
    ("fulfillment_orders",): [*_ORDER, *_columns(FULFILLMENT_ORDER_SPECS)],
    ("fulfillment_orders", "lines"): [
        *_FULFILLMENT_ORDER,
        *_columns(FULFILLMENT_ORDER_LINE_SPECS),
    ],
    ("fulfillment_orders", "holds"): [
        *_FULFILLMENT_ORDER,
        POSITION,
        *_columns(HOLD_SPECS),
    ],
    ("fulfillments",): [*_ORDER, *_columns(FULFILLMENT_SPECS)],
    ("fulfillments", "lines"): [*_FULFILLMENT, *_columns(FULFILLMENT_LINE_SPECS)],
    ("fulfillments", "tracking"): [*_FULFILLMENT, POSITION, *_columns(TRACKING_SPECS)],
}
TABLE_DESCRIPTIONS = {
    "orders__custom_attributes": (
        "One row per custom (note) attribute of an order, by position; "
        "revision 5 and later."
    ),
    "orders__metafields": "One row per order metafield; revision 5 and later.",
    "orders__fulfillment_orders": (
        "One row per fulfillment order: a group of lines to fulfill from one "
        "location. Revision 5 and later."
    ),
    "orders__fulfillment_orders__lines": "One row per line of a fulfillment order.",
    "orders__fulfillment_orders__holds": (
        "One row per hold on a fulfillment order, by position."
    ),
    "orders__fulfillments": (
        "One row per fulfillment (shipment), including cancelled ones; "
        "revision 5 and later."
    ),
    "orders__fulfillments__lines": "One row per order line in a fulfillment.",
    "orders__fulfillments__tracking": (
        "One row per tracking number of a fulfillment, by position."
    ),
}


def _positioned(
    base: Row, specs: Sequence[Spec], items: Sequence[JsonObject]
) -> list[Row]:
    return [
        {**base, "position": position, **_row(specs, item)}
        for position, item in enumerate(items)
    ]


def _keyed(
    base: Row, specs: Sequence[Spec], items: Sequence[JsonObject], key: str
) -> list[Row]:
    rows = [{**base, **_row(specs, item)} for item in items]
    return sorted(rows, key=lambda row: str(row[key]))


def _fulfillment_order(base: Row, item: JsonObject) -> Row:
    row = {**base, **_row(FULFILLMENT_ORDER_SPECS, item)}
    owner = {**base, "fulfillment_order_id": row["fulfillment_order_id"]}
    lines = objects(item.get("lineItems"), "lineItems")
    holds = objects(item.get("fulfillmentHolds"), "fulfillmentHolds")
    return {
        **row,
        "lines": _keyed(
            owner, FULFILLMENT_ORDER_LINE_SPECS, lines, "fulfillment_order_line_item_id"
        ),
        "holds": _positioned(owner, HOLD_SPECS, holds),
    }


def _fulfillment(base: Row, item: JsonObject) -> Row:
    row = {**base, **_row(FULFILLMENT_SPECS, item)}
    owner = {**base, "fulfillment_id": row["fulfillment_id"]}
    lines = objects(item.get("fulfillmentLineItems"), "fulfillmentLineItems")
    tracking = objects(item.get("trackingInfo"), "trackingInfo")
    return {
        **row,
        "lines": _keyed(
            owner, FULFILLMENT_LINE_SPECS, lines, "fulfillment_line_item_id"
        ),
        "tracking": _positioned(owner, TRACKING_SPECS, tracking),
    }


def extras_content(base: Row, data: JsonObject) -> Row:
    """Order columns and child lists of an order merged with its extras.
    ``base`` holds the shop and order IDs."""
    attributes = objects(data.get("customAttributes"), "customAttributes")
    orders = [
        _fulfillment_order(base, item)
        for item in objects(data.get("fulfillmentOrders"), "fulfillmentOrders")
    ]
    fulfillments = [
        _fulfillment(base, item)
        for item in objects(data.get("fulfillments"), "fulfillments")
    ]
    return {
        **_row(ORDER_SPECS, data),
        "custom_attributes": _positioned(base, ATTRIBUTE_SPECS, attributes),
        "metafields": sorted(
            metafield_rows(base, data), key=lambda row: str(row["metafield_id"])
        ),
        "fulfillment_orders": sorted(
            orders, key=lambda row: str(row["fulfillment_order_id"])
        ),
        "fulfillments": sorted(
            fulfillments, key=lambda row: str(row["fulfillment_id"])
        ),
    }
