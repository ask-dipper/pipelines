"""Raw contract of an order's fulfillment orders and fulfillments (revision 5).

``order_extras_fields`` nests these rows under ``orders``.
"""

from __future__ import annotations

from analytics_ingestion.shopify import field_specs as fs
from analytics_ingestion.shopify.columns import integer, text, timestamp
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    objects,
    optional_ref,
    required_instant,
    required_int,
    required_str,
)
from analytics_ingestion.shopify.pipeline import Row

FULFILLMENT_ORDER_SPECS = fs.specs(
    (
        text("fulfillment_order_id", "Shopify global ID of the fulfillment order."),
        fs.identity("FulfillmentOrder"),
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
        fs.instant("fulfillAt"),
    ),
    (
        timestamp("fulfill_by", "UTC instant by which it must be fulfilled."),
        fs.instant("fulfillBy"),
    ),
    (
        text("assigned_location_id", "Shopify global ID of the assigned location."),
        fs.nested(
            "assignedLocation", lambda data: optional_ref(data, "location", "Location")
        ),
    ),
    (
        text("assigned_location_name", "Name of the assigned location."),
        fs.nested("assignedLocation", fs.string("name")),
    ),
    (
        text(
            "delivery_method_type",
            "Delivery method, such as SHIPPING, LOCAL or PICK_UP.",
        ),
        fs.nested("deliveryMethod", fs.string("methodType")),
    ),
    (
        text("delivery_service_code", "Code of the chosen shipping rate."),
        fs.nested("deliveryMethod", fs.string("serviceCode")),
    ),
    (
        text("delivery_presented_name", "Delivery method name shown to the customer."),
        fs.nested("deliveryMethod", fs.string("presentedName")),
    ),
)

LINE_ITEM: fs.Spec = (
    text("line_item_id", "Shopify global ID of the order line."),
    lambda data: optional_ref(data, "lineItem", "LineItem"),
)

FULFILLMENT_ORDER_LINE_SPECS = fs.specs(
    (
        text(
            "fulfillment_order_line_item_id",
            "Shopify global ID of the fulfillment order line.",
        ),
        fs.identity("FulfillmentOrderLineItem"),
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

HOLD_SPECS = fs.specs(
    (
        text("reason", "Why the fulfillment order is held, such as AWAITING_PAYMENT."),
        lambda data: required_str(data, "reason"),
    ),
    (text("reason_notes", "Staff notes on the hold."), fs.string("reasonNotes")),
)

FULFILLMENT_SPECS = fs.specs(
    (
        text("fulfillment_id", "Shopify global ID of the fulfillment."),
        fs.identity("Fulfillment"),
    ),
    (text("name", "Fulfillment name, such as #1001-F1."), fs.string("name")),
    (
        text("status", "Fulfillment status, such as SUCCESS or CANCELLED."),
        lambda data: required_str(data, "status"),
    ),
    (
        text("display_status", "Shipment status, such as IN_TRANSIT or DELIVERED."),
        fs.string("displayStatus"),
    ),
    (
        timestamp("created_at", "UTC instant the fulfillment was created."),
        lambda data: required_instant(data, "createdAt"),
    ),
    (
        timestamp("updated_at", "UTC instant the fulfillment last changed."),
        lambda data: required_instant(data, "updatedAt"),
    ),
    (timestamp("delivered_at", "UTC instant of delivery."), fs.instant("deliveredAt")),
    (
        timestamp("estimated_delivery_at", "UTC instant of expected delivery."),
        fs.instant("estimatedDeliveryAt"),
    ),
    (
        timestamp("in_transit_at", "UTC instant the shipment left."),
        fs.instant("inTransitAt"),
    ),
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
        fs.nested("service", fs.string("handle")),
    ),
    (
        text("service_name", "Name of the fulfillment service."),
        fs.nested("service", fs.string("serviceName")),
    ),
)

FULFILLMENT_LINE_SPECS = fs.specs(
    (
        text("fulfillment_line_item_id", "Shopify global ID of the fulfillment line."),
        fs.identity("FulfillmentLineItem"),
    ),
    LINE_ITEM,
    (integer("quantity", "Units of the order line shipped."), fs.whole("quantity")),
)

TRACKING_SPECS = fs.specs(
    (text("company", "Carrier name, such as UPS."), fs.string("company")),
    (text("number", "Tracking number."), fs.string("number")),
    (text("url", "Tracking URL."), fs.string("url")),
)


def fulfillment_order_row(base: Row, item: JsonObject) -> Row:
    row = {**base, **fs.row(FULFILLMENT_ORDER_SPECS, item)}
    owner = {**base, "fulfillment_order_id": row["fulfillment_order_id"]}
    lines = objects(item.get("lineItems"), "lineItems")
    holds = objects(item.get("fulfillmentHolds"), "fulfillmentHolds")
    return {
        **row,
        "lines": fs.keyed(
            owner, FULFILLMENT_ORDER_LINE_SPECS, lines, "fulfillment_order_line_item_id"
        ),
        "holds": fs.positioned(owner, HOLD_SPECS, holds),
    }


def fulfillment_row(base: Row, item: JsonObject) -> Row:
    row = {**base, **fs.row(FULFILLMENT_SPECS, item)}
    owner = {**base, "fulfillment_id": row["fulfillment_id"]}
    lines = objects(item.get("fulfillmentLineItems"), "fulfillmentLineItems")
    tracking = objects(item.get("trackingInfo"), "trackingInfo")
    return {
        **row,
        "lines": fs.keyed(
            owner, FULFILLMENT_LINE_SPECS, lines, "fulfillment_line_item_id"
        ),
        "tracking": fs.positioned(owner, TRACKING_SPECS, tracking),
    }
