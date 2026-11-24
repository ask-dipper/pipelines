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

from analytics_ingestion.shopify import field_specs as fs
from analytics_ingestion.shopify import fulfillment_fields as ff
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
    objects,
    optional_bool,
)
from analytics_ingestion.shopify.parse import metafield_rows
from analytics_ingestion.shopify.pipeline import Column, Row

ORDER_ID = text("order_id", "Shopify global ID of the order.", False)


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


def _visit(which: str) -> list[fs.Spec]:
    """First or last visit columns, null when the journey has no such visit."""
    specs: list[fs.Spec] = [
        (
            timestamp(f"{which}_visit_{name}", description.format(which))
            if name == "occurred_at"
            else text(f"{which}_visit_{name}", description.format(which)),
            fs.instant(field) if name == "occurred_at" else fs.string(field),
        )
        for name, field, description in VISIT
    ]
    specs.extend(
        (
            text(
                f"{which}_visit_utm_{utm}",
                f"utm_{utm} URL parameter of the {which} visit.",
            ),
            fs.nested("utmParameters", fs.string(utm)),
        )
        for utm in UTM
    )
    return [(column, fs.nested(f"{which}Visit", read)) for column, read in specs]


def _journey(read: fs.Read) -> fs.Read:
    return fs.nested("customerJourneySummary", read)


ORDER_SPECS = fs.specs(
    (text("note", "Order note entered by the customer or staff."), fs.string("note")),
    (
        text(
            "source_identifier",
            "ID of the order in the channel or app that created it, such as a "
            "marketplace order number.",
        ),
        fs.string("sourceIdentifier"),
    ),
    (
        text("app_id", "ID of the app that created the order."),
        fs.nested("app", fs.string("id")),
    ),
    (
        text(
            "app_name", "Name of the app that created the order, such as Online Store."
        ),
        fs.nested("app", fs.string("name")),
    ),
    (
        text("channel_id", "ID of the sales channel the order came from."),
        fs.nested("channelInformation", fs.string("channelId")),
    ),
    (
        text("channel_app_id", "ID of the app that manages the sales channel."),
        fs.nested("channelInformation", fs.nested("app", fs.string("id"))),
    ),
    (
        text("channel_app_title", "Title of the app that manages the sales channel."),
        fs.nested("channelInformation", fs.nested("app", fs.string("title"))),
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
        _journey(fs.whole("customerOrderIndex")),
    ),
    (
        integer(
            "journey_days_to_conversion",
            "Days from the first visit to the order.",
        ),
        _journey(fs.whole("daysToConversion")),
    ),
    (
        integer("journey_moments_count", "Visits and events before the order."),
        _journey(fs.nested("momentsCount", fs.whole("count"))),
    ),
    (
        text(
            "journey_moments_count_precision",
            "Precision of journey_moments_count: EXACT or AT_LEAST.",
        ),
        _journey(fs.nested("momentsCount", fs.string("precision"))),
    ),
    *((column, _journey(read)) for column, read in [*_visit("first"), *_visit("last")]),
)

ATTRIBUTE_SPECS = fs.specs(
    (
        text("key", "Custom attribute key, such as a cart attribute name."),
        fs.string("key"),
    ),
    (text("value", "Custom attribute value."), fs.string("value")),
)


_ORDER = [SHOP_ID, ORDER_ID]
_FULFILLMENT_ORDER = [
    *_ORDER,
    text("fulfillment_order_id", "Owning fulfillment order.", False),
]
_FULFILLMENT = [*_ORDER, text("fulfillment_id", "Owning fulfillment.", False)]

ORDER_COLUMNS = fs.columns(ORDER_SPECS)
NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("custom_attributes",): [*_ORDER, POSITION, *fs.columns(ATTRIBUTE_SPECS)],
    ("metafields",): [*_ORDER, *metafield_columns("order")],
    ("fulfillment_orders",): [*_ORDER, *fs.columns(ff.FULFILLMENT_ORDER_SPECS)],
    ("fulfillment_orders", "lines"): [
        *_FULFILLMENT_ORDER,
        *fs.columns(ff.FULFILLMENT_ORDER_LINE_SPECS),
    ],
    ("fulfillment_orders", "holds"): [
        *_FULFILLMENT_ORDER,
        POSITION,
        *fs.columns(ff.HOLD_SPECS),
    ],
    ("fulfillments",): [*_ORDER, *fs.columns(ff.FULFILLMENT_SPECS)],
    ("fulfillments", "lines"): [*_FULFILLMENT, *fs.columns(ff.FULFILLMENT_LINE_SPECS)],
    ("fulfillments", "tracking"): [
        *_FULFILLMENT,
        POSITION,
        *fs.columns(ff.TRACKING_SPECS),
    ],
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


def extras_content(base: Row, data: JsonObject) -> Row:
    """Order columns and child lists of an order merged with its extras.
    ``base`` holds the shop and order IDs."""
    attributes = objects(data.get("customAttributes"), "customAttributes")
    orders = [
        ff.fulfillment_order_row(base, item)
        for item in objects(data.get("fulfillmentOrders"), "fulfillmentOrders")
    ]
    fulfillments = [
        ff.fulfillment_row(base, item)
        for item in objects(data.get("fulfillments"), "fulfillments")
    ]
    return {
        **fs.row(ORDER_SPECS, data),
        "custom_attributes": fs.positioned(base, ATTRIBUTE_SPECS, attributes),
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
