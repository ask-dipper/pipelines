"""Every order in the OMS, from ``GET api/Orders``, with the products it ships.

Warehouse orders lack the order's classification and the physical products
of a kit. This list has both. Its rows nest three lists deep, a shipment's
shipping units, their items (offers) and each item's products, which
``products`` flattens into one nested table, ``orders__products``: one row
per product of an offer of a shipping unit, carrying where and how that
shipment was asked to ship. Names, street addresses, phones, emails and
comments are dropped.

VeraCore filters the list by when an order was assigned to its processing
stream, which a row does not carry and an unprocessed order does not have.
So a read first asks for every unprocessed order, then for the window's
orders of any status, and merges both on ``id``.
"""

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import Fields
from analytics_ingestion.veracore.table import (
    Record,
    Table,
    count,
    decimal,
    entries,
    text,
)

_SHIP_TO = ("city", "state", "postal_code", "country")
_REQUESTED = (
    "requested_shipping_option",
    "requested_freight_carrier",
    "requested_freight_service",
    "requested_freight_code",
)
_PASCAL = {
    "city": "City",
    "state": "State",
    "postal_code": "PostalCode",
    "country": "Country",
    "requested_shipping_option": "RequestedShippingOption",
    "requested_freight_carrier": "RequestedFreightCarrier",
    "requested_freight_service": "RequestedFreightService",
    "requested_freight_code": "RequestedFreightCode",
}

PRODUCTS: Fields = {
    "shipment_number": count("The shipment's place in the order, from 1."),
    "shipping_unit_number": count("The shipping unit's place in its shipment, from 1."),
    "line_number": count("The offer's line number on the order."),
    "offer_id": text("Offer ID."),
    "offer_title": text("Offer description."),
    "offer_quantity_ordered": count("Quantity of the offer ordered."),
    "price": decimal("The offer's price."),
    "price_type": text("How the price is counted, such as Each."),
    "product_id": text(
        "Product ID, the physical item; the offer's ID when VeraCore lists no "
        "product for the offer."
    ),
    "product_description": text(
        "Product description; the offer's when no product is listed."
    ),
    "quantity_ordered": count(
        "Pieces of the product ordered; the offer's quantity when no product is listed."
    ),
    "weight": decimal("The product's weight."),
    "weight_type": text("Weight unit, such as oz."),
    "requested_shipping_option": text("The shipping option the order asked for."),
    "requested_freight_carrier": text("The carrier the order asked for."),
    "requested_freight_service": text("The carrier service the order asked for."),
    "requested_freight_code": text("VeraCore carrier code asked for, such as U11."),
    "ship_to_city": text("Ship-to city of the shipment."),
    "ship_to_state": text("Ship-to state or province."),
    "ship_to_postal_code": text("Ship-to postal code."),
    "ship_to_country": text("Ship-to country."),
}


def _distinct(records: list[Record]) -> list[Record]:
    # Multi-box orders repeat whole shipments or units. Compare before
    # projection so recipients with different addresses remain distinct.
    unique: list[Record] = []
    for record in records:
        if record not in unique:
            unique.append(record)
    return unique


def products(order: Record) -> list[Record]:
    """One row per product of each offer of each shipping unit of ``order``.
    An offer VeraCore lists no product for is its own product."""
    rows: list[Record] = []
    shipments = [
        {**shipment, "ShippingUnits": _distinct(entries(shipment, ("ShippingUnits",)))}
        for shipment in entries(order, ("Shipments",))
    ]
    for shipment_number, shipment in enumerate(_distinct(shipments), 1):
        ship_to = json_object(shipment.get("ShipTo")) or {}
        place: Record = {
            "shipment_number": shipment_number,
            **{f"ship_to_{name}": ship_to.get(_PASCAL[name]) for name in _SHIP_TO},
        }
        units = entries(shipment, ("ShippingUnits",))
        for unit_number, unit in enumerate(units, 1):
            asked: Record = {
                **place,
                "shipping_unit_number": unit_number,
                **{name: unit.get(_PASCAL[name]) for name in _REQUESTED},
            }
            for item in entries(unit, ("Items",)):
                rows += [{**asked, **row} for row in _item(item)]
    return rows


def _item(item: Record) -> list[Record]:
    pricing = json_object(item.get("Pricing")) or {}
    offer: Record = {
        "line_number": item.get("LineNumber"),
        "offer_id": item.get("ID"),
        "offer_title": item.get("Title"),
        "offer_quantity_ordered": item.get("QuantityOrdered"),
        "price": pricing.get("Price"),
        "price_type": pricing.get("PriceType"),
    }
    listed = entries(item, ("Products",)) or [
        {
            "ID": item.get("ID"),
            "Description": item.get("Title"),
            "QuantityOrdered": item.get("QuantityOrdered"),
        }
    ]
    return [
        {
            **offer,
            "product_id": product.get("ID"),
            "product_description": product.get("Description"),
            "quantity_ordered": product.get("QuantityOrdered"),
            "weight": product.get("Weight"),
            "weight_type": product.get("WeightType"),
        }
        for product in listed
    ]


ORDERS = Table(
    name="orders",
    path="api/Orders",
    selector="Orders",
    key="id",
    description=(
        "Every order in the OMS, unprocessed ones included, as of the read, "
        "merged on id. A window lists the orders assigned to a processing "
        "stream in it, a time the row does not carry."
    ),
    # VeraCore filters on the stream assignment time, which it does not
    # send; the order time is the nearest the row has.
    window_field="order_dates__utc_order_date",
    bounds=(
        "request.streamAssignedUTCStartDate",
        "request.streamAssignedUTCEndDate",
    ),
    status=("request.status", "All", "Unprocessed"),
    fields={
        "id": text("VeraCore order ID; merge key."),
        "purchase_order": text("Purchase order number."),
        "reference_number": text("Reference number, usually the store's order name."),
        "current_order_status": text(
            "The order's status when it was read: Unprocessed, Processed, "
            "PartiallyShipped, Complete or Canceled."
        ),
        "order_dates__utc_order_date": text(
            "When the order was placed; stands in as the window field."
        ),
        "order_dates__server_date_captured": text(
            "When the VeraCore server captured the order, in the server's time."
        ),
        "order_dates__needed_by_date": text("The order's needed-by date."),
        "order_classification__customer_code": text("Customer code on the order."),
        "order_classification__store": text("The store the order was placed for."),
        "order_classification__order_entry_view": text(
            "The VeraCore view or portal the order came in through."
        ),
        "order_classification__order_processing_stream": text(
            "The order processing stream; empty until the order is processed."
        ),
        "order_classification__campaign_id": text("Campaign ID on the order."),
        "order_classification__rush_order": text(
            "Whether the order is a rush order, as VeraCore writes it."
        ),
        "order_classification__source_type": text("The order's source type."),
        "order_classification__source": text("The order's source."),
        "order_classification__source_detail": text("Detail of the order's source."),
    },
    nested={"products": PRODUCTS},
    built={"products": products},
)
