"""The raw Extensiv tables: their lists and declared columns.

dlt names a column as it names a nested field: snake case, with ``__``
between an object and its field, so ``readOnly.orderId`` is
``read_only__order_id``. A list of objects becomes a nested table, such as
``orders__items``. Only the columns declared here load, and they exist even
before a row fills them, so staging can read them. Any other field Extensiv
returns is dropped, including every name, company, street, phone, email and
free-text note; an order keeps only its ship-to city, state, postal code and
country.

Times are declared timestamps: Extensiv writes them in the facility's time
zone without an offset, and ``source`` converts each to UTC before it loads.
"""

from dlt.common.data_types import TDataType

from analytics_ingestion.kit.rest import TableSpec
from analytics_ingestion.kit.schema import Fields

BASE_URL = "https://secure-wms.com/"
HAL = "application/hal+json"
# Where a HAL list holds its records, and an order's and receiver's lines.
_EMBEDDED = "_embedded"
ORDER_REL = "http://api.3plCentral.com/rels/orders/order"
ORDER_ITEM_REL = "http://api.3plCentral.com/rels/orders/item"
RECEIVER_REL = "http://api.3plCentral.com/rels/inventory/receiver"
RECEIVER_ITEM_REL = "http://api.3plCentral.com/rels/inventory/receiveritem"
CUSTOMER_REL = "http://api.3plCentral.com/rels/customers/customer"

CUSTOMER = "read_only__customer_identifier__id"
FACILITY = "read_only__facility_identifier__id"


def _text(about: str) -> tuple[TDataType, str]:
    return ("text", about)


def _id(about: str) -> tuple[TDataType, str]:
    return ("bigint", about)


def _number(about: str) -> tuple[TDataType, str]:
    return ("decimal", about)


def _flag(about: str) -> tuple[TDataType, str]:
    return ("bool", about)


def _time(about: str) -> tuple[TDataType, str]:
    return ("timestamp", f"{about} In UTC.")


def _selector(rel: str) -> str:
    return f"{_EMBEDDED}['{rel}']"


_SCOPE: Fields = {
    CUSTOMER: _id("The Extensiv customer ID; always the connection's."),
    FACILITY: _id("The Extensiv facility ID; always the connection's."),
    "read_only__facility_identifier__name": _text("The facility's name."),
}

_SKU: Fields = {
    "item_identifier__id": _id("Extensiv item ID."),
    "item_identifier__sku": _text("SKU."),
    "qualifier": _text("Item qualifier, often empty."),
}

ORDERS = TableSpec(
    name="orders",
    path="orders",
    selector=_selector(ORDER_REL),
    key=("read_only__order_id",),
    window="read_only__last_modified_date",
    required=(CUSTOMER, FACILITY, "read_only__last_modified_date"),
    description=(
        "Warehouse orders by last-modified time, merged on read_only__order_id. "
        "Each read keeps the order as it was then."
    ),
    fields={
        "read_only__order_id": _id("Extensiv order ID; merge key."),
        **_SCOPE,
        "read_only__status": _id("Order status: 0 open, 1 closed, 2 canceled."),
        "read_only__is_closed": _flag("Whether the order is closed."),
        "read_only__fully_allocated": _flag("Whether every line is allocated."),
        "read_only__creation_date": _time("When the order was created."),
        "read_only__last_modified_date": _time(
            "When the order last changed; the window field."
        ),
        "read_only__process_date": _time("When the order was processed (shipped)."),
        "read_only__pick_done_date": _time("When picking finished."),
        "read_only__pack_done_date": _time("When packing finished."),
        "invoice_number": _text("Invoice number assigned to this order."),
        "reference_num": _text("Reference number, usually the store's order name."),
        "external_id": _text("The order's ID in the system that sent it."),
        "po_num": _text("Purchase order number."),
        "billing_code": _text("Billing code."),
        "earliest_ship_date": _time("The earliest ship date asked for."),
        "ship_cancel_date": _time("The date after which the order must not ship."),
        "num_units1": _number("Primary units on the order."),
        "total_weight": _number("Total weight."),
        "total_volume": _number("Total volume."),
        "routing_info__carrier": _text("Carrier, such as UPS."),
        "routing_info__mode": _text("Carrier service."),
        "routing_info__scac_code": _text("Carrier SCAC code."),
        "routing_info__tracking_number": _text("Tracking number."),
        "ship_to__city": _text("Ship-to city."),
        "ship_to__state": _text("Ship-to state or province."),
        "ship_to__zip": _text("Ship-to postal code."),
        "ship_to__country": _text("Ship-to country."),
        "fulfill_inv_info__fulfill_inv_shipping_and_handling": _number(
            "Shipping and handling on the fulfillment invoice."
        ),
        "fulfill_inv_info__fulfill_inv_tax": _number("Tax on the fulfillment invoice."),
        "fulfill_inv_info__fulfill_inv_discount_amount": _number(
            "Discount on the fulfillment invoice."
        ),
    },
    nested={
        "items": {
            "read_only__order_item_id": _id("Extensiv order line ID."),
            **_SKU,
            "external_id": _text("The line's ID in the system that sent it."),
            "qty": _number("Quantity ordered."),
            "allocated_primary_qty": _id(
                "Whole primary units allocated, null when the unit or sum is uncertain."
            ),
            "secondary_qty": _number("Quantity in the secondary unit."),
            "read_only__original_primary_qty": _number(
                "Quantity first ordered, in the primary unit."
            ),
            "read_only__unit_identifier__name": _text("Unit, such as Each."),
            "read_only__fully_allocated": _flag("Whether the line is allocated."),
            "weight_imperial": _number("Weight in pounds."),
            "weight_metric": _number("Weight in kilograms."),
            "fulfill_inv_sale_price": _number("Sale price on the invoice."),
            "is_insert": _flag("Whether the line is an insert."),
        },
        "packages": {
            "package_id": _id("Extensiv package ID."),
            "tracking_number": _text("Tracking number for this package."),
            "carrier": _text("Carrier for this package."),
            "ship_date": _time("When this package shipped."),
            "package_type_id": _id("Package type ID."),
            "package_def_identifier__name": _text("Package definition, such as a box."),
            "length": _number("Length."),
            "width": _number("Width."),
            "height": _number("Height."),
            "weight": _number("Weight."),
            "create_date": _time("When the package was created."),
            "cod": _flag("Whether it ships cash on delivery."),
            "ucc128": _id("Sequence number the UCC-128 carton label is built from."),
            "carton_id": _text("Carton ID, the full UCC-128 label when one is used."),
        },
    },
    lists={
        "items": (_EMBEDDED, ORDER_ITEM_REL),
        "packages": ("readOnly", "packages"),
    },
    nested_required={
        "items": ("read_only__order_item_id",),
        "packages": ("package_id",),
    },
)

RECEIVERS = TableSpec(
    name="receivers",
    path="inventory/receivers",
    selector=_selector(RECEIVER_REL),
    key=("read_only__receiver_id",),
    window="read_only__last_modified_date",
    required=(CUSTOMER, FACILITY, "read_only__last_modified_date"),
    description=(
        "Receipts of stock into the warehouse by last-modified time, merged on "
        "read_only__receiver_id."
    ),
    fields={
        "read_only__receiver_id": _id("Extensiv receiver ID; merge key."),
        **_SCOPE,
        "read_only__status": _id("Receiver status: 0 open, 1 closed, 2 canceled."),
        "read_only__receiver_type": _id("Receiver type: 0 receipt, 1 return."),
        "read_only__creation_date": _time("When the receiver was created."),
        "read_only__last_modified_date": _time(
            "When the receiver last changed; the window field."
        ),
        "reference_num": _text("Reference number."),
        "po_num": _text("Purchase order number."),
        "arrival_date": _time("When the shipment arrived."),
        "expected_date": _time("When the shipment was expected."),
        "carrier": _text("Inbound carrier."),
        "bill_of_lading": _text("Bill of lading."),
        "trailer_number": _text("Trailer number."),
        "seal_number": _text("Seal number."),
    },
    nested={
        "items": {
            "read_only__receive_item_id": _id("Extensiv receive line ID."),
            **_SKU,
            "qty": _number("Quantity received."),
            "secondary_qty": _number("Quantity in the secondary unit."),
            "read_only__unit_identifier__name": _text("Unit, such as Each."),
            "read_only__fully_shipped_date": _time(
                "When the received stock had all shipped."
            ),
            "location_info__display": _text("Where the stock was put away."),
            "weight_imperial": _number("Weight in pounds."),
            "weight_metric": _number("Weight in kilograms."),
            "on_hold": _flag("Whether the line is on hold."),
        }
    },
    lists={"items": (_EMBEDDED, RECEIVER_ITEM_REL)},
    nested_required={"items": ("read_only__receive_item_id",)},
)

STOCK = TableSpec(
    name="stock",
    path="inventory/stocksummaries",
    selector="summaries",
    key=("item_identifier__id", "qualifier"),
    required=("facility_id",),
    description=(
        "Each item's stock in the facility when read, replaced in full by each read."
    ),
    fields={
        **_SKU,
        "facility_id": _id("The Extensiv facility ID; always the connection's."),
        "total_received": _number("Quantity ever received."),
        "on_hand": _number("Quantity in the building."),
        "allocated": _number("Quantity allocated to orders."),
        "on_hold": _number("Quantity on hold."),
        "available": _number("Quantity free to allocate."),
    },
)

# Keep the order even when all charges disappear: the merge replaces its children.
BILLING = TableSpec(
    name="order_billing",
    path="orders",
    selector=_selector(ORDER_REL),
    key=ORDERS.key,
    window=ORDERS.window,
    required=ORDERS.required,
    description="Orders read with billing detail, including orders without charges.",
    fields={
        name: ORDERS.fields[name]
        for name in (*ORDERS.key, *ORDERS.required, "invoice_number")
    },
    lists={"charges": ("charges",)},
    nested_required={"charges": ("charge_index", "detail_index")},
    nested={
        "charges": {
            "charge_index": _id("Position of this charge within the order, from zero."),
            "detail_index": _id("Position within the charge, from zero."),
            "charge_type": _id("Extensiv charge type code."),
            "subtotal": _number(
                "Charge subtotal in invoice currency, repeated across details."
            ),
            "charge_label": _text("Billing charge label."),
            "sku": _text("SKU billed for this detail."),
            "unit_description": _text("Unit used to calculate the charge."),
            "charge_per_unit": _number("Rate per billing unit in invoice currency."),
            "num_units": _number("Number of units billed."),
        }
    },
)

SPECS = (ORDERS, RECEIVERS, STOCK, BILLING)
