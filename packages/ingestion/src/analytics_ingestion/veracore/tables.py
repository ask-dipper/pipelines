"""The raw VeraCore tables: their endpoints and declared columns.

dlt names a column as it names a nested field: snake case, with ``__``
between an object and its field, so ``Order.OrderID`` is ``order__order_id``.
A list of objects becomes a nested table, such as ``packages__items``. Only
the columns declared here load, and they exist even before a row fills them,
so staging can read them. Any other field VeraCore returns is dropped,
including every name, street address, phone and email.

Identities, times and flags stay text in VeraCore's spelling (a flag is
``0`` or ``1``), quantities are whole numbers and money and weights exact
decimals; staging gives each its type. Times stay text because VeraCore
writes some with an offset and some without.
"""

from analytics_ingestion.kit.schema import Fields
from analytics_ingestion.veracore.orders import ORDERS
from analytics_ingestion.veracore.table import Table, count, decimal, text


def _order(prefix: str) -> Fields:
    """The order header VeraCore repeats on warehouse orders, packages and
    cancellations, under ``prefix``."""
    return {
        f"{prefix}order_id": text("VeraCore order ID."),
        f"{prefix}purchase_order": text("Purchase order number."),
        f"{prefix}reference_number": text(
            "Reference number, usually the store's order name."
        ),
        f"{prefix}current_order_status": text("The order's status when it was read."),
        f"{prefix}order_dates__utc_order_date": text("When the order was placed."),
        f"{prefix}order_dates__utc_upload_date": text(
            "When the order reached VeraCore."
        ),
        f"{prefix}order_dates__utc_release_date": text(
            "When the order was released to the warehouse."
        ),
        f"{prefix}order_dates__utc_complete_date": text(
            "When the order was completed or canceled."
        ),
        f"{prefix}order_classification__order_processing_stream": text(
            "The order processing stream."
        ),
        f"{prefix}order_classification__source": text("The order's source."),
        f"{prefix}order_classification__source_type": text("The order's source type."),
        f"{prefix}order_classification__rush_order": text(
            "Whether the order is a rush order, 0 or 1."
        ),
    }


_ITEM: Fields = {
    "id": text("Offer ID."),
    "title": text("Offer description."),
    "order_line_number": count("Line number on the order."),
    "order_quantity": count("Quantity ordered on the line."),
}

WAREHOUSE_ORDERS = Table(
    name="warehouse_orders",
    path="api/GetWarehouseOrders",
    selector="WarehouseOrders",
    key="warehouse_order_id",
    description=(
        "Shipping orders VeraCore sent to a warehouse, by creation time, merged "
        "on warehouse_order_id. The order fields are as of the read."
    ),
    window_field="warehouse_order_utc_created_date",
    bounds=("startDate", "endDate"),
    fields={
        "warehouse_order_id": text("Shipping order ID; merge key."),
        "pick_slip_id": text("Pick slip ID, which packages also carry."),
        "warehouse_order_utc_created_date": text(
            "When the shipping order was created; the window field."
        ),
        "facility__id": text("The warehouse system's six-character ID."),
        "facility__name": text("The warehouse's name."),
        "drop_ship__indicator": text("Whether it is a drop shipment, 0 or 1."),
        **_order("order__"),
    },
    nested={
        "items": {
            **_ITEM,
            "quantity_to_ship": count("Quantity this shipping order ships."),
        }
    },
    lists={"items": ("Order", "ShippingOrderItems")},
)

PACKAGES = Table(
    name="packages",
    path="api/GetPackages",
    selector="ShippingUnits",
    # VeraCore sends no package ID (ShippingUnitId is empty), and boxes of
    # one shipment can be identical, so a reread window replaces its rows.
    key=None,
    description=(
        "Packages recorded as shipped, by that time. VeraCore gives no package "
        "ID, so rereading a window replaces the rows stamped with the times it "
        "lists; identical boxes of one shipment stay separate rows."
    ),
    window_field="shipping__utc_recorded_as_shipped",
    # A paged request takes its window only under these names.
    bounds=("request.startDate", "request.endDate"),
    paged=True,
    fields={
        "pick_slip_id": text("Pick slip ID of the shipping order."),
        "store_id": text("Store ID from the order."),
        "void_indicator": text("Whether the package was voided, 0 or 1."),
        "utc_void_date": text("When the package was voided."),
        "shipping__utc_recorded_as_shipped": text(
            "When the package was recorded as shipped; the window field."
        ),
        "shipping__utc_shipped_date_time": text("The ship date on the package."),
        "shipping__freight_carrier": text("Carrier name, such as UPS."),
        "shipping__freight_service": text("Carrier service."),
        "shipping__freight_code": text("VeraCore carrier code, such as U11."),
        "shipping__tracking_number": text("Tracking number."),
        "shipping__ship_to__city": text("Ship-to city."),
        "shipping__ship_to__state": text("Ship-to state or province."),
        "shipping__ship_to__postal_code": text("Ship-to postal code."),
        "shipping__ship_to__country": text("Ship-to country."),
        "shipping__ship_from__warehouse_system_id": text(
            "The warehouse system that shipped it."
        ),
        "shipping__freight__actual_freight": decimal("Negotiated freight cost."),
        "shipping__freight__published_freight": decimal("Published freight cost."),
        "shipping__freight__marked_up_freight": decimal("Marked-up freight charge."),
        "packing__package_type": text("Package type."),
        "packing__package_weight": decimal("Package weight."),
        "packing__weight_type": text("Weight unit, such as LBS."),
        **_order("order__"),
    },
    nested={
        "items": {
            **_ITEM,
            "shipping_unit_quantity": count("Quantity in this package."),
        }
    },
    lists={"items": ("Packing", "Items")},
)

CANCELED_ORDERS = Table(
    name="canceled_orders",
    path="api/GetCanceledOrders",
    selector="CanceledOrders",
    key="order_id",
    description=(
        "Orders VeraCore canceled in full, by cancellation time, merged on "
        "order_id. Staging uses them to mark canceled warehouse orders."
    ),
    window_field="order_dates__utc_complete_date",
    bounds=("startDate", "endDate"),
    fields=_order(""),
    nested={
        "items": {
            **_ITEM,
            "canceled_quantity": count("Quantity canceled."),
            "shipped_quantity": count("Quantity shipped before the cancellation."),
        }
    },
    lists={"items": ("CanceledItems",)},
)

OFFERS = Table(
    name="offers",
    path="api/Offers",
    selector="Offers",
    key="id",
    description=(
        "Every offer (what an order line orders) in the OMS, replaced in full "
        "by each read, so a deleted offer leaves it."
    ),
    flat=True,
    fields={
        "id": text("Offer ID; the key."),
        "title": text("Offer description."),
        "offer_created_server_date_time": text(
            "When the offer was created, in the server's time."
        ),
        "unit_of_measure": text("Unit of measure, such as Each."),
        "bill_of_materials_type": text("Product List, Custom Assembly or another."),
        "status__start_date": text("First orderable date."),
        "status__end_date": text("Last orderable date."),
        "status__inactive__indicator": text("Whether the offer is inactive."),
        "category_paths": (
            "json",
            "The offer's sort categories, as VeraCore lists them.",
        ),
        "custom_categories": ("json", "The offer's custom categories and options."),
    },
)

INVENTORY = Table(
    name="inventory",
    path="api/GetInventoryDetails",
    selector="Inventory",
    key="id",
    description=(
        "Every offer's available stock by warehouse, replaced in full by each read."
    ),
    fields={
        "id": text("Offer ID; the key."),
        "title": text("Offer description."),
        "unit_of_measure": text("Unit of measure."),
    },
    nested={
        "warehouse_balances": {
            "warehouse_system_id": text("The warehouse system's six-character ID."),
            "warehouse_name": text("The warehouse's name."),
            "available": count("On hand less marked and unavailable pieces."),
            "available_with_reserved": count(
                "On hand less unavailable pieces, so it counts pieces marked "
                "for orders."
            ),
        }
    },
    lists={"warehouse_balances": ("WarehouseBalances",)},
)

TABLES: dict[str, Table] = {
    table.name: table
    for table in (
        ORDERS,
        WAREHOUSE_ORDERS,
        PACKAGES,
        CANCELED_ORDERS,
        OFFERS,
        INVENTORY,
    )
}
