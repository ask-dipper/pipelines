"""The reports VeraCore's Dynamic Reporting is asked for, and their columns.

Every column is text, as VeraCore writes it; staging gives each its type. A
column lists the report's own heading first and then any alias the report
shows it under.
"""

from analytics_ingestion.veracore.reports import Column, Report


def _same(name: str, heading: str, about: str) -> Column:
    return (name, (heading,), about)


_PRODUCT: tuple[Column, ...] = (
    _same("product_id", "Product ID", "Product ID, the physical item."),
    _same("product_description", "Product Description", "Product description."),
)

INVENTORY_BALANCES = Report(
    name="inventory_balances",
    setting="inventory_report",
    default="Inventory (By Warehouse)",
    description=(
        "Stock balances per product version and warehouse, from a Dynamic "
        "Reporting report: one copy per day, which _snapshot_date names. A "
        "later read of a day replaces that day's copy."
    ),
    daily=True,
    listed=(
        *_PRODUCT,
        _same("product_owner_id", "Product Owner ID", "The product owner's ID."),
        _same(
            "product_owner_description",
            "Product Owner Description",
            "The product owner's name.",
        ),
        _same("product_warehouse_id", "Product Warehouse ID", "Warehouse ID."),
        _same("warehouse_description", "Warehouse Description", "Warehouse name."),
        _same(
            "product_version_id",
            "Product Version ID",
            "Product version, such as a lot.",
        ),
        _same("product_version_date", "Product Version Date", "The version's date."),
        _same(
            "product_version_start_date",
            "Product Version Start Date",
            "First day the version may ship.",
        ),
        _same(
            "product_version_end_date",
            "Product Version End Date",
            "Last day the version may ship.",
        ),
        _same(
            "product_version_status",
            "Product Version Status",
            "The version's status, such as Active.",
        ),
        _same(
            "product_reserved_quantity",
            "Product Reserved Quantity",
            "Pieces of the product reserved for orders, repeated on each of its rows.",
        ),
        _same(
            "product_version_on_hand_quantity",
            "Product Version On Hand Quantity",
            "Pieces of the version on hand in the warehouse.",
        ),
        _same(
            "product_version_marked_quantity",
            "Product Version Marked Quantity",
            "Pieces marked for shipping orders.",
        ),
        _same(
            "product_version_unavailable_quantity",
            "Product Version Unavailable Quantity",
            "Pieces that cannot ship, such as held or damaged ones.",
        ),
        _same(
            "product_version_available_quantity",
            "Product Version Available Quantity",
            "On hand less marked and unavailable pieces.",
        ),
        _same(
            "warehouse_reorder_point",
            "Warehouse Reorder Point",
            "The warehouse's reorder point for the product.",
        ),
        _same(
            "warehouse_reorder_amount",
            "Warehouse Reorder Amount",
            "The warehouse's reorder amount for the product.",
        ),
    ),
    required=frozenset(
        {"product_id", "product_warehouse_id", "product_version_on_hand_quantity"}
    ),
)

BACKORDERS_DETAIL = Report(
    name="backorders_detail",
    setting="backorders_report",
    default="Backorders Detail",
    description=(
        "Open backorders, one row per order and product ordered, from a "
        "Dynamic Reporting report, replaced in full by each read."
    ),
    listed=(
        *_PRODUCT,
        _same("order_id", "Order ID", "VeraCore order ID."),
        _same("purchase_order", "Purchase Order", "Purchase order number."),
        _same(
            "reference_number",
            "Reference Number",
            "Reference number, usually the store's order name.",
        ),
        _same(
            "current_warehouse_id",
            "Current Warehouse ID",
            "The warehouse the line is assigned to now.",
        ),
        _same(
            "initial_warehouse_id",
            "Initial Warehouse ID",
            "The warehouse the line was first assigned to.",
        ),
        _same(
            "backordered_order_flag",
            "Backordered Order Flag",
            "Whether the order is backordered, as VeraCore writes it.",
        ),
        _same("order_date", "Order Date", "When the order was placed."),
        ("stream", ("Stream Description", "Stream"), "The order processing stream."),
        (
            "quantity_ordered",
            ("Product Line Quantity Ordered", "Ordered Qty"),
            "Pieces of the product ordered.",
        ),
        (
            "quantity_reserved",
            ("Product Line Quantity Reserved", "Reserved Qty"),
            "Pieces reserved for the line.",
        ),
        _same(
            "quantity_marked",
            "Product Line Quantity Marked",
            "Pieces marked for a shipping order.",
        ),
        (
            "quantity_shipped",
            ("Product Line Quantity Pulled", "Shipped Qty"),
            "Pieces pulled and shipped.",
        ),
        (
            "quantity_canceled",
            ("Product Line Quantity Canceled", "Canceled Qty"),
            "Pieces canceled.",
        ),
        (
            "quantity_backordered",
            ("Product Line Quantity Backordered", "Backordered Qty"),
            "Pieces still on backorder.",
        ),
        (
            "requested_service",
            ("Order Ship To Requested Class Of Service", "Service Type"),
            "The class of service the shipment asked for.",
        ),
        _same("ship_to_city", "Ship To-City", "Ship-to city."),
        _same("ship_to_state", "Ship To-State", "Ship-to state or province."),
        _same("ship_to_postal_code", "Ship To-Zip/Postal Code", "Ship-to postal code."),
        _same("ship_to_country", "Ship To-Country", "Ship-to country."),
    ),
    required=frozenset({"product_id", "order_id", "quantity_backordered"}),
    # The report's own filter keeps 30 days of orders; ask for every day.
    date_filter="Order Date",
)

RECEIPTS = Report(
    name="receipts",
    setting="receipts_report",
    # VeraCore ships no receipts report, so a system names its own.
    default=None,
    description=(
        "Inventory receipts, one row per transaction and product, from a "
        "Dynamic Reporting report the connection names. VeraCore gives no "
        "transaction ID, so rereading a window replaces the rows stamped "
        "with the times its days list."
    ),
    listed=(
        *_PRODUCT,
        _same("product_owner_id", "Product Owner ID", "The product owner's ID."),
        _same(
            "product_version_id",
            "Product Version ID",
            "Product version, such as a lot.",
        ),
        _same(
            "transaction_warehouse_description",
            "Transaction Warehouse Description",
            "The warehouse that received the product.",
        ),
        _same(
            "transaction_date_time",
            "Transaction Date & Time",
            "When the receipt was posted, in the server's time; the window field.",
        ),
        _same(
            "transaction_type_description",
            "Transaction Type Description",
            "The transaction's type, Receipt unless the report lists others.",
        ),
        _same(
            "transaction_details",
            "Transaction Details / Comments",
            "The warehouse's note on the receipt, such as a purchase order.",
        ),
        _same("transaction_quantity", "Transaction Quantity", "Pieces received."),
    ),
    required=frozenset({"product_id", "transaction_date_time", "transaction_quantity"}),
    date_filter="Transaction Date & Time",
    window_field="transaction_date_time",
)

REPORTS: dict[str, Report] = {
    report.name: report for report in (INVENTORY_BALANCES, BACKORDERS_DETAIL, RECEIPTS)
}
