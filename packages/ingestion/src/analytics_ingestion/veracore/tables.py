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

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import cast

from dlt.common.data_types import TDataType
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.common.schema.typing import TTableSchemaColumns

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import columns

_NAMING = NamingConvention()

Fields = Mapping[str, tuple[TDataType, str]]


@dataclass(frozen=True)
class Table:
    """One VeraCore list endpoint and the table it loads."""

    name: str
    path: str
    # Where a response holds its rows.
    selector: str
    # The merge key; None for a list without one, whose reread window
    # replaces every row stamped with a time it lists.
    key: str | None
    description: str
    fields: Fields
    # The column a windowed read filters on, and the endpoint's names for the
    # window's bounds; None reads every row, as a snapshot.
    window_field: str | None = None
    bounds: tuple[str, str] | None = None
    # Nested tables, ``<name>__<child>``, by child: their columns, and the
    # path to their list in VeraCore's record. A list inside an object is
    # moved to the root, so its table hangs off the root table.
    nested: Mapping[str, Fields] = field(default_factory=dict[str, Fields])
    lists: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )
    # Whether the endpoint pages; one that does not answers the whole window.
    paged: bool = False
    # Lists that stay JSON in one column instead of becoming tables.
    flat: bool = False

    @property
    def manifest(self) -> windowed.Table:
        return windowed.Table(
            self.name,
            self.keys,
            self.window_field,
            self.description,
            nested={
                f"{self.name}__{child}": [
                    (name, kind) for name, (kind, _) in fields.items()
                ]
                for child, fields in self.nested.items()
            },
        )

    @property
    def keys(self) -> tuple[str, ...]:
        return () if self.key is None else (self.key,)

    def columns(self) -> TTableSchemaColumns:
        return columns(self.fields, self.keys)

    def row(self, item: object) -> dict[str, object]:
        """The declared columns of one VeraCore record, each nested list as a
        list of its declared columns. Everything else is dropped."""
        record = json_object(item)
        if record is None:
            raise ValueError(f"VeraCore {self.path} returned a malformed record")
        row = _declared(record, self.fields)
        if self.key is not None and row[self.key] is None:
            raise ValueError(
                f"VeraCore {self.path} returned a record without {self.key}"
            )
        for child, path in self.lists.items():
            found: object = record
            for step in path:
                holder = json_object(found)
                found = None if holder is None else holder.get(step)
            items = cast(list[object], found) if isinstance(found, list) else []
            row[child] = [
                _declared(json_object(entry) or {}, self.nested[child])
                for entry in items
            ]
        return row


def _declared(record: Mapping[str, object], wanted: Fields) -> dict[str, object]:
    found: dict[str, object] = {}
    _flatten(record, "", wanted, found)
    return {name: found.get(name) for name in wanted}


def _flatten(
    record: Mapping[str, object], prefix: str, wanted: Fields, found: dict[str, object]
) -> None:
    """Collect the ``wanted`` columns of ``record`` and its nested objects,
    named as dlt names them."""
    for key, value in record.items():
        name = prefix + _NAMING.normalize_identifier(key)
        if name in wanted:
            found[name] = value
        elif (nested := json_object(value)) is not None:
            _flatten(nested, f"{name}__", wanted, found)


def _text(about: str) -> tuple[TDataType, str]:
    return ("text", about)


def _count(about: str) -> tuple[TDataType, str]:
    return ("bigint", about)


def _decimal(about: str) -> tuple[TDataType, str]:
    return ("decimal", about)


def _order(prefix: str) -> Fields:
    """The order header VeraCore repeats on warehouse orders, packages and
    cancellations, under ``prefix``."""
    return {
        f"{prefix}order_id": _text("VeraCore order ID."),
        f"{prefix}purchase_order": _text("Purchase order number."),
        f"{prefix}reference_number": _text(
            "Reference number, usually the store's order name."
        ),
        f"{prefix}current_order_status": _text("The order's status when it was read."),
        f"{prefix}order_dates__utc_order_date": _text("When the order was placed."),
        f"{prefix}order_dates__utc_upload_date": _text(
            "When the order reached VeraCore."
        ),
        f"{prefix}order_dates__utc_release_date": _text(
            "When the order was released to the warehouse."
        ),
        f"{prefix}order_dates__utc_complete_date": _text(
            "When the order was completed or canceled."
        ),
        f"{prefix}order_classification__order_processing_stream": _text(
            "The order processing stream."
        ),
        f"{prefix}order_classification__source": _text("The order's source."),
        f"{prefix}order_classification__source_type": _text("The order's source type."),
        f"{prefix}order_classification__rush_order": _text(
            "Whether the order is a rush order, 0 or 1."
        ),
    }


_ITEM: Fields = {
    "id": _text("Offer ID."),
    "title": _text("Offer description."),
    "order_line_number": _count("Line number on the order."),
    "order_quantity": _count("Quantity ordered on the line."),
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
        "warehouse_order_id": _text("Shipping order ID; merge key."),
        "pick_slip_id": _text("Pick slip ID, which packages also carry."),
        "warehouse_order_utc_created_date": _text(
            "When the shipping order was created; the window field."
        ),
        "facility__id": _text("The warehouse system's six-character ID."),
        "facility__name": _text("The warehouse's name."),
        "drop_ship__indicator": _text("Whether it is a drop shipment, 0 or 1."),
        **_order("order__"),
    },
    nested={
        "items": {
            **_ITEM,
            "quantity_to_ship": _count("Quantity this shipping order ships."),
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
        "pick_slip_id": _text("Pick slip ID of the shipping order."),
        "store_id": _text("Store ID from the order."),
        "void_indicator": _text("Whether the package was voided, 0 or 1."),
        "utc_void_date": _text("When the package was voided."),
        "shipping__utc_recorded_as_shipped": _text(
            "When the package was recorded as shipped; the window field."
        ),
        "shipping__utc_shipped_date_time": _text("The ship date on the package."),
        "shipping__freight_carrier": _text("Carrier name, such as UPS."),
        "shipping__freight_service": _text("Carrier service."),
        "shipping__freight_code": _text("VeraCore carrier code, such as U11."),
        "shipping__tracking_number": _text("Tracking number."),
        "shipping__ship_to__city": _text("Ship-to city."),
        "shipping__ship_to__state": _text("Ship-to state or province."),
        "shipping__ship_to__postal_code": _text("Ship-to postal code."),
        "shipping__ship_to__country": _text("Ship-to country."),
        "shipping__ship_from__warehouse_system_id": _text(
            "The warehouse system that shipped it."
        ),
        "shipping__freight__actual_freight": _decimal("Negotiated freight cost."),
        "shipping__freight__published_freight": _decimal("Published freight cost."),
        "shipping__freight__marked_up_freight": _decimal("Marked-up freight charge."),
        "packing__package_type": _text("Package type."),
        "packing__package_weight": _decimal("Package weight."),
        "packing__weight_type": _text("Weight unit, such as LBS."),
        **_order("order__"),
    },
    nested={
        "items": {
            **_ITEM,
            "shipping_unit_quantity": _count("Quantity in this package."),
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
            "canceled_quantity": _count("Quantity canceled."),
            "shipped_quantity": _count("Quantity shipped before the cancellation."),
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
        "id": _text("Offer ID; the key."),
        "title": _text("Offer description."),
        "offer_created_server_date_time": _text(
            "When the offer was created, in the server's time."
        ),
        "unit_of_measure": _text("Unit of measure, such as Each."),
        "bill_of_materials_type": _text("Product List, Custom Assembly or another."),
        "status__start_date": _text("First orderable date."),
        "status__end_date": _text("Last orderable date."),
        "status__inactive__indicator": _text("Whether the offer is inactive."),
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
        "id": _text("Offer ID; the key."),
        "title": _text("Offer description."),
        "unit_of_measure": _text("Unit of measure."),
    },
    nested={
        "warehouse_balances": {
            "warehouse_system_id": _text("The warehouse system's six-character ID."),
            "warehouse_name": _text("The warehouse's name."),
            "available": _count("On hand less marked and unavailable pieces."),
            "available_with_reserved": _count(
                "On hand less unavailable pieces, so it counts pieces marked "
                "for orders."
            ),
        }
    },
    lists={"warehouse_balances": ("WarehouseBalances",)},
)

TABLES: dict[str, Table] = {
    table.name: table
    for table in (WAREHOUSE_ORDERS, PACKAGES, CANCELED_ORDERS, OFFERS, INVENTORY)
}
