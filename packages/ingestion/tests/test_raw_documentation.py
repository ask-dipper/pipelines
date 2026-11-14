"""Every raw table and column ingestion writes carries a description.

Descriptions sit beside the declarations they explain. dlt-managed tables and
``_dlt_*`` columns are tool-owned and excluded.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pytest

from analytics_ingestion.shopify import (
    customer_model,
    discount_model,
    inventory_model,
    product_model,
    report_model,
)
from analytics_ingestion.shopify import model as order_model
from analytics_ingestion.shopify.pipeline import Column
from analytics_ingestion.shopify.source import REJECT_COLUMNS, REJECTS_TABLE

ORDER_TABLES: dict[str, Sequence[Column]] = {
    order_model.ROOT_TABLE: order_model.ORDER_COLUMNS,
    **{
        "__".join((order_model.ROOT_TABLE, *path)): columns
        for path, columns in order_model.NESTED_TABLES.items()
    },
    order_model.SOURCE_STATUS_TABLE: order_model.SOURCE_STATUS_COLUMNS,
    order_model.BATCH_EVIDENCE_TABLE: order_model.BATCH_EVIDENCE_COLUMNS,
    REJECTS_TABLE: REJECT_COLUMNS,
}
CUSTOMER_TABLES: dict[str, Sequence[Column]] = {
    customer_model.ROOT_TABLE: customer_model.CUSTOMER_COLUMNS,
    **{
        "__".join((customer_model.ROOT_TABLE, *path)): columns
        for path, columns in customer_model.NESTED_TABLES.items()
    },
    customer_model.REJECTS_TABLE: customer_model.REJECT_COLUMNS,
    customer_model.EVIDENCE_TABLE: customer_model.EVIDENCE_COLUMNS,
    customer_model.ACCESS_TABLE: customer_model.ACCESS_COLUMNS,
    customer_model.INVENTORY_TABLE: customer_model.INVENTORY_COLUMNS,
    customer_model.STATUS_TABLE: customer_model.STATUS_COLUMNS,
}
PRODUCT_TABLES: dict[str, Sequence[Column]] = {
    product_model.PRODUCTS_TABLE: product_model.PRODUCT_COLUMNS,
    **{
        "__".join((product_model.PRODUCTS_TABLE, *path)): columns
        for path, columns in product_model.PRODUCT_NESTED_TABLES.items()
    },
    product_model.COLLECTIONS_TABLE: product_model.COLLECTION_COLUMNS,
    **{
        "__".join((product_model.COLLECTIONS_TABLE, *path)): columns
        for path, columns in product_model.COLLECTION_NESTED_TABLES.items()
    },
    product_model.PRODUCT_REJECTS_TABLE: product_model.PRODUCT_REJECT_COLUMNS,
    product_model.COLLECTION_REJECTS_TABLE: product_model.COLLECTION_REJECT_COLUMNS,
    product_model.PUBLICATIONS_TABLE: product_model.PUBLICATION_COLUMNS,
    product_model.CHANNELS_TABLE: product_model.CHANNEL_COLUMNS,
    product_model.EVIDENCE_TABLE: product_model.EVIDENCE_COLUMNS,
    product_model.PRODUCT_SEEN_TABLE: product_model.PRODUCT_SEEN_COLUMNS,
    product_model.COLLECTION_SEEN_TABLE: product_model.COLLECTION_SEEN_COLUMNS,
}
INVENTORY_TABLES: dict[str, Sequence[Column]] = {
    inventory_model.LOCATIONS_TABLE: inventory_model.LOCATION_COLUMNS,
    inventory_model.ITEMS_TABLE: inventory_model.ITEM_COLUMNS,
    **{
        "__".join((inventory_model.ITEMS_TABLE, *path)): columns
        for path, columns in inventory_model.ITEM_NESTED_TABLES.items()
    },
    inventory_model.LEVELS_TABLE: inventory_model.LEVEL_COLUMNS,
    inventory_model.TRANSFERS_TABLE: inventory_model.TRANSFER_COLUMNS,
    **{
        "__".join((inventory_model.TRANSFERS_TABLE, *path)): columns
        for path, columns in inventory_model.TRANSFER_NESTED_TABLES.items()
    },
    inventory_model.SHIPMENTS_TABLE: inventory_model.SHIPMENT_COLUMNS,
    **{
        "__".join((inventory_model.SHIPMENTS_TABLE, *path)): columns
        for path, columns in inventory_model.SHIPMENT_NESTED_TABLES.items()
    },
    inventory_model.EVIDENCE_TABLE: inventory_model.EVIDENCE_COLUMNS,
    **{
        table: columns
        for record, (_, seen, rejects) in inventory_model.RECORDS.items()
        for table, columns in (
            (inventory_model.seen_table(record), seen),
            (inventory_model.rejects_table(record), rejects),
        )
    },
}
DISCOUNT_TABLES: dict[str, Sequence[Column]] = {
    discount_model.DISCOUNTS_TABLE: discount_model.DISCOUNT_COLUMNS,
    **{
        "__".join((discount_model.DISCOUNTS_TABLE, *path)): columns
        for path, columns in discount_model.DISCOUNT_NESTED_TABLES.items()
    },
    discount_model.CODES_TABLE: discount_model.CODE_COLUMNS,
    discount_model.DISCOUNT_SEEN_TABLE: discount_model.DISCOUNT_SEEN_COLUMNS,
    discount_model.EVIDENCE_TABLE: discount_model.EVIDENCE_COLUMNS,
    discount_model.DISCOUNT_REJECTS_TABLE: discount_model.DISCOUNT_REJECT_COLUMNS,
    discount_model.CODE_REJECTS_TABLE: discount_model.CODE_REJECT_COLUMNS,
}
DATASETS = [
    pytest.param(
        report_model.DATASET_DESCRIPTION,
        report_model.TABLE_DESCRIPTIONS,
        {
            "sessions": report_model.SESSION_COLUMNS,
            "landing_pages": report_model.LANDING_COLUMNS,
            "sessions_report_days": report_model.EVIDENCE_COLUMNS,
            "landing_pages_report_days": report_model.EVIDENCE_COLUMNS,
        },
        id="shopify_reports",
    ),
    pytest.param(
        order_model.DATASET_DESCRIPTION,
        order_model.TABLE_DESCRIPTIONS,
        ORDER_TABLES,
        id="orders",
    ),
    pytest.param(
        customer_model.DATASET_DESCRIPTION,
        customer_model.TABLE_DESCRIPTIONS,
        CUSTOMER_TABLES,
        id="customers",
    ),
    pytest.param(
        product_model.DATASET_DESCRIPTION,
        product_model.TABLE_DESCRIPTIONS,
        PRODUCT_TABLES,
        id="products",
    ),
    pytest.param(
        inventory_model.DATASET_DESCRIPTION,
        inventory_model.TABLE_DESCRIPTIONS,
        INVENTORY_TABLES,
        id="inventory",
    ),
    pytest.param(
        discount_model.DATASET_DESCRIPTION,
        discount_model.TABLE_DESCRIPTIONS,
        DISCOUNT_TABLES,
        id="discounts",
    ),
]


def undocumented(
    dataset: str,
    tables: Mapping[str, str],
    declared: Mapping[str, Sequence[Column]],
) -> list[str]:
    problems = [] if dataset.strip() else ["dataset: add a description"]
    for table in sorted(declared.keys() - tables.keys()):
        problems.append(f"{table}: add a table description")
    for table in sorted(tables.keys() - declared.keys()):
        problems.append(f"{table}: describes an undeclared table")
    for table, description in sorted(tables.items()):
        if not description.strip():
            problems.append(f"{table}: table description is blank")
    for table, columns in sorted(declared.items()):
        problems.extend(
            f"{table}.{column.name}: add a column description"
            for column in columns
            if not column.description.strip()
        )
    return problems


@pytest.mark.parametrize(("dataset", "tables", "declared"), DATASETS)
def test_every_raw_table_and_column_is_described(
    dataset: str,
    tables: Mapping[str, str],
    declared: Mapping[str, Sequence[Column]],
) -> None:
    assert undocumented(dataset, tables, declared) == []


def test_missing_descriptions_are_reported() -> None:
    declared = {
        "orders": [
            Column("order_id", "text", False, description="Order ID."),
            Column("name", "text", description=" "),
        ],
        "new_table": [Column("id", "text", description="Row ID.")],
    }
    assert undocumented(
        "", {"orders": "Orders.", "gone": "x", "blank": ""}, declared
    ) == [
        "dataset: add a description",
        "new_table: add a table description",
        "blank: describes an undeclared table",
        "gone: describes an undeclared table",
        "blank: table description is blank",
        "orders.name: add a column description",
    ]
